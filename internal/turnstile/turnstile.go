/*
Copyright (c) 2026 Microbus LLC and various contributors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package turnstile bounds how many callers may hold a resource at once, and decides which waiting caller is next: the
// one with the best (lowest) priority band, and within a band the job that has been at the resource longest.
//
// Declare a job once, and take a turn from its context at each call that holds the resource:
//
//	ctx = set.ContextWithPriority(ctx, shard, priority) // once, when the job begins
//	...
//	pass := turnstile.WaitTurn(ctx) // at each call that holds the resource
//	defer pass.Return()
//	...
//	ctx = turnstile.Away(ctx, d) // after the job spent d on something else
//
// Take the pass before the resource, and return it only after you let go of the resource. A query holds its connection
// until its rows are closed, and a transaction until it ends, so one pass covers all the statements of a transaction.
// Never wait for a pass while you hold the resource, or another pass of the same shard. The callers that hold the
// resource and wait for a pass, and those that hold a pass and wait for the resource, can otherwise block each other
// forever.
//
// A job keeps its place in line for all of its turns, so a job in progress goes ahead of one that arrived later. Only
// its time at the resource counts: after a long wait on something else, call [Away] so that the job does not outrank
// those that waited here meanwhile.
//
// A band is served only when no better band is waiting. Do not give a band to callers that can arrive faster than they
// are served, or the bands below it never get a turn.
//
// A [Turnstile] governs one resource, and a [Set] holds one Turnstile per shard. Both can be resized at any time, and
// closing them releases every waiting caller.
package turnstile

import (
	"container/heap"
	"context"
	"sync"
	"time"
)

// Claim is what orders a waiting caller among the others: the lowest Priority first, then the earliest Since, then the
// lowest Seq. Callers with equal claims are served in the order that they arrived.
type Claim struct {
	Priority int
	// Since is when the job arrived at the resource, moved forward by the time that it spent away. It is the same for
	// all turns of the job, except after [Away].
	Since time.Time
	// Seq tells apart two jobs with the same Since, which a coarse clock makes common. It must be the same for all
	// turns of a job, or the turns of the two jobs interleave.
	Seq uint32
}

// Turnstile admits a limited number of callers at a time, and the others wait in the order of their claims. Create one
// with [New]: the zero value admits nobody. It is safe for concurrent use.
type Turnstile struct {
	mu sync.Mutex
	// avail is how many passes are free right now. It goes NEGATIVE only when a live Resize shrinks the
	// ceiling below what is currently held; no acquire path can drive it past zero.
	avail int
	size  int
	// arrival counts callers in, and is the LAST tiebreak: two identical claims - same band, same job age,
	// same job - would otherwise be ordered arbitrarily by the heap, which makes the order untestable and
	// lets one of them be passed over repeatedly.
	arrival uint64
	q       waiters
	closed  bool
}

// token is what an issued pass names, and all a returned pass needs to be recognised as already returned.
// It is separate from entry so the path that never queues allocates these few bytes instead of a whole
// place in line, which is most acquisitions on an unsaturated turnstile.
type token struct {
	returned bool
}

// entry is one blocked caller's place in line. Its token outlives the queue, because Pass keeps a
// reference to it.
type entry struct {
	tok     token
	claim   Claim
	arrival uint64
	// ch is closed to hand the pass over, or to report a close. Nil on the fast path, where the caller
	// never queued and so was never woken.
	ch    chan struct{}
	index int
	// granted says whether the wakeup carried a pass. It is written under mu and read either under mu or
	// after receiving on ch, whose close supplies the ordering.
	granted bool
}

// waiters is the priority queue, ordered by band, then by job age, then by job, then by arrival.
type waiters []*entry

func (w waiters) Len() int { return len(w) }

func (w waiters) Less(i, j int) bool {
	a, b := w[i].claim, w[j].claim
	if a.Priority != b.Priority {
		return a.Priority < b.Priority
	}
	if !a.Since.Equal(b.Since) {
		return a.Since.Before(b.Since)
	}
	if a.Seq != b.Seq {
		return a.Seq < b.Seq
	}
	return w[i].arrival < w[j].arrival
}

func (w waiters) Swap(i, j int) {
	w[i], w[j] = w[j], w[i]
	w[i].index = i
	w[j].index = j
}

func (w *waiters) Push(x any) {
	e := x.(*entry)
	e.index = len(*w)
	*w = append(*w, e)
}

func (w *waiters) Pop() any {
	old := *w
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	e.index = -1
	*w = old[:n-1]
	return e
}

// New returns a Turnstile that issues at most concurrency passes at a time. If concurrency is zero or negative, callers
// wait until Resize raises it.
func New(concurrency int) *Turnstile {
	if concurrency < 0 {
		concurrency = 0
	}
	return &Turnstile{avail: concurrency, size: concurrency}
}

// WaitTurn waits until a pass is free and no better claim is waiting. It returns false if no pass was issued, because
// ctx ended during the wait or because the turnstile is closed: check ctx.Err to tell the two apart. If a pass is free
// at once, the caller gets it even if ctx has already ended.
//
// Return the pass when the resource is no longer held. If none was issued, the Pass is the zero Pass, which is safe to
// return.
func (t *Turnstile) WaitTurn(ctx context.Context, claim Claim) (Pass, bool) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return Pass{}, false
	}
	// A free pass with nobody ahead is taken without queueing. The queue is non-empty only while avail is
	// at or below zero - a grant always drains what it can - so this cannot barge past a waiter.
	if t.avail > 0 && t.q.Len() == 0 {
		t.avail--
		t.mu.Unlock()
		return Pass{t: t, tok: &token{}}, true
	}
	e := &entry{claim: claim, arrival: t.arrival, ch: make(chan struct{})}
	t.arrival++
	heap.Push(&t.q, e)
	t.mu.Unlock()

	// Timed from here rather than from entry, so the path that never queues pays no clock read at all. What
	// is left out is one uncontended lock and a heap push, which is noise against a wait worth reporting.
	start := time.Now()
	select {
	case <-e.ch:
		// granted is read without the mutex on purpose: it is written before the close, and receiving on a
		// closed channel is ordered after that close, so the value is visible. This is the hot path, and
		// the mutex it would otherwise take is the one every caller contends for.
		if !e.granted {
			return Pass{}, false
		}
		return Pass{t: t, tok: &e.tok, waited: time.Since(start)}, true
	case <-ctx.Done():
		t.mu.Lock()
		if e.granted {
			// The pass was handed over between the ctx firing and this lock. It is ours and nobody else
			// knows that, so it has to be passed on: an abandoned pass is one the turnstile never issues
			// again, shrinking the bound permanently and silently.
			e.tok.returned = true
			t.releaseLocked()
		} else if e.index >= 0 {
			heap.Remove(&t.q, e.index)
		}
		// The index test is the mirror of the grant test above, for the OTHER way a waiter can be taken off
		// the queue while it is on its way to the lock: Close pops every entry, which leaves the index at -1
		// with granted still false. Removing again then indexes the heap's slice at -1 and takes the process
		// down, on the caller's goroutine. Nothing else can produce that pair - a grant pops and sets
		// granted, so index<0 without a grant means exactly "Close got here first", and there is nothing
		// left to remove.
		t.mu.Unlock()
		return Pass{}, false
	}
}

// TryWaitTurn takes a pass if one is free and nobody is waiting for it, and never waits. It returns false if it got no
// pass, also when the turnstile is closed.
func (t *Turnstile) TryWaitTurn() (Pass, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed || t.avail <= 0 || t.q.Len() > 0 {
		return Pass{}, false
	}
	t.avail--
	return Pass{t: t, tok: &token{}}, true
}

// grantLocked hands free passes to the best waiters. A grant TRANSFERS the pass - the count falls and the
// waiter proceeds holding it - rather than waking a caller to go and look for one. That is what makes the
// ordering exact: the queue decides who proceeds, so a caller arriving at the same moment cannot take the
// pass a woken waiter was on its way to collect.
func (t *Turnstile) grantLocked() {
	for t.avail > 0 && t.q.Len() > 0 {
		e := heap.Pop(&t.q).(*entry)
		e.granted = true
		t.avail--
		close(e.ch)
	}
}

// releaseLocked puts one pass back and immediately hands it on if anyone is waiting.
func (t *Turnstile) releaseLocked() {
	t.avail++
	t.grantLocked()
}

// Resize sets how many passes may be out at a time. If you raise it, the best waiting callers get the new passes at
// once. If you lower it below the number of passes that are out, those stay valid, and nobody is admitted until enough
// of them are returned. A negative concurrency counts as zero.
func (t *Turnstile) Resize(concurrency int) {
	if concurrency < 0 {
		concurrency = 0
	}
	t.mu.Lock()
	t.avail += concurrency - t.size
	t.size = concurrency
	t.grantLocked()
	t.mu.Unlock()
}

// Size returns how many passes may be out at a time.
func (t *Turnstile) Size() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.size
}

// Snapshot returns how many passes are free and how many callers are waiting right now, for metrics. available is
// negative while more passes are out than a Resize allows. To tell whether the turnstile holds callers back over time,
// record [Pass.Waited] instead, since a single reading misses what happens between two readings.
func (t *Turnstile) Snapshot() (available, waiting int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.avail, t.q.Len()
}

// Close releases every waiting caller without a pass, and WaitTurn returns false from then on. Passes that are out stay
// valid. Close cannot be undone, and closing twice does nothing.
func (t *Turnstile) Close() {
	t.mu.Lock()
	if !t.closed {
		t.closed = true
		for t.q.Len() > 0 {
			// granted stays false, so each waiter learns it was released empty-handed rather than issued
			// a pass nobody will ever take back.
			close(heap.Pop(&t.q).(*entry).ch)
		}
	}
	t.mu.Unlock()
}

// Pass is one turn. Call Return when the work that holds the resource is done. The zero Pass holds no turn.
type Pass struct {
	t      *Turnstile
	tok    *token
	waited time.Duration
}

// Return gives the turn back, to the best waiting caller if there is one. Returning a pass twice, or returning a Pass
// that holds no turn, does nothing, so you can always defer it.
//
// A pass that is never returned is lost: the turnstile admits one caller less from then on, until it admits nobody.
func (p Pass) Return() {
	if p.t == nil {
		return
	}
	p.t.mu.Lock()
	if !p.tok.returned {
		p.tok.returned = true
		p.t.releaseLocked()
	}
	p.t.mu.Unlock()
}

// Waited returns how long the caller waited for this pass. It is zero if a pass was free at once. It is also zero if no
// pass was issued, even if the caller waited until its context ended.
func (p Pass) Waited() time.Duration {
	return p.waited
}
