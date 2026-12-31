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

package turnstile

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// seqCeiling bounds the job counter. It only ever tells apart two jobs that share a timestamp, so it has
// to outlast one clock tick's worth of arrivals rather than a process - a million is many orders beyond
// what any clock coarse enough to collide can accumulate in a tick. It wraps rather than saturating,
// because a saturated counter would make every job past the ceiling compare equal.
const seqCeiling = 1_000_000

// jobSeq numbers jobs, and is deliberately process-wide rather than per Set: it identifies a job, and a
// job is not a property of the shard it happens to be talking to.
var jobSeq atomic.Uint32

// stamp is what a prioritized context carries: which turnstile governs the resource this context is bound
// for, and the claim to present to it.
type stamp struct {
	ts    *Turnstile
	claim Claim
}

// ctxKey is the private context key. Private so nothing outside this package can forge a claim - the
// ordering trusts Since completely, so a caller able to write its own would be able to choose its place
// in line.
type ctxKey struct{}

// Set holds one [Turnstile] per shard. The turnstiles are independent: a wait on one shard does not affect another.
// Create one with [NewSet]. It is safe for concurrent use.
type Set struct {
	mu     sync.RWMutex
	ts     map[int]*Turnstile
	closed bool
}

// NewSet returns a Set with no turnstiles. Until [Set.Resize] gives a shard one, callers of that shard proceed at once,
// without a turn.
func NewSet() *Set {
	return &Set{ts: map[int]*Turnstile{}}
}

// Resize sets how many turns a shard has, and creates the shard's turnstile on the first call. Call it whenever the
// size of the resource changes. On a closed set it does nothing.
//
// Give a shard a small multiple of the resource's size. With only as many turns as units, the resource idles between
// one caller that finishes and the next that asks. With far too many, the callers queue at the resource itself, in no
// order. If concurrency is zero or negative, callers wait until a later Resize raises it.
func (s *Set) Resize(shard int, concurrency int) {
	s.mu.Lock()
	// A closed set stays closed. Without this a resize racing a shutdown - the owner's pool recompute
	// against its own drain - would mint a fresh, OPEN turnstile inside it, and callers would park in
	// something nothing will ever close.
	if s.closed {
		s.mu.Unlock()
		return
	}
	t := s.ts[shard]
	if t == nil {
		t = New(concurrency)
		s.ts[shard] = t
	} else {
		t.Resize(concurrency)
	}
	s.mu.Unlock()
}

// Turnstile returns a shard's turnstile, or nil if the shard has none.
func (s *Set) Turnstile(shard int) *Turnstile {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ts[shard]
}

// ContextWithPriority returns a context whose turns are taken on the given shard, at the given band. Pass it down to
// where [WaitTurn] is called.
//
// The job's place in line starts now, unless ctx already carries one. In that case the new context keeps the job's age
// and changes only the shard and the band, so that a job that works on several shards does not go to the back of the
// line at each. To start a new job, use a context that carries none.
//
// If the shard has no turnstile yet, the turns of this context are not ordered, and stay so after a later [Set.Resize]:
// call ContextWithPriority again to pick up the new turnstile.
func (s *Set) ContextWithPriority(ctx context.Context, shard int, priority int) context.Context {
	next := &stamp{
		ts:    s.Turnstile(shard),
		claim: Claim{Priority: priority, Since: time.Now(), Seq: jobSeq.Add(1) % seqCeiling},
	}
	if prev, ok := ctx.Value(ctxKey{}).(*stamp); ok {
		next.claim.Since = prev.claim.Since
		next.claim.Seq = prev.claim.Seq
	}
	return context.WithValue(ctx, ctxKey{}, next)
}

// Away returns ctx with the job's arrival moved forward by d, for the time that the job just spent on something other
// than the resource. Use the returned context for the job's later turns. Without it, a job that comes back from a long
// wait outranks every caller of its band that arrived in the meantime. If ctx carries no job, or d is not positive,
// Away returns ctx as it is.
func Away(ctx context.Context, d time.Duration) context.Context {
	prev, ok := ctx.Value(ctxKey{}).(*stamp)
	if !ok || d <= 0 {
		return ctx
	}
	next := &stamp{ts: prev.ts, claim: prev.claim}
	next.claim.Since = prev.claim.Since.Add(d)
	return context.WithValue(ctx, ctxKey{}, next)
}

// Close closes the turnstiles of all shards and releases every waiting caller. Those callers, and all later ones,
// proceed without a turn. To make them stop instead, use a [Gate] or check [Set.Closed]. Close cannot be undone, and
// closing twice does nothing.
func (s *Set) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for _, t := range s.ts {
		t.Close()
	}
}

// Closed reports whether the set has been closed. [WaitTurn] does not tell, since it lets callers through after a close
// so that work under way can finish.
func (s *Set) Closed() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.closed
}

// Snapshot returns how many passes are free and how many callers are waiting right now, by shard, for metrics. It
// leaves out the shards that have no turnstile. A shard's free passes are negative while more are out than a Resize
// allows.
func (s *Set) Snapshot() (available, waiting map[int]int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	available = make(map[int]int, len(s.ts))
	waiting = make(map[int]int, len(s.ts))
	for shard, t := range s.ts {
		available[shard], waiting[shard] = t.Snapshot()
	}
	return available, waiting
}

// ClaimFrom returns the claim that ctx carries. It returns false if [Set.ContextWithPriority] never set one.
func ClaimFrom(ctx context.Context) (Claim, bool) {
	st, ok := ctx.Value(ctxKey{}).(*stamp)
	if !ok {
		return Claim{}, false
	}
	return st.claim, true
}

// WaitTurn waits for a turn for the job of ctx, on the shard that ctx was last bound to. Return the pass when the
// resource is no longer held:
//
//	pass := turnstile.WaitTurn(ctx)
//	defer pass.Return()
//	// ... the call that holds a connection, and the reading of its rows ...
//
// A query holds its connection until its rows are closed, and a transaction until it ends, so keep the pass until then.
// Do not wait for a pass while you hold a connection, or another pass of the same shard, or the callers can block each
// other forever.
//
// WaitTurn always lets the caller proceed in the end, but without a turn if ctx was never given a priority, if the
// shard had no turnstile at that time, if ctx ends during the wait, or if the turnstile is closed. The Pass is then the
// zero Pass, which is safe to return.
func WaitTurn(ctx context.Context) Pass {
	st, ok := ctx.Value(ctxKey{}).(*stamp)
	if !ok || st.ts == nil {
		return Pass{}
	}
	pass, _ := st.ts.WaitTurn(ctx, st.claim)
	return pass
}
