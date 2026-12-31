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

package workers

import (
	"context"
	"sync/atomic"

	"github.com/microbus-io/dwarf/internal/candidates"
)

// Job is the candidate that a worker is processing, with what belongs to it: the permit of the gate, which Release
// hands back, and the one call that the callback may register as interruptible.
//
// It is valid only until the callback returns, since the worker reuses it for its next candidate. Do not keep it, and
// use it only from the goroutine that the callback runs on.
type Job struct {
	candidates.Job

	// release hands the gate's permit back; nil once it has been.
	release func()
	// registered is whether Interruptible registered a call that Settled has not yet ended.
	registered bool
	// w is the worker the job runs on; its slot is where an interruptible call is registered.
	w *worker
}

// worker is one crew goroutine: the job it refills for each candidate, and the slot Interrupt reaches its
// registered call through.
type worker struct {
	job Job
	// call holds the cancel of the call the job registered, nil when none is. Interrupt and Settled each take it
	// with a Swap, so exactly one of them owns it. Each registration stores a cell of its own.
	call atomic.Pointer[context.CancelFunc]
	// crew is the crew the worker belongs to, nil for a job made by NewJob.
	crew *Crew
}

// NewJob returns a job that belongs to no crew, for a caller that processes a candidate itself. release hands back
// whatever the caller took for the job, and may be nil. Nothing calls it unless the caller calls Release. No Interrupt
// reaches the job's calls.
func NewJob(j candidates.Job, release func()) *Job {
	w := &worker{}
	w.job = Job{Job: j, release: release, w: w}
	return &w.job
}

// Release hands back the permit of the gate. It is safe to call more than once. If the callback never calls it, the
// crew does once the callback returns.
func (j *Job) Release() {
	if r := j.release; r != nil {
		j.release = nil
		r()
	}
}

// Interruptible registers cancel as the way to interrupt the call that the job is about to make. Call it last before
// the call. It returns false once the crew has been interrupted: do not start the call then. Interrupt may have called
// cancel all the same.
//
// After a true, call Settled on every path, once the call has returned or was abandoned. A job has one registration at
// a time, so do not register a second call before that. cancel must not be nil, and may run on another goroutine, even
// after Settled has returned.
func (j *Job) Interruptible(cancel context.CancelFunc) bool {
	w := j.w
	// The slot gets a cell of its own that nothing writes again: Interrupt calls what it swapped out after Settled
	// may have returned, by when the caller can be registering its next call.
	p := &cancel
	// Store, THEN read the flag: Interrupt sets the flag, then walks the slots. With every access a sequentially
	// consistent atomic, the walk finds the call or this read finds the flag, so no call starts unreachable.
	w.call.Store(p)
	if w.crew != nil && w.crew.interrupting.Load() {
		// Take it back. If Interrupt took it first it cancels it; either way the call does not start.
		w.call.Swap(nil)
		return false
	}
	j.registered = true
	return true
}

// Settled ends the registration that Interruptible made, and reports whether Interrupt claimed the call. Interrupt
// cancels a call that it claimed, but may not have done so yet when Settled returns. Without a registration, Settled
// returns false.
func (j *Job) Settled() (interrupted bool) {
	if !j.registered {
		return false
	}
	j.registered = false
	// Whichever of this and Interrupt swaps first owns the cancel: a nil here means Interrupt took it.
	return j.w.call.Swap(nil) == nil
}

// Interrupt cancels every call registered with [Job.Interruptible], and makes Interruptible refuse from then on. It
// cannot be undone, and a second call does nothing.
//
// By the time it returns, Interruptible refuses and every registered call has been claimed, so that its Settled reports
// the interrupt. The cancels run on goroutines of their own. Interrupt waits neither for them nor for the interrupted
// calls to return. Workers go on taking candidates until the cache and the gate close.
func (c *Crew) Interrupt() {
	if c.interrupting.Swap(true) {
		return
	}
	// Every registered call is claimed before any cancel runs: a cancel can end a peer's call, whose Settled would then
	// find its slot unclaimed and report it uninterrupted. Collected under the lock, called outside it, each on its own
	// goroutine: a cancel runs its context's cleanup, which a context a host or a tracer supplied can make block -
	// holding the caller, or the cancels behind it.
	var cancels []context.CancelFunc
	c.workersMu.Lock()
	for w := range c.workers {
		if p := w.call.Swap(nil); p != nil {
			cancels = append(cancels, *p)
		}
	}
	c.workersMu.Unlock()
	for _, cancel := range cancels {
		go cancel()
	}
}

// Interrupted reports whether Interrupt has been called.
func (c *Crew) Interrupted() bool {
	return c.interrupting.Load()
}

// join adds a worker to the set Interrupt walks; leave removes it.
func (c *Crew) join(w *worker) {
	c.workersMu.Lock()
	c.workers[w] = struct{}{}
	c.workersMu.Unlock()
}

func (c *Crew) leave(w *worker) {
	c.workersMu.Lock()
	delete(c.workers, w)
	c.workersMu.Unlock()
}
