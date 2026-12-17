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

// Job is the candidate a worker is processing, handed to the crew's callback with everything that belongs to it:
// the gate's permit, which Release hands back, and the one call the callback may register as interruptible.
//
// It is valid only until the callback returns. Each worker owns one Job and refills it for its next candidate, so
// a callback must not keep it, and must use it only from the goroutine the callback runs on.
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

// NewJob returns a job that runs outside any crew, for a caller that processes a candidate itself. release hands
// back whatever the caller took for it, and may be nil. Interrupt can never reach its call.
func NewJob(j candidates.Job, release func()) *Job {
	w := &worker{}
	w.job = Job{Job: j, release: release, w: w}
	return &w.job
}

// Release hands the gate's permit back. It is safe to call more than once and safe never to call: the crew calls
// it again once the callback returns.
func (j *Job) Release() {
	if r := j.release; r != nil {
		j.release = nil
		r()
	}
}

// Interruptible registers cancel as the way to interrupt the call the job is about to make. It reports false,
// registering nothing, once the crew is interrupting: the caller must not start the call. After a true, ask Admit last
// before the call, and end the registration with Settled on every path, once the call has returned or been abandoned.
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

// Admit reports whether the call Interruptible registered may start: false once the crew is interrupting, in which
// case it settles the registration and the caller must not start the call. Call it last before the call. A context
// still alive is no substitute: Interrupt takes the registered cancels before it calls them, so between the two a
// registered call's context has not ended though the cutoff has begun.
func (j *Job) Admit() bool {
	if c := j.w.crew; c != nil && c.interrupting.Load() {
		j.Settled()
		return false
	}
	return true
}

// Settled ends the registration Interruptible made, and reports whether Interrupt claimed the call. A claimed call
// is cancelled by Interrupt, which may not have done so yet when Settled returns. A job with nothing registered
// reports false.
func (j *Job) Settled() (interrupted bool) {
	if !j.registered {
		return false
	}
	j.registered = false
	// Whichever of this and Interrupt swaps first owns the cancel: a nil here means Interrupt took it.
	return j.w.call.Swap(nil) == nil
}

// Interrupt cancels every call registered with Interruptible, and from then on Interruptible refuses. It cannot be
// undone, and calling it again does nothing more. It does not wait for the interrupted calls to return.
func (c *Crew) Interrupt() {
	if c.interrupting.Swap(true) {
		return
	}
	// The cancels are collected under the lock and called outside it: a cancel runs whatever its context's
	// AfterFuncs do, which must not run under a lock a spawning or exiting worker takes.
	var cancels []context.CancelFunc
	c.workersMu.Lock()
	for w := range c.workers {
		if p := w.call.Swap(nil); p != nil {
			cancels = append(cancels, *p)
		}
	}
	c.workersMu.Unlock()
	for _, cancel := range cancels {
		cancel()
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
