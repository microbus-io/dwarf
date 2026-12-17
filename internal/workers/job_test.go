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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/internal/candidates"
	"github.com/microbus-io/testarossa"
)

// newBareWorker returns a worker joined to a crew that runs no goroutines, so a test can drive Interruptible,
// Settled and Interrupt directly against each other.
func newBareWorker() (*Crew, *worker) {
	c := &Crew{workers: map[*worker]struct{}{}}
	w := &worker{crew: c}
	w.job.w = w
	c.join(w)
	return c, w
}

// TestJob_InterruptCancelsTheCallInFlight pins the whole path through a running crew: a callback that registers
// its call is cancelled by Interrupt, and Settled tells it so.
func TestJob_InterruptCancelsTheCallInFlight(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	inCall := make(chan struct{})
	settled := make(chan bool, 1)
	crew, err := New(c, newGate(t, 4), func(ctx context.Context, j *Job) error {
		j.Release()
		callCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		if !j.Interruptible(cancel) {
			settled <- false
			return nil
		}
		close(inCall)
		<-callCtx.Done() // the call ends only when it is interrupted
		settled <- j.Settled()
		return nil
	})
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(1)
	fill(c, 1)
	crew.Start(context.Background(), 1)
	<-inCall
	crew.Interrupt()
	assert.True(<-settled, "Settled must report the call Interrupt cancelled")
	c.Close()
	crew.Drain()
}

// TestJob_InterruptibleRefusesOnceInterrupted pins that no call starts after Interrupt: the job is told not to make
// it, and nothing stays registered.
func TestJob_InterruptibleRefusesOnceInterrupted(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c, w := newBareWorker()
	c.Interrupt()
	var called atomic.Int32
	cancel := context.CancelFunc(func() { called.Add(1) })
	assert.False(w.job.Interruptible(cancel), "a call registered after Interrupt must not start")
	assert.Nil(w.call.Load(), "a refused call must leave nothing registered")
	assert.False(w.job.Settled(), "a refused call has nothing to settle")
}

// TestJob_InterruptibleRacingInterruptReachesEveryCall pins the store-then-check against Interrupt's set-then-walk:
// whichever comes first, a call Interruptible lets start is cancelled by the Interrupt that raced it. A call left
// running past an Interrupt would be one the shutdown cannot reach.
func TestJob_InterruptibleRacingInterruptReachesEveryCall(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	for range 2000 {
		c, w := newBareWorker()
		var called atomic.Int32
		cancel := context.CancelFunc(func() { called.Add(1) })
		var started bool
		var wg sync.WaitGroup
		wg.Go(func() { started = w.job.Interruptible(cancel) })
		wg.Go(c.Interrupt)
		wg.Wait()
		if started {
			if !assert.True(cancelledOnce(&called, 1), "a call that started must be cancelled by the Interrupt it raced") {
				return
			}
			assert.True(w.job.Settled())
		}
	}
}

// TestJob_SettledRacingInterruptOwnsTheCancelOnce pins the one-slot swap: either Interrupt takes the cancel and
// calls it, and Settled reports the call interrupted, or Settled takes it and the cancel is never called. Settled
// must never report "not interrupted" for a call whose cancel then lands.
func TestJob_SettledRacingInterruptOwnsTheCancelOnce(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	for range 2000 {
		c, w := newBareWorker()
		var called atomic.Int32
		cancel := context.CancelFunc(func() { called.Add(1) })
		if !assert.True(w.job.Interruptible(cancel)) {
			return
		}
		var interrupted bool
		var wg sync.WaitGroup
		wg.Go(func() { interrupted = w.job.Settled() })
		wg.Go(c.Interrupt)
		wg.Wait()
		want := int32(0)
		if interrupted {
			want = 1
		}
		if !assert.True(cancelledOnce(&called, want), "interrupted=%v, called %d", interrupted, called.Load()) {
			return
		}
	}
}

// TestJob_InterruptCallsTheCancelThatWasRegistered pins the cell each registration stores: Interrupt calls the
// cancel it claimed even when the worker has settled and registered its next call before Interrupt gets to it. A
// cell the worker reuses would have Interrupt call the next call's cancel and skip the claimed one.
func TestJob_InterruptCallsTheCancelThatWasRegistered(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	for range 2000 {
		c, w := newBareWorker()
		// Idle peers keep the walk going after it claims the call, which widens the window this test is about.
		for range 256 {
			c.join(&worker{crew: c})
		}
		var calledA, calledB atomic.Int32
		cancelA := context.CancelFunc(func() { calledA.Add(1) })
		cancelB := context.CancelFunc(func() { calledB.Add(1) })
		if !assert.True(w.job.Interruptible(cancelA)) {
			return
		}
		var interruptedA, startedB, interruptedB bool
		var wg sync.WaitGroup
		wg.Go(func() {
			for !c.interrupting.Load() {
				// Settle once Interrupt is under way, while its walk may still hold the claimed cancel.
			}
			interruptedA = w.job.Settled()
			if startedB = w.job.Interruptible(cancelB); startedB {
				interruptedB = w.job.Settled()
			}
		})
		wg.Go(c.Interrupt)
		wg.Wait()
		wantA := int32(0)
		if interruptedA {
			wantA = 1
		}
		if !assert.True(cancelledOnce(&calledA, wantA), "interruptedA=%v, called %d", interruptedA, calledA.Load()) {
			return
		}
		// A refused registration may have been claimed, and so cancelled, before Interruptible took it back: its call
		// never starts, so only a started one is held to Settled's answer.
		if startedB {
			wantB := int32(0)
			if interruptedB {
				wantB = 1
			}
			if !assert.True(cancelledOnce(&calledB, wantB), "interruptedB=%v, called %d", interruptedB, calledB.Load()) {
				return
			}
		}
	}
}

// TestJob_AJobOutsideACrew pins NewJob, for a caller that processes a candidate itself: its release runs once, and
// its call can be registered and settled but never interrupted.
func TestJob_AJobOutsideACrew(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var released atomic.Int32
	j := NewJob(candidates.Job{StepID: 7, Shard: 2}, func() { released.Add(1) })
	assert.Equal(7, j.StepID)
	assert.Equal(2, j.Shard)
	j.Release()
	j.Release()
	assert.Equal(int32(1), released.Load(), "Release is once-only")

	cancel := context.CancelFunc(func() {})
	assert.True(j.Interruptible(cancel))
	assert.False(j.Settled(), "nothing can interrupt a job outside a crew")

	NewJob(candidates.Job{}, nil).Release() // a nil release is allowed
}

// TestJob_APanicBetweenInterruptibleAndSettledLeavesNothingRegistered pins the crew's own Settled after the
// callback: a handler that panics holding a registered call does not leave it for the worker's next job, where a
// later Interrupt would cancel a call that is over and Settled would misreport the next one.
func TestJob_APanicBetweenInterruptibleAndSettledLeavesNothingRegistered(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	var cancelled atomic.Int32
	cancel := context.CancelFunc(func() { cancelled.Add(1) })
	var round atomic.Int32
	next := make(chan bool, 1)
	crew, err := New(c, newGate(t, 4), func(_ context.Context, j *Job) error {
		j.Release()
		if round.Add(1) == 1 {
			j.Interruptible(cancel)
			panic("the handler dies holding a registered call")
		}
		next <- j.w.call.Load() == nil && !j.registered
		return nil
	})
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(1)
	fill(c, 2)
	crew.Start(context.Background(), 1)
	assert.True(<-next, "the next job must start with nothing registered")
	crew.Interrupt()
	assert.Equal(int32(0), cancelled.Load(), "Interrupt must not reach a call that is over")
	c.Close()
	crew.Drain()
}

// cancelledOnce reports whether a cancel was called want times, 0 or 1. Interrupt claims a cancel before it returns
// and calls it on a goroutine of its own, so a claimed one is waited for; one never claimed is never called.
func cancelledOnce(called *atomic.Int32, want int32) bool {
	if want == 0 {
		return called.Load() == 0
	}
	return eventually(func() bool { return called.Load() == 1 })
}

// TestJob_ABlockedCancelHoldsNeitherInterruptNorTheOthers pins that each cancel runs on its own goroutine: a cancel
// whose context's cleanup blocks holds neither the caller of Interrupt - a Shutdown whose own context has ended - nor
// the cancels of the other calls. Interruptible refuses by the time Interrupt returns.
func TestJob_ABlockedCancelHoldsNeitherInterruptNorTheOthers(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c, w1 := newBareWorker()
	w2 := &worker{crew: c}
	w2.job.w = w2
	c.join(w2)
	release := make(chan struct{})
	defer close(release)
	var other atomic.Int32
	assert.Must(assert.True(w1.job.Interruptible(func() { <-release })))
	assert.Must(assert.True(w2.job.Interruptible(func() { other.Add(1) })))

	returned := make(chan struct{})
	go func() {
		c.Interrupt()
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(5 * time.Second * timeoutScale):
		assert.Must(assert.True(false, "Interrupt was held by a cancel"))
	}
	assert.True(eventually(func() bool { return other.Load() == 1 }), "one blocked cancel held another")
	w3 := &worker{crew: c}
	w3.job.w = w3
	assert.False(w3.job.Interruptible(func() {}), "registered after Interrupt returned")
	assert.True(w1.job.Settled())
	assert.True(w2.job.Settled())
}

// TestJob_EveryCallIsClaimedBeforeAnyCancelRuns pins that Interrupt claims every registered call before it runs a
// cancel: a cancel can end a peer's call at once, and the peer's Settled must then find its slot claimed, or it reports
// the call uninterrupted and its step takes the ordinary error path.
func TestJob_EveryCallIsClaimedBeforeAnyCancelRuns(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	for range 500 {
		c := &Crew{workers: map[*worker]struct{}{}}
		ws := make([]*worker, 8)
		for i := range ws {
			ws[i] = &worker{crew: c}
			ws[i].job.w = ws[i]
			c.join(ws[i])
		}
		var unclaimed atomic.Int32
		var ran sync.WaitGroup
		for _, w := range ws {
			ran.Add(1)
			assert.Must(assert.True(w.job.Interruptible(func() {
				defer ran.Done()
				for _, peer := range ws {
					if peer.call.Load() != nil {
						unclaimed.Add(1)
					}
				}
			})))
		}
		c.Interrupt()
		ran.Wait()
		if !assert.Zero(unclaimed.Load(), "a cancel ran while a peer's call was still unclaimed") {
			return
		}
	}
}
