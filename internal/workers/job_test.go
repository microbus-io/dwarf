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
			if !assert.Equal(int32(1), called.Load(), "a call that started must be cancelled by the Interrupt it raced") {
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
		if !assert.Equal(want, called.Load(), "interrupted=%v", interrupted) {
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
		if !assert.Equal(wantA, calledA.Load(), "interruptedA=%v", interruptedA) {
			return
		}
		// A refused registration may have been claimed, and so cancelled, before Interruptible took it back: its call
		// never starts, so only a started one is held to Settled's answer.
		if startedB {
			wantB := int32(0)
			if interruptedB {
				wantB = 1
			}
			if !assert.Equal(wantB, calledB.Load(), "interruptedB=%v", interruptedB) {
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

// TestJob_AdmitRefusesOnceTheCutoffHasBegun pins the admission point: Interrupt sets the crew's flag, then takes the
// registered cancels, and only then calls them, so a worker that resumes in between finds its context alive. Admit
// reads the flag: it refuses there, settling the registration, where a context check would start the call.
func TestJob_AdmitRefusesOnceTheCutoffHasBegun(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c, w := newBareWorker()
	ctx, cancelCtx := context.WithCancel(context.Background())
	defer cancelCtx()
	entered, release := make(chan struct{}), make(chan struct{})
	cancel := context.CancelFunc(func() {
		close(entered)
		<-release // Interrupt is between taking this cancel and the context ending
		cancelCtx()
	})
	assert.Must(assert.True(w.job.Interruptible(cancel)))
	assert.True(w.job.Admit(), "refused before the cutoff")

	done := make(chan struct{})
	go func() {
		c.Interrupt()
		close(done)
	}()
	<-entered
	assert.NoError(ctx.Err(), "the context ended before the cancel ran")
	assert.False(w.job.Admit(), "admitted a call once the cutoff had begun")
	assert.False(w.job.registered, "a refused call stays registered")
	close(release)
	<-done

	// A job outside a crew is never refused.
	j := NewJob(candidates.Job{}, nil)
	assert.True(j.Interruptible(func() {}))
	assert.True(j.Admit())
	j.Settled()
}
