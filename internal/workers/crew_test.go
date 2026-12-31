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
	"bytes"
	"context"
	"log/slog"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/internal/candidates"
	"github.com/microbus-io/dwarf/internal/turnstile"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// newCache returns a cache sized well past anything these tests push through it, so the bound is never
// what a test is accidentally measuring.
func newCache(t *testing.T) *candidates.Cache {
	t.Helper()
	c := &candidates.Cache{}
	c.Init(64) // capacity 128
	t.Cleanup(c.Close)
	return c
}

// newGate returns a real gate over a turnstile sized for shard 1, closed at test end. These tests
// deliberately use the production Gate rather than a fake: the crew's contract with it (Acquire blocks,
// blocking counts as idle and so stops growth, close is a stop signal) is exactly what is under test.
func newGate(t *testing.T, n int) *turnstile.Gate {
	t.Helper()
	s := turnstile.NewSet()
	s.Resize(1, n)
	t.Cleanup(s.Close)
	return s.Gate(1)
}

// newGateSet is newGate when the test needs to close the set itself, mid-run.
func newGateSet(t *testing.T, n int) (*turnstile.Set, *turnstile.Gate) {
	t.Helper()
	s := turnstile.NewSet()
	s.Resize(1, n)
	t.Cleanup(s.Close)
	return s, s.Gate(1)
}

// fill pushes n candidates onto shard 1 as a refill would.
func fill(c *candidates.Cache, n int) {
	batch := make([]candidates.Job, 0, n)
	for i := range n {
		batch = append(batch, candidates.Job{StepID: i + 1, Shard: 1})
	}
	c.Refill(1, batch, 100)
}

// eventually waits for cond, so a test never depends on goroutine scheduling order. The bound is a ceiling on a
// hang, stretched under -race.
func eventually(cond func() bool) bool {
	deadline := time.Now().Add(5 * time.Second * timeoutScale)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return cond()
}

func TestCrew_NewValidates(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	noop := func(context.Context, *Job) error { return nil }
	_, err := New(nil, newGate(t, 4), noop)
	assert.Error(err, "cache is required")
	_, err = New(&candidates.Cache{}, nil, noop)
	assert.Error(err, "gate is required")
	_, err = New(&candidates.Cache{}, newGate(t, 4), nil)
	assert.Error(err, "process is required")
}

// TestCrew_ProcessesEveryCandidate is the baseline: the resident set drains the cache and each candidate
// reaches the callback exactly once.
func TestCrew_ProcessesEveryCandidate(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	var mu sync.Mutex
	seen := map[int]int{}
	crew, err := New(c, newGate(t, 8), func(_ context.Context, j *Job) error {
		j.Release()
		mu.Lock()
		seen[j.StepID]++
		mu.Unlock()
		return nil
	})
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(4)

	fill(c, 20)
	crew.Start(context.Background(), 4)
	assert.True(eventually(func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) == 20
	}), "every candidate must reach the callback")

	c.Close()
	crew.Drain()
	mu.Lock()
	defer mu.Unlock()
	for id, n := range seen {
		assert.Equal(1, n, "step %d handled once", id)
	}
}

// TestCrew_SaturationDoesNotGrowThePool is the NEGATIVE half of the growth trigger, and it is the half that
// matters: it is the test whose absence let a measured runaway ship (~20% throughput lost on a saturated
// shard, a crew bloated to ~1,300 goroutines where ~512 sufficed).
//
// The property is that saturation must not grow the crew WITHOUT BOUND, and it is enforced with no capacity
// query at all: the crew spawns one worker, that worker blocks in Acquire, and blocking makes it count
// IDLE - which declines every subsequent check. So the overshoot is exactly one goroutine, permanently, and
// it is the one first in line for the next permit.
//
// Two residents hold both permits, so the assertion is 3: the crew that took the last candidate added its
// reserve, and the reserve cannot proceed. A build that read saturation as a reason to keep spawning fails
// here at Max (8), which is the runaway this test exists for.
func TestCrew_SaturationDoesNotGrowThePool(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	hold := make(chan struct{})
	var busy atomic.Int32
	// Two permits for two residents, so the crew starts fully committed with none to spare.
	set, gate := newGateSet(t, 2)
	crew, err := New(c, gate, func(_ context.Context, j *Job) error {
		busy.Add(1)
		<-hold // busy, and deliberately still HOLDING the permit: this is what saturation looks like
		return nil
	})
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(8)

	fill(c, 20)
	crew.Start(context.Background(), 2)
	assert.True(eventually(func() bool { return busy.Load() == 2 }), "both workers entered the callback")
	// Once the reserve queues at the gate, every goroutine is blocked - two in the callback holding both permits,
	// one waiting for a permit - and nothing more can pop, so nothing more can spawn: the crew is at rest.
	assert.True(eventually(func() bool { _, waiting := set.Snapshot(); return waiting[1] >= 1 }), "the reserve queues at the gate")
	_, waiting := set.Snapshot()
	assert.Equal(1, waiting[1], "one worker waits on the gate")
	assert.Equal(3, crew.Resident(),
		"saturation adds the one reserve worker and then stops, since that worker blocks on the gate")
	assert.True(crew.Idle() > 0, "the reserve is blocked on the gate, which is what declines further growth")

	close(hold)
	c.Close()
	crew.Drain()
}

// TestCrew_GrowsWhenNobodyIsFree is the positive half. A worker that RELEASES its permit and then blocks is
// the long-task shape - it holds nothing the crew is bounded on - so with work waiting, nobody parked, and
// the gate reporting room, the crew must add capacity up to Max.
//
// This is the case the previous trigger could not serve at any useful rate. It required every worker to be
// inside the handler SIMULTANEOUSLY, a coincidence whose probability decays exponentially in the crew size,
// so the crew grew only logarithmically in time and a long-task workload's throughput was capped at
// crew-size-over-task-duration no matter how much database capacity sat idle.
func TestCrew_GrowsWhenNobodyIsFree(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	hold := make(chan struct{})
	var inTask atomic.Int32
	crew, err := New(c, newGate(t, 8), func(_ context.Context, j *Job) error {
		j.Release() // the long call holds no permit - the ExecuteTask boundary
		inTask.Add(1)
		<-hold
		inTask.Add(-1)
		return nil
	})
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(6)

	fill(c, 20)
	crew.Start(context.Background(), 2)

	assert.True(eventually(func() bool { return crew.Resident() == 6 }),
		"work waiting with nobody free must grow the crew to Max, got %d resident", crew.Resident())
	assert.True(eventually(func() bool { return inTask.Load() == 6 }))

	close(hold)
	c.Close()
	crew.Drain()
	assert.Equal(0, crew.Idle(), "no worker is left parked once the cache closes")
}

// TestCrew_GrowthStopsWhenAWorkerIsParked pins the other half of the trigger: idleness, not busyness, is
// what stops growth. With more workers than work, somebody is always parked waiting, so the crew must sit
// still even though the gate has permits to spare and Max is far above.
//
// The work is in the cache before Start, so it also pins that Start counts its whole resident set idle before
// any of it runs: counted one spawn at a time, the first worker can take a candidate before the second is
// counted, read nobody idle, and grow the crew to 9.
func TestCrew_GrowthStopsWhenAWorkerIsParked(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	var handled atomic.Int32
	crew, err := New(c, newGate(t, 32), func(_ context.Context, j *Job) error {
		j.Release()
		handled.Add(1)
		return nil
	})
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(32)

	// Far more workers than candidates, so the cache drains at once and everyone parks.
	fill(c, 2)
	crew.Start(context.Background(), 8)
	assert.True(eventually(func() bool { return handled.Load() == 2 }))
	// Every worker idle with the cache empty is at rest: a spawn follows only a pop, and there is nothing to pop.
	assert.True(eventually(func() bool { return crew.Idle() == crew.Resident() }), "every worker is idle once work runs out")
	assert.Equal(8, crew.Resident(), "an idle peer means growth adds nothing")

	c.Close()
	crew.Drain()
}

// TestCrew_LostPopContinuesRatherThanExiting pins that a worker losing the race for a peeked candidate goes
// back for more instead of returning. A return here would shrink the crew below its resident set under exactly
// the contention that caused the race - and silently, since nothing else reports it.
//
// The lost pop is staged, not raced for. WaitForWork reserves the candidate it routes a worker to, so with one
// candidate only one worker is ever on its way and its pop cannot fail on its own. Holding the gate's only
// permit parks that worker between its reservation and its pop; the test then takes the candidate itself
// (Pop ignores reservations) and hands the permit over, so the worker's pop finds the partition empty.
func TestCrew_LostPopContinuesRatherThanExiting(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)
	set, gate := newGateSet(t, 1)

	var handled atomic.Int32
	crew, err := New(c, gate, func(_ context.Context, j *Job) error {
		j.Release()
		handled.Add(1)
		return nil
	})
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(8)

	ctx := context.Background()
	_, hold, _ := gate.Acquire(ctx, 1)
	crew.Start(ctx, 8)
	const rounds = 5
	lost := 0
	for range rounds {
		fill(c, 1)
		// A worker has reserved the candidate and is queued for the permit the test holds.
		if !assert.True(eventually(func() bool { _, waiting := set.Snapshot(); return waiting[1] == 1 }),
			"a worker queues for the held permit") {
			break
		}
		if _, ok := c.Pop(); !assert.True(ok, "the test takes the reserved candidate") {
			break
		}
		hold()
		// Handed the permit, the worker pops an empty partition and gives the permit back, which is what lets
		// this Acquire return: the lost pop has happened.
		_, hold, _ = gate.Acquire(ctx, 1)
		lost++
	}
	hold()
	assert.Equal(rounds, lost, "every round staged a lost pop")
	assert.Equal(int32(0), handled.Load(), "no lost pop reached the handler")
	assert.Equal(8, crew.Resident(), "a lost pop must not retire a worker")

	fill(c, 1)
	assert.True(eventually(func() bool { return handled.Load() == 1 }), "and the crew still serves")

	c.Close()
	crew.Drain()
}

// TestCrew_ReleaseIsBackstopped pins that a handler which never releases still gives its permit back. The
// permit's lifetime crosses the callback boundary (the crew acquires, the handler releases), so every early
// return and caught panic inside the handler is a leak path - and a leaked permit is PERMANENT, decaying
// admission until it stops. The crew's unconditional OnceFunc call on the way out is what closes it.
func TestCrew_ReleaseIsBackstopped(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	set, gate := newGateSet(t, 2)
	var handled atomic.Int32
	crew, err := New(c, gate, func(_ context.Context, j *Job) error {
		handled.Add(1)
		return nil // never releases, and on some rounds panics instead
	})
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(2)

	fill(c, 10)
	crew.Start(context.Background(), 2)
	assert.True(eventually(func() bool { return handled.Load() == 10 }),
		"a handler that never releases must not starve the crew of permits, handled %d of 10", handled.Load())

	c.Close()
	crew.Drain()
	avail, _ := set.Snapshot()
	assert.Equal(2, avail[1], "every permit is back")
}

// TestCrew_MaxIsRespectedAndLive pins that growth stops at Max and that lowering Max stops further growth
// without retiring goroutines that already exist.
func TestCrew_MaxIsRespectedAndLive(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	hold := make(chan struct{})
	var inTask atomic.Int32
	crew, err := New(c, newGate(t, 16), func(_ context.Context, j *Job) error {
		j.Release()
		inTask.Add(1)
		<-hold
		return nil
	})
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(3)

	fill(c, 20)
	crew.Start(context.Background(), 1)
	// Every resident in the callback, none idle, is at rest: nobody is left to pop, so nothing more can spawn. A
	// crew that grew past Max would keep a reserve idle and never reach it.
	assert.True(eventually(func() bool { return int(inTask.Load()) == crew.Resident() && crew.Idle() == 0 }),
		"every resident in the callback, got %d of %d", inTask.Load(), crew.Resident())
	assert.Equal(3, crew.Resident(), "growth stops at Max")

	// Lowering Max stops growth; it does not force a shrink. A crew above a lowered Max comes down only as
	// its own workers measure themselves surplus - here they are all inside the handler, so none does.
	crew.SetMax(1)
	assert.Equal(3, crew.Resident(), "lowering Max does not retire existing workers")

	close(hold)
	c.Close()
	crew.Drain()
}

// TestCrew_StartSpawnsNoMoreThanMax pins that even the resident set is capped, so a caller that asks for
// more residents than the ceiling gets the ceiling rather than an over-full crew.
func TestCrew_StartSpawnsNoMoreThanMax(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	crew, err := New(c, newGate(t, 4), func(_ context.Context, j *Job) error {
		j.Release()
		return nil
	})
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(2)
	crew.Start(context.Background(), 10)
	assert.Equal(2, crew.Resident())

	c.Close()
	crew.Drain()
}

// TestCrew_DrainRacesGrowthWithoutPanicking is the reason this package is separable at all: the shutdown
// protocol is subtle and is testable only in isolation. A WaitGroup.Add concurrent with a Wait
// PANICS, and a worker can try to spawn a peer at any instant, including while Drain is waiting. The
// spawnClosed flag, set under the same lock that guards the Add, is what makes it safe.
func TestCrew_DrainRacesGrowthWithoutPanicking(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	set, gate := newGateSet(t, 64)
	crew, err := New(c, gate, func(_ context.Context, j *Job) error {
		j.Release()
		time.Sleep(200 * time.Microsecond)
		return nil
	})
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(16)

	// Keep candidates arriving so workers keep taking work - and so keep hitting the spawn path - throughout.
	// The handler holds each worker just long enough that the crew is momentarily fully committed, which is
	// what makes the trigger fire: a handler that returned instantly would always leave a peer idle and the
	// crew would never grow at all.
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			fill(c, 64)
			time.Sleep(time.Millisecond)
		}
	}()
	crew.Start(context.Background(), 8)
	assert.True(eventually(func() bool { return crew.Resident() > 8 }), "the crew grew while spinning")

	// Drain while workers are still trying to spawn peers. Without the flag this panics.
	close(stop)
	c.Close()
	set.Close()
	crew.Drain()
}

// TestCrew_SpawnAfterDrainIsInert pins that a late spawn attempt adds nothing rather than joining a
// WaitGroup nobody waits on.
func TestCrew_SpawnAfterDrainIsInert(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	set, gate := newGateSet(t, 4)
	crew, err := New(c, gate, func(_ context.Context, j *Job) error {
		j.Release()
		return nil
	})
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(4)
	crew.Start(context.Background(), 1)
	c.Close()
	set.Close()
	crew.Drain()

	before := crew.Resident()
	crew.considerGrowth()
	assert.Equal(before, crew.Resident(), "the crew is closed to new goroutines")
}

// TestCrew_ClosedGateReleasesWorkers pins the second stop signal. A worker blocked on a permit is not
// blocked on the cache, so closing only the cache would leave Drain waiting on it forever.
func TestCrew_ClosedGateReleasesWorkers(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	set, gate := newGateSet(t, 1)
	entered := make(chan struct{}, 1)
	hold := make(chan struct{})
	crew, err := New(c, gate, func(_ context.Context, j *Job) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-hold // holds the only permit, so every peer blocks in Acquire
		return nil
	})
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(4)

	fill(c, 20)
	crew.Start(context.Background(), 4)
	<-entered
	// The peers are blocked in Acquire, which the cache's close cannot reach - that is the whole point of
	// the second stop signal, and it is what Drain below would hang on.
	assert.True(eventually(func() bool { return crew.Idle() == 3 }),
		"three peers wait on the one permit, got %d idle", crew.Idle())

	// Release the handler, then close BOTH signals: the cache frees whoever is parked, the gate frees
	// whoever is waiting on a permit.
	close(hold)
	c.Close()
	set.Close()
	crew.Drain() // hangs if the gate close is not a stop signal
}

// TestCrew_HandlerErrorAndPanicKeepTheWorkerAlive pins that neither an error nor a panic from the callback
// takes a goroutine down: the crew logs and goes back for the next candidate. A panic that escaped would
// kill the process, and a worker that exited on an error would silently shrink the crew.
func TestCrew_HandlerErrorAndPanicKeepTheWorkerAlive(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	var buf bytes.Buffer
	var handled atomic.Int32
	set, gate := newGateSet(t, 4)
	crew, err := New(c, gate, func(_ context.Context, j *Job) error {
		switch n := handled.Add(1); n {
		case 1:
			return errors.New("boom") // returns without releasing: the backstop must cover it
		case 2:
			panic("panic in the handler")
		}
		j.Release()
		return nil
	})
	if !assert.NoError(err) {
		return
	}
	crew.SetLogger(slog.New(slog.NewTextHandler(&buf, nil)))
	crew.SetMax(1)

	fill(c, 4)
	crew.Start(context.Background(), 1)
	assert.True(eventually(func() bool { return handled.Load() == 4 }),
		"one worker must survive both an error and a panic, handled %d of 4", handled.Load())
	assert.Equal(1, crew.Resident())

	c.Close()
	crew.Drain()
	assert.True(strings.Contains(buf.String(), "Processing candidate"))
	enterBack, _ := set.Snapshot()
	assert.Equal(4, enterBack[1], "the error and panic paths both gave their permit back")
}

// TestCrew_WorkArrivingWhileFullyCommittedStillGrows is what replaced the periodic growth check, and it
// pins the exact state that check existed for: work arrives when every worker is already committed to a
// long call, so NOBODY pops and no edge fires.
//
// It works without a cadence because the crew keeps a standing reserve of one. The worker that took the
// last candidate spawned a peer, that peer parked, and a parked worker is one WaitForWork can wake - so the
// arrival is noticed, the reserve pops, and the cascade takes over from there.
//
// Against a build where growth also required work to be waiting, this HANGS: taking the last candidate
// spawned nothing, the crew settled with zero parked workers, and the second batch had nobody to wake. That
// is the measured 130-candidates-against-96-workers stall, in miniature.
func TestCrew_WorkArrivingWhileFullyCommittedStillGrows(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	hold := make(chan struct{})
	var inTask atomic.Int32
	crew, err := New(c, newGate(t, 32), func(_ context.Context, j *Job) error {
		j.Release() // the long-call shape: holds no permit while it blocks
		inTask.Add(1)
		<-hold
		return nil
	})
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(16)

	// Exactly as many candidates as residents, so the crew consumes the batch and is fully committed with
	// the cache EMPTY - a resting state that must still leave a worker parked.
	fill(c, 2)
	crew.Start(context.Background(), 2)
	assert.True(eventually(func() bool { return inTask.Load() == 2 }), "both residents are in the long call")
	assert.True(eventually(func() bool { return crew.Idle() > 0 }),
		"a reserve worker exists even though the cache is empty and every other worker is committed")

	// Work arrives with every original worker still blocked. Nothing pops it but the reserve.
	fill(c, 8)
	assert.True(eventually(func() bool { return inTask.Load() == 10 }),
		"work arriving while fully committed must still be served, got %d in task", inTask.Load())

	close(hold)
	c.Close()
	crew.Drain()
}

// feed keeps shard 1 supplied until the returned stop is called. It is not scaffolding for its own sake:
// retirement is evaluated when a worker comes round the top of its loop, so a surplus worker decides only
// because SOMETHING wakes it - in the engine, a piston's cycle refilling the partition. A test that let the
// cache go quiet would be measuring a crew that never gets asked, which is the one state the rule cannot
// cover and does not claim to.
//
// ONE candidate per refill is the setting the shrink tests want. Refill broadcasts, so every worker wakes
// and comes round to its check, but only one can pop - so the rest reach the check having taken nothing,
// and no pop ever leaves idle at zero. That is what keeps GROWTH out of a measurement about shrinking.
func feed(c *candidates.Cache, n int) (stop func()) {
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-done:
				return
			default:
			}
			fill(c, n)
			time.Sleep(time.Millisecond)
		}
	}()
	// stop WAITS for the goroutine, so a caller that has stopped the supply can rely on no further candidate
	// arriving. round below depends on exactly that.
	return sync.OnceFunc(func() { close(done); <-stopped })
}

// fakeClock is the crew's injected time source under test. Advancing it is what turns retirement from
// something a test waits out into something it drives: with the clock still, a worker's window can only
// elapse when the test says so, so each Advance past the window is exactly ONE verdict per worker (the
// verdict resets that worker's window to the same still instant, so the next pass reads zero elapsed).
//
// It is an atomic because every worker reads it and the test writes it.
type fakeClock struct{ nanos atomic.Int64 }

func newFakeClock() *fakeClock {
	f := &fakeClock{}
	f.nanos.Store(time.Now().UnixNano())
	return f
}

func (f *fakeClock) Now() time.Time          { return time.Unix(0, f.nanos.Load()) }
func (f *fakeClock) Advance(d time.Duration) { f.nanos.Add(int64(d)) }

// retireOn wires a crew to a still clock with a 1-minute window, and returns it. Nothing retires until a
// test advances past the window, so growth phases are unperturbed by the rule under test.
func retireOn(crew *Crew) *fakeClock {
	clk := newFakeClock()
	crew.now = clk.Now
	crew.retireWindow = time.Minute
	return clk
}

// shrinkPermits is the gate the shrink tests give their crew, every permit of which round takes to hold it still.
const shrinkPermits = 64

// round drives exactly ONE retirement verdict per worker, and returns the replacement supply stop.
//
// The quiesce is not tidiness, it is the correctness of the round. A worker caught inside the busy bracket
// when the clock jumps banks the WHOLE jump as busy time, reads a fraction of 1, and silently skips the
// verdict this round was meant to give it - which shows up much later as a count short by one. So: stop the
// supply (feed's stop waits, so nothing more can arrive), empty the cache, and take every
// permit of the gate. A worker takes its permit before its candidate and holds it at least until its callback begins,
// so with every permit the test's no worker is between the two, and none can take another: once every worker
// reads idle, none is inside the bracket or can enter it, and only then does time move. Supply resumes
// afterwards because a parked worker reaches its check only when something wakes it.
//
// A worker counts idle from its spawn, before its goroutine opens its window, so one not yet running when time
// moves opens its window after the jump and draws no coin this round. The caller has every worker started first:
// inside the blocker's handler at once, which only a running worker reaches.
//
// Growth is held off until the returned stop, by pinning Max to Min. A peer spawned after the jump opens its
// window at the jumped instant, so the still clock never gives it a verdict and the crew rests one high. The
// wake supply is enough to spawn one: a crew down to its last few workers can have all of them holding a
// candidate at once, which leaves nobody idle - the growth trigger, working as designed. Lowering Max
// retires nothing, so the shrink under test is untouched.
func round(t *testing.T, crew *Crew, c *candidates.Cache, clk *fakeClock, stop func()) func() {
	t.Helper()
	stop()
	ceiling := crew.Max()
	crew.SetMax(crew.Min())
	c.Refill(1, nil, 100) // wholesale: the partition is emptied, and nobody woken
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second*timeoutScale)
	defer cancel()
	for range shrinkPermits {
		_, release, ok := crew.gate.Acquire(ctx, 1)
		if !ok {
			t.Fatal("the test never held every permit")
		}
		defer release()
	}
	if !eventually(func() bool { return crew.Idle() == crew.Resident() }) {
		t.Fatalf("crew never quiesced: %d idle of %d resident", crew.Idle(), crew.Resident())
	}
	clk.Advance(2 * time.Minute)
	stopWake := feed(c, 1)
	return sync.OnceFunc(func() {
		stopWake()
		crew.SetMax(ceiling)
	})
}

// rests waits for a round's verdicts to take effect, and asserts where the crew comes to rest. Each worker reaches
// one verdict a round, drawing the coin (rolls counts the draws), so the round is over once rolls reaches
// wantRolls and the crew is down to want - a correct crew reaches want only at the end, and draws no more after,
// every window reset to the still instant. The draws and the size are asserted together, never a size the crew
// merely passes through: a broken floor descends past want, and a window never reset draws again on every pass.
//
// The draws are counted only once more candidates than workers have been popped since the rest, by pigeonhole a
// worker's second pop: it came round its check in between, which a window never reset makes a fresh verdict. Read at
// the rest itself, the count misses that draw whenever no worker has come round yet - draws arrive a refill apart.
func rests(t *testing.T, crew *Crew, b *blocker, rolls *atomic.Int64, wantRolls int64, want int, msg string) {
	t.Helper()
	assert := testarossa.For(t)
	assert.True(eventually(func() bool { return rolls.Load() >= wantRolls && crew.Resident() == want }),
		"%s: %d resident after %d draws, awaiting %d after %d", msg, crew.Resident(), rolls.Load(), want, wantRolls)
	popped := b.calls.Load()
	assert.True(eventually(func() bool { return b.calls.Load() > popped+int64(want) }),
		"%s: the workers never came round again: %d pops since the rest", msg, b.calls.Load()-popped)
	assert.Equal(wantRolls, rolls.Load(), "%s: one draw a worker", msg)
}

// settles waits for the crew to stop changing size and returns where it came to REST. Only for a crew a correct
// build holds still, since a pause mid-shrink reads as a rest; a shrink is asserted with rests.
//
// Every assertion about a shrink must be made on the resting size, never on a value the crew merely passes
// through. A build with a broken floor descends past the right answer on its way to zero, and a build that
// never resets a worker's window lets every pass be a fresh verdict - both visit the correct count in
// transit, so an assertion that only has to observe it once passes against either.
func settles(crew *Crew) int {
	last, stable := -1, 0
	deadline := time.Now().Add(5 * time.Second * timeoutScale)
	for time.Now().Before(deadline) {
		if n := crew.Resident(); n != last {
			last, stable = n, 0
		} else if stable++; stable >= 25 {
			return n
		}
		time.Sleep(2 * time.Millisecond)
	}
	return crew.Resident()
}

// blocker is a process func that parks in the handler while armed, so a test can hold the whole crew inside
// the busy region and advance the clock underneath it. Disarmed, the handler returns at once and accrues
// exactly zero busy time against a still clock - which is what a surplus worker looks like, exactly.
type blocker struct {
	ch     atomic.Pointer[chan struct{}]
	inTask atomic.Int32
	peak   atomic.Int32
	calls  atomic.Int64 // every candidate handed to process, held or not
}

func (b *blocker) arm() { ch := make(chan struct{}); b.ch.Store(&ch) }
func (b *blocker) release() {
	if ch := b.ch.Swap(nil); ch != nil {
		close(*ch)
	}
}

func (b *blocker) process(_ context.Context, j *Job) error {
	j.Release()
	b.calls.Add(1)
	ch := b.ch.Load()
	if ch == nil {
		return nil
	}
	n := b.inTask.Add(1)
	for {
		p := b.peak.Load()
		if n <= p || b.peak.CompareAndSwap(p, n) {
			break
		}
	}
	<-*ch
	b.inTask.Add(-1)
	return nil
}

// TestCrew_SurplusRetiresAndTheCrewGrowsAgain is the whole retirement cycle, and its third phase is the one
// that matters most. resident gates spawning, so a crew that retired goroutines without decrementing it
// would believe it still held them and WOULD NEVER GROW AGAIN - silently, and only once load returned. Max
// is deliberately set to what phase 1 grows to, so that bug is what phase 3 measures: without the decrement
// the crew sits pinned at Min with resident reading Max, and the peak never leaves 2.
//
// Growth is asserted on the peak count inside the handler rather than on Resident for the same reason:
// Resident is the very bookkeeping the failure corrupts, so an assertion on it passes against the build
// this test exists to catch.
func TestCrew_SurplusRetiresAndTheCrewGrowsAgain(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	var b blocker
	b.arm()
	crew, err := New(c, newGate(t, shrinkPermits), b.process)
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(16)
	clk := retireOn(crew)
	crew.retireChance = 1 // the coin is not what this test is about
	var rolls atomic.Int64
	crew.roll = func() float64 { rolls.Add(1); return 0 }

	stop := feed(c, 64)
	defer stop()
	crew.Start(context.Background(), 2)

	// Phase 1 - workers park in the handler still holding their candidate, so nobody is idle and the crew
	// grows to its ceiling. The clock is still, so nothing can retire while it does.
	assert.True(eventually(func() bool { return crew.Resident() == 16 }),
		"long tasks must grow the crew to Max, got %d", crew.Resident())
	assert.True(eventually(func() bool { return b.inTask.Load() == 16 }),
		"those must be real goroutines in the handler, got %d", b.inTask.Load())
	b.release()

	// Phase 2 - the same offered work, now instant, so every worker accrues zero busy against a still clock.
	// One round is one verdict each, and with a certain coin that is the whole surplus.
	stop = round(t, crew, c, clk, stop)
	rests(t, crew, &b, &rolls, 16, 2, "an idle surplus must come to rest at Min")

	// Phase 3 - load returns, with Max still binding at 16 and the clock still (so no further verdicts).
	b.peak.Store(0)
	b.arm()
	stop()
	stop = feed(c, 64)
	assert.True(eventually(func() bool { return b.peak.Load() >= 8 }),
		"a crew that has retired must still be able to grow, peaked at %d", b.peak.Load())
	b.release()

	stop()
	c.Close()
	crew.Drain()
	assert.Equal(0, crew.Resident(), "every exit decrements resident, drain included")
}

// TestCrew_LongTasksDoNotRetire is why the rule measures TIME rather than items, and it is the negative half
// without which the whole design is unsound. These workers handle a handful of candidates per window against
// thousands for a no-op worker, so any "items handled below X" rule retires precisely the crew that
// grow-on-demand deliberately created for long tasks. A busy FRACTION is duration-independent.
//
// The whole crew is held inside the handler while the clock moves under it, so every worker's busy time IS
// its elapsed window - a fraction of exactly 1, with no sleeping and nothing to race.
func TestCrew_LongTasksDoNotRetire(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	var b blocker
	b.arm()
	crew, err := New(c, newGate(t, 64), b.process)
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(8)
	clk := retireOn(crew)
	crew.retireChance = 1
	crew.retireThreshold = 1 // only a worker busy for its ENTIRE window survives, which is the claim

	fill(c, 8)
	crew.Start(context.Background(), 2)
	assert.True(eventually(func() bool { return b.inTask.Load() == 8 }),
		"every worker is inside a long task, got %d", b.inTask.Load())

	// A whole window passes with every worker holding its candidate. This is the one place the clock moves
	// WITHOUT quiescing first, and deliberately: banking the jump as busy time is precisely the reading
	// under test.
	clk.Advance(2 * time.Minute)
	b.release()

	assert.True(eventually(func() bool { return crew.Idle() == 8 }), "every worker came back round")
	assert.Equal(8, settles(crew), "a crew busy for its whole window must not retire")

	c.Close()
	crew.Drain()
}

// TestCrew_RetirementNeverGoesBelowMin pins the guard that keeps a quiet engine from shrinking to nothing
// and then stalling on the first arrival. Every worker here reads surplus and the coin always says go, so
// Min is the only thing holding the crew up.
func TestCrew_RetirementNeverGoesBelowMin(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	var b blocker
	b.arm()
	crew, err := New(c, newGate(t, shrinkPermits), b.process)
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(32)
	clk := retireOn(crew)
	crew.retireChance = 1
	crew.retireThreshold = 1 // every worker reads surplus
	var rolls atomic.Int64
	crew.roll = func() float64 { rolls.Add(1); return 0 }

	stop := feed(c, 64)
	defer stop()
	crew.Start(context.Background(), 6)
	assert.Equal(6, crew.Min(), "Start's resident set is Min")
	assert.True(eventually(func() bool { return crew.Resident() == 32 }), "grow well above Min first")
	assert.True(eventually(func() bool { return b.inTask.Load() == 32 }), "every worker has started: %d in the handler", b.inTask.Load())
	b.release()

	// Several rounds, each a verdict for every survivor. The first takes the whole surplus; the rest find
	// the crew already at Min and must take nobody. The assertion is on where it RESTS, because a build
	// without the guard descends straight past 6 on its way to zero.
	draws := int64(0)
	for _, workers := range []int64{32, 6, 6} {
		draws += workers
		stop = round(t, crew, c, clk, stop)
		rests(t, crew, &b, &rolls, draws, 6, "retirement must come to rest at Min and never cross it")
	}

	stop()
	c.Close()
	crew.Drain()
}

// TestCrew_TheCoinFlipCanDeclineRetirement pins that the probability is genuinely consulted rather than
// decorative. A build that ignored it would pass every other test here.
func TestCrew_TheCoinFlipCanDeclineRetirement(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	var b blocker
	b.arm()
	crew, err := New(c, newGate(t, shrinkPermits), b.process)
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(8)
	clk := retireOn(crew)
	crew.retireThreshold = 1 // every worker reads surplus...
	crew.retireChance = 0    // ...and the coin never lets one go.

	stop := feed(c, 64)
	defer stop()
	// Start SMALL and grow, so the crew sits well above Min - otherwise Min would be what held it up and
	// this would pass against a build that ignored the coin entirely.
	crew.Start(context.Background(), 2)
	assert.True(eventually(func() bool { return crew.Resident() == 8 }),
		"the crew must grow above Min first, got %d", crew.Resident())
	assert.True(eventually(func() bool { return b.inTask.Load() == 8 }), "every worker has started: %d in the handler", b.inTask.Load())
	b.release()

	var rolls atomic.Int64
	crew.roll = func() float64 { rolls.Add(1); return 0 } // 0 is the LOWEST roll there is, and 0 >= 0
	for draws := int64(8); draws <= 24; draws += 8 {
		stop = round(t, crew, c, clk, stop)
		rests(t, crew, &b, &rolls, draws, 8, "a zero chance must retire nobody")
	}

	stop()
	c.Close()
	crew.Drain()
}

// TestCrew_TheCoinFlipShrinksOnlyPartOfTheSurplus is what the coin is FOR, and it is unobservable without
// both injections. Every worker measures the same load and reaches the same verdict at the same instant, so
// a deterministic rule takes the entire surplus in one go and the next arrival finds nobody but Min. The
// flip turns that one verdict into a partial shrink, and the window then makes the survivors re-measure a
// changed world before anyone decides again.
//
// The clock makes a round discrete - exactly one verdict per worker per Advance - and the injected coin
// makes the proportion exact rather than statistical, so this asserts counts and not tendencies. round
// keeps growth out.
func TestCrew_TheCoinFlipShrinksOnlyPartOfTheSurplus(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)

	var b blocker
	b.arm()
	crew, err := New(c, newGate(t, shrinkPermits), b.process)
	if !assert.NoError(err) {
		return
	}
	crew.SetMax(16)
	clk := retireOn(crew)
	crew.retireThreshold = 1 // every worker reads surplus, every round
	crew.retireChance = 0.25

	// Exactly one roll in four comes up under the chance. Concurrency-safe and order-independent: what the
	// assertions below turn on is how many rolls were drawn, never which worker drew which.
	var rolls atomic.Int64
	crew.roll = func() float64 {
		if rolls.Add(1)%4 == 0 {
			return 0.1 // under 0.25 - this worker goes
		}
		return 0.9
	}

	stop := feed(c, 64)
	defer stop()
	crew.Start(context.Background(), 4)
	assert.True(eventually(func() bool { return crew.Resident() == 16 }), "grow to Max first")
	assert.True(eventually(func() bool { return b.inTask.Load() == 16 }), "every worker has started: %d in the handler", b.inTask.Load())
	b.release()

	// Round one: 16 verdicts, a quarter of them fatal. The crew must come down - and must NOT collapse.
	stop = round(t, crew, c, clk, stop)
	rests(t, crew, &b, &rolls, 16, 12, "one verdict must take a QUARTER of the surplus and then STOP")
	assert.True(crew.Resident() > crew.Min(),
		"and must leave the crew well above Min - a cliff is what the coin exists to prevent")

	// Round two: the survivors re-measure and a quarter of THOSE go. That is the hysteresis - a shrink is
	// spread across rounds, each priced on a fresh measurement, rather than settled in one.
	stop = round(t, crew, c, clk, stop)
	rests(t, crew, &b, &rolls, 28, 9, "the next round takes a quarter of the survivors")

	stop()
	c.Close()
	crew.Drain()
}

// TestCrew_TheLastIdleWorkerStays gives a verdict to retire to the one worker that is idle while all others are in long
// tasks. If it went, nobody would be left to take the next candidate, and only a take grows the crew.
func TestCrew_TheLastIdleWorkerStays(t *testing.T) {
	t.Parallel()
	one := func(id int) []candidates.Job { return []candidates.Job{{StepID: id, Shard: 1}} }
	for name, tc := range map[string]struct {
		max int
		// wake brings the idle worker round to its verdict, which comes after its window has passed.
		wake func(c *candidates.Cache, set *turnstile.Set, gate *turnstile.Gate)
	}{
		// It wakes, and a Refill replaces the candidate before it takes it.
		"after a lost pop": {max: 8, wake: func(c *candidates.Cache, set *turnstile.Set, gate *turnstile.Gate) {
			_, release, _ := gate.Acquire(context.Background(), 1)
			c.Refill(1, one(100), math.MaxInt)
			eventually(func() bool { _, waiting := set.Snapshot(); return waiting[1] == 1 })
			c.Refill(1, nil, math.MaxInt)
			release()
		}},
		// It finishes a short job that, at Max, it took without starting a reserve.
		"at Max": {max: 3, wake: func(c *candidates.Cache, _ *turnstile.Set, _ *turnstile.Gate) {
			c.Refill(1, one(100), math.MaxInt)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			c := newCache(t)
			set, gate := newGateSet(t, 1)
			hold := make(chan struct{})
			var long, short atomic.Int32
			crew, err := New(c, gate, func(_ context.Context, j *Job) error {
				j.Release()
				if j.StepID < 100 {
					long.Add(1)
					<-hold
				} else {
					short.Add(1)
				}
				return nil
			})
			assert.MustNoError(err)
			clk := retireOn(crew)
			var rolls atomic.Int32
			crew.roll = func() float64 { rolls.Add(1); return 0 } // the coin always says go
			crew.SetMax(tc.max)
			crew.Start(context.Background(), 1)
			for n := int32(1); n <= 2; n++ {
				c.Refill(1, one(int(n)), math.MaxInt)
				assert.True(eventually(func() bool { return long.Load() == n && crew.Resident() == int(n)+1 && crew.Idle() == 1 }))
			}
			// Once the reserve is listed, its window is open.
			assert.True(eventually(func() bool { return listed(crew) == 3 }))
			clk.Advance(crew.retireWindow)
			tc.wake(c, set, gate)
			assert.True(eventually(func() bool { return rolls.Load() == 1 }), "the idle worker's verdict")

			served := short.Load()
			c.Refill(1, one(101), math.MaxInt)
			assert.True(eventually(func() bool { return short.Load() > served }), "served while the others are busy")
			assert.Equal(int32(2), long.Load())
			assert.True(crew.Resident() >= 3, "got %d", crew.Resident())
			close(hold)
			c.Close()
			crew.Drain()
			assert.Equal(0, crew.Resident())
			assert.Equal(0, crew.Idle())
		})
	}
}

// listed is how many goroutines of the crew have started.
func listed(crew *Crew) int {
	crew.workersMu.Lock()
	defer crew.workersMu.Unlock()
	return len(crew.workers)
}

// TestCrew_RaisingMaxGrowsABusyCrew raises Max while every worker is in a long task, so none is left to grow the crew.
func TestCrew_RaisingMaxGrowsABusyCrew(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)
	hold := make(chan struct{})
	var inTask atomic.Int32
	crew, err := New(c, newGate(t, 32), func(_ context.Context, j *Job) error {
		j.Release()
		inTask.Add(1)
		<-hold
		return nil
	})
	assert.MustNoError(err)
	crew.SetMax(2)
	assert.Equal(0, crew.Resident(), "SetMax starts nothing before Start")
	crew.Start(context.Background(), 2)
	fill(c, 6)
	assert.True(eventually(func() bool { return inTask.Load() == 2 && crew.Idle() == 0 }))
	crew.SetMax(8)
	assert.True(eventually(func() bool { return inTask.Load() == 6 }), "got %d in the callback", inTask.Load())
	close(hold)
	c.Close()
	crew.Drain()
	crew.SetMax(16)
	assert.Equal(0, crew.Resident(), "nor after Drain")
}

// TestCrew_SettersTakeAnyValue pins that a Max past the counter's width is a large Max, not a negative one, and that a
// nil observer removes the one set.
func TestCrew_SettersTakeAnyValue(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	c := newCache(t)
	var processed atomic.Int32
	crew, err := New(c, newGate(t, 2), func(_ context.Context, j *Job) error {
		j.Release()
		processed.Add(1)
		return nil
	})
	assert.MustNoError(err)
	var observed atomic.Int32
	crew.SetGateWaitObserver(func(int, time.Duration) { observed.Add(1) })
	crew.SetGateWaitObserver(nil)
	crew.SetMax(math.MaxInt)
	assert.Equal(math.MaxInt32, crew.Max())
	fill(c, 3)
	crew.Start(context.Background(), 1)
	assert.True(eventually(func() bool { return processed.Load() == 3 }), "processed %d", processed.Load())
	assert.Equal(int32(0), observed.Load())
	c.Close()
	crew.Drain()
}
