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

// Package workers holds the goroutines that process step candidates: a [Crew] that takes candidates from the cache and
// hands each to one callback. Which candidates are in the cache is decided elsewhere.
//
// The crew knows nothing about steps, flows or databases. It decides how many goroutines exist and shuts them down in
// order. What processing a candidate means is the caller's, passed in as a function.
//
//	crew, err := workers.New(cache, gate, process)
//	crew.SetMax(ceiling) // before Start: without it, nothing starts
//	crew.Start(ctx, resident)
//	...
//	cache.Close() // releases the goroutines that wait for work
//	gate.Close()  // however the caller closes its gate: releases the goroutines that wait for a permit
//	crew.Drain()
//
// The crew grows on demand. If a worker takes a candidate and no other worker is left idle, it starts one more, up to
// Max. It shrinks the same way: a worker that held a candidate for less than half of the last two minutes exits with a
// chance of one in four, but never below Min.
//
// The gate belongs to the caller, and bounds work on a resource that the crew knows nothing about. A worker takes a
// permit before it takes a candidate, and the callback hands the permit back when it is done with the resource. A
// worker that waits for a permit counts as idle, so the crew stops growing while the gate is full.
//
// The cache and the gate stop the crew, not ctx: close both, in that order, then call Drain. Every Set method,
// Interrupt and every getter are safe to call from any goroutine at any time. Start and Drain must not overlap.
//
// A callback can register one call at a time as interruptible ([Job.Interruptible]). [Crew.Interrupt] cancels every
// call registered so and refuses later ones. It stops calls in flight, but does not stop the crew.
package workers

import (
	"context"
	"log/slog"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/microbus-io/dwarf/internal/candidates"
	"github.com/microbus-io/errors"
)

// There is deliberately no periodic growth check. A cadence was needed only while `idle == 0` could be a
// RESTING state: growth also required work to be waiting, so a crew that took the last candidate settled
// with nobody parked, and the next arrival had no one to wake and fired no edge (measured: 130 candidates
// against a 96-worker resident set stalled at 96). Spawning whenever idle reaches zero makes zero transient
// instead below Max, so a parked worker is there to be woken: the last idle one never retires (retire). At Max it can rest
// at zero, and the first worker to finish, or a raised Max, ends that. Pinned by
// TestCrew_WorkArrivingWhileFullyCommittedStillGrows and TestCrew_TheLastIdleWorkerStays.

// ProcessFunc handles one candidate, the job j. It is called on a goroutine of the crew, for many jobs at once. An
// error is logged and a panic is caught and logged, and in both cases the goroutine goes on to the next candidate. The
// function must return, and must not end its goroutine with runtime.Goexit, as FailNow of a test does.
//
// ctx is the context that the gate returned, derived from the one given to Start. It is not cancelled when the crew
// stops, unless the caller cancels it.
//
// Call j.Release to hand the permit back as soon as the work no longer holds the resource that the gate bounds,
// typically just before a long call. It is safe to call more than once, and if you never call it, the crew does once
// the function returns.
type ProcessFunc func(ctx context.Context, j *Job) error

// Gate bounds how many goroutines may work at once against a resource of the caller's choice. The crew takes a permit
// before it takes a candidate from the cache. It must be safe for concurrent use.
//
// Acquire waits for a permit on the shard. It returns ok false only once the gate has closed, which stops the worker,
// and the close must release every worker that waits. The crew passes the returned context to the callback in place of
// the one it was given, so a gate can attach what it wants the callback to have. A gate with nothing to attach returns
// ctx itself.
//
// TryAcquire is Acquire without the wait. If the shard has no permit to give right now, it returns acquired false and
// holds nothing. The worker then tries other shards that have work, and waits in Acquire only if none that it tried has
// a permit. ok is false only once the gate has closed.
//
// release hands the permit back. The crew calls it once for each permit, and not at all if ok or acquired is false.
//
// Let Acquire block rather than return without a permit: the crew reads a worker that waits there as idle, which is
// what stops its growth when the resource is saturated.
type Gate interface {
	Acquire(ctx context.Context, shard int) (gated context.Context, release func(), ok bool)
	TryAcquire(ctx context.Context, shard int) (gated context.Context, release func(), acquired, ok bool)
}

// maxReroutes bounds how many other shards a worker tries before it waits on the one it holds a reservation
// for. Each try is a lock and a map walk, and a fleet whose every shard is out of permits gains nothing from
// a longer walk.
const maxReroutes = 8

// Crew is a set of goroutines that grows on demand and takes candidates from one cache through one gate. Create it with
// [New].
//
// Every Set method, Interrupt and every getter are safe to call from any goroutine at any time. Start and Drain must
// not overlap.
type Crew struct {
	// cache is the candidate source, and its close is what ends every goroutine - see Start.
	cache *candidates.Cache
	// gate bounds concurrent work against the resource the caller cares about.
	gate Gate
	// process handles one popped candidate. What that means is entirely the caller's.
	process ProcessFunc

	// max is the ceiling the crew may grow to, read on every spawn decision rather than captured so a
	// caller that re-derives it takes effect at once. See SetMax.
	max atomic.Int32
	// min is the floor retirement may not cross - the resident set Start was given. Not a setter: it is
	// what the caller already said it wants running unconditionally.
	min atomic.Int32
	// resident is how many goroutines exist. It is BOOKKEEPING plus the two bound checks, not a decision
	// input: what governs growth is idleness and the gate, and what governs retirement is a worker's own
	// busy fraction. EVERY exit decrements it - see work. It must, or a crew that retired most of its
	// goroutines would still believe it holds them and would never spawn again.
	resident atomic.Int32
	// idle is how many goroutines are NOT currently holding a candidate. Zero means the crew is fully
	// committed - nobody is left to take the next one - which is the growth signal.
	//
	// "Not holding a candidate" is deliberately wider than "parked waiting for work", and each of the three
	// states it covers is a worker that will take the next candidate without help, so none is a reason to
	// add another goroutine:
	//   - parked in WaitForWork,
	//   - blocked in the gate's Acquire (it proceeds the moment the gate lets it),
	//   - SPAWNED BUT NOT YET RUNNING. spawn increments this BEFORE any goroutine exists, Start's whole
	//     resident set at once, and it must: a worker that takes a candidate while a peer is still uncounted
	//     reads the crew as fully committed, so Start itself trips the trigger and over-spawns.
	//
	// DO NOT move this to a counter the CALLER maintains around its own off-resource call. Correctness then
	// rests on where the caller puts a brace, and one line too many - wrapping the wait for a database
	// connection - makes saturation read as idleness: measured at ~20% throughput on a saturated 8-vCPU
	// shard (2,902 vs 3,523 steps/s), with ~1,300 goroutines where ~512 sufficed.
	idle atomic.Int32
	// gateWait is an optional observer of how long Acquire blocked. A pointer-to-func in an atomic so
	// it can be set before Start without a lock and read on the hot path without one; nil means unset.
	gateWait atomic.Pointer[func(shard int, waited time.Duration)]
	// spawnLock guards spawnClosed and the resident count against the WaitGroup.Add inside spawn, so the
	// two cannot be observed apart.
	spawnLock sync.Mutex
	// spawnClosed is set under spawnLock before Drain waits on the group. A WaitGroup.Add concurrent with
	// a Wait is a PANIC, and a worker can spawn a peer at any moment, so a flag checked under the same
	// lock that guards the Add - not a counter comparison - is what makes shutdown safe.
	spawnClosed bool
	// group is every goroutine this crew has spawned; Drain waits on it.
	group sync.WaitGroup

	// runCtx is the context Start was given, held because a spawn can happen long afterwards - from a
	// worker taking the last free candidate - and the new goroutine needs the same lifetime as its peers.
	runCtx context.Context

	// The retirement policy, set in New. Plain fields, not atomics, because they are written once before any
	// goroutine exists and only read afterwards - a same-package test rewrites them before Start, which
	// happens-before every worker that reads them. They are POLICY, not configuration: there is no setter,
	// because the rule self-scales and Min and Max already bound it from both ends.

	// retireWindow is how long a worker measures itself over before it may decide. Also the debounce that
	// makes a shrink partial: survivors re-measure a changed world before anyone decides again.
	retireWindow time.Duration
	// retireThreshold is the busy fraction at or above which a worker keeps its place. It sets the
	// equilibrium directly - crew settles at required_concurrency / threshold.
	retireThreshold float64
	// retireChance is the probability a worker under the threshold actually goes. Below 1 so one shared
	// verdict cannot take the whole surplus at once.
	retireChance float64

	// The crew's two ambient dependencies, injected for the same reason anything else here is: a seam inside
	// pure logic would mean a dependency should have been injected instead. There is no I/O to fault, so
	// these are the only things a test cannot otherwise control. Same lifetime rule as the policy above -
	// written in New, read by workers.

	// now is the ONLY source of time in this package, instrumentation included. Injected so a test can drive
	// the retirement window in discrete rounds rather than waiting out wall clock.
	now func() time.Time
	// roll draws the retirement coin, in [0,1). Injected so a test can make a partial shrink exact instead
	// of statistical. MUST be safe for concurrent use - every worker calls it, unsynchronized.
	roll func() float64

	// logger is swapped atomically because SetLogger may be called while goroutines are running.
	logger atomic.Pointer[slog.Logger]

	// workers is every goroutine of this crew, for Interrupt to walk; workersMu guards it. Taken when a goroutine
	// starts and exits and by Interrupt, never per job.
	workersMu sync.Mutex
	workers   map[*worker]struct{}
	// interrupting is set by Interrupt, never cleared. Interruptible reads it after registering a call.
	interrupting atomic.Bool
}

// New returns a crew over a cache, the gate that bounds its work, and the callback that handles each candidate. All
// three are required, and the cache must have been initialized before Start. Nothing runs until Start, and Max is 0
// until SetMax.
func New(cache *candidates.Cache, gate Gate, process ProcessFunc) (*Crew, error) {
	if cache == nil {
		return nil, errors.New("cache is required")
	}
	if gate == nil {
		return nil, errors.New("gate is required")
	}
	if process == nil {
		return nil, errors.New("process is required")
	}
	c := &Crew{
		cache:           cache,
		gate:            gate,
		process:         process,
		retireWindow:    2 * time.Minute,
		retireThreshold: 0.5,
		retireChance:    0.25,
		now:             time.Now,
		roll:            rand.Float64, // the global source: safe for concurrent use, unlike a *rand.Rand
		workers:         map[*worker]struct{}{},
	}
	c.SetLogger(nil)
	return c, nil
}

// SetMax sets how many goroutines the crew may grow to. Call it before Start, since the crew starts with a Max of 0, at
// which nothing runs. A negative n counts as 0, and one over math.MaxInt32 as that.
//
// It can be changed at any time. A running crew whose workers are all busy starts one more at once if a raised Max
// allows it, and grows from there. Lowering Max ends no goroutine: the crew stops growing, and comes down as its
// workers find too little to do, but never below Min.
func (c *Crew) SetMax(n int) {
	c.max.Store(int32(min(max(0, n), math.MaxInt32)))
	// A crew that stood at the old Max can have nobody idle, and so nobody to take a candidate and grow it. A crew that
	// is not running has no residents: Start spawns those.
	if c.resident.Load() > 0 {
		c.considerGrowth()
	}
}

// Max is how many goroutines the crew may grow to, as last given to SetMax.
func (c *Crew) Max() int { return int(c.max.Load()) }

// Resident is how many goroutines exist. It rises on demand and falls as surplus workers exit. While the crew runs, it
// does not fall below Min, unless Max was lower than Min at Start. It is 0 after Drain.
func (c *Crew) Resident() int { return int(c.resident.Load()) }

// Min is the number of goroutines below which no worker exits for lack of work: the resident count given to Start.
func (c *Crew) Min() int { return int(c.min.Load()) }

// Idle is how many goroutines hold no candidate: those that wait for work, those that wait for a permit, and those just
// started.
func (c *Crew) Idle() int { return int(c.idle.Load()) }

// SetGateWaitObserver sets a function to call each time a worker gets a permit, with the shard it got the permit on and
// how long that took, including the time spent on other shards that had none to give. It is called for every permit,
// also for one that took no wait, and for one whose worker then finds the candidate gone. Without an observer, nothing
// is reported.
//
// f runs on the worker's goroutine before the worker takes a candidate, so it must not block. It must not panic either:
// unlike a panic in the callback, one here is not caught. A nil f removes the observer.
func (c *Crew) SetGateWaitObserver(f func(shard int, waited time.Duration)) {
	if f == nil {
		c.gateWait.Store(nil)
		return
	}
	c.gateWait.Store(&f)
}

// SetLogger sets the logger for the errors and panics of the callback. Without one, or with nil, they are discarded.
func (c *Crew) SetLogger(l *slog.Logger) {
	if l == nil {
		l = slog.New(slog.DiscardHandler)
	}
	c.logger.Store(l)
}

// Start starts resident goroutines, or Max if that is lower, and returns at once. They run until the cache or the gate
// closes. Call SetMax first.
//
// resident is what the caller wants to have running whatever the load, and becomes Min. Max is how far the crew may
// grow from there, and is typically much larger. Pass the same number for both to fix the size of the crew. With a
// resident of 0 the crew never processes anything, since only a worker that takes a candidate starts another.
//
// ctx is passed on to the gate and the callback. Cancelling it does not stop the crew, so keep it live until Drain has
// returned if the callbacks have work to commit.
func (c *Crew) Start(ctx context.Context, resident int) {
	c.runCtx = ctx
	c.spawnLock.Lock()
	c.spawnClosed = false
	c.spawnLock.Unlock()
	c.resident.Store(0)
	c.idle.Store(0)
	c.min.Store(int32(max(0, resident)))
	c.spawn(resident)
}

// Drain stops the crew from growing and waits for every goroutine to end, those inside a callback included, for as long
// as that takes. Close the cache and then the gate first, or Drain waits forever for the workers that are blocked on
// them. To shorten the wait for long calls, use [Crew.Interrupt].
func (c *Crew) Drain() {
	c.spawnLock.Lock()
	c.spawnClosed = true
	c.spawnLock.Unlock()
	c.group.Wait()
}

// considerGrowth keeps ONE goroutine in reserve: called by a worker that has just taken a candidate, it
// adds a peer if that take left nobody idle. The question it answers is "now that I am busy, is anyone left
// to take the next one?", and the answer restores the reserve rather than sizing the crew.
//
// The single condition carries three properties:
//
//   - IT GROWS FOR LONG TASKS. A worker inside the handler still HOLDS its candidate, so it is not idle -
//     so a crew entirely inside the handler, with work waiting, grows on every take.
//     DO NOT tighten this to "every worker is simultaneously inside the handler": that coincidence's
//     probability decays exponentially in the crew size, which integrates to N(t) ~ (task/db).ln(D.t) -
//     logarithmic growth, so throughput converges to ln(D.t)/db and a long-task workload caps at
//     crew-size-over-task-duration however much capacity sits idle.
//   - IT STOPS ON SATURATION WITHOUT ASKING. Growth must never key on saturation - another goroutine
//     against a saturated resource cannot dispatch, only queue, so such a trigger gets truer the worse it
//     gets (measured: ~20% throughput lost to a crew ~3x the size that sufficed). No capacity query is
//     needed to avoid that: a worker blocked on the gate holds no candidate, so it counts IDLE and the next
//     check declines. The overshoot is exactly one goroutine per saturation episode, and that one is first
//     in line for the next permit. Pinned by TestCrew_SaturationDoesNotGrowThePool.
//   - IT NEEDS NO "WORK IS WAITING" TEST. This runs only after a successful pop, so work demonstrably
//     existed. Do not also ask whether MORE remains: that lets idle REST at zero when the last candidate is
//     taken, leaving nobody to wake when the next arrives, which would need a periodic check. Spawning
//     anyway costs one parked worker and buys the reserve.
//
// DO NOT add a rate damper here, and do not batch the spawn. Growth is edge-triggered, so a suppressed
// spawn is not deferred, it is LOST - measured, a 1ms damper grew the crew by one past its resident set and
// then stopped forever, serving 97 of 130 parked tasks. Batching is the mirror error: spawning n against
// one available candidate parks n-1, which drives idle to n-1 and suppresses the next n-1 checks. One per
// take is self-matching, since each spawn is paid for by a candidate actually taken.
func (c *Crew) considerGrowth() {
	if c.idle.Load() == 0 {
		c.spawn(1)
	}
}

// considerRetirement is the mirror of considerGrowth: a worker that has spent less than the threshold of its
// own recent wall clock HOLDING A CANDIDATE retires on a coin flip. It is called at the top of every
// iteration - see work for why that placement, and not the bottom.
//
// window and busy are the caller's own locals, so there is NO SHARED STATE here: no surplus counter, no
// coordinator, no resize to serialize against. A worker decides about itself and leaves by returning.
//
// DO NOT re-key this on items handled instead of time. Per-worker throughput is total/crew, so the
// actuation would move its own signal; and it is duration-confounded, since a worker on 8s tasks handles
// ~7.5 items/min BY DESIGN against thousands for a no-op one - so a fixed item rate retires precisely the
// crew that grow-on-demand deliberately created. A busy FRACTION is neither: that worker reads ~100% busy.
//
// DO NOT drop either control. The coin flip is what keeps one shared verdict from taking the whole surplus
// at once, and the window is what makes the survivors re-measure before anyone decides again.
func (c *Crew) considerRetirement(window *time.Time, busy *time.Duration) bool {
	elapsed := c.now().Sub(*window)
	if elapsed < c.retireWindow {
		return false
	}
	fraction := float64(*busy) / float64(elapsed)
	*window = c.now()
	*busy = 0
	if fraction >= c.retireThreshold || c.roll() >= c.retireChance {
		return false
	}
	return c.retire()
}

// retire gives up this goroutine's place if the crew is above Min and another goroutine stays idle, reporting whether it
// may go. The caller is counted idle, and no longer is once it may.
//
// THE LAST IDLE ONE STAYS, or the reserve that considerGrowth keeps is gone: with everyone else in a long call, nobody
// is left to take a candidate, which is the only thing that grows the crew. The idle count is checked and lowered in
// one atomic step, not under the lock, which the worker taking a candidate does not hold: that worker lowers the count
// and then reads it, so either it is counted first and this one stays, or it reads zero and spawns a peer. The verdict
// of one that stays is spent all the same, and its next window decides again.
//
// The check of Min and the decrement are ONE step under spawnLock, and they must be: every worker measures the same
// load and reaches the same verdict at the same instant, so an unreserved check lets an arbitrary number of
// them read "above Min" together and step straight through it. Sharing the lock with spawn is the point -
// the two are the same decision in opposite directions.
func (c *Crew) retire() bool {
	c.spawnLock.Lock()
	defer c.spawnLock.Unlock()
	if c.resident.Load() <= c.min.Load() {
		return false
	}
	for idle := c.idle.Load(); ; idle = c.idle.Load() {
		if idle <= 1 {
			return false
		}
		if c.idle.CompareAndSwap(idle, idle-1) {
			break
		}
	}
	c.resident.Add(-1)
	return true
}

// spawn adds n goroutines, or as many as Max leaves room for, unless the crew is draining. The lock makes the
// resident count and the WaitGroup.Add atomic with respect to Drain, which sets spawnClosed before it waits.
func (c *Crew) spawn(n int) {
	c.spawnLock.Lock()
	defer c.spawnLock.Unlock()
	n = min(n, int(c.max.Load()-c.resident.Load()))
	if c.spawnClosed || n <= 0 {
		return
	}
	// All n counted idle BEFORE the first goroutine exists, so no worker taking a candidate can read the crew
	// as fully committed while peers spawned with it are still uncounted - Start's resident set included. Before
	// they are counted resident too, or SetMax could read the same between the two.
	c.idle.Add(int32(n))
	c.resident.Add(int32(n))
	for range n {
		c.group.Go(func() {
			c.work(c.runCtx)
		})
	}
}

// work is one goroutine's loop: park holding nothing, take a permit, take work, process, repeat.
//
// THE ORDER IS THE DESIGN, and both halves of it were arrived at by ruling out the alternative:
//
//   - PARK HOLDING NO PERMIT. A worker that waited for work while holding one would hoard admission
//     capacity it is not using, throttling the peers that do have work.
//   - TAKE THE PERMIT BEFORE THE POP. Popping first and then blocking would strand a candidate inside a
//     worker that cannot proceed with it, and the pop is what empties the very partition its peers are
//     choosing between. Acquire-then-pop keeps a candidate in the cache until someone can actually run it.
//
// The peeked shard can go stale while the acquire blocks, which is why the pop is non-blocking and its
// failure is ordinary rather than exceptional.
//
// RETIREMENT IS EVALUATED AT THE TOP, so a worker decides on every pass - after a job, after losing a pop,
// and on waking from a park however long (the window is wall clock, so a long park reads as a near-zero
// fraction). DO NOT move it to the bottom: there it reaches only workers that got and FINISHED a candidate,
// missing every pass whose wake was consumed without work.
//
// A worker reaches this only by WAKING, and the cache wakes one waiter per candidate rather than
// broadcasting - so a batch smaller than the crew leaves most of it parked on any given refill. That is
// survivable only because its waiters are woken oldest-first, which rotates the surplus round to its
// verdict. That ordering is an implementation detail of sync.Cond rather than a promise of it, and this
// rule is why it matters; internal/candidates pins it with a test rather than assuming it.
func (c *Crew) work(ctx context.Context) {
	// spawn already counted this goroutine as idle, so the loop's invariant on entry - and at the top of
	// every iteration - is "this worker is counted idle". Every return below sits inside that region, so one
	// deferred decrement covers every other exit without ever double-counting.
	//
	// resident is decremented on the way out too, and it MUST be: it gates spawning, so a crew that retired
	// most of its goroutines while still believing it held them would never grow again. Retirement is the one
	// exit that has already accounted for itself, in both counts - hence the flag rather than a second Add.
	counted := true
	// Per worker, starting now: a freshly spawned goroutine gets a full window of grace before it can judge
	// itself - it was spawned because somebody needed it. Opened before it joins, so a worker that is listed has one.
	window, busy := c.now(), time.Duration(0)
	w := &worker{crew: c}
	w.job.w = w
	c.join(w)
	defer func() {
		c.leave(w)
		if counted {
			c.idle.Add(-1)
			c.resident.Add(-1)
		}
	}()
	for {
		if c.considerRetirement(&window, &busy) {
			counted = false
			return
		}
		shard, ok := c.cache.WaitForWork()
		if !ok {
			return // the cache closed
		}
		gateStart := c.now()
		// A shard with no free permit is passed over for another with work, rather than queued for: the
		// candidates were routed by how much work each shard holds, which cannot see that one shard's
		// permits are all taken while another's sit free. Only when every shard tried is full does the
		// worker wait, and it waits where it was routed - the best-ranked shard, not the last one tried,
		// which under full saturation would pile the queue onto the worst band.
		routed := shard
		gated, release, acquired, ok := c.gate.TryAcquire(ctx, shard)
		var tried [maxReroutes]int
		for n := 0; ok && !acquired && n < maxReroutes; n++ {
			next, moved := c.cache.Reroute(shard, tried[:n])
			if !moved {
				break
			}
			tried[n], shard = shard, next
			gated, release, acquired, ok = c.gate.TryAcquire(ctx, shard)
		}
		if ok && !acquired {
			if shard != routed {
				c.cache.MoveReservation(shard, routed)
				shard = routed
			}
			gated, release, ok = c.gate.Acquire(ctx, shard)
		}
		if !ok {
			// The gate closed: draining. This leaves the reservation WaitForWork took, which is harmless only
			// because the owner closes the cache before the gate - a gate closed alone would leave the shard
			// reading spoken for.
			return
		}
		if f := c.gateWait.Load(); f != nil {
			(*f)(shard, c.now().Sub(gateStart))
		}
		j, ok := c.cache.TryPopFrom(shard)
		if !ok {
			// Another worker took the peeked entry, or the partition drained while we waited. CONTINUE,
			// never return: leaving here would shrink the crew under exactly the contention that caused the
			// race, on a signal that says nothing about whether this worker is surplus - which is what
			// considerRetirement is for, and it runs at the top of the next pass. Still idle - nothing was
			// taken - so the counter is left alone.
			release()
			continue
		}
		c.idle.Add(-1)
		c.considerGrowth()
		// The permit's lifetime crosses the callback boundary - the crew acquires, the handler releases -
		// so every early return inside the handler, and every caught panic, is a path that would otherwise
		// leak a permit permanently and decay admission until it stopped. Release is once-only, and the
		// unconditional call on the way out makes that leak unreachable rather than merely unlikely. Release
		// needs no lock: the handler and this backstop both run on this goroutine.
		job := &w.job
		job.Job, job.release, job.registered = j, release, false
		// The busy clock brackets exactly the region where this worker HOLDS A CANDIDATE - the same region
		// idle is decremented across. It excludes the park and the wait for a permit, which are what a
		// surplus worker is made of.
		held := c.now()
		err := errors.CatchPanic(func() error {
			return c.process(gated, job)
		})
		job.Release()
		// A handler that panicked between Interruptible and Settled leaves its call registered; it is over now.
		job.Settled()
		busy += c.now().Sub(held)
		if err != nil {
			c.logger.Load().ErrorContext(ctx, "Processing candidate",
				"stepID", j.StepID, "shard", j.Shard, "error", err)
		}
		c.idle.Add(1) // back to idle, restoring the top-of-loop invariant
	}
}
