# Dwarf `internal/workers` — the demand side of dispatch

> Load when: changing the growth trigger, the shrink rule, the gate, the drain protocol, or what
> `Start`/`Drain` own.
> Coupled with: `internal/candidates/CLAUDE.md` (the cache this drains, and why blocking on it is what
> shutdown turns on), `internal/turnstile/CLAUDE.md` (the gate the engine supplies; the crew only ever ENTERS it), and `engine/CLAUDE.md` §"Worker
> sizing" (where the resident count, the maximum and the gate's own bound come from, and what the callback does).

Workers are the **demand** side: a `Crew` of goroutines that pop candidates and hand each to one callback.
The **supply** side — deciding which candidates exist to be popped — is `piston`/`pipeline`/`planner`.

**It is a `Crew`, not a "pool", and the name is deliberate.** In this codebase *pool* already means the
database connection pool — `poolsize.go`, `recomputePools`, `shardPool`, `poolsLock` — which is precisely the
resource these goroutines contend for. A type named `Pool` sitting beside `e.db`'s pools, whose whole growth
rule turns on whether a worker is *holding a connection*, would be ambiguous at every call site.

The crew knows nothing about steps, flows, or databases. It owns three things and no more: **how many
goroutines exist, when one more is worth spawning or one is worth losing, and how they shut down without
racing each other.**

## The callback is `process`, deliberately not `ExecuteTask`

The natural-looking boundary — hand the crew the host's task executor — is wrong, and it is worth saying
why so it is not "simplified" back. The engine's worker calls `processStep`, and the host's `ExecuteTask`
happens deep inside it, after the claim CAS, the flow/graph load and state-ref resolution, and before the
persist/transition/fan-in half. A crew that took `ExecuteTask` would have to own all of that — which is not
extracting a worker crew, it is moving the engine into this package.

So the callback is `func(ctx, j *Job) error`: *the crew decides which goroutine runs what and how many there
are; the caller decides what processing means* — and, through `j.Release`, **when its work stops holding the
bounded resource**. That last half is the caller's because only it knows where its own off-resource call begins;
the engine returns it as soon as its first database call is done.

Two consequences visible at the seam:

- **The claim-skip stays with the caller.** The engine's `process` closure does its `TryClaim` and emits its
  own preempted metric before calling `processStep`, so a skipped candidate costs nothing but the next park.
  It releases the permit explicitly on that path rather than leaving it to the backstop, since a preempted
  candidate does no database work at all. That keeps `claimstracker` and the meter out of this package
  entirely — the crew needs neither.
- **The panic catch is the crew's.** A panic escaping a goroutine kills the process, so the loop wraps every
  callback; an error is logged and the goroutine goes back for the next candidate. A worker that exited on an
  error would silently shrink the crew.

## The job: one per worker, everything the callback is handed

The callback gets one `*Job`: the candidate (`candidates.Job`, embedded), the permit's `Release`, and the one call it
may register as interruptible. All three belong to the candidate and end with the callback; the worker does not, and
nothing outside the crew needs it, so the worker stays unexported.

- **Each worker owns one `Job` and refills it for its next candidate**, so a job costs no allocation. The price is
  the godoc's rule: a callback must not keep `j` past its return, nor use it from another goroutine.
- **`Release` is once-only with a plain field, not `sync.OnceFunc`.** The callback and the crew's backstop both run
  on the worker's own goroutine, so nothing races on it, and the closure `OnceFunc` allocated per candidate is gone.
  A callback that hands `Release` to another goroutine breaks this.
- **The job reaches the callback as an argument, not a context value.** The engine keeps it on its per-step
  `dispatch`, so nothing is threaded further.

## The interrupt: the crew owns it because it owns the population

`Crew.Interrupt` cancels every call a job has registered (`Job.Interruptible`) and makes every later registration
refuse. It is how a caller stops calls in flight without a shared cancellable parent context for every worker,
which `engine/CLAUDE.md` ("Worker context") rules out by measurement. The crew keeps its goroutines in a set,
joined when one starts and left when it exits, under a lock taken only there and by `Interrupt`, never per job.

- **One slot per worker, and both sides take it with a `Swap`.** `Interrupt` swaps the slot to nil and calls what it
  got; `Settled` swaps it to nil and reports whether it found it empty. Exactly one side owns the cancel, so
  `Settled` cannot report "not interrupted" for a call whose cancel then lands. A separate interrupted flag beside the
  slot allows exactly that interleaving. Pinned by `TestJob_SettledRacingInterruptOwnsTheCancelOnce` (fails with
  `Settled` never reporting the interrupt).
- **`Interruptible` stores, then reads the crew's flag; `Interrupt` sets the flag, then walks.** With every access a
  sequentially consistent atomic, the walk finds the call or the registration finds the flag, so no call starts out
  of the interrupt's reach - including on a worker spawned after the walk copied the set. Pinned by
  `TestJob_InterruptibleRacingInterruptReachesEveryCall` and `TestJob_InterruptibleRefusesOnceInterrupted` (both fail
  with the flag read removed).
- **`Interrupt` refuses and claims synchronously, and cancels on goroutines.** By the time it returns, the flag is
  set and every registered call's cancel taken from its slot; each cancel then runs on a goroutine of its own. A cancel
  runs its context's cleanup, which a context a host or a tracer supplied can make block: run in turn, one such cancel
  holds the caller - a Shutdown whose own context has ended - and every cancel behind it. Pinned by
  `TestJob_ABlockedCancelHoldsNeitherInterruptNorTheOthers` (fails with the cancels called in turn). **Every slot is
  claimed before any cancel runs**: a cancel can end a peer's call at once, and a peer that settles before its slot is
  claimed reports its call uninterrupted, so its step skips the rerun time. Pinned by
  `TestJob_EveryCallIsClaimedBeforeAnyCancelRuns` (fails with each cancel launched as its slot is claimed). A caller registers
  last before its call: a call registered as the interrupt lands starts on a context ended, or about to end, and is
  cut as any interrupted call is.
- **The crew calls `Settled` after every callback**, so a handler that panics between `Interruptible` and `Settled`
  leaves nothing registered for the worker's next job. Pinned by
  `TestJob_APanicBetweenInterruptibleAndSettledLeavesNothingRegistered` (fails without that call).
- **Each registration stores a cell of its own, which nothing writes again.** `Interrupt` calls what it swapped out
  after its lock, so `Settled` can have returned "interrupted" and the worker can be registering its next call when
  the cancel runs: a slot pointing at the caller's variable, or at a cell the worker reuses, has `Interrupt` call the
  next call's cancel and skip the one it claimed. The cell is the one allocation a registration costs. So `Settled`
  reports that `Interrupt` claimed the call, not that the cancel has run yet. `Interrupt` also copies the function
  out of the cell while it collects, but that narrows the window, it does not close it. Pinned by
  `TestJob_InterruptCallsTheCancelThatWasRegistered`: it fails on every run against a reused cell read at call time,
  and only under `-race` against one read while collecting.
- **`NewJob` makes a job outside any crew**, for a caller that processes a candidate itself (the engine's tests);
  nothing can interrupt it.

## The growth trigger: keep one worker in reserve

```
spawn when:  taking this candidate left NOBODY idle
```

One condition, one call site — a worker that has just popped. There is no capacity query, no work-waiting
test, and no periodic check, and each of those absences is load-bearing rather than incidental (below).

The worker loop is `park holding nothing → take a permit → take work → process`, and **that order is the
design**. A worker that waited for work while holding a permit would hoard admission capacity it is not
using; a worker that popped first and then blocked would strand a candidate inside a goroutine that cannot
proceed with it, having emptied the very partition its peers were choosing between.

**`idle` means "not currently holding a candidate", which is wider than "parked", and the width is
load-bearing.** It covers three states — parked in `WaitForWork`, blocked in `Acquire`, and *spawned but not
yet running*. Each is a worker that will take the next candidate unaided, so none justifies another
goroutine. The third is why `spawn` increments the counter **before** the goroutine exists: count only the
park and a freshly-started crew reads as fully committed for the instant before its workers reach it, so
`Start` itself trips the trigger and over-spawns. **`Start` counts its whole resident set in one `spawn`, before
any of it runs; do not count it one spawn at a time.** When the cache already holds work, the first worker can
take a candidate before the loop counts the second, read nobody idle, and grow the crew one past its resident set
- a race a loaded machine loses now and then, and which a 1 ms pause between the loop's spawns makes
`TestCrew_GrowthStopsWhenAWorkerIsParked` fail on every run.

**Do NOT tighten the trigger to "every worker is simultaneously inside the handler."** That coincidence's
probability decays exponentially in the crew size, and integrating `dN/dt = D·e^(−N·db/task)` gives
`N(t) ≈ (task/db)·ln(D·t)` — **logarithmic** growth. Throughput is `N/task`, so the `task` factor cancels
and throughput converges to `ln(D·t)/db`: independent of task duration, far under capacity, and approached
only logarithmically. Measured on a 16-vCPU shard at 600 flows/s with `-task-delay` the only variable:
**6,005 steps/s at 0s, 1,020 at 1s (1,157 goroutines), 637 at 8s (5,298 goroutines)** — against a derived
ceiling of 141,000 and a workload needing ~48,000 concurrent. Eight times the task duration bought 4.6x the
crew and *less* throughput.

**Saturation stops growth WITHOUT the trigger ever asking about it, and that is why `Gate` has no capacity
query.** A worker blocked in `Acquire` holds no candidate, so it counts *idle*, so the next check declines. The
overshoot is exactly **one** goroutine per saturation episode — and that one is first in line for the next
permit, so it is not even waste. `TestCrew_SaturationDoesNotGrowThePool` pins the bound at 3 residents (two
holding both permits, plus the reserve) and fails at `Max` against a build that reads saturation as a reason
to keep spawning — measured against a gate that does not block: the crew ran to 398 where 64 sufficed.

**It stops growth only for saturation AT THE GATE.** A worker that waits on anything else while holding its
candidate counts busy, so a bottleneck the gate does not meter grows the crew a worker per take, to `Max`. The
engine's one such wait that quick tasks reach is a cohort's fan-in, and the engine paces it before the pop, by
holding the cohort's candidates in the cache (`engine/CLAUDE.md`, the fan-in hold), so the rule here needs no
exception.

**Do NOT add a capacity query to the gate.** It buys nothing the blocking already gives, while forcing the
gate to *summarise* itself for a consumer that cannot know what it meters — and that summary is rarely
obvious. A gate metering two populations has two candidate answers to "has room" and no correct single one;
worse, the tempting half can be **anti-correlated** with health, free precisely *because* nothing is getting
out. Reading the block instead of the count sidesteps the question rather than answering it wrongly.

**What the caller still owns is *when* the permit is released** — a genuine question only it can answer (the
engine releases as soon as its first database call is done) — and the crew backstops it with an unconditional
`Release` on the way out, once-only, so a callback that forgets it, fails or panics leaks no permit. One that ends its
goroutine with `runtime.Goexit`, as `t.FailNow` in an in-process task does, skips the backstop: the permit is lost, and
the idle count stays one too low, which stops growth.

**`Gate` returns a context** so that it can hand per-job state, such as an admission time or a band, to the callback
without the crew knowing of it.

### The standing reserve is what makes ONE edge sufficient

A single edge — a worker that has just popped — cannot cover the state that matters most: **once every
worker is committed to a long call, nobody pops**, so work arriving *after* that moment fires no edge at
all. Measured on that shape, 130 candidates against a 96-worker resident set, the crew stalls at 96 with 34
unserved and permits and ceiling both to spare.

A periodic check is needed only where `idle == 0` can be a **resting** state, and it is one if growth also
requires work to be waiting: the worker taking the *last* candidate spawns nothing, so the crew settles with
zero parked workers and the next arrival has nobody to wake.

Spawning whenever a take leaves nobody idle makes `idle == 0` **transient** below `Max`. There is then a parked worker
for `WaitForWork` to wake, the arrival is noticed, and the cascade takes over — the woken worker pops, finds
nobody idle, and spawns the next. The cost is one worker that parks when the cache holds nothing it could
take (every candidate already has a worker on its way), which *is* the reserve.
`TestCrew_WorkArrivingWhileFullyCommittedStillGrows` pins it and hangs against the work-waiting rule
(verified: it stalls at its 2 residents with 8 candidates unserved).

**Nothing but `Max` may take the reserve away.** The last idle worker does not retire (`retire`), whatever its verdict: with
every other one in a long call, nobody would be left to take a candidate, and a replica with room to spare would take
nothing, on any shard, until one returned. The check lowers the idle count in the same atomic step, since a worker taking a
candidate holds no lock: it lowers the count and then reads it, so one of the two always sees the other. At `Max` a take
starts no reserve, so the crew does rest at `idle == 0` there; raising `Max` is therefore an edge of its own, and starts a
worker if nobody is idle. Pinned by `TestCrew_TheLastIdleWorkerStays` and `TestCrew_RaisingMaxGrowsABusyCrew`.

**Do NOT restore a "work is waiting" condition.** It looks free — the trigger runs after a *successful* pop,
so work demonstrably existed, and it only asks whether *more* remains — but that question is exactly what
lets the reserve reach zero, and it is what a cadence then has to paper over.

**Do NOT add a rate damper, and do NOT batch the spawn.** Growth is edge-triggered, so a suppressed spawn is
not deferred, it is **lost** (measured: a 1ms damper grew the crew by one past its resident set and then
stopped forever, serving 97 of 130 parked tasks). Batching is the mirror error: spawning *n* against one
available candidate parks *n−1*, driving `idle` to *n−1* and suppressing the next *n−1* checks. One per take
is self-matching, since every spawn is paid for by a candidate actually taken — and the ramp is bounded by
candidate supply anyway, not by spawn rate (nothing before `considerGrowth` touches the database, so a
spawn→pop→spawn link is tens of microseconds).

What bounds growth is idleness — the cache running dry parks a worker, the gate blocking parks a worker —
and `Max` absolutely. Not a clock.

## The shrink rule: busy FRACTION, with a coin flip

```
retire when:  I held a candidate for less than THRESHOLD of my own last WINDOW
              — and the coin says so — and the crew is above MIN — and I am not the last idle one
```

Each worker times itself, in its own two locals, over the region where it **holds a candidate** — the same
region `idle` is decremented across. There is **no shared state**: no surplus counter, no coordinator, no
resize to serialise against. A worker decides about itself and leaves by returning, which is what dissolves
the complexity objection that otherwise keeps retirement out of a worker lifecycle.

The three numbers (2m, 0.5, 0.25) are set in `New` and are **policy, not configuration** — no setter,
because the rule self-scales and `Min` and `Max` already bound it from both ends. A same-package test
rewrites the crew's copies before `Start`, along with the injected clock and coin below.

**TIME, NOT ITEMS — this is the whole design, and the alternative fails the axis check twice.** "Items
handled in the last minute below X" (a) contaminates its own measurement, since per-worker throughput is
`total/crew`, so the actuation moves the signal and the equilibrium `crew = throughput/X` is a disguised
crew-size target competing with whatever else sizes the crew; and (b) is duration-confounded — a worker on
8s tasks handles ~7.5 items/min *by design* against thousands for a no-op one, so a fixed X retires
precisely the crew that grow-on-demand deliberately created. A busy **fraction** is neither. The 8s worker
reads ~100% busy; a genuinely surplus worker reads near zero whatever the task length.

**The equilibrium is the right one, by Little's law:**

    crew = throughput × service_time / threshold = required_concurrency / threshold

`throughput × service_time` **is** the concurrency the offered load needs, so the rule **self-scales with
task duration without ever knowing it** — the same property `Max`'s derivation is built around, reached from
the other direction. That is what makes it pass the axis test, and why there is no knob.

**It is a fuse with hysteresis, not a controller with a setpoint**, and both controls are load-bearing. The
**coin flip** stops a synchronised cliff: every worker sees the same load and reaches the same verdict at the
same instant, so a deterministic rule retires the whole surplus at once and the next arrival finds nobody.
The **window** is a debounce as much as a measurement — it lets the survivors of one round re-measure a
genuinely changed world before anyone decides again.

**Waiting for a permit does NOT count as busy.** That looks aggressive under saturation and is correct: a
goroutine against a saturated resource cannot dispatch, only queue — the same fact that makes a worker
blocked in `Acquire` count *idle* for growth. Growth declining and retirement proceeding are one posture,
and `Min` is what bounds it.

### It is evaluated at the TOP of the loop

So a worker decides on **every pass**: after finishing a job, after losing a pop, and on waking from a park
however long — the window is wall clock, so a worker that parked ten minutes and woke reads a fraction near
zero.

At the bottom a worker would decide only after actually getting and finishing a candidate, so it would miss
every pass where the wake was consumed without work: a lost pop race, or a partition replaced between the
wake and the pop. Top-of-loop costs nothing and misses neither. **No test here discriminates the two
placements**, so do not read the suite's silence as licence to move it.

**A worker reaches its verdict only by WAKING, which couples the shrink rule to `Cache.Refill`'s wake
protocol.** Refill wakes one waiter per UNRESERVED candidate rather than broadcasting, so a batch far smaller
than the crew leaves most of it parked on any given refill. That is survivable *only* because waiters are woken
oldest-first: the surplus comes round periodically and still gets its verdict — once per `parked/batch`
refills instead of every one, a few seconds at the derived cycle against a two-minute window.

**That ordering is an implementation detail of `sync.Cond`, not a promise of it**, and the retirement rule
is the reason it matters — a **LIFO** handoff would starve cold workers of the check itself and the crew
would never shrink. It is pinned in `internal/candidates` rather than assumed here; read that package's
notes before touching the wake protocol, and do not "simplify" its FIFO test away.

The one state neither placement covers is a worker parked in a cache that never wakes it again - which
includes a saturated stretch in which every refill's candidates are already reserved by workers queued at the
gates, so a refill wakes nobody (a woken worker that finds nothing unreserved re-parks inside `WaitForWork`
and never reaches the check). That is accepted, not overlooked: such a crew costs nothing but its stacks,
and it shrinks on the first work that arrives. Do **not** add a timer to cover it: an adaptive mechanism here
must be a fuse with one edge, not a cadence-driven loop, and a timer would buy a shrink nobody is waiting on.

### `Min`, and why `resident` MUST decrement

`Start`'s resident set is `Min`, so a quiet engine never drops below its target and stalls on first arrival
— and a caller passing `resident == Max` (a pinned crew) opts out of both growth and retirement without
having to say so. `retire` checks `Min` and decrements **in one step under `spawnLock`**, because it must:
every worker measures the same load and reaches the same verdict at the same instant, so an unreserved check
lets an arbitrary number of them read "above `Min`" together and step straight through it. Sharing the lock
with `spawn` is the point — they are the same decision in opposite directions.

**`resident` gates spawning, so every exit decrements it.** A crew that retired most of its goroutines while
still believing it held them **would never grow again** — silently, and only once load returned.
`TestCrew_SurplusRetiresAndTheCrewGrowsAgain`'s third phase is built to catch that: `Max` is set to what
phase 1 grows to, and the assertion reads *goroutines inside the handler*, never `Resident()` — which is the
very counter the failure corrupts, so an assertion on it passes against the broken build. Verified: it does.

`SetMax` retires nothing directly; a crew above a lowered `Max` comes down only as its own workers measure
themselves surplus, and only as far as `Min`.

### The clock and the coin are INJECTED, and no seam belongs here

Everything else the crew touches already arrives as a parameter — the cache, the `Gate`, `process` — so a
test drives it by handing over one that misbehaves. The clock and the coin are the only two that could be
ambient, so they are fields set in `New`. **That is deliberately injection rather than a fault seam.** This
package has no I/O, so there is nothing at a boundary for a seam to perturb; a seam inside pure logic is a
sign a dependency should have been injected instead — which is the same rule `internal/piston` and
`internal/peers` state for their seams, both of which earn theirs at a database call.

Neither is exported. Callers have nothing to tune them against, and the tests are same-package, so they are
plain fields on the same lifetime rule as the policy above: written before any goroutine exists, read
afterwards. `now` is the **only** source of time here, instrumentation included — two notions of time in one
file would mean a reader had to know which was which. `roll` must be safe for concurrent use, which is why
the default is the global `rand.Float64` and never a `*rand.Rand`.

What they buy is that a shrink becomes **discrete and exact** instead of something a test waits out. With
the clock still, a worker's window can only elapse when the test moves it, and a verdict resets that
worker's window to the same still instant — so one advance is exactly **one verdict per worker**. With the
coin a fixed cycle, the proportion that dies is a count, not a tendency. Together they make
`TestCrew_TheCoinFlipShrinksOnlyPartOfTheSurplus` possible at all: it asserts 16 → 12 → 9 exactly, which is
the coin's whole purpose and is unobservable against a real RNG.

**Two traps, both found by mutation testing, both guarded by helpers:**

- **A worker inside the busy bracket when the clock jumps banks the WHOLE jump as busy time**, reads a
  fraction of 1, and silently skips its verdict — surfacing much later as a count short by one. So `round`
  stops the supply, empties the cache and takes every permit of the gate before it moves time: a worker holds
  its permit from before its pop at least until its callback begins, so with every permit the test's, no worker is about
  to enter the bracket or can, and once every worker reads idle none is inside it. **Do not quiesce on idle
  readings alone**, however many in a row: a worker that popped just before them enters the bracket after.
  (`TestCrew_LongTasksDoNotRetire` is the one place that advances without quiescing — there, banking the jump
  *is* the reading under test.)
- **A broken build descends PAST the right answer.** Drop the `Min` guard and the crew slides through it to
  zero; stop resetting a worker's window and every pass becomes a fresh verdict, so the crew slides to `Min`.
  Both *visit* the correct count in transit, so `eventually(Resident() == n)` alone passes against either.
  A shrink is therefore asserted with `rests`, on the coin's draws and the size together: every worker draws
  once a round, so the round is over once the draws reach the workers it began with and the crew is down to
  the count, and a correct crew draws no more after it - counted once more candidates than workers have been popped
  since, so some worker has come round its check again: a window never reset draws there, and at the rest itself
  often none has yet (measured: read at the rest, that mutation slipped 11-13 runs in 20). **Do not assert a shrink on a size that has stopped
  moving for a while** (`settles`): a pause mid-shrink reads as the rest, which fails a correct crew on a
  loaded machine. `settles` is only for a crew a correct build holds still.

## Shutdown: the CACHE **and the GATE** are the stop signals, not `ctx`

```
caller: cache.Close()  →  gate.Close()  →  crew.Drain()
```

**Both closes are mandatory.** A goroutine with nothing to run is blocked in one of two places — parked in
`WaitForWork`, or waiting on a permit in `Acquire` — and each is released only by its own close. Closing the
cache alone leaves anyone blocked on the gate unreachable, and `Drain` then waits on them forever.
Cancelling `ctx` stops neither: `ctx` is what the callback receives, and the caller usually wants it live
until after every in-flight handler has committed its work, which is the other reason it cannot be the stop
signal.

That is also why the lifecycle is `Start`/`Drain` rather than a blocking `Run` (the shape `piston` uses).
`Drain` has to do **two** things in order — close the crew to new goroutines, then wait — and a single
`Run` that blocked in `Wait` could not: growth happens whenever a worker takes a candidate, so the `Add`
would race the `Wait` from the moment `Run` was entered. Workers are the *only* source of spawns, which is
what lets `Drain` be just the flag and the wait — with a separate grower goroutine it would also have to be
stopped and waited on first.

**`spawnClosed` under `spawnLock`, set before the `Wait`, is the load-bearing detail.** A
`WaitGroup.Add` concurrent with a `Wait` is a **panic**, not a race to be tolerated, and a worker can try to
spawn a peer at any instant — including while `Drain` is waiting. A counter comparison cannot close that
window; only a flag checked under the same lock that guards the `Add` can. This protocol is the strongest
argument for the package existing at all: it is testable only with the crew in isolation, where
`TestCrew_DrainRacesGrowthWithoutPanicking` drives every worker at the spawn path while `Drain` runs.

## `runCtx` is held on the struct, which is usually a smell

A spawn can happen long after `Start` — from a worker taking a candidate — and the new goroutine needs the
same lifetime as its peers. There is nowhere else to get it from, so `Start` stores it. It is written once
before any goroutine exists and only read by `spawn` thereafter.

## What stays outside

**Sizing.** Both numbers are the caller's: the resident set (what it wants running unconditionally, which
is also `Min`) and `Max` (the ceiling growth may reach). In the engine those are `workersResident` (a
per-connection multiple, floored) and the completion-storm ceiling; `SetMax` is live because the engine
re-derives its ceiling on every fleet change, while `Min` is fixed at `Start` — the engine does not re-push a resident count, because
the shrink rule already brings the crew down to what a smaller budget can use.

**Metrics.** The crew emits none. `Resident`/`Idle`/`Min`/`Max` are exposed so an owner can build a gauge
from them, which keeps instrument names — a public surface dashboards bind to — with the owner. The engine
publishes `dwarf_workers_resident` from the first, and reads it against `dwarf_turnstile_available` (the
gate's own count) to tell the two long-task regimes apart: a crew far above the permit count *with permits
free* is serving long tasks correctly, while a crew pinned at `Max` is the one to alarm on. The count falls
as well as rises: climbing under load and settling back is the shrink rule working, wide oscillation at
steady load is not.

**The gate.** Sized, closed, and given meaning by the owner. The crew never asks what it bounds — in the
engine it is a multiple of that shard's connection pool, ordered by band and then by how long the asking job has been at the database,
and the release point is "as soon as the first database call is done". All of those are engine facts the crew would be
wrong to encode, which is why `Gate` is a blocking acquire, its non-blocking twin, and no accessor.

**A worker passes over a shard with no free permit.** Routing spreads workers by the work each shard holds,
which cannot see that one shard's permits are all taken while another's sit free. So the take loop tries the
routed shard with `TryAcquire`, and on a miss moves its reservation with `Cache.Reroute` to the next shard with
work (up to `maxReroutes` of them), blocking in `Acquire` only when every shard it tried is full - and then
on the shard it was first routed to, so that under full saturation the queue forms where routing ranked
best, not on the last and worst-ranked shard tried. That keeps both
properties the blocking acquire exists for: a worker trying gates holds no candidate and counts idle, and
saturation - every shard full - still ends in a block, so growth still stops on its own.
