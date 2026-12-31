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

// Package pipeline supplies one shard's step candidates, in two independently paced loops:
//
//	Tallier    tallying                         -> planner.Tally
//	Supplier   planning -> fetching -> pushing  -> the candidate cache that the workers drain
//
// The two meet only at the planner. The [Tallier] reports what its shard has due. The [Supplier] draws the shard's plan
// from the reports of all the shards that share the planner, loads the steps of that plan, and pushes them.
//
// Neither type runs a loop or a goroutine of its own. You call Cycle in a tight loop, and Cycle does the pacing: it
// first sleeps for what remains of the interval since its last cycle began. Time that you spend between calls counts
// toward the interval and is not added to it:
//
//	for ctx.Err() == nil {
//		observe(tallier.Cycle(ctx))
//	}
//
// Cancel the context to stop. Both the sleep and the queries end with it, and the queries only read, so nothing is left
// half done. A Cycle on a canceled context returns at once, so check the context in the loop.
//
// Cycle returns no error, only a result that may carry one. The failure is already dealt with, so log it and carry on:
// the next cycle retries. Do not leave the loop on it, or the shard is no longer supplied.
//
// Use one Tallier and one Supplier per shard. Each Cycle must be driven by a single goroutine, but the other methods
// are safe to call from anywhere, also while a cycle runs.
package pipeline

import (
	"context"
	"sync/atomic"
	"time"
)

const (
	// DefaultInterval is the interval of a new [Tallier] or [Supplier], until SetInterval changes it.
	DefaultInterval = 50 * time.Millisecond
	// DefaultMinGap is the minimum gap of a new [Tallier] or [Supplier], until SetMinGap changes it. It is also the
	// least that Period returns.
	DefaultMinGap = 20 * time.Millisecond
)

// clockBase anchors every pacer's workStart on the monotonic clock: an offset from it, taken with Sub or
// Since, is monotonic, where a UnixNano is wall time.
var clockBase = time.Now()

// pacer is the cadence one loop keeps, and the work window an owner reads its liveness from. Both loops
// embed one; it knows nothing about phases, shards or what the cycle does.
//
// It is shared rather than written twice because the self-correcting part is easy to get subtly wrong: the
// wait is computed from ELAPSED time, not from the previous cycle's duration, so any delay a caller
// introduces between calls is absorbed rather than added. Two copies would drift.
//
// A pacer is not safe for concurrent use except through its setters and WorkingFor - the timestamps are
// single-goroutine state, on the same basis a Cycle is.
type pacer struct {
	// Cadence knobs, in nanoseconds. Atomic because they are set from wherever the caller derives them
	// while a cycle may be running.
	interval atomic.Int64
	minGap   atomic.Int64

	// Cadence state, touched only by the driving goroutine. lastStart anchors the interval (start to
	// start) and lastEnd the gap (end to start); both zero until the first cycle runs.
	lastStart time.Time
	lastEnd   time.Time
	// workStart is when the current cycle entered its work, in nanoseconds since clockBase (at least 1), or 0
	// between cycles - see WorkingFor. An offset on the monotonic clock, never a UnixNano: a wall-clock step
	// inside a window would stretch it, reading a short cycle as busy, or clamp it to zero, reading a long scan
	// as not working. An int64 rather than a stored time.Time, because begin runs once per cycle and a loop at
	// a zero cadence turns ~100k times a second. Atomic because the driving goroutine sets it and an owner's
	// publisher reads it.
	workStart atomic.Int64
}

// init applies the paced defaults, so a freshly-built loop does not run flat out until someone remembers
// to configure it.
func (p *pacer) init() {
	p.interval.Store(int64(DefaultInterval))
	p.minGap.Store(int64(DefaultMinGap))
}

// SetInterval sets the time from the start of one cycle's work to the start of the next. It takes effect with the next
// cycle: a cycle that is already sleeping keeps the wait that it began with. If d is zero or negative, only the minimum
// gap paces the loop.
func (p *pacer) SetInterval(d time.Duration) {
	p.interval.Store(int64(max(0, d)))
}

// Interval returns the time that SetInterval set, or [DefaultInterval].
func (p *pacer) Interval() time.Duration {
	return time.Duration(p.interval.Load())
}

// SetMinGap sets the least time between the end of one cycle and the start of the next, which keeps a cycle that
// outruns its interval from running back to back. It takes effect with the next cycle: a cycle that is already sleeping
// keeps the wait that it began with. If d is zero or negative, there is no gap.
//
// The longer of the two waits wins. A gap that is longer than what a cycle leaves of the interval therefore sets the
// loop's rate.
func (p *pacer) SetMinGap(d time.Duration) {
	p.minGap.Store(int64(max(0, d)))
}

// MinGap returns the time that SetMinGap set, or [DefaultMinGap].
func (p *pacer) MinGap() time.Duration {
	return time.Duration(p.minGap.Load())
}

// Period returns the longest of the interval, the minimum gap and [DefaultMinGap]. Compare the result of WorkingFor to
// it to tell whether this loop's cycle takes longer than it should. It is never zero, even if the interval and the gap
// are. It does not include the time that the cycle's work takes.
func (p *pacer) Period() time.Duration {
	return max(p.Interval(), p.MinGap(), DefaultMinGap)
}

// WorkingFor returns how long the current cycle has been at work, or zero if none is. The sleep at the start of a cycle
// does not count.
//
// Use it to tell that a loop is alive during a scan that takes longer than you expect a whole cycle to take. Compare it
// to Period and not to zero: a cycle that fails at once is also at work for a moment, so any value above zero would
// make a broken shard look alive.
func (p *pacer) WorkingFor() time.Duration {
	started := p.workStart.Load()
	if started == 0 {
		return 0
	}
	return max(0, time.Since(clockBase)-time.Duration(started))
}

// wait sleeps out whatever the cadence still owes and reports how long that took. The wait is the larger of
// the two constraints - interval measured from the last cycle's start, gap measured from its end - so
// whichever binds, binds. The first cycle waits for neither: a starting loop should look immediately.
func (p *pacer) wait(ctx context.Context) time.Duration {
	if p.lastStart.IsZero() {
		return 0
	}
	now := time.Now()
	wait := max(
		p.Interval()-now.Sub(p.lastStart),
		p.MinGap()-now.Sub(p.lastEnd),
	)
	if wait <= 0 {
		return 0
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return time.Since(now)
	case <-timer.C:
		return wait
	}
}

// begin opens a cycle's work window - anchoring the interval and starting the clock WorkingFor reads - and
// returns the moment it opened. The window spans the cycle's work and NOT the pace before it, which is most
// of a healthy cycle's wall clock and would make any predicate over WorkingFor permanently true.
func (p *pacer) begin() time.Time {
	p.lastStart = time.Now()
	p.workStart.Store(max(1, int64(p.lastStart.Sub(clockBase))))
	return p.lastStart
}

// end closes the work window, anchors the gap, and reports how long the work took.
func (p *pacer) end(start time.Time) time.Duration {
	p.workStart.Store(0)
	p.lastEnd = time.Now()
	return p.lastEnd.Sub(start)
}
