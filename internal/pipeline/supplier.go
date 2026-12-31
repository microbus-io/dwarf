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

package pipeline

import (
	"context"
	"time"

	"github.com/microbus-io/dwarf/internal/candidates"
	"github.com/microbus-io/dwarf/internal/planner"
	"github.com/microbus-io/errors"
)

// StepSource is the database query that a [Supplier] makes. It only reads.
type StepSource interface {
	// FetchSteps returns the ids of due steps for each key of each fetch, up to the fetch's PerKeyCap per key. The cycle
	// takes them in the order returned, so it must return them oldest first. Where replicas share out the steps of a
	// shard, those of this replica's own share come before any that it takes over from others. A key may come back with
	// fewer steps, or be missing: the batch is then smaller. The lineages map gives the lineage of each step that has
	// one, by step id.
	FetchSteps(ctx context.Context, shard int, fetches []planner.Fetch) (steps map[planner.Slot][]int, lineages map[int]int, err error)
}

// SupplyResult is the outcome of one [Supplier.Cycle], for logs and metrics.
type SupplyResult struct {
	// Slept is how long the cycle slept first. Total does not include it, so the loop's period is the sum of the two.
	Slept    time.Duration
	Planning time.Duration
	Fetching time.Duration
	Pushing  time.Duration
	Total    time.Duration

	// GlobalBand is the best band that any shard of the planner reports, or [NoBand] if none has anything due or the
	// cycle was canceled before it planned.
	GlobalBand int

	// Selected is how many candidates the cycle pushed. Discarded is how many candidates of earlier pushes it replaced
	// before a worker took them. If Discarded comes close to Selected, the cycle runs faster than the workers drain the
	// cache.
	Selected  int
	Discarded int

	// Reconciled reports whether the cycle pushed, so that the shard's cached candidates now reflect the plan. Wait for
	// it, and not for a nil Err: a cycle that finds the shard missing from the planner pushes nothing either, and that
	// is not an error.
	Reconciled bool

	// Err is why the fetch failed, or the context's error if it ended first. The cycle has already dealt with it.
	Err error
}

// Supplier turns one shard's plan into candidates in the cache. Create one with [NewSupplier], and call
// [Supplier.Cycle] in a loop from a single goroutine. The other methods are safe to call from anywhere.
type Supplier struct {
	pacer

	shard   int
	source  StepSource
	planner *planner.Planner
	cache   *candidates.Cache
}

// NewSupplier returns a [Supplier] for one shard, paced at [DefaultInterval] and [DefaultMinGap]. It returns an error
// if shard is less than 1, or if source, plan or cache is nil. The cache must be initialized before the first cycle.
func NewSupplier(shard int, source StepSource, plan *planner.Planner, cache *candidates.Cache) (*Supplier, error) {
	if shard < 1 {
		return nil, errors.New("shard must be positive, got %d", shard)
	}
	if source == nil {
		return nil, errors.New("source is required")
	}
	if plan == nil {
		return nil, errors.New("planner is required")
	}
	if cache == nil {
		return nil, errors.New("cache is required")
	}
	s := &Supplier{shard: shard, source: source, planner: plan, cache: cache}
	s.init()
	return s, nil
}

// Shard returns the shard that this Supplier fills.
func (s *Supplier) Shard() int { return s.shard }

// Cycle sleeps until the next push is due, then plans, fetches the planned steps, and replaces the shard's cached
// candidates with them. The first cycle does not sleep. If the plan gives the shard nothing to dispatch, the cycle
// fetches nothing and empties the shard's cached candidates.
//
// Cycle leaves the cached candidates as they are in three cases: the planner holds no report from the shard, because
// its scan failed or did not run yet; the fetch fails; or ctx ends during the sleep. Only the last two set the result's
// Err. A failed fetch does not remove the shard from the planner, since what it reported as due is still true.
func (s *Supplier) Cycle(ctx context.Context) SupplyResult {
	r := SupplyResult{GlobalBand: NoBand}
	r.Slept = s.wait(ctx)
	// A cancellation during the sleep ends the cycle before it touches anything. The caller's own loop sees
	// the same cancellation and stops; nothing here needs to signal it.
	if err := ctx.Err(); err != nil {
		r.Err = errors.Trace(err)
		return r
	}
	start := s.begin()
	s.run(ctx, &r)
	r.Total = s.end(start)
	return r
}

// run executes planning through pushing, filling r as it goes.
//
// Three outcomes, and the differences between them are the part most likely to be "simplified" into a bug:
//
//   - An UNTALLIED shard touches nothing. The Tallier either has not reported yet or cleared the shard
//     because its scan failed, and a cleared shard means UNKNOWN, not "nothing is due" - so
//     wholesale-replacing a healthy partition with nothing because the database blipped would idle this
//     shard's workers for a cycle, on the last good information anyone had. The scan-error policy is split
//     across the two loops: the Tallier owns clearing the shard from planning, this owns sparing the
//     cache.
//   - A failed FETCH also touches nothing. The tally the plan was built on succeeded and is still true, so
//     this must NOT clear the shard from planning either - that would drop a valid band claim and let peers
//     serve worse work for no reason. It just pushes nothing this cycle.
//   - An EMPTY plan from a TALLIED shard is not a failure at all, and is the one case that DOES clear the
//     partition: it is a positive statement that nothing here is dispatchable, so every cached candidate is
//     a dead hint a worker would pop and burn a claim round-trip on.
func (s *Supplier) run(ctx context.Context, r *SupplyResult) {
	// Planning.
	t := time.Now()
	plan := s.planner.Plan(s.shard, s.cache.Capacity())
	r.Planning = time.Since(t)
	r.GlobalBand = plan.GlobalBand

	if !plan.Tallied {
		return
	}
	if len(plan.Slots) == 0 {
		// Not plan.Reach: a shard with no slots takes any step its doorbell brings, for a worker that would idle.
		s.push(r, nil, NoBand)
		return
	}

	// Fetching.
	t = time.Now()
	steps, lineages, err := s.source.FetchSteps(ctx, s.shard, plan.Fetches)
	r.Fetching = time.Since(t)
	if err != nil {
		r.Err = errors.New("fetching: %w", err)
		return
	}

	// Pushing.
	s.push(r, assemble(plan.Slots, steps, lineages, s.shard), plan.Reach)
}

// push hands a batch to the cache and records what it cost.
func (s *Supplier) push(r *SupplyResult, batch []candidates.Job, limit int) {
	t := time.Now()
	r.Discarded = s.cache.Refill(s.shard, batch, limit)
	r.Pushing = time.Since(t)
	r.Selected = len(batch)
	r.Reconciled = true
}

// assemble turns the plan's slots into candidates by walking them in order and taking each slot's next
// fetched step, stamped with the slot's band. Walking the slots rather than grouping by key is what preserves
// the plan's fairness interleave in the batch the workers pop from.
//
// A key that comes up short - its steps claimed or completed between the fetch and now - simply
// contributes fewer candidates. The batch runs short for one cycle and the next one re-selects; there is
// nothing to reconcile.
func assemble(slots []planner.Slot, steps map[planner.Slot][]int, lineages map[int]int, shard int) []candidates.Job {
	batch := make([]candidates.Job, 0, len(slots))
	taken := make(map[planner.Slot]int, len(steps))
	for _, slot := range slots {
		list := steps[slot]
		i := taken[slot]
		if i >= len(list) {
			continue
		}
		batch = append(batch, candidates.Job{StepID: list[i], Shard: shard, Priority: slot.Band, LineageID: lineages[list[i]]})
		taken[slot]++
	}
	return batch
}
