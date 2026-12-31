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
	"math"
	"time"

	"github.com/microbus-io/dwarf/internal/planner"
	"github.com/microbus-io/errors"
)

// NoBand is the band to report when nothing is due. It is worse than any real band.
const NoBand = math.MaxInt

// BandSource is the database query that a [Tallier] makes. It only reads.
type BandSource interface {
	// ScanBand returns the shard's best due band, and one tally per fairness key and due band, or [NoBand] and no
	// tallies if nothing is due. It may cap each tally's Count at the planning capacity, and may leave out the bands
	// past the one at which the counts add up to that capacity. The tallies are handed over to the planner, so return a
	// new slice each time.
	ScanBand(ctx context.Context, shard int) (band int, tallies []planner.Tally, err error)
}

// TallyResult is the outcome of one [Tallier.Cycle], for logs and metrics.
type TallyResult struct {
	// Slept is how long the cycle slept first. Total does not include it, so the loop's period is the sum of the two.
	// Of a cycle that was canceled during the sleep, only Slept and Err are set.
	Slept    time.Duration
	Tallying time.Duration
	Total    time.Duration

	// Band is this shard's own best due band, or [NoBand] if nothing is due here or the scan did not succeed.
	Band int

	// Err is why the scan failed, or the context's error if it ended first. The cycle has already dealt with it.
	Err error
}

// Tallier reports what one shard has due to the planner. Create one with [NewTallier], and call [Tallier.Cycle] in a
// loop from a single goroutine. The other methods are safe to call from anywhere.
type Tallier struct {
	pacer

	shard   int
	source  BandSource
	planner *planner.Planner
}

// NewTallier returns a [Tallier] for one shard, paced at [DefaultInterval] and [DefaultMinGap]. It returns an error if
// shard is less than 1, or if source or plan is nil.
func NewTallier(shard int, source BandSource, plan *planner.Planner) (*Tallier, error) {
	if shard < 1 {
		return nil, errors.New("shard must be positive, got %d", shard)
	}
	if source == nil {
		return nil, errors.New("source is required")
	}
	if plan == nil {
		return nil, errors.New("planner is required")
	}
	t := &Tallier{shard: shard, source: source, planner: plan}
	t.init()
	return t, nil
}

// Shard returns the shard that this Tallier reports on.
func (t *Tallier) Shard() int { return t.shard }

// Cycle sleeps until the next scan is due, then scans the shard and reports the result to the planner. The first cycle
// does not sleep.
//
// If the scan fails, or ctx ends it, Cycle clears the shard from the planner. Otherwise the shard would go on claiming
// capacity for work that it cannot serve. The shard's cached candidates stay, since a failed scan does not mean that
// nothing is due. If ctx ends during the sleep, Cycle does nothing and returns the context's error in the result.
func (t *Tallier) Cycle(ctx context.Context) TallyResult {
	r := TallyResult{Band: NoBand}
	r.Slept = t.wait(ctx)
	// A cancellation during the sleep ends the cycle before it touches anything. The caller's own loop sees
	// the same cancellation and stops; nothing here needs to signal it.
	if err := ctx.Err(); err != nil {
		r.Err = errors.Trace(err)
		return r
	}
	start := t.begin()
	band, tallies, err := t.source.ScanBand(ctx, t.shard)
	r.Tallying = time.Since(start)
	if err != nil {
		t.planner.Clear(t.shard)
		r.Err = errors.New("tallying: %w", err)
	} else {
		r.Band = band
		t.planner.Tally(t.shard, tallies)
	}
	r.Total = t.end(start)
	return r
}
