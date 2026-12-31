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

// Package claimstracker records which steps the workers of this replica are already claiming, so that another worker
// that takes the same candidate can skip it, rather than pay a round trip to the database to lose the claim:
//
//	if !tracker.TryClaim(shard, stepID) {
//		return // a worker of this replica is already claiming it
//	}
//
// The tracker is only advisory. The claim in the database remains the only thing that grants a step, so a missing entry
// costs a wasted round trip, and a leftover entry delays the step on this replica.
//
// A reservation expires by itself, two to four seconds after it was taken, so nothing has to release it, whether the
// claim succeeds or fails. But if you offer a step to this replica again within that time, call
// [Tracker.RelinquishClaim] first. Otherwise the replica skips the step until the reservation expires.
package claimstracker

import (
	"sync"
	"time"
)

// key identifies one step within a replica. The shard is part of the key, not decoration: step_id is a
// per-shard auto-increment, so every shard has a step 42 and a step-id-only key would report shard 2's
// step 42 as in-flight because shard 1's is. A struct key is hashable and collision-free, unlike packing
// the two ints into one.
type key struct {
	shard  int
	stepID int
}

// generation is how long one generation of the in-flight set lasts. An entry lives between one and two
// generations, depending on where in its generation it landed.
const generation = 2 * time.Second

// Tracker is the set of steps that this replica is claiming. Create one with [New]. It is safe for concurrent use.
type Tracker struct {
	mu       sync.Mutex
	curr     map[key]bool // this generation's claims
	prev     map[key]bool // the last generation's, still checked until the next roll drops them
	stamp    int64        // the generation the maps currently represent (Unix time in generations)
	now      func() time.Time
	disabled bool // TryClaim grants every reservation (SetEnabled)
}

// New returns a Tracker that holds no reservations.
func New() *Tracker {
	t := &Tracker{
		curr: map[key]bool{},
		prev: map[key]bool{},
		now:  time.Now,
	}
	t.stamp = generationOf(t.now())
	return t
}

// TryClaim reserves a step for the caller to claim in the database. It returns false if the step was already reserved
// within the last two to four seconds. A reservation can expire sooner if the clock of this process is set back or
// jumps ahead. While the tracker is off, TryClaim returns true and reserves nothing.
func (t *Tracker) TryClaim(shard, stepID int) bool {
	k := key{shard: shard, stepID: stepID}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.disabled {
		return true
	}
	t.rollMaps()
	if t.curr[k] || t.prev[k] {
		return false
	}
	t.curr[k] = true
	return true
}

// RelinquishClaim drops the reservation of a step, whoever took it. Call it before you offer a step to this replica
// again, such as for a retry. If the step is not reserved, it does nothing.
func (t *Tracker) RelinquishClaim(shard, stepID int) {
	k := key{shard: shard, stepID: stepID}
	t.mu.Lock()
	delete(t.curr, k)
	delete(t.prev, k)
	t.mu.Unlock()
}

// SetEnabled turns the tracker on or off. A new tracker is on. While it is off, every TryClaim succeeds, and only the
// claim in the database decides. Turn it off in a test that makes a step pending again so soon after its last claim
// that the reservation has not expired yet.
func (t *Tracker) SetEnabled(enabled bool) {
	t.mu.Lock()
	t.disabled = !enabled
	t.mu.Unlock()
}

// generationOf is the generation an instant falls in.
func generationOf(at time.Time) int64 {
	return at.UnixNano() / int64(generation)
}

// rollMaps advances the two generations to the current one. Caller holds t.mu.
//
//   - same generation as the stamp: nothing to do.
//   - exactly the next generation: rotate - current becomes previous (its entries still get one more
//     generation of coverage), a fresh current is allocated, the previous is dropped. O(1).
//   - later than the next, OR the clock stepped backwards (neither same nor +1): both generations are stale,
//     so clear both. A backwards wall clock lands here and clears, which is the safe advisory direction (it
//     only forgets in-flight steps, costing at most a wasted round trip).
func (t *Tracker) rollMaps() {
	now := generationOf(t.now())
	switch {
	case now == t.stamp:
		return
	case now == t.stamp+1:
		t.prev = t.curr
		t.curr = map[key]bool{}
	default:
		t.prev = map[key]bool{}
		t.curr = map[key]bool{}
	}
	t.stamp = now
}
