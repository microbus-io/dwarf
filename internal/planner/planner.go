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

// Package planner decides which work each shard may dispatch, given what every shard last reported.
//
// Two scheduling rules span the shards. Strict priority gives a worse band (a higher priority number) only the capacity
// that every better band leaves unused. Weighted fairness splits each band's share of the batch between its fairness
// keys by weight. So each shard reports what it sees, and plans against the merged picture on its own clock. No shard
// waits for another:
//
//	p.Tally(shard, tallies)         // or p.Clear(shard), if the scan failed
//	plan := p.Plan(shard, capacity)
//
// One planner is shared by all the shards that a replica dispatches, and knows nothing of other replicas. A shard takes
// part from its first [Planner.Tally] until a [Planner.Clear], and nothing times it out: a slow shard keeps its last
// report and stays counted. A shard whose scan fails must be cleared. Otherwise the band that it last claimed goes on
// taking capacity from the shards that could serve work.
//
// The planner deals in fairness keys and counts, and does no I/O: the caller resolves a key to actual steps. All
// methods of [Planner] are safe for concurrent use.
package planner

import (
	"math"
	"math/rand/v2"
	"sort"
	"sync"
	"time"
)

// DefaultWeight is the weight of a flow that sets none. [Planner.Tally] also uses it in place of a weight that is not a
// positive finite number.
const DefaultWeight = 1000

// Tally is the aggregate of one fairness key's due steps on one shard at one band. A key with due work at two bands has
// two Tallies. Report one Tally per key and band, not one per step: a key with 40 due steps is one Tally with a Count
// of 40.
type Tally struct {
	// Band is the priority of the steps. A lower band is better.
	Band int
	Key  string
	// Weight is the lowest fairness weight among the key's due steps at the band, so that a tenant cannot raise its
	// key's share by queueing heavier work.
	Weight float64
	// AgeMs is the age of the key's oldest due step at the band, in milliseconds.
	AgeMs float64
	// Count is how many due steps the key has at the band. You may cap it at the planning capacity, since no key wins
	// more slots than that. The cap does count when a key has steps on several shards: they split its slots by the
	// counts that they report, so two shards that both report the cap split them evenly.
	Count int
}

// Slot is one fairness key at one band: the unit that a plan hands out, one per step.
type Slot struct {
	Band int
	Key  string
}

// Fetch is what to load for one band of a [Plan]. A single query that loads up to PerKeyCap steps for each of the Keys
// covers every slot of the band, and may load more than the plan needs for the keys that won fewer slots.
type Fetch struct {
	Band int
	// Keys are the distinct keys that the plan's Slots name at the band.
	Keys []string
	// PerKeyCap is the largest number of slots that any one of the Keys won on this shard.
	PerKeyCap int
}

// Plan is what one shard should dispatch in one cycle.
//
// If Tallied is true and Slots is empty, the shard has nothing to dispatch and should hold no candidates. The plan does
// not say why: nothing may be due, the shard's work may be worse than Reach, or other shards may have won all the
// slots.
type Plan struct {
	// Tallied reports whether the planner held a report from this shard when it planned. It is false before the shard's
	// first Tally and after a Clear or a Reset. What the shard has due is then unknown, so keep the candidates that you
	// already hold for it.
	Tallied bool
	// GlobalBand is the best (lowest) band at which any shard of this planner reports due work, or math.MaxInt if none
	// does.
	GlobalBand int
	// Reach is the worst band that the plan admits: the band at which it ran out of capacity, or math.MaxInt if
	// capacity was left over or was not positive. Strict priority holds back work at a worse band for this cycle, so
	// hold it back too if you admit work outside the plan.
	Reach int
	// Slots is what this shard should dispatch, one entry per step, best band first. A slot that appears three times
	// stands for three of the key's steps at that band. Dispatch in this order to keep the fairness between the keys of
	// a band.
	Slots []Slot
	// Fetches is what to load to fill the Slots: one entry per band, best band first.
	Fetches []Fetch
}

// Planner holds the last report of each shard and draws each shard's [Plan] from all of them. Create one with [New]. It
// is safe for concurrent use.
type Planner struct {
	mu     sync.Mutex
	shards map[int]*shardTally
	// Most recent plan's band and distinct-key count, for observability only. Whichever shard planned
	// last wins; nothing reads them to make a decision.
	lastBand int
	lastKeys int
	// randFloat is the fairness lottery's source, a field so a test can make the pick deterministic.
	randFloat func() float64
}

// shardTally is one shard's last report. Entries are REPLACED, never mutated, so a reader that took a
// pointer under the lock can use it after releasing - which is what lets planning run unlocked.
type shardTally struct {
	tallies []Tally
	byKey   map[Slot]int // (band, key) -> index into tallies, for the slice rule's lookups
	// at is when this report was made, for TallyAge. Observability only - nothing plans on it, and the
	// planner deliberately infers NOTHING from a tally's age: participation is declared (Clear), never
	// timed out, because a clock cannot tell a dead shard from a slow one.
	at time.Time
}

// entry pairs a tally with its shard for ordered iteration. Map iteration order is not stable, and
// both the merge and the slice rule depend on a stable shard order to stay deterministic.
type entry struct {
	shard int
	t     *shardTally
}

// defaultRand is the lottery's production source, named so a test can drive pick directly.
func defaultRand() float64 { return rand.Float64() }

// New returns a Planner that holds no reports.
func New() *Planner {
	p := &Planner{randFloat: defaultRand}
	p.Reset()
	return p
}

// Reset drops the reports of all shards. Call it when you restart with a new set of shards: the report of a shard that
// no longer runs would otherwise go on claiming capacity.
func (p *Planner) Reset() {
	p.mu.Lock()
	p.shards = map[int]*shardTally{}
	p.lastBand = -1
	p.lastKeys = 0
	p.mu.Unlock()
}

// Tally replaces a shard's report with what its scan just saw: one Tally per fairness key and band. You may leave out
// the bands past the one at which the shard's counts add up to the planning capacity, since no plan of that capacity
// reaches past it.
//
// Report on every scan. If nothing is due, call Tally with no tallies. If the scan failed, call [Planner.Clear]
// instead. Until you call either, the previous report stands.
//
// The planner keeps the slice and may modify it: a weight that is not a positive finite number becomes [DefaultWeight].
// Pass a new slice each time, and do not touch it afterward.
func (p *Planner) Tally(shard int, tallies []Tally) {
	st := &shardTally{tallies: tallies, at: time.Now()}
	if len(tallies) > 0 {
		st.byKey = make(map[Slot]int, len(tallies))
		for i := range tallies {
			// The lottery needs a positive finite weight: a non-positive one would make its key unpickable
			// forever - silent starvation - and NaN or an infinity poisons the draw for every key at the band.
			// Normalize here, where the invariant belongs, rather than trusting every producer.
			if w := tallies[i].Weight; !(w > 0) || math.IsInf(w, 0) {
				tallies[i].Weight = DefaultWeight
			}
			st.byKey[Slot{Band: tallies[i].Band, Key: tallies[i].Key}] = i
		}
	}
	p.mu.Lock()
	p.shards[shard] = st
	p.mu.Unlock()
}

// TallyAge returns the time since the report of the shard that reported longest ago, or zero if the planner holds no
// reports. It is for observability: no plan depends on it.
//
// Expect about one tally interval while all shards are healthy. If it stays at several times that, a shard's scan is
// slow or stuck, and the plans of all shards are based on its old report.
func (p *Planner) TallyAge() time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	var oldest time.Time
	for _, st := range p.shards {
		if oldest.IsZero() || st.at.Before(oldest) {
			oldest = st.at
		}
	}
	if oldest.IsZero() {
		return 0
	}
	return time.Since(oldest)
}

// Clear drops a shard's report, so that plans leave the shard out until it reports again. Call it when the shard's scan
// fails or when you stop scanning the shard. Otherwise its last report stands forever, and if that report claims enough
// work at a good band to fill the batch, the other shards of the planner dispatch nothing.
//
// Do not clear a shard whose scan is only slow: its last report is still the best information there is. Clearing a
// shard that has no report does nothing.
func (p *Planner) Clear(shard int) {
	p.mu.Lock()
	delete(p.shards, shard)
	p.mu.Unlock()
}

// Plan returns what one shard should dispatch this cycle. The capacity is that of the whole batch, which all shards of
// the planner share, so the shard gets its part of it. The batch takes the best band first, and a worse band gets only
// the capacity that the better ones leave unused. Within a band, each slot goes to a key drawn at random in proportion
// to the weights. If capacity is not positive, the plan has no slots.
//
// If you both scan and plan in one pass, call [Planner.Tally] first, or you plan against your previous report. If you
// plan on a cadence of your own, the plan uses whatever report stands, and Plan.Tallied says whether there is one.
//
// Each call makes its own draw, so the plans of different shards are not parts of one batch. Taken together, their
// slots can come to somewhat more or less than the capacity.
func (p *Planner) Plan(shard, capacity int) Plan {
	entries := p.snapshot()
	bands := merge(entries)

	// An idle fleet reports -1, not math.MaxInt: a sentinel a reader can test for beats a priority no
	// caller can ever set, which reads as a real band and is wrong in the direction of looking valid.
	globalBand, observed, keys := math.MaxInt, -1, 0
	if len(bands) > 0 {
		globalBand, observed, keys = bands[0].band, bands[0].band, len(bands[0].keys)
	}
	p.mu.Lock()
	p.lastBand, p.lastKeys = observed, keys
	p.mu.Unlock()

	// Tallied comes from the SNAPSHOT, never from a fresh lookup. Re-reading the map here would let it
	// disagree with the Slots computed from `entries` - and the damaging direction is the quiet one: a shard
	// ABSENT at snapshot but re-tallied a moment later reports Tallied=true with no Slots, which the caller
	// reads as the positive statement "nothing here is dispatchable" and acts on by CLEARING a healthy cache
	// partition. (The reverse - present at snapshot, cleared before the lookup - is benign: the caller sees
	// Tallied=false and holds everything.) Deriving it from `entries` makes the pair consistent by
	// construction rather than by a lock discipline someone has to keep.
	out := Plan{GlobalBand: globalBand, Reach: math.MaxInt, Tallied: tallied(entries, shard)}
	if len(bands) == 0 || capacity <= 0 {
		return out
	}
	// The global fill prices every key's share of the batch; the slice rule only routes it. A shard
	// holding only work past the reach, or nothing due, holds none of the planned slots and falls out with
	// none - no special case needed for either.
	out.Reach = reach(bands, capacity)
	out.Slots, out.Fetches = slice(fill(bands, capacity, p.randFloat), entries, shard)
	return out
}

// LastBand returns the best band of the most recent plan, for whichever shard it was, and the number of distinct keys
// at that band. A negative band means that nothing was planned yet, or that the last plan found nothing due.
func (p *Planner) LastBand() (band, keyCount int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lastBand, p.lastKeys
}

// Reach returns the worst band that a plan of this capacity would admit if you drew it now: the band at which it would
// run out of capacity, or math.MaxInt if capacity would be left over. It returns -1 if no shard reports due work. It
// reads the standing reports and not the last plan, so it changes as soon as a shard reports.
func (p *Planner) Reach(capacity int) int {
	bands := merge(p.snapshot())
	if len(bands) == 0 {
		return -1
	}
	return reach(bands, capacity)
}

// tallied reports whether one shard was present in the snapshot the plan was computed from - see
// Plan.Tallied. A linear scan because entries is one element per OPEN SHARD, single digits in every
// deployment, and sorted, so this is cheaper than any index that would have to be built to serve it.
func tallied(entries []entry, shard int) bool {
	for _, e := range entries {
		if e.shard == shard {
			return true
		}
	}
	return false
}

// snapshot returns the current tallies in shard order. The lock covers the map copy only, never the
// planning that follows - holding it across the computation would re-couple the very cycles this design
// decouples.
func (p *Planner) snapshot() []entry {
	p.mu.Lock()
	live := make([]entry, 0, len(p.shards))
	for shard, st := range p.shards {
		live = append(live, entry{shard: shard, t: st})
	}
	p.mu.Unlock()
	sort.Slice(live, func(a, b int) bool { return live[a].shard < live[b].shard })
	return live
}
