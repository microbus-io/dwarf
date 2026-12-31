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

// Package candidates holds the steps that this replica may run next, by shard. Each shard's refiller replaces the
// shard's candidates with every plan, and the workers take them, best band first.
//
// A candidate is a hint and not a grant: the step may have been taken, may be gone, or may be cached twice. Claim it in
// the database before you run it.
//
// A worker takes a candidate in two steps, so that it can wait for a permit in between while it holds no candidate:
//
//	for {
//		shard, ok := cache.WaitForWork()
//		if !ok {
//			return // the cache is closed
//		}
//		// ... wait for a permit to work on the shard ...
//		job, ok := cache.TryPopFrom(shard)
//		if !ok {
//			// Another worker was first. Give the permit back and wait again.
//			continue
//		}
//		// ... claim the step of the job, and run it ...
//	}
package candidates

import (
	"cmp"
	"math"
	"slices"
	"sort"
	"sync"
)

// Job is a candidate: a step, the shard that it is on, and its priority band. A lower band is better.
type Job struct {
	StepID int
	Shard  int
	// Priority is the step's band. [Cache.Offer] overwrites it with the priority that it is given.
	Priority int
	// LineageID names a group of steps on the shard that [Cache.HoldLineage] can hold back together, or is 0 for none.
	LineageID int

	offered bool // admitted by Offer rather than planned; cleared before a job leaves the cache
}

// Cache holds the candidates of all shards of this replica. Call [Cache.Init] before anything else. All other methods
// are safe for concurrent use.
type Cache struct {
	mu    sync.Mutex
	cond  *sync.Cond
	parts map[int]*partition
	size  int // global capacity, twice the worker count (see Init/Resize); the refillers' plan bound
	// waiting is how many callers are parked in cond.Wait right now, maintained around both Wait sites.
	// Refill wakes at most this many, because a wake beyond it is a call that finds nobody - see wake.
	waiting int
	closed  bool
}

// partition is one shard's slice of the cache, kept in BAND ORDER - best band first, and within a band in
// the order the plan chose, then the order Offer admitted. The head is therefore always the best candidate
// the partition holds, which is what lets every take be a pop from the front.
type partition struct {
	items []Job
	// offered is how many of the CURRENTLY resident items arrived by Offer rather than by Refill. Refill
	// subtracts it from the discard count so the refiller's waste signal is not charged for candidates it
	// never selected.
	offered int
	// limit is the worst band Offer admits - the plan's reach, set by the Refill that planned the partition,
	// and math.MaxInt before any Refill has. FROZEN until the next Refill, however the partition drains: see Offer.
	limit int
	// reserved is how many workers WaitForWork has routed here that have not yet reached their TryPopFrom -
	// in the engine, the workers queued at this shard's gate. Routing ranks by what is left once they are
	// served (unreserved), so workers peeking at the same instant spread across shards instead of all
	// choosing the deepest. A Refill leaves it alone: those workers are still on their way and will pop
	// from the new batch.
	reserved int
	// held is every held lineage of this shard, each with its candidates in band order. They are kept OUT of
	// items, so nothing that routes, ranks, takes, wakes or bounds sees them: a held candidate is one no worker
	// may take. A key with no candidates is still held. Refill files its batch's held candidates here, and
	// ReleaseLineage merges a lineage's back into items.
	held map[int][]Job
}

// heldLen is how many candidates the partition holds back.
func (p *partition) heldLen() int {
	n := 0
	for _, jobs := range p.held {
		n += len(jobs)
	}
	return n
}

// newPartition is a partition no Refill has planned yet: it admits a doorbell at any band, since no plan has said
// what is waiting uncached.
func newPartition() *partition {
	return &partition{limit: math.MaxInt}
}

// unreserved is how many of this partition's candidates no routed worker is already on its way to take.
// Negative when a Refill shrank the partition below its reservations.
func (p *partition) unreserved() int {
	return len(p.items) - p.reserved
}

// floor is the band of the candidate the next caller would take from this partition, or math.MaxInt when
// there is none. It is the key every take ranks partitions by.
//
// Routing reads PAST the reservations: the workers already routed here will take the first `reserved`
// candidates, so the next one routed gets the one after them. Ranking by the head instead would send a second
// worker to a partition holding `1 5 5` while another holds `3 3`, behind the first worker who is on its way to
// the 1 - and it would run a 5 ahead of the 3s. A pop ignores reservations, so it reads the head.
func (p *partition) floor(routing bool) int {
	i := 0
	if routing {
		i = max(0, p.reserved)
	}
	if i >= len(p.items) {
		return math.MaxInt
	}
	return p.items[i].Priority
}

// take removes and returns the head. Callers hold c.mu and have checked the partition is non-empty.
func (p *partition) take() Job {
	j := p.items[0]
	if j.offered {
		p.offered--
		j.offered = false
	}
	p.items = p.items[1:]
	if len(p.items) == 0 {
		p.items = nil
	}
	return j
}

// Init empties the cache, opens it, and sets its capacity to twice the number of workers, or 1 if workers is not
// positive. Call it before first use, or to use the cache again after [Cache.Close]. No other call may be in progress,
// including those of workers that Close is still releasing.
func (c *Cache) Init(workers int) {
	c.cond = sync.NewCond(&c.mu)
	c.parts = map[int]*partition{}
	c.size = max(1, 2*workers)
	c.closed = false
}

// Capacity returns how many candidates the cache should hold, over all shards together. Use it as the capacity of the
// plan that each refill is based on. The cache can hold more for a while, since only Offer and Resize enforce the
// capacity.
func (c *Cache) Capacity() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.size
}

// anyUnreserved reports whether some partition holds a candidate no routed worker is on its way to take.
// Callers hold c.mu.
func (c *Cache) anyUnreserved() bool {
	for _, p := range c.parts {
		if p.unreserved() > 0 {
			return true
		}
	}
	return false
}

// totalLen is the current number of buffered candidates across all partitions. Callers hold c.mu.
func (c *Cache) totalLen() int {
	n := 0
	for _, p := range c.parts {
		n += len(p.items)
	}
	return n
}

// Resize sets the capacity to twice the number of workers, or 1 if workers is not positive. Call it when the number of
// candidates that this replica can claim changes, such as when replicas join or leave and its share of the database
// connections with them.
//
// If the cache holds more than the new capacity, each shard loses candidates in proportion to how many it has, worst
// band first. Their steps stay pending in the database, and a later refill can select them again. Candidates that
// [Cache.HoldLineage] holds back neither count nor get dropped. On a closed cache, Resize does nothing.
func (c *Cache) Resize(workers int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.size = max(1, 2*workers)
	total := c.totalLen()
	if total <= c.size {
		return
	}
	// Proportional targets: floor(len*size/total) each, then hand the leftover slots out by largest
	// remainder (tie: lower shard), never past a partition's current depth.
	shards := make([]int, 0, len(c.parts))
	for s := range c.parts {
		shards = append(shards, s)
	}
	sort.Ints(shards)
	targets := make(map[int]int, len(shards))
	assigned := 0
	for _, s := range shards {
		t := len(c.parts[s].items) * c.size / total
		targets[s] = t
		assigned += t
	}
	order := append([]int(nil), shards...)
	sort.SliceStable(order, func(a, b int) bool {
		ra := len(c.parts[order[a]].items) * c.size % total
		rb := len(c.parts[order[b]].items) * c.size % total
		if ra != rb {
			return ra > rb
		}
		return order[a] < order[b]
	})
	for _, s := range order {
		if assigned >= c.size {
			break
		}
		if targets[s] < len(c.parts[s].items) {
			targets[s]++
			assigned++
		}
	}
	for _, s := range shards {
		p := c.parts[s]
		if len(p.items) > targets[s] {
			// The trim cuts the tail, which is the worst band.
			for _, j := range p.items[targets[s]:] {
				if j.offered {
					p.offered--
				}
			}
			p.items = p.items[:targets[s]]
			if len(p.items) == 0 {
				p.items = nil
			}
		}
	}
}

// Pop takes the next candidate, and waits for one if there is none. It picks the shard with the best band, then the one
// with the most candidates, then the lowest shard number. ok is false once the cache is closed and empty: the
// candidates that are left at a close are still handed out.
//
// Pop is for a caller that needs no permit between finding work and taking it. It ignores the reservations of
// [Cache.WaitForWork], so do not use the two together.
func (c *Cache) Pop() (j Job, ok bool) {
	c.mu.Lock()
	for c.totalLen() == 0 && !c.closed {
		c.waiting++
		c.cond.Wait()
		c.waiting--
	}
	best, _ := c.bestPartition(false, nil)
	if best == nil {
		c.mu.Unlock()
		return Job{}, false
	}
	j = best.take()
	c.mu.Unlock()
	return j, true
}

// bestPartition returns the partition to drain and its shard, or nil when none qualifies. Callers hold c.mu.
// Selection is lowest floor - the band the caller would take there; ties break by unreserved depth (deepest first - round-robin would hand every
// shard an equal share of workers regardless of backlog), then by lower shard index for determinism.
//
// routing restricts the choice to partitions with an unreserved candidate, which is how WaitForWork routes a
// worker, so a better-banded partition whose every candidate already has a worker on its way is passed over
// for a worse band on another shard. skip, when set, names shards not to choose.
func (c *Cache) bestPartition(routing bool, skip func(shard int) bool) (*partition, int) {
	var best *partition
	bestShard := 0
	for shard, p := range c.parts {
		if len(p.items) == 0 || (routing && p.unreserved() <= 0) || (skip != nil && skip(shard)) {
			continue
		}
		if best == nil {
			best, bestShard = p, shard
			continue
		}
		bf, pf := best.floor(routing), p.floor(routing)
		bd, pd := best.unreserved(), p.unreserved()
		switch {
		case pf < bf:
			best, bestShard = p, shard
		case pf == bf && pd > bd:
			best, bestShard = p, shard
		case pf == bf && pd == bd && shard < bestShard:
			best, bestShard = p, shard
		}
	}
	return best, bestShard
}

// WaitForWork waits until there is a candidate that no other worker is already on its way to, and returns the shard to
// take it from. It picks the shard by the band of that candidate, then by how many such candidates the shard has, then
// by the lowest shard number. ok is false only once the cache is closed, even if it still holds candidates.
//
// WaitForWork reserves one of the shard's candidates for the caller, so that other workers are sent elsewhere. Follow
// it with exactly one [Cache.TryPopFrom] on that shard, which ends the reservation. If you stop in between, the shard
// keeps one candidate that no worker is sent to, so do that only once the cache is closed.
//
// The reservation is not a promise. The candidate can be gone by the time you take it, or a better one can have
// arrived.
func (c *Cache) WaitForWork() (shard int, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for !c.anyUnreserved() && !c.closed {
		c.waiting++
		c.cond.Wait()
		c.waiting--
	}
	if c.closed {
		return 0, false
	}
	p, shard := c.bestPartition(true, nil)
	p.reserved++
	return shard, true
}

// TryPopFrom takes the best candidate of one shard without waiting, and ends the caller's reservation there, whether it
// gets a candidate or not. ok is false if the shard has none or the cache is closed. Go back to [Cache.WaitForWork] in
// both cases, which tells you if the cache is closed. An empty shard only means that others were faster.
func (c *Cache) TryPopFrom(shard int) (j Job, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return Job{}, false
	}
	p := c.parts[shard]
	if p != nil && p.reserved > 0 {
		p.reserved--
	}
	if p == nil || len(p.items) == 0 {
		return Job{}, false
	}
	return p.take(), true
}

// Reroute moves the caller's reservation from one shard to the best other shard with a candidate that no worker is on
// its way to, and returns that shard. Use it when you cannot start on the shard that [Cache.WaitForWork] returned, such
// as when it has no permit free. List in tried the shards that you already gave up on. ok is false if there is no other
// shard or the cache is closed. The reservation then stays where it is, and shard is the one that you passed in.
func (c *Cache) Reroute(from int, tried []int) (shard int, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return from, false
	}
	best, shard := c.bestPartition(true, func(s int) bool { return s == from || slices.Contains(tried, s) })
	if best == nil {
		return from, false
	}
	c.moveReservationLocked(from, best)
	return shard, true
}

// MoveReservation moves the caller's reservation from one shard to another, whether or not that shard has a candidate.
// Use it to go back to the first shard and wait there, after [Cache.Reroute] found no shard that you could start on. If
// the two shards are the same or the cache is closed, it does nothing.
func (c *Cache) MoveReservation(from, to int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || from == to {
		return
	}
	p := c.parts[to]
	if p == nil {
		p = newPartition()
		c.parts[to] = p
	}
	c.moveReservationLocked(from, p)
}

// moveReservationLocked releases a reservation on from and takes one on to. Callers hold c.mu.
func (c *Cache) moveReservationLocked(from int, to *partition) {
	if p := c.parts[from]; p != nil && p.reserved > 0 {
		p.reserved--
	}
	to.reserved++
}

// PeekShard returns the shard that [Cache.WaitForWork] would return right now, without waiting or reserving anything.
// ok is false if there is no candidate that no worker is on its way to, or the cache is closed. The answer can be out
// of date by the time you use it.
func (c *Cache) PeekShard() (shard int, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, false
	}
	p, shard := c.bestPartition(true, nil)
	return shard, p != nil
}

// Refill replaces all candidates of one shard with batch, and wakes a waiting worker for each new candidate that no
// other worker is on its way to. The cache sorts the batch by band and keeps the order within a band. It takes over the
// slice, so do not use it afterward.
//
// Pass an empty batch if nothing is due on the shard, so that no worker wastes a claim on what was cached before. If
// the scan or the fetch failed, do not call Refill: what is due is then unknown, and the cached candidates are the best
// that the workers have.
//
// The limit is the worst band that [Cache.Offer] accepts for the shard until the next Refill. Pass the worst band that
// the plan had capacity for, or math.MaxInt if the plan covered everything due. Pass math.MaxInt with an empty batch as
// well, so that a step that comes due on the shard can run if there is nothing better in the cache.
//
// Candidates of a lineage that [Cache.HoldLineage] holds are replaced too, and those in the batch are held back in
// turn.
//
// discarded is how many candidates were thrown away before a worker took them, without those that came from Offer. It
// tells how much the refiller supplies in excess. On a closed cache, Refill does nothing and returns 0.
func (c *Cache) Refill(shard int, batch []Job, limit int) (discarded int) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return 0
	}
	p := c.parts[shard]
	if p == nil {
		p = newPartition()
		c.parts[shard] = p
	}
	// Only the refiller's OWN un-popped selections are waste it can act on; candidates the doorbell
	// admitted were never its choice, and charging them here would make the oversupply ratio read high
	// exactly when the doorbell is working well.
	discarded = len(p.items) + p.heldLen() - p.offered
	p.offered = 0
	p.limit = limit
	slices.SortStableFunc(batch, func(a, b Job) int { return cmp.Compare(a.Priority, b.Priority) })
	// A held lineage's candidates are replaced like the rest, and filed away from items as they arrive. The
	// lineage stays held: whether it is, is its owner's call, not the plan's.
	if len(p.held) > 0 {
		for lineageID := range p.held {
			p.held[lineageID] = nil
		}
		runnable := batch[:0]
		for _, j := range batch {
			if _, held := p.held[j.LineageID]; held {
				p.held[j.LineageID] = append(p.held[j.LineageID], j)
			} else {
				runnable = append(runnable, j)
			}
		}
		batch = runnable
	}
	if len(batch) == 0 {
		batch = nil // Pop's empty representation, so Len/append behave identically either way
	}
	// Deliberately NOT trimmed to c.size. The bound is a sizing target, not an invariant: Offer admits into a
	// non-empty partition only below it and Resize enforces it when the bound moves, but each refiller slices its batch from its own
	// roll of the global plan, so the sum of independently-rolled slices can transiently overshoot the bound and
	// simply drains within a cycle. Trimming here would make the bound strict for the first time, and nothing
	// needs it to be.
	p.items = batch
	// Read under the lock; a waiter Signal has already picked cannot leave Wait until we release, so this
	// cannot undercount the ones about to go. Only unreserved candidates can be routed to a woken waiter.
	wake := min(max(0, p.unreserved()), c.waiting)
	c.mu.Unlock()
	// ONE WAKE PER CANDIDATE, not a broadcast. A refill admits at most the cache's capacity, so a broadcast
	// wakes the WHOLE parked crew to hand out that many jobs and the rest contend on the single mutex and
	// re-park: useful work per wake is fixed while the herd grows with the crew. Go has no wake-N, and a
	// Signal loop IS wake-N.
	//
	// Under-waking cannot strand a candidate, which is what makes the bound safe: a waiter only parks when it
	// finds no unreserved candidate, so a woken worker that loses its race re-checks and keeps going rather
	// than parking on top of work it could take. The floor on parallelism is therefore whoever is already
	// awake, and this adds one worker per unreserved candidate on top of that.
	for range wake {
		c.cond.Signal()
	}
	return discarded
}

// Offer adds a single candidate to its shard between two refills, so that a step that just became due can run without
// waiting for the next plan. It sets the job's priority to the given one, and wakes a waiting worker. If admitted is
// false, the step waits for a later refill to select it.
//
// Offer accepts the candidate by these rules:
//
//   - The priority must be no worse than the limit of the shard's last [Cache.Refill]. Work at the limit may still be
//     waiting outside the cache, and a worse band must not run before it. This holds even if the shard has no
//     candidates left. A shard that was never refilled has no limit.
//   - If the shard has no candidates, nothing else is required, even if the cache as a whole is full.
//   - Otherwise the cache must hold fewer candidates than its capacity. The new candidate goes behind those of its own
//     band or better, and ahead of the worse ones.
//
// Offer declines a candidate of a lineage that [Cache.HoldLineage] holds, and every candidate once the cache is closed.
// It does not check whether the step is already cached.
func (c *Cache) Offer(j Job, priority int) (admitted bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	p := c.parts[j.Shard]
	if p == nil {
		p = newPartition()
		c.parts[j.Shard] = p
	}
	j.Priority = priority
	j.offered = true
	if _, held := p.held[j.LineageID]; held {
		return false // no worker may take it while its lineage is held; a later Refill selects it
	}
	switch {
	case priority > p.limit:
		return false // worse than the plan reached - see above
	case len(p.items) == 0:
		p.items = []Job{j}
	case c.totalLen() < c.size:
		at := sort.Search(len(p.items), func(i int) bool { return p.items[i].Priority > priority })
		p.items = slices.Insert(p.items, at, j)
	default:
		return false // no vacated slot to take
	}
	p.offered++
	c.cond.Signal()
	return true
}

// HoldLineage stops handing out the candidates of one lineage on one shard, until [Cache.ReleaseLineage]. It holds back
// those that are cached now and those that a later Refill brings, and Offer declines new ones. Held candidates stay
// cached, so that a release can hand them out at once, but do not count toward the capacity.
//
// Holding a lineage twice is the same as holding it once, and one release ends it. Lineage 0 cannot be held. On a
// closed cache, HoldLineage does nothing.
func (c *Cache) HoldLineage(shard, lineageID int) {
	if lineageID == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	p := c.parts[shard]
	if p == nil {
		p = newPartition()
		c.parts[shard] = p
	}
	if _, held := p.held[lineageID]; held {
		return
	}
	if p.held == nil {
		p.held = map[int][]Job{}
	}
	var heldJobs []Job
	runnable := p.items[:0]
	for _, j := range p.items {
		if j.LineageID == lineageID {
			heldJobs = append(heldJobs, j)
		} else {
			runnable = append(runnable, j)
		}
	}
	// Cleared past the new end, so the backing array holds no copy of a job it no longer lists.
	clear(p.items[len(runnable):])
	p.items = runnable
	if len(p.items) == 0 {
		p.items = nil
	}
	p.held[lineageID] = heldJobs
}

// ReleaseLineage hands out the candidates of a held lineage again. Each goes behind the cached candidates of its own
// band or better, and a waiting worker is woken for each one that no other worker is on its way to. If the lineage is
// not held or the cache is closed, it does nothing.
func (c *Cache) ReleaseLineage(shard, lineageID int) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	p := c.parts[shard]
	if p == nil {
		c.mu.Unlock()
		return
	}
	released, held := p.held[lineageID]
	if !held {
		c.mu.Unlock()
		return
	}
	delete(p.held, lineageID)
	if len(released) == 0 {
		c.mu.Unlock()
		return
	}
	p.items = mergeByBand(p.items, released)
	wake := min(len(released), max(0, p.unreserved()), c.waiting)
	c.mu.Unlock()
	for range wake {
		c.cond.Signal()
	}
}

// mergeByBand merges two band-ordered lists into one, taking a's entry first where the bands are equal.
func mergeByBand(a, b []Job) []Job {
	out := make([]Job, 0, len(a)+len(b))
	i, k := 0, 0
	for i < len(a) && k < len(b) {
		if b[k].Priority < a[i].Priority {
			out = append(out, b[k])
			k++
		} else {
			out = append(out, a[i])
			i++
		}
	}
	out = append(out, a[i:]...)
	return append(out, b[k:]...)
}

// Len returns the number of cached candidates of all shards, including those that [Cache.HoldLineage] holds back.
func (c *Cache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.totalLen()
	for _, p := range c.parts {
		n += p.heldLen()
	}
	return n
}

// Close releases every worker that waits in [Cache.WaitForWork] or [Cache.Pop], and makes later calls that add or
// change candidates do nothing. Closing twice, or closing a cache that was never initialized, does nothing.
func (c *Cache) Close() {
	if c.cond == nil {
		return
	}
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.cond.Broadcast()
}
