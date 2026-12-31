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

package peers

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/seamster"
	"github.com/microbus-io/sequel"
	"github.com/microbus-io/testarossa"
)

// selfID is the replica identity every rig is built with; the registry is keyed on it.
const selfID = 4242

// selfRunID is the run every rig's Sonar speaks for.
const selfRunID = 74242

// staleAge is any age old enough that no live beat could have produced it. The dispatch column's default
// sits decades back, so this separates "never" from "just now" unambiguously.
const staleAge = 24 * 60 * 60 * 1000.0

// testWindows are the classification thresholds the pure-policy tests apply, spelled out rather than taken
// from the constants so a change in policy shows up as a changed expectation and not a changed test.
var testWindows = windows{fresh: 40000, dispatch: 5000, straggler: 80000}

// fakeClock is the Sonar's clock under test. Every time-dependent decision - blindness, the healthy run
// behind the prune, the beat cadence - is driven by advancing it rather than by sleeping, so the tests stay
// fast and parallel.
//
// step makes every reading of the clock cost time, which is how a pass takes a measurable interval against a
// clock the test drives. Zero for every test but the pacing one, where the whole question is what a pass
// costs.
type fakeClock struct {
	ns   atomic.Int64
	step atomic.Int64
}

func newFakeClock() *fakeClock {
	c := &fakeClock{}
	c.ns.Store(time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC).UnixNano())
	return c
}

func (c *fakeClock) now() time.Time {
	// One load, so the value advanced by and the value subtracted back are the same one.
	step := c.step.Load()
	return time.Unix(0, c.ns.Add(step)-step).UTC()
}
func (c *fakeClock) advance(d time.Duration) { c.ns.Add(int64(d)) }

// rig is one Sonar over its own isolated, migrated database.
type rig struct {
	s   *Sonar
	db  *sequel.DB
	clk *fakeClock
}

// newRig stands up an isolated database for the test and wires a Sonar over it on a fake clock.
// internal/database is a test-only dependency here - the Sonar itself never opens or closes a handle.
//
// The cadences and windows are plain fields, immutable once anything is driven, so a test wanting different
// ones assigns them here rather than through an API no owner would call.
func newRig(t *testing.T) *rig {
	t.Helper()
	return newRigWith(t, nil)
}

// newRigWith is newRig with the Sonar reporting through d.
func newRigWith(t *testing.T, d *diagnostics.Diags) *rig {
	t.Helper()
	var set database.ShardSet
	assert := testarossa.For(t)
	assert.NoError(set.Open(context.Background(), database.Config{
		Shards:      map[int]database.ShardConfig{1: {MaxIdleConns: 2, MaxOpenConns: 4}},
		TestID:      database.TestID(t.Name()),
		TestConnCap: 4,
	}))
	t.Cleanup(set.Close)
	sh, err := set.Shard(1)
	assert.MustNoError(err)
	db := sh.DB()
	s, err := New(selfID, selfRunID, sh, d)
	assert.NoError(err)
	clk := newFakeClock()
	// Both, together: New seeded lastGood from the real clock, which against the fake one would read as
	// either decades of blindness or none at all.
	s.now = clk.now
	seeded := clk.now()
	s.lastGood.Store(&seeded)
	return &rig{s: s, db: db, clk: clk}
}

// addPeer inserts another replica's row with both timestamps placed at a chosen age, its run the same number as its
// id. Ages are computed in SQL against the database clock - never round-tripped through Go - so "stale" means the same
// thing here as it does to the Sonar.
func (r *rig) addPeer(t *testing.T, id int64, seenAge, dispatchAge time.Duration) {
	t.Helper()
	assert := testarossa.For(t)
	_, err := r.db.ExecContext(context.Background(),
		"INSERT INTO dwarf_peers (engine_id, run_id, seen_at, dispatched_at, ordering_seq) VALUES (?, ?,"+
			" DATE_ADD_MILLIS(NOW_UTC(), ?), DATE_ADD_MILLIS(NOW_UTC(), ?), ?)",
		id, id, -seenAge.Milliseconds(), -dispatchAge.Milliseconds(), time.Now().UnixMilli())
	assert.NoError(err)
}

// ids returns the registry's engine ids, so a test can see what a delete did or did not remove.
func (r *rig) ids(t *testing.T) []int64 {
	t.Helper()
	assert := testarossa.For(t)
	rows, err := r.db.QueryContext(context.Background(),
		"SELECT engine_id FROM dwarf_peers ORDER BY engine_id")
	if !assert.NoError(err) {
		return nil
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		assert.NoError(rows.Scan(&id))
		out = append(out, id)
	}
	return out
}

// row returns one registry row as the Sonar would read it.
func (r *rig) row(t *testing.T, id int64) peer {
	t.Helper()
	assert := testarossa.For(t)
	var found peer
	for _, p := range r.read(t) {
		if p.engineID == id {
			found = p
		}
	}
	// Reported here rather than left to the caller: an absent row reads as a zero age, which would pass a
	// "this timestamp is fresh" assertion for the wrong reason.
	assert.NotZero(found.engineID, "no registry row for engine %d", id)
	return found
}

func (r *rig) read(t *testing.T) []peer {
	t.Helper()
	assert := testarossa.For(t)
	rows, err := r.s.read(context.Background())
	assert.NoError(err)
	return rows
}

// evidence returns an EvidenceFunc a test can move, standing in for the owner's dispatcher.
func evidence(turns *atomic.Uint64, busy, idle *atomic.Bool) EvidenceFunc {
	return func() (uint64, bool, bool) { return turns.Load(), busy.Load(), idle.Load() }
}

// TestPeers_ClassifyCountsAndOrdinal pins the two counts against one snapshot. Every fresh row divides the
// connection pool, only a row that also proved it dispatches divides the work, and the ordinal is a position
// among the latter - in the engine_id order the read imposes, which is what lets each replica derive a
// distinct one with no coordination.
func TestPeers_ClassifyCountsAndOrdinal(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	v := classify([]peer{
		{engineID: 10, seenAgeMs: 100, dispatchAgeMs: 100, working: true},    // fresh, dispatching
		{engineID: 20, seenAgeMs: 100, dispatchAgeMs: 30000, working: true},  // fresh, NOT dispatching (await-only/wedged)
		{engineID: selfID, seenAgeMs: 50, dispatchAgeMs: 200, working: true}, // us, dispatching
		{engineID: 90, seenAgeMs: 60000, dispatchAgeMs: 100, working: true},  // stale: counts for nothing
	}, selfID, true, testWindows)

	assert.Equal(3, v.replicas, "three fresh rows hold connections")
	assert.Equal(2, v.dispatchers, "only two of them proved they serve the shard")
	assert.Equal(1, v.ordinal, "we are second among the dispatchers, by engine id")
	assert.True(v.selfSeen)
	assert.Len(v.dead, 0, "60s is stale but not yet abandoned")

	// A row past the straggler age becomes a delete candidate, and only then.
	v = classify([]peer{
		{engineID: selfID, seenAgeMs: 50, dispatchAgeMs: 50, working: true},
		{engineID: 90, seenAgeMs: 90000, dispatchAgeMs: 90000, working: true},
	}, selfID, true, testWindows)
	assert.Equal([]int64{90}, v.dead)
}

// TestPeers_ClassifyCountsDraining pins the draining count: every OTHER fresh row stating it drains a
// dispatcher-sized share, whatever its working flag or dispatch evidence - a demoted replica finishing its
// steps is still working, one draining at shutdown has withdrawn - and never this replica, which accounts
// for its own share.
func TestPeers_ClassifyCountsDraining(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	v := classify([]peer{
		{engineID: 10, seenAgeMs: 100, dispatchAgeMs: 100, working: true},                     // dispatching
		{engineID: 20, seenAgeMs: 100, dispatchAgeMs: 30000, working: true, draining: true},   // demoted, finishing
		{engineID: 30, seenAgeMs: 100, dispatchAgeMs: 30000, working: false, draining: true},  // withdrawn at shutdown
		{engineID: 40, seenAgeMs: 100, dispatchAgeMs: 30000, working: true},                   // reader
		{engineID: selfID, seenAgeMs: 50, dispatchAgeMs: 50, working: true, draining: true},   // us
		{engineID: 90, seenAgeMs: 60000, dispatchAgeMs: 60000, working: true, draining: true}, // stale
	}, selfID, true, testWindows)
	assert.Equal(2, v.draining, "two fresh peers drain a share; self and the stale row do not count")
	assert.Equal(4, v.candidates, "a demoted replica draining its steps stays in the ranking")
}

// TestPeers_ClassifySelfAbsenceCutsBothWays pins the asymmetry that keeps a replica missing from its own
// registry from doing damage in the dangerous direction. It still counts ITSELF toward the pool divisor - it
// demonstrably exists, and under-counting there over-sizes every pool - but it must not appoint itself a
// dispatcher, because that divisor has to agree with what peers compute from the same table.
func TestPeers_ClassifySelfAbsenceCutsBothWays(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	v := classify([]peer{
		{engineID: 10, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
		{engineID: 20, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
	}, selfID, true, testWindows)

	assert.False(v.selfSeen)
	assert.Equal(3, v.replicas, "two peers plus this process, which exists whether or not its row does")
	assert.Equal(2, v.dispatchers, "self is never fudged into the work divisor")
	assert.Equal(-1, v.ordinal, "no ordinal means do not partition")

	// A row that EXISTS but has aged out counts the same way, and that case is the one worth stating: a stale
	// own row is exactly what a heartbeat starved of a connection produces, which is when over-sizing pools
	// would be most harmful.
	v = classify([]peer{
		{engineID: 10, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
		{engineID: selfID, seenAgeMs: 60000, dispatchAgeMs: 60000, working: true},
	}, selfID, true, testWindows)
	assert.True(v.selfSeen, "the row is there, so nothing needs re-registering")
	assert.Equal(2, v.replicas, "but it is not fresh, so we still count ourselves")
	assert.Equal(-1, v.ordinal)
}

// TestPeers_ClassifyNeverCondemnsSelf pins the guard that makes a fleet-wide wipe unreachable. A replica
// whose own row has gone stale - its beats failing, or its process stalled - must never put itself on the
// delete list: nothing refreshes a deleted row, because the beat only ever UPDATEs.
func TestPeers_ClassifyNeverCondemnsSelf(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	v := classify([]peer{
		{engineID: selfID, seenAgeMs: 999999, dispatchAgeMs: 999999, working: true},
		{engineID: 90, seenAgeMs: 999999, dispatchAgeMs: 999999, working: true},
	}, selfID, true, testWindows)

	assert.Equal([]int64{90}, v.dead, "every row is abandoned except ours")
	assert.Equal(1, v.replicas, "we still count ourselves")
}

// TestPeers_ReplicaFallIsWithheldAcrossAGap pins the direction that matters for the pool divisor. A rise
// publishes at once - it shrinks pools, the safe direction - while a fall is not believed on the strength of
// the one reading that ended a blind spell.
//
// The case is not one peer dying but a CORRELATED stall: a spell of database trouble stalls every replica's
// beat and every replica's read at once. It clears, and the first reading afterward shows a registry in which
// every row is stale, so every replica would compute a tiny count and grow to the full per-database budget
// simultaneously, against a database that is already sick.
func TestPeers_ReplicaFallIsWithheldAcrossAGap(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	fleet := []peer{
		{engineID: 10, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
		{engineID: 20, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
		{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
	}
	alone := fleet[2:]

	r.s.observe(ctx, fleet, nil)
	assert.Equal(3, r.s.Replicas(), "a rise is published immediately")

	// A gap, then a reading in which the fleet appears to have vanished.
	r.clk.advance(3 * r.s.scan)
	r.s.observe(ctx, alone, nil)
	assert.Equal(3, r.s.Replicas(), "the reading that ends a blind spell cannot shrink the fleet")

	// One more healthy reading is all it takes - a beat is far shorter than the read cadence, so by now every
	// live peer has refreshed its row and the count is real.
	r.clk.advance(r.s.scan)
	r.s.observe(ctx, alone, nil)
	assert.Equal(1, r.s.Replicas(), "confirmed on the next reading")

	// A RISE is never withheld, gap or no gap: it shrinks pools.
	r.clk.advance(3 * r.s.scan)
	r.s.observe(ctx, fleet, nil)
	assert.Equal(3, r.s.Replicas(), "growth in the fleet is always safe to believe")
}

// TestPeers_ClassifyRanksAgreeAcrossReplicas pins what makes the rank usable for choosing a shard's
// dispatchers with no coordination: every replica reading the same rows derives a DISTINCT rank, the ranks
// cover 0..n-1 exactly, a stale row takes no rank at all, and the order is the same on every shard - which is
// what lets an owner stagger each shard's cut along it.
func TestPeers_ClassifyRanksAgreeAcrossReplicas(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	fleet := []peer{
		{engineID: 10, seenAgeMs: 100, dispatchAgeMs: staleAge, working: true},
		{engineID: 20, seenAgeMs: 100, dispatchAgeMs: staleAge, working: true},
		{engineID: 30, seenAgeMs: 100, dispatchAgeMs: staleAge, working: true},
		{engineID: 40, seenAgeMs: 100, dispatchAgeMs: staleAge, working: true},
		{engineID: 90, seenAgeMs: 60000, dispatchAgeMs: staleAge, working: true}, // stale: ranks nobody
	}
	seen := map[int]bool{}
	for _, p := range fleet[:4] {
		v := classify(fleet, p.engineID, true, testWindows)
		assert.Equal(4, v.replicas)
		assert.True(v.rank >= 0 && v.rank < v.replicas, "rank %d out of range", v.rank)
		assert.False(seen[v.rank], "two replicas share rank %d", v.rank)
		seen[v.rank] = true
	}
}

// TestPeers_ClassifyRanksAnAbsentSelf pins the rank's self-absence posture, which follows the pool divisor's
// rather than the partition's: a replica whose row is missing still ranks itself among the peers it can see.
// The failure it prevents is a lone replica that cannot see its own row ranking nowhere and dispatching
// nothing.
func TestPeers_ClassifyRanksAnAbsentSelf(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	v := classify(nil, selfID, true, testWindows)
	assert.Equal(1, v.replicas)
	assert.Equal(0, v.rank, "alone and unseen, a replica still ranks first")

	fleet := []peer{
		{engineID: 10, seenAgeMs: 100, dispatchAgeMs: staleAge, working: true},
		{engineID: 20, seenAgeMs: 100, dispatchAgeMs: staleAge, working: true},
	}
	withSelf := append([]peer{{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: staleAge, working: true}}, fleet...)
	assert.Equal(classify(withSelf, selfID, true, testWindows).rank, classify(fleet, selfID, true, testWindows).rank,
		"a missing own row ranks exactly as a present one does")
}

// TestPeers_ClassifyNeverRanksAnIdlePeer pins what working=0 is for. Such a peer is counted - it holds
// connections - but takes no rank, because a rank is a claim on a dispatcher slot and a replica that will
// never dispatch would hold that slot empty. The count it is excluded from is what an owner divides a
// shard's budget by, so one worker beside an await-only peer must see itself as the only candidate.
func TestPeers_ClassifyNeverRanksAnIdlePeer(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var fleet []peer
	for id := int64(1); id <= 16; id++ {
		fleet = append(fleet, peer{engineID: id, seenAgeMs: 100, dispatchAgeMs: staleAge})
	}
	fleet = append(fleet, peer{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: staleAge, working: true})
	v := classify(fleet, selfID, true, testWindows)
	assert.Equal(17, v.replicas, "await-only peers still hold connections")
	assert.Equal(1, v.candidates, "but only this replica may dispatch")
	assert.Equal(0, v.rank, "so it ranks first however the scores fall")

	v = classify(fleet[:16], selfID, false, testWindows)
	assert.Equal(0, v.candidates, "a replica that is not working, with a missing row, does not count itself in either")
}

// TestPeers_RegisterWritesTheProfile pins that the row carries what the replica states about itself, and
// that the beat leaves it alone.
func TestPeers_RegisterWritesTheProfile(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	r.s.SetProfile(Profile{RTT: 1250 * time.Microsecond, Working: false})
	assert.NoError(r.s.register(ctx))
	r.s.publishBeat(ctx, false, false)
	var working int
	var rttUs int64
	assert.NoError(r.db.QueryRowContext(ctx,
		"SELECT working, rtt_us FROM dwarf_peers WHERE engine_id=?", selfID).Scan(&working, &rttUs))
	assert.Equal(0, working)
	assert.Equal(int64(1250), rttUs)
	assert.False(r.row(t, selfID).working, "and the read returns it")
}

// TestPeers_CutEntryThroughSustainedGaps pins that the withholding delays a promotion by one reading
// and no more, even when every reading is gapped - the regime a pass slower than 1.75x the scan interval
// settles into. Held against the published value instead, the rank ratcheted: each gapped reading kept the
// larger of the new rank and an already-held one, so a reader whose dispatchers left was never promoted.
func TestPeers_CutEntryThroughSustainedGaps(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	fleet := outrankedFleet()
	alone := fleet[len(fleet)-1:]

	r.s.observe(ctx, fleet, nil)
	ranked, _ := r.s.Rank()
	assert.True(ranked > 0)
	assert.False(r.s.InCut(), "outside the default rank-0 cut")

	// Every reading from here on ends a gap.
	r.clk.advance(3 * r.s.scan)
	r.s.observe(ctx, alone, nil)
	assert.False(r.s.InCut(), "the first reading after the fleet left is withheld")
	r.clk.advance(3 * r.s.scan)
	r.s.observe(ctx, alone, nil)
	rank, cands := r.s.Rank()
	assert.True(r.s.InCut(), "the second agrees with it, so it is believed though it too is gapped")
	assert.Equal(0, rank)
	assert.Equal(1, cands)
}

// TestPeers_ReplicaFallThroughSustainedGaps pins that a fall in the replica count, like the cut and the
// candidate count, is withheld for one reading and no more when every reading is gapped. Held against the
// published value instead, the count could not fall until a reading arrived on time, so under a slow pass it
// lagged the candidate count - the two values one reading describes disagreed.
func TestPeers_ReplicaFallThroughSustainedGaps(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	fleet := []peer{
		{engineID: 10, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
		{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
	}
	alone := fleet[1:]

	r.s.observe(ctx, fleet, nil)
	assert.Equal(2, r.s.Replicas())

	// Every reading from here on ends a gap.
	r.clk.advance(3 * r.s.scan)
	r.s.observe(ctx, alone, nil)
	_, cands := r.s.Rank()
	assert.Equal(2, r.s.Replicas(), "the first reading after the peer left is withheld")
	assert.Equal(2, cands)
	r.clk.advance(3 * r.s.scan)
	r.s.observe(ctx, alone, nil)
	_, cands = r.s.Rank()
	assert.Equal(1, r.s.Replicas(), "the second agrees with it, so it is believed though it too is gapped")
	assert.Equal(1, cands, "and the candidate count falls on the same reading")
}

// TestPeers_WithdrawDropsTheReplicaFromEveryRanking pins what a draining replica publishes: its row stays -
// it still holds connections - but it no longer ranks, and a repair cannot put it back in the running.
func TestPeers_WithdrawDropsTheReplicaFromEveryRanking(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	assert.NoError(r.s.register(ctx))
	assert.True(r.row(t, selfID).working, "a Sonar given no profile registers as working")
	assert.NoError(r.s.Withdraw(ctx, false))
	assert.False(r.row(t, selfID).working, "withdrawn in place")
	_, err := r.db.ExecContext(ctx, "DELETE FROM dwarf_peers WHERE engine_id=?", selfID)
	assert.NoError(err)
	assert.NoError(r.s.register(ctx))
	assert.False(r.row(t, selfID).working, "and a repair writes the same flag")
}

// TestPeers_WithdrawSurvivesARacingRepair pins that a withdrawal cannot be undone by a registration repair
// running at the same moment. Unserialized, a repair that loaded the profile before Withdraw flipped it
// INSERTed the row after Withdraw's UPDATE had matched nothing, writing the replica back into the ranking.
func TestPeers_WithdrawSurvivesARacingRepair(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	// ONE rig, reset between rounds: every rig reserves connections from a per-driver test budget until the
	// test ends, so a rig per round exhausts it on a real database and the test waits on itself forever.
	r := newRig(t)
	for i := range 400 {
		_, err := r.db.ExecContext(ctx, "DELETE FROM dwarf_peers WHERE engine_id=?", selfID)
		assert.NoError(err)
		r.s.SetProfile(Profile{Working: true})
		var wg sync.WaitGroup
		wg.Go(func() { assert.NoError(r.s.register(ctx)) })
		wg.Go(func() { assert.NoError(r.s.Withdraw(ctx, false)) })
		wg.Wait()
		if !assert.False(r.row(t, selfID).working, "round %d: a racing repair re-ranked the withdrawn replica", i) {
			return
		}
	}
}

// TestPeers_WithdrawStatesDraining pins that a withdrawal can state, in the same write, that the replica
// still holds a dispatcher's share while it drains - and that a registration repair keeps the statement,
// as it keeps the working flag.
func TestPeers_WithdrawStatesDraining(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	assert.NoError(r.s.register(ctx))
	assert.False(r.row(t, selfID).draining, "a fresh registration states no drain")
	assert.NoError(r.s.Withdraw(ctx, true))
	row := r.row(t, selfID)
	assert.False(row.working)
	assert.True(row.draining, "withdrawn and draining in one write")
	_, err := r.db.ExecContext(ctx, "DELETE FROM dwarf_peers WHERE engine_id=?", selfID)
	assert.NoError(err)
	assert.NoError(r.s.register(ctx))
	assert.True(r.row(t, selfID).draining, "and a repair writes the same statement")
}

// TestPeers_BeatCannotUndoAWithdrawal pins that the beat and Withdraw are serialized. The beat carries the
// draining statement, and one that loaded it before Withdraw raised it and wrote after Withdraw's UPDATE
// would put the old value back - leaving a withdrawn replica's share uncounted by every peer until the next
// pass.
func TestPeers_BeatCannotUndoAWithdrawal(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	// ONE rig, reset between rounds, for the same connection-budget reason as the repair race above.
	r := newRig(t)
	assert.NoError(r.s.register(ctx))
	for i := range 400 {
		r.s.SetProfile(Profile{Working: true})
		r.s.SetDraining(false)
		_, err := r.db.ExecContext(ctx, "UPDATE dwarf_peers SET working=1, draining=0 WHERE engine_id=?", selfID)
		assert.NoError(err)
		r.s.nextBeat = time.Time{} // every round's pass beats
		var wg sync.WaitGroup
		wg.Go(func() { r.s.pass(ctx) })
		wg.Go(func() { assert.NoError(r.s.Withdraw(ctx, true)) })
		wg.Wait()
		if !assert.True(r.row(t, selfID).draining, "round %d: a racing beat undid the withdrawal's statement", i) {
			return
		}
	}
}

// TestPeers_DrainingRidesTheReadCadenceWhenItFlips pins that a change in the draining statement is
// published by the next pass rather than the next beat, in both directions - raised, so peers divide around
// the share promptly, and lowered, so they grow back into it promptly.
func TestPeers_DrainingRidesTheReadCadenceWhenItFlips(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	assert.NoError(r.s.register(ctx))
	r.s.pass(ctx)
	due := r.s.nextBeat

	r.s.SetDraining(true)
	r.clk.advance(r.s.scan)
	r.s.pass(ctx)
	assert.True(r.s.nextBeat.After(due), "a raised statement beats off-cadence")
	assert.True(r.row(t, selfID).draining)

	due = r.s.nextBeat
	r.s.SetDraining(false)
	r.clk.advance(r.s.scan)
	r.s.pass(ctx)
	assert.True(r.s.nextBeat.After(due), "and so does a lowered one")
	assert.False(r.row(t, selfID).draining)
}

// TestPeers_DrainingFallIsWithheldAcrossAGap pins the draining count's version of the correlated-stall
// guard. A fall in the count grows every dispatcher's pool, so the reading that ends a blind spell cannot
// lower it; a rise shrinks pools and is believed at once.
func TestPeers_DrainingFallIsWithheldAcrossAGap(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	draining := []peer{
		{engineID: 1, seenAgeMs: 100, dispatchAgeMs: staleAge, working: true, draining: true},
		{engineID: 2, seenAgeMs: 100, dispatchAgeMs: staleAge, working: false, draining: true},
		{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
	}
	settled := []peer{
		{engineID: 1, seenAgeMs: 100, dispatchAgeMs: staleAge, working: true},
		{engineID: 2, seenAgeMs: 100, dispatchAgeMs: staleAge, working: false},
		{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
	}

	r.s.observe(ctx, draining, nil)
	assert.Equal(2, r.s.Draining())

	r.clk.advance(3 * r.s.scan)
	r.s.observe(ctx, settled, nil)
	assert.Equal(2, r.s.Draining(), "the reading that ends a blind spell cannot lower the count")
	r.clk.advance(r.s.scan)
	r.s.observe(ctx, settled, nil)
	assert.Equal(0, r.s.Draining(), "confirmed on the next reading")

	r.clk.advance(3 * r.s.scan)
	r.s.observe(ctx, draining, nil)
	assert.Equal(2, r.s.Draining(), "a rise is always safe to believe")
}

// TestPeers_CutEntryIsWithheldAcrossAGap pins the cut's version of the correlated-stall guard. After a
// stall every peer's row reads stale at once, so every replica would land in some shard's cut and claim a
// dispatcher slot - and with it a dispatcher's pool - simultaneously. Leaving the cut shrinks the pool and is
// believed at once; entering it waits one reading.
func TestPeers_CutEntryIsWithheldAcrossAGap(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	// Enough peers that self is certain to be outranked by at least one of them.
	fleet := outrankedFleet()
	alone := fleet[len(fleet)-1:]

	r.s.observe(ctx, fleet, nil)
	ranked, candidates := r.s.Rank()
	assert.True(ranked > 0, "self should be outranked by one of 16 peers")
	assert.Equal(17, candidates)

	r.clk.advance(3 * r.s.scan)
	r.s.observe(ctx, alone, nil)
	_, cands := r.s.Rank()
	assert.False(r.s.InCut(), "the reading that ends a blind spell cannot promote")
	assert.Equal(17, cands, "nor shrink the count the slots are derived from")

	r.clk.advance(r.s.scan)
	r.s.observe(ctx, alone, nil)
	rank, cands := r.s.Rank()
	assert.True(r.s.InCut(), "confirmed on the next reading")
	assert.Equal(0, rank)
	assert.Equal(1, cands)

	r.clk.advance(3 * r.s.scan)
	r.s.observe(ctx, fleet, nil)
	assert.False(r.s.InCut(), "leaving the cut is always safe to believe")
}

// TestPeers_FailedReadHoldsTheLastGoodFleet pins the rule the rest of the design rests on: a read that did
// not happen is not an observation that anybody left. Collapsing the count on a blip would GROW every pool
// derived from it, against a database that is evidently already unwell.
func TestPeers_FailedReadHoldsTheLastGoodFleet(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	r.s.observe(ctx, []peer{
		{engineID: 10, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
		{engineID: 20, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
		{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
	}, nil)
	assert.Equal(3, r.s.Replicas())

	for range 5 {
		r.clk.advance(r.s.scan)
		r.s.observe(ctx, nil, errors.New("registry unreachable"))
	}
	assert.Equal(3, r.s.Replicas(), "the fleet is held, not collapsed to one")
	assert.True(r.s.BlindFor() > 0, "and the owner can see that it is stale")
}

// TestPeers_PartitionFailsOpenWhenBlind pins the posture for the work divisor. Every reason to doubt the pair
// fails OPEN: not partitioning makes replicas select overlapping candidates, which costs a lost claim round
// trip, while partitioning on a stale pair leaves a class of steps that nobody selects.
func TestPeers_PartitionFailsOpenWhenBlind(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)

	r.s.observe(ctx, []peer{
		{engineID: 10, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
		{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
	}, nil)
	replicas, ordinal, ok := r.s.Partition()
	assert.True(ok, "two dispatchers and a known ordinal")
	assert.Equal(2, replicas)
	assert.Equal(1, ordinal)

	// One missed reading is not blindness - a healthy Sonar meets a transient error on any pass.
	r.clk.advance(2 * r.s.scan)
	_, _, ok = r.s.Partition()
	assert.True(ok, "still inside the grace")

	r.clk.advance(r.s.scan)
	_, _, ok = r.s.Partition()
	assert.False(ok, "the readings have stopped, so the pair can no longer be justified")

	// A solo dispatcher has nothing to divide, and a replica absent from the roster must not claim a class its
	// peers have handed to someone else.
	r.clk.advance(-3 * r.s.scan)
	r.s.observe(ctx, []peer{{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: 100, working: true}}, nil)
	_, _, ok = r.s.Partition()
	assert.False(ok, "a solo dispatcher partitions nothing")

	r.s.observe(ctx, []peer{
		{engineID: 10, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
		{engineID: 20, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
	}, nil)
	_, _, ok = r.s.Partition()
	assert.False(ok, "absent from the roster: decline rather than guess")
}

// TestPeers_BlindIsThePartitionsGrace pins that Blind turns true exactly when Partition stops splitting work, so an
// owner that acts on blindness shares the one threshold, and that a good reading clears it.
func TestPeers_BlindIsThePartitionsGrace(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	fleet := []peer{
		{engineID: 10, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
		{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
	}
	r.s.observe(ctx, fleet, nil)
	assert.False(r.s.Blind())

	r.clk.advance(2 * r.s.scan)
	_, _, ok := r.s.Partition()
	assert.True(ok)
	assert.False(r.s.Blind(), "still inside the grace")

	r.clk.advance(r.s.scan)
	_, _, ok = r.s.Partition()
	assert.False(ok)
	assert.True(r.s.Blind(), "past the grace, with the partition")

	r.s.observe(ctx, fleet, nil)
	assert.False(r.s.Blind(), "a good reading ends it")
}

// TestPeers_AReadingPublishesThePartitionOnTheShard pins the copy of the work partition the shard's other actors
// read: nothing before the first reading, Partition's pair after a good one, and no class at once when a reading
// does not divide the work. Its expiry is the shard's own (internal/database).
func TestPeers_AReadingPublishesThePartitionOnTheShard(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)

	_, _, ok := r.s.sh.Residency()
	assert.False(ok, "nothing before the first reading")

	r.s.observe(ctx, []peer{
		{engineID: 10, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
		{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: 100, working: true},
	}, nil)
	wantCount, wantOrdinal, wantOK := r.s.Partition()
	count, ordinal, ok := r.s.sh.Residency()
	assert.True(ok, "two dispatchers and a known ordinal")
	assert.Equal(wantOK, ok)
	assert.Equal(wantCount, count)
	assert.Equal(wantOrdinal, ordinal)

	r.s.observe(ctx, []peer{{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: 100, working: true}}, nil)
	_, _, ok = r.s.sh.Residency()
	assert.False(ok, "a solo dispatcher partitions nothing")
}

// TestPeers_RegisterInsertsThenUpdatesAndBeatNeverCreates pins the row's lifecycle. Registration creates it
// once and refreshes it if it is already there; the beat only ever refreshes. That is what lets Leave be
// final - a straggler beat matches nothing instead of resurrecting a replica that has gone.
func TestPeers_RegisterInsertsThenUpdatesAndBeatNeverCreates(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)

	assert.NoError(r.s.register(ctx))
	assert.Equal([]int64{selfID}, r.ids(t))
	assert.NoError(r.s.register(ctx), "registering again updates in place")
	assert.Equal([]int64{selfID}, r.ids(t))

	// Registration is INTENT, and the dispatch column is EVIDENCE: a replica earns it on its first turn, not
	// by announcing itself.
	assert.True(r.row(t, selfID).dispatchAgeMs > staleAge,
		"registration must not stamp the dispatch column")

	assert.NoError(r.s.Leave(ctx))
	assert.Len(r.ids(t), 0)
	r.s.publishBeat(ctx, true, false)
	assert.Len(r.ids(t), 0, "a beat must never re-create a deleted row")
}

// TestPeers_BeatStampsDispatchOnlyOnEvidence pins the distinction between the two timestamps. One says the
// replica is alive and holding connections, which is what the pool divisor counts; the other says it is
// genuinely serving this shard, which is what earns it a residue class of step ids. A replica handed a class
// it never selects strands the work in it, so the second must never be a claim.
func TestPeers_BeatStampsDispatchOnlyOnEvidence(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	assert.NoError(r.s.register(ctx))
	var turns atomic.Uint64
	var busy, idle atomic.Bool
	r.s.SetEvidence(evidence(&turns, &busy, &idle))

	// No turn behind it: alive, but no evidence of service.
	r.s.pass(ctx)
	assert.True(r.row(t, selfID).seenAgeMs < staleAge, "the beat proves this replica is alive")
	assert.True(r.row(t, selfID).dispatchAgeMs > staleAge, "and claims nothing more")

	// A turn is the evidence, and the next beat publishes it.
	turns.Store(1)
	r.clk.advance(r.s.beat)
	r.s.pass(ctx)
	assert.True(r.row(t, selfID).dispatchAgeMs < staleAge, "a completed turn earns the dispatch stamp")

	// An IN-FLIGHT turn is evidence too. A scan can legitimately outlast the dispatch window on a deep
	// backlog, and without this every healthy replica in a loaded fleet would drop out of the divisor at
	// once - exactly when overlapping selection costs the most.
	busy.Store(true)
	_, dispatched := r.s.dispatchEvidence()
	assert.True(dispatched, "a turn in flight is service, even with the counter unmoved")

	// Idling suppresses it outright, and the term stays explicit for the case a turn completed just before the
	// dispatcher went idle: over-counting dispatchers is the direction that strands work.
	busy.Store(false)
	turns.Store(2)
	idle.Store(true)
	_, dispatched = r.s.dispatchEvidence()
	assert.False(dispatched, "an idling dispatcher claims nothing, whatever the counter says")

	// With no evidence wired at all, a replica keeps its row alive and claims nothing - the await-only shape.
	// Absence of evidence must never read as evidence.
	r.s.SetEvidence(nil)
	_, dispatched = r.s.dispatchEvidence()
	assert.False(dispatched)
}

// TestPeers_EvidenceIsNotConsumedByLooking pins why the evidence is a plain counter rather than a flag the
// reader clears. A pass that only looks - because no beat was due - must leave the turn for the next beat to
// publish, or the one fact the owner cannot observe for itself would be silently swallowed.
func TestPeers_EvidenceIsNotConsumedByLooking(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	r := newRig(t)
	var turns atomic.Uint64
	var busy, idle atomic.Bool
	r.s.SetEvidence(evidence(&turns, &busy, &idle))

	turns.Store(1)
	for range 3 {
		_, dispatched := r.s.dispatchEvidence()
		assert.True(dispatched, "looking twice reports the same turn twice")
	}
}

// TestPeers_BeatRidesTheReadCadenceWhenServingStarts pins the early publish. A starting replica's first turn
// lands milliseconds after it starts, long before its next beat would be due, and until that turn is
// published the replica is absent from its own fleet's dispatcher count. Beating on the first turn bounds that to a
// scan interval instead of a beat interval.
func TestPeers_BeatRidesTheReadCadenceWhenServingStarts(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	assert.NoError(r.s.register(ctx))
	var turns atomic.Uint64
	var busy, idle atomic.Bool
	r.s.SetEvidence(evidence(&turns, &busy, &idle))

	r.s.pass(ctx)
	due := r.s.nextBeat
	assert.Equal(r.clk.now().Add(r.s.beat), due, "the first pass always beats")

	// Not due, nothing changed: no beat, so the schedule is untouched.
	r.clk.advance(r.s.scan)
	r.s.pass(ctx)
	assert.Equal(due, r.s.nextBeat, "an unremarkable pass does not beat")

	// The evidence bit turns on, so the beat rides this pass rather than waiting out the cadence.
	turns.Store(1)
	r.clk.advance(r.s.scan)
	r.s.pass(ctx)
	assert.True(r.s.nextBeat.After(due), "the first turn beats off-cadence")
	assert.True(r.row(t, selfID).dispatchAgeMs < staleAge)
}

// TestPeers_ASlowDispatcherBeatsOnItsCadence pins that a dispatcher whose turns take longer than a read beats no more
// often than any other: between two turns it reads as stopped, and that is no reason to beat.
func TestPeers_ASlowDispatcherBeatsOnItsCadence(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	for reads := 1; reads <= 4; reads++ { // from a turn on every read to one a second
		r := newRig(t)
		assert.NoError(r.s.register(ctx))
		var turns atomic.Uint64
		var busy, idle atomic.Bool
		r.s.SetEvidence(evidence(&turns, &busy, &idle))
		beats := 0
		for i := range 40 { // 10 seconds
			if i%reads == 0 {
				turns.Add(1)
			}
			due := r.s.nextBeat
			r.s.pass(ctx)
			if r.s.nextBeat != due {
				beats++
				assert.True(r.s.beatDispatched, "every beat says that it dispatches")
			}
			r.clk.advance(r.s.scan)
		}
		assert.Equal(10, beats, "a turn every %v", time.Duration(reads)*r.s.scan)
	}
}

// TestPeers_FailedBeatIsDueOnTheNextPass pins that a beat that failed is tried again on the very next pass, not
// a whole beat interval later. After an outage past the fresh window, the pass that first reaches the database
// must refresh this replica's row before it reads it: waiting out the cadence left the replica reading its own
// row stale, and stepping down from its cut, for up to a beat after every peer was back.
func TestPeers_FailedBeatIsDueOnTheNextPass(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	sm := seamster.New(true)
	r := newRigWith(t, seamsDiags(sm))
	assert.NoError(r.s.register(ctx))
	r.s.pass(ctx)

	// The outage: the row ages past the fresh window, and the beat that comes due fails.
	_, err := r.db.ExecContext(ctx, "UPDATE dwarf_peers SET seen_at=DATE_ADD_MILLIS(NOW_UTC(), ?) WHERE engine_id=?", -60000, selfID)
	assert.NoError(err)
	sm.Inject(diagnostics.FaultPeerBeatErr)
	r.clk.advance(r.s.beat)
	due := r.s.nextBeat
	r.s.pass(ctx)
	assert.True(r.row(t, selfID).seenAgeMs > 50000, "the failed beat wrote nothing")
	assert.Equal(due, r.s.nextBeat, "a failed beat leaves the beat due")

	// The database answers again: one read interval later, well inside a beat, the pass beats first.
	r.clk.advance(r.s.scan)
	r.s.pass(ctx)
	assert.True(r.row(t, selfID).seenAgeMs < 5000, "the next pass refreshed the row")
	assert.Equal(r.clk.now().Add(r.s.beat), r.s.nextBeat, "and the cadence restarts from the beat that landed")
}

// TestPeers_ReadIsUnfiltered pins that the read returns the whole table, stale rows included. The freshness
// decisions are this package's, not SQL's: that is what lets every window change without touching a
// statement, gives the hygiene delete its candidates from the same reading everything else is derived from,
// and keeps a row that is ABSENT distinguishable from one that is merely stale.
func TestPeers_ReadIsUnfiltered(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	assert.NoError(r.s.register(ctx))
	r.addPeer(t, 10, time.Second, time.Second)
	r.addPeer(t, 90, 10*time.Minute, 10*time.Minute)

	rows := r.read(t)
	assert.Equal(3, len(rows), "a ten-minute-old row is still returned")
	assert.Equal(int64(10), rows[0].engineID, "engine_id ascending, ordered by the database")
	assert.Equal(int64(90), rows[1].engineID)
	assert.Equal(int64(selfID), rows[2].engineID)
	assert.True(rows[1].seenAgeMs > 9*60*1000, "and its age is the database's arithmetic")
}

// TestPeers_JoinAnnouncesWaitsAndSeedsEveryGetter pins the startup sequence as one call. The wait is the
// point rather than an implementation detail: a joining replica sizes its pool for the fleet it is joining
// while its peers still hold pools sized for the fleet without it, so announcing first is what keeps the
// shard's connection budget from being exceeded even momentarily.
//
// The wait runs on the rig's clock, so the order is observed rather than timed: the row is in the registry
// when the wait begins, and the reading behind the getters is taken after it. The windows are widened
// because they are measured on the database clock, which no fake reaches: a stall of a few seconds before
// Join's read would age the peers' rows past the 5s dispatch window, and they would stop counting as
// dispatchers.
func TestPeers_JoinAnnouncesWaitsAndSeedsEveryGetter(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	r.s.dispatch, r.s.fresh, r.s.straggler = time.Hour, time.Hour, 2*time.Hour
	r.addPeer(t, 10, time.Second, time.Second)
	r.addPeer(t, 20, time.Second, time.Second)
	var turns atomic.Uint64
	var busy, idle atomic.Bool
	turns.Store(1) // a turn behind us, so this replica counts as a dispatcher
	r.s.SetEvidence(evidence(&turns, &busy, &idle))
	var waited time.Duration
	var announced []int64
	r.s.sleep = func(ctx context.Context, d time.Duration) bool {
		waited += d
		announced = r.ids(t)
		r.clk.advance(d + time.Millisecond) // the setup's own time, so Join's reading is gapped as in production
		return true
	}

	started := r.clk.now()
	assert.NoError(r.s.Join(ctx))
	replicas, ordinal, partitioned := r.s.Partition()
	seeded, readAt := r.s.Replicas(), *r.s.lastGood.Load()

	assert.Equal(2*r.s.scan, waited, "one wait of two read cadences")
	assert.Equal([]int64{10, 20, selfID}, announced, "announced before the wait, so peers shrink first")
	assert.Equal(3, seeded, "and every getter is seeded before the owner sizes anything")
	assert.True(partitioned)
	assert.Equal(3, replicas)
	assert.Equal(2, ordinal, "third by engine id among the dispatchers")
	assert.False(readAt.Before(started.Add(waited)), "and the reading behind them came after the wait")
}

// TestPeers_ReRegistersWhenItsRowIsMissing pins the one repair path. Nothing else can fix a missing row - the
// beat only UPDATEs, so a row that has gone is refreshed by nobody. Left alone, peers under-count the fleet
// and over-size their pools, the direction that collapses a database.
func TestPeers_ReRegistersWhenItsRowIsMissing(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	r.addPeer(t, 10, time.Second, time.Second)

	// Never registered: the very first pass notices and fixes it.
	r.s.pass(ctx)
	assert.NoError(r.s.lastErr)
	assert.Equal([]int64{10, selfID}, r.ids(t))

	// And again if the row is lost mid-life.
	_, err := r.db.ExecContext(ctx, "DELETE FROM dwarf_peers WHERE engine_id=?", selfID)
	assert.NoError(err)
	r.clk.advance(r.s.scan)
	r.s.pass(ctx)
	assert.Equal([]int64{10, selfID}, r.ids(t))
}

// TestPeers_EmptyRegistryStillRepairsItself pins the case an emptiness test would miss. A registry with no
// rows at all - truncated, or swept by a delete that found every row stale at once - is ALWAYS wrong, since
// this process is in it by definition. Reading it as "no peers" and stopping there would leave a whole fleet
// unregistered until a restart.
func TestPeers_EmptyRegistryStillRepairsItself(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)

	assert.Len(r.ids(t), 0)
	r.s.pass(ctx)
	assert.NoError(r.s.lastErr)
	assert.Equal([]int64{selfID}, r.ids(t), "an empty registry is a broken one, not a quiet one")
	assert.Equal(1, r.s.Replicas())
}

// TestPeers_ReRegistrationKeepsTheOrderingSeq pins that a re-created row returns to the same place in the order.
// The owner writes one sequence to every shard, so a repair that re-INSERTs on one shard must carry that value: a
// fresh one would move the replica on that shard alone, and the shards would stop sharing an order.
func TestPeers_ReRegistrationKeepsTheOrderingSeq(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	r.s.SetProfile(Profile{Working: true, OrderingSeq: 42})
	assert.NoError(r.s.register(ctx))
	assert.Equal(int64(42), r.row(t, selfID).orderingSeq)

	_, err := r.db.ExecContext(ctx, "DELETE FROM dwarf_peers WHERE engine_id=?", selfID)
	assert.NoError(err)
	r.s.pass(ctx)
	assert.Equal(int64(42), r.row(t, selfID).orderingSeq, "the repair re-creates the row in its old place")
}

// TestPeers_RegistrationWritesTheProfileOrderingSeq pins that a row this replica's last run left behind takes the
// profile's ordering sequence when the replica registers again, and that StoredOrderingSeq reports what the row
// held first. A replica restarting under a pinned id after its row was pruned on some shards and not others
// otherwise kept the old value where the row survived and took the new one where it was re-created, ranking
// differently on each.
func TestPeers_RegistrationWritesTheProfileOrderingSeq(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	_, found, err := r.s.StoredOrderingSeq(ctx)
	assert.NoError(err)
	assert.False(found, "no row yet")

	r.s.SetProfile(Profile{Working: true, OrderingSeq: 300})
	assert.NoError(r.s.register(ctx))
	seq, found, err := r.s.StoredOrderingSeq(ctx)
	assert.NoError(err)
	assert.True(found)
	assert.Equal(int64(300), seq)

	// The next run chose another value (the oldest its shards held); the surviving row takes it.
	r.s.SetProfile(Profile{Working: true, OrderingSeq: 100})
	assert.NoError(r.s.register(ctx))
	assert.Equal(int64(100), r.row(t, selfID).orderingSeq)

	// A zero profile value leaves the row's as it is.
	r.s.SetProfile(Profile{Working: true})
	assert.NoError(r.s.register(ctx))
	assert.Equal(int64(100), r.row(t, selfID).orderingSeq)
}

// TestPeers_RepairCorrectsAnOrderingRegistrationMissed pins that a row holding another ordering sequence than the
// profile's is re-registered, not only a missing one. A registration that fails on a row the last run left behind
// leaves that run's value there; the beat never writes the profile, so without the repair the shard ranked the
// replica by the old value for as long as its row stayed fresh.
func TestPeers_RepairCorrectsAnOrderingRegistrationMissed(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	sm := seamster.New(true)
	r := newRigWith(t, seamsDiags(sm))
	_, err := r.db.ExecContext(ctx,
		"INSERT INTO dwarf_peers (engine_id, seen_at, ordering_seq) VALUES (?, NOW_UTC(), ?)", selfID, 300)
	assert.MustNoError(err)

	// This run chose 100; its registration writes nothing (the fault stands in for a failed statement).
	r.s.SetProfile(Profile{Working: true, OrderingSeq: 100})
	sm.InjectN(diagnostics.FaultPeerBeatErr, 1)
	assert.NoError(r.s.register(ctx))
	assert.Equal(int64(300), r.row(t, selfID).orderingSeq, "the registration was missed")

	r.s.pass(ctx)
	assert.Equal(int64(100), r.row(t, selfID).orderingSeq, "the next reading re-registers the row")
	r.s.pass(ctx)
	assert.Equal(int64(100), r.row(t, selfID).orderingSeq)
}

// TestPeers_RepairCorrectsAWorkingFlagRegistrationMissed pins that a row holding another working flag than the
// profile's is re-registered: a pinned id's last run was await-only, and this run's registration failed on its row.
// The beat never writes the profile, so without the repair the row kept the replica out of every cut for as long as
// it stayed fresh. A Withdraw clears both, and the repair leaves the drained row as it is.
func TestPeers_RepairCorrectsAWorkingFlagRegistrationMissed(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	sm := seamster.New(true)
	r := newRigWith(t, seamsDiags(sm))
	_, err := r.db.ExecContext(ctx,
		"INSERT INTO dwarf_peers (engine_id, seen_at, ordering_seq, working) VALUES (?, NOW_UTC(), ?, 0)", selfID, 100)
	assert.MustNoError(err)

	// This run has workers; its registration writes nothing (the fault stands in for a failed statement).
	r.s.SetProfile(Profile{Working: true, OrderingSeq: 100})
	sm.InjectN(diagnostics.FaultPeerBeatErr, 1)
	assert.NoError(r.s.register(ctx))
	assert.False(r.row(t, selfID).working, "the registration was missed")

	r.s.pass(ctx)
	assert.True(r.row(t, selfID).working, "the next reading re-registers the row")

	assert.NoError(r.s.Withdraw(ctx, false))
	r.s.pass(ctx)
	r.s.pass(ctx)
	assert.False(r.row(t, selfID).working, "the repair undid a Withdraw")
}

// TestPeers_PruneWaitsForAHealthyRun pins the most conservative of the three thresholds, and why it is the
// most conservative: every other decision here is reversible - a wrongly dropped peer returns on the next
// reading - while a deleted row is refreshed by nobody afterward. Waiting costs nothing, because the
// freshness windows already exclude these rows from every count.
func TestPeers_PruneWaitsForAHealthyRun(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	r.s.straggler = time.Second
	r.s.pruneAfter = 400 * time.Millisecond
	assert.NoError(r.s.register(ctx))
	r.addPeer(t, 90, time.Minute, time.Minute) // abandoned by any measure

	r.s.pass(ctx)
	assert.Equal([]int64{90, selfID}, r.ids(t), "the first reading has no healthy run behind it")

	r.clk.advance(200 * time.Millisecond)
	r.s.pass(ctx)
	assert.Equal([]int64{90, selfID}, r.ids(t), "still short of the patience")

	r.clk.advance(200 * time.Millisecond)
	r.s.pass(ctx)
	assert.Equal([]int64{selfID}, r.ids(t), "readable long enough: the abandoned row goes")
}

// TestPeers_PruneStandsDownAfterAGap pins the anchor that makes a recovery storm unreachable. The case is a
// stall longer than the straggler age: it clears, every row in the table is stale at once - including this
// replica's own - and a delete anchored on the clock rather than on what was OBSERVED would empty the
// registry for the entire fleet.
func TestPeers_PruneStandsDownAfterAGap(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	r.s.straggler = time.Second
	r.s.pruneAfter = 400 * time.Millisecond
	assert.NoError(r.s.register(ctx))
	r.addPeer(t, 90, time.Minute, time.Minute)

	// Earn most of the patience...
	r.s.pass(ctx)
	r.clk.advance(300 * time.Millisecond)
	r.s.pass(ctx)

	// ...then go blind for longer than the grace. The healthy run starts over, so the reading that ends the
	// gap deletes nothing, however stale the table looks.
	r.clk.advance(10 * time.Second)
	r.s.pass(ctx)
	assert.Equal([]int64{90, selfID}, r.ids(t), "blind time must not count toward the patience")

	r.clk.advance(200 * time.Millisecond)
	r.s.pass(ctx)
	assert.Equal([]int64{90, selfID}, r.ids(t), "the run restarted, so it is short again")

	r.clk.advance(200 * time.Millisecond)
	r.s.pass(ctx)
	assert.Equal([]int64{selfID}, r.ids(t), "and resolves once the registry has stayed readable")
}

// TestPeers_RunReadsUntilTheContextEnds pins the loop itself against a real database, on the real clock:
// cancelling is the only stop signal it needs, since the read is a pure read and the beat is one idempotent
// UPDATE.
//
// The two assertions past the fleet count are a smoke check on the loop being paced at all: asserting only
// that the fleet was published would pass against a loop with no cadence whatsoever, since a rise publishes
// whether or not the reading looked like it ended a gap. They do NOT discriminate start-to-start pacing from
// end-to-start - a pass here costs a fraction of a millisecond against a 100ms interval, so both spellings
// stay far inside the grace. The interval arithmetic itself is pinned by
// TestPeers_PacingMeasuresFromThePassStart, which drives it on a clock instead of a database.
//
// Both are OUTCOMES, waited for, never upper bounds on lateness. A starved process can only make the loop turn
// slower, so "never two cadences without a reading" fails on a loaded machine with nothing wrong in the code -
// and dropping t.Parallel does not prevent that, since go test runs package binaries concurrently. A loop that
// is paced eventually gets a quiet stretch and completes a healthy run; a loop whose every reading is gapped
// never does, however long the wait.
func TestPeers_RunReadsUntilTheContextEnds(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := newRig(t)
	r.s.now = time.Now
	seeded := time.Now()
	r.s.lastGood.Store(&seeded)
	// A CADENCE this test drives on the real clock has to sit well clear of scheduler jitter: the blindness
	// grace is two of these, and a gap that wide resets the healthy run the prune below waits for.
	r.s.scan = 100 * time.Millisecond
	r.s.beat = 100 * time.Millisecond
	r.s.pruneAfter = 5 * r.s.scan
	assert.NoError(r.s.register(ctx))
	r.addPeer(t, 10, time.Second, time.Second)
	r.addPeer(t, 90, 2*stragglerAge, 2*stragglerAge) // abandoned, so a healthy run prunes it

	done := make(chan struct{})
	go func() {
		defer close(done)
		r.s.Run(ctx)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for r.s.Replicas() < 2 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	assert.Equal(2, r.s.Replicas(), "the loop published the fleet it read")

	// Keeping its cadence, sampled over a window rather than at one instant: the instant is a coin toss on a
	// busy machine while the property is not, since a loop that has stopped reading has BlindFor growing
	// without bound and never once dips under the grace, however long the window.
	kept := false
	for deadline := time.Now().Add(5 * time.Second); !kept && time.Now().Before(deadline); {
		if kept = r.s.BlindFor() < 2*r.s.scan; !kept {
			time.Sleep(2 * time.Millisecond)
		}
	}
	assert.True(kept, "a loop keeping its cadence is never blind (blind for %s)", r.s.BlindFor())

	// The prune fires only once the readings have stayed inside the grace for pruneAfter, so the abandoned row
	// going is the observable proof that the healthy run accumulates. A gap resets the run rather than failing
	// the test; only a loop that never stops gapping leaves the row in place.
	pruned := false
	for deadline := time.Now().Add(10 * time.Second); !pruned && time.Now().Before(deadline); {
		if pruned = slices.Equal(r.ids(t), []int64{10, selfID}); !pruned {
			time.Sleep(10 * time.Millisecond)
		}
	}
	assert.True(pruned, "a paced loop accumulates the healthy run the prune waits for (registry %v)", r.ids(t))

	cancel()
	returned := false
	select {
	case <-done:
		returned = true
	case <-time.After(5 * time.Second):
	}
	assert.True(returned, "Run did not return on a cancelled context")

	// Leave is the owner's, with a context that still works - Run's is cancelled by the time it returns, and
	// Run having returned is what makes the delete final.
	assert.NoError(r.s.Leave(context.Background()))
	assert.Equal([]int64{10}, r.ids(t))
}

// TestPeers_PacingMeasuresFromThePassStart pins the loop's period against the one thing that silently
// invalidates every interval derived from it. Sleeping the whole interval AFTER each pass makes the real
// period `scan + pass`, which leaves the blindness grace of two intervals with only one pass of margin - so
// under pool contention every reading starts to look like it ended a gap, and the replica count stops
// falling, the prune's patience stops accumulating, and partitioning switches off, all at once and all
// silently.
func TestPeers_PacingMeasuresFromThePassStart(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	r := newRig(t)

	assert.Equal(time.Duration(0), r.s.untilNextPass(), "no pass yet: read at once")

	// Make every clock reading cost a quarter of the interval, so a real pass - which reads the clock at its
	// start and again when it publishes - takes half of one. The stamp then comes from the code under test
	// rather than from the test, and it has to be taken at the pass's START for this to hold.
	r.clk.step.Store(int64(r.s.scan / 4))
	r.s.pass(context.Background())
	assert.Equal(r.s.scan/2, r.s.untilNextPass(),
		"what a pass costs comes out of the interval, not on top of it")

	// A pass slower than the whole interval must not turn the loop into back-to-back readings against a
	// database that is evidently already struggling.
	r.clk.step.Store(0)
	r.clk.advance(r.s.scan)
	assert.Equal(r.s.scan/4, r.s.untilNextPass(), "and never below the floor")
}

// TestPeers_NewRejectsAnUnusableIdentity pins that the identity is a constructor argument rather than a
// setter: engine_id is the registry's PRIMARY KEY, so an unset one is not a harmless default - every
// unconfigured replica in a fleet would collide on it and fight over a single row.
func TestPeers_NewRejectsAnUnusableIdentity(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	r := newRig(t)

	_, err := New(0, selfRunID, database.NewShard(1, r.db), nil)
	assert.Error(err)
	_, err = New(-1, selfRunID, database.NewShard(1, r.db), nil)
	assert.Error(err)
	_, err = New(selfID, 0, database.NewShard(1, r.db), nil)
	assert.Error(err)
	_, err = New(selfID, selfRunID, nil, nil)
	assert.Error(err)
	_, err = New(selfID, selfRunID, database.NewShard(0, r.db), nil)
	assert.Error(err)
	_, err = New(selfID, selfRunID, database.NewShard(1, nil), nil)
	assert.Error(err)
}

// TestPeers_ConstantsHoldTheirRelationships pins the couplings between the cadences and the windows, which
// are what make each of them safe. They are separate constants precisely so they can be tuned independently,
// and these are the bounds that must survive any such tuning.
func TestPeers_ConstantsHoldTheirRelationships(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	// The beat has to sit well inside the tightest window a reader applies, or a healthy replica flickers in
	// and out of its own fleet.
	assert.True(beatInterval*5 <= dispatchWindow, "five beats must fit in the dispatch window")
	// The pool divisor's window is the generous one and the work divisor's the tight one, because the two
	// errors point in opposite directions.
	assert.True(dispatchWindow < freshWindow, "the two windows must not converge")
	// Nothing is deleted until well past the point it stopped counting, and then only after a long healthy run.
	assert.True(stragglerAge > freshWindow)
	assert.True(pruneHealthyFor > stragglerAge)
	// Detection is the read's job, and reading more often than beating is the whole point of splitting them.
	assert.True(scanInterval < beatInterval)
}

// TestPeers_SeamsDefaultInert pins that a Sonar built with no Diags consults nothing, so neither fault can fire
// and its consult sites need no nil check.
func TestPeers_SeamsDefaultInert(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)

	assert.False(r.s.faulted(diagnostics.FaultPeerReadErr))
	assert.False(r.s.faulted(diagnostics.FaultPeerBeatErr))

	r.s.pass(ctx)
	assert.NoError(r.s.lastErr)
	assert.Equal(1, len(r.ids(t)), "an unwired Sonar reads and writes normally")
}

// TestPeers_ReadFaultDrivesTheBlindPolicy pins the seam against the policy it exists to reach: a reading
// that fails publishes nothing, and once the readings have stopped for longer than the grace the partition
// switches off. Every one of those is this package's decision, and none is reachable from outside without
// a reading that fails.
func TestPeers_ReadFaultDrivesTheBlindPolicy(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	sm := seamster.New(true)
	r := newRigWith(t, seamsDiags(sm))

	// A healthy fleet of three, two of them dispatching alongside us. The windows are widened because they are
	// measured on the database clock: a stall of a few seconds before the first reading would age peer 10 past the
	// 5s dispatch window, and the replica, a solo dispatcher, would partition nothing.
	r.s.dispatch, r.s.fresh, r.s.straggler = time.Hour, time.Hour, 2*time.Hour
	r.addPeer(t, 10, time.Second, time.Second)
	r.addPeer(t, 20, time.Second, 2*time.Hour) // alive, but claims no work
	assert.NoError(r.s.register(ctx))
	var turns atomic.Uint64
	var busy, idle atomic.Bool
	turns.Store(1)
	r.s.SetEvidence(evidence(&turns, &busy, &idle))
	r.s.pass(ctx)
	assert.Equal(3, r.s.Replicas())
	_, _, ok := r.s.Partition()
	assert.True(ok)

	// Now the readings fail. Nothing is published, so the fleet is held rather than collapsing - which is
	// the direction that matters, since under-counting over-sizes every pool derived from it.
	sm.InjectN(diagnostics.FaultPeerReadErr, 1000)
	for range 5 {
		r.clk.advance(r.s.scan)
		r.s.pass(ctx)
	}
	assert.Error(r.s.lastErr, "the reading failed")
	assert.Equal(3, r.s.Replicas(), "a read that did not happen is not an observation that anybody left")
	_, _, ok = r.s.Partition()
	assert.False(ok, "but the pair can no longer be justified, so selection stops being partitioned")

	// Reading resumes while the fleet has genuinely shrunk. The first reading back must NOT be believed:
	// this is the correlated stall, where every row looks stale at once and every replica would otherwise
	// size for a fleet of one against a database that is already sick.
	sm.Withdraw(diagnostics.FaultPeerReadErr)
	assert.NoError(r.s.register(ctx))
	_, err := r.db.ExecContext(ctx, "DELETE FROM dwarf_peers WHERE engine_id IN (10, 20)")
	assert.NoError(err)
	r.clk.advance(r.s.scan)
	r.s.pass(ctx)
	assert.NoError(r.s.lastErr)
	assert.Equal(3, r.s.Replicas(), "the reading that ended the blind spell cannot shrink the fleet")

	// The next one can, and does.
	r.clk.advance(r.s.scan)
	r.s.pass(ctx)
	assert.Equal(1, r.s.Replicas(), "confirmed on the next reading")
}

// TestPeers_BeatFaultStopsProvingLiveness pins the other seam. The process goes on running and reading
// perfectly well; it simply stops refreshing its own row, which is exactly how a replica that has lost the
// ability to prove it is alive appears to its peers - and the only way a test can occupy that view without
// killing a process.
func TestPeers_BeatFaultStopsProvingLiveness(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	sm := seamster.New(true)
	r := newRigWith(t, seamsDiags(sm))
	assert.NoError(r.s.register(ctx))

	var turns atomic.Uint64
	var busy, idle atomic.Bool
	turns.Store(1)
	r.s.SetEvidence(evidence(&turns, &busy, &idle))
	r.s.pass(ctx)
	assert.True(r.row(t, selfID).dispatchAgeMs < staleAge, "a healthy beat proves both facts")

	// Age the row, then beat with the fault armed: the row must stay exactly as stale as we left it.
	sm.InjectN(diagnostics.FaultPeerBeatErr, 1000)
	_, err := r.db.ExecContext(ctx,
		"UPDATE dwarf_peers SET seen_at=DATE_ADD_MILLIS(NOW_UTC(), ?), dispatched_at=DATE_ADD_MILLIS(NOW_UTC(), ?)"+
			" WHERE engine_id=?", -60000, -60000, selfID)
	assert.NoError(err)
	turns.Store(2)
	r.clk.advance(r.s.beat)
	r.s.pass(ctx)
	assert.True(r.row(t, selfID).seenAgeMs > 50000, "the beat wrote nothing, so the row went on ageing")

	// The reading still works throughout - this replica is blind to nothing, it is simply invisible.
	assert.NoError(r.s.lastErr)

	// Its own count still includes itself, because it demonstrably exists whatever its row says. That is the
	// asymmetry: a replica never argues itself out of the pool divisor.
	assert.Equal(1, r.s.Replicas())

	// And it must not RESURRECT itself either. A peer eventually prunes the row this replica stopped
	// refreshing; the repair path would then re-create it with a fresh timestamp, so a replica that cannot
	// prove its liveness would prove it anyway through the other write. The fault covers both writes for
	// exactly this reason.
	_, err = r.db.ExecContext(ctx, "DELETE FROM dwarf_peers WHERE engine_id=?", selfID)
	assert.NoError(err)
	r.clk.advance(r.s.scan)
	r.s.pass(ctx) // observes itself absent and tries to repair
	assert.Len(r.ids(t), 0, "a replica that cannot prove its liveness must not re-register either")

	// Lift the fault and the repair works again, which is what proves the gate was the fault and not a
	// broken repair path.
	sm.Withdraw(diagnostics.FaultPeerBeatErr)
	r.clk.advance(r.s.scan)
	r.s.pass(ctx)
	assert.Equal([]int64{selfID}, r.ids(t), "and repairs itself the moment it can write again")
}

// TestPeers_FaultsScopeByShard pins the per-shard consult. Blinding one shard must leave every other shard
// reading, which is the property this package's whole per-shard shape exists to provide - and it would be
// untestable if the seam were fleet-wide only.
func TestPeers_FaultsScopeByShard(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	sm := seamster.New(true)
	r := newRigWith(t, seamsDiags(sm)) // shard 1

	sm.InjectN(diagnostics.Join(diagnostics.FaultPeerReadErr, "2"), 1000)
	assert.False(r.s.faulted(diagnostics.FaultPeerReadErr), "a fault scoped to another shard leaves this one reading")

	sm.Withdraw(diagnostics.Join(diagnostics.FaultPeerReadErr, "2"))
	sm.InjectN(diagnostics.Join(diagnostics.FaultPeerReadErr, "1"), 1000)
	assert.True(r.s.faulted(diagnostics.FaultPeerReadErr), "scoped to this shard, it fires")

	sm.Withdraw(diagnostics.Join(diagnostics.FaultPeerReadErr, "1"))
	sm.InjectN(diagnostics.FaultPeerReadErr, 1000)
	assert.True(r.s.faulted(diagnostics.FaultPeerReadErr), "and unscoped means every shard")
}

// TestPeers_LongTurnKeepsProvingService pins the case the busy term exists for, and it is the mirror of
// TestPeers_BeatFaultStopsProvingLiveness: a replica part-way through ONE very long turn must go on proving
// it serves the shard, beat after beat, for as long as the turn lasts.
//
// Without it a scan that outruns the dispatch window would drop a perfectly healthy replica out of the
// divisor - and on any dialect without the run-condition early-stop a deep-backlog scan runs for tens of
// seconds, so in a loaded fleet it would drop EVERY replica at once, disabling partitioning exactly when
// overlapping selection costs the most.
//
// The turn count never moves here, which is the point: for the whole span, the busy term is the only thing
// carrying the evidence.
func TestPeers_LongTurnKeepsProvingService(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	assert.NoError(r.s.register(ctx))

	var turns atomic.Uint64
	var busy, idle atomic.Bool
	turns.Store(7) // one turn completed long ago, and none since
	r.s.SetEvidence(evidence(&turns, &busy, &idle))
	r.s.pass(ctx)

	// The turn now in flight has outrun its period, so the dispatcher reports busy for its whole duration.
	// With the turn count parked where the last beat published it, that term is the ONLY thing left saying
	// this replica serves the shard - assert it directly, so this test cannot pass on the counter instead.
	assert.Equal(uint64(7), r.s.lastTurns, "the last beat published this count, so it is no longer news")
	_, dispatched := r.s.dispatchEvidence()
	assert.False(dispatched, "a parked counter alone proves nothing")
	busy.Store(true)
	_, dispatched = r.s.dispatchEvidence()
	assert.True(dispatched, "a turn that has outrun its period does")
	// Each round BACKDATES the dispatch stamp an hour of window widths into the past and then asks whether
	// the beat pulled it back. Comparing the age either side of the beat instead reads it twice and charges
	// the second read's own latency against the difference between them - so with the two reads separated by
	// only enough real time for the database clock to move (they were 15ms apart), a read delayed past that
	// inverts the comparison and a beat that did re-stamp reads as one that did not. That is a measurement
	// of the machine; this is a measurement of the row. The gap between stamped and not is now 60 seconds,
	// which no read latency can close, and nothing has to sleep to make it visible.
	//
	// Only dispatched_at is moved: seen_at stays fresh, so the row goes on counting as live and the pass's
	// own read has nothing to repair.
	const rounds = 10
	const backdateMs = 60_000
	stamps := 0
	for range rounds {
		r.clk.advance(r.s.beat) // a beat comes due
		_, err := r.db.ExecContext(ctx,
			"UPDATE dwarf_peers SET dispatched_at=DATE_ADD_MILLIS(NOW_UTC(), ?) WHERE engine_id=?",
			-backdateMs, selfID)
		assert.NoError(err)
		r.s.pass(ctx)
		if r.row(t, selfID).dispatchAgeMs < backdateMs/2 {
			stamps++ // the stamp was pulled back to now, so this beat re-stamped it
		}
		assert.Equal(uint64(7), turns.Load(), "no turn ever completes during the span")
	}
	assert.Equal(rounds, stamps, "every beat across a long turn re-stamps the dispatch timestamp")
	assert.True(r.row(t, selfID).dispatchAgeMs < backdateMs/2,
		"so the row never ages toward a window, however long the turn runs (age %.0fms)",
		r.row(t, selfID).dispatchAgeMs)
}

// outrankedFleet is sixteen working peers that joined before self, and self last, so self's place in the
// order is guaranteed to be behind all of them.
func outrankedFleet() []peer {
	var fleet []peer
	for id := int64(1); id <= 16; id++ {
		fleet = append(fleet, peer{engineID: id, seenAgeMs: 100, dispatchAgeMs: staleAge, orderingSeq: 40000, working: true})
	}
	return append(fleet, peer{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: staleAge, orderingSeq: 99000, working: true})
}

// TestPeers_CutEntryTakesTwoReadings pins the handoff order, which holds with no gap at all. A fleet change
// moves the cut for replicas other than the one that joined or left, so one replica may enter a shard's cut
// while another leaves it, each on its own reading. Leaving is believed on the reading that shows it; entering
// waits for a second agreeing one - so the leaver always goes first, and for a moment the shard is a
// dispatcher short rather than a dispatcher over.
func TestPeers_CutEntryTakesTwoReadings(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	fleet := outrankedFleet()
	alone := fleet[len(fleet)-1:]

	r.s.observe(ctx, fleet, nil)
	r.clk.advance(r.s.scan)
	r.s.observe(ctx, fleet, nil)
	assert.False(r.s.InCut(), "outranked: outside the rank-0 cut")

	r.clk.advance(r.s.scan)
	r.s.observe(ctx, alone, nil)
	assert.False(r.s.InCut(), "the first reading that puts it in the cut does not")
	r.clk.advance(r.s.scan)
	r.s.observe(ctx, alone, nil)
	assert.True(r.s.InCut(), "the second agreeing reading does")

	r.clk.advance(r.s.scan)
	r.s.observe(ctx, fleet, nil)
	assert.False(r.s.InCut(), "leaving is believed on the reading that shows it")
}

// TestPeers_ClassifyOrdersBySequence pins the shared order: lower ordering sequences come first whatever their
// ids, a tie goes to the lower id, and a replica that cannot see its own row places itself behind every peer it
// can see. The engine takes the sequence from the clock when it starts, which is what makes scaling up cheap: a
// newcomer lands at the end, behind every window.
func TestPeers_ClassifyOrdersBySequence(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	fleet := []peer{
		{engineID: 10, seenAgeMs: 100, dispatchAgeMs: staleAge, orderingSeq: 99000, working: true}, // newest
		{engineID: 20, seenAgeMs: 100, dispatchAgeMs: staleAge, orderingSeq: 10000, working: true}, // oldest
		{engineID: 30, seenAgeMs: 100, dispatchAgeMs: staleAge, orderingSeq: 95000, working: true},
		{engineID: 40, seenAgeMs: 100, dispatchAgeMs: staleAge, orderingSeq: 95000, working: true}, // ties 30
	}
	want := map[int64]int{20: 0, 30: 1, 40: 2, 10: 3}
	for id, rank := range want {
		assert.Equal(rank, classify(fleet, id, true, testWindows).rank, "engine %d", id)
	}
	assert.Equal(4, classify(fleet, selfID, true, testWindows).rank, "a replica with no row of its own goes last")
}

// agedFleet is outrankedFleet with every peer row seenAgeMs old and its own row ownAgeMs old.
func agedFleet(seenAgeMs, ownAgeMs float64) []peer {
	fleet := outrankedFleet()
	for i := range fleet {
		fleet[i].seenAgeMs = seenAgeMs
		if fleet[i].engineID == selfID {
			fleet[i].seenAgeMs = ownAgeMs
		}
	}
	return fleet
}

// TestPeers_StallRecoveryStaggersEntry pins the correlated-stall storm. A stall past the fresh window ages every
// row out; once it clears, this replica's own beat may land before its peers', so its readings show it alone and
// first in line while sixteen peers ahead of it still read stale. It must wait a beat per stale row ahead, and
// fall out of the cut as they beat again, rather than enter on the partial roster.
func TestPeers_StallRecoveryStaggersEntry(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	fleet := outrankedFleet()
	r.s.observe(ctx, fleet, nil)
	assert.False(r.s.InCut())

	for range 180 {
		r.clk.advance(r.s.scan)
		r.s.observe(ctx, nil, errors.New("registry unreachable"))
	}
	stale := float64(r.s.fresh.Milliseconds() + 5000)
	for range 8 { // two beats of readings: its own row fresh, every peer's still stale
		r.clk.advance(r.s.scan)
		r.s.observe(ctx, agedFleet(stale, 100), nil)
		assert.False(r.s.InCut(), "first in line only because the peers ahead have not beaten yet")
	}
	r.clk.advance(r.s.scan)
	r.s.observe(ctx, fleet, nil)
	assert.False(r.s.InCut())
}

// TestPeers_LateBeaterCannotEnterAsPeersAgeOut pins beats failing fleet-wide while reads succeed, seen from the
// replica whose last good beat landed last. Its peers age out one by one while its own row is still fresh, with no
// read gap to hold anything; the stale rows ahead keep it out of the cut until its own row ages out too, and from
// then on a replica whose beats fail takes no slot at all.
func TestPeers_LateBeaterCannotEnterAsPeersAgeOut(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	fleet := outrankedFleet()
	r.s.observe(ctx, fleet, nil)
	fresh := float64(r.s.fresh.Milliseconds())

	// Four peers age out per reading, while its own row stays fresh for the first four.
	for step := 1; step <= 4; step++ {
		r.clk.advance(r.s.scan)
		reading := outrankedFleet()
		for i := range reading {
			if i < 4*step {
				reading[i].seenAgeMs = fresh + 100
			}
		}
		r.s.observe(ctx, reading, nil)
		assert.False(r.s.InCut(), "peers ahead are aging out, not leaving")
	}
	for range 8 { // every peer ahead stale and its own row still fresh: first in line, for two beats
		r.clk.advance(r.s.scan)
		r.s.observe(ctx, agedFleet(fresh+100, 100), nil)
		assert.False(r.s.InCut(), "the stale rows ahead keep it out")
	}
	for range 240 { // a minute of readings with every row stale, its own included
		r.clk.advance(r.s.scan)
		r.s.observe(ctx, agedFleet(fresh+1000, fresh+500), nil)
		assert.False(r.s.InCut(), "a replica whose own beats fail takes no slot")
	}
}

// TestPeers_CrashedLeaderHandsOverAfterABeat pins the cost of the stagger on an ordinary handoff: a dispatcher
// that crashes leaves its row behind, stale, ahead of the replica next in line, which enters a beat later than a
// clean departure would let it - and still enters.
func TestPeers_CrashedLeaderHandsOverAfterABeat(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	leader := peer{engineID: 1, seenAgeMs: 100, dispatchAgeMs: 100, orderingSeq: 40000, working: true}
	self := peer{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: staleAge, orderingSeq: 99000, working: true}
	r.s.observe(ctx, []peer{leader, self}, nil)
	assert.False(r.s.InCut())

	leader.seenAgeMs = float64(r.s.fresh.Milliseconds() + 100)
	waited := time.Duration(0)
	for !r.s.InCut() && waited < 10*r.s.beat {
		r.clk.advance(r.s.scan)
		waited += r.s.scan
		r.s.observe(ctx, []peer{leader, self}, nil)
	}
	assert.True(r.s.InCut(), "the next in line takes over")
	assert.True(waited >= r.s.beat && waited <= r.s.beat+2*r.s.scan, "a beat after the leader's row went stale, waited %s", waited)
}

// TestPeers_StaleOwnRowRestartsThePrunePatience pins that a reading with this replica's own row stale is not a
// healthy run. Beats failing fleet-wide while reads succeed age every peer past the straggler age with no read gap;
// were the prune's patience to run on through that, every replica would delete every other's row, and the fleet
// would re-register at the end of the join order once beats land, churning every cut.
func TestPeers_StaleOwnRowRestartsThePrunePatience(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	r.s.straggler = time.Second
	r.s.pruneAfter = 400 * time.Millisecond
	assert.NoError(r.s.register(ctx))
	r.addPeer(t, 90, time.Minute, time.Minute)

	stale := float64(r.s.fresh.Milliseconds() + 1000)
	for range 10 {
		r.s.observe(ctx, []peer{
			{engineID: 90, seenAgeMs: stale, dispatchAgeMs: stale, working: true},
			{engineID: selfID, seenAgeMs: stale, dispatchAgeMs: stale, working: true},
		}, nil)
		r.clk.advance(200 * time.Millisecond)
	}
	assert.Equal([]int64{90, selfID}, r.ids(t), "a reading with its own row stale must not count toward the patience")

	// Nor one with its own row missing: its beats are not landing either, though the repair re-inserts it.
	for range 10 {
		r.s.observe(ctx, []peer{{engineID: 90, seenAgeMs: stale, dispatchAgeMs: stale, working: true}}, nil)
		r.clk.advance(200 * time.Millisecond)
	}
	assert.Contains(r.ids(t), int64(90), "a reading with its own row missing must not count toward the patience")
}

// TestPeers_StaleOwnRowStepsDown pins that a dispatcher whose own beats stop landing leaves the cut at once. Its
// peers have already dropped it and promoted around it, so a slot it kept would be one nobody counts.
func TestPeers_StaleOwnRowStepsDown(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	self := peer{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: 100, orderingSeq: 40000, working: true}
	peerRow := peer{engineID: 1, seenAgeMs: 100, dispatchAgeMs: staleAge, orderingSeq: 99000, working: true}
	r.s.observe(ctx, []peer{peerRow, self}, nil)
	r.clk.advance(r.s.scan)
	r.s.observe(ctx, []peer{peerRow, self}, nil)
	assert.True(r.s.InCut(), "first in the order, it dispatches")

	self.seenAgeMs = float64(r.s.fresh.Milliseconds() + 100)
	r.clk.advance(r.s.scan)
	r.s.observe(ctx, []peer{peerRow, self}, nil)
	assert.False(r.s.InCut(), "its beats are not landing, so it steps down")

	// Its beats land again: coming back takes the two agreeing readings any entry does.
	self.seenAgeMs = 100
	r.clk.advance(r.s.scan)
	r.s.observe(ctx, []peer{peerRow, self}, nil)
	assert.False(r.s.InCut(), "not on the first fresh reading")
	r.clk.advance(r.s.scan)
	r.s.observe(ctx, []peer{peerRow, self}, nil)
	assert.True(r.s.InCut(), "but on the second")
}

// TestPeers_StaggerProgressesThroughSustainedGaps pins that the staggered entry is counted in readings: on a
// database slow enough that every reading ends a gap, the replica next in line behind a crashed dispatcher still
// takes over, rather than having its wait restarted by every reading.
func TestPeers_StaggerProgressesThroughSustainedGaps(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	leader := peer{engineID: 1, seenAgeMs: 100, dispatchAgeMs: 100, orderingSeq: 40000, working: true}
	self := peer{engineID: selfID, seenAgeMs: 100, dispatchAgeMs: staleAge, orderingSeq: 99000, working: true}
	r.s.observe(ctx, []peer{leader, self}, nil)
	assert.False(r.s.InCut(), "second in line behind a live leader")

	leader.seenAgeMs = float64(r.s.fresh.Milliseconds() + 100)
	for range 20 {
		r.clk.advance(3 * r.s.scan) // every reading ends a gap
		r.s.observe(ctx, []peer{leader, self}, nil)
	}
	assert.True(r.s.InCut(), "a slow database still hands the shard over")
}

// TestPeers_BlindTimeEarnsNoEntry pins that time spent blind does not count toward the staggered entry. A
// database that recovers for a moment and fails again would otherwise let the wait run out unseen, and the reading
// that ends the gap would admit the entry.
func TestPeers_BlindTimeEarnsNoEntry(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	r.s.observe(ctx, outrankedFleet(), nil)
	stale := float64(r.s.fresh.Milliseconds() + 5000)

	// Briefly up: first in line only because sixteen peers ahead read stale, so the wait starts.
	r.clk.advance(r.s.scan)
	r.s.observe(ctx, agedFleet(stale, 100), nil)
	r.clk.advance(r.s.scan)
	r.s.observe(ctx, agedFleet(stale, 100), nil)
	assert.False(r.s.InCut())

	// Down for longer than the whole wait, then up on the same picture.
	for range 80 {
		r.clk.advance(r.s.scan)
		r.s.observe(ctx, nil, errors.New("registry unreachable"))
	}
	r.clk.advance(r.s.scan)
	r.s.observe(ctx, agedFleet(stale, 100), nil)
	assert.False(r.s.InCut(), "the blind spell did not count toward the wait")
}

// beatLogCapture records the messages a Sonar logs.
type beatLogCapture struct {
	mu   sync.Mutex
	msgs []string
}

func (c *beatLogCapture) Enabled(context.Context, slog.Level) bool { return true }
func (c *beatLogCapture) WithAttrs([]slog.Attr) slog.Handler       { return c }
func (c *beatLogCapture) WithGroup(string) slog.Handler            { return c }
func (c *beatLogCapture) Handle(_ context.Context, r slog.Record) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.msgs = append(c.msgs, r.Message)
	return nil
}

// TestPeers_FailingBeatLogsOnItsEdges pins that a run of failed beats is logged once, and its end once. A failed
// beat is retried on every pass, so a line per failure is four a second per shard from every replica of a fleet
// whose registry writes fail - the incident the line reports.
func TestPeers_FailingBeatLogsOnItsEdges(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	logs := &beatLogCapture{}
	d := diagnostics.New()
	d.SetLogger(slog.New(logs))
	r := newRigWith(t, d)
	assert.NoError(r.s.register(ctx))

	// A missing table fails the UPDATE with a real database error, as a revoked grant would.
	rename := func(from, to string) {
		q := "ALTER TABLE " + from + " RENAME TO " + to
		if r.db.DriverName() == "mssql" {
			q = "EXEC sp_rename '" + from + "', '" + to + "'"
		}
		_, err := r.db.ExecContext(ctx, q)
		assert.NoError(err)
	}
	rename("dwarf_peers", "dwarf_peers_away")
	for range 4 {
		assert.False(r.s.publishBeat(ctx, false, false))
	}
	rename("dwarf_peers_away", "dwarf_peers")
	assert.True(r.s.publishBeat(ctx, false, false))
	assert.True(r.s.publishBeat(ctx, false, false))

	logs.mu.Lock()
	defer logs.mu.Unlock()
	assert.Equal([]string{"Peer heartbeat", "Peer heartbeat writing again"}, logs.msgs)
}

// seamsDiags returns a Diags that carries sm, for a rig whose Sonar consults it.
func seamsDiags(sm *seamster.Seamster) *diagnostics.Diags {
	d := diagnostics.New()
	d.SetSeams(sm)
	return d
}

// TestPeers_HealthyForRunsWithTheHealthyReadings pins HealthyFor, which an owner taking back a gone peer's work waits
// on: it grows with readings that are not gapped and have this replica's own row fresh, starts over after a gap or a
// reading with the own row stale - the case of a stall that clears with this replica's beat landing first, while every
// peer still reads stale - and is zero while blind.
func TestPeers_HealthyForRunsWithTheHealthyReadings(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	assert.NoError(r.s.register(ctx))
	assert.Zero(r.s.HealthyFor(), "no reading yet")

	r.s.pass(ctx)
	r.clk.advance(200 * time.Millisecond)
	r.s.pass(ctx)
	r.clk.advance(200 * time.Millisecond)
	r.s.pass(ctx)
	assert.Equal(400*time.Millisecond, r.s.HealthyFor(), "two healthy steps after the first reading")

	r.clk.advance(10 * time.Second)
	assert.Zero(r.s.HealthyFor(), "blind")
	r.s.pass(ctx)
	assert.Zero(r.s.HealthyFor(), "the reading that ends a gap starts the run over")
	r.clk.advance(200 * time.Millisecond)
	r.s.pass(ctx)
	assert.Equal(200*time.Millisecond, r.s.HealthyFor())

	stale := float64(r.s.fresh.Milliseconds() + 1000)
	r.clk.advance(200 * time.Millisecond)
	r.s.observe(ctx, []peer{{engineID: selfID, seenAgeMs: stale, dispatchAgeMs: stale, working: true}}, nil)
	assert.Zero(r.s.HealthyFor(), "a reading with the own row stale starts the run over")
}

// TestPeers_LiveRunsReadsTheRowsWithinTheStragglerAge pins what the owner takes for live - the run a row names,
// refreshed within the straggler age - and that a read whose own row is missing, not fresh, or still naming an
// earlier run judges nothing. A row re-registered under its id names its new run, and the old one reads as gone.
func TestPeers_LiveRunsReadsTheRowsWithinTheStragglerAge(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	r.addPeer(t, 90, time.Second, time.Second)
	r.addPeer(t, 91, r.s.straggler+time.Minute, r.s.straggler+time.Minute)
	_, ok, err := r.s.LiveRuns(ctx)
	assert.MustNoError(err)
	assert.False(ok, "no own row: nothing to judge the others by")

	assert.NoError(r.s.register(ctx))
	live, ok, err := r.s.LiveRuns(ctx)
	assert.MustNoError(err)
	assert.True(ok)
	assert.Equal(map[int64]bool{90: true, selfRunID: true}, live, "self and the fresh peer, not the stale one")

	_, err = r.db.ExecContext(ctx, "UPDATE dwarf_peers SET run_id=? WHERE engine_id=?", 990, 90)
	assert.MustNoError(err)
	live, ok, err = r.s.LiveRuns(ctx)
	assert.MustNoError(err)
	assert.True(ok)
	assert.Equal(map[int64]bool{990: true, selfRunID: true}, live, "a peer restarted under its id: its earlier run is gone")

	_, err = r.db.ExecContext(ctx, "UPDATE dwarf_peers SET run_id=? WHERE engine_id=?", selfRunID-1, selfID)
	assert.MustNoError(err)
	_, ok, err = r.s.LiveRuns(ctx)
	assert.MustNoError(err)
	assert.False(ok, "own row naming an earlier run: this run's beats have not landed")

	assert.NoError(r.s.register(ctx))
	_, err = r.db.ExecContext(ctx, "UPDATE dwarf_peers SET seen_at=DATE_ADD_MILLIS(NOW_UTC(), ?) WHERE engine_id=?", -(r.s.fresh + time.Second).Milliseconds(), selfID)
	assert.MustNoError(err)
	_, ok, err = r.s.LiveRuns(ctx)
	assert.MustNoError(err)
	assert.False(ok, "own row stale: its beats are not landing")
}

// TestPeers_TheBeatNamesThisRun pins that a beat writes this run on the row: a pinned id's row its last run left
// behind - registration failed, the row still fresh - names this run after one beat, so a peer reading the registry
// does not take this run's claims for a gone owner's.
func TestPeers_TheBeatNamesThisRun(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newRig(t)
	_, err := r.db.ExecContext(ctx, "INSERT INTO dwarf_peers (engine_id, run_id, seen_at, ordering_seq) VALUES (?, ?, NOW_UTC(), ?)",
		selfID, selfRunID-1, time.Now().UnixMilli())
	assert.MustNoError(err)
	assert.True(r.s.publishBeat(ctx, false, false))
	var run int64
	assert.MustNoError(r.db.QueryRowContext(ctx, "SELECT run_id FROM dwarf_peers WHERE engine_id=?", selfID).Scan(&run))
	assert.Equal(int64(selfRunID), run, "the beat left the last run's id on the row")
}
