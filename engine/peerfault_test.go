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

package engine

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/sequel"
	"github.com/microbus-io/testarossa"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// These drive the peer registry's failure modes against a REAL assembled engine. internal/peers pins the
// same policy against its own clock, which is where the arithmetic belongs; what these add is that the
// engine wired to it derives the right things - pool sizes, the partition, and the fact that work keeps
// moving - when the registry stops answering.

// awaitPoolSize waits for one shard's applied pool ceiling, reporting what it settled at.
func awaitPoolSize(t *testing.T, db *sequel.DB, want int) int {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second * enginetest.TimeoutScale())
	for time.Now().Before(deadline) {
		if got := db.DB.Stats().MaxOpenConnections; got == want {
			return got
		}
		time.Sleep(time.Millisecond)
	}
	return db.DB.Stats().MaxOpenConnections
}

// awaitBlind waits until a shard's Sonar has finished a reading begun after the call, and has gone d without a
// good one. The negative assertions that follow are then made against a replica that READ and failed, not one
// whose BlindFor merely grew with the clock while its loop was starved. Every wait is on a pass.
func awaitBlind(t *testing.T, e *Engine, shard int, d time.Duration) {
	t.Helper()
	pass := diagnostics.Join(diagnostics.CheckpointPeerPass, strconv.Itoa(shard))
	enginetest.AwaitVisits(t, e.diags.Seams(), 2, 30*time.Second, pass)
	for e.sonarFor(shard).BlindFor() < d {
		enginetest.AwaitVisits(t, e.diags.Seams(), 1, 30*time.Second, pass)
	}
}

// TestPeerFault_BlindHoldsThePoolsAndFailsOpen pins the two directions a blind replica must move in, which
// are opposite and both deliberate.
//
// The POOL divisor is held: a reading that did not happen is not an observation that anybody left, and
// collapsing it would GROW every pool derived from it - against a database that is evidently already
// unwell, since the reading is what just failed. The PARTITION switches off: it can no longer be justified,
// and a wrong residue class strands work while declining to partition only overlaps, which the claim CAS
// settles at the cost of a lost round trip.
//
// Both are unreachable without a failing read, which is what the seam exists for.
func TestPeerFault_BlindHoldsThePoolsAndFailsOpen(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(t.Context())
	e.testConnCap = 0 // assert the real derived sizes, not the test-mode cap
	assert.NoError(e.SetHost(noopHost{}))
	assert.NoError(e.SetShard(ShardSpec{Index: 1, MaxConnections: 48}))
	assert.Must(assert.NoError(e.Startup(t.Context())))

	sh, err := e.db.Shard(1)
	if !assert.NoError(err) {
		return
	}
	db := sh.DB()
	addPeerRow(t, e, 5001)
	assert.Equal(2, e.replicasOn(1))
	assert.Equal(shareOf(2), awaitPoolSize(t, db, shareOf(2)), "1/2 share at two replicas")
	awaitPartition(t, e, 1, 2, -1)

	// The registry stops answering on this shard.
	e.diags.Seams().InjectN(diagnostics.FaultPeerReadErr, 1<<20)

	// The fleet is HELD. Even after the peers' rows are deleted outright, this replica cannot see it, so it
	// must go on sizing for two - the safe direction, and the one a blip must not undo.
	assert.NoError(e.db.OnEach(context.Background(), func(ctx context.Context, sdb *sequel.DB, shard int) error {
		_, derr := sdb.ExecContext(ctx, "DELETE FROM dwarf_peers WHERE engine_id=5001")
		return derr
	}))
	awaitBlind(t, e, 1, 10*testPeerCadence)
	assert.Equal(2, e.replicasOn(1), "a failed reading publishes nothing")
	assert.Equal(shareOf(2), db.DB.Stats().MaxOpenConnections, "so the pools stay where the last good reading put them")

	// The partition, by contrast, is off: the pair is stale and nothing justifies excluding rows on it.
	_, _, ok := e.partitionOn(1)
	assert.False(ok, "a blind replica selects everything rather than trusting a stale residue class")

	// Reading resumes. The first reading back must not shrink the fleet - this is the correlated stall,
	// where a database hiccup makes every row look stale at once and every replica would otherwise size for
	// a fleet of one simultaneously. It settles on the reading after that.
	e.diags.Seams().Withdraw(diagnostics.FaultPeerReadErr)
	assert.Equal(declaredBudget, awaitPoolSize(t, db, declaredBudget), "the fleet really did shrink, so the budget comes back")
	assert.Equal(1, e.replicasOn(1))
}

// TestPeerFault_BlindnessIsPerShard pins the property the whole per-shard design exists to provide: one
// shard's registry going dark must not disturb any other shard's accounting. A fleet-global count could not
// express it, and without a shard-scoped seam it could not be tested.
func TestPeerFault_BlindnessIsPerShard(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(t.Context())
	e.testConnCap = 0
	assert.NoError(e.SetHost(noopHost{}))
	assert.NoError(e.SetShard(ShardSpec{Index: 1, MaxConnections: 48}))
	assert.NoError(e.SetShard(ShardSpec{Index: 2, MaxConnections: 48}))
	assert.Must(assert.NoError(e.Startup(t.Context())))

	sh1, err := e.db.Shard(1)
	if !assert.NoError(err) {
		return
	}
	db1 := sh1.DB()
	sh2, err := e.db.Shard(2)
	if !assert.NoError(err) {
		return
	}
	db2 := sh2.DB()
	addPeerRow(t, e, 6001) // lands on every shard
	assert.Equal(shareOf(2), awaitPoolSize(t, db1, shareOf(2)))
	assert.Equal(shareOf(2), awaitPoolSize(t, db2, shareOf(2)))

	// Blind shard 1 only, then take the peer away everywhere. Shard 1 must be blind before the peer goes: a reading
	// begun before the fault can still succeed, and one landing after the delete would see the fleet shrink.
	e.diags.Seams().InjectN(diagnostics.Join(diagnostics.FaultPeerReadErr, "1"), 1<<20)
	awaitBlind(t, e, 1, 10*testPeerCadence)
	assert.NoError(e.db.OnEach(context.Background(), func(ctx context.Context, sdb *sequel.DB, shard int) error {
		_, derr := sdb.ExecContext(ctx, "DELETE FROM dwarf_peers WHERE engine_id=6001")
		return derr
	}))

	// Shard 2 sees it and regrows; shard 1 cannot, and holds. The two shards' pools are now legitimately
	// different, derived from different readings of different tables.
	assert.Equal(declaredBudget, awaitPoolSize(t, db2, declaredBudget), "the shard that can read follows the fleet")
	assert.Equal(shareOf(2), db1.DB.Stats().MaxOpenConnections, "the blind shard holds its last good reading")
	assert.Equal(2, e.replicasOn(1))
	assert.Equal(1, e.replicasOn(2))
}

// awaitBlindness waits for passes of a shard's Sonar until its blindness reads as want.
func awaitBlindness(t *testing.T, e *Engine, shard int, want bool) {
	t.Helper()
	pass := diagnostics.Join(diagnostics.CheckpointPeerPass, strconv.Itoa(shard))
	if want {
		// A read begun before the fault was armed can still land after the shard first reads blind by the clock alone,
		// and read it healthy for two more cadences. Passes run one at a time, so a second one beginning from here
		// means that read is done.
		enginetest.AwaitVisits(t, e.diags.Seams(), 2, 30*time.Second, pass)
	}
	deadline := time.Now().Add(30 * time.Second * enginetest.TimeoutScale())
	for e.blindOn(shard) != want {
		if time.Now().After(deadline) {
			t.Fatalf("shard %d never read blind=%v", shard, want)
		}
		enginetest.AwaitVisits(t, e.diags.Seams(), 1, 30*time.Second, pass)
	}
}

// placements counts where n picks of pickShard land.
func placements(t *testing.T, e *Engine, n int) map[int]int {
	t.Helper()
	counts := map[int]int{}
	for range n {
		shard, err := e.pickShard(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		counts[shard]++
	}
	return counts
}

// steadily runs sample while the shards blind lists read blind and every other shard reads without a break, and runs
// it again otherwise. A slow registry read on a loaded server leaves a shard blind for a moment, and placement then
// rightly leaves it out - or ignores blindness altogether, when every other shard reads blind too - so a sample such a
// spell touched says nothing about the rule under test.
func steadily(t *testing.T, e *Engine, blind []int, sample func()) {
	t.Helper()
	blindAsListed := func() bool {
		for _, shard := range e.db.Indices() {
			if e.blindOn(shard) != slices.Contains(blind, shard) {
				return false
			}
		}
		return true
	}
	// A spell that begins and ends inside the sample leaves the shard readable at both of its ends; only the healthy
	// run, started over by the reading that ended the spell, shows it. HealthyFor is read before the clock, so a run
	// at least as long as the sample began before it.
	readableSince := func(began time.Time) bool {
		for _, shard := range e.db.Indices() {
			if slices.Contains(blind, shard) {
				continue
			}
			s := e.sonarFor(shard)
			if s == nil {
				continue
			}
			healthy := s.HealthyFor()
			if healthy < time.Since(began) {
				return false
			}
		}
		return true
	}
	deadline := time.Now().Add(30 * time.Second * enginetest.TimeoutScale())
	for {
		if blindAsListed() {
			began := time.Now()
			sample()
			if readableSince(began) && blindAsListed() {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no sample ran with shards %v alone blind throughout", blind)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// steadyPlacements counts where n picks of pickShard land, in a sample taken while every shard reads without a break.
func steadyPlacements(t *testing.T, e *Engine, n int) map[int]int {
	t.Helper()
	var counts map[int]int
	steadily(t, e, nil, func() { counts = placements(t, e, n) })
	return counts
}

// TestPeerFault_PlacementLeavesOutABlindShard pins that a new flow is not placed on a shard this replica cannot read:
// left out while its Sonar is blind, each placement counted against it, placed again once a reading lands, and placed
// as if none were blind when every shard is, rather than failing, with nothing counted.
func TestPeerFault_PlacementLeavesOutABlindShard(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	reader := sdkmetric.NewManualReader()
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(t.Context())
	assert.NoError(e.SetHost(noopHost{}))
	assert.NoError(e.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	assert.NoError(e.SetShard(ShardSpec{Index: 1}))
	assert.NoError(e.SetShard(ShardSpec{Index: 2}))
	assert.Must(assert.NoError(e.Startup(t.Context())))
	skipped := func(shard string) int64 {
		n, _ := sumCounter(collect(t, reader), "dwarf_placement_skipped", "shard", shard)
		return n
	}
	awaitBlindness(t, e, 1, false)
	awaitBlindness(t, e, 2, false)
	counts := steadyPlacements(t, e, 400)
	assert.True(counts[1] > 0 && counts[2] > 0, "both shards take new flows while both are read (got %v)", counts)

	// Shard 1 reading blind for a moment during this sample makes every shard blind, which places as if
	// none were and counts nothing: the rule the next sample pins, so this one is kept only with shard 2 alone blind.
	blind2 := diagnostics.Join(diagnostics.FaultPeerReadErr, "2")
	e.diags.Seams().InjectN(blind2, 1<<20)
	awaitBlindness(t, e, 2, true)
	var leftOut int64
	steadily(t, e, []int{2}, func() {
		before := skipped("2")
		counts = placements(t, e, 400)
		leftOut = skipped("2") - before
	})
	assert.Zero(counts[2], "the blind shard takes no new flow (got %v)", counts)
	assert.Equal(int64(400), leftOut, "each placement that left the blind shard out is counted")

	// Both shards are faulted, so neither reads clear until the faults are withdrawn: no spell can touch this sample.
	blind1 := diagnostics.Join(diagnostics.FaultPeerReadErr, "1")
	e.diags.Seams().InjectN(blind1, 1<<20)
	awaitBlindness(t, e, 1, true)
	before1, before2 := skipped("1"), skipped("2")
	counts = placements(t, e, 400)
	assert.True(counts[1] > 0 && counts[2] > 0, "with every shard blind, placement ignores blindness (got %v)", counts)
	assert.Equal(before1, skipped("1"), "a placement that ignored blindness left nothing out")
	assert.Equal(before2, skipped("2"), "a placement that ignored blindness left nothing out")

	e.diags.Seams().Withdraw(blind1)
	e.diags.Seams().Withdraw(blind2)
	awaitBlindness(t, e, 1, false)
	awaitBlindness(t, e, 2, false)
	counts = steadyPlacements(t, e, 400)
	assert.True(counts[1] > 0 && counts[2] > 0, "a good reading puts the shard back (got %v)", counts)
}

// TestPeerFault_BeatFailureEvictsFromTheDispatchers pins the view from the OTHER side: a replica that is
// running and reading perfectly well, but can no longer refresh its own row, must drop out of its peers'
// divisors. That is the crashed-replica case as a peer experiences it - nobody sends a goodbye - and the
// beat seam is the only way to occupy that view without killing a process.
//
// It drops out of the WORK divisor first (five beats) and out of the POOL divisor much later (forty), and
// the ordering is the whole design: a residue class owned by a replica that stopped serving is work nobody
// runs, while a pool divisor that drops a live replica over-sizes every pool.
func TestPeerFault_BeatFailureEvictsFromTheDispatchers(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	// Two engines sharing one test database - which is all a fleet is.
	worker := NewEngineUnderTest(t.Name())
	defer worker.Shutdown(ctx)
	assert.NoError(worker.SetHost(noopHost{}))
	assert.NoError(worker.SetShard(ShardSpec{Index: 1, MaxConnections: 48}))
	assert.Must(assert.NoError(worker.Startup(t.Context())))

	peer := NewEngineUnderTest(t.Name())
	defer peer.Shutdown(ctx)
	assert.NoError(peer.SetHost(noopHost{}))
	assert.NoError(peer.SetShard(ShardSpec{Index: 1, MaxConnections: 48}))
	assert.Must(assert.NoError(peer.Startup(ctx)))

	// Both dispatching: two divisors, and each holds an ordinal in the other's view.
	awaitPartition(t, worker, 1, 2, -1)
	assert.Equal(2, worker.replicasOn(1))

	// The peer loses the ability to prove it is alive. It keeps running - it just goes silent in the
	// registry - so nothing about it changes except what its own row says.
	peer.diags.Seams().InjectN(diagnostics.FaultPeerBeatErr, 1<<20)

	// The worker drops it from the WORK divisor once its dispatch evidence ages out, and stops partitioning:
	// with one dispatcher left there is nothing to divide, so the survivor selects everything. That is the
	// takeover - no rebalancing, just a divisor that shrank.
	//
	// Wait on the COUNT, not on ok: a worker whose readings run late (a loaded machine, two 50ms cadences)
	// is blind for a moment, which reports ok=false with the count unchanged, and reads again a pass later.
	// The count is the Sonar's own: the shard reports every reading that restricts nothing alike.
	deadline := time.Now().Add(30 * time.Second * enginetest.TimeoutScale())
	for time.Now().Before(deadline) {
		if d, _, _ := worker.sonarFor(1).Partition(); d == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	dispatchers, _, ok := worker.sonarFor(1).Partition()
	assert.Equal(1, dispatchers, "a peer that stopped proving it serves must drop out of the dispatchers")
	assert.False(ok, "a peer that stopped proving it serves must not keep a residue class")

	// And it is STILL counted for the connections it holds, because that window is far more generous - the
	// two errors point in opposite directions, so the two windows must not converge.
	assert.Equal(2, worker.replicasOn(1),
		"dropping it from the pool divisor this early would over-size every pool in the fleet")
}
