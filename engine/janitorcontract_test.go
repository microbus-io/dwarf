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
	"strconv"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/internal/migrations"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/sequel"
	"github.com/microbus-io/testarossa"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// sweepKinds are the kinds the janitor's sweep gauges are reported for.
var sweepKinds = []string{"closed", "deleted", "retention"}

// holdARoot leaves the janitor holding one closed root on shard 1: its archive move fails, so sweep archiving counts it
// held, and fast archiving's probe reads an archive lag.
func holdARoot(t *testing.T, e *Engine, db *sequel.DB) {
	t.Helper()
	root := seedTrees(t, db, 1, callShape)[0]
	closeTreesAgo(t, db, 2*time.Minute, root)
	// The sweep's held readings are of trees it archives itself; a staged tree's failures are large-tree archiving's,
	// and DWARF_TESTING_STAGE_ROWS would stage every tree.
	e.reapStageRows = 0
	e.sweepOverdue = 0
	e.reapBatch = 1
	e.diags.Seams().InjectN(diagnostics.FaultReapArchiveErr, 10000)
	defer e.diags.Seams().Withdraw(diagnostics.FaultReapArchiveErr)
	e.drainJanitors(t.Context())
}

// assertNoJanitorReadings asserts that the janitor's gauges on shard 1 report no reading of a previous run: every
// kind's held count at zero, and no archive lag.
func assertNoJanitorReadings(t *testing.T, rm metricdata.ResourceMetrics) {
	t.Helper()
	assert := testarossa.For(t)
	for _, kind := range sweepKinds {
		attrs := map[string]string{"shard": "1", "kind": kind}
		v, _, ok := gaugeOver(rm, "dwarf_archive_held_roots", attrs)
		assert.True(ok, "dwarf_archive_held_roots{kind=%s} is reported", kind)
		assert.Zero(v, "dwarf_archive_held_roots{kind=%s}", kind)
	}
	failing, ok := failingAt(rm, "1")
	assert.True(ok, "dwarf_archive_failing_seconds is reported")
	assert.Zero(failing)
	_, ok = gaugeAt(rm, "dwarf_archive_lag_seconds", map[string]string{"shard": "1"})
	assert.False(ok, "no lag until a round probes")
}

// assertHeldReadings asserts that holdARoot's readings are reported, so a test that then expects them gone starts from
// readings that were there.
func assertHeldReadings(t *testing.T, rm metricdata.ResourceMetrics) {
	t.Helper()
	assert := testarossa.For(t)
	_, held, _ := gaugeOver(rm, "dwarf_archive_held_roots", map[string]string{"shard": "1", "kind": "closed"})
	assert.Equal(float64(1), held)
	failing, _ := failingAt(rm, "1")
	assert.True(failing > 0, "archiving is failing")
	_, ok := gaugeAt(rm, "dwarf_archive_lag_seconds", map[string]string{"shard": "1"})
	assert.True(ok, "a lag was read")
}

// TestJanitorContract_ARestartForgetsTheWalksAndTheLag pins that the janitor's readings live as long as the engine's run:
// after a held root, a Shutdown and a Startup report no held root, no sweep in progress and no archive lag.
func TestJanitorContract_ARestartForgetsTheWalksAndTheLag(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	e, reader := meteredArchiveEngine(t, hosts.NewMux(), 30)
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	holdARoot(t, e, db)
	assertHeldReadings(t, collect(t, reader))

	assert.NoError(e.Shutdown(ctx))
	assert.Must(assert.NoError(e.Startup(ctx)))
	assertNoJanitorReadings(t, collect(t, reader))
}

// TestJanitorContract_AFailedStartupLeavesNoReadings pins that a Startup that fails, and the one that then succeeds,
// report none of the previous run's readings.
func TestJanitorContract_AFailedStartupLeavesNoReadings(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	e, reader := meteredArchiveEngine(t, hosts.NewMux(), 30)
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	holdARoot(t, e, db)
	assertHeldReadings(t, collect(t, reader))

	assert.NoError(e.Shutdown(ctx))
	e.diags.Seams().InjectN(diagnostics.FaultInitRuntime, 1)
	assert.Error(e.Startup(ctx))
	assert.Must(assert.NoError(e.Startup(ctx)))
	assertNoJanitorReadings(t, collect(t, reader))
}

// TestJanitorContract_EveryKindIsReportedFromTheStart pins that a dispatching engine reports the janitor's sweep gauges
// for all three kinds, at zero, before its first round.
func TestJanitorContract_EveryKindIsReportedFromTheStart(t *testing.T) {
	t.Parallel()
	_, reader := meteredArchiveEngine(t, hosts.NewMux(), 30)
	assertNoJanitorReadings(t, collect(t, reader))
}

// TestArchiveDeletion_DeleteAndPurgeOnlyMark pins that Purge and Delete of archived trees only mark them: they
// size nothing, so a Purge across two statements and a Delete succeed with every sizing fault armed, and the janitor's
// archive deletion sweep deletes the trees.
func TestArchiveDeletion_DeleteAndPurgeOnlyMark(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	e := archiveEngine(t, hosts.NewMux(), 30)
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	today, err := e.archiveOn(1).Today(ctx)
	assert.NoError(err)
	roots := seedTrees(t, db, 4, callShape)
	e.drainJanitors(ctx)
	if now, _ := e.archiveOn(1).Today(ctx); now != today {
		t.Skip("midnight passed during the pass")
	}
	var token string
	var hour int
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT flow_token, created_hour FROM "+migrations.FlowsTable(today)+
		" WHERE flow_id=?", roots[3]).Scan(&token, &hour)))

	e.purgeChunk = 2
	e.diags.Seams().InjectN(diagnostics.FaultReapSizeErr, 10000)
	defer e.diags.Seams().Withdraw(diagnostics.FaultReapSizeErr)
	for _, root := range roots {
		fault := diagnostics.Join(diagnostics.FaultReapSizeErr, strconv.Itoa(root))
		e.diags.Seams().InjectN(fault, 10000)
		defer e.diags.Seams().Withdraw(fault)
	}
	assert.NoError(e.Delete(ctx, keys.NewFlowKey(1, hour, roots[3], token)))
	removed, _, err := e.Purge(ctx, enginetest.Recent(workflow.Query{Limit: 10}))
	assert.NoError(err)
	assert.Equal(3, removed, "the other three, marked two to a statement")
	e.diags.Seams().Withdraw(diagnostics.FaultReapSizeErr)
	for _, root := range roots {
		e.diags.Seams().Withdraw(diagnostics.Join(diagnostics.FaultReapSizeErr, strconv.Itoa(root)))
	}
	e.drainJanitors(ctx) // the archive deletion sweep deletes what the calls marked
	for _, root := range roots {
		flows, steps := treeCount(t, e, migrations.FlowsTable(today), migrations.StepsTable(today), root)
		assert.Zero(flows+steps, "tree %d", root)
	}
	assert.Zero(e.diags.Seams().Trips(diagnostics.FaultReapSizeErr), "Delete and Purge sized nothing")
	for _, root := range roots {
		assert.Zero(e.diags.Seams().Trips(diagnostics.Join(diagnostics.FaultReapSizeErr, strconv.Itoa(root))), "tree %d was sized", root)
	}
}

// TestArchiveDeletion_TheSweepTakesTheRowBudget pins Purge's transactions to the janitor's row budget: trees of four
// rows each (two flows of a step each) that a Purge marked are deleted by the archive deletion sweep in transactions of
// at most the budget: at eight, the sweep's first batch of one root, then two, then the last; at four, one a
// transaction.
func TestArchiveDeletion_TheSweepTakesTheRowBudget(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ rows, transactions int }{{8, 3}, {4, 4}} {
		t.Run(strconv.Itoa(c.rows), func(t *testing.T) {
			assert := testarossa.For(t)
			ctx := t.Context()
			e := NewEngineUnderTest(t.Name())
			t.Cleanup(func() { e.Shutdown(context.Background()) })
			e.SetHost(hosts.NewMux())
			e.archiveGrace = 0
			assert.NoError(e.SetRetention(30))
			assert.Must(assert.NoError(e.Startup(ctx)))
			sh, err := e.db.Shard(1)
			assert.Must(assert.NoError(err))
			db := sh.DB()
			today, err := e.archiveOn(1).Today(ctx)
			assert.NoError(err)
			seedTrees(t, db, 4, callShape)
			e.drainJanitors(ctx)
			if now, _ := e.archiveOn(1).Today(ctx); now != today {
				t.Skip("midnight passed during the pass")
			}

			e.reapBatchRows = c.rows
			removed, _, err := e.Purge(ctx, enginetest.Recent(workflow.Query{Limit: 10}))
			assert.NoError(err)
			assert.Equal(4, removed)
			before := e.diags.Seams().Visits(diagnostics.CheckpointReapArchiveDeleted)
			e.drainJanitors(ctx)
			assert.Equal(c.transactions, e.diags.Seams().Visits(diagnostics.CheckpointReapArchiveDeleted)-before,
				"transactions deleting archived trees")
		})
	}
}

// TestJanitorContract_APartialPurgeCountsWhatItRemoved pins a Purge that fails part-way: it reports the roots its
// committed statements marked, and dwarf_flows_removed counts exactly those. The second statement's mark is faulted.
func TestJanitorContract_APartialPurgeCountsWhatItRemoved(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	e, reader := meteredArchiveEngine(t, hosts.NewMux(), 30)
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	today, err := e.archiveOn(1).Today(ctx)
	assert.NoError(err)
	roots := seedTrees(t, db, 4, callShape)
	e.drainJanitors(ctx)
	if now, _ := e.archiveOn(1).Today(ctx); now != today {
		t.Skip("midnight passed during the pass")
	}

	e.purgeChunk = 2 // two roots to a statement: roots[2] is in the second
	fault := diagnostics.Join(diagnostics.FaultArchiveMark, strconv.Itoa(roots[2]))
	e.diags.Seams().InjectN(fault, 1000)
	defer e.diags.Seams().Withdraw(fault)
	removed, done, err := e.Purge(ctx, enginetest.Recent(workflow.Query{Limit: 10}))
	assert.Error(err)
	assert.False(done)
	assert.Equal(2, removed, "the first statement's roots")
	assert.Equal(int64(2), sumAt(collect(t, reader), "dwarf_flows_removed", map[string]string{"shard": "1", "op": "purge"}))
}

// TestJanitorContract_ANonDispatcherTakesNoTurn pins that a drain on a shard this replica does not dispatch takes no
// turn there: with no turn to be had, the drain returns at once, while a dispatching replica's waits for one.
func TestJanitorContract_ANonDispatcherTakesNoTurn(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	e := archiveEngine(t, hosts.NewMux(), 30)
	// A turnstile sized to nothing admits nobody, a pass returned by a holder included.
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	size := sh.TurnLimit()
	assert.Must(assert.True(size > 0, "the shard has turns"))
	sh.SetTurnLimit(0)
	defer sh.SetTurnLimit(size)

	setRole(e, 1, false)
	start := time.Now()
	e.drainJanitors(ctx)
	assert.True(time.Since(start) < time.Second, "a non-dispatcher's pass took %v", time.Since(start))

	setRole(e, 1, true)
	wait := 300 * time.Millisecond
	bounded, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	start = time.Now()
	e.drainJanitors(bounded)
	assert.True(time.Since(start) >= wait, "a dispatcher's pass waits for a turn: %v", time.Since(start))
}
