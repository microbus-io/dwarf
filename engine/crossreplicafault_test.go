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

// Cross-replica fault tests: fault injection is per-engine, which is exactly what's needed to test hand-off
// between replicas. Two engines share one database; a fault deliberately breaks a path on one replica and the
// test proves the other replica's backstop covers it.
//   - a lost terminal wake on the executing replica is covered by a remote awaiter's latch detector;
//   - a step a replica claimed but never completed (a fenced/zombie write, then the replica "crashes") is
//     recovered and re-dispatched to a clean completion by a peer replica's lease recovery.
package engine

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestCrossReplica_LostTerminalWake_AwaiterPolls pins that when the replica running a flow's final step
// has its terminal wake dropped entirely (diagnostics.FaultDropSignalStop), an Await on a *different* replica still
// returns. Nothing crosses between the two replicas here, so the awaiter can only learn of the stop by
// reading the committed flow row. The cross-replica analog of TestFault_DropSignalStop.
func TestCrossReplica_LostTerminalWake_AwaiterPolls(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	// A one-step graph. The awaiter (0 workers) must never execute it; the worker does.
	buildMux := func(onRun func()) *hosts.Mux {
		p := hosts.NewMux()
		g := workflow.NewGraph("Wake")
		g.SetURL("W", "xrwake/w")
		g.AddTransition("W", workflow.End)
		assert.NoError(g.Validate())
		p.HandleGraph("xrwake/g", g)
		p.HandleTask("xrwake/w", func(ctx context.Context, f *workflow.Flow) error {
			onRun()
			return nil
		})
		return p
	}

	muxAwaiter := buildMux(func() { t.Error("the 0-worker awaiter must never execute the task") })
	var workerRuns atomic.Int64
	muxWorker := buildMux(func() { workerRuns.Add(1) })

	// Both replicas share one isolated database by being built under the same test name.
	awaiter := NewEngineUnderTest(t.Name())
	defer awaiter.Shutdown(ctx)
	awaiter.SetHost(muxAwaiter)
	assert.NoError(awaiter.SetWorkers(0))

	worker := NewEngineUnderTest(t.Name())
	defer worker.Shutdown(ctx)
	worker.SetHost(muxWorker)
	assert.NoError(worker.SetWorkers(2))

	assert.Must(assert.NoError(awaiter.Startup(ctx)))
	assert.Must(assert.NoError(worker.Startup(ctx)))

	// Break the worker's terminal wake for the rest of the test: every signalStop on the worker delivers
	// nothing, so the awaiter can learn the outcome only by reading the flow row. Nothing crosses between the
	// two replicas in any case - they share a database and nothing else.
	worker.diags.Seams().InjectN(diagnostics.FaultDropSignalStop, 1<<20)

	fk, err := awaiter.Create(ctx, "xrwake/g", nil, nil)
	if !assert.NoError(err) {
		return
	}

	// The only path by which this Await can return is the awaiter's own latch detector - no signal survives.
	out, err := enginetest.BoundedAwait(t, awaiter, fk)
	if assert.NoError(err) && assert.NotNil(out) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}
	assert.Equal(int64(1), workerRuns.Load()) // the worker replica executed it exactly once
	assertTripped(t, worker, diagnostics.FaultDropSignalStop)
}

// TestCrossReplica_ClaimedStepRecoveredByPeer pins cross-replica lease recovery: replica A claims and runs a
// step but its completion write is fenced out (diagnostics.FaultLeaseStaleWrite - a zombie/late write), leaving the step
// `running` under A's lease; A then "crashes" (Shutdown). Replica B's lease recovery resets the expired lease
// and re-dispatches the step to a clean completion. The task body runs on both replicas (execution is
// at-least-once), but the persisted outcome is state-correct and the invariant sweep is clean - the property
// that matters for at-least-once + idempotent tasks, proven across a replica boundary.
func TestCrossReplica_ClaimedStepRecoveredByPeer(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	dir := t.TempDir() // a file DB so the flow survives replica A's shutdown

	var runs atomic.Int64
	buildMux := func() *hosts.Mux {
		p := hosts.NewMux()
		g := workflow.NewGraph("XRRec")
		g.SetURL("A", "xrrec/a")
		g.AddTransition("A", workflow.End)
		assert.NoError(g.Validate())
		p.HandleGraph("xrrec/g", g)
		// Idempotent: writes a constant (not an increment), so a re-run yields the same final_state.
		p.HandleTask("xrrec/a", func(ctx context.Context, f *workflow.Flow) error {
			runs.Add(1)
			f.SetString("done", "yes")
			return nil
		})
		return p
	}
	dsn := fmt.Sprintf("file:%s/db%%d.sqlite?_pragma=busy_timeout(5000)", dir)

	// Replica A: claims and executes the step, but its completion write is fenced (stale lease_seq), so the
	// step stays `running`. Its lease is the default, so it lasts until the test expires it.
	repA := NewEngine()
	defer repA.Shutdown(ctx)
	repA.SetHost(buildMux())
	assert.NoError(repA.SetShard(ShardSpec{Index: 1, DSN: dsn}))
	assert.NoError(repA.SetWorkers(2))
	assert.Must(assert.NoError(repA.Startup(ctx)))

	repA.diags.Seams().Inject(diagnostics.Join(diagnostics.FaultLeaseStaleWrite, "A"))
	fk, err := repA.Create(ctx, "xrrec/g", nil, nil)
	if !assert.NoError(err) {
		return
	}

	// Wait until A has executed the task (its write is then fenced), then "crash" A. Shutdown drains A's
	// worker, so the fenced completion write has landed and the step rests `running` under A's lease.
	deadline := time.Now().Add(10 * time.Second * enginetest.TimeoutScale())
	for runs.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	assert.NoError(repA.Shutdown(ctx))
	assert.Equal(int64(1), runs.Load()) // A ran it once; the write was fenced

	// Replica B joins on the same DB. Its lease recovery is what will re-drive the step.
	repB := NewEngine()
	defer repB.Shutdown(ctx)
	repB.SetHost(buildMux())
	assert.NoError(repB.SetShard(ShardSpec{Index: 1, DSN: dsn}))
	assert.NoError(repB.SetWorkers(2))
	assert.Must(assert.NoError(repB.Startup(ctx)))

	// While A's lease is still valid, the flow is stranded `running` - B cannot recover a live lease, its own lease
	// recovery job included - so this read is stable.
	shB, err := repB.db.Shard(1)
	assert.Must(assert.NoError(err))
	var status string
	assert.NoError(shB.DB().QueryRowContext(ctx, "SELECT status FROM dwarf_flows").Scan(&status))
	assert.Equal(workflow.StatusRunning, status)

	// Expire A's lease on the database's clock, then drive B's lease-recovery poll; B resets the expired lease to
	// pending and re-dispatches the step to completion.
	_, err = shB.DB().ExecContext(ctx, "UPDATE dwarf_steps SET lease_expires=DATE_ADD_MILLIS(NOW_UTC(), -1000) WHERE status='"+workflow.StatusRunning+"'")
	assert.NoError(err)
	repB.recoverLeases(ctx) // B's lease-recovery backstop

	out := enginetest.AwaitAndAssertComplete(t, repB, fk)
	if assert.NotNil(out) {
		assert.Equal("yes", stateVal(out.State, "done")) // state-correct despite the fenced first attempt
	}
	assert.Equal(int64(2), runs.Load())  // ran once on A (fenced) + once on B (recovery): at-least-once
	enginetest.AssertInvariants(t, repB) // the recovered world is structurally clean
}
