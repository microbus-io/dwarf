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

// The per-fault tests in faults_test.go use a linear one- or two-node graph, but the interesting
// recovery bugs live where recovery meets fan-out, subgraphs, and repetition. These tests drive the *same*
// faults through those compositions and assert recovery is not just eventually-terminal but leaves a clean
// world (assertFaultRecoveryClean: invariants + the wedge alarm silent), with cohort/subgraph/repetition
// correctness pinned exactly.
package engine

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// withManualReader wires a ManualReader meter provider onto e (so assertFaultRecoveryClean can read
// dwarf_steps_unwedged) and returns it. Must be called after SetHost and before Startup.
func withManualReader(e *Engine) sdkmetric.Reader {
	reader := sdkmetric.NewManualReader()
	e.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	return reader
}

// subgraphTask returns a task body that calls Subgraph(childURL) and returns once the child resolves - the
// building block for nesting parent flows over child flows.
func subgraphTask(childURL string) func(context.Context, *workflow.Flow) error {
	return func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph(childURL, nil, nil)
		if yield || err != nil {
			return err
		}
		return nil
	}
}

// TestFaultComposition_FanOutBranch pins that a transition-commit fault scoped to ONE cohort branch of a
// fan-out (A -> {X, Y} -> J) recovers cleanly: the faulted branch is reset and re-dispatched by the recovery
// defer, the cohort still converges exactly once (no double-count), and the fan-in sees both branches. This
// is the fault-driven analog of the leasefence cohort test, deterministic via the seam (no zombie timing).
func TestFaultComposition_FanOutBranch(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var aCalls, xCalls, yCalls, jCalls atomic.Int64

	mux := hosts.NewMux()
	g := workflow.NewGraph("FC-Fan")
	g.SetURL("A", "fcfan/a")
	g.SetURL("X", "fcfan/x")
	g.SetURL("Y", "fcfan/y")
	g.SetURL("J", "fcfan/j")
	g.SetFanIn("J")
	g.AddTransition("A", "X")
	g.AddTransition("A", "Y")
	g.AddTransition("X", "J")
	g.AddTransition("Y", "J")
	g.AddTransition("J", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("fcfan/g", g)
	mux.HandleTask("fcfan/a", func(ctx context.Context, f *workflow.Flow) error { aCalls.Add(1); return nil })
	mux.HandleTask("fcfan/x", func(ctx context.Context, f *workflow.Flow) error {
		xCalls.Add(1)
		f.SetString("x", "ran") // idempotent constant - a re-dispatch yields byte-identical state
		return nil
	})
	mux.HandleTask("fcfan/y", func(ctx context.Context, f *workflow.Flow) error {
		yCalls.Add(1)
		f.SetString("y", "ran")
		return nil
	})
	mux.HandleTask("fcfan/j", func(ctx context.Context, f *workflow.Flow) error { jCalls.Add(1); return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(t.Context())
	e.persistBackoff = shortPersistBackoff
	assert.NoError(e.SetWorkers(4))
	e.SetHost(mux)
	reader := withManualReader(e)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// X's transition transaction fails once after X was marked completed with a non-contention error: persist
	// retries the transaction in place, so X's task runs only ONCE and the cohort arrival is still bumped
	// exactly once by the successful commit.
	e.diags.Seams().Inject(diagnostics.Join(diagnostics.FaultTransitionCommit, "X"))
	fk, out := batteryRun(t, e, "fcfan/g")
	assert.Equal(workflow.StatusCompleted, out.Status)

	// The fan-in saw both branches (merged state carries X's and Y's writes).
	assert.Equal("ran", stateVal(out.State, "x"))
	assert.Equal("ran", stateVal(out.State, "y"))

	assert.Equal(int64(1), aCalls.Load())
	assert.Equal(int64(1), xCalls.Load()) // the WRITE was retried in place, not the branch's task
	assert.Equal(int64(1), yCalls.Load())
	assert.Equal(int64(1), jCalls.Load()) // fan-in fired exactly once - no double-count from the recovery re-run

	_, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.NoError(err)
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	var arrivals, size, jSteps int
	assert.NoError(db.QueryRowContext(context.Background(), "SELECT cohort_arrivals, cohort_size FROM dwarf_steps WHERE flow_id=? AND task_name='A'", flowID).Scan(&arrivals, &size))
	assert.Equal(2, size)
	assert.Equal(2, arrivals) // both branches arrived exactly once; the recovery re-run did not add a third
	assert.NoError(db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND task_name='J'", flowID).Scan(&jSteps))
	assert.Equal(1, jSteps)

	assertFaultRecoveryClean(t, e, reader)
	assertTripped(t, e, diagnostics.Join(diagnostics.FaultTransitionCommit, "X"))
}

// TestFaultComposition_SubgraphChild pins that a transition-commit fault *inside a subgraph child* recovers
// without stranding the parent: the child's failed transition is reset and re-dispatched, the child still
// completes, and its completion revives the parent caller so the whole tree terminalizes.
func TestFaultComposition_SubgraphChild(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var xCalls, yCalls atomic.Int64

	mux := hosts.NewMux()
	parent := workflow.NewGraph("FC-Parent")
	parent.SetURL("Call", "fcsub/call")
	parent.AddTransition("Call", workflow.End)
	mux.HandleGraph("fcsub/parent", parent)
	child := workflow.NewGraph("FC-Child")
	child.SetURL("X", "fcsub/x")
	child.SetURL("Y", "fcsub/y")
	child.AddTransition("X", "Y")
	child.AddTransition("Y", workflow.End)
	mux.HandleGraph("fcsub/child", child)
	mux.HandleTask("fcsub/call", subgraphTask("fcsub/child"))
	mux.HandleTask("fcsub/x", func(ctx context.Context, f *workflow.Flow) error { xCalls.Add(1); return nil })
	mux.HandleTask("fcsub/y", func(ctx context.Context, f *workflow.Flow) error { yCalls.Add(1); return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(t.Context())
	e.persistBackoff = shortPersistBackoff
	e.SetHost(mux)
	reader := withManualReader(e)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// X's transition (X->Y) inside the child fails once after X was marked completed: persist retries the
	// transaction in place, so the child proceeds to Y->END and completes without re-running X, and the parent
	// revives.
	e.diags.Seams().Inject(diagnostics.Join(diagnostics.FaultTransitionCommit, "X"))
	_, out := batteryRun(t, e, "fcsub/parent")
	assert.Equal(workflow.StatusCompleted, out.Status)

	assert.Equal(int64(1), xCalls.Load()) // the WRITE was retried in place, not the child's task
	assert.Equal(int64(1), yCalls.Load())

	assertFaultRecoveryClean(t, e, reader)
	assertTripped(t, e, diagnostics.Join(diagnostics.FaultTransitionCommit, "X"))
}

// TestFaultComposition_RepeatedFault pins that a fault firing repeatedly on the same step still converges: a
// transition-commit fault armed 3x compounds three recovery-defer re-dispatches, so the task runs N+1 times,
// yet the flow reaches a clean terminal state (bounded, no crash-loop) with a final_state byte-identical to a
// no-fault baseline.
func TestFaultComposition_RepeatedFault(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	e, reader, calls := newFaultBatteryEngine(t, "fcrep", func(e *Engine) { e.persistBackoff = shortPersistBackoff })
	defer e.Shutdown(t.Context())

	// Baseline (no fault): reference final_state and a clean world.
	baseKey, baseOut := batteryRun(t, e, "fcrep/g")
	assert.Equal(workflow.StatusCompleted, baseOut.Status)
	baseFS := readFinalState(t, e, baseKey)
	assert.NotEqual("", baseFS)
	assert.Equal(1, *calls["a"])
	assert.Equal(1, *calls["b"])
	assertFaultRecoveryClean(t, e, reader)

	// A's transition fails 3 times in a row. persist's backoff has 3 retries, so all three failures are absorbed
	// IN PLACE and the fourth attempt commits - A's task runs exactly ONCE and the flow still completes with an
	// identical final_state.
	*calls["a"], *calls["b"] = 0, 0
	e.diags.Seams().InjectN(diagnostics.Join(diagnostics.FaultTransitionCommit, "A"), 3)
	fk, out := batteryRun(t, e, "fcrep/g")
	assert.Equal(workflow.StatusCompleted, out.Status)
	assert.Equal(baseFS, readFinalState(t, e, fk), "final_state diverged from the no-fault baseline")
	assert.Equal(1, *calls["a"]) // 3 failed writes, all retried in place; the task ran once
	assert.Equal(1, *calls["b"])
	assertFaultRecoveryClean(t, e, reader)
	assert.Equal(3, e.diags.Seams().Trips(diagnostics.Join(diagnostics.FaultTransitionCommit, "A")), "every armed failure tripped")
}

// TestFaultComposition_CompoundWakeLoss pins that when BOTH the dispatch wake (doorbell) and the terminal wake
// (signalStop) are lost, two independent database-reading recoveries still cover the flow: the piston's next cycle
// selects the stranded pending step, and the latch detector returns the DB-committed completion.
func TestFaultComposition_CompoundWakeLoss(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	mux := hosts.NewMux()
	g := workflow.NewGraph("FC-Wake")
	g.SetURL("A", "fcwake/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph("fcwake/g", g)
	mux.HandleTask("fcwake/a", func(ctx context.Context, f *workflow.Flow) error { return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	reader := withManualReader(e)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// Drop the create-time doorbell AND the terminal signalStop: neither wake reaches its consumer.
	e.diags.Seams().Inject(diagnostics.FaultDropDoorbell)
	e.diags.Seams().Inject(diagnostics.FaultDropSignalStop)
	fk, err := e.Create(ctx, "fcwake/g", nil, nil)
	assert.NoError(err)

	// Await is registered first, so its return can only come from the latch detector (the terminal signal is
	// dropped), never the fast wake.
	outCh := make(chan *workflow.FlowOutcome, 1)
	go func() {
		awaitCtx, cancel := context.WithTimeout(ctx, 10*time.Second*enginetest.TimeoutScale())
		defer cancel()
		out, _ := e.Await(awaitCtx, fk)
		outCh <- out
	}()

	// The doorbell was dropped, so the entry step waits pending for the shard's next piston cycle.

	select {
	case out := <-outCh:
		if assert.NotNil(out) {
			assert.Equal(workflow.StatusCompleted, out.Status)
		}
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		assert.True(false, "Await did not return despite both backstops")
		return
	}

	assertFaultRecoveryClean(t, e, reader)
	assertTripped(t, e, diagnostics.FaultDropDoorbell)
	assertTripped(t, e, diagnostics.FaultDropSignalStop)
}

// TestFaultComposition_DeepSubgraphReviveLoss pins that a revive lost three subgraph levels down is backstopped
// by the wedge sweep, which re-drives the release so it bubbles all the way up to the root. root -> l1 -> l2 ->
// l3(leaf): l3's completion revive is dropped, wedging l2's caller; one sweep pass re-drives it and the normal
// completion cascade carries l2 -> l1 -> root to terminal.
func TestFaultComposition_DeepSubgraphReviveLoss(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	mux := hosts.NewMux()

	root := workflow.NewGraph("FC-Root")
	root.SetURL("Call", "fcdeep/root-call")
	root.AddTransition("Call", workflow.End)
	mux.HandleGraph("fcdeep/root", root)
	for _, lvl := range []struct{ url, task, child string }{
		{"fcdeep/l1", "fcdeep/l1-call", "fcdeep/l2"},
		{"fcdeep/l2", "fcdeep/l2-call", "fcdeep/l3"},
	} {
		g := workflow.NewGraph("FC-" + lvl.url)
		g.SetURL("Call", lvl.task)
		g.AddTransition("Call", workflow.End)
		mux.HandleGraph(lvl.url, g)
		mux.HandleTask(lvl.task, subgraphTask(lvl.child))
	}
	// l3 is the leaf child - a plain one-task flow, no further nesting.
	l3 := workflow.NewGraph("FC-L3")
	l3.SetURL("Leaf", "fcdeep/l3-leaf")
	l3.AddTransition("Leaf", workflow.End)
	mux.HandleGraph("fcdeep/l3", l3)
	mux.HandleTask("fcdeep/l3-leaf", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("fcdeep/root-call", subgraphTask("fcdeep/l1"))

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	reader := withManualReader(e)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// The first child to complete is the deepest (l3, reviving l2's caller): drop that one revive so l2's caller
	// wedges running+parkedSubgraph with a terminal child.
	e.diags.Seams().Inject(diagnostics.FaultSubgraphReviveLost)
	// The leaf is the first flow of the tree to stop: every level above it waits on the revive that is lost.
	stopped := e.diags.Seams().Waiter(diagnostics.CheckpointFlowStopped)
	fk, err := e.Create(ctx, "fcdeep/root", nil, nil)
	assert.NoError(err)
	shard, _, _, _, err := keys.ParseFlowKey(fk)
	assert.NoError(err)
	sh, err := e.db.Shard(shard)
	assert.Must(assert.NoError(err))
	db := sh.DB()

	// Wait until the leaf child (l3) has gone terminal - at that point l2's caller is wedged. The stop fires
	// after the leaf's completion commits; the minute bounds only a hang.
	select {
	case <-stopped:
	case <-time.After(time.Minute * enginetest.TimeoutScale()):
		t.Fatal("the leaf child never completed")
	}
	assert.Equal(1, enginetest.CountRows(t, e, shard, "SELECT COUNT(*) FROM dwarf_flows WHERE surgraph_flow_id<>0 AND status='"+workflow.StatusCompleted+"'"))

	// One sweep re-drives the wedged l2 caller; the normal completion cascade then carries l2 -> l1 -> root.
	e.recoverWedgedSubgraphParks(ctx, db, shard, 0)
	enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusCompleted, time.Minute)

	// The tree ends structurally clean. Unlike the other composition cases in this file, the wedge alarm is *expected* to have
	// fired exactly once here - this test's whole point is that a genuinely-wedged caller was recovered by the
	// sweep (not the normal revive path), so assert the counter is 1 rather than 0.
	enginetest.AssertInvariants(t, e)
	var rm metricdata.ResourceMetrics
	assert.NoError(reader.Collect(ctx, &rm))
	unwedged, ok := sumCounter(rm, "dwarf_steps_unwedged", "", "")
	assert.True(ok)
	assert.Equal(int64(1), unwedged) // the sweep re-drove exactly the one lost revive
}
