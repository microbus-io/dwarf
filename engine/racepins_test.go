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

// Deterministic race pins, driven by the seams instead of a timing hammer:
//   - Resume-loses-to-Terminate: a checkpoint holds resume() before its transaction so a Terminate can win the
//     race every run, proving resume 409s and rolls its step writes back.
//   - Reaper-deletes-a-running-descendant: the janitor removes the whole root_flow_id tree regardless of
//     descendant status, so a live orphan under a closed root is reaped (deleteFlow guards only the root).
package engine

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// terminateTree ends rootKey's tree in one transaction (terminateSubtree), as the orphan sweep ends an orphaned subtree:
// the races these pins hold are that transaction's against each write that meets a tree it closed, whatever starts
// it. The public Terminate marks the root and lets the tree drain (stops.go), pinned by the TestTerminateDrain_ tests.
func terminateTree(ctx context.Context, e *Engine, rootKey, reason string) error {
	shard, hour, id, token, err := keys.ParseFlowKey(rootKey)
	if err != nil {
		return err
	}
	_, err = e.terminateSubtree(ctx, shard, id, hour, token, reason, "")
	return err
}

// TestResumeLosesToTerminate_Deterministic pins the Resume-vs-Terminate race: when a Terminate's mark lands on an
// interrupted root in the window after Resume's read but before its transaction, Resume's gate under the root's
// lock finds the terminate bit and the whole transaction rolls back - so Resume returns 409 (never a false success)
// and leaves no trace of its step writes: the leaf stays interrupted, is woken by the stops job, and is preempted
// without running again. The mark leaves the root interrupted, so the read alone could not refuse it. The
// checkpoint makes the Terminate-first ordering deterministic instead of relying on goroutine timing.
func TestResumeLosesToTerminate_Deterministic(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	g := workflow.NewGraph("Gate")
	g.SetURL("Gate", "rld/gate")
	g.AddTransition("Gate", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("rld/g", g)
	// Gate interrupts on its first dispatch (yield=true) and rests the flow interrupted.
	var runs atomic.Int32
	mux.HandleTask("rld/gate", func(ctx context.Context, f *workflow.Flow) error {
		runs.Add(1)
		yield, err := f.Interrupt(nil, nil)
		if yield || err != nil {
			return err
		}
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// Create and wait for it to rest interrupted.
	fk, err := e.Create(ctx, "rld/g", nil, nil)
	assert.NoError(err)
	out, err := e.Await(ctx, fk)
	assert.NoError(err)
	if assert.NotNil(out) {
		assert.Equal(workflow.StatusInterrupted, out.Status)
	}

	shardNum, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.NoError(err)
	sh, err := e.db.Shard(shardNum)
	assert.Must(assert.NoError(err))
	db := sh.DB()

	// Freeze resume at the checkpoint before its transaction, then launch it. The wait returns once resume is
	// frozen there, whether it arrives before or after the wait is armed.
	e.diags.Seams().Break(diagnostics.CheckpointResumeBeforeFlowWrite)
	resumeDone := make(chan error, 1)
	go func() { resumeDone <- e.Resume(ctx, fk, nil) }()

	assert.True(e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointResumeBeforeFlowWrite, 10*time.Second), "Resume never reached the checkpoint")

	// Resume is frozen before its transaction. Terminate marks the root, which stays interrupted.
	assert.NoError(e.Terminate(ctx, fk, "test"))

	// Release Resume: its transaction now runs, the gate under the root's lock finds the terminate bit, and the
	// whole transaction rolls back.
	e.diags.Seams().Resume(diagnostics.CheckpointResumeBeforeFlowWrite)
	select {
	case resumeErr := <-resumeDone:
		assert.Error(resumeErr)
		assert.Equal(409, errors.StatusCode(resumeErr)) // honest 409, not a silent success
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		assert.True(false, "Resume did not return after release")
		return
	}

	// Resume's step writes rolled back: the leaf is still interrupted, not flipped to `pending`. A Resume that ignored
	// its gate would have left the leaf `pending` and returned nil.
	var interrupted int
	assert.NoError(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND status='"+workflow.StatusInterrupted+"'", flowID).Scan(&interrupted))
	assert.Equal(1, interrupted)

	// The tree drains: the stops job wakes the leaf, its claim preempts it, and the flow closes terminated with the
	// leaf terminated, its task never run again.
	enginetest.AwaitDrainedKinds(t, e, fk, workflow.StatusTerminated, time.Minute, janitor.JobStops)
	var terminated int
	assert.NoError(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND status='"+workflow.StatusTerminated+"'", flowID).Scan(&terminated))
	assert.Equal(1, terminated)
	assert.Equal(int32(1), runs.Load(), "the task ran once, to its interrupt")
}

// TestReaperDeletesRunningDescendant pins the janitor's tree-delete: it removes the whole root_flow_id tree regardless of
// descendant status. deleteFlow 409s only on a running *root*; a running subgraph *descendant* (an orphan, a
// state only a bug leaves) is deleted anyway. Here the descendant is forged into `running` under a
// closed root, then the janitor removes it along with the root.
func TestReaperDeletesRunningDescendant(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	parent := workflow.NewGraph("Parent")
	parent.SetURL("Call", "rdd/call")
	parent.AddTransition("Call", workflow.End)
	mux.HandleGraph("rdd/parent", parent)
	child := workflow.NewGraph("Child")
	child.SetURL("X", "rdd/x")
	child.AddTransition("X", workflow.End)
	mux.HandleGraph("rdd/child", child)
	mux.HandleTask("rdd/x", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("rdd/call", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("rdd/child", nil, nil)
		if yield || err != nil {
			return err
		}
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// Run parent to completion; the subgraph child completes too, giving a two-flow tree (root + child).
	fk, out, err := e.Run(ctx, "rdd/parent", nil, nil)
	assert.NoError(err)
	if assert.NotNil(out) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}
	shardNum, _, rootID, _, err := keys.ParseFlowKey(fk)
	assert.NoError(err)
	sh, err := e.db.Shard(shardNum)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	assert.Equal(2, shardFlowCount(t, e, shardNum)) // root + child

	// Forge an orphan: flip the completed child to `running` (a live descendant under a closed root, a state
	// only a bug leaves - here it inherits root_flow_id = rootID).
	res, err := db.ExecContext(ctx, "UPDATE dwarf_flows SET status='"+workflow.StatusRunning+"' WHERE root_flow_id=? AND surgraph_flow_id<>0", rootID)
	assert.NoError(err)
	if n, _ := res.RowsAffected(); assert.Equal(int64(1), n) {
		var running int
		assert.NoError(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dwarf_flows WHERE root_flow_id=? AND surgraph_flow_id<>0 AND status='"+workflow.StatusRunning+"'", rootID).Scan(&running))
		assert.Equal(1, running) // a running descendant now exists
	}

	// Stamp the closed root due (as Delete/DeleteOnCompletion would) and reap. The janitor only selects roots
	// where `DATE_ADD_MILLIS(updated_at, unpark_after_ms) <= NOW_UTC()`, so backdate updated_at 60s to put the
	// due moment unconditionally in the past (unpark_after_ms=1 alone hinges on sub-ms timing - flaky). The
	// janitor then deletes by root_flow_id, so the running descendant goes too - no reguard on descendant status.
	_, err = db.ExecContext(ctx, "UPDATE dwarf_flows SET unpark_after_ms=1, updated_at=DATE_ADD_MILLIS(NOW_UTC(), ?) WHERE flow_id=?", -60000, rootID)
	assert.NoError(err)
	e.drainJanitors(ctx)

	assert.Equal(0, shardFlowCount(t, e, shardNum)) // whole tree gone, running descendant included
	var steps int
	assert.NoError(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dwarf_steps").Scan(&steps))
	assert.Equal(0, steps)
}

// TestTerminateVsTransition_Deterministic pins the transition tx's write-first terminal-status guard: a
// termination (terminateSubtree) that terminalizes a flow after its step was marked completed but before the
// transition transaction runs must make the transition a clean no-op - no successor step is inserted into the
// terminated flow, and no orphan results. The checkpoint makes the Terminate-wins ordering deterministic.
func TestTerminateVsTransition_Deterministic(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	var bRan int
	mux := hosts.NewMux()
	g := workflow.NewGraph("Lin")
	g.SetURL("A", "cvt/a")
	g.SetURL("B", "cvt/b")
	g.AddTransition("A", "B")
	g.AddTransition("B", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("cvt/g", g)
	mux.HandleTask("cvt/a", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("cvt/b", func(ctx context.Context, f *workflow.Flow) error { bRan++; return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// Freeze A after it is marked completed, before it inserts B.
	e.diags.Seams().Break(diagnostics.CheckpointBeforeTransitionTx)
	fk, err := e.Create(ctx, "cvt/g", nil, nil)
	assert.NoError(err)
	assert.True(e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointBeforeTransitionTx, 10*time.Second), "engine never reached checkpoint diagnostics.CheckpointBeforeTransitionTx")

	// Terminate wins while A's transition is held: the flow goes terminated under the flow-row lock.
	assert.NoError(terminateTree(ctx, e, fk, "test"))

	// Release A: its transition tx's guard (status NOT IN terminal) matches zero rows and inserts nothing.
	e.diags.Seams().Resume(diagnostics.CheckpointBeforeTransitionTx)
	enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusTerminated, 10*time.Second)

	shardNum, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.NoError(err)
	sh, err := e.db.Shard(shardNum)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	var bSteps int
	assert.NoError(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND task_name='B'", flowID).Scan(&bSteps))
	assert.Equal(0, bSteps)           // no successor inserted into the terminated flow
	assert.Equal(0, bRan)             // B never dispatched
	enginetest.AssertInvariants(t, e) // no orphan
}

// TestTerminateVsSubgraphSpawn_Deterministic pins that the tree's termination (terminateSubtree, the orphan sweep's,
// called "Terminate" below) racing a subgraph spawn never leaves a live flow, or a live step, under a closed parent. A
// spawn parks its caller step in the transaction that inserts the child; Terminate terminates the tree's steps, locks its flow rows, terminates the steps again, scans for children
// once, and re-runs over the larger set if the scan found any. Each subtest drives one ordering:
//
//   - terminate_first: the spawn finds its caller terminated and rolls back, creating no child.
//   - terminate_during_spawn: Terminate arrives while the spawn's transaction holds its parked caller. It must
//     wait for the spawn to commit - so the park and the child's insert must share a transaction - and then
//     terminate the child.
//   - spawn_after_terminate_scan: the child commits after Terminate's pre-transaction scan; Terminate's
//     in-transaction scan finds and terminates it.
//   - grandchild_after_rescan: a child found by Terminate's scan spawns a grandchild before Terminate locks the
//     child's steps. Terminate must re-run rather than scan again in the same transaction - on MySQL's
//     REPEATABLE READ a second scan would reuse the first one's snapshot and miss the grandchild.
//   - flow_vanishes_before_transaction: a flow the first scan found is removed before Terminate's transaction;
//     Terminate drops it rather than failing to read its final state.
//   - step_created_during_terminate: a transition creates the caller step after Terminate's first step UPDATE,
//     so that UPDATE never touched it; the second one, after the flow rows are locked, does - so the step is
//     terminated and its spawn rolls back. Where Terminate's locks hold the transition off - SQLite's write lock,
//     MySQL's gap locks at REPEATABLE READ - the race is not reached there; on Postgres and SQL Server, which
//     always reach it, the subtest fails if Call was not claimed in time rather than passing without the race.
//
// None of them runs the wedge sweep's orphaned-child repair.
func TestTerminateVsSubgraphSpawn_Deterministic(t *testing.T) {
	t.Parallel()

	type rig struct {
		e        *Engine
		mux      *hosts.Mux
		release  chan struct{}
		xEntered chan struct{}
	}
	newRig := func(t *testing.T) (*rig, func()) {
		r := &rig{mux: hosts.NewMux(), release: make(chan struct{}), xEntered: make(chan struct{}, 8)}
		// Leaf tasks block so a flow that escaped termination would stay running; released at cleanup.
		r.mux.HandleTask("cvs/x", func(ctx context.Context, f *workflow.Flow) error {
			r.xEntered <- struct{}{}
			<-r.release
			return nil
		})
		child := workflow.NewGraph("Child")
		child.SetURL("X", "cvs/x")
		child.AddTransition("X", workflow.End)
		assert := testarossa.For(t)
		assert.NoError(child.Validate())
		r.mux.HandleGraph("cvs/child", child)
		r.e = NewEngineUnderTest(t.Name())
		r.e.SetHost(r.mux)
		return r, func() { close(r.release); r.e.Shutdown(context.Background()) }
	}
	callSubgraph := func(url string, before func()) func(ctx context.Context, f *workflow.Flow) error {
		return func(ctx context.Context, f *workflow.Flow) error {
			if before != nil {
				before()
			}
			yield, err := f.Subgraph(url, nil, nil)
			if yield || err != nil {
				return err
			}
			return nil
		}
	}
	// assertAllTerminated checks every flow on the shard ended terminated - none left running under a terminated
	// parent - and that the tree's invariants hold.
	assertAllTerminated := func(t *testing.T, e *Engine, fk string) {
		assert := testarossa.For(t)
		shardNum, _, _, _, _ := keys.ParseFlowKey(fk)
		sh, err := e.db.Shard(shardNum)
		assert.Must(assert.NoError(err))
		db := sh.DB()
		rows, err := db.QueryContext(t.Context(), "SELECT flow_id, workflow_url, status FROM dwarf_flows ORDER BY flow_id")
		if !assert.NoError(err) {
			return
		}
		defer rows.Close()
		for rows.Next() {
			var id int
			var url, status string
			assert.NoError(rows.Scan(&id, &url, &status))
			assert.Equal(workflow.StatusTerminated, status, "flow %d (%s)", id, url)
		}
		enginetest.AssertInvariants(t, e)
	}
	countFlows := func(t *testing.T, e *Engine, fk, workflowURL string) int {
		shardNum, _, _, _, _ := keys.ParseFlowKey(fk)
		sh, err := e.db.Shard(shardNum)
		testarossa.Must(t, testarossa.NoError(t, err))
		db := sh.DB()
		var n int
		db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM dwarf_flows WHERE workflow_url=?", workflowURL).Scan(&n)
		return n
	}
	awaitFlow := func(t *testing.T, e *Engine, fk, workflowURL string) bool {
		deadline := time.Now().Add(10 * time.Second * enginetest.TimeoutScale())
		for time.Now().Before(deadline) {
			if countFlows(t, e, fk, workflowURL) > 0 {
				return true
			}
			time.Sleep(5 * time.Millisecond)
		}
		return false
	}
	parentGraph := func(t *testing.T, r *rig) {
		parent := workflow.NewGraph("Parent")
		parent.SetURL("Call", "cvs/call")
		parent.AddTransition("Call", workflow.End)
		assert := testarossa.For(t)
		assert.NoError(parent.Validate())
		r.mux.HandleGraph("cvs/parent", parent)
		r.mux.HandleTask("cvs/call", callSubgraph("cvs/child", nil))
	}

	t.Run("terminate_first", func(t *testing.T) {
		assert := testarossa.For(t)
		ctx := t.Context()
		r, done := newRig(t)
		defer done()
		parentGraph(t, r)
		assert.Must(assert.NoError(r.e.Startup(ctx)))

		r.e.diags.Seams().Break(diagnostics.CheckpointBeforeSubgraphSpawn)
		fk, err := r.e.Create(ctx, "cvs/parent", nil, nil)
		assert.NoError(err)
		assert.True(r.e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointBeforeSubgraphSpawn, 10*time.Second), "engine never reached the spawn")
		assert.NoError(terminateTree(ctx, r.e, fk, "test"))
		abandoned := r.e.diags.Seams().Waiter(diagnostics.CheckpointSubgraphSpawnAbandoned)
		r.e.diags.Seams().Resume(diagnostics.CheckpointBeforeSubgraphSpawn)
		select {
		case <-abandoned:
		case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
			assert.True(false, "the spawn was never abandoned")
		}
		assert.Zero(countFlows(t, r.e, fk, "cvs/child"), "a spawn after Terminate must create no child")
		assertAllTerminated(t, r.e, fk)
	})

	t.Run("terminate_during_spawn", func(t *testing.T) {
		assert := testarossa.For(t)
		ctx := t.Context()
		r, done := newRig(t)
		defer done()
		parentGraph(t, r)
		assert.Must(assert.NoError(r.e.Startup(ctx)))

		// The spawn's transaction parks the caller and freezes before inserting the child.
		r.e.diags.Seams().Break(diagnostics.CheckpointSubgraphSpawnParked)
		fk, err := r.e.Create(ctx, "cvs/parent", nil, nil)
		assert.NoError(err)
		assert.True(r.e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointSubgraphSpawnParked, 10*time.Second), "the spawn never parked its caller")

		// Terminate must wait for the spawn: the parked caller is locked by the spawn's open transaction. Had the
		// park committed on its own, Terminate would finish here and the child would be inserted after it.
		terminated := make(chan error, 1)
		go func() { terminated <- terminateTree(ctx, r.e, fk, "test") }()
		select {
		case err := <-terminated:
			assert.True(false, "Terminate finished while the spawn was mid-transaction")
			terminated <- err
		case <-time.After(300 * time.Millisecond):
		}
		r.e.diags.Seams().Resume(diagnostics.CheckpointSubgraphSpawnParked)
		assert.NoError(<-terminated)
		assert.Equal(1, countFlows(t, r.e, fk, "cvs/child"), "the spawn committed first, so its child exists")
		assertAllTerminated(t, r.e, fk)
	})

	t.Run("spawn_after_terminate_scan", func(t *testing.T) {
		assert := testarossa.For(t)
		ctx := t.Context()
		r, done := newRig(t)
		defer done()
		parentGraph(t, r)
		assert.Must(assert.NoError(r.e.Startup(ctx)))

		r.e.diags.Seams().Break(diagnostics.CheckpointBeforeSubgraphSpawn)
		fk, err := r.e.Create(ctx, "cvs/parent", nil, nil)
		assert.NoError(err)
		assert.True(r.e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointBeforeSubgraphSpawn, 10*time.Second), "engine never reached the spawn")

		// Terminate scans the tree (no child yet) and freezes before its transaction.
		r.e.diags.Seams().Break(diagnostics.CheckpointTerminateAfterScan)
		terminated := make(chan error, 1)
		go func() { terminated <- terminateTree(ctx, r.e, fk, "test") }()
		assert.True(r.e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointTerminateAfterScan, 10*time.Second), "Terminate never finished its scan")

		// The spawn commits its child under a tree Terminate scanned without it.
		r.e.diags.Seams().Resume(diagnostics.CheckpointBeforeSubgraphSpawn)
		ok := awaitFlow(t, r.e, fk, "cvs/child")
		r.e.diags.Seams().Resume(diagnostics.CheckpointTerminateAfterScan)
		assert.NoError(<-terminated)
		if assert.True(ok, "the spawn never committed its child") {
			assertAllTerminated(t, r.e, fk)
		}
	})

	t.Run("grandchild_after_rescan", func(t *testing.T) {
		assert := testarossa.For(t)
		ctx := t.Context()
		r, done := newRig(t)
		defer done()
		parentGraph(t, r)
		// The child calls a grandchild, gated so it spawns only when the test says.
		middle := workflow.NewGraph("Middle")
		middle.SetURL("CallGrand", "cvs/callgrand")
		middle.AddTransition("CallGrand", workflow.End)
		assert.NoError(middle.Validate())
		r.mux.HandleGraph("cvs/middle", middle)
		r.mux.HandleTask("cvs/call", callSubgraph("cvs/middle", nil))
		gate, entered := make(chan struct{}), make(chan struct{}, 1)
		r.mux.HandleTask("cvs/callgrand", callSubgraph("cvs/child", func() {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-gate
		}))
		assert.Must(assert.NoError(r.e.Startup(ctx)))

		r.e.diags.Seams().Break(diagnostics.CheckpointBeforeSubgraphSpawn)
		fk, err := r.e.Create(ctx, "cvs/parent", nil, nil)
		assert.NoError(err)
		assert.True(r.e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointBeforeSubgraphSpawn, 10*time.Second), "engine never reached the spawn")

		// Terminate scans before the middle flow exists, then the middle flow commits and its task starts.
		r.e.diags.Seams().Break(diagnostics.CheckpointTerminateAfterScan)
		r.e.diags.Seams().Break(diagnostics.CheckpointTerminateAfterRescan)
		terminated := make(chan error, 1)
		go func() { terminated <- terminateTree(ctx, r.e, fk, "test") }()
		assert.True(r.e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointTerminateAfterScan, 10*time.Second), "Terminate never finished its scan")
		r.e.diags.Seams().Resume(diagnostics.CheckpointBeforeSubgraphSpawn)
		select {
		case <-entered:
		case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
			assert.True(false, "the middle flow's task never ran")
		}

		// Terminate's transaction locks the root, scans, finds the middle flow, and freezes. Now the middle flow's
		// task spawns the grandchild, committing after that scan's snapshot. The grandchild is observed through its
		// task starting, not by reading the database: Terminate holds its transaction open here, and on SQLite
		// that write lock blocks a read - and the spawn - until it is released.
		r.e.diags.Seams().Resume(diagnostics.CheckpointTerminateAfterScan)
		assert.True(r.e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointTerminateAfterRescan, 10*time.Second), "Terminate never scanned inside its transaction")
		close(gate)
		select {
		case <-r.xEntered:
		case <-time.After(time.Second): // the spawn waits behind Terminate's locks (SQLite; MySQL at REPEATABLE READ)
		}
		r.e.diags.Seams().Resume(diagnostics.CheckpointTerminateAfterRescan)
		assert.NoError(<-terminated)
		assertAllTerminated(t, r.e, fk)
	})

	t.Run("flow_vanishes_before_transaction", func(t *testing.T) {
		assert := testarossa.For(t)
		ctx := t.Context()
		r, done := newRig(t)
		defer done()
		parentGraph(t, r)
		assert.Must(assert.NoError(r.e.Startup(ctx)))

		fk, err := r.e.Create(ctx, "cvs/parent", nil, nil)
		assert.NoError(err)
		select {
		case <-r.xEntered: // the child exists and its task is running
		case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
			assert.True(false, "the child never ran")
			return
		}

		// Terminate scans the tree, child included, and freezes; the child's rows then disappear, as a flow.Retry
		// on its caller would remove them. Terminate must drop the vanished flow, not fail looking for it.
		r.e.diags.Seams().Break(diagnostics.CheckpointTerminateAfterScan)
		terminated := make(chan error, 1)
		go func() { terminated <- terminateTree(ctx, r.e, fk, "test") }()
		assert.True(r.e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointTerminateAfterScan, 10*time.Second), "Terminate never finished its scan")
		shardNum, _, parentFlowID, _, _ := keys.ParseFlowKey(fk)
		sh, err := r.e.db.Shard(shardNum)
		assert.Must(assert.NoError(err))
		db := sh.DB()
		_, err = db.ExecContext(ctx, "DELETE FROM dwarf_steps WHERE flow_id IN (SELECT flow_id FROM dwarf_flows WHERE surgraph_flow_id=?)", parentFlowID)
		assert.NoError(err)
		_, err = db.ExecContext(ctx, "DELETE FROM dwarf_flows WHERE surgraph_flow_id=?", parentFlowID)
		assert.NoError(err)
		r.e.diags.Seams().Resume(diagnostics.CheckpointTerminateAfterScan)
		assert.NoError(<-terminated)
		assert.Equal(workflow.StatusTerminated, enginetest.FlowStatus(t, r.e, fk))
	})

	t.Run("step_created_during_terminate", func(t *testing.T) {
		assert := testarossa.For(t)
		ctx := t.Context()
		r, done := newRig(t)
		defer done()
		parent := workflow.NewGraph("Parent")
		parent.SetURL("A", "cvs/a")
		parent.SetURL("Call", "cvs/call")
		parent.AddTransition("A", "Call")
		parent.AddTransition("Call", workflow.End)
		assert.NoError(parent.Validate())
		r.mux.HandleGraph("cvs/parent", parent)
		r.mux.HandleTask("cvs/a", func(ctx context.Context, f *workflow.Flow) error { return nil })
		gate, entered := make(chan struct{}), make(chan struct{}, 1)
		r.mux.HandleTask("cvs/call", callSubgraph("cvs/child", func() {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-gate
		}))
		assert.Must(assert.NoError(r.e.Startup(ctx)))

		// A completes and freezes before the transition that creates Call.
		r.e.diags.Seams().Break(diagnostics.CheckpointBeforeTransitionTx)
		fk, err := r.e.Create(ctx, "cvs/parent", nil, nil)
		assert.NoError(err)
		assert.True(r.e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointBeforeTransitionTx, 10*time.Second), "A never reached its transition")

		// Terminate terminates the steps that exist, and freezes before it locks the flow rows.
		r.e.diags.Seams().Break(diagnostics.CheckpointTerminateAfterStepsLocked)
		terminated := make(chan error, 1)
		go func() { terminated <- terminateTree(ctx, r.e, fk, "test") }()
		assert.True(r.e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointTerminateAfterStepsLocked, 10*time.Second), "Terminate never locked the steps")

		// The transition creates Call, which Terminate's step UPDATE never saw, and Call is claimed. (Where
		// Terminate's write lock holds the transition off - SQLite - Call is never created at all.)
		r.e.diags.Seams().Resume(diagnostics.CheckpointBeforeTransitionTx)
		claimed := false
		select {
		case <-entered:
			claimed = true
		case <-time.After(2 * time.Second):
		}
		r.e.diags.Seams().Resume(diagnostics.CheckpointTerminateAfterStepsLocked)
		assert.NoError(<-terminated)
		// Call was terminated by Terminate's second step UPDATE, so its spawn must roll back.
		abandoned := r.e.diags.Seams().Waiter(diagnostics.CheckpointSubgraphSpawnAbandoned)
		close(gate)
		if claimed {
			select {
			case <-abandoned:
			case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
				assert.True(false, "the spawn under a terminated flow was never abandoned")
			}
		}
		assert.Zero(countFlows(t, r.e, fk, "cvs/child"), "a spawn under a terminated flow must create no child")
		// Postgres and SQL Server always reach the race: nothing holds the transition off, so Call is created and
		// claimed while Terminate is frozen. Elsewhere the outcome depends on the locks (and on MySQL's isolation
		// level), and not claiming Call is legitimate.
		shardNum, _, _, _, _ := keys.ParseFlowKey(fk)
		sh, err := r.e.db.Shard(shardNum)
		assert.Must(assert.NoError(err))
		db := sh.DB()
		if driver := db.DriverName(); driver == "pgx" || driver == "mssql" {
			assert.True(claimed, "Call was not claimed in time, so the race was not exercised")
		}
		assertAllTerminated(t, r.e, fk)
	})
}

// TestRedeliverRewindVsTerminate_Deterministic pins the flow.Redeliver rewind's status='running' guard: a termination
// (terminateSubtree) that terminalizes the running step before the rewind must stop the rewind from reviving the terminated step to
// pending.
func TestRedeliverRewindVsTerminate_Deterministic(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	var aRuns int
	mux := hosts.NewMux()
	g := workflow.NewGraph("Solo")
	g.SetURL("A", "drc/a")
	g.AddTransition("A", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("drc/g", g)
	mux.HandleTask("drc/a", func(ctx context.Context, f *workflow.Flow) error {
		aRuns++
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(redeliveringHost{Mux: mux, redeliver: func(string, *workflow.Flow) (time.Duration, bool) { return 0, true }})
	assert.Must(assert.NoError(e.Startup(t.Context())))

	e.diags.Seams().Break(diagnostics.CheckpointBeforeRedeliverRewind)
	fk, err := e.Create(ctx, "drc/g", nil, nil)
	assert.NoError(err)
	assert.True(e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointBeforeRedeliverRewind, 10*time.Second), "engine never reached checkpoint diagnostics.CheckpointBeforeRedeliverRewind")

	assert.NoError(terminateTree(ctx, e, fk, "test"))

	// The flow is terminal already, so wait for A's dispatch itself to end before reading its row.
	dispatched := e.diags.Seams().Visits(diagnostics.CheckpointClaimedDispatchDone)
	e.diags.Seams().Resume(diagnostics.CheckpointBeforeRedeliverRewind)
	enginetest.AwaitVisitCount(t, e.diags.Seams(), dispatched+1, 10*time.Second, diagnostics.CheckpointClaimedDispatchDone)
	enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusTerminated, 10*time.Second)

	shardNum, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.NoError(err)
	sh, err := e.db.Shard(shardNum)
	assert.Must(assert.NoError(err))
	var stepStatus string
	var redeliveries int
	assert.NoError(sh.DB().QueryRowContext(ctx, "SELECT status, redeliveries FROM dwarf_steps WHERE flow_id=? AND task_name='A'", flowID).Scan(&stepStatus, &redeliveries))
	assert.Equal(workflow.StatusTerminated, stepStatus) // not revived to pending
	assert.Equal(0, redeliveries)                       // the rewind did not land
	assert.Equal(1, aRuns)                              // no re-dispatch
	enginetest.AssertInvariants(t, e)
}

// TestRetryRewindVsTerminate_Deterministic pins the flow.Retry rewind's status='running' guard: a termination
// (terminateSubtree) that terminalizes the running step before the rewind must stop the rewind from reviving the terminated
// (immutable) step to pending and from reaping the terminated tree's children. The checkpoint makes the
// Terminate-wins ordering deterministic.
func TestRetryRewindVsTerminate_Deterministic(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	var aRuns int
	mux := hosts.NewMux()
	g := workflow.NewGraph("Solo")
	g.SetURL("A", "rrc/a")
	g.AddTransition("A", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("rrc/g", g)
	mux.HandleTask("rrc/a", func(ctx context.Context, f *workflow.Flow) error {
		aRuns++
		f.Retry(0, 1.0, 0, time.Hour) // arm a retry so processStep reaches the rewind
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// Freeze A before its retry rewind.
	e.diags.Seams().Break(diagnostics.CheckpointBeforeRetryRewind)
	fk, err := e.Create(ctx, "rrc/g", nil, nil)
	assert.NoError(err)
	assert.True(e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointBeforeRetryRewind, 10*time.Second), "engine never reached checkpoint diagnostics.CheckpointBeforeRetryRewind")

	// Terminate wins: A's running step is flipped terminated under the terminate transaction.
	assert.NoError(terminateTree(ctx, e, fk, "test"))

	// Release A: the rewind's status='running' guard matches zero rows, so the terminated step is not revived. The
	// flow is terminal already, so wait for A's dispatch itself to end before reading its row.
	dispatched := e.diags.Seams().Visits(diagnostics.CheckpointClaimedDispatchDone)
	e.diags.Seams().Resume(diagnostics.CheckpointBeforeRetryRewind)
	enginetest.AwaitVisitCount(t, e.diags.Seams(), dispatched+1, 10*time.Second, diagnostics.CheckpointClaimedDispatchDone)
	enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusTerminated, 10*time.Second)

	shardNum, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.NoError(err)
	sh, err := e.db.Shard(shardNum)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	var stepStatus string
	var attempt int
	assert.NoError(db.QueryRowContext(ctx, "SELECT status, attempt FROM dwarf_steps WHERE flow_id=? AND task_name='A'", flowID).Scan(&stepStatus, &attempt))
	assert.Equal(workflow.StatusTerminated, stepStatus) // not revived to pending
	assert.Equal(0, attempt)                            // rewind did not bump the attempt
	assert.Equal(1, aRuns)                              // no re-dispatch
	enginetest.AssertInvariants(t, e)
}
