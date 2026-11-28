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

package fixtures

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/accessors"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestReviveVsTerminate_Overlapping pins the deadlock a child's completion and a Terminate of its tree meet, and that
// it settles whichever transaction the database ends. The completion locks the child's flow row, then revives the
// parked caller's step; Terminate locks every live step of the tree, the parked caller's among them, then the flow
// rows. Each arm holds the two until each waits on the other, one arm with the completion waiting first and the other
// with Terminate waiting first, and requires that the database saw a deadlock. PostgreSQL does not promise which of
// the two it ends, and Transact retries that one:
//
//   - the completion ended: its retry finds the child terminated, and the caller stays terminated.
//   - Terminate ended: the completion commits, and Terminate's retry terminates the revived caller and leaves the
//     completed child's outcome as it is.
//
// PostgreSQL only, for its row locks.
func TestReviveVsTerminate_Overlapping(t *testing.T) {
	t.Parallel()
	t.Run("completion_waits_first", func(t *testing.T) {
		t.Parallel()
		overlapReviveAndTerminate(t, false)
	})
	t.Run("terminate_waits_first", func(t *testing.T) {
		t.Parallel()
		overlapReviveAndTerminate(t, true)
	})
}

// overlapReviveAndTerminate runs one arm of TestReviveVsTerminate_Overlapping: terminateFirst says whether Terminate
// waits on the child's flow row before the completion waits on the caller's step, or after.
func overlapReviveAndTerminate(t *testing.T, terminateFirst bool) {
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	parent := workflow.NewGraph("Parent")
	parent.SetURL("Call", "rvo/call")
	parent.AddTransition("Call", workflow.End)
	mux.HandleGraph("rvo/parent", parent)
	child := workflow.NewGraph("Child")
	child.SetURL("X", "rvo/x")
	child.AddTransition("X", workflow.End)
	mux.HandleGraph("rvo/child", child)
	callBlock := make(chan struct{})
	mux.HandleTask("rvo/call", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("rvo/child", nil, nil)
		if yield || err != nil {
			return err
		}
		// Revived: hold the caller running, so a completion that wins leaves it for Terminate's retry rather than
		// completing the root first.
		select {
		case <-callBlock:
		case <-ctx.Done():
		}
		return nil
	})
	mux.HandleTask("rvo/x", func(ctx context.Context, f *workflow.Flow) error {
		f.SetString("x", "ran")
		return nil
	})

	e := engine.NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	defer close(callBlock) // ahead of Shutdown, which waits for a worker held in the task
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	sh, err := accessors.DB(e).Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	if db.DriverName() != "pgx" {
		t.Skip("the overlap is held on PostgreSQL's row locks")
	}
	seams := accessors.Seams(e)
	hold := 10 * time.Second * enginetest.TimeoutScale()
	deadlocks := func() (n int64) {
		assert.NoError(db.QueryRowContext(ctx, "SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()").Scan(&n))
		return n
	}
	waitingOn := func(statement string) func() bool {
		return func() bool {
			var waiting int
			assert.NoError(db.QueryRowContext(ctx,
				"SELECT COUNT(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND query LIKE ?", statement,
			).Scan(&waiting))
			return waiting == 1
		}
	}
	deadlocksBefore := deadlocks()

	// The child's step is completed, and its flow's completion is about to begin. Each breakpoint is released by a
	// defer as well, which runs before Shutdown, so a failed assertion leaves no worker held for Shutdown to wait on.
	seams.Break(diagnostics.CheckpointBeforeCompleteFlowWrite)
	defer seams.Resume(diagnostics.CheckpointBeforeCompleteFlowWrite)
	fk, err := e.Create(ctx, "rvo/parent", nil, nil)
	assert.Must(assert.NoError(err))
	assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointBeforeCompleteFlowWrite, hold), "the child's completion never began"))
	shard, _, rootFlowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	var callerID, childFlowID, xID int
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name='Call'", rootFlowID).Scan(&callerID)))
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT flow_id FROM dwarf_flows WHERE surgraph_step_id=?", callerID).Scan(&childFlowID)))
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name='X'", childFlowID).Scan(&xID)))

	// Terminate locks the tree's live steps, the parked caller's among them, and holds before the flow rows.
	seams.Break(diagnostics.CheckpointTerminateAfterStepsLocked)
	defer seams.Resume(diagnostics.CheckpointTerminateAfterStepsLocked)
	terminated := make(chan error, 1)
	go func() { terminated <- e.Terminate(ctx, fk, "overlap") }()
	assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointTerminateAfterStepsLocked, hold), "Terminate never locked the tree's steps"))

	if terminateFirst {
		// The completion locks the child's flow row and holds before the revive; Terminate waits on that row; then the
		// revive waits on the caller's.
		seams.Break(diagnostics.CheckpointBeforeCallerRevive)
		defer seams.Resume(diagnostics.CheckpointBeforeCallerRevive)
		seams.Resume(diagnostics.CheckpointBeforeCompleteFlowWrite)
		assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointBeforeCallerRevive, hold), "the completion never reached the revive"))
		seams.Resume(diagnostics.CheckpointTerminateAfterStepsLocked)
		assert.Must(assert.True(enginetest.WaitUntil(t, 10*time.Second, waitingOn("%dwarf_flows%FOR NO KEY UPDATE%")),
			"Terminate never waited on the child's flow row"))
		seams.Resume(diagnostics.CheckpointBeforeCallerRevive)
	} else {
		// The completion locks the child's flow row and waits on the caller's; then Terminate goes for the child's.
		seams.Resume(diagnostics.CheckpointBeforeCompleteFlowWrite)
		assert.Must(assert.True(enginetest.WaitUntil(t, 10*time.Second, waitingOn("%parked_child_flow_id=0%")),
			"the completion never waited on the caller's row"))
		seams.Resume(diagnostics.CheckpointTerminateAfterStepsLocked)
	}
	select {
	case err := <-terminated:
		assert.NoError(err)
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("Terminate never returned")
	}
	enginetest.AwaitVisitCount(t, seams, 1, 30*time.Second,
		diagnostics.Join(diagnostics.CheckpointClaimedDispatchDone, strconv.Itoa(shard), strconv.Itoa(xID)))
	// A session reports its deadlock to the statistics once it goes idle, so the count can lag the retry.
	assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool { return deadlocks() > deadlocksBefore }),
		"the two never deadlocked")

	// A caller revived after its Terminate would be a pending step, which two cycles of the dispatcher would find.
	enginetest.AwaitShardCycles(t, e, 2)
	assert.Equal(workflow.StatusTerminated, enginetest.FlowStatus(t, e, fk))
	var callStatus, childStatus string
	assert.NoError(db.QueryRowContext(ctx, "SELECT status FROM dwarf_steps WHERE step_id=?", callerID).Scan(&callStatus))
	assert.Equal(workflow.StatusTerminated, callStatus)
	var finalState []byte
	assert.NoError(db.QueryRowContext(ctx, "SELECT status, final_state FROM dwarf_flows WHERE flow_id=?", childFlowID).Scan(&childStatus, &finalState))
	switch childStatus {
	case workflow.StatusCompleted:
		t.Log("Terminate was ended: the child completed and the caller was revived, then terminated")
		assert.Contains(string(finalState), `"ran"`, "the completed child lost its outcome")
	case workflow.StatusTerminated:
		t.Log("the completion was ended: the child was terminated and the completion's retry found it closed")
	default:
		t.Errorf("the child is %s", childStatus)
	}
	enginetest.AssertInvariants(t, e)
}
