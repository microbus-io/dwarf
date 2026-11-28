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
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestCompleteFlow_TransientReviveErrorIsRetriedNotLost pins that a child's completion and its caller's revive land
// together: completeFlow revives the parked caller inside the transaction that completes the child, so a revive that
// fails rolls the completion back with it, and persist's retry lands both. Were the completion to commit alone, the
// caller would strand running+parkedSubgraph on a closed child until the wedge sweep, minutes later, with a wedge
// alarm.
//
// diagnostics.FaultCompleteSurgraphErr fails the FIRST revive with a non-contention error. The retry is held where it
// begins, and the child must still be running, its caller parked: the failed revive took the completion with it. The
// retry (fault consumed) then lands both, and the whole parent+child tree completes promptly - not after the wedge
// sweep.
func TestCompleteFlow_TransientReviveErrorIsRetriedNotLost(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	parent := workflow.NewGraph("Parent")
	parent.SetURL("Call", "csr/call")
	parent.AddTransition("Call", workflow.End)
	assert.NoError(parent.Validate())
	mux.HandleGraph("csr/parent", parent)
	child := workflow.NewGraph("Child")
	child.SetURL("X", "csr/x")
	child.AddTransition("X", workflow.End)
	assert.NoError(child.Validate())
	mux.HandleGraph("csr/child", child)

	var callRuns, xRuns atomic.Int32
	mux.HandleTask("csr/call", func(ctx context.Context, f *workflow.Flow) error {
		callRuns.Add(1)
		yield, err := f.Subgraph("csr/child", nil, nil)
		if yield || err != nil {
			return err
		}
		return nil // re-entry after the child completed and the caller was revived
	})
	mux.HandleTask("csr/x", func(ctx context.Context, f *workflow.Flow) error {
		xRuns.Add(1)
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	e.persistBackoff = shortPersistBackoff
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// The first revive, inside the child's completion, errors; persist retries the completion.
	e.diags.Seams().InjectN(diagnostics.FaultCompleteSurgraphErr, 1)
	seams := e.diags.Seams()
	hold := 10 * time.Second * enginetest.TimeoutScale()
	// Each breakpoint is released by a defer as well, which runs before Shutdown, so a failed assertion leaves no
	// worker held for Shutdown to wait on.
	seams.Break(diagnostics.CheckpointBeforeCompleteFlowWrite)
	defer seams.Resume(diagnostics.CheckpointBeforeCompleteFlowWrite)
	fk, err := e.Create(ctx, "csr/parent", nil, nil)
	assert.Must(assert.NoError(err))
	assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointBeforeCompleteFlowWrite, hold), "the child's completion never began"))
	shard, _, rootFlowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	sh, err := e.db.Shard(shard)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	var callerID, childFlowID int
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name='Call'", rootFlowID).Scan(&callerID)))
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT flow_id FROM dwarf_flows WHERE surgraph_step_id=?", callerID).Scan(&childFlowID)))

	// Hold the first attempt inside its transaction, just before the revive, while the retry's hold is armed again;
	// then let it run into the fault. The test makes no database call while the attempt is held there: on SQLite it
	// holds the database's write lock.
	seams.Break(diagnostics.CheckpointBeforeCallerRevive)
	defer seams.Resume(diagnostics.CheckpointBeforeCallerRevive)
	seams.Resume(diagnostics.CheckpointBeforeCompleteFlowWrite)
	assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointBeforeCallerRevive, hold), "the child's completion never reached the revive"))
	seams.Break(diagnostics.CheckpointBeforeCompleteFlowWrite)
	seams.Resume(diagnostics.CheckpointBeforeCallerRevive)
	assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointBeforeCompleteFlowWrite, hold), "the child's completion was never retried"))
	var childStatus, callerStatus string
	var parked int
	assert.NoError(db.QueryRowContext(ctx, "SELECT status FROM dwarf_flows WHERE flow_id=?", childFlowID).Scan(&childStatus))
	assert.Equal(workflow.StatusRunning, childStatus, "the child completed without its caller's revive")
	assert.NoError(db.QueryRowContext(ctx, "SELECT status, parked FROM dwarf_steps WHERE step_id=?", callerID).Scan(&callerStatus, &parked))
	assert.Equal(workflow.StatusRunning, callerStatus)
	assert.Equal(parkedSubgraph, parked)
	seams.Resume(diagnostics.CheckpointBeforeCompleteFlowWrite)

	// The retry lands the completion and the revive within a backoff, so the tree completes promptly. A completion
	// that committed without its revive would strand the parent running+parkedSubgraph until the wedge sweep - so
	// this wait would time out, which is the failure this test pins. A minute is far inside that, and wide enough
	// for a loaded server.
	enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusCompleted, time.Minute)

	assert.Equal(int32(1), xRuns.Load(), "the child task runs once; persist retries the WRITE, not the task")
	assert.Equal(int32(2), callRuns.Load(), "the caller parks, then re-enters exactly once after the revive lands")
	enginetest.AssertInvariants(t, e) // no strand: no closed flow left with a live parked caller
}
