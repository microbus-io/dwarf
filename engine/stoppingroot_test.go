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
	"net/http"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// stopMux serves a parent whose one task calls a child that waits on a human: started, the tree rests interrupted,
// open at both levels.
func stopMux() *hosts.Mux {
	mux := hosts.NewMux()
	parent := workflow.NewGraph("Parent")
	parent.SetURL("Call", "stop/call")
	parent.AddTransition("Call", workflow.End)
	mux.HandleGraph("stop/parent", parent)
	child := workflow.NewGraph("Child")
	child.SetURL("Ask", "stop/ask")
	child.AddTransition("Ask", workflow.End)
	mux.HandleGraph("stop/child", child)
	mux.HandleTask("stop/call", func(ctx context.Context, f *workflow.Flow) error {
		var out map[string]any
		yield, err := f.Subgraph("stop/child", nil, &out)
		if yield || err != nil {
			return err
		}
		return f.Set("answer", out["answer"])
	})
	mux.HandleTask("stop/ask", func(ctx context.Context, f *workflow.Flow) error {
		var answer map[string]any
		yield, err := f.Interrupt(map[string]any{"q": "go on?"}, &answer)
		if yield || err != nil {
			return err
		}
		return f.Set("answer", answer["a"])
	})
	return mux
}

// TestStoppingRoot_IsReadableAndNotDeleted pins the reading of a root's unpark_after_ms with its stop bits: on an open
// root asked to stop, a due unpark_after_ms is the janitor's work on the tree, not a deletion stamp, so every read by
// key and the lists still show the tree, the deletion jobs leave it, and the invariant checker holds it to a live
// tree's rules. With the bits cleared, the same value is a stamp: the tree is hidden and deleted.
func TestStoppingRoot_IsReadableAndNotDeleted(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	e := archiveEngine(t, stopMux(), 30)
	rootKey, err := e.Create(ctx, "stop/parent", nil, nil)
	assert.Must(assert.NoError(err))
	enginetest.AwaitFlowStatus(t, e, rootKey, workflow.StatusInterrupted, time.Minute)
	hist, err := e.History(ctx, rootKey)
	assert.Must(assert.NoError(err))
	var childKey, childStep string
	for _, s := range hist {
		if s.SubgraphKey != "" {
			childKey = s.SubgraphKey
			for _, c := range s.SubHistory {
				childStep = c.StepKey
			}
		}
	}
	assert.Must(assert.True(childKey != "" && childStep != "", "the parent called its child"))
	_, _, rootID, _, err := keys.ParseFlowKey(rootKey)
	assert.Must(assert.NoError(err))
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	tree := func() int {
		return enginetest.CountRows(t, e, 1, "SELECT COUNT(*) FROM dwarf_flows WHERE root_flow_id=?", rootID)
	}
	assert.Must(assert.Equal(2, tree()))

	// A stop asked of the root, its work due a minute ago: a cancel's bit. Every job but the stops job is drained - its
	// walk would end the work it is due for - so the tree stays as it is for the reads and the deletion jobs.
	_, err = db.ExecContext(ctx, "UPDATE dwarf_flows SET parked=2, unpark_after_ms=1, updated_at=DATE_ADD_MILLIS(NOW_UTC(), -60000) WHERE flow_id=?", rootID)
	assert.Must(assert.NoError(err))
	drainAllButStops(ctx, e)
	assert.Equal(2, tree(), "the deletion jobs left the stopping tree")
	for _, fk := range []string{rootKey, childKey} {
		_, err = e.Snapshot(ctx, fk)
		assert.NoError(err, "Snapshot")
		_, err = e.Summary(ctx, fk)
		assert.NoError(err, "Summary")
		_, err = e.History(ctx, fk)
		assert.NoError(err, "History")
		_, _, err = e.Fingerprint(ctx, fk)
		assert.NoError(err, "Fingerprint")
	}
	_, err = e.Step(ctx, childStep)
	assert.NoError(err, "Step")
	open, err := e.ListOpen(ctx, workflow.Query{Limit: 10, IncludeSubgraphs: true})
	assert.NoError(err)
	assert.Len(open, 2, "ListOpen lists the stopping tree")
	enginetest.AssertInvariants(t, e)

	// The bits cleared: the same unpark_after_ms is a deletion stamp, due.
	_, err = db.ExecContext(ctx, "UPDATE dwarf_flows SET parked=0 WHERE flow_id=?", rootID)
	assert.Must(assert.NoError(err))
	_, err = e.Summary(ctx, rootKey)
	assert.Equal(http.StatusNotFound, errors.StatusCode(err), "a stamped root is hidden")
	open, err = e.ListOpen(ctx, workflow.Query{Limit: 10, IncludeSubgraphs: true})
	assert.NoError(err)
	assert.Len(open, 0, "a stamped tree is not listed")
	drainAllButStops(ctx, e)
	assert.Equal(0, tree(), "a stamped tree is deleted")
}

// drainAllButStops drains every janitor job but the stops job.
func drainAllButStops(ctx context.Context, e *Engine) {
	e.drainJanitorKinds(ctx, janitor.JobArchiveRetention, janitor.JobFastArchiving, janitor.JobSweepArchiving,
		janitor.JobLargeArchiving, janitor.JobFastDeletion, janitor.JobSweepDeletion, janitor.JobLiveRetention,
		janitor.JobArchiveDeletionSweep, janitor.JobLeaseRecovery, janitor.JobOrphanRepair, janitor.JobWedgeSweep)
}
