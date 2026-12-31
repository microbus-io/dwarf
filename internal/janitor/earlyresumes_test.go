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

package janitor

import (
	"context"
	"slices"
	"testing"

	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// TestEarlyResumes_DeletesThoseOfClosedAndMissingFlows pins the job over a table larger than its batch: a pass deletes
// the rows of flows that are closed or gone, wherever they lie among those of open flows, and leaves the rest. A flow
// that closes behind the pass is the next one's.
func TestEarlyResumes_DeletesThoseOfClosedAndMissingFlows(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	r := newRig(t, 30)
	d := diagnostics.New()
	d.SetSeams(r.seams)
	j := New(r.shard, d)
	job := NewEarlyResumes()
	job.batchRows = 3
	j.AddJob(JobEarlyResumes, job)
	j.SetManual(true)
	j.Start(ctx)
	j.Resume()
	t.Cleanup(j.Stop)
	assert.Equal(earlyResumesIdle, job.idleWait())

	flow := func(status string) int {
		id, err := r.db.InsertReturnID(ctx, "flow_id", "INSERT INTO dwarf_flows (flow_token, workflow_url, workflow_name, graph, graph_hash, status, time_budget_ms)"+
			" VALUES ('t', 'u', 'W', ?, '', ?, 1000)", []byte("{}"), status)
		assert.MustNoError(err)
		return int(id)
	}
	open, waiting, closed, gone := flow(workflow.StatusRunning), flow(workflow.StatusInterrupted), flow(workflow.StatusFailed), 1_000_000
	store := func(flowID int, name string) {
		_, err := r.db.ExecContext(ctx, "INSERT INTO dwarf_early_resumes (flow_id, interrupt_name, resume_data, resume_data_bytes) VALUES (?, ?, ?, 2)", flowID, name, []byte("{}"))
		assert.MustNoError(err)
	}
	for _, name := range []string{"a", "b", "c", "d"} {
		store(open, name)
		store(waiting, name)
	}
	store(closed, "a")
	store(gone, "a")
	store(open, "e")
	store(gone, "b")
	left := func() (flows []int) {
		rows, err := r.db.QueryContext(ctx, "SELECT flow_id FROM dwarf_early_resumes")
		assert.MustNoError(err)
		defer rows.Close()
		for rows.Next() {
			var id int
			assert.MustNoError(rows.Scan(&id))
			flows = append(flows, id)
		}
		slices.Sort(flows)
		return flows
	}
	assert.True(j.round(ctx, j.jobs[0]))
	assert.Equal([]int{open, open, open, open, open, waiting, waiting, waiting, waiting}, left())
	assert.False(j.round(ctx, j.jobs[0]), "nothing left to delete")

	_, err := r.db.ExecContext(ctx, "UPDATE dwarf_flows SET status='"+workflow.StatusCompleted+"' WHERE flow_id=?", open)
	assert.MustNoError(err)
	assert.True(j.round(ctx, j.jobs[0]))
	assert.Equal([]int{waiting, waiting, waiting, waiting}, left())
}

// TestEarlyResumes_AFailedPassIsReported pins a pass whose second batch fails: it is reported as the job's failure, and
// is progress for the rows that its first batch deleted. A pass that fails before it deletes anything is none, and a
// stop is not reported.
func TestEarlyResumes_AFailedPassIsReported(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	r := newRig(t, 30)
	d := diagnostics.New()
	d.SetSeams(r.seams)
	j := New(r.shard, d)
	job := NewEarlyResumes()
	job.batchRows = 1
	job.attach(j, "")
	for _, name := range []string{"a", "b"} {
		_, err := r.db.ExecContext(ctx, "INSERT INTO dwarf_early_resumes (flow_id, interrupt_name, resume_data, resume_data_bytes) VALUES (1000000, ?, ?, 2)", name, []byte("{}"))
		assert.MustNoError(err)
	}
	batches, failAt := 0, 2
	batch := func(ctx context.Context, fn func(ctx context.Context, h handle) error) error {
		batches++
		if batches == failAt {
			return errors.New("refused")
		}
		return fn(ctx, r.db)
	}
	assert.True(job.round(ctx, batch), "the first batch deleted a row")
	assert.Equal(1, r.seams.Visits(diagnostics.CheckpointJanitorFailed))
	batches, failAt = 0, 1
	assert.False(job.round(ctx, batch))
	assert.Equal(2, r.seams.Visits(diagnostics.CheckpointJanitorFailed))
	stop()
	batches = 0
	assert.False(job.round(ctx, batch))
	assert.Equal(2, r.seams.Visits(diagnostics.CheckpointJanitorFailed), "a stop is not reported")
}
