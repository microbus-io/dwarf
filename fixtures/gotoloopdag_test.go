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
	"sort"
	"testing"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/accessors"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestFanIn_GotoLoopBranchKeepsInteriorDAGEdges pins the execution DAG for a fan-out branch that LOOPS through
// its exit task via flow.Goto before reaching the fan-in. Only the iteration that actually arrives is a
// branch exit. Earlier iterations keep their direct edges to the next Work step.
func TestFanIn_GotoLoopBranchKeepsInteriorDAGEdges(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	mux := hosts.NewMux()
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.Must(assert.NoError(eng.Startup(t.Context())))

	graph := workflow.NewGraph("GotoLoopDAG")
	graph.SetURL("Split", "gotoloopdag.verify:900/split")
	graph.SetURL("Work", "gotoloopdag.verify:900/work")
	graph.SetURL("Join", "gotoloopdag.verify:900/join")
	graph.SetFanIn("Join")
	graph.SetReducer("done", workflow.ReducerAppend)
	graph.AddTransitionForEach("Split", "Work", "items", "item")
	graph.AddTransitionGoto("Work", "Work")
	graph.AddTransitionChain("Work", "Join", workflow.End)
	assert.NoError(graph.Validate())
	mux.HandleGraph("gotoloopdag.verify:900/loop", graph)

	mux.HandleTask("gotoloopdag.verify:900/split", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("gotoloopdag.verify:900/work", func(ctx context.Context, f *workflow.Flow) error {
		n := f.GetInt("iter")
		limit := 0
		if f.GetString("item") == "b" {
			limit = 2 // branch "b" loops twice; branch "a" not at all
		}
		if n < limit {
			f.SetInt("iter", n+1)
			f.Goto("Work")
			return nil
		}
		f.Set("done", []string{f.GetString("item")})
		return nil
	})
	mux.HandleTask("gotoloopdag.verify:900/join", func(ctx context.Context, f *workflow.Flow) error { return nil })

	flowKey, outcome, err := eng.Run(ctx, "gotoloopdag.verify:900/loop", map[string]any{"items": []string{"a", "b"}}, nil)
	assert.NoError(err)
	assert.Equal(workflow.StatusCompleted, outcome.Status)

	// Both branches converge exactly once at the fan-in, in input-array order (append reducer).
	var done []string
	for _, v := range stateVal(outcome.State, "done").([]any) {
		done = append(done, v.(string))
	}
	sort.Strings(done)
	assert.Equal([]string{"a", "b"}, done)

	shard, _ := parseFlowShard(flowKey)
	sh, err := accessors.DB(eng).Shard(shard)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	var joinStepID, spawnID, spawnJoinID int
	assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE task_name='Join'").Scan(&joinStepID))
	assert.NoError(db.QueryRowContext(ctx,
		"SELECT step_id, fan_in_step_id FROM dwarf_steps WHERE task_name='Split'").Scan(&spawnID, &spawnJoinID))
	assert.Equal(joinStepID, spawnJoinID)
	assert.Equal(2, enginetest.CountRows(t, eng, shard, "SELECT COUNT(*) FROM dwarf_steps WHERE task_name='Work' AND successor_id=0 AND branch_exit=1 AND lineage_id=?", spawnID))
	assert.Equal(2, enginetest.CountRows(t, eng, shard, "SELECT COUNT(*) FROM dwarf_steps WHERE task_name='Work' AND successor_id>0 AND successor_id<>? AND branch_exit=0", joinStepID))

	history, err := eng.History(ctx, flowKey)
	assert.Must(assert.NoError(err))
	var joinKey string
	for _, step := range history {
		if step.TaskName == "Join" {
			joinKey = step.StepKey
		}
	}
	assert.Must(assert.NotEqual("", joinKey))
	exits := 0
	for _, step := range history {
		if step.TaskName == "Work" && step.SuccessorKey == joinKey {
			exits++
			detail, err := eng.Step(ctx, step.StepKey)
			assert.Must(assert.NoError(err))
			assert.Equal(joinKey, detail.SuccessorKey)
			assert.Equal(joinKey, detail.NextKey)
		}
	}
	assert.Equal(2, exits)
}

// parseFlowShard parses the leading shard number from a "{shard}-{hour}-{id}-{token}" key.
func parseFlowShard(flowKey string) (int, bool) {
	n := 0
	for i := 0; i < len(flowKey); i++ {
		c := flowKey[i]
		if c == '-' {
			return n, i > 0
		}
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
	}
	return 0, false
}
