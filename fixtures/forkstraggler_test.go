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
	"testing"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/accessors"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestForkStraggler_OffTheChainIsNotCopied pins that a non-terminal step a closed flow still holds - a straggler that
// had not settled when the origin terminalized - is not carried into a fork made outside its cohort: the fork copies
// the chain step alone. The state is a race the cohort accounting normally prevents, so it is injected directly: run
// a single-task flow to completion, insert a running straggler on the flow's root branch, then fork at A.
func TestForkStraggler_OffTheChainIsNotCopied(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	g := workflow.NewGraph("SL")
	g.SetURL("A", "sl/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph("sl/g", g)
	mux.HandleTask("sl/a", func(ctx context.Context, f *workflow.Flow) error { return nil })
	// B is only ever the injected straggler; it must never be dispatched (Fork terminates its clone). Register
	// a no-op so an accidental dispatch would not fail the fork step instead of surfacing the real defect.
	mux.HandleTask("sl/b", func(ctx context.Context, f *workflow.Flow) error { return nil })

	e := engine.NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	fk, _, err := e.Run(ctx, "sl/g", nil, nil)
	if !assert.NoError(err) {
		return
	}
	shardNum, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.NoError(err)
	sh, err := accessors.DB(e).Shard(shardNum)
	assert.Must(assert.NoError(err))
	db := sh.DB()

	// The completed entry step A is the fork point.
	var aStepID, aStepHour int
	var aStepToken string
	err = db.QueryRowContext(ctx, "SELECT step_id, flow_created_hour, step_token FROM dwarf_steps WHERE flow_id=? AND task_name='A'", flowID).Scan(&aStepID, &aStepHour, &aStepToken)
	if !assert.NoError(err) {
		return
	}

	// Inject a running straggler off A's path (predecessor_id defaults to 0, so it is not a descendant of A
	// and is kept by the fork). Its lease is already expired, so copied verbatim into the running fork lease
	// recovery would reset it to pending and re-dispatch task B.
	_, err = db.ExecContext(ctx,
		"INSERT INTO dwarf_steps (flow_id, step_depth, step_token, task_name, task_url, status, time_budget_ms, flow_created_hour, lease_expires) VALUES (?, ?, ?, ?, ?, ?, ?, ?, DATE_ADD_MILLIS(NOW_UTC(), -60000))",
		flowID, 1, "btok", "B", "sl/b", workflow.StatusRunning, 1000, aStepHour,
	)
	if !assert.NoError(err) {
		return
	}

	// Fork at A. The fork re-runs A -> END and completes; the straggler must not be resurrected.
	forkKey, err := e.Fork(ctx, keys.NewStepKey(shardNum, aStepHour, flowID, aStepID, aStepToken), nil)
	if !assert.NoError(err) {
		return
	}
	out, err := e.Await(ctx, forkKey)
	assert.NoError(err)
	if assert.NotNil(out) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}

	// A is on the flow's root branch, so the fork copies it alone: the straggler is left in the source.
	_, _, forkFlowID, _, err := keys.ParseFlowKey(forkKey)
	assert.NoError(err)
	var bRows int
	assert.NoError(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND task_name='B'", forkFlowID).Scan(&bRows))
	assert.Zero(bRows)
}
