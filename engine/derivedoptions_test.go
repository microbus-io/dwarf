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
	"encoding/json/jsontext"
	"encoding/json/v2"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// countingHost counts the graphs the engine loads, by URL.
type countingHost struct {
	*hosts.Mux
	mu     sync.Mutex
	loaded map[string]int
}

func (h *countingHost) LoadGraph(ctx context.Context, workflowURL string) (*workflow.Graph, error) {
	h.mu.Lock()
	h.loaded[workflowURL]++
	h.mu.Unlock()
	return h.Mux.LoadGraph(ctx, workflowURL)
}

// derivedOptionsSource starts an engine and completes a flow on it whose task runs a subgraph with a fan-out, and returns
// the flow's key and the key of a branch's step: a fork of it copies the flow above, the fan-out's spawn and the other
// branch. The flow's policy is all its own: no value is an engine default. An archived source has left the live tables.
func derivedOptionsSource(t *testing.T, archived bool) (e *Engine, host *countingHost, flowKey string, branchStepKey string) {
	t.Helper()
	assert := testarossa.For(t)
	ctx := context.Background()

	host = &countingHost{Mux: hosts.NewMux(), loaded: map[string]int{}}
	parent := workflow.NewGraph("Parent")
	parent.SetURL("Call", "dopt/call")
	parent.AddTransition("Call", workflow.End)
	host.HandleGraph("dopt/parent", parent)
	child := workflow.NewGraph("Child")
	for _, name := range []string{"Split", "Left", "Right", "Join"} {
		child.SetURL(name, "dopt/noop")
	}
	child.AddTransition("Split", "Left")
	child.AddTransition("Split", "Right")
	child.AddTransition("Left", "Join")
	child.AddTransition("Right", "Join")
	child.SetFanIn("Join")
	child.AddTransition("Join", workflow.End)
	host.HandleGraph("dopt/child", child)
	host.HandleTask("dopt/call", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Subgraph("dopt/child", nil, nil)
		return err
	})
	host.HandleTask("dopt/noop", func(ctx context.Context, f *workflow.Flow) error { return nil })

	e = NewEngineUnderTest(t.Name())
	t.Cleanup(func() { e.Shutdown(ctx) })
	assert.NoError(e.SetHost(host))
	e.archiveGrace = 0
	assert.MustNoError(e.Startup(t.Context()))

	flowKey, outcome, err := e.Run(ctx, "dopt/parent", nil, &workflow.FlowOptions{
		Priority: 2, FairnessKey: "source", FairnessWeight: 7, TimeBudget: time.Minute,
		Baggage: map[string]any{"actor": "source"},
	})
	assert.MustNoError(err)
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	steps, err := e.History(ctx, flowKey)
	assert.MustNoError(err)
	for _, step := range steps[0].SubHistory {
		if step.TaskName == "Left" {
			branchStepKey = step.StepKey
		}
	}
	if branchStepKey == "" {
		t.Fatalf("no step of the branch in %+v", steps)
	}
	if archived {
		e.drainJanitors(ctx)
		_, _, rootID, _, err := keys.ParseFlowKey(flowKey)
		assert.MustNoError(err)
		flows, _ := treeCount(t, e, "dwarf_flows", "dwarf_steps", rootID)
		if flows != 0 {
			t.Fatalf("the source still has %d flows in the live tables", flows)
		}
	}
	return e, host, flowKey, branchStepKey
}

// TestDerivedOptions_OverrideWhatTheySet pins that Continue and Fork keep the source's policy but for the options that
// are set, on every flow and every step of the new tree: the subgraph a continued flow spawns, and the callers and the
// fan-out that a fork of a branch inside a subgraph copies. The source may be live or archived, and its graph is not
// loaded again.
func TestDerivedOptions_OverrideWhatTheySet(t *testing.T) {
	t.Parallel()
	for name, archived := range map[string]bool{"live": false, "archived": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testDerivedOptionsOverride(t, archived)
		})
	}
}

func testDerivedOptionsOverride(t *testing.T, archived bool) {
	e, host, sourceKey, branchStepKey := derivedOptionsSource(t, archived)
	ctx := context.Background()
	t.Cleanup(func() { // after the parallel cases
		host.mu.Lock()
		defer host.mu.Unlock()
		testarossa.For(t).Equal(1, host.loaded["dopt/parent"], "loaded for the source alone")
	})

	type policy struct {
		priority int
		key      string
		weight   int
		budgetMs int
		baggage  string
	}
	source := policy{priority: 2, key: "source", weight: 7, budgetMs: 60_000, baggage: `{"actor":"source"}`}
	with := func(change func(p *policy)) policy {
		p := source
		change(&p)
		return p
	}
	cases := []struct {
		name string
		opts *workflow.FlowOptions
		want policy
	}{
		{"nil_options", nil, source},
		{"no_option_set", &workflow.FlowOptions{}, source},
		{"priority", &workflow.FlowOptions{Priority: 4}, with(func(p *policy) { p.priority = 4 })},
		{"time_budget", &workflow.FlowOptions{TimeBudget: 90 * time.Second}, with(func(p *policy) { p.budgetMs = 90_000 })},
		{"weight", &workflow.FlowOptions{FairnessWeight: 9}, with(func(p *policy) { p.weight = 9 })},
		// The source's weight is its own key's, so another key does not take it.
		{"another_key", &workflow.FlowOptions{FairnessKey: "other"}, with(func(p *policy) { p.key, p.weight = "other", defaultFairnessWeight })},
		{"another_key_and_weight", &workflow.FlowOptions{FairnessKey: "other", FairnessWeight: 9}, with(func(p *policy) { p.key, p.weight = "other", 9 })},
		{"the_same_key", &workflow.FlowOptions{FairnessKey: "source"}, source},
		{"baggage", &workflow.FlowOptions{Baggage: map[string]any{"role": "new"}}, with(func(p *policy) { p.baggage = `{"role":"new"}` })},
		{"empty_baggage_clears", &workflow.FlowOptions{Baggage: map[string]any{}}, with(func(p *policy) { p.baggage = `{}` })},
		{"nil_map_clears", &workflow.FlowOptions{Baggage: map[string]any(nil)}, with(func(p *policy) { p.baggage = `{}` })},
		{"nil_pointer_clears", &workflow.FlowOptions{Baggage: (*policy)(nil)}, with(func(p *policy) { p.baggage = `{}` })},
	}
	ops := map[string]func(opts *workflow.FlowOptions) (string, error){
		"continue": func(opts *workflow.FlowOptions) (string, error) { return e.Continue(ctx, sourceKey, nil, opts) },
		"fork":     func(opts *workflow.FlowOptions) (string, error) { return e.Fork(ctx, branchStepKey, nil, opts) },
	}
	for opName, op := range ops {
		for _, tc := range cases {
			t.Run(opName+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				assert := testarossa.For(t)
				newKey, err := op(tc.opts)
				assert.MustNoError(err)
				outcome, err := e.Await(ctx, newKey)
				assert.MustNoError(err)
				assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)

				shard, _, rootID, _, err := keys.ParseFlowKey(newKey)
				assert.MustNoError(err)
				sh, err := e.db.Shard(shard)
				assert.MustNoError(err)
				rows, err := sh.DB().QueryContext(ctx,
					"SELECT f.priority, f.fairness_key, f.fairness_weight, f.time_budget_ms, f.baggage,"+
						" s.priority, s.fairness_key, s.fairness_weight, s.time_budget_ms, f.delete_on_completion"+
						" FROM dwarf_flows f JOIN dwarf_steps s ON s.flow_id=f.flow_id WHERE f.root_flow_id=?", rootID)
				assert.MustNoError(err)
				defer rows.Close()
				n := 0
				for rows.Next() {
					var flow, step policy
					var baggage []byte
					var deleteOnCompletion int
					assert.MustNoError(rows.Scan(&flow.priority, &flow.key, &flow.weight, &flow.budgetMs, &baggage,
						&step.priority, &step.key, &step.weight, &step.budgetMs, &deleteOnCompletion))
					// As a dispatch reads it: no baggage is stored as {} or as null.
					read, err := workflow.NewState(baggage)
					assert.MustNoError(err)
					canonical, err := json.Marshal(read)
					assert.MustNoError(err)
					flow.baggage = string(canonical)
					step.baggage = flow.baggage // a step carries none
					assert.Equal(tc.want, flow)
					assert.Equal(tc.want, step)
					assert.Equal(0, deleteOnCompletion)
					n++
				}
				assert.NoError(rows.Err())
				assert.Equal(5, n, "the caller's step, and the subgraph's spawn, branches and fan-in")
			})
		}
	}
}

// TestDerivedOptions_DeleteOnCompletion pins that a continued or forked flow is deleted on completion when its own
// options ask for it.
func TestDerivedOptions_DeleteOnCompletion(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	e, _, sourceKey, branchStepKey := derivedOptionsSource(t, false)
	ctx := context.Background()

	opts := &workflow.FlowOptions{DeleteOnCompletion: true}
	continued, err := e.Continue(ctx, sourceKey, nil, opts)
	assert.MustNoError(err)
	forked, err := e.Fork(ctx, branchStepKey, nil, opts)
	assert.MustNoError(err)
	for _, key := range []string{continued, forked} {
		outcome, err := e.Await(ctx, key)
		assert.MustNoError(err)
		assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
		_, err = e.History(ctx, key)
		assert.Equal(http.StatusNotFound, errors.StatusCode(err), "scheduled for deletion once completed")
	}
}

// TestDerivedOptions_DeleteOnCompletionIsNotInherited pins that a fork of a DeleteOnCompletion flow is kept, unless its
// own options ask for its deletion. Only a fork can have such a source: one that completed is deleted, and Continue
// takes no other.
func TestDerivedOptions_DeleteOnCompletionIsNotInherited(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Fails")
	g.SetURL("Work", "dopt/work")
	g.AddTransition("Work", workflow.End)
	mux.HandleGraph("dopt/fails", g)
	mux.HandleTask("dopt/work", func(ctx context.Context, f *workflow.Flow) error {
		if !f.GetBool("ok") {
			return errors.New("not ok")
		}
		return nil
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	assert.NoError(e.SetHost(mux))
	assert.MustNoError(e.Startup(t.Context()))

	sourceKey, outcome, err := e.Run(ctx, "dopt/fails", nil, &workflow.FlowOptions{DeleteOnCompletion: true})
	assert.MustNoError(err)
	assert.Equal(workflow.StatusFailed, outcome.Status)
	steps, err := e.History(ctx, sourceKey)
	assert.MustNoError(err)
	forked, err := e.Fork(ctx, steps[0].StepKey, map[string]any{"ok": true}, &workflow.FlowOptions{Priority: 1})
	assert.MustNoError(err)
	outcome, err = e.Await(ctx, forked)
	assert.MustNoError(err)
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	_, err = e.History(ctx, forked)
	assert.NoError(err, "the fork is not scheduled for deletion")
}

// TestDerivedOptions_UnreadableInheritedBaggageIsNotDropped pins that a flow that inherits baggage no task can read fails
// before its task runs, rather than running with none, and that baggage of its own replaces it.
func TestDerivedOptions_UnreadableInheritedBaggageIsNotDropped(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	var runs atomic.Int32
	mux := hosts.NewMux()
	g := workflow.NewGraph("Solo")
	g.SetURL("A", "dopt/counted")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph("dopt/solo", g)
	mux.HandleTask("dopt/counted", func(ctx context.Context, f *workflow.Flow) error {
		runs.Add(1)
		return nil
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	assert.NoError(e.SetHost(mux))
	assert.MustNoError(e.Startup(t.Context()))

	sourceKey, _, err := e.Run(ctx, "dopt/solo", nil, nil)
	assert.MustNoError(err)
	steps, err := e.History(ctx, sourceKey)
	assert.MustNoError(err)
	shard, _, flowID, _, err := keys.ParseFlowKey(sourceKey)
	assert.MustNoError(err)
	sh, err := e.db.Shard(shard)
	assert.MustNoError(err)
	_, err = sh.DB().ExecContext(ctx, "UPDATE dwarf_flows SET baggage=? WHERE flow_id=?", []byte(`["admin"]`), flowID)
	assert.MustNoError(err)

	for name, op := range map[string]func(opts *workflow.FlowOptions) (string, error){
		"continue": func(opts *workflow.FlowOptions) (string, error) { return e.Continue(ctx, sourceKey, nil, opts) },
		"fork":     func(opts *workflow.FlowOptions) (string, error) { return e.Fork(ctx, steps[0].StepKey, nil, opts) },
	} {
		runs.Store(0)
		key, err := op(nil)
		assert.MustNoError(err, name)
		outcome, err := e.Await(ctx, key)
		assert.MustNoError(err, name)
		assert.Equal(workflow.StatusFailed, outcome.Status, name)
		assert.Contains(outcome.Error, "unreadable baggage", name)
		assert.Equal(int32(0), runs.Load(), name)

		key, err = op(&workflow.FlowOptions{Baggage: map[string]any{}})
		assert.MustNoError(err, name)
		outcome, err = e.Await(ctx, key)
		assert.MustNoError(err, name)
		assert.Equal(workflow.StatusCompleted, outcome.Status, "%s: %s", name, outcome.Error)
		assert.Equal(int32(1), runs.Load(), name)
	}
}

// TestDerivedOptions_Refused pins that Continue and Fork refuse the options Create refuses, and make no flow.
func TestDerivedOptions_Refused(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	e, _, sourceKey, branchStepKey := derivedOptionsSource(t, false)
	ctx := context.Background()

	sh, err := e.db.Shard(1)
	assert.MustNoError(err)
	countFlows := func() (n int) {
		assert.NoError(sh.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM dwarf_flows").Scan(&n))
		return n
	}
	before := countFlows()
	for name, opts := range map[string]*workflow.FlowOptions{
		"negative priority":         {Priority: -1},
		"priority over the maximum": {Priority: e.maxPriority + 1},
		"negative weight":           {FairnessWeight: -1},
		"weight over the maximum":   {FairnessWeight: maxFairnessWeight + 1},
		"fairness key":              {FairnessKey: "tenant 42"},
		"long fairness key":         {FairnessKey: strings.Repeat("k", maxFairnessKeyLen+1)},
		"negative budget":           {TimeBudget: -time.Second},
		"budget under 1ms":          {TimeBudget: 500 * time.Microsecond},
		"budget over the maximum":   {TimeBudget: maxTimeBudget + time.Millisecond},
		"baggage that is no JSON":   {Baggage: map[string]any{"n": math.NaN()}},
		"baggage that is a string":  {Baggage: "ada"},
		"baggage that is an array":  {Baggage: []string{"ada"}},
		"baggage that is a number":  {Baggage: 7},
		"baggage that is raw bytes": {Baggage: []byte(`{"actor":"ada"}`)},
		"baggage not storable":      {Baggage: map[string]any{"s": jsontext.Value("\"a\xffb\"")}},
	} {
		_, err := e.Continue(ctx, sourceKey, nil, opts)
		assert.Equal(http.StatusBadRequest, errors.StatusCode(err), "continue, %s: %v", name, err)
		_, err = e.Fork(ctx, branchStepKey, nil, opts)
		assert.Equal(http.StatusBadRequest, errors.StatusCode(err), "fork, %s: %v", name, err)
	}
	assert.Equal(before, countFlows())
}
