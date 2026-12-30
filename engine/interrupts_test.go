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
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// promptsOf returns every prompt that waits in a flow, once there are n of them.
func promptsOf(t *testing.T, e *Engine, flowKey string, n int) (prompts []workflow.Interrupt) {
	t.Helper()
	assert := testarossa.For(t)
	assert.Must(assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool {
		var err error
		prompts, err = e.Interrupts(t.Context(), flowKey, workflow.InterruptQuery{Limit: 1000})
		assert.MustNoError(err)
		return len(prompts) == n
	}), "waited for %d prompts of %s", n, flowKey))
	return prompts
}

// namesOf returns the names of prompts, in order.
func namesOf(prompts []workflow.Interrupt) []string {
	names := make([]string, len(prompts))
	for i, p := range prompts {
		names[i] = p.Name
	}
	return names
}

// TestInterrupts_ListsTheLeavesOfTheTree pins what Interrupts lists: the prompts of the flow it is given and of every
// flow beneath it, never the step that called a subgraph, each with the key of the flow that asks. The root asks in one
// branch and calls the same child in two others; the child asks, and calls a grandchild that asks under its same name.
func TestInterrupts_ListsTheLeavesOfTheTree(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	noop := func(ctx context.Context, f *workflow.Flow) error { return nil }
	ask := func(name string) func(ctx context.Context, f *workflow.Flow) error {
		return func(ctx context.Context, f *workflow.Flow) error {
			_, err := f.Interrupt(name, map[string]any{"from": f.StepKey()}, nil)
			return err
		}
	}
	call := func(url string) func(ctx context.Context, f *workflow.Flow) error {
		return func(ctx context.Context, f *workflow.Flow) error {
			_, err := f.Subgraph(url, nil, nil)
			return err
		}
	}
	mux.HandleTask("prompts/noop", noop)
	mux.HandleTask("prompts/ask", ask("approval"))
	mux.HandleTask("prompts/call-child", call("prompts/child"))
	mux.HandleTask("prompts/call-grandchild", call("prompts/grandchild"))
	fork := func(name string, branches map[string]string, order ...string) *workflow.Graph {
		g := workflow.NewGraph(name)
		g.SetURL("Split", "prompts/noop")
		g.SetURL("Join", "prompts/noop")
		for _, task := range order {
			g.SetURL(task, branches[task])
		}
		g.AddTransitionFanOut("Split", order...)
		for _, task := range order {
			g.AddTransition(task, "Join")
		}
		g.AddTransition("Join", workflow.End)
		g.SetFanIn("Join")
		return g
	}
	mux.HandleGraph("prompts/root", fork("Root", map[string]string{"Ask": "prompts/ask", "CallA": "prompts/call-child", "CallB": "prompts/call-child"}, "Ask", "CallA", "CallB"))
	mux.HandleGraph("prompts/child", fork("Child", map[string]string{"ChildAsk": "prompts/ask", "Call": "prompts/call-grandchild"}, "ChildAsk", "Call"))
	grandchild := workflow.NewGraph("Grandchild")
	grandchild.SetURL("GrandchildAsk", "prompts/ask")
	grandchild.AddTransition("GrandchildAsk", workflow.End)
	mux.HandleGraph("prompts/grandchild", grandchild)
	mux.HandleGraph("prompts/closes", func() *workflow.Graph {
		g := workflow.NewGraph("Closes")
		g.SetURL("Only", "prompts/noop")
		g.AddTransition("Only", workflow.End)
		return g
	}())
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(mux)
	assert.MustNoError(e.Startup(ctx))

	rootKey, err := e.Create(ctx, "prompts/root", nil, nil)
	assert.MustNoError(err)
	all := promptsOf(t, e, rootKey, 5)
	tasks := map[string]int{}
	flows := map[string]bool{}
	lastStep := 0
	for _, p := range all {
		tasks[p.TaskName]++
		flows[p.FlowKey] = true
		assert.Equal("approval", p.Name)
		assert.Equal(p.StepKey, p.Payload.GetString("from"), "the payload is the one its own step passed")
		assert.False(p.InterruptedAt.IsZero())
		_, _, _, stepID, _, err := keys.ParseStepKey(p.StepKey)
		assert.MustNoError(err)
		assert.True(stepID > lastStep, "out of step order")
		lastStep = stepID
		step, err := e.Step(ctx, p.StepKey)
		assert.MustNoError(err)
		assert.Equal(p.TaskName, step.TaskName)
		_, err = e.Snapshot(ctx, p.FlowKey)
		assert.NoError(err, "the prompt's flow key")
	}
	assert.Equal(map[string]int{"Ask": 1, "ChildAsk": 2, "GrandchildAsk": 2}, tasks)
	assert.Len(flows, 5, "each prompt is in a flow of its own")

	// A subflow's key lists that flow and those beneath it.
	for _, p := range all {
		want := map[string]int{"ChildAsk": 2, "GrandchildAsk": 1}[p.TaskName]
		if want == 0 {
			continue
		}
		under, err := e.Interrupts(ctx, p.FlowKey, workflow.InterruptQuery{Limit: 10})
		assert.MustNoError(err)
		assert.Len(under, want, "under the flow of %s", p.TaskName)
		assert.Contains(namesOf(under), "approval")
	}

	// Pages of every size put together are the whole list, and a page shorter than its limit is the last.
	for limit := 1; limit <= 6; limit++ {
		var paged []workflow.Interrupt
		after := ""
		for {
			page, err := e.Interrupts(ctx, rootKey, workflow.InterruptQuery{After: after, Limit: limit})
			assert.MustNoError(err)
			paged = append(paged, page...)
			if len(page) < limit {
				break
			}
			after = page[len(page)-1].StepKey
		}
		assert.Equal(all, paged, "in pages of %d", limit)
	}

	// The position holds once its prompt is answered.
	assert.MustNoError(e.Resume(ctx, all[2].FlowKey, all[2].Name, nil))
	left := promptsOf(t, e, rootKey, 4)
	waits := map[string]bool{}
	for _, p := range left {
		waits[p.StepKey] = true
	}
	for i, p := range all {
		if waits[p.StepKey] {
			continue
		}
		page, err := e.Interrupts(ctx, rootKey, workflow.InterruptQuery{After: p.StepKey, Limit: 10})
		assert.MustNoError(err)
		assert.Len(page, len(all)-1-i, "after the answered prompt")
	}

	// None once the tree is being terminated, nor once it has closed.
	assert.MustNoError(e.Terminate(ctx, rootKey, "test"))
	for range 2 {
		prompts, err := e.Interrupts(ctx, rootKey, workflow.InterruptQuery{Limit: 10})
		assert.NoError(err)
		assert.NotNil(prompts)
		assert.Len(prompts, 0)
		enginetest.AwaitDrained(t, e, rootKey, workflow.StatusTerminated, 10*time.Second)
	}
	closedKey, _, err := e.Run(ctx, "prompts/closes", nil, nil)
	assert.MustNoError(err)
	prompts, err := e.Interrupts(ctx, closedKey, workflow.InterruptQuery{Limit: 10})
	assert.NoError(err)
	assert.Len(prompts, 0)

	for name, tc := range map[string]struct {
		key    string
		query  workflow.InterruptQuery
		status int
	}{
		"no limit":          {rootKey, workflow.InterruptQuery{}, http.StatusBadRequest},
		"a limit over":      {rootKey, workflow.InterruptQuery{Limit: maxListLimit + 1}, http.StatusBadRequest},
		"a malformed key":   {"nonsense", workflow.InterruptQuery{Limit: 1}, http.StatusBadRequest},
		"a malformed After": {rootKey, workflow.InterruptQuery{After: rootKey, Limit: 1}, http.StatusBadRequest},
		"another shard's":   {rootKey, workflow.InterruptQuery{After: "2" + all[0].StepKey[1:], Limit: 1}, http.StatusBadRequest},
		"an unknown flow":   {rootKey[:len(rootKey)-16] + "0123456789abcdef", workflow.InterruptQuery{Limit: 1}, http.StatusNotFound},
	} {
		_, err := e.Interrupts(ctx, tc.key, tc.query)
		assert.Equal(tc.status, errors.StatusCode(err), "%s: %v", name, err)
	}
}

// TestInterrupts_ACallerThatAskedBeforeIsNoPrompt pins that a step is told from its child by the park it owns, not by its
// name: it asks, retries, and calls a subgraph with its old name still on it, and turns interrupted when the child asks.
func TestInterrupts_ACallerThatAskedBeforeIsNoPrompt(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("AskThenCall")
	g.SetURL("Step", "askcall/step")
	g.AddTransition("Step", workflow.End)
	mux.HandleGraph("askcall/g", g)
	child := workflow.NewGraph("AskCallChild")
	child.SetURL("ChildAsk", "askcall/child-ask")
	child.AddTransition("ChildAsk", workflow.End)
	mux.HandleGraph("askcall/child", child)
	mux.HandleTask("askcall/step", func(ctx context.Context, f *workflow.Flow) error {
		if f.Attempt() > 0 {
			_, err := f.Subgraph("askcall/child", nil, nil)
			return err
		}
		yield, err := f.Interrupt("parent", nil, nil)
		if yield || err != nil {
			return err
		}
		_, err = f.Retry(0, 1, 0, 0, 0)
		return err
	})
	mux.HandleTask("askcall/child-ask", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Interrupt("child", nil, nil)
		return err
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(mux)
	assert.MustNoError(e.Startup(ctx))

	flowKey, err := e.Create(ctx, "askcall/g", nil, nil)
	assert.MustNoError(err)
	assert.Equal([]string{"parent"}, namesOf(promptsOf(t, e, flowKey, 1)))
	assert.MustNoError(enginetest.ResumeOnly(ctx, e, flowKey, nil))
	assert.Must(assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool {
		prompts, err := e.Interrupts(ctx, flowKey, workflow.InterruptQuery{Limit: 10})
		assert.MustNoError(err)
		return len(prompts) > 0
	}), "the child never asked"))
	assert.Equal([]string{"child"}, namesOf(promptsOf(t, e, flowKey, 1)))
	history, err := e.History(ctx, flowKey)
	assert.MustNoError(err)
	assert.Equal("parent", history[0].InterruptName, "the caller keeps its name")
	assert.Equal(workflow.StatusInterrupted, history[0].Status)
	assert.Equal(http.StatusConflict, errors.StatusCode(e.Resume(ctx, flowKey, "parent", nil)), "its name is not waiting")
	assert.Equal([]string{"child"}, namesOf(promptsOf(t, e, flowKey, 1)))
}

// TestInterrupts_AnAnsweredPromptLeavesAFullPage pins that a prompt answered after Interrupts selected the waiting steps
// is left out and the next one takes its place, so a short page still means the last.
func TestInterrupts_AnAnsweredPromptLeavesAFullPage(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Items")
	g.SetURL("Split", "items/noop")
	g.SetURL("Ask", "items/ask")
	g.SetURL("Join", "items/noop")
	g.AddTransitionForEach("Split", "Ask", "items", "item")
	g.AddTransitionChain("Ask", "Join", workflow.End)
	g.SetFanIn("Join")
	mux.HandleGraph("items/g", g)
	mux.HandleTask("items/noop", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("items/ask", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Interrupt("", nil, nil)
		return err
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(mux)
	assert.MustNoError(e.Startup(ctx))
	flowKey, err := e.Create(ctx, "items/g", map[string]any{"items": []int{1, 2, 3, 4}}, nil)
	assert.MustNoError(err)
	all := promptsOf(t, e, flowKey, 4)

	const freeze = diagnostics.CheckpointInterruptsSelected
	e.diags.Seams().Break(freeze)
	defer e.diags.Seams().Resume(freeze)
	reached := e.diags.Seams().Waiter(freeze)
	type result struct {
		prompts []workflow.Interrupt
		err     error
	}
	listed := make(chan result, 1)
	go func() {
		prompts, err := e.Interrupts(ctx, flowKey, workflow.InterruptQuery{Limit: 3})
		listed <- result{prompts, err}
	}()
	select {
	case <-reached:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("Interrupts never selected")
	}
	assert.MustNoError(e.Resume(ctx, flowKey, all[1].Name, nil))
	e.diags.Seams().Resume(freeze)
	got := <-listed
	assert.MustNoError(got.err)
	left := promptsOf(t, e, flowKey, 3)
	assert.Len(all, 4)
	assert.Equal(left, got.prompts)
}

// TestInterrupts_TheSelectionIsReadThroughItsIndex pins the plan of Interrupts' selection to the partial
// idx_dwarf_steps_interrupted, so that it reads the prompts of a tree and not its steps. MySQL's and MariaDB's is in
// TestInterruptedReads_ReadOnlyTheInterruptedSteps.
func TestInterrupts_TheSelectionIsReadThroughItsIndex(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(hosts.NewMux())
	assert.MustNoError(e.Startup(t.Context()))
	db := firstShard(e).DB()
	var explain, priceOut string
	switch db.DriverName() {
	case "pgx":
		explain, priceOut = "EXPLAIN ", "SET LOCAL enable_seqscan = off"
	case "sqlite":
		explain = "EXPLAIN QUERY PLAN "
	default:
		t.Skip("the plan shapes pinned here are PostgreSQL's and SQLite's")
	}
	plan := explainPlan(t, db, explain, priceOut, waitingPromptsSQL(db.DriverName()), 7)
	assert.Contains(plan, "idx_dwarf_steps_interrupted", plan)
}
