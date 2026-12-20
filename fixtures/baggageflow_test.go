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

/*
The opaque baggage set in FlowOptions.Baggage at Create is stored on the flow row and delivered, via
the dispatch context, to every LoadGraph and ExecuteTask call for the flow's lifetime - including
subgraph flows, which inherit the parent's baggage, and Continue turns and forks, which inherit their source's
unless their own options set one.
The engine never interprets it; the host reads it with workflow.BaggageFrom(ctx). This wires capturing
loader/executor shims to assert baggage reaches every call site identically, across a subgraph boundary
a Continue and a Fork.
*/
package fixtures

import (
	"context"
	"sync"
	"testing"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// baggageRecordingHost wraps a hosts.Mux and records the baggage seen on ctx at each LoadGraph and
// ExecuteTask call, then delegates to the mux.
type baggageRecordingHost struct {
	*hosts.Mux
	onLoad func(ctx context.Context, name string)
	onTask func(ctx context.Context, taskName string)
}

func (h *baggageRecordingHost) LoadGraph(ctx context.Context, name string) (*workflow.Graph, error) {
	h.onLoad(ctx, name)
	return h.Mux.LoadGraph(ctx, name)
}

func (h *baggageRecordingHost) ExecuteTask(ctx context.Context, taskName string, f *workflow.Flow) error {
	h.onTask(ctx, taskName)
	return h.Mux.ExecuteTask(ctx, taskName, f)
}

func TestBaggageflow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()

	// Parent: A -> runInner -> END; Inner: X -> END.
	parent := workflow.NewGraph("Parent")
	parent.SetURL("TaskA", "baggageflow.verify:428/task-a")
	parent.SetURL("RunInner", "baggageflow.verify:428/run-inner")
	parent.AddTransitionChain("TaskA", "RunInner", workflow.End)
	mux.HandleGraph("baggageflow.verify:428/parent", parent)

	inner := workflow.NewGraph("Inner")
	inner.SetURL("TaskX", "baggageflow.verify:428/task-x")
	inner.AddTransition("TaskX", workflow.End)
	mux.HandleGraph("baggageflow.verify:428/inner", inner)

	mux.HandleTask("baggageflow.verify:428/task-a", func(ctx context.Context, f *workflow.Flow) error {
		return nil
	})
	mux.HandleTask("baggageflow.verify:428/task-x", func(ctx context.Context, f *workflow.Flow) error {
		return nil
	})
	mux.HandleTask("baggageflow.verify:428/run-inner", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("baggageflow.verify:428/inner", nil, nil)
		if yield || err != nil {
			return err
		}
		return nil
	})

	// Capturing shims record the baggage seen on the context at each loader/executor call.
	var mu sync.Mutex
	seenLoad := map[string]map[string]any{}
	seenTask := map[string]map[string]any{}
	bagOf := func(ctx context.Context) map[string]any {
		// Parse into a map is the explicit way to materialize a whole State - the cost is visible because
		// the caller wrote the target. Empty when no baggage was set.
		var m map[string]any
		_ = workflow.BaggageFrom(ctx).Parse(&m)
		return m
	}
	host := &baggageRecordingHost{
		Mux: mux,
		onLoad: func(ctx context.Context, name string) {
			mu.Lock()
			seenLoad[name] = bagOf(ctx)
			mu.Unlock()
		},
		onTask: func(ctx context.Context, taskName string) {
			mu.Lock()
			seenTask[taskName] = bagOf(ctx)
			mu.Unlock()
		},
	}

	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(host)
	assert.MustNoError(eng.Startup(t.Context()))

	t.Run("baggage_reaches_loader_and_every_task_including_subgraph", func(t *testing.T) {
		assert := testarossa.For(t)

		// "n" is an int on the way in; it must arrive JSON-decoded (float64) everywhere, including the
		// create-time loader — proving baggage is normalized through JSON, not handed over raw.
		md := map[string]any{"actor": "alice", "scope": "s1", "n": 5}
		flowKey, err := eng.Create(ctx, "baggageflow.verify:428/parent", nil, &workflow.FlowOptions{Baggage: md})
		if !assert.NoError(err) {
			return
		}
		outcome, err := eng.Await(ctx, flowKey)
		if !assert.NoError(err) {
			return
		}
		assert.Equal(workflow.StatusCompleted, outcome.Status)

		mu.Lock()
		defer mu.Unlock()

		// Loader saw baggage for the parent graph and the subgraph.
		assert.Equal("alice", seenLoad["baggageflow.verify:428/parent"]["actor"])
		assert.Equal("alice", seenLoad["baggageflow.verify:428/inner"]["actor"])
		// The create-time loader saw the JSON-decoded form (float64), identical to dispatch.
		assert.Equal(float64(5), seenLoad["baggageflow.verify:428/parent"]["n"])

		// Every task — parent tasks and the inherited subgraph task — saw it.
		for _, task := range []string{
			"baggageflow.verify:428/task-a",
			"baggageflow.verify:428/run-inner",
			"baggageflow.verify:428/task-x",
		} {
			got := seenTask[task]
			if !assert.NotNil(got, "task %s never received baggage", task) {
				continue
			}
			assert.Equal("alice", got["actor"], "task %s", task)
			assert.Equal("s1", got["scope"], "task %s", task)
		}
	})

	t.Run("baggage_inherited_across_continue", func(t *testing.T) {
		assert := testarossa.For(t)

		// Turn 1 carries the caller's baggage.
		md := map[string]any{"actor": "bob", "scope": "s2"}
		flowKey, err := eng.Create(ctx, "baggageflow.verify:428/parent", nil, &workflow.FlowOptions{Baggage: md})
		if !assert.NoError(err) {
			return
		}
		if _, err = eng.Await(ctx, flowKey); !assert.NoError(err) {
			return
		}

		// Clear observations so what we assert below comes only from the continued turn.
		mu.Lock()
		seenLoad = map[string]map[string]any{}
		seenTask = map[string]map[string]any{}
		mu.Unlock()

		// Turn 2 (Continue) must inherit turn 1's baggage even though the caller passes none.
		nextKey, err := eng.Continue(ctx, flowKey, nil, nil)
		if !assert.NoError(err) {
			return
		}
		outcome, err := eng.Await(ctx, nextKey)
		if !assert.NoError(err) {
			return
		}
		assert.Equal(workflow.StatusCompleted, outcome.Status)

		mu.Lock()
		defer mu.Unlock()

		// The continued flow reuses the frozen parent graph (loader not re-invoked for it), but its
		// subgraph is still loaded — with the inherited baggage.
		assert.Equal("bob", seenLoad["baggageflow.verify:428/inner"]["actor"])

		// Every task in the continued turn saw the inherited baggage.
		for _, task := range []string{
			"baggageflow.verify:428/task-a",
			"baggageflow.verify:428/run-inner",
			"baggageflow.verify:428/task-x",
		} {
			got := seenTask[task]
			if !assert.NotNil(got, "continued task %s never received baggage", task) {
				continue
			}
			assert.Equal("bob", got["actor"], "continued task %s", task)
			assert.Equal("s2", got["scope"], "continued task %s", task)
		}
	})

	// A continued flow and a fork run every task with the baggage their own options set, and none of the source's: the
	// subgraph the continued flow spawns, and the caller above a step forked inside a subgraph. An empty object leaves
	// them with none, which is how a host runs them for a caller with no identity.
	t.Run("baggage_replaced_by_continue_and_fork", func(t *testing.T) {
		assert := testarossa.For(t)

		sourceKey, outcome, err := eng.Run(ctx, "baggageflow.verify:428/parent", nil, &workflow.FlowOptions{
			Baggage: map[string]any{"actor": "admin", "scope": "all"},
		})
		assert.MustNoError(err)
		assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
		history, err := eng.History(ctx, sourceKey)
		assert.MustNoError(err)
		var innerStepKey string
		for _, step := range history {
			if step.Subgraph && len(step.SubHistory) == 1 {
				innerStepKey = step.SubHistory[0].StepKey
			}
		}
		if !assert.NotEqual("", innerStepKey) {
			return
		}

		for name, replacement := range map[string]map[string]any{
			"replaced": {"actor": "carol"},
			"cleared":  {},
		} {
			opts := &workflow.FlowOptions{Baggage: replacement}
			for op, tc := range map[string]struct {
				start func() (string, error)
				tasks []string
			}{
				"continue": {
					start: func() (string, error) { return eng.Continue(ctx, sourceKey, nil, opts) },
					tasks: []string{"baggageflow.verify:428/task-a", "baggageflow.verify:428/run-inner", "baggageflow.verify:428/task-x"},
				},
				"fork": {
					start: func() (string, error) { return eng.Fork(ctx, innerStepKey, nil, opts) },
					tasks: []string{"baggageflow.verify:428/run-inner", "baggageflow.verify:428/task-x"},
				},
			} {
				mu.Lock()
				seenLoad = map[string]map[string]any{}
				seenTask = map[string]map[string]any{}
				mu.Unlock()
				newKey, err := tc.start()
				assert.MustNoError(err)
				outcome, err := eng.Await(ctx, newKey)
				assert.MustNoError(err)
				assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)

				mu.Lock()
				assert.Equal(len(tc.tasks), len(seenTask), "%s, %s", op, name)
				for _, task := range tc.tasks {
					got, ran := seenTask[task]
					assert.True(ran, "%s, %s: task %s", op, name, task)
					assert.Equal(len(replacement), len(got), "%s, %s: task %s got %v", op, name, task, got)
					assert.Equal(replacement["actor"], got["actor"], "%s, %s: task %s", op, name, task)
				}
				if op == "continue" {
					assert.Equal(replacement["actor"], seenLoad["baggageflow.verify:428/inner"]["actor"], name)
				}
				mu.Unlock()
			}
		}
	})

	t.Run("nil_baggage_is_safe", func(t *testing.T) {
		assert := testarossa.For(t)

		mu.Lock()
		seenTask = map[string]map[string]any{}
		mu.Unlock()

		// No baggage set: the callbacks observe a nil map (BaggageFrom returns nil) — reads are safe,
		// so the flow completes without panicking.
		flowKey, err := eng.Create(ctx, "baggageflow.verify:428/parent", nil, nil)
		if !assert.NoError(err) {
			return
		}
		outcome, err := eng.Await(ctx, flowKey)
		if !assert.NoError(err) {
			return
		}
		assert.Equal(workflow.StatusCompleted, outcome.Status)

		mu.Lock()
		defer mu.Unlock()
		_, ok := seenTask["baggageflow.verify:428/task-a"]
		assert.True(ok, "task-a should have been dispatched")
		assert.Equal(0, len(seenTask["baggageflow.verify:428/task-a"]), "nil baggage should arrive as an empty/nil map")
	})
}
