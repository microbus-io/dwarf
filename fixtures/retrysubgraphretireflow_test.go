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
	"slices"
	"sync"
	"testing"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// childCapture records the step key of each subgraph child as its entry task runs, so a test can
// later assert which children survived and which were retired. Tasks read their own identity off the
// Flow carrier (f.StepKey()), which is why no interrupt staging is needed to observe a prior attempt.
type childCapture struct {
	mu       sync.Mutex
	stepKeys []string
}

func (c *childCapture) record(stepKey string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stepKeys = append(c.stepKeys, stepKey)
}

func (c *childCapture) keys() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.stepKeys...)
}

// TestRetrySubgraphRetireflow canonizes the decision that when a step that launched a subgraph is
// retried in place (flow.Retry), the prior attempt's child flow is retired: taken out of the tree,
// stamped for deletion. The retry re-spawns a *fresh* child, so leaving the old one would make the
// execution DAG claim two paths (X -> iter1 -> iter2 -> Y) when the model is single-path. We capture
// iteration 1's child step key before the retry and assert it can no longer be loaded afterward, while
// iteration 2's child can.
func TestRetrySubgraphRetireflow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.Must(assert.NoError(eng.Startup(t.Context())))

	captured := &childCapture{}

	// Parent graph: TaskA -> RunInner -> TaskZ
	parent := workflow.NewGraph("Parent")
	parent.SetURL("TaskA", "retrysubgraphretireflow.verify:428/task-a")
	parent.SetURL("RunInner", "retrysubgraphretireflow.verify:428/run-inner")
	parent.SetURL("TaskZ", "retrysubgraphretireflow.verify:428/task-z")
	parent.AddTransitionChain("TaskA", "RunInner", "TaskZ", workflow.End)
	mux.HandleGraph("retrysubgraphretireflow.verify:428/parent", parent)

	// Inner graph: TaskX -> TaskY
	inner := workflow.NewGraph("Inner")
	inner.SetURL("TaskX", "retrysubgraphretireflow.verify:428/task-x")
	inner.SetURL("TaskY", "retrysubgraphretireflow.verify:428/task-y")
	inner.AddTransitionChain("TaskX", "TaskY", workflow.End)
	mux.HandleGraph("retrysubgraphretireflow.verify:428/inner", inner)

	mux.HandleTask("retrysubgraphretireflow.verify:428/task-a", func(ctx context.Context, f *workflow.Flow) error {
		return nil
	})
	// The inner entry task records the child's own step key off the carrier each time a child spawns.
	mux.HandleTask("retrysubgraphretireflow.verify:428/task-x", func(ctx context.Context, f *workflow.Flow) error {
		captured.record(f.StepKey())
		f.SetString("innerResult", "X")
		return nil
	})
	mux.HandleTask("retrysubgraphretireflow.verify:428/task-y", func(ctx context.Context, f *workflow.Flow) error {
		f.SetString("innerResult", "Y("+f.GetString("innerResult")+")")
		return nil
	})
	// RunInner launches the subgraph, then retries exactly once (Attempt() 0 retries, Attempt() 1 does
	// not), re-spawning a fresh child on the retry.
	mux.HandleTask("retrysubgraphretireflow.verify:428/run-inner", func(ctx context.Context, f *workflow.Flow) error {
		var out map[string]any
		yield, err := f.Subgraph("retrysubgraphretireflow.verify:428/inner", map[string]any{"seed": f.GetString("seed")}, &out)
		if yield || err != nil {
			return err
		}
		if r, ok := out["innerResult"]; ok {
			f.Set("innerResult", r)
		}
		if f.Attempt() < 1 {
			f.Retry(0, 0, 0, 0)
		}
		return nil
	})
	mux.HandleTask("retrysubgraphretireflow.verify:428/task-z", func(ctx context.Context, f *workflow.Flow) error {
		f.SetString("result", "Z("+f.GetString("innerResult")+")")
		return nil
	})

	flowKey, outcome, err := eng.Run(ctx, "retrysubgraphretireflow.verify:428/parent", map[string]any{"seed": "s"}, nil)
	assert.NoError(err)
	assert.Equal(workflow.StatusCompleted, outcome.Status)
	assert.Equal("Z(Y(X))", stateVal(outcome.State, "result"))

	// Two children were spawned: iteration 1 (retired on retry) and iteration 2 (the survivor).
	keys := captured.keys()
	assert.Equal(2, len(keys))
	assert.NotEqual(keys[0], keys[1])

	// Iteration 1's child was retired - its step can no longer be loaded.
	_, err = eng.Step(ctx, keys[0])
	assert.Error(err)

	// Iteration 2's child survives and is loadable.
	survivor, err := eng.Step(ctx, keys[1])
	assert.NoError(err)
	assert.NotNil(survivor)

	// And the parent's history renders the survivor's subtree, not the retired iteration-1 subtree, so
	// the DAG is single-path. The survivor's step key appears in SubHistory; the retired one does not.
	hist, err := eng.History(ctx, flowKey)
	assert.NoError(err)
	var subKeys []string
	for _, step := range hist {
		if step.Subgraph {
			for _, sub := range step.SubHistory {
				subKeys = append(subKeys, sub.StepKey)
			}
		}
	}
	assert.True(slices.Contains(subKeys, keys[1]))
	assert.False(slices.Contains(subKeys, keys[0]))
}
