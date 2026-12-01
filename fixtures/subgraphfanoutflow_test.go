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
	"fmt"
	"testing"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

func TestSubgraphfanoutflow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.Must(assert.NoError(eng.Startup(t.Context())))

	// Outer graph: A -> {NormalB, RunSub, NormalD} -> E
	outer := workflow.NewGraph("SubFanOut")
	outer.SetURL("TaskA", "subgraphfanoutflow.verify:428/task-a")
	outer.SetURL("NormalB", "subgraphfanoutflow.verify:428/normal-b")
	outer.SetURL("RunSub", "subgraphfanoutflow.verify:428/run-sub")
	outer.SetURL("NormalD", "subgraphfanoutflow.verify:428/normal-d")
	outer.SetURL("TaskE", "subgraphfanoutflow.verify:428/task-e")
	outer.SetFanIn("TaskE")
	outer.AddTransition("TaskA", "NormalB")
	outer.AddTransition("TaskA", "RunSub")
	outer.AddTransition("TaskA", "NormalD")
	outer.AddTransition("NormalB", "TaskE")
	outer.AddTransition("RunSub", "TaskE")
	outer.AddTransitionChain("NormalD", "TaskE", workflow.End)
	mux.HandleGraph("subgraphfanoutflow.verify:428/sub-fan-out", outer)

	// Sub graph: X -> Y
	sub := workflow.NewGraph("Sub")
	sub.SetURL("TaskX", "subgraphfanoutflow.verify:428/task-x")
	sub.SetURL("TaskY", "subgraphfanoutflow.verify:428/task-y")
	sub.AddTransitionChain("TaskX", "TaskY", workflow.End)
	mux.HandleGraph("subgraphfanoutflow.verify:428/sub", sub)

	mux.HandleTask("subgraphfanoutflow.verify:428/task-a", func(ctx context.Context, f *workflow.Flow) error {
		return nil
	})
	mux.HandleTask("subgraphfanoutflow.verify:428/normal-b", func(ctx context.Context, f *workflow.Flow) error {
		f.SetString("bResult", "b")
		return nil
	})
	mux.HandleTask("subgraphfanoutflow.verify:428/task-x", func(ctx context.Context, f *workflow.Flow) error {
		f.SetBool("xPassed", true)
		return nil
	})
	mux.HandleTask("subgraphfanoutflow.verify:428/task-y", func(ctx context.Context, f *workflow.Flow) error {
		if f.GetBool("xPassed") {
			f.SetString("subResult", "sub")
		} else {
			f.SetString("subResult", "sub-no-x")
		}
		return nil
	})
	mux.HandleTask("subgraphfanoutflow.verify:428/run-sub", func(ctx context.Context, f *workflow.Flow) error {
		var out map[string]any
		yield, err := f.Subgraph("subgraphfanoutflow.verify:428/sub", nil, &out)
		if yield || err != nil {
			return err
		}
		if r, ok := out["subResult"]; ok {
			f.Set("subResult", r)
		}
		return nil
	})
	mux.HandleTask("subgraphfanoutflow.verify:428/normal-d", func(ctx context.Context, f *workflow.Flow) error {
		f.SetString("dResult", "d")
		return nil
	})
	mux.HandleTask("subgraphfanoutflow.verify:428/task-e", func(ctx context.Context, f *workflow.Flow) error {
		f.SetString("result", fmt.Sprintf("%s/%s/%s", f.GetString("bResult"), f.GetString("subResult"), f.GetString("dResult")))
		return nil
	})

	t.Run("subgraph_as_sibling_in_fan_out", func(t *testing.T) {
		assert := testarossa.For(t)

		flowKey, outcome, err := eng.Run(ctx, "subgraphfanoutflow.verify:428/sub-fan-out", nil, nil)
		assert.NoError(err)
		assert.Equal(workflow.StatusCompleted, outcome.Status)
		assert.Equal("b/sub/d", stateVal(outcome.State, "result"))

		history, err := eng.History(ctx, flowKey)
		assert.Must(assert.NoError(err))
		var joinKey, childTailKey string
		for _, step := range history {
			switch step.TaskName {
			case "RunSub":
				assert.Must(assert.Len(step.SubHistory, 2))
				childTailKey = step.SubHistory[1].StepKey
			case "TaskE":
				joinKey = step.StepKey
			}
		}
		assert.Must(assert.NotEqual("", joinKey))
		assert.Must(assert.NotEqual("", childTailKey))
		detail, err := eng.Step(ctx, childTailKey)
		assert.Must(assert.NoError(err))
		assert.Equal(joinKey, detail.NextKey, "the child tail follows the parent caller's indirect successor")
	})
}
