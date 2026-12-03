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
Each fan-out branch writes only its delta (e.g. total=10, not a running total).
The engine applies the reducer at fan-in.
*/
package fixtures

import (
	"context"
	"sort"
	"testing"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

func TestReducerflow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.Must(assert.NoError(eng.Startup(t.Context())))

	graph := workflow.NewGraph("Reducer")
	graph.SetURL("TaskA", "reducerflow.verify:428/task-a")
	graph.SetURL("TaskB", "reducerflow.verify:428/task-b")
	graph.SetURL("TaskC", "reducerflow.verify:428/task-c")
	graph.SetURL("TaskD", "reducerflow.verify:428/task-d")
	graph.SetURL("TaskE", "reducerflow.verify:428/task-e")
	graph.SetFanIn("TaskE")
	graph.SetReducer("total", workflow.ReducerAdd)
	graph.SetReducer("tags", workflow.ReducerAppend)
	graph.SetReducer("seen", workflow.ReducerUnion)
	graph.AddTransition("TaskA", "TaskB")
	graph.AddTransition("TaskA", "TaskC")
	graph.AddTransition("TaskA", "TaskD")
	graph.AddTransition("TaskB", "TaskE")
	graph.AddTransition("TaskC", "TaskE")
	graph.AddTransitionChain("TaskD", "TaskE", workflow.End)
	mux.HandleGraph("reducerflow.verify:428/reducer", graph)

	mux.HandleTask("reducerflow.verify:428/task-a", func(ctx context.Context, f *workflow.Flow) error {
		return nil
	})
	mux.HandleTask("reducerflow.verify:428/task-b", func(ctx context.Context, f *workflow.Flow) error {
		f.SetInt("total", 10)
		f.SetStrings("tags", []string{"b"})
		f.SetStrings("seen", []string{"x"})
		return nil
	})
	mux.HandleTask("reducerflow.verify:428/task-c", func(ctx context.Context, f *workflow.Flow) error {
		f.SetInt("total", 20)
		f.SetStrings("tags", []string{"c"})
		f.SetStrings("seen", []string{"y", "x"})
		return nil
	})
	mux.HandleTask("reducerflow.verify:428/task-d", func(ctx context.Context, f *workflow.Flow) error {
		f.SetInt("total", 30)
		f.SetStrings("tags", []string{"d"})
		f.SetStrings("seen", []string{"z"})
		return nil
	})
	mux.HandleTask("reducerflow.verify:428/task-e", func(ctx context.Context, f *workflow.Flow) error {
		f.SetInt("finalSum", f.GetInt("total"))
		f.SetStrings("finalList", f.GetStrings("tags"))
		f.SetStrings("finalSet", f.GetStrings("seen"))
		return nil
	})

	t.Run("sum_list_and_set_reducers_apply", func(t *testing.T) {
		assert := testarossa.For(t)

		_, outcome, err := eng.Run(ctx, "reducerflow.verify:428/reducer", nil, nil)
		assert.NoError(err)
		assert.Equal(workflow.StatusCompleted, outcome.Status)
		assert.Equal(60.0, stateVal(outcome.State, "finalSum"))

		var list []string
		for _, v := range stateVal(outcome.State, "finalList").([]any) {
			list = append(list, v.(string))
		}
		sort.Strings(list)
		assert.Equal([]string{"b", "c", "d"}, list)

		var set []string
		for _, v := range stateVal(outcome.State, "finalSet").([]any) {
			set = append(set, v.(string))
		}
		sort.Strings(set)
		assert.Equal([]string{"x", "y", "z"}, set)
	})
}

func TestReducerflow_AnExplicitWriteOfTheInheritedValueCounts(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	const url = "reducerinherit.verify:428"
	mux := hosts.NewMux()
	graph := workflow.NewGraph("InheritedValue")
	graph.SetURL("Spawn", url+"/noop")
	graph.SetURL("Write", url+"/write")
	graph.SetURL("Carry", url+"/noop")
	graph.SetURL("Untouched", url+"/noop")
	graph.SetURL("Join", url+"/join")
	graph.SetFanIn("Join")
	graph.SetReducer("total", workflow.ReducerAdd)
	graph.AddTransitionChain("Spawn", "Write", "Carry", "Join", workflow.End)
	graph.AddTransitionChain("Spawn", "Untouched", "Join")
	mux.HandleGraph(url+"/workflow", graph)
	mux.HandleTask(url+"/noop", func(context.Context, *workflow.Flow) error { return nil })
	mux.HandleTask(url+"/write", func(_ context.Context, f *workflow.Flow) error {
		f.SetInt("total", f.GetInt("total"))
		return nil
	})
	mux.HandleTask(url+"/join", func(_ context.Context, f *workflow.Flow) error {
		f.SetInt("joinedTotal", f.GetInt("total"))
		return nil
	})

	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.Must(assert.NoError(eng.Startup(t.Context())))

	_, outcome, err := eng.Run(ctx, url+"/workflow", map[string]any{"total": 5}, nil)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	assert.Equal(10, outcome.State.GetInt("joinedTotal"))
}
