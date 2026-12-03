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

// TestSequentialFanOutflow pins two fan-outs in sequence inside one branch of an outer fan-out, under append:
//
//	Seed -forEach item-> Open -forEach x-> X -> JoinX -> Mid -forEach y-> Y -> JoinY -> JoinOuter
//
// The first inner fan-in's value is the branch's own (its fold is in the branch's lineage_changes), so the second
// inner fan-in folds onto it, and the outer fan-in counts it once. Open writes nothing, so the first inner fan-in
// leaves the trunk's [0] out of its fold. Mid either writes nothing, so only the first fan-in's record makes the field
// the branch's own at the second, or reads the first fold's result and appends to it, as a task does. A second inner
// cohort that fails is rebuilt by the same rule.
package fixtures

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

func TestSequentialFanOutflow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	const url = "sequentialfanout.verify:428/"
	mux := hosts.NewMux()
	g := workflow.NewGraph("SequentialFanOut")
	for _, task := range []string{"Seed", "Open", "X", "JoinX", "Mid", "Y", "JoinY", "JoinOuter"} {
		g.SetURL(task, url+task)
	}
	g.SetFanIn("JoinX")
	g.SetFanIn("JoinY")
	g.SetFanIn("JoinOuter")
	g.SetReducer("result", workflow.ReducerAppend)
	g.AddTransitionForEach("Seed", "Open", "items", "item")
	g.AddTransitionForEach("Open", "X", "xs", "x")
	g.AddTransitionChain("X", "JoinX", "Mid")
	g.AddTransitionForEach("Mid", "Y", "ys", "y")
	g.AddTransitionChain("Y", "JoinY", "JoinOuter", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph(url+"wf", g)

	var mu sync.Mutex
	read := map[string][]string{} // what a task of each outer branch read from result, by task and item
	see := func(f *workflow.Flow, task string) {
		mu.Lock()
		read[task+" "+f.GetString("item")] = f.GetStrings("result")
		mu.Unlock()
	}
	nothing := func(ctx context.Context, f *workflow.Flow) error { return nil }
	mux.HandleTask(url+"Seed", nothing)
	mux.HandleTask(url+"Open", func(ctx context.Context, f *workflow.Flow) error {
		see(f, "Open")
		return nil
	})
	mux.HandleTask(url+"X", func(ctx context.Context, f *workflow.Flow) error {
		return f.Set("result", []string{f.GetString("item") + "-x" + f.GetString("x")})
	})
	mux.HandleTask(url+"JoinX", nothing)
	mux.HandleTask(url+"Mid", func(ctx context.Context, f *workflow.Flow) error {
		see(f, "Mid")
		if !f.GetBool("midAppends") {
			return nil
		}
		return f.Set("result", append(f.GetStrings("result"), f.GetString("item")+"-mid"))
	})
	mux.HandleTask(url+"Y", func(ctx context.Context, f *workflow.Flow) error {
		item, y := f.GetString("item"), f.GetString("y")
		if f.GetString("fail") == item+"-y"+y {
			return errors.New("injected failure")
		}
		return f.Set("result", []string{item + "-y" + y})
	})
	mux.HandleTask(url+"JoinY", func(ctx context.Context, f *workflow.Flow) error {
		see(f, "JoinY")
		return nil
	})
	mux.HandleTask(url+"JoinOuter", nothing)

	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.Must(assert.NoError(eng.Startup(t.Context())))

	input := func(midAppends bool, fail string) map[string]any {
		mu.Lock()
		clear(read)
		mu.Unlock()
		return map[string]any{
			"result":     []string{"0"},
			"items":      []string{"a", "b"},
			"xs":         []string{"1", "2"},
			"ys":         []string{"1", "2"},
			"midAppends": midAppends,
			"fail":       fail,
		}
	}
	// branch is what one outer branch hands the outer fan-in.
	branch := func(item string, midAppends bool, ys ...string) []string {
		v := []string{item + "-x1", item + "-x2"}
		if midAppends {
			v = append(v, item+"-mid")
		}
		for _, y := range ys {
			v = append(v, item+"-y"+y)
		}
		return v
	}

	for _, midAppends := range []bool{false, true} {
		name := "mid_writes_nothing"
		if midAppends {
			name = "mid_appends"
		}
		t.Run(name, func(t *testing.T) {
			assert := testarossa.For(t)
			_, outcome, err := eng.Run(ctx, url+"wf", input(midAppends, ""), nil)
			if !assert.NoError(err) {
				return
			}
			assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
			want := append([]string{"0"}, branch("a", midAppends, "1", "2")...)
			want = append(want, branch("b", midAppends, "1", "2")...)
			assert.Equal(want, outcome.State.GetStrings("result"))

			mu.Lock()
			defer mu.Unlock()
			for _, item := range []string{"a", "b"} {
				assert.Equal([]string{"0"}, read["Open "+item], "a branch reads the inherited value until it writes")
				assert.Equal(branch(item, false), read["Mid "+item], "the first inner fan-in left the inherited value out")
				assert.Equal(branch(item, midAppends, "1", "2"), read["JoinY "+item],
					"the second inner fan-in folded onto the branch's own value")
			}
		})
	}

	t.Run("second_inner_cohort_failed", func(t *testing.T) {
		assert := testarossa.For(t)
		_, outcome, err := eng.Run(ctx, url+"wf", input(false, "b-y2"), nil)
		if !assert.NoError(err) {
			return
		}
		assert.Equal(workflow.StatusFailed, outcome.Status)
		want := append([]string{"0"}, branch("a", false, "1", "2")...)
		want = append(want, branch("b", false, "1")...)
		assert.Equal(want, outcome.State.GetStrings("result"),
			"the rebuild folds the first fan-in's result first; the failed run stores none of its writes")
	})
}
