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
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestForEachSourceFlow pins that a forEach hands each branch its element of the source array, and that a source that is
// not an array fails the step.
func TestForEachSourceFlow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	mux := hosts.NewMux()
	g := workflow.NewGraph("ForEachSource")
	g.SetURL("Split", "foreachsource/split")
	g.SetURL("Work", "foreachsource/work")
	g.SetURL("Join", "foreachsource/join")
	g.SetFanIn("Join")
	g.SetReducer("seen", workflow.ReducerUnion)
	g.AddTransitionForEach("Split", "Work", "ids", "id")
	g.AddTransitionChain("Work", "Join", workflow.End)
	mux.HandleGraph("foreachsource/g", g)
	nop := func(ctx context.Context, f *workflow.Flow) error { return nil }
	mux.HandleTask("foreachsource/split", nop)
	mux.HandleTask("foreachsource/join", nop)
	mux.HandleTask("foreachsource/work", func(ctx context.Context, f *workflow.Flow) error {
		return f.Set("seen", []int64{int64(f.GetInt("id"))})
	})

	e := engine.NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.MustNoError(e.Startup(t.Context()))

	t.Run("each_branch_gets_its_element", func(t *testing.T) {
		assert := testarossa.For(t)
		ids := []int64{7, 9}
		flowKey, err := e.Create(ctx, "foreachsource/g", map[string]any{"ids": ids}, nil)
		if !assert.NoError(err) {
			return
		}
		out, err := enginetest.BoundedAwait(t, e, flowKey)
		if !assert.NoError(err) || !assert.Equal(workflow.StatusCompleted, out.Status) {
			return
		}
		var seen []int64
		_, err = out.State.Get("seen", &seen)
		assert.NoError(err)
		assert.Equal(ids, seen, "each branch saw its own id")
	})

	t.Run("non_array_source_fails", func(t *testing.T) {
		assert := testarossa.For(t)
		flowKey, err := e.Create(ctx, "foreachsource/g", map[string]any{"ids": "not a list"}, nil)
		if !assert.NoError(err) {
			return
		}
		out, err := enginetest.BoundedAwait(t, e, flowKey)
		if assert.NoError(err) {
			assert.Equal(workflow.StatusFailed, out.Status)
			assert.Contains(out.Error, "is not an array")
		}
	})
}
