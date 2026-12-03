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
	"net/http"
	"testing"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/accessors"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// TestFanOutWidthflow pins the fan-out width limit end to end, with the engine's limit lowered to 3 branches. A fan-out
// past it fails its step - the task completed, so its changes are kept - or, when the step has an onError handler, is
// delivered to it with those changes. A fan-out at the limit spawns, and nested fan-outs, the way past it, are each
// bounded on their own.
func TestFanOutWidthflow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	const url = "fanoutwidth.verify:428/"
	mux := hosts.NewMux()

	wide := workflow.NewGraph("Wide")
	for _, task := range []string{"Seed", "Cell", "J"} {
		wide.SetURL(task, url+task)
	}
	wide.AddTransitionForEach("Seed", "Cell", "cells", "cell")
	wide.AddTransitionChain("Cell", "J", workflow.End)
	wide.SetFanIn("J")
	mux.HandleGraph(url+"wide", wide)

	handled := workflow.NewGraph("Handled")
	for _, task := range []string{"Seed", "Cell", "J", "Handle"} {
		handled.SetURL(task, url+task)
	}
	handled.AddTransitionForEach("Seed", "Cell", "cells", "cell")
	handled.AddTransitionChain("Cell", "J", workflow.End)
	handled.SetFanIn("J")
	handled.AddTransitionOnError("Seed", "Handle")
	handled.AddTransition("Handle", workflow.End)
	mux.HandleGraph(url+"handled", handled)

	nested := workflow.NewGraph("Nested")
	for _, task := range []string{"Split", "Chunk", "Cell", "JoinChunk", "Join"} {
		nested.SetURL(task, url+task)
	}
	nested.AddTransitionForEach("Split", "Chunk", "chunks", "chunk")
	nested.AddTransitionForEach("Chunk", "Cell", "chunk", "cell")
	nested.AddTransitionChain("Cell", "JoinChunk", "Join", workflow.End)
	nested.SetFanIn("JoinChunk")
	nested.SetFanIn("Join")
	nested.SetReducer("done", workflow.ReducerAppend)
	mux.HandleGraph(url+"nested", nested)

	mux.HandleTask(url+"Seed", func(_ context.Context, f *workflow.Flow) error {
		cells := make([]int, f.GetInt("width"))
		for i := range cells {
			cells[i] = i
		}
		return f.Set("cells", cells)
	})
	mux.HandleTask(url+"Cell", func(_ context.Context, f *workflow.Flow) error {
		return f.Set("done", []int{f.GetInt("cell")})
	})
	nothing := func(context.Context, *workflow.Flow) error { return nil }
	mux.HandleTask(url+"J", nothing)
	mux.HandleTask(url+"Chunk", nothing)
	mux.HandleTask(url+"JoinChunk", nothing)
	mux.HandleTask(url+"Join", nothing)
	mux.HandleTask(url+"Split", func(_ context.Context, f *workflow.Flow) error {
		return f.Set("chunks", [][]int{{0, 1, 2}, {3, 4, 5}, {6, 7, 8}})
	})
	mux.HandleTask(url+"Handle", func(_ context.Context, f *workflow.Flow) error {
		var onErr errors.TracedError
		_, _ = f.Get("onErr", &onErr)
		f.SetString("handled", onErr.Error())
		f.SetInt("status", onErr.StatusCode)
		var cells []int
		_, _ = f.Get("cells", &cells)
		f.SetInt("cellsSeen", len(cells))
		return nil
	})

	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.Must(assert.NoError(accessors.SetMaxFanOutWidth(eng, 3)))
	assert.Must(assert.NoError(eng.Startup(t.Context())))

	t.Run("past_the_limit_fails_the_step", func(t *testing.T) {
		assert := testarossa.For(t)
		flowKey, out, err := eng.Run(ctx, url+"wide", map[string]any{"width": 4}, nil)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusFailed, out.Status)
		assert.Contains(out.Error, "past the limit of 3 branches")
		steps, err := eng.History(ctx, flowKey)
		assert.Must(assert.NoError(err))
		assert.Len(steps, 1, "no branch is spawned")
		step, err := eng.Step(ctx, steps[0].StepKey)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusFailed, step.Status)
		var cells []int
		_, _ = step.Changes.Get("cells", &cells)
		assert.Len(cells, 4, "the task completed, so its changes are kept")
	})

	t.Run("the_handler_receives_it_with_the_changes", func(t *testing.T) {
		assert := testarossa.For(t)
		flowKey, out, err := eng.Run(ctx, url+"handled", map[string]any{"width": 4}, nil)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCompleted, out.Status)
		assert.Contains(out.State.GetString("handled"), "past the limit of 3 branches")
		assert.Equal(http.StatusRequestEntityTooLarge, out.State.GetInt("status"))
		assert.Equal(4, out.State.GetInt("cellsSeen"))
		steps, err := eng.History(ctx, flowKey)
		assert.Must(assert.NoError(err))
		step, err := eng.Step(ctx, steps[0].StepKey)
		assert.Must(assert.NoError(err))
		assert.Equal("Seed", step.TaskName)
		var cells []int
		_, _ = step.Changes.Get("cells", &cells)
		assert.Len(cells, 4, "the routed step keeps its task's changes")
		assert.True(step.Changes.Has("onErr"))
	})

	t.Run("at_the_limit_it_spawns", func(t *testing.T) {
		assert := testarossa.For(t)
		_, out, err := eng.Run(ctx, url+"handled", map[string]any{"width": 3}, nil)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCompleted, out.Status)
		assert.Equal("", out.State.GetString("handled"))
	})

	t.Run("nested_fan_outs_reach_past_it", func(t *testing.T) {
		assert := testarossa.For(t)
		_, out, err := eng.Run(ctx, url+"nested", nil, nil)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCompleted, out.Status)
		var done []int
		_, _ = out.State.Get("done", &done)
		assert.Len(done, 9)
	})

	enginetest.AssertInvariants(t, eng)
}
