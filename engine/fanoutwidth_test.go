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
	"strings"
	"sync/atomic"
	"testing"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// TestEvaluateTransitions_AFanOutPastTheLimitIsRefused pins the width limit at its production value: a forEach over
// one element more than maxFanOutWidth is refused with a fanOutTooWideError, a 413 naming the width and the limit,
// before a branch is built.
func TestEvaluateTransitions_AFanOutPastTheLimitIsRefused(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	g := workflow.NewGraph("Wide")
	g.AddTransitionForEach("Seed", "Cell", "cells", "cell")
	g.AddTransition("Cell", "J")
	g.SetFanIn("J")
	g.AddTransition("J", workflow.End)

	state, err := workflow.NewState(map[string]any{"cells": make([]int, maxFanOutWidth+1)})
	assert.Must(assert.NoError(err))
	next, err := evaluateTransitions(g, "Seed", workflow.NewRawFlow(), state, maxFanOutWidth)
	assert.Nil(next)
	var tooWide *fanOutTooWideError
	assert.True(errors.As(err, &tooWide))
	assert.Equal(http.StatusRequestEntityTooLarge, errors.StatusCode(err))
	assert.Contains(err.Error(), "fans out to 1000001 branches")
	assert.Contains(err.Error(), "limit of 1000000 branches")
}

// TestEvaluateTransitions_TheLimitCountsEveryEdge pins that every edge the step takes counts toward the limit, in
// whatever order the graph declares them: a forEach and an ordinary edge to the same fan-in, both ways round, and an
// ordinary fan-out alone.
func TestEvaluateTransitions_TheLimitCountsEveryEdge(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	state, err := workflow.NewState(map[string]any{"cells": []int{1, 2, 3}})
	assert.Must(assert.NoError(err))
	refused := func(g *workflow.Graph) {
		t.Helper()
		g.AddTransition("Cell", "J")
		g.AddTransition("Extra", "J")
		g.SetFanIn("J")
		g.AddTransition("J", workflow.End)
		_, err := evaluateTransitions(g, "Seed", workflow.NewRawFlow(), state, 3)
		var tooWide *fanOutTooWideError
		assert.True(errors.As(err, &tooWide), "4 branches past a limit of 3")
		next, err := evaluateTransitions(g, "Seed", workflow.NewRawFlow(), state, 4)
		assert.NoError(err)
		assert.Len(next, 4)
	}

	forEachFirst := workflow.NewGraph("ForEachFirst")
	forEachFirst.AddTransitionForEach("Seed", "Cell", "cells", "cell")
	forEachFirst.AddTransition("Seed", "Extra")
	refused(forEachFirst)

	edgeFirst := workflow.NewGraph("EdgeFirst")
	edgeFirst.AddTransition("Seed", "Extra")
	edgeFirst.AddTransitionForEach("Seed", "Cell", "cells", "cell")
	refused(edgeFirst)

	static := workflow.NewGraph("Static")
	static.AddTransitionFanOut("Seed", "A", "B", "C", "D")
	for _, to := range []string{"A", "B", "C", "D"} {
		static.AddTransition(to, "J")
	}
	static.SetFanIn("J")
	static.AddTransition("J", workflow.End)
	_, err = evaluateTransitions(static, "Seed", workflow.NewRawFlow(), state, 3)
	var tooWide *fanOutTooWideError
	assert.True(errors.As(err, &tooWide), "an ordinary fan-out of 4 past a limit of 3")
}

// TestEvaluateTransitions_ARefusedArrayIsNotSplit pins that the limit is checked before a forEach's array is split:
// its elements are counted by a scan, so refusing an array of millions of elements allocates next to nothing, where
// splitting it would allocate per element. Not parallel: AllocsPerRun refuses a parallel test.
func TestEvaluateTransitions_ARefusedArrayIsNotSplit(t *testing.T) {
	assert := testarossa.For(t)
	g := workflow.NewGraph("Huge")
	g.AddTransitionForEach("Seed", "Cell", "cells", "cell")
	g.AddTransition("Cell", "J")
	g.SetFanIn("J")
	g.AddTransition("J", workflow.End)
	state, err := workflow.NewState(map[string]any{"cells": make([]int, 4*maxFanOutWidth)})
	assert.Must(assert.NoError(err))
	allocs := testing.AllocsPerRun(1, func() {
		_, err := evaluateTransitions(g, "Seed", workflow.NewRawFlow(), state, maxFanOutWidth)
		var tooWide *fanOutTooWideError
		assert.True(errors.As(err, &tooWide))
	})
	assert.True(allocs < 1000, "refusing the array allocated %v times", allocs)
}

// TestEvaluateTransitions_TheLimitCountsEveryForEachOfTheStep pins that the limit bounds the step's whole fan-out: two
// forEach edges from one step spawn one cohort, so their widths add up.
func TestEvaluateTransitions_TheLimitCountsEveryForEachOfTheStep(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	g := workflow.NewGraph("TwoForEach")
	g.AddTransitionForEach("Seed", "A", "as", "a")
	g.AddTransitionForEach("Seed", "B", "bs", "b")
	g.AddTransition("A", "J")
	g.AddTransition("B", "J")
	g.SetFanIn("J")
	g.AddTransition("J", workflow.End)

	state, err := workflow.NewState(map[string]any{"as": []int{1, 2, 3}, "bs": []int{1, 2, 3}})
	assert.Must(assert.NoError(err))
	next, err := evaluateTransitions(g, "Seed", workflow.NewRawFlow(), state, 6)
	assert.NoError(err)
	assert.Len(next, 6)
	_, err = evaluateTransitions(g, "Seed", workflow.NewRawFlow(), state, 5)
	var tooWide *fanOutTooWideError
	assert.True(errors.As(err, &tooWide))
}

// TestFanOutWidth_AnOnErrPastThePayloadLimitKeepsTheTasksChanges pins the width route's one way to fail: onErr too large
// beside the task's changes for the payload limit. The step then goes on as without a handler - its completion write
// saves the task's changes as they are, and its transition fails it with the width error - rather than failing before
// that write and losing the output the task completed.
func TestFanOutWidth_AnOnErrPastThePayloadLimitKeepsTheTasksChanges(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	pad := strings.Repeat("p", 900)

	mux := hosts.NewMux()
	g := workflow.NewGraph("Padded")
	for _, task := range []string{"Seed", "Cell", "J", "Handle"} {
		g.SetURL(task, "fanoutpad.verify:428/"+task)
	}
	g.AddTransitionForEach("Seed", "Cell", "cells", "cell")
	g.AddTransitionChain("Cell", "J", workflow.End)
	g.SetFanIn("J")
	g.AddTransitionOnError("Seed", "Handle")
	g.AddTransition("Handle", workflow.End)
	mux.HandleGraph("fanoutpad.verify:428/g", g)
	var handled atomic.Bool
	nothing := func(context.Context, *workflow.Flow) error { return nil }
	mux.HandleTask("fanoutpad.verify:428/Seed", func(_ context.Context, f *workflow.Flow) error {
		f.SetString("pad", pad)
		return f.Set("cells", []int{1, 2, 3, 4})
	})
	mux.HandleTask("fanoutpad.verify:428/Cell", nothing)
	mux.HandleTask("fanoutpad.verify:428/J", nothing)
	mux.HandleTask("fanoutpad.verify:428/Handle", func(context.Context, *workflow.Flow) error {
		handled.Store(true)
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	e.maxPayloadBytes = 1000
	assert.Must(assert.NoError(e.setMaxFanOutWidth(3)))
	assert.Must(assert.NoError(e.Startup(t.Context())))

	flowKey, out, err := e.Run(ctx, "fanoutpad.verify:428/g", nil, nil)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusFailed, out.Status)
	assert.Contains(out.Error, "past the limit of 3 branches")
	assert.False(handled.Load(), "onErr did not fit, so the handler is not reached")
	steps, err := e.History(ctx, flowKey)
	assert.Must(assert.NoError(err))
	step, err := e.Step(ctx, steps[0].StepKey)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusFailed, step.Status)
	assert.Equal(pad, step.Changes.GetString("pad"), "the task's output is saved")
}
