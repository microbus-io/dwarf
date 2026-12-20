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
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// TestNestedreducerflow pins that a fan-out nested three levels deep delivers every level's contributions
// to the outermost fan-in, and to the final state of a fan-out that failed at either level:
//
//	Seed =forEach=> Cell =forEach=> Chunk =forEach=> Part -> JoinPart -> AfterPart -> JoinChunk -> AfterChunk -> JoinCell -> END
//
// A branch hands its fan-in the value it ends with. A task at the head of a branch (Cell, Chunk, Part) writes the
// branch's first value; a task further along (the inner fan-ins, AfterPart, AfterChunk) reads the field and extends
// it, as a write replaces the field. An inner fan-in folds its branches onto what its own branch wrote before the
// fan-out, never onto a value the branch inherited, so nothing is counted twice on the way out. One field per
// reducer shape:
//
//   - messages (append) records the fold ORDER: branch order at every level, never completion order;
//   - tags (merge) records which keys arrived, and lastPart which write came last;
//   - total (add) counts contributions per level, one decimal digit per task;
//   - last (replace) is written only by Part, two levels below the outermost fan-in.
func TestNestedreducerflow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	const url = "nestedreducerflow.verify:428/"

	mux := hosts.NewMux()
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.MustNoError(eng.Startup(t.Context()))

	graph := workflow.NewGraph("NestedReducer")
	for _, task := range []string{"Seed", "Cell", "Chunk", "Part", "JoinPart", "AfterPart", "JoinChunk", "AfterChunk", "JoinCell"} {
		graph.SetURL(task, url+task)
	}
	graph.SetFanIn("JoinPart")
	graph.SetFanIn("JoinChunk")
	graph.SetFanIn("JoinCell")
	graph.SetReducer("messages", workflow.ReducerAppend)
	graph.SetReducer("tags", workflow.ReducerMerge)
	graph.SetReducer("total", workflow.ReducerAdd)
	graph.AddTransitionForEach("Seed", "Cell", "cells", "cell")
	graph.AddTransitionForEach("Cell", "Chunk", "chunks", "chunk")
	graph.AddTransitionForEach("Chunk", "Part", "parts", "part")
	graph.AddTransitionChain("Part", "JoinPart", "AfterPart", "JoinChunk", "AfterChunk", "JoinCell", workflow.End)
	mux.HandleGraph(url+"g", graph)

	// start writes a branch's first value; extend adds to the value the step read.
	start := func(f *workflow.Flow, message string, total int) {
		f.Set("messages", []string{message})
		f.SetInt("total", total)
	}
	extend := func(f *workflow.Flow, message string, total int) {
		f.Set("messages", append(f.GetStrings("messages"), message))
		f.SetInt("total", f.GetInt("total")+total)
	}
	mux.HandleTask(url+"Seed", func(ctx context.Context, f *workflow.Flow) error {
		f.Set("cells", []string{"A", "B"})
		return nil
	})
	mux.HandleTask(url+"Cell", func(ctx context.Context, f *workflow.Flow) error {
		c := f.GetString("cell")
		f.Set("chunks", []string{c + "1", c + "2"})
		f.Set("tags", map[string]any{c: "cell"})
		start(f, "cell:"+c, 1)
		return nil
	})
	mux.HandleTask(url+"Chunk", func(ctx context.Context, f *workflow.Flow) error {
		k := f.GetString("chunk")
		f.Set("parts", []string{k + "x", k + "y"})
		start(f, "chunk:"+k, 10)
		return nil
	})
	mux.HandleTask(url+"Part", func(ctx context.Context, f *workflow.Flow) error {
		p := f.GetString("part")
		if f.GetString("failAt") == "part:"+p {
			return errors.New("part %s is broken", p)
		}
		f.Set("tags", map[string]any{p: "part", "lastPart": p})
		f.SetString("last", "part:"+p)
		start(f, "part:"+p, 100)
		return nil
	})
	mux.HandleTask(url+"JoinPart", func(ctx context.Context, f *workflow.Flow) error {
		extend(f, "joinpart:"+f.GetString("chunk"), 1000)
		return nil
	})
	mux.HandleTask(url+"AfterPart", func(ctx context.Context, f *workflow.Flow) error {
		k := f.GetString("chunk")
		tags := map[string]any{}
		if _, err := f.Get("tags", &tags); err != nil {
			return err
		}
		tags[k] = "afterpart"
		f.Set("tags", tags)
		extend(f, "after:"+k, 10000)
		return nil
	})
	mux.HandleTask(url+"JoinChunk", func(ctx context.Context, f *workflow.Flow) error {
		c := f.GetString("cell")
		if f.GetString("failAt") == "joinchunk:"+c {
			return errors.New("join-chunk %s is broken", c)
		}
		extend(f, "joinchunk:"+c, 100000)
		return nil
	})
	mux.HandleTask(url+"AfterChunk", func(ctx context.Context, f *workflow.Flow) error {
		c := f.GetString("cell")
		if f.GetString("failAt") == "afterchunk:"+c {
			return errors.New("after-chunk %s is broken", c)
		}
		extend(f, "after:"+c, 1000000)
		return nil
	})
	mux.HandleTask(url+"JoinCell", func(ctx context.Context, f *workflow.Flow) error {
		return nil
	})

	// chunkMessages is everything one Chunk branch contributes when it converges.
	chunkMessages := func(k string) []any {
		return []any{"chunk:" + k, "part:" + k + "x", "part:" + k + "y", "joinpart:" + k, "after:" + k}
	}
	// cellMessages is everything one Cell branch contributes when it converges.
	cellMessages := func(c string) []any {
		out := []any{"cell:" + c}
		out = append(out, chunkMessages(c+"1")...)
		out = append(out, chunkMessages(c+"2")...)
		return append(out, "joinchunk:"+c, "after:"+c)
	}
	cellTags := func(c string, into map[string]any) {
		into[c] = "cell"
		for _, k := range []string{c + "1", c + "2"} {
			into[k+"x"] = "part"
			into[k+"y"] = "part"
			into[k] = "afterpart"
		}
	}
	run := func(failAt string) *workflow.FlowOutcome {
		_, outcome, err := eng.Run(ctx, url+"g", map[string]any{
			"messages": []string{"seed"},
			"tags":     map[string]any{"seed": "init"},
			"failAt":   failAt,
		}, nil)
		if !assert.NoError(err) {
			return nil
		}
		return outcome
	}

	t.Run("converged", func(t *testing.T) {
		assert := testarossa.For(t)
		outcome := run("")
		if outcome == nil {
			return
		}
		assert.Equal(workflow.StatusCompleted, outcome.Status)

		messages := append([]any{"seed"}, cellMessages("A")...)
		messages = append(messages, cellMessages("B")...)
		assert.Equal(messages, stateVal(outcome.State, "messages"))
		tags := map[string]any{"seed": "init", "lastPart": "B2y"}
		cellTags("A", tags)
		cellTags("B", tags)
		assert.Equal(tags, stateVal(outcome.State, "tags"))
		assert.Equal(2244842.0, stateVal(outcome.State, "total"))
		assert.Equal("part:B2y", stateVal(outcome.State, "last"))
	})

	t.Run("outer_cohort_failed", func(t *testing.T) {
		assert := testarossa.For(t)
		// Both inner cohorts converge; AfterChunk B, a member of the outermost cohort, fails. JoinCell never
		// runs, and the final state is every completed member's contribution, in branch order.
		outcome := run("afterchunk:B")
		if outcome == nil {
			return
		}
		assert.Equal(workflow.StatusFailed, outcome.Status)

		messages := append([]any{"seed"}, cellMessages("A")...)
		messages = append(messages, cellMessages("B")...)
		messages = messages[:len(messages)-1] // after:B failed
		assert.Equal(messages, stateVal(outcome.State, "messages"))
		tags := map[string]any{"seed": "init", "lastPart": "B2y"}
		cellTags("A", tags)
		cellTags("B", tags)
		assert.Equal(tags, stateVal(outcome.State, "tags"))
		assert.Equal(1244842.0, stateVal(outcome.State, "total"))
		assert.Equal("part:B2y", stateVal(outcome.State, "last"))
	})

	t.Run("inner_fan_in_failed", func(t *testing.T) {
		assert := testarossa.For(t)
		// JoinChunk B's own task fails after its cohort converged. Every step of that cohort completed, so its
		// work stays in the final state; only JoinChunk B's own writes and what follows it are lost.
		outcome := run("joinchunk:B")
		if outcome == nil {
			return
		}
		assert.Equal(workflow.StatusFailed, outcome.Status)

		messages := append([]any{"seed"}, cellMessages("A")...)
		messages = append(messages, "cell:B")
		messages = append(messages, chunkMessages("B1")...)
		messages = append(messages, chunkMessages("B2")...)
		assert.Equal(messages, stateVal(outcome.State, "messages"))
		tags := map[string]any{"seed": "init", "lastPart": "B2y"}
		cellTags("A", tags)
		cellTags("B", tags)
		assert.Equal(tags, stateVal(outcome.State, "tags"))
		assert.Equal(1144842.0, stateVal(outcome.State, "total"))
		assert.Equal("part:B2y", stateVal(outcome.State, "last"))
	})

	t.Run("fork_at_inner_fan_in_with_overrides", func(t *testing.T) {
		assert := testarossa.For(t)
		// An override edits the forked step's INPUT, and inside a branch it counts as written by the branch: the
		// re-run JoinChunk B extends the overridden values, and the branch hands the outer fan-in what it ends with,
		// in place of the cell's original value. Cell A's branch is untouched.
		flowKey, outcome, err := eng.Run(ctx, url+"g", map[string]any{
			"messages": []string{"seed"},
			"tags":     map[string]any{"seed": "init"},
		}, nil)
		if !assert.NoError(err) || !assert.Equal(workflow.StatusCompleted, outcome.Status) {
			return
		}
		hist, err := eng.History(ctx, flowKey)
		if !assert.NoError(err) {
			return
		}
		var joinChunkKey string
		for _, step := range hist {
			if step.TaskName != "JoinChunk" {
				continue
			}
			detail, err := eng.Step(ctx, step.StepKey)
			if assert.NoError(err) && detail.State.GetString("cell") == "B" {
				joinChunkKey = step.StepKey
			}
		}
		if !assert.NotEqual("", joinChunkKey) {
			return
		}
		forkKey, err := eng.Fork(ctx, joinChunkKey, map[string]any{
			"messages": []string{"over"},
			"tags":     map[string]any{"over": "ride"},
			"total":    0,
			"last":     "over",
		}, nil)
		if !assert.NoError(err) {
			return
		}
		forked, err := eng.Await(ctx, forkKey)
		if !assert.NoError(err) {
			return
		}
		assert.Equal(workflow.StatusCompleted, forked.Status, forked.Error)
		messages := append([]any{"seed"}, cellMessages("A")...)
		messages = append(messages, "over", "joinchunk:B", "after:B")
		assert.Equal(messages, stateVal(forked.State, "messages"))
		tags := map[string]any{"seed": "init", "lastPart": "A2y", "over": "ride"}
		cellTags("A", tags)
		assert.Equal(tags, stateVal(forked.State, "tags"))
		assert.Equal(1122421.0+1100000.0, stateVal(forked.State, "total"))
		assert.Equal("over", stateVal(forked.State, "last"))
	})

	t.Run("inner_cohort_failed", func(t *testing.T) {
		assert := testarossa.For(t)
		// Part B2y fails, so JoinPart B2 never runs, nor JoinChunk B, nor JoinCell. The failure resolves only
		// once every cohort it passes through has fully arrived, so every completed step below it contributes.
		flowKey, outcome, err := eng.Run(ctx, url+"g", map[string]any{
			"messages": []string{"seed"},
			"tags":     map[string]any{"seed": "init"},
			"failAt":   "part:B2y",
		}, nil)
		if !assert.NoError(err) {
			return
		}
		assert.Equal(workflow.StatusFailed, outcome.Status)

		messages := append([]any{"seed"}, cellMessages("A")...)
		messages = append(messages, "cell:B")
		messages = append(messages, chunkMessages("B1")...)
		messages = append(messages, "chunk:B2", "part:B2x")
		assert.Equal(messages, stateVal(outcome.State, "messages"))
		tags := map[string]any{"seed": "init", "lastPart": "B2x", "B": "cell", "B1x": "part", "B1y": "part", "B1": "afterpart", "B2x": "part"}
		cellTags("A", tags)
		assert.Equal(tags, stateVal(outcome.State, "tags"))
		assert.Equal(1133742.0, stateVal(outcome.State, "total"))
		assert.Equal("part:B2x", stateVal(outcome.State, "last"))

		// Forking the failed Part with the fault removed re-runs it and everything after it. The kept steps,
		// inner fan-ins included, are cloned as they were, so the fork converges to the full result.
		hist, err := eng.History(ctx, flowKey)
		if !assert.NoError(err) {
			return
		}
		var failedKey string
		for _, step := range hist {
			if step.TaskName == "Part" && step.Status == workflow.StatusFailed {
				failedKey = step.StepKey
			}
		}
		if !assert.NotEqual("", failedKey) {
			return
		}
		forkKey, err := eng.Fork(ctx, failedKey, map[string]any{"failAt": ""}, nil)
		if !assert.NoError(err) {
			return
		}
		forked, err := eng.Await(ctx, forkKey)
		if !assert.NoError(err) {
			return
		}
		assert.Equal(workflow.StatusCompleted, forked.Status, forked.Error)
		messages = append([]any{"seed"}, cellMessages("A")...)
		messages = append(messages, cellMessages("B")...)
		assert.Equal(messages, stateVal(forked.State, "messages"))
		tags = map[string]any{"seed": "init", "lastPart": "B2y"}
		cellTags("A", tags)
		cellTags("B", tags)
		assert.Equal(tags, stateVal(forked.State, "tags"))
		assert.Equal(2244842.0, stateVal(forked.State, "total"))
		assert.Equal("part:B2y", stateVal(forked.State, "last"))
	})
}
