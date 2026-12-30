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
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/accessors"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/internal/staterefs"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// failedStepKey returns the key of the step of flowKey's History running task whose status is failed.
func failedStepKey(t *testing.T, eng *engine.Engine, flowKey, task string) string {
	t.Helper()
	assert := testarossa.For(t)
	hist, err := eng.History(context.Background(), flowKey)
	assert.MustNoError(err)
	for _, s := range hist {
		if s.TaskName == task && s.Status == workflow.StatusFailed {
			return s.StepKey
		}
	}
	t.Fatalf("no failed %s step", task)
	return ""
}

// TestForkFrame_AnOverrideInABranchReachesTheFanIn pins that a fork's overrides at a step inside a fan-out branch
// count as written by the branch: the fan-in folds a branch's value from the fields its lineage wrote, so an
// override the branch never writes again reaches the fan-in only if the fork records it there.
func TestForkFrame_AnOverrideInABranchReachesTheFanIn(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	g := workflow.NewGraph("ForkFrameOverride")
	g.SetURL("Seed", "ffo/seed")
	g.SetURL("Cell", "ffo/cell")
	g.SetURL("J", "ffo/j")
	g.SetFanIn("J")
	g.SetReducer("seen", workflow.ReducerAppend)
	g.AddTransitionForEach("Seed", "Cell", "cells", "cell")
	g.AddTransitionChain("Cell", "J", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("ffo/g", g)

	mux.HandleTask("ffo/seed", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("ffo/cell", func(ctx context.Context, f *workflow.Flow) error {
		if f.GetString("cell") == "b" && !f.GetBool("fixed") {
			return errors.New("cell b is broken")
		}
		f.Set("seen", []any{f.GetString("cell")})
		return nil
	})
	mux.HandleTask("ffo/j", func(ctx context.Context, f *workflow.Flow) error { return nil })

	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.MustNoError(eng.Startup(t.Context()))

	originKey, outcome, err := eng.Run(ctx, "ffo/g", map[string]any{"cells": []any{"a", "b", "c"}}, nil)
	assert.MustNoError(err)
	assert.Equal(workflow.StatusFailed, outcome.Status)

	forkKey, err := eng.Fork(ctx, failedStepKey(t, eng, originKey, "Cell"), map[string]any{"fixed": true, "tag": "patched"}, nil)
	assert.MustNoError(err)
	forkOutcome, err := eng.Await(ctx, forkKey)
	assert.MustNoError(err)
	assert.Equal(workflow.StatusCompleted, forkOutcome.Status)
	assert.Equal([]any{"a", "b", "c"}, stateVal(forkOutcome.State, "seen"))
	assert.Equal("patched", stateVal(forkOutcome.State, "tag"))
	assert.Equal(true, stateVal(forkOutcome.State, "fixed"))

	enginetest.AssertInvariants(t, eng)
}

// TestForkFrame_WhatTheBranchWroteBeforeTheCutReachesTheFanIn pins that a fork at a step in the middle of a branch
// keeps what the branch's earlier steps wrote: those steps are not copied, and the fan-in reads the fields the
// branch wrote from the chain step's input.
func TestForkFrame_WhatTheBranchWroteBeforeTheCutReachesTheFanIn(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	g := workflow.NewGraph("ForkFrameEarlier")
	g.SetURL("Seed", "ffe/seed")
	g.SetURL("Cell", "ffe/cell")
	g.SetURL("Enrich", "ffe/enrich")
	g.SetURL("J", "ffe/j")
	g.SetFanIn("J")
	g.SetReducer("cells", workflow.ReducerAppend)
	g.SetReducer("enriched", workflow.ReducerAppend)
	g.AddTransitionForEach("Seed", "Cell", "items", "item")
	g.AddTransitionChain("Cell", "Enrich", "J", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("ffe/g", g)

	mux.HandleTask("ffe/seed", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("ffe/cell", func(ctx context.Context, f *workflow.Flow) error {
		f.Set("cells", []any{f.GetString("item")})
		return nil
	})
	mux.HandleTask("ffe/enrich", func(ctx context.Context, f *workflow.Flow) error {
		if f.GetString("item") == "b" && !f.GetBool("fixed") {
			return errors.New("enrich b is broken")
		}
		f.Set("enriched", []any{f.GetString("item") + "!"})
		return nil
	})
	mux.HandleTask("ffe/j", func(ctx context.Context, f *workflow.Flow) error { return nil })

	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.MustNoError(eng.Startup(t.Context()))

	originKey, outcome, err := eng.Run(ctx, "ffe/g", map[string]any{"items": []any{"a", "b", "c"}}, nil)
	assert.MustNoError(err)
	assert.Equal(workflow.StatusFailed, outcome.Status)

	forkKey, err := eng.Fork(ctx, failedStepKey(t, eng, originKey, "Enrich"), map[string]any{"fixed": true}, nil)
	assert.MustNoError(err)
	forkOutcome, err := eng.Await(ctx, forkKey)
	assert.MustNoError(err)
	assert.Equal(workflow.StatusCompleted, forkOutcome.Status)
	assert.Equal([]any{"a", "b", "c"}, stateVal(forkOutcome.State, "cells"))
	assert.Equal([]any{"a!", "b!", "c!"}, stateVal(forkOutcome.State, "enriched"))

	enginetest.AssertInvariants(t, eng)
}

// TestForkFrame_RefsStayInTheFork pins how a fork's copied rows hold the state they carry by ref. Every ref names a
// step of the fork's own flow. A field the flow's first step holds - a document set before the fan-out - is stored
// once there, and a field a copied step wrote is read from the copy, however many branches carry them. A field
// written by a step the fork does not copy is resolved into the row that carries it, and that row's other fields stay
// by ref.
func TestForkFrame_RefsStayInTheFork(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	doc := strings.Repeat("d", 3000)
	plan := strings.Repeat("p", 1500)
	mux := hosts.NewMux()
	g := workflow.NewGraph("ForkFrameRefs")
	for _, n := range []string{"Prep", "Seed", "Cell", "Enrich", "J"} {
		g.SetURL(n, "ffr/"+n)
	}
	g.SetFanIn("J")
	g.SetReducer("heads", workflow.ReducerAppend)
	g.AddTransitionChain("Prep", "Seed")
	g.AddTransitionForEach("Seed", "Cell", "cells", "cell")
	g.AddTransitionChain("Cell", "Enrich", "J", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("ffr/g", g)

	mux.HandleTask("ffr/Prep", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("ffr/Seed", func(ctx context.Context, f *workflow.Flow) error {
		f.SetString("plan", plan)
		return nil
	})
	mux.HandleTask("ffr/Cell", func(ctx context.Context, f *workflow.Flow) error {
		f.SetString("big", strings.Repeat(f.GetString("cell"), 2000))
		return nil
	})
	mux.HandleTask("ffr/Enrich", func(ctx context.Context, f *workflow.Flow) error {
		cell := f.GetString("cell")
		if cell == "b" && !f.GetBool("fixed") {
			return errors.New("enrich b is broken")
		}
		head := cell + ":" + f.GetString("big")[:1] + ":" + strconv.Itoa(len(f.GetString("doc"))) + ":" + strconv.Itoa(len(f.GetString("plan")))
		f.Set("heads", []any{head})
		return nil
	})
	mux.HandleTask("ffr/J", func(ctx context.Context, f *workflow.Flow) error {
		f.SetInt("docLen", len(f.GetString("doc")))
		return nil
	})

	eng := unseededEngine(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.MustNoError(eng.Startup(t.Context()))

	originKey, outcome, err := eng.Run(ctx, "ffr/g", map[string]any{"doc": doc, "cells": []any{"a", "b", "c"}}, nil)
	assert.MustNoError(err)
	assert.Equal(workflow.StatusFailed, outcome.Status)

	forkKey, err := eng.Fork(ctx, failedStepKey(t, eng, originKey, "Enrich"), map[string]any{"fixed": true}, nil)
	assert.MustNoError(err)
	forkOutcome, err := eng.Await(ctx, forkKey)
	assert.MustNoError(err)
	assert.Equal(workflow.StatusCompleted, forkOutcome.Status)
	assert.Equal([]any{"a:a:3000:1500", "b:b:3000:1500", "c:c:3000:1500"}, stateVal(forkOutcome.State, "heads"))
	assert.Equal(float64(3000), stateVal(forkOutcome.State, "docLen"))

	_, _, forkID, _, err := keys.ParseFlowKey(forkKey)
	assert.MustNoError(err)
	sh, err := accessors.DB(eng).Shard(1)
	assert.MustNoError(err)
	db := sh.DB()
	rows, err := db.QueryContext(ctx, "SELECT step_id, task_name, branch_exit, state, state_refs FROM dwarf_steps WHERE flow_id=?", forkID)
	assert.MustNoError(err)
	type row struct {
		id    int
		task  string
		exit  int
		state map[string]jsontext.Value
		refs  staterefs.Refs
	}
	var all []row
	inFork := map[int]bool{}
	for rows.Next() {
		var r row
		var stateJSON, refsJSON []byte
		assert.MustNoError(rows.Scan(&r.id, &r.task, &r.exit, &stateJSON, &refsJSON))
		r.refs, err = staterefs.Parse(refsJSON)
		assert.MustNoError(err)
		assert.MustNoError(json.Unmarshal(stateJSON, &r.state))
		all = append(all, r)
		inFork[r.id] = true
	}
	assert.MustNoError(rows.Close())

	var seedID int
	for _, r := range all {
		if r.task == "Seed" {
			seedID = r.id
		}
	}
	assert.NotZero(seedID)
	siblings := 0
	for _, r := range all {
		for field, ref := range r.refs {
			ref.Remap(func(anchor int) (int, bool) {
				assert.True(inFork[anchor], "%s's ref %s names step %d, outside the fork", r.task, field, anchor)
				return anchor, true
			})
		}
		var cell string
		_ = json.Unmarshal(r.state["cell"], &cell)
		if r.task != "Enrich" || r.exit == 0 || cell == "b" {
			continue
		}
		// A sibling's exit, copied: the document and the plan are read from the fork's first step, and the field the
		// branch's uncopied Cell wrote is held inline.
		siblings++
		assert.Equal(seedID, r.refs["doc"].Anchor)
		assert.Equal(seedID, r.refs["plan"].Anchor)
		_, refd := r.refs["big"]
		assert.False(refd)
		assert.Contains(string(r.state["big"]), strings.Repeat(cell, 10))
	}
	assert.Equal(2, siblings)
	enginetest.AssertInvariants(t, eng)
}

// innerFrameRun starts eng and runs Seed -forEach(cells)-> Cell -forEach(chunks)-> Chunk -> JoinChunk -> JoinCell, with chunk a1
// failing until fixed and cell failCell, if any, failing outright, and returns the failed flow after removing cell b's
// inner fan-in. That leaves b's inner cohort as a source's close does when it lands between the cohort's last arrival
// and its fan-in: every branch arrived, and no fan-in.
func innerFrameRun(t *testing.T, eng *engine.Engine, prefix, failCell string) string {
	t.Helper()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	g := workflow.NewGraph("ForkInnerFrame")
	for _, n := range []string{"Seed", "Cell", "Chunk", "JoinChunk", "JoinCell"} {
		g.SetURL(n, prefix+"/"+n)
	}
	g.SetFanIn("JoinChunk")
	g.SetFanIn("JoinCell")
	g.SetReducer("done", workflow.ReducerAppend)
	g.SetReducer("seen", workflow.ReducerAppend)
	g.AddTransitionForEach("Seed", "Cell", "cells", "cell")
	g.AddTransitionForEach("Cell", "Chunk", "chunks", "chunk")
	g.AddTransitionChain("Chunk", "JoinChunk")
	g.AddTransitionChain("JoinChunk", "JoinCell", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph(prefix+"/g", g)
	mux.HandleTask(prefix+"/Seed", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask(prefix+"/Cell", func(ctx context.Context, f *workflow.Flow) error {
		if f.GetString("cell") == failCell {
			return errors.New("cell %s is broken", failCell)
		}
		f.Set("seen", []any{f.GetString("cell")})
		f.Set("chunks", []any{f.GetString("cell") + "1", f.GetString("cell") + "2"})
		return nil
	})
	mux.HandleTask(prefix+"/Chunk", func(ctx context.Context, f *workflow.Flow) error {
		if f.GetString("chunk") == "a1" && !f.GetBool("fixed") {
			return errors.New("chunk a1 is broken")
		}
		f.Set("done", []any{f.GetString("chunk")})
		return nil
	})
	mux.HandleTask(prefix+"/JoinChunk", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask(prefix+"/JoinCell", func(ctx context.Context, f *workflow.Flow) error {
		f.SetBool("joined", true)
		return nil
	})

	eng.SetHost(mux)
	assert.MustNoError(eng.Startup(t.Context()))

	originKey, outcome, err := eng.Run(ctx, prefix+"/g", map[string]any{"cells": []any{"a", "b", "c"}}, nil)
	assert.MustNoError(err)
	assert.Must(assert.Equal(workflow.StatusFailed, outcome.Status))

	_, _, flowID, _, err := keys.ParseFlowKey(originKey)
	assert.MustNoError(err)
	sh, err := accessors.DB(eng).Shard(1)
	assert.MustNoError(err)
	db := sh.DB()
	var cellB, joinChunkB int
	assert.MustNoError(db.QueryRowContext(ctx,
		"SELECT step_id, fan_in_step_id FROM dwarf_steps WHERE flow_id=? AND task_name='Cell' AND fan_out_ordinal=1", flowID).
		Scan(&cellB, &joinChunkB))
	assert.Must(assert.NotZero(joinChunkB))
	_, err = db.ExecContext(ctx, "DELETE FROM dwarf_steps WHERE step_id=?", joinChunkB)
	assert.MustNoError(err)
	_, err = db.ExecContext(ctx, "UPDATE dwarf_steps SET fan_in_step_id=0 WHERE step_id=?", cellB)
	assert.MustNoError(err)
	return originKey
}

// TestForkFrame_AnInnerFrameLeadsToItsBranches pins a sibling's inner fan-out that never converged, copied as a frame
// of its own: one of its arrivals replays and converges it in the fork, and its copy must lead to its branches as its
// source did. With no forward edge it reads as a completed tail, so the fork's final state loses the outer fan-in's
// output, and as its branch's last step, so a fork of the fork is refused.
func TestForkFrame_AnInnerFrameLeadsToItsBranches(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	originKey := innerFrameRun(t, eng, "fif", "")

	forkKey, err := eng.Fork(ctx, failedStepKey(t, eng, originKey, "Chunk"), map[string]any{"fixed": true}, nil)
	assert.MustNoError(err)
	accessors.DrainJanitorKinds(eng, ctx, janitor.JobOrphanRepair)
	out, err := eng.Await(ctx, forkKey)
	assert.MustNoError(err)
	assert.Equal(workflow.StatusCompleted, out.Status)
	assert.Equal(true, stateVal(out.State, "joined"), "JoinCell's output must reach the final state")
	assert.Equal([]any{"a1", "a2", "b1", "b2", "c1", "c2"}, stateVal(out.State, "done"))
	enginetest.AssertInvariants(t, eng)

	// Fork the fork at the re-run chunk: the other cells' last steps, b's converged fan-in among them, are settled.
	var a1 string
	hist, err := eng.History(ctx, forkKey)
	assert.MustNoError(err)
	for _, s := range hist {
		if s.TaskName == "Chunk" && s.Status == workflow.StatusCompleted {
			a1 = s.StepKey
		}
	}
	assert.Must(assert.NotEqual("", a1))
	again, err := eng.Fork(ctx, a1, nil, nil)
	assert.MustNoError(err)
	out, err = eng.Await(ctx, again)
	assert.MustNoError(err)
	assert.Equal(workflow.StatusCompleted, out.Status)
	assert.Equal(true, stateVal(out.State, "joined"))
}

// TestForkFrame_AnInnerFrameInAFailedForkFoldsOnce is the failed counterpart: cell c fails, so the fork fails at
// JoinCell, and the failed cohort's rebuild must fold cell b's writes once - from its converged inner fan-in, not
// also from the inner fan-out's copy.
func TestForkFrame_AnInnerFrameInAFailedForkFoldsOnce(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	originKey := innerFrameRun(t, eng, "fiff", "c")

	forkKey, err := eng.Fork(ctx, failedStepKey(t, eng, originKey, "Chunk"), map[string]any{"fixed": true}, nil)
	assert.MustNoError(err)
	accessors.DrainJanitorKinds(eng, ctx, janitor.JobOrphanRepair)
	out, err := eng.Await(ctx, forkKey)
	assert.MustNoError(err)
	assert.Equal(workflow.StatusFailed, out.Status)
	assert.Equal([]any{"a", "b"}, stateVal(out.State, "seen"))
	enginetest.AssertInvariants(t, eng)
}

// TestFork_AReRaisedPromptIsTheForks pins that a fork re-running a step that interrupts shows the prompt the re-run
// raises, and that the step holds neither the source's prompt nor its name until it asks.
func TestFork_AReRaisedPromptIsTheForks(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	g := workflow.NewGraph("ForkPrompt")
	g.SetURL("Ask", "fpr/ask")
	g.AddTransition("Ask", workflow.End)
	mux.HandleGraph("fpr/g", g)
	inside, release := make(chan struct{}), make(chan struct{})
	mux.HandleTask("fpr/ask", func(ctx context.Context, f *workflow.Flow) error {
		if f.GetString("question") == "second" {
			close(inside)
			<-release
		}
		yield, err := f.Interrupt("approval", map[string]any{"q": f.GetString("question")}, nil)
		if err != nil || yield {
			return err
		}
		return nil
	})
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.MustNoError(eng.Startup(t.Context()))
	open := sync.OnceFunc(func() { close(release) })
	defer open() // ahead of the Shutdown, which waits for the held task

	flowKey, err := eng.Create(ctx, "fpr/g", map[string]any{"question": "first"}, nil)
	assert.MustNoError(err)
	enginetest.AwaitFlowStatus(t, eng, flowKey, workflow.StatusInterrupted, 10*time.Second)
	assert.MustNoError(eng.Terminate(ctx, flowKey, "stop"))
	enginetest.AwaitDrained(t, eng, flowKey, workflow.StatusTerminated, 10*time.Second)

	forkKey, err := eng.Fork(ctx, stepKeyByTask(t, eng, flowKey, "Ask"), map[string]any{"question": "second"}, nil)
	assert.MustNoError(err)
	select {
	case <-inside:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("the fork never ran its step")
	}
	copied, err := eng.Step(ctx, stepKeyByTask(t, eng, forkKey, "Ask"))
	assert.MustNoError(err)
	assert.Equal("", copied.InterruptName)
	assert.Equal(0, copied.InterruptPayload.Len())
	open()
	enginetest.AwaitFlowStatus(t, eng, forkKey, workflow.StatusInterrupted, 10*time.Second)
	assert.Equal("second", enginetest.OnlyPrompt(t, eng, forkKey).Payload.GetString("q"))
}

// TestForkFrame_ACutInTheSecondOfTwoInnerFanOuts pins a cut inside the second of two fan-outs in sequence inside one
// branch. The chain step's lineage passes through the first inner fan-in, whose fold the branch then holds as its
// own: the fork copies the outer and the second inner frame, and the result is the one a run without the failure has.
func TestForkFrame_ACutInTheSecondOfTwoInnerFanOuts(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	g := workflow.NewGraph("ForkSequentialFanOut")
	for _, task := range []string{"Seed", "Open", "X", "JoinX", "Mid", "Y", "JoinY", "JoinOuter"} {
		g.SetURL(task, "fsf/"+task)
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
	assert.MustNoError(g.Validate())
	mux.HandleGraph("fsf/g", g)
	nothing := func(ctx context.Context, f *workflow.Flow) error { return nil }
	for _, task := range []string{"Seed", "Open", "JoinX", "JoinY", "JoinOuter"} {
		mux.HandleTask("fsf/"+task, nothing)
	}
	mux.HandleTask("fsf/X", func(ctx context.Context, f *workflow.Flow) error {
		return f.Set("result", []string{f.GetString("item") + "-x" + f.GetString("x")})
	})
	mux.HandleTask("fsf/Mid", func(ctx context.Context, f *workflow.Flow) error {
		return f.Set("result", append(f.GetStrings("result"), f.GetString("item")+"-mid"))
	})
	mux.HandleTask("fsf/Y", func(ctx context.Context, f *workflow.Flow) error {
		item, y := f.GetString("item"), f.GetString("y")
		if f.GetString("fail") == item+"-y"+y {
			return errors.New("injected failure")
		}
		return f.Set("result", []string{item + "-y" + y})
	})

	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.MustNoError(eng.Startup(t.Context()))

	input := func(fail string) map[string]any {
		return map[string]any{"result": []string{"0"}, "items": []string{"a", "b"}, "xs": []string{"1", "2"},
			"ys": []string{"1", "2"}, "fail": fail}
	}
	_, clean, err := eng.Run(ctx, "fsf/g", input(""), nil)
	assert.MustNoError(err)
	assert.Must(assert.Equal(workflow.StatusCompleted, clean.Status))

	originKey, outcome, err := eng.Run(ctx, "fsf/g", input("b-y2"), nil)
	assert.MustNoError(err)
	assert.Equal(workflow.StatusFailed, outcome.Status)
	forkKey, err := eng.Fork(ctx, failedStepKey(t, eng, originKey, "Y"), map[string]any{"fail": ""}, nil)
	assert.MustNoError(err)
	out, err := eng.Await(ctx, forkKey)
	assert.MustNoError(err)
	assert.Equal(workflow.StatusCompleted, out.Status, out.Error)
	assert.Equal(clean.State.GetStrings("result"), out.State.GetStrings("result"))
	enginetest.AssertInvariants(t, eng)
}
