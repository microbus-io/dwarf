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
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/sequel"
	"github.com/microbus-io/testarossa"
)

// listedRoot reads the root of rootKey as the stops job lists it.
func listedRoot(t *testing.T, e *Engine, rootKey string) janitor.StoppingRoot {
	t.Helper()
	_, _, rootID, _, err := keys.ParseFlowKey(rootKey)
	if err != nil {
		t.Fatal(err)
	}
	r := janitor.StoppingRoot{FlowID: rootID}
	err = firstShard(e).DB().QueryRowContext(t.Context(), "SELECT created_hour, flow_token, parked, cancel_watermark FROM dwarf_flows WHERE flow_id=?",
		rootID).Scan(&r.CreatedHour, &r.Token, &r.Parked, &r.Cutoff)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// beginWalk begins a walk of root as the stops job does, recording the root's stops, and takes its first budget rows.
func beginWalk(t *testing.T, e *Engine, root janitor.StoppingRoot, budget int) *janitor.StopWalk {
	t.Helper()
	walk := &janitor.StopWalk{Parked: root.Parked}
	if _, err := e.stopPass(1)(t.Context(), root, walk, budget); err != nil {
		t.Fatal(err)
	}
	return walk
}

// finishWalk takes walk to its tree's end and returns how many rows it read.
func finishWalk(t *testing.T, e *Engine, root janitor.StoppingRoot, walk *janitor.StopWalk) (read int) {
	t.Helper()
	for walk.Done.IsZero() {
		n, err := e.stopPass(1)(t.Context(), root, walk, 4000)
		if err != nil {
			t.Fatal(err)
		}
		read += n
	}
	return read
}

// rootWork reads the root's janitor work: its due time.
func rootWork(t *testing.T, e *Engine, rootKey string) (unparkAfterMs int) {
	t.Helper()
	_, _, rootID, _, err := keys.ParseFlowKey(rootKey)
	if err != nil {
		t.Fatal(err)
	}
	err = firstShard(e).DB().QueryRowContext(t.Context(), "SELECT unpark_after_ms FROM dwarf_flows WHERE flow_id=?", rootID).Scan(&unparkAfterMs)
	if err != nil {
		t.Fatal(err)
	}
	return unparkAfterMs
}

// awaitRows waits for a count of rootKey's tree's steps matching cond to reach want.
func awaitRows(t *testing.T, e *Engine, rootKey string, want int, cond string, what string) {
	t.Helper()
	deadline := time.Now().Add(time.Minute * enginetest.TimeoutScale())
	for treeRows(t, e, rootKey, true, cond) < want {
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestCancelWalk_WakesTheCoveredWaitsAndLeavesTheExecuting pins the walk's work on the steps a Cancel covers: a sleeper
// made due, an interrupted leaf woken - each then preempted at its claim - and nothing else. A step executing is left
// alone: its task runs once, to its end, and completes as its own. The walk ends by clearing the root's work, its
// cancel bit kept for coverage.
func TestCancelWalk_WakesTheCoveredWaitsAndLeavesTheExecuting(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("CancelWalk")
	for _, name := range []string{"Src", "Nap", "NapAfter", "Ask", "Hold", "J"} {
		g.SetURL(name, "cancelwalk/"+name)
	}
	g.SetFanIn("J")
	for _, branch := range []string{"Nap", "Ask", "Hold"} {
		g.AddTransition("Src", branch)
	}
	g.AddTransition("Nap", "NapAfter")
	g.AddTransition("NapAfter", "J")
	g.AddTransition("Ask", "J")
	g.AddTransition("Hold", "J")
	g.AddTransition("J", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("cancelwalk/g", g)
	hold := newBlocking()
	defer hold.let()
	var c counter
	mux.HandleTask("cancelwalk/Src", noopTask)
	mux.HandleTask("cancelwalk/Nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(time.Hour); return nil })
	mux.HandleTask("cancelwalk/NapAfter", c.task("NapAfter", noopTask))
	mux.HandleTask("cancelwalk/Ask", c.task("Ask", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Interrupt(map[string]any{"q": "ok?"}, nil)
		return err
	}))
	mux.HandleTask("cancelwalk/Hold", c.task("Hold", func(ctx context.Context, f *workflow.Flow) error { hold.run(); return nil }))
	mux.HandleTask("cancelwalk/J", c.task("J", noopTask))
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "cancelwalk/g", nil, nil)
	assert.Must(assert.NoError(err))
	<-hold.entered
	awaitRows(t, e, fk, 1, "s.task_name='NapAfter' AND s.status='pending' AND s.not_before>NOW_UTC()", "NapAfter never fell asleep")
	awaitRows(t, e, fk, 1, "s.task_name='Ask' AND s.status='interrupted'", "Ask never interrupted")
	stampCancel(t, e, fk, "walked")
	root := listedRoot(t, e, fk)
	finishWalk(t, e, root, beginWalk(t, e, root, 4000))

	unpark := rootWork(t, e, fk)
	assert.Zero(unpark, "the walk ends the root's work")
	assert.Equal(1, treeRows(t, e, fk, false, "f.surgraph_flow_id=0 AND (f.parked&2)<>0"), "its cancel bit stays, for coverage")
	assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='Hold' AND s.status='running' AND s.cancelling=0"), "the executing step is left alone")
	hold.let()

	out, err := e.Await(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCancelled, out.Status)
	assert.Equal("walked", out.CancelReason)
	assert.Zero(c.of("NapAfter"), "the sleeper is made due and preempted")
	assert.Equal(1, c.of("Ask"), "the interrupted leaf is woken and preempted, not run again")
	assert.Equal(1, c.of("Hold"), "the executing step is not taken back: its task runs once")
	assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='Hold' AND s.status='"+workflow.StatusCompleted+"' AND s.cancelling=0"), "it completes as its own")
	assert.Zero(c.of("J"), "the cohort resolves on the other branches' cancellations")
	enginetest.AssertInvariants(t, e)
}

// TestCancelWalk_LeavesARecoveredHandlersWaitsAlone pins that the walk acts on covered steps alone: a handler that
// caught the cancellation keeps its own sleep, and its own interrupt waits for its human - neither woken by a walk,
// and the root's work stays cleared.
func TestCancelWalk_LeavesARecoveredHandlersWaitsAlone(t *testing.T) {
	t.Parallel()
	for _, wait := range []string{"sleep", "interrupt"} {
		t.Run(wait, func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			ctx := t.Context()
			mux := hosts.NewMux()
			g := workflow.NewGraph("Recovered")
			for _, name := range []string{"Nap", "A", "H"} {
				g.SetURL(name, "recovered/"+name)
			}
			g.AddTransition("Nap", "A")
			g.AddTransition("A", workflow.End)
			g.AddTransitionOnError("A", "H")
			if wait == "sleep" {
				g.SetURL("After", "recovered/After")
				g.AddTransition("H", "After")
				g.AddTransition("After", workflow.End)
			} else {
				g.AddTransition("H", workflow.End)
			}
			assert.Must(assert.NoError(g.Validate()))
			mux.HandleGraph("recovered/g", g)
			var c counter
			mux.HandleTask("recovered/Nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(time.Hour); return nil })
			mux.HandleTask("recovered/A", c.task("A", noopTask))
			mux.HandleTask("recovered/H", c.task("H", func(ctx context.Context, f *workflow.Flow) error {
				if wait == "sleep" {
					f.Sleep(time.Hour)
					return nil
				}
				_, err := f.Interrupt(map[string]any{"q": "go on?"}, nil)
				return err
			}))
			mux.HandleTask("recovered/After", c.task("After", noopTask))
			e := coverageEngine(t, mux)

			fk, err := e.Create(ctx, "recovered/g", nil, nil)
			assert.Must(assert.NoError(err))
			awaitRows(t, e, fk, 1, "s.task_name='A' AND s.status='pending'", "A never fell asleep")
			stampCancel(t, e, fk, "recover")
			root := listedRoot(t, e, fk)
			finishWalk(t, e, root, beginWalk(t, e, root, 4000))
			if wait == "sleep" {
				awaitRows(t, e, fk, 1, "s.task_name='After' AND s.status='pending'", "the handler's own sleep never began")
			} else {
				awaitRows(t, e, fk, 1, "s.task_name='H' AND s.status='interrupted'", "the handler's own interrupt never parked")
			}
			assert.Zero(c.of("A"), "A is made due and preempted")

			unpark := rootWork(t, e, fk)
			assert.Zero(unpark, "the recovered handler's wait re-arms nothing")
			root = listedRoot(t, e, fk)
			finishWalk(t, e, root, beginWalk(t, e, root, 4000))
			if wait == "sleep" {
				assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='After' AND s.status='pending' AND s.not_before>NOW_UTC()"), "its sleep is left alone")
			} else {
				assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='H' AND s.status='interrupted'"), "its interrupt waits for its human")
			}
			assert.Equal(1, c.of("H"))
		})
	}
}

// TestCancelWalk_ARunningStepsPromptInEitherOrder pins decision 3: a step running when its root is stamped that then
// interrupts makes no progress, whichever comes first. A walk that reaches its prompt after it is raised withdraws it,
// and the step's claim preempts it. A prompt raised after the walk passed waits for its human - the interrupt re-arms
// nothing, so the work stays cleared and the flow rests interrupted - and the Resume's claim preempts it, by its id,
// the resume data never reaching the task.
func TestCancelWalk_ARunningStepsPromptInEitherOrder(t *testing.T) {
	t.Parallel()
	for _, walkFirst := range []bool{false, true} {
		t.Run(map[bool]string{false: "the_walk_withdraws_the_prompt", true: "the_resume_is_preempted"}[walkFirst], func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			ctx := t.Context()
			mux := hosts.NewMux()
			g := workflow.NewGraph("RunningPrompt")
			g.SetURL("A", "runningprompt/A")
			g.AddTransition("A", workflow.End)
			assert.Must(assert.NoError(g.Validate()))
			mux.HandleGraph("runningprompt/g", g)
			a := newBlocking()
			defer a.let()
			var resumed atomic.Bool
			mux.HandleTask("runningprompt/A", func(ctx context.Context, f *workflow.Flow) error {
				a.run()
				var out map[string]any
				yield, err := f.Interrupt(map[string]any{"q": "still there?"}, &out)
				if !yield && err == nil {
					resumed.Store(true)
				}
				return err
			})
			e := coverageEngine(t, mux)

			fk, err := e.Create(ctx, "runningprompt/g", nil, nil)
			assert.Must(assert.NoError(err))
			<-a.entered
			stampCancel(t, e, fk, "either order")
			root := listedRoot(t, e, fk)
			if walkFirst {
				finishWalk(t, e, root, beginWalk(t, e, root, 4000))
				assert.Must(assert.Zero(rootWork(t, e, fk), "the walk ends the root's work"))
				a.let()
				awaitRows(t, e, fk, 1, "s.task_name='A' AND s.status='interrupted'", "A never interrupted")
				assert.Must(assert.Zero(rootWork(t, e, fk), "the interrupt re-arms nothing"))
				pollCtx, cancel := context.WithTimeout(ctx, 10*time.Second*enginetest.TimeoutScale())
				waiting, err := e.Poll(pollCtx, fk)
				cancel()
				assert.Must(assert.NoError(err))
				assert.Equal(workflow.StatusInterrupted, waiting.Status, "the prompt waits for its human")
				assert.False(waiting.Cancelling)
				assert.Must(assert.NoError(e.Resume(ctx, fk, map[string]any{"answer": "yes"})))
			} else {
				a.let()
				awaitRows(t, e, fk, 1, "s.task_name='A' AND s.status='interrupted'", "A never interrupted")
				finishWalk(t, e, root, beginWalk(t, e, root, 4000))
			}

			out, err := enginetest.BoundedAwait(t, e, fk)
			assert.Must(assert.NoError(err))
			assert.Equal(workflow.StatusCancelled, out.Status)
			assert.Equal("either order", out.CancelReason)
			assert.False(resumed.Load(), "the resume data never reaches the task")
			enginetest.AssertInvariants(t, e)
		})
	}
}

// TestCancelWalk_ATerminateAsTheWalkEndsKeepsTheRootListed pins the clear's terminate guard: a Terminate marking the
// root while a Cancel's walk is under way keeps the root listed for its own work, and the tree drains terminated.
func TestCancelWalk_ATerminateAsTheWalkEndsKeepsTheRootListed(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("CancelThenTerminate")
	g.SetURL("A", "canterm/A")
	g.AddTransition("A", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("canterm/g", g)
	a := newBlocking()
	defer a.let()
	mux.HandleTask("canterm/A", func(ctx context.Context, f *workflow.Flow) error { a.run(); return nil })
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "canterm/g", nil, nil)
	assert.Must(assert.NoError(err))
	<-a.entered
	stampCancel(t, e, fk, "cancel first")
	root := listedRoot(t, e, fk)
	walk := beginWalk(t, e, root, 2)
	markTerminating(t, e, fk, "terminate after", stopCancel|stopTerminate)
	finishWalk(t, e, root, walk)
	unpark := rootWork(t, e, fk)
	assert.Equal(1, unpark, "the Terminate keeps the root listed")

	a.let()
	enginetest.AwaitDrained(t, e, fk, workflow.StatusTerminated, time.Minute)
	out, err := e.Snapshot(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal("terminate after", out.TerminateReason)
	enginetest.AssertInvariants(t, e)
}

// TestCancelWalk_EndsAtItsFixedEnd pins the walk's fixed end: steps added to the tree after the walk began, past the
// shard's highest step id it read then, are not read, so a tree growing as fast as it is walked cannot keep the walk
// from its end and the root's work from being cleared.
func TestCancelWalk_EndsAtItsFixedEnd(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Growing")
	g.SetURL("A", "growing/A")
	g.AddTransition("A", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("growing/g", g)
	a := newBlocking()
	defer a.let()
	mux.HandleTask("growing/A", func(ctx context.Context, f *workflow.Flow) error { a.run(); return nil })
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "growing/g", nil, nil)
	assert.Must(assert.NoError(err))
	<-a.entered
	stampCancel(t, e, fk, "grown")
	root := listedRoot(t, e, fk)
	walk := beginWalk(t, e, root, 2)
	const added = 600
	_, flowHour, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	db := firstShard(e).DB()
	for i := range added {
		_, err := db.ExecContext(ctx,
			"INSERT INTO dwarf_steps (flow_id, step_depth, step_token, task_name, task_url, status, time_budget_ms, flow_created_hour)"+
				" VALUES (?, 2, ?, 'Late', 'growing/late', '"+workflow.StatusCompleted+"', 1, ?)", flowID, keys.RandomIdentifier(16), flowHour)
		assert.Must(assert.NoError(err, i))
	}
	read := finishWalk(t, e, root, walk)
	assert.True(read < added, "the walk reads no step past its end", read)
	unpark := rootWork(t, e, fk)
	assert.Zero(unpark, "and ends the root's work")
}

// TestCancelWalk_AWokenLeafLeavesNoRecord pins the Cancel wake's record: a covered interrupted leaf woken by the walk
// takes its flow's record of the stop with it, as Resume's wake does, so when its handler catches the cancellation
// and interrupts in turn, that interrupt is the one the flow records - where a Terminate's wake keeps the record for
// the flow it closes.
func TestCancelWalk_AWokenLeafLeavesNoRecord(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Rerecord")
	g.SetURL("Ask", "rerecord/Ask")
	g.SetURL("H", "rerecord/H")
	g.AddTransition("Ask", workflow.End)
	g.AddTransitionOnError("Ask", "H")
	g.AddTransition("H", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("rerecord/g", g)
	interrupt := func(q string) func(ctx context.Context, f *workflow.Flow) error {
		return func(ctx context.Context, f *workflow.Flow) error {
			_, err := f.Interrupt(map[string]any{"q": q}, nil)
			return err
		}
	}
	mux.HandleTask("rerecord/Ask", interrupt("first"))
	mux.HandleTask("rerecord/H", interrupt("second"))
	e := coverageEngine(t, mux)

	fk, out, err := e.Run(ctx, "rerecord/g", nil, nil)
	assert.Must(assert.NoError(err))
	assert.Must(assert.Equal(workflow.StatusInterrupted, out.Status))
	stampCancel(t, e, fk, "ask again")
	root := listedRoot(t, e, fk)
	finishWalk(t, e, root, beginWalk(t, e, root, 4000))
	awaitRows(t, e, fk, 1, "s.task_name='H' AND s.status='interrupted'", "the handler never interrupted")

	summary, err := e.Summary(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal("H", summary.StoppedTaskName, "the handler's interrupt is the one recorded")
	snap, err := e.Snapshot(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal("second", snap.InterruptPayload.GetString("q"), "and the prompt waiting")
}

// TestCancelWalk_ReadsASharedPredecessorOnce pins the walk's predecessor reads: a step completing before the job marked
// it fans out into branches asleep, every one of which inherits the cancellation from it, and the walk reads that
// predecessor's mark once for the page, not once a branch. Each branch is made due and preempted.
func TestCancelWalk_ReadsASharedPredecessorOnce(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	const width = 50
	mux := hosts.NewMux()
	g := workflow.NewGraph("SharedPredecessor")
	for _, name := range []string{"A", "B", "J"} {
		g.SetURL(name, "sharedpred/"+name)
	}
	g.SetFanIn("J")
	g.AddTransitionForEach("A", "B", "items", "item")
	g.AddTransition("B", "J")
	g.AddTransition("J", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("sharedpred/g", g)
	a := newBlocking()
	defer a.let()
	var c counter
	mux.HandleTask("sharedpred/A", func(ctx context.Context, f *workflow.Flow) error {
		a.run()
		f.Sleep(time.Hour)
		return nil
	})
	mux.HandleTask("sharedpred/B", c.task("B", noopTask))
	mux.HandleTask("sharedpred/J", c.task("J", noopTask))
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "sharedpred/g", map[string]any{"items": make([]int, width)}, nil)
	assert.Must(assert.NoError(err))
	<-a.entered
	stampCancel(t, e, fk, "fanned out")
	a.let()
	awaitRows(t, e, fk, width, "s.task_name='B' AND s.status='pending' AND s.not_before>NOW_UTC()", "the branches never fell asleep")
	root := listedRoot(t, e, fk)
	read := finishWalk(t, e, root, &janitor.StopWalk{Parked: root.Parked})
	// The walk's ends (2), the root flow's steps (A and the branches), the next-flow probe (1) and A's mark (1).
	assert.Equal(2+1+width+1+1, read, "the shared predecessor is read once")

	out, err := e.Await(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCancelled, out.Status)
	assert.Zero(c.of("B"), "every branch inherits the cancellation")
	assert.Zero(c.of("J"))
}

// TestCancelWalk_APartialWakeThroughASharedCaller pins the walk's wake through a caller shared by two interrupted
// leaves, one covered and one a recovered handler's: the covered leaf is woken and preempted, and the chain, woken from
// that leaf up, leaves the caller and the root interrupted on the handler's prompt, which Snapshot reports and Resume
// reaches. Waking every leaf's chain whole would run the root with the handler still waiting, and every Resume would
// then be a 409.
func TestCancelWalk_APartialWakeThroughASharedCaller(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	root := workflow.NewGraph("SharedCallerRoot")
	root.SetURL("Call", "sharedcaller/Call")
	root.AddTransition("Call", workflow.End)
	assert.Must(assert.NoError(root.Validate()))
	mux.HandleGraph("sharedcaller/root", root)
	child := workflow.NewGraph("SharedCallerChild")
	for _, name := range []string{"Src", "Ask", "Nap", "Y", "H", "J"} {
		child.SetURL(name, "sharedcaller/"+name)
	}
	child.SetFanIn("J")
	child.AddTransition("Src", "Ask")
	child.AddTransition("Src", "Nap")
	child.AddTransition("Ask", "J")
	child.AddTransition("Nap", "Y")
	child.AddTransition("Y", "J")
	child.AddTransitionOnError("Y", "H")
	child.AddTransition("H", "J")
	child.AddTransition("J", workflow.End)
	assert.Must(assert.NoError(child.Validate()))
	mux.HandleGraph("sharedcaller/child", child)
	var c counter
	interrupt := func(q string) func(ctx context.Context, f *workflow.Flow) error {
		return func(ctx context.Context, f *workflow.Flow) error {
			_, err := f.Interrupt(map[string]any{"q": q}, nil)
			return err
		}
	}
	mux.HandleTask("sharedcaller/Call", c.task("Call", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("sharedcaller/child", nil, nil)
		if yield {
			return nil
		}
		return err
	}))
	mux.HandleTask("sharedcaller/Src", noopTask)
	mux.HandleTask("sharedcaller/Ask", c.task("Ask", interrupt("covered")))
	mux.HandleTask("sharedcaller/Nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(time.Hour); return nil })
	mux.HandleTask("sharedcaller/Y", c.task("Y", noopTask))
	mux.HandleTask("sharedcaller/H", c.task("H", interrupt("recovered")))
	mux.HandleTask("sharedcaller/J", c.task("J", noopTask))
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "sharedcaller/root", nil, nil)
	assert.Must(assert.NoError(err))
	awaitRows(t, e, fk, 1, "s.task_name='Ask' AND s.status='interrupted'", "Ask never interrupted")
	awaitRows(t, e, fk, 1, "s.task_name='Y' AND s.status='pending' AND s.not_before>NOW_UTC()", "Y never fell asleep")
	stampCancel(t, e, fk, "partly")
	// Y, covered, made due as the stops job would and preempted at its claim: its handler interrupts, uncovered.
	_, err = firstShard(e).DB().ExecContext(ctx, "UPDATE dwarf_steps SET not_before=NOW_UTC(), parked=0 WHERE task_name='Y' AND status='pending'")
	assert.Must(assert.NoError(err))
	awaitRows(t, e, fk, 1, "s.task_name='H' AND s.status='interrupted'", "the handler never interrupted")

	walkRoot := listedRoot(t, e, fk)
	finishWalk(t, e, walkRoot, beginWalk(t, e, walkRoot, 4000))
	awaitRows(t, e, fk, 1, "s.task_name='Ask' AND s.status='"+workflow.StatusCancelled+"'", "the covered leaf was never preempted")

	snap, err := e.Snapshot(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusInterrupted, snap.Status, "the root waits on the handler")
	assert.Equal("recovered", snap.InterruptPayload.GetString("q"), "and reports its prompt")
	assert.NoError(e.Resume(ctx, fk, map[string]any{"a": "yes"}), "Resume reaches the handler")

	out, err := e.Await(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCancelled, out.Status, "the covered branch's loss cancels the child, and the covered caller with it")
	assert.Equal(1, c.of("Ask"), "the covered leaf is preempted, not run again")
	assert.Zero(c.of("Y"))
	assert.Equal(2, c.of("H"), "the handler runs again on its answer")
	enginetest.AssertInvariants(t, e)
}

// TestCancelWalk_KeepsAPageAndItsPredecessorsInTheBudget pins the page's size: steps that each inherit from a
// predecessor of their own cost the walk a predecessor row apiece, read after their page, so a round's walk sizes its
// page at half of what is left and its reads stay within the round's budget.
func TestCancelWalk_KeepsAPageAndItsPredecessorsInTheBudget(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("OwnPredecessors")
	g.SetURL("A", "ownpred/A")
	g.AddTransition("A", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("ownpred/g", g)
	a := newBlocking()
	defer a.let()
	mux.HandleTask("ownpred/A", func(ctx context.Context, f *workflow.Flow) error { a.run(); return nil })
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "ownpred/g", nil, nil)
	assert.Must(assert.NoError(err))
	<-a.entered
	_, flowHour, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	db := firstShard(e).DB()
	// Forty completed steps at or under the cutoff, each the predecessor of one asleep above it. The sleepers hold a
	// lease running an hour, so dispatch cannot claim them once the walk makes them due: what the walk did is what the
	// test reads.
	const pairs = 40
	insert := func(status string, predecessor int, sleeping bool) int {
		notBefore, lease := "NOW_UTC()", "NOW_UTC()"
		if sleeping {
			notBefore, lease = "DATE_ADD_MILLIS(NOW_UTC(), 3600000)", "DATE_ADD_MILLIS(NOW_UTC(), 3600000)"
		}
		var id int64
		err := db.Transact(ctx, func(tx *sequel.Tx) error {
			b := newTxBatch(ctx, tx)
			queueInsertID(b, "step_id", func(v int64) { id = v },
				"INSERT INTO dwarf_steps (flow_id, step_depth, step_token, task_name, task_url, status, time_budget_ms, flow_created_hour, predecessor_id, not_before, lease_expires)"+
					" VALUES (?, 2, ?, 'Pair', 'ownpred/pair', ?, 1, ?, ?, "+notBefore+", "+lease+")", flowID, keys.RandomIdentifier(16), status, flowHour, predecessor)
			return b.flush()
		})
		assert.Must(assert.NoError(err))
		return int(id)
	}
	sources := make([]int, pairs)
	for i := range sources {
		sources[i] = insert(workflow.StatusCompleted, 0, false)
	}
	stampCancel(t, e, fk, "own predecessors")
	for _, src := range sources {
		insert(workflow.StatusPending, src, true)
	}

	root := listedRoot(t, e, fk)
	walk := &janitor.StopWalk{Parked: root.Parked}
	const budget = 30
	for walk.Done.IsZero() {
		read, err := e.stopPass(1)(ctx, root, walk, budget)
		assert.Must(assert.NoError(err))
		assert.True(read <= budget, "a round's walk stays within its budget", read)
	}
	assert.Equal(pairs, treeRows(t, e, fk, true, "s.task_name='Pair' AND s.status='pending' AND s.not_before<=NOW_UTC()"), "every inheriting sleeper is made due")
}

// TestCancelWalk_LeavesARevivedCallersRerunTime pins the walk's skip of a subgraph caller its child revived. Taken back
// while its run after the child may still be running at the remote, the caller waits for its rerun time; covered, its
// claim runs its task again, held, so a walk that made it due would overlap the two runs. The walk leaves it; once its
// rerun time passes, the caller runs once more holding the cancellation, and takes it.
func TestCancelWalk_LeavesARevivedCallersRerunTime(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	root := workflow.NewGraph("RevivedCaller")
	root.SetURL("Call", "revivedcaller/call")
	root.AddTransition("Call", workflow.End)
	assert.Must(assert.NoError(root.Validate()))
	mux.HandleGraph("revivedcaller/root", root)
	child := workflow.NewGraph("RevivedChild")
	child.SetURL("X", "revivedcaller/x")
	child.AddTransition("X", workflow.End)
	assert.Must(assert.NoError(child.Validate()))
	mux.HandleGraph("revivedcaller/child", child)
	afterChild := newBlocking() // the caller's first run after its child returned
	defer afterChild.let()
	var c counter
	mux.HandleTask("revivedcaller/call", c.task("Call", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("revivedcaller/child", nil, nil)
		if yield {
			return nil
		}
		afterChild.run()
		return err
	}))
	mux.HandleTask("revivedcaller/x", noopTask)
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "revivedcaller/root", nil, nil)
	assert.Must(assert.NoError(err))
	<-afterChild.entered
	// Taken back as a gone owner's step is: pending until its rerun time, an hour off and so parked, its generation new.
	db := firstShard(e).DB()
	res, err := db.ExecContext(ctx, "UPDATE dwarf_steps SET status=?, lease_seq=lease_seq+1, not_before=DATE_ADD_MILLIS(NOW_UTC(), 3600000), parked=?, lease_expires=NOW_UTC()"+
		" WHERE task_name='Call' AND subgraph_done=1 AND status='"+workflow.StatusRunning+"'", workflow.StatusPending, parkedAsleep)
	assert.Must(assert.NoError(err))
	n, _ := res.RowsAffected()
	assert.Must(assert.Equal(int64(1), n, "the revived caller was not running"))

	stampCancel(t, e, fk, "walked")
	r := listedRoot(t, e, fk)
	finishWalk(t, e, r, beginWalk(t, e, r, 4000))
	assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='Call' AND s.status='"+workflow.StatusPending+"' AND s.not_before>DATE_ADD_MILLIS(NOW_UTC(), 1800000)"),
		"the walk made the revived caller due before its rerun time")
	assert.Equal(2, c.of("Call"), "the caller ran again before its rerun time")

	afterChild.let() // the abandoned run returns, its writes fenced
	_, err = db.ExecContext(ctx, "UPDATE dwarf_steps SET not_before=NOW_UTC(), parked=? WHERE task_name='Call' AND status=?", parkedNone, workflow.StatusPending)
	assert.Must(assert.NoError(err))
	out, err := e.Await(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCancelled, out.Status)
	assert.Equal("walked", out.CancelReason)
	assert.Equal(3, c.of("Call"), "it spawns, runs after its child, and runs once more held")
	enginetest.AssertInvariants(t, e)
}
