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
	"encoding/json"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/cancelmarker"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// recoveringCallerMux serves a root whose Call task calls a child that naps, then runs X - covered once its root is
// stamped, X is preempted and the child closes cancelled - and whose Call routes the child's cancellation to a handler
// that waits on a human, so the root stays open after its child closed.
func recoveringCallerMux(c *counter) *hosts.Mux {
	mux := hosts.NewMux()
	root := workflow.NewGraph("ReasonRoot")
	root.SetURL("Call", "reason2/Call")
	root.SetURL("H", "reason2/H")
	root.AddTransition("Call", workflow.End)
	root.AddTransitionOnError("Call", "H")
	root.AddTransition("H", workflow.End)
	mux.HandleGraph("reason2/root", root)
	child := workflow.NewGraph("ReasonChild")
	child.SetURL("Nap", "reason2/Nap")
	child.SetURL("X", "reason2/X")
	child.AddTransition("Nap", "X")
	child.AddTransition("X", workflow.End)
	mux.HandleGraph("reason2/child", child)
	mux.HandleTask("reason2/Call", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("reason2/child", nil, nil)
		if yield {
			return nil
		}
		return err
	})
	mux.HandleTask("reason2/H", c.task("H", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Interrupt(map[string]any{"q": "after the child"}, nil)
		return err
	}))
	mux.HandleTask("reason2/Nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(time.Hour); return nil })
	mux.HandleTask("reason2/X", c.task("X", noopTask))
	return mux
}

// childKeyOf returns the key of the child flow its root's one subgraph caller called.
func childKeyOf(t *testing.T, e *Engine, rootKey string) string {
	t.Helper()
	hist, err := e.History(t.Context(), rootKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range hist {
		if s.SubgraphKey != "" {
			return s.SubgraphKey
		}
	}
	t.Fatal("no subgraph caller")
	return ""
}

// TestCancelling_AChildClosesWithItsRootsReason pins a cancelled child's reason: it closes cancelled with its root's
// reason written into its own row, so its outcome keeps it when a later Terminate replaces the root's.
func TestCancelling_AChildClosesWithItsRootsReason(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	var c counter
	e := coverageEngine(t, recoveringCallerMux(&c))

	fk, err := e.Create(ctx, "reason2/root", nil, nil)
	assert.Must(assert.NoError(err))
	awaitRows(t, e, fk, 1, "s.task_name='X' AND s.status='pending'", "X never fell asleep")
	stampCancel(t, e, fk, "the cancel's")
	_, err = firstShard(e).DB().ExecContext(ctx, "UPDATE dwarf_steps SET not_before=NOW_UTC(), parked=0 WHERE task_name='X' AND status='pending'")
	assert.Must(assert.NoError(err))
	awaitRows(t, e, fk, 1, "s.task_name='H' AND s.status='interrupted'", "the caller's handler never waited")
	child := childKeyOf(t, e, fk)
	out, err := e.Snapshot(ctx, child)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCancelled, out.Status)
	assert.Equal("the cancel's", out.CancelReason, "the child takes its root's reason")

	assert.NoError(e.Terminate(ctx, fk, "the terminate's"))
	enginetest.AwaitDrained(t, e, fk, workflow.StatusTerminated, time.Minute)
	out, err = e.Snapshot(ctx, child)
	assert.Must(assert.NoError(err))
	assert.Equal("the cancel's", out.CancelReason, "a closed child keeps the cancellation's reason")
	assert.Zero(c.of("X"))
}

// TestCancelling_ALossClosingAsATerminateLandsKeepsTheCancelsReason pins the close's one root read: a child whose
// cohort a completing arrival resolves, its one loss a cancellation, reads its root's bits and reason before a
// Terminate marks the root, and closes cancelled with the Cancel's reason - in its own row and in the error it delivers
// to its caller - not the Terminate's, which a second read would find. Its caller is then preempted terminated, and
// the root closes terminated with the Terminate's reason. Not on SQLite: a held loss transaction holds its one writer,
// which the Terminate waits for.
func TestCancelling_ALossClosingAsATerminateLandsKeepsTheCancelsReason(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	root := workflow.NewGraph("RaceRoot")
	root.SetURL("Call", "race/Call")
	root.AddTransition("Call", workflow.End)
	mux.HandleGraph("race/root", root)
	child := workflow.NewGraph("RaceChild")
	for _, name := range []string{"Src", "Nap", "X", "Y", "J"} {
		child.SetURL(name, "race/"+name)
	}
	child.SetFanIn("J")
	child.AddTransition("Src", "Nap")
	child.AddTransition("Src", "Y")
	child.AddTransition("Nap", "X")
	child.AddTransition("X", "J")
	child.AddTransition("Y", "J")
	child.AddTransition("J", workflow.End)
	mux.HandleGraph("race/child", child)
	y := newBlocking()
	defer y.let()
	var c counter
	mux.HandleTask("race/Call", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("race/child", nil, nil)
		if yield {
			return nil
		}
		return err
	})
	mux.HandleTask("race/Src", noopTask)
	mux.HandleTask("race/Nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(time.Hour); return nil })
	mux.HandleTask("race/X", c.task("X", noopTask))
	mux.HandleTask("race/Y", func(ctx context.Context, f *workflow.Flow) error { y.run(); return nil })
	mux.HandleTask("race/J", c.task("J", noopTask))
	e := coverageEngine(t, mux)
	if firstShard(e).DB().DriverName() == "sqlite" {
		t.Skip("one writer: the held loss holds the Terminate")
	}

	fk, err := e.Create(ctx, "race/root", nil, nil)
	assert.Must(assert.NoError(err))
	<-y.entered
	awaitRows(t, e, fk, 1, "s.task_name='X' AND s.status='pending'", "X never fell asleep")
	stampCancel(t, e, fk, "the cancel's")
	_, err = firstShard(e).DB().ExecContext(ctx, "UPDATE dwarf_steps SET not_before=NOW_UTC(), parked=0 WHERE task_name='X' AND status='pending'")
	assert.Must(assert.NoError(err))
	awaitRows(t, e, fk, 1, "s.task_name='X' AND s.status='"+workflow.StatusCancelled+"'", "X was never preempted")

	// Y, claimed before the stamp and unmarked, completes and its arrival resolves the cohort with X's loss.
	e.diags.Seams().Break(diagnostics.CheckpointLossRootRead)
	y.let()
	assert.Must(assert.True(e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointLossRootRead, 10*time.Second), "the child's loss never read its root"))
	assert.NoError(e.Terminate(ctx, fk, "the terminate's"))
	e.diags.Seams().Resume(diagnostics.CheckpointLossRootRead)

	enginetest.AwaitDrained(t, e, fk, workflow.StatusTerminated, time.Minute)
	out, err := e.Snapshot(ctx, childKeyOf(t, e, fk))
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCancelled, out.Status, "the child decided before the Terminate")
	assert.Equal("the cancel's", out.CancelReason, "with the reason it read with the bits")
	var delivered string
	assert.Must(assert.NoError(firstShard(e).DB().QueryRowContext(ctx, "SELECT subgraph_error FROM dwarf_steps WHERE task_name='Call'").Scan(&delivered)))
	assert.Contains(delivered, "the cancel's", "and delivers that reason to its caller")
	assert.NotContains(delivered, "the terminate's")
	rootOut, err := e.Snapshot(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal("the terminate's", rootOut.TerminateReason)
	assert.Zero(c.of("X"))
	assert.Zero(c.of("J"))
}

// TestCancelling_AwaitWaitsForTheWalkOnACoveredPrompt pins Await under a Cancel's work: a tree interrupted at a step
// the Cancel covers is no stop while the work is due - Poll's outcome is interrupted, Cancelling and not Stopped, the
// same after a JSON round trip, and Summary and the lists report Cancelling - and Await returns once the walk has
// woken the step and the tree has closed.
func TestCancelling_AwaitWaitsForTheWalkOnACoveredPrompt(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("CoveredPrompt")
	g.SetURL("Ask", "coveredprompt/Ask")
	g.AddTransition("Ask", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("coveredprompt/g", g)
	mux.HandleTask("coveredprompt/Ask", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Interrupt(map[string]any{"q": "ok?"}, nil)
		return err
	})
	e := coverageEngine(t, mux)

	fk, out, err := e.Run(ctx, "coveredprompt/g", nil, nil)
	assert.Must(assert.NoError(err))
	assert.Must(assert.Equal(workflow.StatusInterrupted, out.Status))
	stampCancel(t, e, fk, "withdrawn")

	pollCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	out, err = e.Poll(pollCtx, fk)
	cancel()
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusInterrupted, out.Status)
	assert.True(out.Cancelling, "Cancel's work is due")
	assert.False(out.Stopped(), "so the prompt is no stop")
	data, err := json.Marshal(out)
	assert.Must(assert.NoError(err))
	var decoded workflow.FlowOutcome
	assert.Must(assert.NoError(json.Unmarshal(data, &decoded)))
	assert.False(decoded.Stopped(), "nor after a JSON round trip")
	summary, err := e.Summary(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.True(summary.Cancelling)
	open, err := e.ListOpen(ctx, workflow.Query{Limit: 10})
	assert.Must(assert.NoError(err))
	if assert.Len(open, 1) {
		assert.True(open[0].Cancelling)
	}

	awaited := make(chan *workflow.FlowOutcome, 1)
	parked := e.diags.Seams().Waiter(diagnostics.Join(diagnostics.CheckpointAwaitParked, fk)) // armed before the goroutine that trips it
	go func() {
		out, err := e.Await(ctx, fk)
		assert.NoError(err)
		awaited <- out
	}()
	select {
	case <-parked: // the walk then wakes a parked Await, not its first read
	case <-time.After(time.Minute * enginetest.TimeoutScale()):
		t.Fatal("Await never parked")
	}
	root := listedRoot(t, e, fk)
	finishWalk(t, e, root, beginWalk(t, e, root, 4000))
	select {
	case out = <-awaited:
	case <-time.After(time.Minute * enginetest.TimeoutScale()):
		t.Fatal("Await never returned")
	}
	assert.Equal(workflow.StatusCancelled, out.Status, "Await returns the close, not the withdrawn prompt")
	assert.Equal("withdrawn", out.CancelReason)
}

// TestCancelling_AwaitReturnsARecoveredPromptOnceTheWorkEnds pins the other end of the rule: a handler that caught the
// cancellation and waits on its human is no stop while the Cancel's work is still due, and is one once the walk ends it
// - Await then returns the handler's prompt, and nothing is Cancelling. The flow's Fingerprint tells the two apart.
func TestCancelling_AwaitReturnsARecoveredPromptOnceTheWorkEnds(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("RecoveredPrompt")
	for _, name := range []string{"Nap", "A", "H"} {
		g.SetURL(name, "recoveredprompt/"+name)
	}
	g.AddTransition("Nap", "A")
	g.AddTransition("A", workflow.End)
	g.AddTransitionOnError("A", "H")
	g.AddTransition("H", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("recoveredprompt/g", g)
	mux.HandleTask("recoveredprompt/Nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(time.Hour); return nil })
	mux.HandleTask("recoveredprompt/A", noopTask)
	mux.HandleTask("recoveredprompt/H", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Interrupt(map[string]any{"q": "carry on?"}, nil)
		return err
	})
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "recoveredprompt/g", nil, nil)
	assert.Must(assert.NoError(err))
	awaitRows(t, e, fk, 1, "s.task_name='A' AND s.status='pending'", "A never fell asleep")
	stampCancel(t, e, fk, "recovered")
	_, err = firstShard(e).DB().ExecContext(ctx, "UPDATE dwarf_steps SET not_before=NOW_UTC(), parked=0 WHERE task_name='A' AND status='pending'")
	assert.Must(assert.NoError(err))
	awaitRows(t, e, fk, 1, "s.task_name='H' AND s.status='interrupted'", "the handler never waited")

	pollCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	out, err := e.Poll(pollCtx, fk)
	cancel()
	assert.Must(assert.NoError(err))
	assert.True(out.Cancelling && !out.Stopped(), "no stop while the Cancel's work is due")
	before, _, err := e.Fingerprint(ctx, fk)
	assert.Must(assert.NoError(err))

	awaited := make(chan *workflow.FlowOutcome, 1)
	parked := e.diags.Seams().Waiter(diagnostics.Join(diagnostics.CheckpointAwaitParked, fk)) // armed before the goroutine that trips it
	go func() {
		out, err := e.Await(ctx, fk)
		assert.NoError(err)
		awaited <- out
	}()
	select {
	case <-parked: // the walk then wakes a parked Await, not its first read
	case <-time.After(time.Minute * enginetest.TimeoutScale()):
		t.Fatal("Await never parked")
	}
	root := listedRoot(t, e, fk)
	finishWalk(t, e, root, beginWalk(t, e, root, 4000))
	select {
	case out = <-awaited:
	case <-time.After(time.Minute * enginetest.TimeoutScale()):
		t.Fatal("Await never returned")
	}
	assert.Equal(workflow.StatusInterrupted, out.Status, "the handler's prompt is a stop once the work ends")
	assert.False(out.Cancelling)
	assert.Equal("carry on?", out.InterruptPayload.GetString("q"))
	after, _, err := e.Fingerprint(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.NotEqual(before, after, "the work's end changes the Fingerprint")
}

// TestCancelling_TheDetectorWaitsForTheWork pins Await's detector under a Cancel's work: a tree interrupted at a step
// the Cancel covers settles no key as a stop - the recent-stop scan and the keyed lookup alike, a child and its root -
// while the work is due, and settles both once the walk has woken the step and the tree has closed. Settled as stops,
// the keys would wake their callers at every sweep, each only to park again.
func TestCancelling_TheDetectorWaitsForTheWork(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	root := workflow.NewGraph("DetectedCancel")
	root.SetURL("Call", "detectedcancel/call")
	root.AddTransition("Call", workflow.End)
	mux.HandleGraph("detectedcancel/root", root)
	child := workflow.NewGraph("DetectedCancelChild")
	child.SetURL("Ask", "detectedcancel/ask")
	child.AddTransition("Ask", workflow.End)
	mux.HandleGraph("detectedcancel/child", child)
	mux.HandleTask("detectedcancel/call", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Subgraph("detectedcancel/child", nil, nil)
		return err
	})
	mux.HandleTask("detectedcancel/ask", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Interrupt(nil, nil)
		return err
	})
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "detectedcancel/root", nil, nil)
	assert.Must(assert.NoError(err))
	enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusInterrupted, time.Minute)
	childKey := childKeyOf(t, e, fk)
	stampCancel(t, e, fk, "detected")
	out, err := e.Snapshot(ctx, childKey)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusInterrupted, out.Status)
		assert.True(out.Cancelling, "the child reads its root's work")
	}

	// The recent-stop scan reads a row its window holds; the keyed lookup, one older.
	_, _, rootID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	for _, age := range []int{0, -3600000} {
		_, err := firstShard(e).DB().ExecContext(ctx, "UPDATE dwarf_flows SET updated_at=DATE_ADD_MILLIS(NOW_UTC(), ?) WHERE root_flow_id=?", age, rootID)
		assert.Must(assert.NoError(err))
		settled, err := e.resolveStoppedFlows(ctx, 1, []string{fk, childKey})
		assert.NoError(err)
		assert.Len(settled, 0, "a cancelling tree's interrupted flows are no stop (aged %dms)", age)
	}

	walkRoot := listedRoot(t, e, fk)
	finishWalk(t, e, walkRoot, beginWalk(t, e, walkRoot, 4000))
	enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusCancelled, time.Minute)
	settled, err := e.resolveStoppedFlows(ctx, 1, []string{fk, childKey})
	assert.NoError(err)
	assert.Equal(map[string]string{fk: workflow.StatusCancelled, childKey: workflow.StatusCancelled}, settled)
}

// TestCancelling_AForeignCancellationClosesWithTheRootsReason pins the reason a cancelled flow delivers under its root's
// cancel bit: a task returning a cancellation it received from elsewhere, with a reason of its own, closes its flow
// cancelled with the root's reason, in its own row and in the error its caller receives alike.
func TestCancelling_AForeignCancellationClosesWithTheRootsReason(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	root := workflow.NewGraph("ForeignRoot")
	root.SetURL("Call", "foreign/Call")
	root.AddTransition("Call", workflow.End)
	mux.HandleGraph("foreign/root", root)
	child := workflow.NewGraph("ForeignChild")
	child.SetURL("X", "foreign/X")
	child.AddTransition("X", workflow.End)
	mux.HandleGraph("foreign/child", child)
	x := newBlocking()
	defer x.let()
	mux.HandleTask("foreign/Call", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("foreign/child", nil, nil)
		if yield {
			return nil
		}
		return err
	})
	mux.HandleTask("foreign/X", func(ctx context.Context, f *workflow.Flow) error {
		x.run()
		return cancelmarker.New("someone else's")
	})
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "foreign/root", nil, nil)
	assert.Must(assert.NoError(err))
	<-x.entered
	stampCancel(t, e, fk, "the root's")
	x.let()

	out, err := e.Await(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCancelled, out.Status)
	childOut, err := e.Snapshot(ctx, childKeyOf(t, e, fk))
	assert.Must(assert.NoError(err))
	assert.Equal("the root's", childOut.CancelReason)
	var delivered string
	assert.Must(assert.NoError(firstShard(e).DB().QueryRowContext(ctx, "SELECT subgraph_error FROM dwarf_steps WHERE task_name='Call'").Scan(&delivered)))
	assert.Contains(delivered, "the root's", "the caller receives the reason the child records")
	assert.NotContains(delivered, "someone else's")
}
