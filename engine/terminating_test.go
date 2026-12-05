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
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// TestTerminating_TheOperationsOnAStoppingRoot pins what each operation answers about an interrupted root asked to
// terminate, before its tree drains - the janitors run only when the test drives them, so the mark stays where
// Terminate left it. Snapshot, Summary and the open list report it interrupted and Terminating, Snapshot with its
// prompt, and its Fingerprint moves though no step did; Poll returns it not stopped; Resume refuses it with a 409; a Cancel and a second Terminate change nothing, the first
// reason kept; Delete asks for the tree's deletion once it closes, and a second Delete changes nothing. Then the
// stops job drains it: terminated, its task never run again, and the tree deleted.
func TestTerminating_TheOperationsOnAStoppingRoot(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	g := workflow.NewGraph("Stopping")
	g.SetURL("Ask", "stopping/ask")
	g.AddTransition("Ask", workflow.End)
	mux.HandleGraph("stopping/g", g)
	var runs atomic.Int32
	mux.HandleTask("stopping/ask", func(ctx context.Context, f *workflow.Flow) error {
		runs.Add(1)
		_, err := f.Interrupt(map[string]any{"question": "go on?"}, nil)
		return err
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(ctx)))

	fk, err := e.Create(ctx, "stopping/g", nil, nil)
	assert.Must(assert.NoError(err))
	enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusInterrupted, time.Minute)
	shard, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	before, _, err := e.Fingerprint(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Must(assert.NoError(e.Terminate(ctx, fk, "first")))
	after, _, err := e.Fingerprint(ctx, fk)
	if assert.NoError(err) {
		assert.NotEqual(before, after, "a caller polling the fingerprint learns of the mark")
	}

	out, err := e.Snapshot(ctx, fk)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusInterrupted, out.Status)
		assert.True(out.Terminating)
		assert.False(out.Stopped(), "a terminating flow waits for no one")
		assert.Equal("go on?", out.InterruptPayload.GetString("question"), "Snapshot still shows the prompt")
	}
	summary, err := e.Summary(ctx, fk)
	if assert.NoError(err) {
		assert.True(summary.Terminating)
	}
	open, err := e.ListOpen(ctx, workflow.Query{WorkflowURL: "stopping/g", Limit: 10})
	if assert.NoError(err) && assert.Len(open, 1) {
		assert.True(open[0].Terminating)
	}
	pollCtx, cancelPoll := context.WithTimeout(ctx, 200*time.Millisecond)
	polled, err := e.Poll(pollCtx, fk)
	cancelPoll()
	if assert.NoError(err) {
		assert.False(polled.Stopped(), "Poll returns at its deadline")
	}

	assert.Equal(http.StatusConflict, errors.StatusCode(e.Resume(ctx, fk, nil)))
	assert.NoError(e.Cancel(ctx, fk, "second"))
	assert.NoError(e.Terminate(ctx, fk, "third"))
	assert.Equal(1, enginetest.CountRows(t, e, shard, "SELECT COUNT(*) FROM dwarf_flows WHERE flow_id=? AND cancel_reason='first' AND cancel_watermark=0 AND parked=?",
		flowID, stopTerminate), "the mark is as the first Terminate left it")
	assert.NoError(e.Delete(ctx, fk))
	assert.NoError(e.Delete(ctx, fk), "a repeated Delete")
	assert.Equal(1, enginetest.CountRows(t, e, shard, "SELECT COUNT(*) FROM dwarf_flows WHERE flow_id=? AND parked=?",
		flowID, stopTerminate|stopDelete), "the deletion is asked once")

	enginetest.AwaitDrainedKinds(t, e, fk, workflow.StatusTerminated, time.Minute, janitor.JobStops)
	assert.Equal(int32(1), runs.Load(), "the woken step was preempted, not run")
	// Closed, the tree is due for deletion at once - the drains the wait ran may have deleted it already.
	assert.True(enginetest.WaitUntil(t, time.Minute, func() bool {
		e.drainJanitors(ctx)
		return enginetest.CountRows(t, e, shard, "SELECT COUNT(*) FROM dwarf_flows WHERE root_flow_id=?", flowID) == 0
	}), "the tree was never deleted")
}

// TestTerminating_ACancelReadBeforeTheMarkKeepsTheTerminateReason pins Cancel's check of the terminate bit under the
// root's lock. A Terminate that marks the root after Cancel's read of the tree, and before its watermark transaction,
// has its reason in cancel_reason; the watermark write would overwrite it, and the tree would close terminated with
// the Cancel's reason. Held between the two, Cancel finds the bit in its transaction and returns, writing nothing.
func TestTerminating_ACancelReadBeforeTheMarkKeepsTheTerminateReason(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	g := workflow.NewGraph("CancelRace")
	g.SetURL("Ask", "cancelrace/ask")
	g.AddTransition("Ask", workflow.End)
	mux.HandleGraph("cancelrace/g", g)
	mux.HandleTask("cancelrace/ask", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Interrupt(nil, nil)
		return err
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(ctx)))

	fk, err := e.Create(ctx, "cancelrace/g", nil, nil)
	assert.Must(assert.NoError(err))
	enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusInterrupted, time.Minute)
	shard, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))

	seams := e.diags.Seams()
	seams.Break(diagnostics.CheckpointCancelBeforeWatermark)
	defer seams.Resume(diagnostics.CheckpointCancelBeforeWatermark)
	cancelled := make(chan error, 1)
	go func() { cancelled <- e.Cancel(ctx, fk, "cancel") }()
	assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointCancelBeforeWatermark, 10*time.Second*enginetest.TimeoutScale()),
		"Cancel never read the tree"))
	assert.Must(assert.NoError(e.Terminate(ctx, fk, "terminate")))
	seams.Resume(diagnostics.CheckpointCancelBeforeWatermark)
	select {
	case err := <-cancelled:
		assert.NoError(err)
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("Cancel never returned")
	}
	assert.Equal(1, enginetest.CountRows(t, e, shard, "SELECT COUNT(*) FROM dwarf_flows WHERE flow_id=? AND cancel_reason='terminate' AND cancel_watermark=0", flowID),
		"Cancel wrote over the Terminate's mark")

	enginetest.AwaitDrainedKinds(t, e, fk, workflow.StatusTerminated, time.Minute, janitor.JobStops)
	out, err := e.Snapshot(ctx, fk)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusTerminated, out.Status)
		assert.Equal("terminate", out.TerminateReason)
		assert.Equal("", out.CancelReason)
	}
}

// TestTerminating_AWaitPassesAnUnreadablePrompt pins that a wait on a terminating tree does not read the prompt of an
// interrupted root: its leaf's state is made unreadable, so Snapshot, which rebuilds the prompt, fails - and Poll still
// answers not stopped, and an Await parked before the drain returns the close. The drain itself reads no step state.
// It runs woken by the close's local stop signal, and with every signal dropped, so the latch detector's read alone
// wakes it.
func TestTerminating_AWaitPassesAnUnreadablePrompt(t *testing.T) {
	t.Parallel()
	for _, dropWakes := range []bool{false, true} {
		t.Run(map[bool]string{false: "signalled", true: "detected"}[dropWakes], func(t *testing.T) {
			t.Parallel()
			awaitPastAnUnreadablePrompt(t, dropWakes)
		})
	}
}

// awaitPastAnUnreadablePrompt runs one arm of TestTerminating_AWaitPassesAnUnreadablePrompt: dropWakes drops every
// local stop signal.
func awaitPastAnUnreadablePrompt(t *testing.T, dropWakes bool) {
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	g := workflow.NewGraph("Unreadable")
	g.SetURL("Ask", "unreadable/ask")
	g.AddTransition("Ask", workflow.End)
	mux.HandleGraph("unreadable/g", g)
	mux.HandleTask("unreadable/ask", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Interrupt(map[string]any{"question": "go on?"}, nil)
		return err
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(ctx)))

	fk, err := e.Create(ctx, "unreadable/g", nil, nil)
	assert.Must(assert.NoError(err))
	enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusInterrupted, time.Minute)
	shard, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	assert.Must(assert.NoError(e.Terminate(ctx, fk, "stop")))
	sh, err := e.db.Shard(shard)
	assert.Must(assert.NoError(err))
	_, err = sh.DB().ExecContext(ctx, "UPDATE dwarf_steps SET state=? WHERE flow_id=? AND task_name='Ask'", []byte(`{"broken":`), flowID)
	assert.Must(assert.NoError(err))

	_, err = e.Snapshot(ctx, fk)
	assert.Error(err, "Snapshot rebuilds the prompt from the leaf's state")
	pollCtx, cancelPoll := context.WithTimeout(ctx, 200*time.Millisecond)
	polled, err := e.Poll(pollCtx, fk)
	cancelPoll()
	if assert.NoError(err) {
		assert.False(polled.Stopped())
		assert.True(polled.Terminating)
	}

	if dropWakes {
		e.diags.Seams().InjectN(diagnostics.FaultDropSignalStop, 1<<20)
	}
	parked := e.diags.Seams().Waiter(diagnostics.Join(diagnostics.CheckpointAwaitParked, fk))
	awaited := make(chan error, 1)
	var outcome *workflow.FlowOutcome
	go func() {
		awaitCtx, cancel := context.WithTimeout(context.Background(), time.Minute*enginetest.TimeoutScale())
		defer cancel()
		var err error
		outcome, err = e.Await(awaitCtx, fk)
		awaited <- err
	}()
	select {
	case <-parked:
	case err := <-awaited:
		t.Fatalf("Await returned before the drain: %v", err)
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("Await never parked")
	}
	enginetest.AwaitDrainedKinds(t, e, fk, workflow.StatusTerminated, time.Minute, janitor.JobStops)
	select {
	case err := <-awaited:
		if assert.NoError(err) {
			assert.Equal(workflow.StatusTerminated, outcome.Status)
			assert.Equal("stop", outcome.TerminateReason)
		}
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("Await never returned the close")
	}
}

// TestTerminating_ACancelWhoseRootLeftIsANoOp pins that a Cancel whose root closes and leaves the live tables after
// its read of the tree, before its watermark transaction, returns nil as on a closed flow: its transaction locks the
// root first, finds none open, and writes nothing.
func TestTerminating_ACancelWhoseRootLeftIsANoOp(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	g := workflow.NewGraph("CancelGone")
	g.SetURL("Ask", "cancelgone/ask")
	g.AddTransition("Ask", workflow.End)
	mux.HandleGraph("cancelgone/g", g)
	mux.HandleTask("cancelgone/ask", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Interrupt(nil, nil)
		return err
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(ctx)))

	fk, err := e.Create(ctx, "cancelgone/g", nil, nil)
	assert.Must(assert.NoError(err))
	enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusInterrupted, time.Minute)
	shard, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))

	seams := e.diags.Seams()
	seams.Break(diagnostics.CheckpointCancelBeforeWatermark)
	defer seams.Resume(diagnostics.CheckpointCancelBeforeWatermark)
	cancelled := make(chan error, 1)
	go func() { cancelled <- e.Cancel(ctx, fk, "cancel") }()
	assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointCancelBeforeWatermark, 10*time.Second*enginetest.TimeoutScale()),
		"Cancel never read the tree"))
	assert.Must(assert.NoError(e.Terminate(ctx, fk, "terminate")))
	assert.Must(assert.NoError(e.Delete(ctx, fk)))
	enginetest.AwaitDrainedKinds(t, e, fk, workflow.StatusTerminated, time.Minute, janitor.JobStops)
	assert.Must(assert.True(enginetest.WaitUntil(t, time.Minute, func() bool {
		e.drainJanitors(ctx)
		return enginetest.CountRows(t, e, shard, "SELECT COUNT(*) FROM dwarf_flows WHERE root_flow_id=?", flowID) == 0
	}), "the tree was never deleted"))

	seams.Resume(diagnostics.CheckpointCancelBeforeWatermark)
	select {
	case err := <-cancelled:
		assert.NoError(err, "a Cancel of a root that left is a no-op")
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("Cancel never returned")
	}
}

// TestTerminate_TakesNoStepLock pins that Terminate writes the root's row alone. Another transaction holds every step
// row of the tree - the parked caller's and its child's executing step among them - and the child's flow row, and
// Terminate still returns while it holds them: it takes no lock a child's completion, a revive or a spawn holds, so it
// meets none of them in a lock order. The tree then drains once they are let go. PostgreSQL and MySQL, for their row
// locks; SQLite serializes every writer.
func TestTerminate_TakesNoStepLock(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	root := workflow.NewGraph("NoStepLock")
	root.SetURL("Call", "nosteplock/call")
	root.AddTransition("Call", workflow.End)
	mux.HandleGraph("nosteplock/root", root)
	child := workflow.NewGraph("NoStepLockChild")
	child.SetURL("Work", "nosteplock/work")
	child.AddTransition("Work", workflow.End)
	mux.HandleGraph("nosteplock/child", child)
	mux.HandleTask("nosteplock/call", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Subgraph("nosteplock/child", nil, nil)
		return err
	})
	working := make(chan struct{}, 1)
	release := make(chan struct{})
	mux.HandleTask("nosteplock/work", func(ctx context.Context, f *workflow.Flow) error {
		working <- struct{}{}
		select { // taken back by the drain, it runs until it is let go
		case <-release:
		case <-ctx.Done():
		}
		return nil
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	defer close(release) // below the Shutdown defer, so it unwinds first
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(ctx)))
	db := firstShard(e).DB()
	if driver := db.DriverName(); driver != "pgx" && driver != "mysql" && driver != "mariadb" {
		t.Skip("the writers serialize, or plain reads lock, on " + driver)
	}

	fk, err := e.Create(ctx, "nosteplock/root", nil, nil)
	assert.Must(assert.NoError(err))
	select {
	case <-working:
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("the child's task never ran")
	}
	_, _, rootID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	var childID int
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT flow_id FROM dwarf_flows WHERE root_flow_id=? AND flow_id<>?", rootID, rootID).Scan(&childID)))

	// Each table locked on its own: a locking read over a join locks the joined rows too, the root's among them.
	holder, err := db.BeginTx(ctx, nil)
	assert.Must(assert.NoError(err))
	defer holder.Rollback()
	_, err = holder.ExecContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id IN (?, ?) FOR UPDATE", rootID, childID)
	assert.Must(assert.NoError(err))
	_, err = holder.ExecContext(ctx, "SELECT flow_id FROM dwarf_flows WHERE flow_id=? FOR UPDATE", childID)
	assert.Must(assert.NoError(err))

	terminated := make(chan error, 1)
	go func() { terminated <- e.Terminate(ctx, fk, "stop") }()
	select {
	case err := <-terminated:
		assert.NoError(err)
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		holder.Rollback()
		t.Fatal("Terminate waited on a lock the tree's steps hold")
	}
	assert.NoError(holder.Rollback())
	enginetest.AwaitDrainedKinds(t, e, fk, workflow.StatusTerminated, time.Minute, janitor.JobStops)
}

// TestTerminating_TheDetectorWaitsForTheClose pins the latch detector's reading of a terminating tree: an interrupted
// child and its interrupted root, the root asked to terminate, are not stopped as Await means it - settled, each would
// wake its callers at every sweep only to park again - by the recent-stop scan and by the keyed lookup alike, and
// Snapshot of the child reads it Terminating from its root. Once the tree closes, both settle terminated, the child
// with no root to read.
func TestTerminating_TheDetectorWaitsForTheClose(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	root := workflow.NewGraph("Detected")
	root.SetURL("Call", "detected/call")
	root.AddTransition("Call", workflow.End)
	mux.HandleGraph("detected/root", root)
	child := workflow.NewGraph("DetectedChild")
	child.SetURL("Ask", "detected/ask")
	child.AddTransition("Ask", workflow.End)
	mux.HandleGraph("detected/child", child)
	mux.HandleTask("detected/call", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Subgraph("detected/child", nil, nil)
		return err
	})
	mux.HandleTask("detected/ask", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Interrupt(nil, nil)
		return err
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(ctx)))

	fk, err := e.Create(ctx, "detected/root", nil, nil)
	assert.Must(assert.NoError(err))
	enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusInterrupted, time.Minute)
	history, err := e.History(ctx, fk)
	assert.Must(assert.NoError(err))
	childKey := ""
	for _, step := range history {
		if step.TaskName == "Call" {
			childKey = step.SubgraphKey
		}
	}
	assert.Must(assert.NotEqual("", childKey))
	shard, _, rootID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	db := firstShard(e).DB()
	assert.Must(assert.NoError(e.Terminate(ctx, fk, "stop")))
	out, err := e.Snapshot(ctx, childKey)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusInterrupted, out.Status)
		assert.True(out.Terminating, "the child reads its root's mark")
	}

	// The recent-stop scan reads a row its window holds; the keyed lookup, one older.
	for _, age := range []int{0, -3600000} {
		_, err := db.ExecContext(ctx, "UPDATE dwarf_flows SET updated_at=DATE_ADD_MILLIS(NOW_UTC(), ?) WHERE root_flow_id=?", age, rootID)
		assert.Must(assert.NoError(err))
		settled, err := e.resolveStoppedFlows(ctx, shard, []string{fk, childKey})
		assert.NoError(err)
		assert.Len(settled, 0, "a terminating tree's interrupted flows are no stop (aged %dms)", age)
	}

	enginetest.AwaitDrainedKinds(t, e, fk, workflow.StatusTerminated, time.Minute, janitor.JobStops)
	settled, err := e.resolveStoppedFlows(ctx, shard, []string{fk, childKey})
	assert.NoError(err)
	assert.Equal(map[string]string{fk: workflow.StatusTerminated, childKey: workflow.StatusTerminated}, settled)
	out, err = e.Snapshot(ctx, childKey)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusTerminated, out.Status)
		assert.False(out.Terminating)
	}
}

// TestTerminating_ARunningFlowsKeptRecord pins the two readings of a record a running flow keeps - the shape a
// terminating tree's wake leaves, a flow set running with the step it stopped at kept until it closes (wakeChain's
// keepStopped). Forged on a running flow whose second step is held before its interrupt's transaction: while it
// runs, the flow names no stopped task and matches no StoppedTaskName filter, and the interrupt that then lands keeps
// the record rather than replacing it.
func TestTerminating_ARunningFlowsKeptRecord(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	g := workflow.NewGraph("KeptRecord")
	g.SetURL("First", "keptrecord/first")
	g.SetURL("Second", "keptrecord/second")
	g.AddTransitionChain("First", "Second", workflow.End)
	mux.HandleGraph("keptrecord/g", g)
	mux.HandleTask("keptrecord/first", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("keptrecord/second", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Interrupt(nil, nil)
		return err
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(ctx)))
	seams := e.diags.Seams()
	seams.Break(diagnostics.CheckpointBeforeInterruptTx)
	defer seams.Resume(diagnostics.CheckpointBeforeInterruptTx)

	fk, err := e.Create(ctx, "keptrecord/g", nil, nil)
	assert.Must(assert.NoError(err))
	assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointBeforeInterruptTx, 30*time.Second*enginetest.TimeoutScale()),
		"Second never reached its interrupt"))
	_, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	db := firstShard(e).DB()
	_, err = db.ExecContext(ctx, "UPDATE dwarf_flows SET stopped_step_id=(SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name='First') WHERE flow_id=?", flowID, flowID)
	assert.Must(assert.NoError(err))

	listed := func(query workflow.Query) []workflow.FlowSummary {
		query.Search, query.Limit = fk, 10
		flows, err := e.ListOpen(ctx, query)
		assert.NoError(err)
		return flows
	}
	if flows := listed(workflow.Query{}); assert.Len(flows, 1) {
		assert.Equal(workflow.StatusRunning, flows[0].Status)
		assert.Equal("", flows[0].StoppedTaskName, "a running flow names no stopped task")
	}
	assert.Len(listed(workflow.Query{StoppedTaskName: "First"}), 0, "a running flow matches no stopped-task filter")

	seams.Resume(diagnostics.CheckpointBeforeInterruptTx)
	enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusInterrupted, time.Minute)
	if flows := listed(workflow.Query{}); assert.Len(flows, 1) {
		assert.Equal("First", flows[0].StoppedTaskName, "the interrupt kept the record the flow held")
	}
}
