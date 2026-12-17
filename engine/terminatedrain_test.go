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
	"strconv"
	"sync"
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

// drainEngine starts an engine whose janitors run on their own, every 20ms, and walk a stopping tree again 200ms after
// its walk ends: the stops job finds a mark within a round, as in production within its second.
func drainEngine(t *testing.T, mux *hosts.Mux, manual bool) *Engine {
	t.Helper()
	e := NewEngineUnderTest(t.Name())
	t.Cleanup(func() { e.Shutdown(context.Background()) })
	e.SetHost(mux)
	e.janitorManual = manual
	e.janitorIdle = 20 * time.Millisecond
	e.stopBackstop = 200 * time.Millisecond
	if err := e.SetWorkers(8); err != nil {
		t.Fatal(err)
	}
	if err := e.Startup(t.Context()); err != nil {
		t.Fatal(err)
	}
	return e
}

// markTerminating asks the root of rootKey to stop as a Terminate does: stops in its parked bits, the reason, and the
// janitor's work on it due at once.
func markTerminating(t *testing.T, e *Engine, rootKey, reason string, stops int) {
	t.Helper()
	_, _, rootID, _, err := keys.ParseFlowKey(rootKey)
	if err != nil {
		t.Fatal(err)
	}
	sh, err := e.db.Shard(1)
	if err != nil {
		t.Fatal(err)
	}
	_, err = sh.DB().ExecContext(t.Context(),
		"UPDATE dwarf_flows SET parked=?, cancel_reason=?, unpark_after_ms=1, touch=1-touch WHERE flow_id=? AND status NOT IN ('completed', 'failed', 'terminated', 'cancelled')",
		stops, reason, rootID)
	if err != nil {
		t.Fatal(err)
	}
}

// treeRows counts rows of rootKey's tree matching cond, a condition on its flows f, or its steps s when steps.
func treeRows(t *testing.T, e *Engine, rootKey string, steps bool, cond string, args ...any) int {
	t.Helper()
	_, _, rootID, _, err := keys.ParseFlowKey(rootKey)
	if err != nil {
		t.Fatal(err)
	}
	q := "SELECT COUNT(*) FROM dwarf_flows f WHERE f.root_flow_id=? AND " + cond
	if steps {
		q = "SELECT COUNT(*) FROM dwarf_steps s JOIN dwarf_flows f ON f.flow_id=s.flow_id WHERE f.root_flow_id=? AND " + cond
	}
	return enginetest.CountRows(t, e, 1, q, append([]any{rootID}, args...)...)
}

// TestTerminateDrain_ATreeWaitingEverywhereCloses pins the drain of a terminating tree that waits in every way
// dispatch alone would not reach: a branch's successor asleep for an hour, a branch backing off a Retry for an hour,
// a branch calling a subgraph whose two fan-out branches each wait on a human under one caller, and a branch whose task
// is executing and never returns until the test lets it. The stops job makes the sleepers due, wakes the interrupted
// chain from its leaves up, and takes the executing step back from its worker; each step is preempted at its claim,
// and the tree closes from the bottom up: every flow terminated with the root's reason, no error and no final state,
// the root's bits cleared and its tree not stamped for deletion. The worker let go after the close changes nothing.
func TestTerminateDrain_ATreeWaitingEverywhereCloses(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	g := workflow.NewGraph("Drain")
	for _, name := range []string{"Src", "Nap", "NapAfter", "Backoff", "Ask", "Hold", "J"} {
		g.SetURL(name, "drain/"+name)
	}
	g.SetFanIn("J")
	for _, branch := range []string{"Nap", "Backoff", "Ask", "Hold"} {
		g.AddTransition("Src", branch)
	}
	g.AddTransition("Nap", "NapAfter")
	g.AddTransition("NapAfter", "J")
	g.AddTransition("Backoff", "J")
	g.AddTransition("Ask", "J")
	g.AddTransition("Hold", "J")
	g.AddTransition("J", workflow.End)
	mux.HandleGraph("drain/root", g)
	approvals := workflow.NewGraph("Approvals")
	for _, name := range []string{"ASrc", "A1", "A2", "AJ"} {
		approvals.SetURL(name, "drain/"+name)
	}
	approvals.SetFanIn("AJ")
	approvals.AddTransition("ASrc", "A1")
	approvals.AddTransition("ASrc", "A2")
	approvals.AddTransition("A1", "AJ")
	approvals.AddTransition("A2", "AJ")
	approvals.AddTransition("AJ", workflow.End)
	mux.HandleGraph("drain/approvals", approvals)

	noop := func(ctx context.Context, f *workflow.Flow) error { return nil }
	ran := map[string]int{}
	var ranMu sync.Mutex
	count := func(name string, fn func(ctx context.Context, f *workflow.Flow) error) func(ctx context.Context, f *workflow.Flow) error {
		return func(ctx context.Context, f *workflow.Flow) error {
			ranMu.Lock()
			ran[name]++
			ranMu.Unlock()
			return fn(ctx, f)
		}
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	releaseHold := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseHold()
	mux.HandleTask("drain/Src", noop)
	mux.HandleTask("drain/Nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(time.Hour); return nil })
	mux.HandleTask("drain/NapAfter", count("NapAfter", noop))
	mux.HandleTask("drain/Backoff", count("Backoff", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Retry(time.Hour, 1, 0, 0)
		if yield || err != nil {
			return err
		}
		return nil
	}))
	mux.HandleTask("drain/Ask", func(ctx context.Context, f *workflow.Flow) error {
		var out map[string]any
		yield, err := f.Subgraph("drain/approvals", nil, &out)
		if yield || err != nil {
			return err
		}
		return nil
	})
	mux.HandleTask("drain/ASrc", noop)
	ask := count("ask", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Interrupt(map[string]any{"q": "ok?"}, nil)
		if yield || err != nil {
			return err
		}
		return nil
	})
	mux.HandleTask("drain/A1", ask)
	mux.HandleTask("drain/A2", ask)
	mux.HandleTask("drain/AJ", count("AJ", noop))
	mux.HandleTask("drain/Hold", func(ctx context.Context, f *workflow.Flow) error {
		close(entered)
		<-release
		return f.Set("held", true)
	})
	mux.HandleTask("drain/J", count("J", noop))
	e := drainEngine(t, mux, false)

	rootKey, err := e.Create(ctx, "drain/root", nil, nil)
	assert.Must(assert.NoError(err))
	<-entered
	// Every wait in place: the sleeper and the backoff pending and not due, both approvals interrupted.
	deadline := time.Now().Add(time.Minute * enginetest.TimeoutScale())
	for treeRows(t, e, rootKey, true, "s.status='interrupted' AND s.parked_child_flow_id=0") < 2 ||
		treeRows(t, e, rootKey, true, "s.status='pending' AND s.not_before>NOW_UTC()") < 2 {
		if time.Now().After(deadline) {
			t.Fatal("the tree never settled into its waits")
		}
		time.Sleep(10 * time.Millisecond)
	}

	markTerminating(t, e, rootKey, "stop it", stopTerminate)
	enginetest.AwaitFlowStatus(t, e, rootKey, workflow.StatusTerminated, time.Minute)
	var holdStep int
	assert.Must(assert.NoError(firstShard(e).DB().QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE task_name='Hold'").Scan(&holdStep)))
	holdDone := diagnostics.Join(diagnostics.CheckpointClaimedDispatchDone, "1", strconv.Itoa(holdStep))
	before := enginetest.CaptureOutcomes(t, e)
	visits := e.diags.Seams().Visits(holdDone)
	releaseHold()
	enginetest.AwaitVisitCount(t, e.diags.Seams(), visits+1, time.Minute, holdDone)
	assert.Len(enginetest.AssertOutcomesKept(t, e, before), 0, "the late worker changes no outcome")

	out, err := e.Snapshot(ctx, rootKey)
	assert.NoError(err)
	assert.Equal(workflow.StatusTerminated, out.Status)
	assert.Equal("stop it", out.TerminateReason)
	assert.Equal(0, out.State.Len())
	assert.Equal(0, treeRows(t, e, rootKey, true, "s.status NOT IN ('completed', 'failed', 'terminated', 'cancelled')"), "every step closed")
	assert.Equal(2, treeRows(t, e, rootKey, false, "f.status='terminated' AND f.cancel_reason=? AND f.error=''", "stop it"), "the root and its child, terminated with its reason")
	assert.Equal(1, treeRows(t, e, rootKey, false, "f.surgraph_flow_id=0 AND f.parked=0 AND f.unpark_after_ms=0"), "the root's bits cleared, not stamped")
	assert.Equal(0, treeRows(t, e, rootKey, true, "s.task_name='Hold' AND s.status<>'terminated'"), "the executing step was taken back")
	ranMu.Lock()
	assert.Equal(0, ran["NapAfter"]+ran["AJ"]+ran["J"], "no task ran after the mark")
	assert.Equal(1, ran["Backoff"], "the backoff ran once, before the mark")
	assert.Equal(2, ran["ask"], "each approval asked once, before the mark")
	ranMu.Unlock()
	enginetest.AssertInvariants(t, e)
}

// TestTerminateDrain_StepsClosingAfterTheMark pins the closes that need no job: a step whose task was running when the
// mark landed finishes and its writes land, and the flow closes as its stop says. The janitor never runs here.
//   - a trunk step completing into a fan-out: its branches are inserted and preempted at their claims, the cohort
//     resolves as a loss, and the root closes terminated;
//   - a root's last step completing: the root closes terminated, not completed;
//   - a root's step failing for real: the root closes terminated, with no error;
//   - a root asked to be deleted once stopped: it closes terminated, stamped for deletion, and is deleted;
//   - a child's last step completing: the child closes terminated, not completed, and its caller is preempted.
func TestTerminateDrain_StepsClosingAfterTheMark(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		outcome string // what the held task does when let go: "fanout", "complete", "fail"; "child" holds in a subgraph
		stops   int
	}{
		{"completion_into_a_fan_out", "fanout", stopTerminate},
		{"the_roots_last_step_completing", "complete", stopTerminate},
		{"the_roots_step_failing", "fail", stopTerminate},
		{"deleted_once_stopped", "complete", stopTerminate | stopDelete},
		{"a_childs_last_step_completing", "child", stopTerminate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			ctx := t.Context()
			mux := hosts.NewMux()
			var after sync.Map
			var callerRuns atomic.Int32 // the caller's every run, counted at its entry
			g := workflow.NewGraph("Late")
			g.SetURL("Hold", "late/Hold")
			if tc.outcome == "child" {
				// The root calls a child whose one step holds.
				g = workflow.NewGraph("Late")
				g.SetURL("Call", "late/Call")
				g.AddTransition("Call", workflow.End)
				child := workflow.NewGraph("LateChild")
				child.SetURL("Hold", "late/Hold")
				child.AddTransition("Hold", workflow.End)
				mux.HandleGraph("late/child", child)
				mux.HandleTask("late/Call", func(ctx context.Context, f *workflow.Flow) error {
					callerRuns.Add(1)
					var out map[string]any
					yield, err := f.Subgraph("late/child", nil, &out)
					if yield || err != nil {
						return err
					}
					after.Store("Call", true)
					return nil
				})
			} else if tc.outcome == "fanout" {
				for _, name := range []string{"B1", "B2", "B3", "J"} {
					g.SetURL(name, "late/"+name)
				}
				g.SetFanIn("J")
				for _, b := range []string{"B1", "B2", "B3"} {
					g.AddTransition("Hold", b)
					g.AddTransition(b, "J")
				}
				g.AddTransition("J", workflow.End)
			} else {
				g.AddTransition("Hold", workflow.End)
			}
			mux.HandleGraph("late/root", g)
			entered, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			releaseHold := func() { releaseOnce.Do(func() { close(release) }) }
			defer releaseHold()
			mux.HandleTask("late/Hold", func(ctx context.Context, f *workflow.Flow) error {
				close(entered)
				<-release
				if tc.outcome == "fail" {
					return errors.New("boom")
				}
				return f.Set("held", true)
			})
			for _, b := range []string{"B1", "B2", "B3", "J"} {
				mux.HandleTask("late/"+b, func(ctx context.Context, f *workflow.Flow) error {
					after.Store(b, true)
					return nil
				})
			}
			e := drainEngine(t, mux, true)
			rootKey, err := e.Create(ctx, "late/root", nil, nil)
			assert.Must(assert.NoError(err))
			<-entered
			markTerminating(t, e, rootKey, "late", tc.stops)
			releaseHold()
			enginetest.AwaitFlowStatus(t, e, rootKey, workflow.StatusTerminated, time.Minute)
			out, err := e.Snapshot(ctx, rootKey)
			assert.NoError(err)
			assert.Equal("late", out.TerminateReason)
			assert.Equal("", out.Error)
			after.Range(func(k, _ any) bool {
				t.Errorf("task %v ran after the mark", k)
				return true
			})
			if tc.outcome == "fanout" {
				assert.Equal(3, treeRows(t, e, rootKey, true, "s.task_name IN ('B1', 'B2', 'B3') AND s.status='terminated'"), "the branches, preempted")
			}
			if tc.outcome == "child" {
				assert.Equal(1, treeRows(t, e, rootKey, false, "f.surgraph_flow_id<>0 AND f.status='terminated' AND f.cancel_reason='late'"), "the child, terminated")
				assert.Equal(1, treeRows(t, e, rootKey, true, "s.task_name='Hold' AND s.status='completed'"), "its step's completion landed")
				assert.Equal(1, treeRows(t, e, rootKey, true, "s.task_name='Call' AND s.status='terminated'"), "the caller, preempted")
				assert.Equal(int32(1), callerRuns.Load(), "the caller ran once, to spawn its child: preempted after it, it never ran again")
			}
			wantUnpark := 0
			if tc.stops&stopDelete != 0 {
				wantUnpark = 1
			}
			assert.Equal(1, treeRows(t, e, rootKey, false, "f.surgraph_flow_id=0 AND f.parked=0 AND f.unpark_after_ms=?", wantUnpark), "the root's bits cleared")
			enginetest.AssertInvariants(t, e)
			if tc.stops&stopDelete != 0 {
				e.drainJanitors(ctx)
				assert.Equal(0, treeRows(t, e, rootKey, false, "1=1"), "deleted once stopped")
			}
		})
	}
}

// TestTerminateDrain_TheBackstopWalksTheTreeAgain pins the backstop: a step that comes to need the job's work behind
// its walk's position - here a sleep, forged once the walk had passed the step - is reached by the walk the job makes
// again from the start once the backstop has passed. The step is held unclaimable throughout, its lease forged an
// hour out, so only the job moves it.
func TestTerminateDrain_TheBackstopWalksTheTreeAgain(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Idle")
	g.SetURL("Nap", "idle/nap")
	g.SetURL("After", "idle/after")
	g.AddTransition("Nap", "After")
	g.AddTransition("After", workflow.End)
	mux.HandleGraph("idle/root", g)
	mux.HandleTask("idle/nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(time.Hour); return nil })
	mux.HandleTask("idle/after", func(ctx context.Context, f *workflow.Flow) error { return nil })
	e := drainEngine(t, mux, true)
	rootKey, err := e.Create(ctx, "idle/root", nil, nil)
	assert.Must(assert.NoError(err))
	deadline := time.Now().Add(time.Minute * enginetest.TimeoutScale())
	for treeRows(t, e, rootKey, true, "s.task_name='After'") == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the nap never ended")
		}
		time.Sleep(10 * time.Millisecond)
	}
	db := firstShard(e).DB()
	forge := func(notBeforeMs int) {
		_, err := db.ExecContext(ctx, "UPDATE dwarf_steps SET not_before=DATE_ADD_MILLIS(NOW_UTC(), ?), lease_expires=DATE_ADD_MILLIS(NOW_UTC(), 3600000) WHERE task_name='After'", notBeforeMs)
		assert.Must(assert.NoError(err))
	}
	forge(0) // pending and due, which the walk leaves to dispatch
	markTerminating(t, e, rootKey, "", stopTerminate)
	e.drainJanitorKinds(ctx, janitor.JobStops)
	forge(3600000) // a sleep behind the walk's position
	e.drainJanitorKinds(ctx, janitor.JobStops)
	assert.Equal(1, treeRows(t, e, rootKey, true, "s.task_name='After' AND s.not_before>NOW_UTC()"), "behind the walk, the sleep waits for the backstop")
	time.Sleep(2 * e.stopBackstop)
	e.drainJanitorKinds(ctx, janitor.JobStops)
	assert.Equal(0, treeRows(t, e, rootKey, true, "s.task_name='After' AND s.not_before>NOW_UTC()"), "the walk again from the start made it due")
}

// TestTerminateDrain_ALostDeliveryIsTheWedgeSweeps pins who repairs a caller parked on a child that closed without
// settling it, under a terminating root - which only a bug leaves, since a child's close settles its caller in the
// same transaction. Two ways in: the child completes before the Terminate with its revive lost, or its executing step
// is taken back and preempted under the mark, the child closing terminated with its delivery lost. Either way the
// stops job leaves a parked caller to its child, walk after walk, so the root stays open; the wedge sweep settles the
// caller, its claim preempts it, and the root closes - the caller's task never run again.
func TestTerminateDrain_ALostDeliveryIsTheWedgeSweeps(t *testing.T) {
	t.Parallel()
	t.Run("a_revive_lost_before_the_mark", func(t *testing.T) {
		t.Parallel()
		loseDeliveryUnderTheMark(t, diagnostics.FaultSubgraphReviveLost, workflow.StatusCompleted)
	})
	t.Run("a_delivery_lost_under_the_mark", func(t *testing.T) {
		t.Parallel()
		loseDeliveryUnderTheMark(t, diagnostics.FaultDeliverFailureErr, workflow.StatusTerminated)
	})
}

// loseDeliveryUnderTheMark runs one arm of TestTerminateDrain_ALostDeliveryIsTheWedgeSweeps: fault loses the child's
// settling of its caller, and childStatus is how the child closes. A child that completes is let go before the
// Terminate; one that closes terminated is held executing until the drain takes it back.
func loseDeliveryUnderTheMark(t *testing.T, fault, childStatus string) {
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	root := workflow.NewGraph("Lost")
	root.SetURL("Call", "lostdelivery/call")
	root.AddTransition("Call", workflow.End)
	mux.HandleGraph("lostdelivery/root", root)
	child := workflow.NewGraph("LostChild")
	child.SetURL("Work", "lostdelivery/work")
	child.AddTransition("Work", workflow.End)
	mux.HandleGraph("lostdelivery/child", child)
	var calls atomic.Int32
	mux.HandleTask("lostdelivery/call", func(ctx context.Context, f *workflow.Flow) error {
		calls.Add(1)
		_, err := f.Subgraph("lostdelivery/child", nil, nil)
		return err
	})
	hold := make(chan struct{})
	var holdOnce sync.Once
	letGo := func() { holdOnce.Do(func() { close(hold) }) }
	working := make(chan struct{}, 1)
	mux.HandleTask("lostdelivery/work", func(ctx context.Context, f *workflow.Flow) error {
		working <- struct{}{}
		select {
		case <-hold:
		case <-ctx.Done():
		}
		return nil
	})
	e := drainEngine(t, mux, true)
	defer letGo() // a defer runs before drainEngine's Shutdown cleanup, so the held task is let go first

	e.diags.Seams().Inject(fault)
	rootKey, err := e.Create(ctx, "lostdelivery/root", nil, nil)
	assert.Must(assert.NoError(err))
	select {
	case <-working:
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("the child's task never ran")
	}
	childClosed := func() bool {
		return treeRows(t, e, rootKey, false, "f.flow_id<>f.root_flow_id AND f.status='"+childStatus+"'") == 1
	}
	if childStatus == workflow.StatusCompleted {
		letGo()
		assert.Must(assert.True(enginetest.WaitUntil(t, time.Minute, childClosed), "the child never completed"))
	}
	assert.Must(assert.NoError(e.Terminate(ctx, rootKey, "stop")))
	assert.Must(assert.True(enginetest.WaitUntil(t, time.Minute, func() bool {
		e.drainJanitorKinds(ctx, janitor.JobStops)
		return childClosed()
	}), "the child never closed"))
	assertTripped(t, e, fault)

	// Walked again past the backstop, the caller is still left parked on its closed child.
	time.Sleep(2 * e.stopBackstop)
	e.drainJanitorKinds(ctx, janitor.JobStops)
	enginetest.AwaitShardCycles(t, e, 2)
	assert.Equal(1, treeRows(t, e, rootKey, true, "s.task_name='Call' AND s.status='"+workflow.StatusRunning+"' AND s.parked<>0"), "the caller is parked")
	assert.Equal(1, treeRows(t, e, rootKey, false, "f.flow_id=f.root_flow_id AND f.status='"+workflow.StatusRunning+"'"), "the root is open")

	assert.NoError(e.recoverWedgedSubgraphParks(ctx, firstShard(e).DB(), 1, 0))
	enginetest.AwaitDrainedKinds(t, e, rootKey, workflow.StatusTerminated, time.Minute, janitor.JobStops)
	assert.Equal(int32(1), calls.Load(), "the caller ran once, to its spawn")
	assert.Equal(1, treeRows(t, e, rootKey, true, "s.task_name='Call' AND s.status='"+workflow.StatusTerminated+"'"), "the caller was preempted")
	enginetest.AssertInvariants(t, e)
}

// awaitLockWait waits until the database shows a transaction of this test's database waiting on a lock, or done
// delivers first: a writer the test started has reached the row another transaction holds. It skips the test on a
// dialect where the wait cannot be read.
func awaitLockWait(t *testing.T, e *Engine, done <-chan error) (returned bool, err error) {
	t.Helper()
	db := firstShard(e).DB()
	if !readsLockWaits(db.DriverName()) {
		t.Skip("no lock wait to observe on " + db.DriverName())
	}
	deadline := time.Now().Add(30 * time.Second * enginetest.TimeoutScale())
	for {
		select {
		case err := <-done:
			return true, err
		default:
		}
		n, err := lockWaits(t.Context(), db)
		if err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			return false, nil
		}
		if time.Now().After(deadline) {
			t.Fatal("no transaction ever waited on the held row")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestTerminateDrain_ADeleteDuringTheRootsCloseIsKept pins that a terminating root's last loss decides under the
// root's own lock (lockRootStops): a Delete asked while the close is held after its root read waits for the close and
// finds the root closed, so the tree is deleted, not archived. Read without the lock, the Delete lands mid-close and
// returns nil, and the close writes its unpark_after_ms from the bits it read before - the tree is archived.
func TestTerminateDrain_ADeleteDuringTheRootsCloseIsKept(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("DeleteDuringClose")
	g.SetURL("Hold", "deleteduringclose/hold")
	g.AddTransition("Hold", workflow.End)
	mux.HandleGraph("deleteduringclose/root", g)
	hold := newBlocking()
	defer hold.let()
	mux.HandleTask("deleteduringclose/hold", func(ctx context.Context, f *workflow.Flow) error {
		hold.run()
		return errors.New("boom")
	})
	e := drainEngine(t, mux, true)
	if !readsLockWaits(firstShard(e).DB().DriverName()) {
		t.Skip("no lock wait to observe on " + firstShard(e).DB().DriverName())
	}

	fk, err := e.Create(ctx, "deleteduringclose/root", nil, nil)
	assert.Must(assert.NoError(err))
	<-hold.entered
	assert.Must(assert.NoError(e.Terminate(ctx, fk, "stop")))
	seams := e.diags.Seams()
	seams.Break(diagnostics.CheckpointLossRootRead)
	defer seams.Resume(diagnostics.CheckpointLossRootRead)
	hold.let()
	assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointLossRootRead, 10*time.Second*enginetest.TimeoutScale()), "the loss never read its root"))
	deleted := make(chan error, 1)
	go func() { deleted <- e.Delete(ctx, fk) }()
	returned, err := awaitLockWait(t, e, deleted)
	seams.Resume(diagnostics.CheckpointLossRootRead)
	if !returned {
		err = <-deleted
	}
	assert.Must(assert.NoError(err))
	enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusTerminated, time.Minute)
	_, _, rootID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	assert.Equal(1, treeRows(t, e, fk, false, "f.flow_id=? AND f.unpark_after_ms>0", rootID), "the Delete that returned nil is kept: the closed root is stamped for deletion")
}

// TestTerminateDrain_ATakeBackLosesToAParkCommittedFirst pins the take-back's parked=0 (stopSteps): a spawn holds its
// caller parked inside its transaction while the stops job's walk reads the caller running and unparked, and the
// take-back waits on the caller's row. The park commits first and wins: a spawn's park bumps no generation, so without
// the guard the take-back writes the parked caller pending, which nothing claims or recovers, and the tree never closes.
func TestTerminateDrain_ATakeBackLosesToAParkCommittedFirst(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	parent := workflow.NewGraph("TakeBackPark")
	parent.SetURL("Call", "takebackpark/call")
	parent.AddTransition("Call", workflow.End)
	mux.HandleGraph("takebackpark/root", parent)
	child := workflow.NewGraph("TakeBackParkChild")
	child.SetURL("Work", "takebackpark/work")
	child.AddTransition("Work", workflow.End)
	mux.HandleGraph("takebackpark/child", child)
	mux.HandleTask("takebackpark/call", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Subgraph("takebackpark/child", nil, nil)
		return err
	})
	mux.HandleTask("takebackpark/work", noopTask)
	e := drainEngine(t, mux, true)
	if !readsLockWaits(firstShard(e).DB().DriverName()) {
		t.Skip("no lock wait to observe on " + firstShard(e).DB().DriverName())
	}

	seams := e.diags.Seams()
	seams.Break(diagnostics.CheckpointSubgraphSpawnParked)
	defer seams.Resume(diagnostics.CheckpointSubgraphSpawnParked)
	fk, err := e.Create(ctx, "takebackpark/root", nil, nil)
	assert.Must(assert.NoError(err))
	assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointSubgraphSpawnParked, 10*time.Second*enginetest.TimeoutScale()), "the caller never parked"))
	assert.Must(assert.NoError(e.Terminate(ctx, fk, "stop")))
	walked := make(chan error, 1)
	go func() {
		e.drainJanitorKinds(ctx, janitor.JobStops)
		walked <- nil
	}()
	returned, _ := awaitLockWait(t, e, walked)
	seams.Resume(diagnostics.CheckpointSubgraphSpawnParked)
	if !returned {
		<-walked
	}
	enginetest.AwaitDrainedKinds(t, e, fk, workflow.StatusTerminated, time.Minute, janitor.JobStops)
	assert.Zero(treeRows(t, e, fk, true, "s.status='"+workflow.StatusPending+"' AND s.parked<>0"), "no caller left pending and parked")
	enginetest.AssertInvariants(t, e)
}

// TestTerminateDrain_ARevivedCallerTakenBackRunsNoTask pins why the stops job's take-back of an executing step under a
// terminate mark makes it due at once, with no rerun time to wait out: its claim preempts it before load, so no host is
// called while the abandoned run may still be going - a subgraph caller its child revived included, the one step a
// Cancel's claim runs again.
func TestTerminateDrain_ARevivedCallerTakenBackRunsNoTask(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	root := workflow.NewGraph("TerminateRevived")
	root.SetURL("Call", "terminaterevived/call")
	root.AddTransition("Call", workflow.End)
	assert.Must(assert.NoError(root.Validate()))
	mux.HandleGraph("terminaterevived/root", root)
	child := workflow.NewGraph("TerminateRevivedChild")
	child.SetURL("X", "terminaterevived/x")
	child.AddTransition("X", workflow.End)
	assert.Must(assert.NoError(child.Validate()))
	mux.HandleGraph("terminaterevived/child", child)
	afterChild := newBlocking() // the caller's run after its child returned
	defer afterChild.let()
	var c counter
	mux.HandleTask("terminaterevived/call", c.task("Call", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("terminaterevived/child", nil, nil)
		if yield {
			return nil
		}
		afterChild.run()
		return err
	}))
	mux.HandleTask("terminaterevived/x", noopTask)
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "terminaterevived/root", nil, nil)
	assert.Must(assert.NoError(err))
	<-afterChild.entered
	assert.Must(assert.NoError(e.Terminate(ctx, fk, "stopped")))
	r := listedRoot(t, e, fk)
	finishWalk(t, e, r, beginWalk(t, e, r, 4000))

	out, err := e.Await(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusTerminated, out.Status)
	assert.Equal(2, c.of("Call"), "the caller taken back ran its task again")
	afterChild.let()
	enginetest.AssertInvariants(t, e)
}
