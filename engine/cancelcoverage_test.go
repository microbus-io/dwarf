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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
	"github.com/microbus-io/testarossa"
)

// stampCancel marks the root of rootKey cancelling: the cancel bit, the shard's highest step id as its cutoff, the
// reason, and the janitor's work due at once, its generation raised. It returns the cutoff.
func stampCancel(t *testing.T, e *Engine, rootKey, reason string) (cutoff int) {
	t.Helper()
	_, _, rootID, _, err := keys.ParseFlowKey(rootKey)
	if err != nil {
		t.Fatal(err)
	}
	db := firstShard(e).DB()
	cutoff, err = highestID(t.Context(), db, "dwarf_steps", "step_id")
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(t.Context(),
		"UPDATE dwarf_flows SET cancel_watermark=?, cancel_reason=?, unpark_after_ms=1, unpark_seq=unpark_seq+1, touch=1-touch,"+
			" parked=parked|"+strconv.Itoa(stopCancel)+" WHERE flow_id=? AND status NOT IN ('completed', 'failed', 'terminated', 'cancelled')",
		cutoff, reason, rootID)
	if err != nil {
		t.Fatal(err)
	}
	return cutoff
}

// blocking is a task that signals entered and waits for release, once: a later run returns at once.
type blocking struct {
	entered, release chan struct{}
	once             sync.Once
	runs             int
	mu               sync.Mutex
}

func newBlocking() *blocking {
	return &blocking{entered: make(chan struct{}), release: make(chan struct{})}
}

// run counts the run, and blocks the first until released.
func (b *blocking) run() int {
	b.mu.Lock()
	b.runs++
	n := b.runs
	b.mu.Unlock()
	if n == 1 {
		close(b.entered)
		<-b.release
	}
	return n
}

// let releases the first run.
func (b *blocking) let() { b.once.Do(func() { close(b.release) }) }

// counter counts the runs of tasks by name.
type counter struct {
	mu   sync.Mutex
	runs map[string]int
}

func (c *counter) task(name string, fn func(ctx context.Context, f *workflow.Flow) error) func(ctx context.Context, f *workflow.Flow) error {
	return func(ctx context.Context, f *workflow.Flow) error {
		c.mu.Lock()
		if c.runs == nil {
			c.runs = map[string]int{}
		}
		c.runs[name]++
		c.mu.Unlock()
		return fn(ctx, f)
	}
}

func (c *counter) of(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.runs[name]
}

// coverageEngine starts an engine on mux whose janitors run only when driven: the cancellation reaches what these
// tests pin through dispatch alone.
func coverageEngine(t *testing.T, mux *hosts.Mux) *Engine {
	t.Helper()
	e := NewEngineUnderTest(t.Name())
	t.Cleanup(func() { e.Shutdown(context.Background()) })
	e.SetHost(mux)
	if err := e.Startup(t.Context()); err != nil {
		t.Fatal(err)
	}
	return e
}

func noopTask(ctx context.Context, f *workflow.Flow) error { return nil }

// TestCancelCoverage_AStepCompletedBeforeTheMarkPassesItOn pins inheritance at the claim: a step running when its root
// is stamped, and completing unmarked, inserts its successor above the cutoff - unmarked, asleep here until the test
// makes it due - and the successor, its predecessor at or under the cutoff and uncovered, inherits the cancellation at
// its claim: preempted unrun, to its handler when it has one - the handler, its predecessor covered, runs - and failed
// cancelled with the root's reason when it has none.
func TestCancelCoverage_AStepCompletedBeforeTheMarkPassesItOn(t *testing.T) {
	t.Parallel()
	for _, handled := range []bool{false, true} {
		t.Run(map[bool]string{false: "no_handler", true: "handler"}[handled], func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			ctx := t.Context()
			mux := hosts.NewMux()
			g := workflow.NewGraph("Inherit")
			g.SetURL("A", "inherit/A")
			g.SetURL("B", "inherit/B")
			g.AddTransition("A", "B")
			g.AddTransition("B", workflow.End)
			if handled {
				g.SetURL("H", "inherit/H")
				g.AddTransitionOnError("B", "H")
				g.AddTransition("H", workflow.End)
			}
			assert.Must(assert.NoError(g.Validate()))
			mux.HandleGraph("inherit/g", g)
			a := newBlocking()
			defer a.let()
			var c counter
			mux.HandleTask("inherit/A", func(ctx context.Context, f *workflow.Flow) error { a.run(); f.Sleep(time.Hour); return nil })
			mux.HandleTask("inherit/B", c.task("B", noopTask))
			mux.HandleTask("inherit/H", c.task("H", func(ctx context.Context, f *workflow.Flow) error {
				var te errors.TracedError
				_, _ = f.Get("onErr", &te)
				f.SetBool("cancelled", workflow.IsCancelled(&te))
				f.SetString("caught", te.Error())
				return nil
			}))
			e := coverageEngine(t, mux)

			fk, err := e.Create(ctx, "inherit/g", nil, nil)
			assert.Must(assert.NoError(err))
			<-a.entered
			stampCancel(t, e, fk, "stop now")
			a.let()
			deadline := time.Now().Add(time.Minute * enginetest.TimeoutScale())
			for treeRows(t, e, fk, true, "s.task_name='B' AND s.status='pending'") == 0 {
				if time.Now().After(deadline) {
					t.Fatal("B was never inserted")
				}
				time.Sleep(10 * time.Millisecond)
			}
			assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='B' AND s.cancelling=0"), "B is inserted unmarked: its claim decides")
			_, err = firstShard(e).DB().ExecContext(ctx, "UPDATE dwarf_steps SET not_before=NOW_UTC() WHERE task_name='B' AND status='pending'")
			assert.Must(assert.NoError(err))

			out, err := e.Await(ctx, fk)
			assert.Must(assert.NoError(err))
			assert.Zero(c.of("B"), "B inherits the cancellation and is preempted")
			if handled {
				assert.Equal(workflow.StatusCompleted, out.Status, "the handler recovers")
				assert.Equal(1, c.of("H"))
				assert.True(out.State.GetBool("cancelled"), "the handler receives a cancellation")
				assert.Contains(out.State.GetString("caught"), "stop now")
				assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='B' AND s.cancelling=1"), "B's completion records the claim's verdict")
			} else {
				assert.Equal(workflow.StatusCancelled, out.Status)
				assert.Equal("stop now", out.CancelReason)
			}
		})
	}
}

// TestCancelCoverage_APendingStepAtOrUnderTheCutoffIsPreempted pins coverage by id: a step that existed when its root
// was stamped - asleep, here, made due as the stops job makes it - is preempted at its claim, unrun.
func TestCancelCoverage_APendingStepAtOrUnderTheCutoffIsPreempted(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Asleep")
	g.SetURL("Nap", "asleep/nap")
	g.SetURL("After", "asleep/after")
	g.AddTransition("Nap", "After")
	g.AddTransition("After", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("asleep/g", g)
	var c counter
	mux.HandleTask("asleep/nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(time.Hour); return nil })
	mux.HandleTask("asleep/after", c.task("After", noopTask))
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "asleep/g", nil, nil)
	assert.Must(assert.NoError(err))
	deadline := time.Now().Add(time.Minute * enginetest.TimeoutScale())
	for treeRows(t, e, fk, true, "s.task_name='After' AND s.status='pending'") == 0 {
		if time.Now().After(deadline) {
			t.Fatal("After was never inserted")
		}
		time.Sleep(10 * time.Millisecond)
	}
	stampCancel(t, e, fk, "no more naps")
	_, err = firstShard(e).DB().ExecContext(ctx, "UPDATE dwarf_steps SET not_before=NOW_UTC() WHERE task_name='After' AND status='pending'")
	assert.Must(assert.NoError(err))

	out, err := e.Await(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCancelled, out.Status)
	assert.Equal("no more naps", out.CancelReason)
	assert.Zero(c.of("After"))
}

// TestCancelCoverage_AMarkReadWithAnOlderRootReadsTheRootAgain pins the claim's re-read of its root: a step whose claim
// reads it marked and its root without the cancel bit - as a PostgreSQL claim does when it re-checks a row the stops job
// marked while its root join keeps a snapshot from before the Cancel - takes the cancellation with the root's reason,
// read again. The test forges that read: B is marked while its root carries no bit, and the root is stamped once B's
// claim has read both rows. Without the re-read, B's handler receives a cancellation with no reason.
func TestCancelCoverage_AMarkReadWithAnOlderRootReadsTheRootAgain(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("SplitRead")
	g.SetURL("A", "splitread/A")
	g.SetURL("B", "splitread/B")
	g.SetURL("H", "splitread/H")
	g.AddTransition("A", "B")
	g.AddTransition("B", workflow.End)
	g.AddTransitionOnError("B", "H")
	g.AddTransition("H", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("splitread/g", g)
	var c counter
	mux.HandleTask("splitread/A", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(time.Hour); return nil })
	mux.HandleTask("splitread/B", c.task("B", noopTask))
	mux.HandleTask("splitread/H", c.task("H", func(ctx context.Context, f *workflow.Flow) error {
		var te errors.TracedError
		_, _ = f.Get("onErr", &te)
		f.SetBool("cancelled", workflow.IsCancelled(&te))
		f.SetString("caught", te.Error())
		return nil
	}))
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "splitread/g", nil, nil)
	assert.Must(assert.NoError(err))
	deadline := time.Now().Add(time.Minute * enginetest.TimeoutScale())
	for treeRows(t, e, fk, true, "s.task_name='B' AND s.status='pending'") == 0 {
		if time.Now().After(deadline) {
			t.Fatal("B was never inserted")
		}
		time.Sleep(10 * time.Millisecond)
	}
	db := firstShard(e).DB()
	var bID int
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE task_name='B'").Scan(&bID)))
	claimRead := diagnostics.Join(diagnostics.CheckpointClaimRead, strconv.Itoa(firstShard(e).Index()), strconv.Itoa(bID))
	seams := e.diags.Seams()
	seams.Break(claimRead)
	defer seams.Resume(claimRead)
	_, err = db.ExecContext(ctx, "UPDATE dwarf_steps SET cancelling=1, not_before=NOW_UTC() WHERE step_id=?", bID)
	assert.Must(assert.NoError(err))
	assert.Must(assert.True(seams.WaitTimeout(ctx, claimRead, 10*time.Second*enginetest.TimeoutScale()), "B was never claimed"))
	stampCancel(t, e, fk, "read again")
	seams.Resume(claimRead)

	out, err := e.Await(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, out.Status, "B's handler recovers the flow")
	assert.Zero(c.of("B"), "B is preempted")
	assert.True(out.State.GetBool("cancelled"))
	assert.Contains(out.State.GetString("caught"), "read again", "the handler receives the root's reason")
}

// TestCancelCoverage_AChildStepInheritsAndItsCallerTakesTheCancellation pins coverage in a child flow: a child step
// completing unmarked passes the cancellation to its successor, which inherits it at its claim and is preempted with
// the root's reason, the child closes cancelled, and its caller - at or under the cutoff - is revived holding the
// cancellation and takes it on its own handler. Returned, the cancellation is the caller's error; swallowed, the
// caller completes covered, and its completion write, which records the claim's verdict, reroutes it - where unrecorded
// the cancellation would pass over the caller to the step after it.
func TestCancelCoverage_AChildStepInheritsAndItsCallerTakesTheCancellation(t *testing.T) {
	t.Parallel()
	for _, swallow := range []bool{false, true} {
		t.Run(map[bool]string{false: "caller_returns_it", true: "caller_swallows_it"}[swallow], func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			ctx := t.Context()
			mux := hosts.NewMux()
			root := workflow.NewGraph("ChildRoot")
			for _, name := range []string{"Call", "After", "H"} {
				root.SetURL(name, "childcov/"+name)
			}
			root.AddTransition("Call", "After")
			root.AddTransitionOnError("Call", "H")
			root.AddTransition("After", workflow.End)
			root.AddTransition("H", workflow.End)
			assert.Must(assert.NoError(root.Validate()))
			mux.HandleGraph("childcov/root", root)
			child := workflow.NewGraph("Child")
			child.SetURL("X", "childcov/x")
			child.SetURL("Y", "childcov/y")
			child.AddTransition("X", "Y")
			child.AddTransition("Y", workflow.End)
			assert.Must(assert.NoError(child.Validate()))
			mux.HandleGraph("childcov/child", child)
			x := newBlocking()
			defer x.let()
			var c counter
			mux.HandleTask("childcov/Call", c.task("Call", func(ctx context.Context, f *workflow.Flow) error {
				yield, err := f.Subgraph("childcov/child", nil, nil)
				if yield {
					return nil
				}
				if swallow {
					return nil
				}
				return err
			}))
			mux.HandleTask("childcov/After", c.task("After", noopTask))
			mux.HandleTask("childcov/H", c.task("H", func(ctx context.Context, f *workflow.Flow) error {
				var te errors.TracedError
				_, _ = f.Get("onErr", &te)
				f.SetBool("cancelled", workflow.IsCancelled(&te))
				f.SetString("caught", te.Error())
				return nil
			}))
			mux.HandleTask("childcov/x", func(ctx context.Context, f *workflow.Flow) error { x.run(); return nil })
			mux.HandleTask("childcov/y", c.task("Y", noopTask))
			e := coverageEngine(t, mux)

			fk, err := e.Create(ctx, "childcov/root", nil, nil)
			assert.Must(assert.NoError(err))
			<-x.entered
			stampCancel(t, e, fk, "the child too")
			x.let()

			out, err := e.Await(ctx, fk)
			assert.Must(assert.NoError(err))
			assert.Equal(workflow.StatusCompleted, out.Status, "the caller's handler recovers")
			assert.Zero(c.of("Y"), "Y inherits the cancellation")
			assert.Zero(c.of("After"), "the cancellation does not pass over the caller")
			assert.Equal(1, c.of("H"), "the caller takes the cancellation on its own handler")
			assert.Equal(2, c.of("Call"), "the caller runs once more, to see its child's result")
			assert.True(out.State.GetBool("cancelled"))
			assert.Contains(out.State.GetString("caught"), "the child too", "the root's reason reaches the caller")
			assert.Equal(1, treeRows(t, e, fk, false, "f.surgraph_flow_id<>0 AND f.status='"+workflow.StatusCancelled+"'"), "the child closes cancelled")
		})
	}
}

// TestCancelCoverage_ARootsLastStepDoesNotCompleteIt pins completeFlow's refusal: a root's last step, running when the
// root is stamped and completing unmarked, does not complete the root. Without a handler it fails cancelled; with one
// its handler runs; with an onError straight to End the reroute ends the root once, completed. A real error routed
// straight to End completes the root as declared, its cancellation not delivered over it.
func TestCancelCoverage_ARootsLastStepDoesNotCompleteIt(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		handler   string // the onError target: "", "H" or End
		realError bool
		want      string
	}{
		{"no_handler", "", false, workflow.StatusCancelled},
		{"handler", "H", false, workflow.StatusCompleted},
		{"handler_is_end", workflow.End, false, workflow.StatusCompleted},
		{"real_error_to_end", workflow.End, true, workflow.StatusCompleted},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			ctx := t.Context()
			mux := hosts.NewMux()
			g := workflow.NewGraph("Last")
			g.SetURL("A", "last/a")
			g.AddTransition("A", workflow.End)
			if tc.handler != "" {
				g.AddTransitionOnError("A", tc.handler)
			}
			if tc.handler == "H" {
				g.SetURL("H", "last/h")
				g.AddTransition("H", workflow.End)
			}
			assert.Must(assert.NoError(g.Validate()))
			mux.HandleGraph("last/g", g)
			a := newBlocking()
			defer a.let()
			var c counter
			mux.HandleTask("last/a", func(ctx context.Context, f *workflow.Flow) error {
				a.run()
				if tc.realError {
					return errors.New("a real error")
				}
				return f.Set("done", true)
			})
			mux.HandleTask("last/h", c.task("H", noopTask))
			e := coverageEngine(t, mux)

			fk, err := e.Create(ctx, "last/g", nil, nil)
			assert.Must(assert.NoError(err))
			<-a.entered
			stampCancel(t, e, fk, "before the end")
			a.let()

			out, err := e.Await(ctx, fk)
			assert.Must(assert.NoError(err))
			assert.Equal(tc.want, out.Status)
			if tc.want == workflow.StatusCancelled {
				assert.Equal("before the end", out.CancelReason)
			}
			if tc.handler == "H" {
				assert.Equal(1, c.of("H"), "the handler runs")
			}
			assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='A'"), "the reroute ends the root once")
			hist, err := e.History(ctx, fk)
			assert.Must(assert.NoError(err))
			for _, s := range hist {
				if s.TaskName != "A" {
					continue
				}
				full, err := e.Step(ctx, s.StepKey)
				assert.Must(assert.NoError(err))
				var te errors.TracedError
				_, _ = full.Changes.Get("onErr", &te)
				switch {
				case tc.realError:
					assert.Contains(te.Error(), "a real error", "the real error stands")
					assert.False(workflow.IsCancelled(&te))
				case tc.handler != "":
					assert.True(workflow.IsCancelled(&te), "the cancellation reaches the step's handler")
					assert.Contains(te.Error(), "before the end")
				}
			}
		})
	}
}

// TestCancelCoverage_TerminateWinsTheLateReroute pins the late reroute's precedence: a step the stops job marked while
// it ran, completing after a Terminate marked its root, keeps its completion and its transition runs - its successor
// preempted terminated at its claim - where a reroute would record the Terminate's reason as a cancellation.
func TestCancelCoverage_TerminateWinsTheLateReroute(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("LateTerminate")
	for _, name := range []string{"A", "B", "H"} {
		g.SetURL(name, "lateterm/"+name)
	}
	g.AddTransition("A", "B")
	g.AddTransitionOnError("A", "H")
	g.AddTransition("B", workflow.End)
	g.AddTransition("H", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("lateterm/g", g)
	a := newBlocking()
	defer a.let()
	var c counter
	mux.HandleTask("lateterm/A", func(ctx context.Context, f *workflow.Flow) error { a.run(); return f.Set("done", true) })
	mux.HandleTask("lateterm/B", c.task("B", noopTask))
	mux.HandleTask("lateterm/H", c.task("H", noopTask))
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "lateterm/g", nil, nil)
	assert.Must(assert.NoError(err))
	<-a.entered
	stampCancel(t, e, fk, "cancel first")
	_, err = firstShard(e).DB().ExecContext(ctx, "UPDATE dwarf_steps SET cancelling=1 WHERE task_name='A'")
	assert.Must(assert.NoError(err))
	markTerminating(t, e, fk, "terminate after", stopCancel|stopTerminate)
	a.let()

	enginetest.AwaitDrained(t, e, fk, workflow.StatusTerminated, time.Minute)
	out, err := e.Snapshot(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal("terminate after", out.TerminateReason)
	assert.Zero(c.of("B"), "B is preempted terminated")
	assert.Zero(c.of("H"), "no cancellation is delivered")
	assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='A' AND s.status='"+workflow.StatusCompleted+"' AND s.advance_on_error=0"), "A keeps its completion")
	assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='B' AND s.status='"+workflow.StatusTerminated+"'"), "A's transition runs")
}

// TestCancelCoverage_ACoveredCallerSpawnsItsChildCancelled pins the spawn's rule: a caller running when its root is
// stamped, at or under the cutoff, spawns its child born cancelled - its entry step marked and preempted unrun, and
// nothing else written - and, revived holding the cancellation, returns it, so the tree closes cancelled from the
// bottom up. A caller in the root flow reads the root's cutoff in its own flow's cancel_watermark, where a legacy
// watermark would sit: the root's bit picks the path, so its child carries no watermark either. A nested caller's own
// flow holds none.
func TestCancelCoverage_ACoveredCallerSpawnsItsChildCancelled(t *testing.T) {
	t.Parallel()
	for _, nested := range []bool{false, true} {
		t.Run(map[bool]string{false: "root_caller", true: "nested_caller"}[nested], func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			ctx := t.Context()
			mux := hosts.NewMux()
			levels := []struct{ graph, task, url string }{
				{"spawncov/middle", "Call", "spawncov/call"},
				{"spawncov/child", "X", "spawncov/x"},
			}
			if nested {
				levels = append([]struct{ graph, task, url string }{{"spawncov/root", "Outer", "spawncov/outer"}}, levels...)
			}
			for _, level := range levels {
				g := workflow.NewGraph(level.task + "Graph")
				g.SetURL(level.task, level.url)
				g.AddTransition(level.task, workflow.End)
				assert.Must(assert.NoError(g.Validate()))
				mux.HandleGraph(level.graph, g)
			}
			call := newBlocking()
			defer call.let()
			var c counter
			subgraph := func(url string, wait func()) func(ctx context.Context, f *workflow.Flow) error {
				return func(ctx context.Context, f *workflow.Flow) error {
					wait()
					yield, err := f.Subgraph(url, nil, nil)
					if yield {
						return nil
					}
					return err
				}
			}
			mux.HandleTask("spawncov/outer", subgraph("spawncov/middle", func() {}))
			mux.HandleTask("spawncov/call", subgraph("spawncov/child", func() { call.run() }))
			mux.HandleTask("spawncov/x", c.task("X", noopTask))
			e := coverageEngine(t, mux)

			fk, err := e.Create(ctx, levels[0].graph, nil, nil)
			assert.Must(assert.NoError(err))
			<-call.entered
			stampCancel(t, e, fk, "born cancelled")
			call.let()

			out, err := e.Await(ctx, fk)
			assert.Must(assert.NoError(err))
			assert.Equal(workflow.StatusCancelled, out.Status)
			assert.Equal("born cancelled", out.CancelReason)
			assert.Zero(c.of("X"), "the child's entry step is preempted")
			assert.Equal(len(levels)-1, treeRows(t, e, fk, false, "f.surgraph_flow_id<>0 AND f.status='"+workflow.StatusCancelled+"'"), "every child closes cancelled")
			assert.Zero(treeRows(t, e, fk, false, "f.surgraph_flow_id<>0 AND f.cancel_watermark<>0"), "a born-cancelled child is its entry step's mark alone")
			assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='X' AND s.cancelling=1"), "the child's entry step is marked")
		})
	}
}

// TestCancelCoverage_AHandlerSpawnsAnOrdinaryChild pins the other half of the spawn's rule: a handler that caught the
// cancellation is not covered - its predecessor is - so a subgraph it calls runs as any other, and the root completes.
func TestCancelCoverage_AHandlerSpawnsAnOrdinaryChild(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	root := workflow.NewGraph("HandlerRoot")
	for _, name := range []string{"Nap", "A", "H"} {
		root.SetURL(name, "handlercov/"+name)
	}
	root.AddTransition("Nap", "A")
	root.AddTransition("A", workflow.End)
	root.AddTransitionOnError("A", "H")
	root.AddTransition("H", workflow.End)
	assert.Must(assert.NoError(root.Validate()))
	mux.HandleGraph("handlercov/root", root)
	child := workflow.NewGraph("HandlerChild")
	child.SetURL("X", "handlercov/x")
	child.AddTransition("X", workflow.End)
	assert.Must(assert.NoError(child.Validate()))
	mux.HandleGraph("handlercov/child", child)
	var c counter
	mux.HandleTask("handlercov/Nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(time.Hour); return nil })
	mux.HandleTask("handlercov/A", c.task("A", noopTask))
	mux.HandleTask("handlercov/H", c.task("H", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("handlercov/child", nil, nil)
		if yield {
			return nil
		}
		return err
	}))
	mux.HandleTask("handlercov/x", c.task("X", noopTask))
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "handlercov/root", nil, nil)
	assert.Must(assert.NoError(err))
	deadline := time.Now().Add(time.Minute * enginetest.TimeoutScale())
	for treeRows(t, e, fk, true, "s.task_name='A' AND s.status='pending'") == 0 {
		if time.Now().After(deadline) {
			t.Fatal("A was never inserted")
		}
		time.Sleep(10 * time.Millisecond)
	}
	stampCancel(t, e, fk, "recover")
	_, err = firstShard(e).DB().ExecContext(ctx, "UPDATE dwarf_steps SET not_before=NOW_UTC() WHERE task_name='A' AND status='pending'")
	assert.Must(assert.NoError(err))

	out, err := e.Await(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, out.Status, "the handler recovers")
	assert.Zero(c.of("A"), "A is preempted")
	assert.Equal(2, c.of("H"), "the handler spawns, then sees its child's result")
	assert.Equal(1, c.of("X"), "the handler's child runs")
}

// TestCancelCoverage_AReplayTakesItsCancellationOnItsOwnRoute pins coverage at a replay: a step whose completion write
// landed before its root was stamped, its transition lost and replayed, is covered at the replay's claim and its
// completion write records it. With a recorded normal route the replay reroutes to its own handler, the cancellation
// delivered there rather than on its successor; with a recorded error route its real error stands, and its handler
// receives that. The task runs once either way.
func TestCancelCoverage_AReplayTakesItsCancellationOnItsOwnRoute(t *testing.T) {
	for _, routed := range []bool{false, true} {
		t.Run(map[bool]string{false: "recorded_normal_route", true: "recorded_error_route"}[routed], func(t *testing.T) {
			assert := testarossa.For(t)
			mux := hosts.NewMux()
			g := workflow.NewGraph("ReplayCovered")
			for _, n := range []string{"A", "B", "H"} {
				g.SetURL(n, "replaycov/"+n)
			}
			g.AddTransition("A", "B")
			g.AddTransitionOnError("A", "H")
			g.AddTransition("B", workflow.End)
			g.AddTransition("H", workflow.End)
			mux.HandleGraph("replaycov/g", g)
			var c counter
			mux.HandleTask("replaycov/A", c.task("A", func(ctx context.Context, f *workflow.Flow) error {
				if routed {
					return errors.New("a real error")
				}
				return nil
			}))
			mux.HandleTask("replaycov/B", c.task("B", noopTask))
			mux.HandleTask("replaycov/H", c.task("H", func(ctx context.Context, f *workflow.Flow) error {
				var te errors.TracedError
				_, _ = f.Get("onErr", &te)
				f.SetBool("cancelled", workflow.IsCancelled(&te))
				f.SetString("caught", te.Error())
				return nil
			}))
			e := NewEngineUnderTest(strings.ReplaceAll(t.Name(), "/", "_"))
			defer e.Shutdown(context.Background())
			_, flowID, _ := slowWorkerReplay(t, e, mux, "replaycov/g", nil, func(db *sequel.DB, flowID int) {
				cutoff, err := highestID(t.Context(), db, "dwarf_steps", "step_id")
				assert.Must(assert.NoError(err))
				_, err = db.ExecContext(t.Context(),
					"UPDATE dwarf_flows SET cancel_watermark=?, cancel_reason='replayed', unpark_after_ms=1, unpark_seq=unpark_seq+1, touch=1-touch,"+
						" parked=parked|"+strconv.Itoa(stopCancel)+" WHERE flow_id=?", cutoff, flowID)
				assert.Must(assert.NoError(err))
			})

			assert.Equal(1, c.of("A"), "the replay runs no task")
			assert.Zero(c.of("B"), "the replay's transition is not honored")
			assert.Equal(1, c.of("H"))
			var final []byte
			assert.Must(assert.NoError(firstShard(e).DB().QueryRowContext(t.Context(), "SELECT final_state FROM dwarf_flows WHERE flow_id=?", flowID).Scan(&final)))
			state, err := workflow.NewState(final)
			assert.Must(assert.NoError(err))
			if routed {
				assert.False(state.GetBool("cancelled"), "a real error wins over the cancellation")
				assert.Contains(state.GetString("caught"), "a real error")
			} else {
				assert.True(state.GetBool("cancelled"), "the cancellation reaches the step's own handler")
				assert.Contains(state.GetString("caught"), "replayed")
			}
		})
	}
}
