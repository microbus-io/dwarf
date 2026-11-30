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
	"sync/atomic"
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
// reason, and the janitor's work due at once. It returns the cutoff.
func stampCancel(t *testing.T, e *Engine, rootKey, reason string) (cutoff int) {
	t.Helper()
	cutoff, err := highestID(t.Context(), firstShard(e).DB(), "dwarf_steps", "step_id")
	if err != nil {
		t.Fatal(err)
	}
	stampCancelAt(t, e, rootKey, reason, cutoff)
	return cutoff
}

// stampCancelAt marks the root of rootKey cancelling as stampCancel does, with the cutoff given: below a step's id, it
// stands for a step inserted between a Cancel's read of its cutoff and its commit.
func stampCancelAt(t *testing.T, e *Engine, rootKey, reason string, cutoff int) {
	t.Helper()
	_, _, rootID, _, err := keys.ParseFlowKey(rootKey)
	if err != nil {
		t.Fatal(err)
	}
	db := firstShard(e).DB()
	_, err = db.ExecContext(t.Context(),
		"UPDATE dwarf_flows SET cancel_watermark=?, cancel_reason=?, unpark_after_ms=1, touch=1-touch,"+
			" parked=parked|"+strconv.Itoa(stopCancel)+" WHERE flow_id=? AND status NOT IN ('completed', 'failed', 'terminated', 'cancelled')",
		cutoff, reason, rootID)
	if err != nil {
		t.Fatal(err)
	}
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

// count is how many runs have started.
func (b *blocking) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.runs
}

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

// TestCancelCoverage_ARunningStepPassesItOn pins inheritance at the claim: a step running when its root is stamped
// completes as its own and inserts its successor above the cutoff - unmarked, asleep here until the test makes it due -
// and the successor, its predecessor at or under the cutoff and uncovered, inherits the cancellation at its claim:
// preempted unrun, to its handler when it has one - the handler, its predecessor covered, runs - and failed cancelled
// with the root's reason when it has none.
func TestCancelCoverage_ARunningStepPassesItOn(t *testing.T) {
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
			root := listedRoot(t, e, fk)
			finishWalk(t, e, root, beginWalk(t, e, root, 4000)) // the walk passes A while it runs, and leaves it alone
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
				assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='A' AND s.status='"+workflow.StatusCompleted+"' AND s.cancelling=0"), "A completed as its own")
			} else {
				assert.Equal(workflow.StatusCancelled, out.Status)
				assert.Equal("stop now", out.CancelReason)
				assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='B' AND s.status='"+workflow.StatusCancelled+"' AND s.cancelling=1"),
					"a step preempted with no handler records that the cancellation reached it")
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
// reads it marked and its root without the cancel bit - as a PostgreSQL claim does when it re-checks a covered run's
// row its dispatch's recovery re-pended, while its root join keeps a snapshot from before the Cancel - takes the
// cancellation with the root's reason, read again. The test forges that read: B is a marked replay while its root
// carries no bit, and the root is stamped once B's claim has read both rows; the replay finishes the cancellation its
// run left outstanding. Without the re-read, B's handler receives a cancellation with no reason.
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
	// B stands as a covered run's row its dispatch's recovery re-pended: completed covered, its transition not taken.
	_, err = db.ExecContext(ctx, "UPDATE dwarf_steps SET cancelling=1, advancing=1, advance_on_error=0, not_before=NOW_UTC() WHERE step_id=?", bID)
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

// TestCancelCoverage_ARootsRunningLastStepCompletesIt pins that a Cancel stops a flow from progressing and lets one
// already done complete: a root's last step, running when the root is stamped - the walk passing it - completes as its
// own, and with no step after it the root completes, its handler never run and no cancellation delivered. A real error
// routed straight to End completes the root as declared.
func TestCancelCoverage_ARootsRunningLastStepCompletesIt(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		handler   string // the onError target: "", "H" or End
		realError bool
	}{
		{"no_handler", "", false},
		{"handler", "H", false},
		{"handler_is_end", workflow.End, false},
		{"real_error_to_end", workflow.End, true},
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
			root := listedRoot(t, e, fk)
			finishWalk(t, e, root, beginWalk(t, e, root, 4000)) // the walk passes A while it runs, and leaves it alone
			a.let()

			out, err := e.Await(ctx, fk)
			assert.Must(assert.NoError(err))
			assert.Equal(workflow.StatusCompleted, out.Status, "a flow already done completes")
			assert.Zero(c.of("H"), "no cancellation is delivered")
			assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='A' AND s.cancelling=0"), "A completed as its own")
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
				if tc.realError {
					assert.Contains(te.Error(), "a real error", "the real error stands")
					assert.False(workflow.IsCancelled(&te))
				} else {
					assert.False(full.Changes.Has("onErr"), "no cancellation is delivered to A")
				}
			}
		})
	}
}

// TestCancelCoverage_ACoveredSpawnStartsNoChild pins the spawn's rule: a caller running when its root is stamped, at or
// under the cutoff, asks for a subgraph that is not started - the spawn rolls back and resolves as a spawn that failed,
// with the cancellation - and the caller, revived held, sees the cancellation from flow.Subgraph and returns it, so the
// tree closes cancelled from the bottom up. A nested caller's own flow is a child that existed at the Cancel.
func TestCancelCoverage_ACoveredSpawnStartsNoChild(t *testing.T) {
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
			var sawCancel atomic.Bool
			subgraph := func(url string, wait func(), saw *atomic.Bool) func(ctx context.Context, f *workflow.Flow) error {
				return func(ctx context.Context, f *workflow.Flow) error {
					wait()
					yield, err := f.Subgraph(url, nil, nil)
					if yield {
						return nil
					}
					if saw != nil {
						saw.Store(workflow.IsCancelled(err))
					}
					return err
				}
			}
			mux.HandleTask("spawncov/outer", subgraph("spawncov/middle", func() {}, nil))
			mux.HandleTask("spawncov/call", subgraph("spawncov/child", func() { call.run() }, &sawCancel))
			mux.HandleTask("spawncov/x", c.task("X", noopTask))
			e := coverageEngine(t, mux)

			fk, err := e.Create(ctx, levels[0].graph, nil, nil)
			assert.Must(assert.NoError(err))
			<-call.entered
			stampCancel(t, e, fk, "not started")
			call.let()

			out, err := e.Await(ctx, fk)
			assert.Must(assert.NoError(err))
			assert.Equal(workflow.StatusCancelled, out.Status)
			assert.Equal("not started", out.CancelReason)
			assert.Zero(c.of("X"), "the subgraph's task never runs")
			assert.Zero(treeRows(t, e, fk, false, "f.workflow_url='spawncov/child'"), "no child is created")
			assert.Equal(2, call.count(), "the caller runs once more, as after a failed spawn")
			assert.True(sawCancel.Load(), "flow.Subgraph returns the cancellation")
			assert.Equal(len(levels)-2, treeRows(t, e, fk, false, "f.surgraph_flow_id<>0 AND f.status='"+workflow.StatusCancelled+"'"), "every child closes cancelled")
			enginetest.AssertInvariants(t, e)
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

// TestCancelCoverage_AReplayKeepsItsRunsVerdict pins coverage at a replay: a step whose run was claimed before its root
// was stamped, its completion written and its transition lost and replayed, does what its run would have done - its
// verdict is the one the run recorded, not one its replay's claim decides afresh. With a recorded normal route the
// replay takes it, and the next step is preempted to its own handler; with a recorded error route the real error routes
// to the step's handler, which is preempted in turn, to its own handler. The task runs once either way.
func TestCancelCoverage_AReplayKeepsItsRunsVerdict(t *testing.T) {
	for _, routed := range []bool{false, true} {
		t.Run(map[bool]string{false: "recorded_normal_route", true: "recorded_error_route"}[routed], func(t *testing.T) {
			assert := testarossa.For(t)
			mux := hosts.NewMux()
			g := workflow.NewGraph("ReplayCovered")
			for _, n := range []string{"A", "B", "H", "HB", "HH"} {
				g.SetURL(n, "replaycov/"+n)
			}
			g.AddTransition("A", "B")
			g.AddTransitionOnError("A", "H")
			g.AddTransition("B", workflow.End)
			g.AddTransitionOnError("B", "HB")
			g.AddTransition("HB", workflow.End)
			g.AddTransition("H", workflow.End)
			g.AddTransitionOnError("H", "HH")
			g.AddTransition("HH", workflow.End)
			mux.HandleGraph("replaycov/g", g)
			var c counter
			mux.HandleTask("replaycov/A", c.task("A", func(ctx context.Context, f *workflow.Flow) error {
				if routed {
					return errors.New("a real error")
				}
				return nil
			}))
			recordCaught := func(ctx context.Context, f *workflow.Flow) error {
				var te errors.TracedError
				_, _ = f.Get("onErr", &te)
				f.SetBool("cancelled", workflow.IsCancelled(&te))
				f.SetString("caught", te.Error())
				return nil
			}
			mux.HandleTask("replaycov/B", c.task("B", noopTask))
			mux.HandleTask("replaycov/H", c.task("H", recordCaught))
			mux.HandleTask("replaycov/HB", c.task("HB", recordCaught))
			mux.HandleTask("replaycov/HH", c.task("HH", recordCaught))
			e := NewEngineUnderTest(strings.ReplaceAll(t.Name(), "/", "_"))
			defer e.Shutdown(context.Background())
			_, flowID, _ := slowWorkerReplay(t, e, mux, "replaycov/g", nil, func(db *sequel.DB, flowID int) {
				cutoff, err := highestID(t.Context(), db, "dwarf_steps", "step_id")
				assert.Must(assert.NoError(err))
				_, err = db.ExecContext(t.Context(),
					"UPDATE dwarf_flows SET cancel_watermark=?, cancel_reason='replayed', unpark_after_ms=1, touch=1-touch,"+
						" parked=parked|"+strconv.Itoa(stopCancel)+" WHERE flow_id=?", cutoff, flowID)
				assert.Must(assert.NoError(err))
			})

			assert.Equal(1, c.of("A"), "the replay runs no task")
			assert.Equal(1, enginetest.CountRows(t, e, 1, "SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND task_name='A' AND cancelling=0", flowID),
				"the replay keeps the verdict its run recorded")
			var final []byte
			assert.Must(assert.NoError(firstShard(e).DB().QueryRowContext(t.Context(), "SELECT final_state FROM dwarf_flows WHERE flow_id=?", flowID).Scan(&final)))
			state, err := workflow.NewState(final)
			assert.Must(assert.NoError(err))
			assert.True(state.GetBool("cancelled"), "the handler of the preempted step receives the cancellation")
			assert.Contains(state.GetString("caught"), "replayed")
			if routed {
				assert.Zero(c.of("H"), "A's handler is the next step, preempted")
				assert.Equal(1, c.of("HH"))
				assert.Zero(c.of("B") + c.of("HB"))
				var changes string
				assert.Must(assert.NoError(firstShard(e).DB().QueryRowContext(t.Context(), "SELECT changes FROM dwarf_steps WHERE flow_id=? AND task_name='A'", flowID).Scan(&changes)))
				assert.Contains(changes, "a real error", "A's real error stays on A, as its onErr")
			} else {
				assert.Zero(c.of("B"), "the next step is preempted")
				assert.Equal(1, c.of("HB"))
				assert.Zero(c.of("H"), "the cancellation is not delivered to A's own handler")
			}
		})
	}
}

// TestCancelCoverage_ARunningStepsErrorHandlerIsPreempted pins decision 5's error path: a step running when its root is
// stamped returns a real error, which routes to its handler - a next step like any other, which inherits the
// cancellation and is preempted to its own onError, or fails cancelled without one. The real error stays on the failing
// step, as the onErr in its changes. A step whose onError routes to End completes the flow.
func TestCancelCoverage_ARunningStepsErrorHandlerIsPreempted(t *testing.T) {
	t.Parallel()
	for _, shape := range []string{"handler_handled", "handler_unhandled", "on_error_to_end"} {
		t.Run(shape, func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			ctx := t.Context()
			mux := hosts.NewMux()
			g := workflow.NewGraph("ErrorHandlerPreempted")
			g.SetURL("A", "errhandler/A")
			g.AddTransition("A", workflow.End)
			switch shape {
			case "on_error_to_end":
				g.AddTransitionOnError("A", workflow.End)
			default:
				g.SetURL("E", "errhandler/E")
				g.AddTransitionOnError("A", "E")
				g.AddTransition("E", workflow.End)
				if shape == "handler_handled" {
					g.SetURL("EE", "errhandler/EE")
					g.AddTransitionOnError("E", "EE")
					g.AddTransition("EE", workflow.End)
				}
			}
			assert.Must(assert.NoError(g.Validate()))
			mux.HandleGraph("errhandler/g", g)
			a := newBlocking()
			defer a.let()
			var c counter
			mux.HandleTask("errhandler/A", c.task("A", func(ctx context.Context, f *workflow.Flow) error {
				a.run()
				return errors.New("a's own error")
			}))
			mux.HandleTask("errhandler/E", c.task("E", noopTask))
			mux.HandleTask("errhandler/EE", c.task("EE", func(ctx context.Context, f *workflow.Flow) error {
				var te errors.TracedError
				_, _ = f.Get("onErr", &te)
				f.SetBool("cancelled", workflow.IsCancelled(&te))
				return nil
			}))
			e := coverageEngine(t, mux)

			fk, err := e.Create(ctx, "errhandler/g", nil, nil)
			assert.Must(assert.NoError(err))
			<-a.entered
			stampCancel(t, e, fk, "handler preempted")
			root := listedRoot(t, e, fk)
			finishWalk(t, e, root, beginWalk(t, e, root, 4000)) // the walk passes A while it runs, and leaves it alone
			a.let()

			out, err := e.Await(ctx, fk)
			assert.Must(assert.NoError(err))
			assert.Zero(c.of("E"), "the error handler is the next step, and is preempted")
			switch shape {
			case "on_error_to_end":
				assert.Equal(workflow.StatusCompleted, out.Status, "onError to End has no next step to preempt")
			case "handler_handled":
				assert.Equal(workflow.StatusCompleted, out.Status)
				assert.Equal(1, c.of("EE"))
				assert.True(out.State.GetBool("cancelled"), "the handler's own handler receives the cancellation")
			default:
				assert.Equal(workflow.StatusCancelled, out.Status)
				assert.Equal("handler preempted", out.CancelReason)
			}
			steps, err := e.History(ctx, fk)
			assert.Must(assert.NoError(err))
			for _, st := range steps {
				if st.TaskName != "A" {
					continue
				}
				step, err := e.Step(ctx, st.StepKey)
				assert.Must(assert.NoError(err))
				var te errors.TracedError
				ok, _ := step.Changes.Get("onErr", &te)
				assert.True(ok && strings.Contains(te.Error(), "a's own error"), "the real error stays on A, readable through Step")
				assert.Equal("", st.Error, "History reads the error column, which a routed completion leaves empty")
			}
			enginetest.AssertInvariants(t, e)
		})
	}
}

// heldCallerAtItsRoute starts a root flow whose Call runs a child whose X blocks, stamps a Cancel while X runs, and lets
// X go: Call, revived after its child, is covered and runs held, and is stopped after its completion write, before its
// cancellation route, at CheckpointBeforeCancelRoute, which stays broken until the test resumes it. returns is what
// Call's held run does: "nil", "retry" (returning the cancellation its refused Retry gave it) or "error" (an error of
// its own). handled gives Call an onError handler H, which records whether it received a cancellation. Call's normal
// successor is Next. The engine dispatches without the claims tracker, so a replay of Call is claimed at once.
func heldCallerAtItsRoute(t *testing.T, returns string, handled bool) (e *Engine, fk string, c *counter) {
	t.Helper()
	assert := testarossa.For(t)
	mux := hosts.NewMux()
	root := workflow.NewGraph("HeldRoot")
	root.SetURL("Call", "heldcall/call")
	root.SetURL("Next", "heldcall/next")
	root.AddTransition("Call", "Next")
	root.AddTransition("Next", workflow.End)
	if handled {
		root.SetURL("H", "heldcall/h")
		root.AddTransitionOnError("Call", "H")
		root.AddTransition("H", workflow.End)
	}
	assert.Must(assert.NoError(root.Validate()))
	mux.HandleGraph("heldcall/root", root)
	child := workflow.NewGraph("HeldChild")
	child.SetURL("X", "heldcall/x")
	child.AddTransition("X", workflow.End)
	assert.Must(assert.NoError(child.Validate()))
	mux.HandleGraph("heldcall/child", child)
	x := newBlocking()
	c = &counter{}
	mux.HandleTask("heldcall/call", c.task("Call", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("heldcall/child", nil, nil)
		if yield {
			return nil
		}
		f.SetBool("sawChild", err == nil)
		switch returns {
		case "retry":
			_, err := f.Retry(0, 1, 0, 0)
			return err
		case "error":
			return errors.New("the caller's own error")
		}
		return nil
	}))
	mux.HandleTask("heldcall/x", func(ctx context.Context, f *workflow.Flow) error { x.run(); return nil })
	mux.HandleTask("heldcall/next", c.task("Next", noopTask))
	mux.HandleTask("heldcall/h", c.task("H", func(ctx context.Context, f *workflow.Flow) error {
		var te errors.TracedError
		_, _ = f.Get("onErr", &te)
		f.SetBool("cancelled", workflow.IsCancelled(&te))
		return nil
	}))
	e = NewEngineUnderTest(t.Name())
	t.Cleanup(func() { e.Shutdown(context.Background()) })
	e.SetHost(mux)
	e.setClaimsTrackerEnabled(false)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	seams := e.diags.Seams()
	t.Cleanup(func() { seams.Resume(diagnostics.CheckpointBeforeCancelRoute) }) // before the Shutdown, which waits on it
	t.Cleanup(x.let)

	fk, err := e.Create(t.Context(), "heldcall/root", nil, nil)
	assert.Must(assert.NoError(err))
	<-x.entered
	stampCancel(t, e, fk, "held")
	seams.Break(diagnostics.CheckpointBeforeCancelRoute)
	x.let()
	assert.Must(assert.True(seams.WaitTimeout(t.Context(), diagnostics.CheckpointBeforeCancelRoute, 10*time.Second*enginetest.TimeoutScale()), "the caller never reached its route"))
	assert.Must(assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='Call' AND s.status='"+workflow.StatusCompleted+"' AND s.advancing=1 AND s.cancelling=1 AND s.advance_on_error=0"),
		"the held caller's completion is written marked, on no error route"))
	return e, fk, c
}

// TestCancelCoverage_AHeldCallerLostBeforeItsRouteIsFinishedByTheReplay pins decision 7 across a lost worker: a caller
// revived after its child, covered, writes its completion - its changes, its mark and no error route, and a real error
// it returned in its error column - and is lost before its cancellation route. The orphan repair's replay finishes the
// route from the mark: to its handler with the cancellation, or failed cancelled, keeping its own error. So whatever the
// caller returned - nothing, the cancellation a refused Retry gave it, or an error of its own - its normal transition is
// never taken.
func TestCancelCoverage_AHeldCallerLostBeforeItsRouteIsFinishedByTheReplay(t *testing.T) {
	t.Parallel()
	for _, returns := range []string{"nil", "retry", "error"} {
		for _, handled := range []bool{false, true} {
			t.Run(returns+map[bool]string{false: "_no_handler", true: "_handler"}[handled], func(t *testing.T) {
				t.Parallel()
				assert := testarossa.For(t)
				ctx := t.Context()
				e, fk, c := heldCallerAtItsRoute(t, returns, handled)
				db := firstShard(e).DB()
				var stalledSeq int
				assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT lease_seq FROM dwarf_steps WHERE task_name='Call'").Scan(&stalledSeq)))
				_, err := db.ExecContext(ctx, "UPDATE dwarf_steps SET lease_expires=DATE_ADD_MILLIS(NOW_UTC(), -1000) WHERE task_name='Call'")
				assert.Must(assert.NoError(err))
				assert.Must(assert.NoError(e.recoverOrphanedFlows(ctx, db, 1)))
				assert.Must(assert.Equal(1, enginetest.CountRows(t, e, 1, "SELECT COUNT(*) FROM dwarf_steps WHERE task_name='Call' AND lease_seq>?", stalledSeq),
					"the repair takes the held caller back for its replay"))
				// The replay passes the same checkpoint; the held worker's route is fenced by the repair's generation.
				e.diags.Seams().Resume(diagnostics.CheckpointBeforeCancelRoute)

				out, err := enginetest.BoundedAwait(t, e, fk)
				assert.Must(assert.NoError(err))
				assert.Equal(2, c.of("Call"), "the replay runs no task")
				assert.Zero(c.of("Next"), "the caller's normal transition is never taken")
				var status, errText, changes string
				assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT status, error, changes FROM dwarf_steps WHERE task_name='Call'").Scan(&status, &errText, &changes)))
				if handled {
					assert.Equal(workflow.StatusCompleted, out.Status, "the handler recovers")
					assert.Equal(1, c.of("H"))
					assert.True(out.State.GetBool("cancelled"), "the handler receives the cancellation")
					assert.True(out.State.GetBool("sawChild"), "the held run's changes stand")
					assert.Equal(workflow.StatusCompleted, status)
					assert.Contains(changes, "onErr")
				} else {
					assert.Equal(workflow.StatusCancelled, out.Status)
					assert.Equal("held", out.CancelReason)
					assert.Equal(workflow.StatusCancelled, status)
				}
				switch {
				case returns == "error":
					assert.Contains(errText, "the caller's own error", "the caller's own error is kept")
				case handled:
					assert.Equal("", errText)
				default:
					assert.Contains(errText, "held", "with no error of its own, the step takes the cancellation's")
				}
				enginetest.AssertInvariants(t, e)
			})
		}
	}
}

// TestCancelCoverage_AFanInIsDecidedOverEveryExit pins decision 8: a fan-in whose cohort was open at the Cancel is born
// covered when an exit existed at the Cancel and ran uncovered, whichever branch arrives last. Branch A runs at the
// Cancel and completes as its own; branch B, asleep then, is woken by the walk and preempted to its handler HB, which
// runs and arrives. With A arriving last the fan-in inherits from A; with HB arriving last its predecessor is a handler
// of the Cancel, and only the cohort's other exit, A, covers it. Either way the fan-in is preempted: the flow is
// cancelled, or the fan-in's own handler receives the cancellation and recovers.
func TestCancelCoverage_AFanInIsDecidedOverEveryExit(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name        string
		handlerLast bool
		fanInOnErr  bool
	}{
		{"the_running_branch_arrives_last", false, false},
		{"the_handler_arrives_last", true, false},
		{"the_fan_ins_handler_recovers", true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			ctx := t.Context()
			mux := hosts.NewMux()
			g := workflow.NewGraph("FanInOverExits")
			for _, n := range []string{"Src", "A", "Nap", "B", "HB", "J"} {
				g.SetURL(n, "faninexits/"+n)
			}
			g.AddTransition("Src", "A")
			g.AddTransition("Src", "Nap")
			g.AddTransition("Nap", "B")
			g.AddTransition("A", "J")
			g.AddTransition("B", "J")
			g.AddTransitionOnError("B", "HB")
			g.AddTransition("HB", "J")
			g.SetFanIn("J")
			g.AddTransition("J", workflow.End)
			if tc.fanInOnErr {
				g.SetURL("JH", "faninexits/JH")
				g.AddTransitionOnError("J", "JH")
				g.AddTransition("JH", workflow.End)
			}
			assert.Must(assert.NoError(g.Validate()))
			mux.HandleGraph("faninexits/g", g)
			a := newBlocking()
			defer a.let()
			var c counter
			caught := func(ctx context.Context, f *workflow.Flow) error {
				var te errors.TracedError
				_, _ = f.Get("onErr", &te)
				f.SetBool("sawCancel", workflow.IsCancelled(&te))
				return nil
			}
			mux.HandleTask("faninexits/Src", noopTask)
			mux.HandleTask("faninexits/A", func(ctx context.Context, f *workflow.Flow) error { a.run(); return nil })
			mux.HandleTask("faninexits/Nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(time.Hour); return nil })
			mux.HandleTask("faninexits/B", c.task("B", noopTask))
			mux.HandleTask("faninexits/HB", c.task("HB", caught))
			mux.HandleTask("faninexits/J", c.task("J", noopTask))
			mux.HandleTask("faninexits/JH", c.task("JH", caught))
			e := coverageEngine(t, mux)

			fk, err := e.Create(ctx, "faninexits/g", nil, nil)
			assert.Must(assert.NoError(err))
			<-a.entered
			awaitRows(t, e, fk, 1, "s.task_name='B' AND s.status='pending' AND s.not_before>NOW_UTC()", "B never fell asleep")
			stampCancel(t, e, fk, "over every exit")
			root := listedRoot(t, e, fk)
			walk := func() { finishWalk(t, e, root, beginWalk(t, e, root, 4000)) }
			if tc.handlerLast {
				a.let()
				awaitRows(t, e, fk, 1, "s.task_name='Src' AND s.cohort_arrivals=1", "A never arrived")
				walk()
			} else {
				walk()
				awaitRows(t, e, fk, 1, "s.task_name='Src' AND s.cohort_arrivals=1", "HB never arrived")
				a.let()
			}

			out, err := e.Await(ctx, fk)
			assert.Must(assert.NoError(err))
			assert.Zero(c.of("B"), "B is preempted")
			assert.Equal(1, c.of("HB"), "B's handler runs")
			assert.Zero(c.of("J"), "the fan-in is preempted")
			assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='J' AND s.cancelling=1"))
			if tc.fanInOnErr {
				assert.Equal(workflow.StatusCompleted, out.Status, "the fan-in's own handler recovers")
				assert.Equal(1, c.of("JH"))
				assert.True(out.State.GetBool("sawCancel"), "the fan-in's handler receives the cancellation")
			} else {
				assert.Equal(workflow.StatusCancelled, out.Status)
				assert.Equal("over every exit", out.CancelReason)
			}
			enginetest.AssertInvariants(t, e)
		})
	}
}

// TestCancelCoverage_ABatchedResolutionIsDecidedOverEveryExit pins decision 8 on the batched arrival path: the last
// arrivals of a forEach cohort - the handlers of two branches the Cancel preempted - land together in one batch behind
// the cohort's stripe, and the batch's resolution covers the fan-in through the two branches that ran uncovered.
func TestCancelCoverage_ABatchedResolutionIsDecidedOverEveryExit(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("BatchedOverExits")
	for _, n := range []string{"Seed", "Pre", "Work", "Fix", "Join"} {
		g.SetURL(n, "batchexits/"+n)
	}
	g.SetFanIn("Join")
	g.AddTransitionForEach("Seed", "Pre", "items", "item")
	g.AddTransition("Pre", "Work")
	g.AddTransition("Work", "Join")
	g.AddTransitionOnError("Work", "Fix")
	g.AddTransition("Fix", "Join")
	g.AddTransition("Join", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("batchexits/g", g)
	release := make(chan struct{})
	var releaseOnce sync.Once
	var working atomic.Int32
	var c counter
	mux.HandleTask("batchexits/Seed", func(ctx context.Context, f *workflow.Flow) error {
		return f.Set("items", []int{0, 1, 2, 3})
	})
	// Branches 2 and 3 sleep before Work, so their Work is pending at the Cancel; 0 and 1 run Work across it.
	mux.HandleTask("batchexits/Pre", func(ctx context.Context, f *workflow.Flow) error {
		if f.GetInt("item") >= 2 {
			f.Sleep(time.Hour)
		}
		return nil
	})
	mux.HandleTask("batchexits/Work", c.task("Work", func(ctx context.Context, f *workflow.Flow) error {
		working.Add(1)
		<-release
		return nil
	}))
	mux.HandleTask("batchexits/Fix", c.task("Fix", noopTask))
	mux.HandleTask("batchexits/Join", c.task("Join", noopTask))
	e := coverageEngine(t, mux)
	defer releaseOnce.Do(func() { close(release) })

	fk, err := e.Create(ctx, "batchexits/g", nil, nil)
	assert.Must(assert.NoError(err))
	assert.Must(assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool { return working.Load() == 2 }), "the running branches never started"))
	awaitRows(t, e, fk, 2, "s.task_name='Work' AND s.status='pending' AND s.not_before>NOW_UTC()", "the sleeping branches' Work never fell asleep")
	stampCancel(t, e, fk, "batched")
	root := listedRoot(t, e, fk)
	releaseOnce.Do(func() { close(release) })
	awaitRows(t, e, fk, 1, "s.task_name='Seed' AND s.cohort_arrivals=2", "the running branches never arrived")

	shard, _, _, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	var spawnID int
	assert.Must(assert.NoError(firstShard(e).DB().QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE task_name='Seed'").Scan(&spawnID)))
	stripe := &e.cohortLocks[cohortLockStripe(shard, spawnID)]
	assert.Must(assert.True(stripe.lock(time.Time{})))
	finishWalk(t, e, root, beginWalk(t, e, root, 4000))
	waitQueued(t, stripe, 1)
	waitBatched(t, stripe, shard, spawnID, 2)
	stripe.mu.Lock()
	b := stripe.batches[arrivalKey{shard: shard, spawn: spawnID}]
	stripe.mu.Unlock()
	stripe.unlock()

	out, err := e.Await(ctx, fk)
	assert.Must(assert.NoError(err))
	<-b.done
	assert.Equal([]arrivalOutcome{arrivalLanded, arrivalLanded}, b.outcomes, "the handlers land in one batch")
	assert.Equal(workflow.StatusCancelled, out.Status)
	assert.Equal("batched", out.CancelReason)
	assert.Equal(2, c.of("Work"), "only the running branches' Work runs: the sleeping ones' is preempted")
	assert.Equal(2, c.of("Fix"))
	assert.Zero(c.of("Join"), "the fan-in is preempted")
	enginetest.AssertInvariants(t, e)
}

// TestCancelCoverage_AChildFanInResolvedAboveTheCutoffIsDecidedOverEveryExit pins decision 8 in a child flow whose
// resolving arrival was claimed before the cancel bit and sits above the cutoff - inserted between a Cancel's read of
// its cutoff and its commit, forged here by a cutoff just below it. The fan-in cannot inherit from it, so the
// resolution reads the root's bits and cutoff itself, and the cohort's other exit, at or under the cutoff and run
// uncovered, covers the fan-in.
func TestCancelCoverage_AChildFanInResolvedAboveTheCutoffIsDecidedOverEveryExit(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	root := workflow.NewGraph("ChildFanInRoot")
	root.SetURL("Call", "childfanin/call")
	root.AddTransition("Call", workflow.End)
	assert.Must(assert.NoError(root.Validate()))
	mux.HandleGraph("childfanin/root", root)
	child := workflow.NewGraph("ChildFanIn")
	for _, n := range []string{"Src", "A", "B", "J"} {
		child.SetURL(n, "childfanin/"+n)
	}
	child.AddTransition("Src", "A")
	child.AddTransition("Src", "B")
	child.AddTransition("A", "J")
	child.AddTransition("B", "J")
	child.SetFanIn("J")
	child.AddTransition("J", workflow.End)
	assert.Must(assert.NoError(child.Validate()))
	mux.HandleGraph("childfanin/child", child)
	a, b := newBlocking(), newBlocking()
	defer a.let()
	defer b.let()
	var c counter
	mux.HandleTask("childfanin/call", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("childfanin/child", nil, nil)
		if yield {
			return nil
		}
		return err
	})
	mux.HandleTask("childfanin/Src", noopTask)
	mux.HandleTask("childfanin/A", func(ctx context.Context, f *workflow.Flow) error { a.run(); return nil })
	mux.HandleTask("childfanin/B", func(ctx context.Context, f *workflow.Flow) error { b.run(); return nil })
	mux.HandleTask("childfanin/J", c.task("J", noopTask))
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "childfanin/root", nil, nil)
	assert.Must(assert.NoError(err))
	<-a.entered
	<-b.entered
	db := firstShard(e).DB()
	var aID, bID int
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE task_name='A'").Scan(&aID)))
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE task_name='B'").Scan(&bID)))
	first, last := a, b
	cutoff := aID
	if bID < aID {
		first, last, cutoff = b, a, bID
	}
	stampCancelAt(t, e, fk, "above the cutoff", cutoff) // the last arrival is above it, claimed before the bit
	first.let()
	awaitRows(t, e, fk, 1, "s.task_name='Src' AND s.cohort_arrivals=1", "the first branch never arrived")
	last.let()

	out, err := e.Await(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Zero(c.of("J"), "the fan-in is covered by the exit at or under the cutoff")
	assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='J' AND s.cancelling=1"))
	assert.Equal(workflow.StatusCancelled, out.Status)
	enginetest.AssertInvariants(t, e)
}

// TestCancelCoverage_AFanInReachedOnlyThroughHandlersRuns pins that only a cohort's exits decide its fan-in: every
// branch finished a step before the Cancel and then reached the fan-in through a handler of the Cancel - its next step,
// asleep at the Cancel, preempted to that handler. The earlier steps are members at or under the cutoff, run
// uncovered, but not exits, so the fan-in, every exit a handler, runs and the flow completes.
func TestCancelCoverage_AFanInReachedOnlyThroughHandlersRuns(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("ThroughHandlers")
	for _, n := range []string{"Src", "A1", "A2", "HA", "B1", "B2", "HB", "J"} {
		g.SetURL(n, "throughhandlers/"+n)
	}
	g.AddTransition("Src", "A1")
	g.AddTransition("Src", "B1")
	for _, br := range []string{"A", "B"} {
		g.AddTransition(br+"1", br+"2")
		g.AddTransition(br+"2", "J")
		g.AddTransitionOnError(br+"2", "H"+br)
		g.AddTransition("H"+br, "J")
	}
	g.SetFanIn("J")
	g.AddTransition("J", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("throughhandlers/g", g)
	var c counter
	nap := func(ctx context.Context, f *workflow.Flow) error { f.Sleep(time.Hour); return nil }
	mux.HandleTask("throughhandlers/Src", noopTask)
	mux.HandleTask("throughhandlers/A1", nap)
	mux.HandleTask("throughhandlers/B1", nap)
	for _, n := range []string{"A2", "B2", "HA", "HB", "J"} {
		mux.HandleTask("throughhandlers/"+n, c.task(n, noopTask))
	}
	e := coverageEngine(t, mux)

	fk, err := e.Create(ctx, "throughhandlers/g", nil, nil)
	assert.Must(assert.NoError(err))
	awaitRows(t, e, fk, 2, "s.task_name IN ('A2', 'B2') AND s.status='pending' AND s.not_before>NOW_UTC()", "the second steps never fell asleep")
	stampCancel(t, e, fk, "through handlers")
	root := listedRoot(t, e, fk)
	finishWalk(t, e, root, beginWalk(t, e, root, 4000))

	out, err := e.Await(ctx, fk)
	assert.Must(assert.NoError(err))
	assert.Zero(c.of("A2")+c.of("B2"), "the sleeping steps are preempted")
	assert.Equal(1, c.of("HA"))
	assert.Equal(1, c.of("HB"))
	assert.Equal(1, c.of("J"), "every exit a handler of the Cancel: the fan-in runs")
	assert.Equal(workflow.StatusCompleted, out.Status)
	enginetest.AssertInvariants(t, e)
}

// TestClaim_ACoveredFanInHeldBehindARivalClaimIsLost pins the argument that lets a claim read a step's mark and its
// root's bits once: the only transaction that can update a covered fan-in's fresh row while a claim of it waits is a
// rival claim, and a claim that waited behind one finds the row no longer pending and takes nothing - it never acts on
// the mark with a root read from before the wait. Dispatch is driven by hand (no workers). Where no lock wait is
// visible (SQLite) it is skipped.
func TestClaim_ACoveredFanInHeldBehindARivalClaimIsLost(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	mux := hosts.NewMux()
	g := workflow.NewGraph("RivalClaim")
	for _, n := range []string{"Src", "A", "B", "J"} {
		g.SetURL(n, "rivalclaim/"+n)
	}
	g.AddTransition("Src", "A")
	g.AddTransition("Src", "B")
	g.AddTransition("A", "J")
	g.AddTransition("B", "J")
	g.SetFanIn("J")
	g.AddTransition("J", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("rivalclaim/g", g)
	var c counter
	for _, n := range []string{"Src", "A", "B", "J"} {
		mux.HandleTask("rivalclaim/"+n, c.task(n, noopTask))
	}
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.NoError(e.SetWorkers(0))
	assert.Must(assert.NoError(e.Startup(t.Context())))
	waiting := lockWaitsSQL(firstShard(e).DB().DriverName())
	if waiting == "" {
		t.Skip("no lock wait to observe on " + firstShard(e).DB().DriverName())
	}

	fk, err := e.Create(ctx, "rivalclaim/g", nil, nil)
	assert.Must(assert.NoError(err))
	shard, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	db := firstShard(e).DB()
	stepOf := func(task string) int {
		var id int
		assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name=?", flowID, task).Scan(&id)))
		return id
	}
	noTurn := func() {}
	for _, task := range []string{"Src", "A", "B"} {
		assert.Must(assert.NoError(e.processStep(ctx, shard, stepOf(task), noTurn)))
	}
	jID := stepOf("J")
	// J stands as a fan-in its cohort's resolution covered: marked, under its root's cancel bit.
	stampCancel(t, e, fk, "rival")
	_, err = db.ExecContext(ctx, "UPDATE dwarf_steps SET cancelling=1 WHERE step_id=?", jID)
	assert.Must(assert.NoError(err))

	// The rival claims J and holds its row while this engine's claim of it waits.
	rival, err := db.BeginTx(ctx, nil)
	assert.Must(assert.NoError(err))
	defer rival.Rollback()
	_, err = rival.ExecContext(ctx, "UPDATE dwarf_steps SET status='"+workflow.StatusRunning+"', lease_seq=lease_seq+1, lease_expires=DATE_ADD_MILLIS(NOW_UTC(), 600000) WHERE step_id=?", jID)
	assert.Must(assert.NoError(err))
	claimed := make(chan error, 1)
	go func() { claimed <- e.processStep(ctx, shard, jID, noTurn) }()
	// The wait is read on the rival's own connection: with no workers the pool has none to spare while the rival and
	// the waiting claim each hold one. PostgreSQL keeps a transaction's view of pg_stat_activity until it is cleared.
	deadline := time.Now().Add(30 * time.Second * enginetest.TimeoutScale())
	for {
		select {
		case err := <-claimed:
			t.Fatalf("the claim returned without waiting on the rival's row: %v", err)
		default:
		}
		if db.DriverName() == "pgx" {
			_, err := rival.ExecContext(ctx, "SELECT pg_stat_clear_snapshot()")
			assert.Must(assert.NoError(err))
		}
		var n int
		assert.Must(assert.NoError(rival.QueryRowContext(ctx, waiting).Scan(&n)))
		if n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the claim never waited on the rival's row")
		}
		time.Sleep(10 * time.Millisecond)
	}
	assert.Must(assert.NoError(rival.Commit()))

	select {
	case err := <-claimed:
		assert.NoError(err)
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("the claim never returned")
	}
	assert.Zero(c.of("J"), "the waiting claim takes nothing")
	var status string
	var cancelling int
	assert.NoError(db.QueryRowContext(ctx, "SELECT status, cancelling FROM dwarf_steps WHERE step_id=?", jID).Scan(&status, &cancelling))
	assert.Equal(workflow.StatusRunning, status, "the row stands as the rival claimed it")
	assert.Equal(1, cancelling)
}
