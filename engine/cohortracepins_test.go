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

// Deterministic race pins for a cohort ARRIVAL against a flow-stopping operation. A non-final arrival takes no
// flow-row lock (the terminal-status guard is deferred to the arrival that resolves the cohort), and Terminate fences
// both kinds before that guard, by bumping the arriving step's lease generation: a late arrival, non-final or last,
// writes nothing, its counter included. The graceful-Cancel case pins that a last arrival in the
// completion-to-transition gap still carries the cancellation into the fan-in step it inserts.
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
	"github.com/microbus-io/sequel"
	"github.com/microbus-io/testarossa"
)

// cohortRaceRig runs A -> {X, Y} -> J with X and Y each held inside their task until released, so a test decides
// which branch arrives first and which arrives last.
type cohortRaceRig struct {
	e        *Engine
	fk       string
	db       *sequel.DB
	shard    int
	flowID   int
	releaseX func()
	releaseY func()
	jRuns    *atomic.Int32
}

func newCohortRaceRig(t *testing.T, prefix string) *cohortRaceRig {
	assert := testarossa.For(t)

	xGate, yGate := make(chan struct{}), make(chan struct{})
	xStarted, yStarted := make(chan struct{}, 1), make(chan struct{}, 1)
	r := &cohortRaceRig{
		releaseX: sync.OnceFunc(func() { close(xGate) }),
		releaseY: sync.OnceFunc(func() { close(yGate) }),
		jRuns:    &atomic.Int32{},
	}

	mux := hosts.NewMux()
	g := workflow.NewGraph("CohortRace")
	g.SetURL("A", prefix+"/a")
	g.SetURL("X", prefix+"/x")
	g.SetURL("Y", prefix+"/y")
	g.SetURL("J", prefix+"/j")
	g.SetFanIn("J")
	g.AddTransition("A", "X")
	g.AddTransition("A", "Y")
	g.AddTransition("X", "J")
	g.AddTransition("Y", "J")
	g.AddTransition("J", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph(prefix+"/g", g)
	mux.HandleTask(prefix+"/a", func(ctx context.Context, f *workflow.Flow) error { return nil })
	hold := func(started chan<- struct{}, gate <-chan struct{}) func(context.Context, *workflow.Flow) error {
		return func(ctx context.Context, f *workflow.Flow) error {
			started <- struct{}{}
			<-gate
			return nil
		}
	}
	mux.HandleTask(prefix+"/x", hold(xStarted, xGate))
	mux.HandleTask(prefix+"/y", hold(yStarted, yGate))
	mux.HandleTask(prefix+"/j", func(ctx context.Context, f *workflow.Flow) error {
		r.jRuns.Add(1)
		f.SetString("joined", "yes")
		return nil
	})

	r.e = NewEngineUnderTest(t.Name())
	assert.NoError(r.e.SetWorkers(4)) // both branches must be in their tasks at once
	r.e.SetHost(mux)
	assert.Must(assert.NoError(r.e.Startup(t.Context())))
	// Cleanups run LIFO: the gates open first, so no worker is left blocked in a task when Shutdown drains.
	t.Cleanup(func() { r.e.Shutdown(context.Background()) })
	t.Cleanup(func() { r.releaseX(); r.releaseY() })

	var err error
	r.fk, err = r.e.Create(t.Context(), prefix+"/g", nil, nil)
	assert.NoError(err)
	r.shard, _, r.flowID, _, err = keys.ParseFlowKey(r.fk)
	assert.NoError(err)
	sh, err := r.e.db.Shard(r.shard)
	assert.Must(assert.NoError(err))
	r.db = sh.DB()

	// Both branches inside their tasks means A's transition has committed, so A is past the checkpoint a test
	// arms next and will never freeze there.
	for _, started := range []chan struct{}{xStarted, yStarted} {
		select {
		case <-started:
		case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
			t.Fatal("a branch never started")
		}
	}
	return r
}

// arrivals reads the spawn step's cohort counters.
func (r *cohortRaceRig) arrivals(t *testing.T) (arrivals, size int) {
	assert := testarossa.For(t)
	assert.NoError(r.db.QueryRowContext(context.Background(),
		"SELECT cohort_arrivals, cohort_size FROM dwarf_steps WHERE flow_id=? AND task_name='A'", r.flowID).Scan(&arrivals, &size))
	return arrivals, size
}

// awaitArrivals waits for the spawn's arrival count to reach n, i.e. for the arrival's transaction to commit.
func (r *cohortRaceRig) awaitArrivals(t *testing.T, n int) {
	if !enginetest.WaitUntil(t, 10*time.Second, func() bool { got, _ := r.arrivals(t); return got == n }) {
		got, _ := r.arrivals(t)
		t.Fatalf("cohort_arrivals never reached %d (at %d)", n, got)
	}
}

// flowRow is everything a transition could write to the flow row. touch is included because the lock grab the
// terminal guard rides on flips it where the grab is an UPDATE; an unchanged touch is what proves no flow-row write
// committed.
type flowRow struct {
	status, finalState string
	stepID, touch      int
}

func (r *cohortRaceRig) flowRow(t *testing.T) flowRow {
	assert := testarossa.For(t)
	var row flowRow
	assert.NoError(r.db.QueryRowContext(context.Background(),
		"SELECT status, final_state, stopped_step_id, touch FROM dwarf_flows WHERE flow_id=?", r.flowID).Scan(&row.status, &row.finalState, &row.stepID, &row.touch))
	return row
}

// releaseFenced releases the transition held at CheckpointBeforeTransitionTx and waits for the dispatch of task's
// step to return, then checks the step was left as Terminate found it: completed and still advancing, its
// arrival never counted.
func (r *cohortRaceRig) releaseFenced(t *testing.T, task string) {
	assert := testarossa.For(t)
	var stepID int
	assert.NoError(r.db.QueryRowContext(context.Background(),
		"SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name=?", r.flowID, task).Scan(&stepID))
	done := diagnostics.Join(diagnostics.CheckpointClaimedDispatchDone, strconv.Itoa(r.shard), strconv.Itoa(stepID))
	base := r.e.diags.Seams().Visits(done)
	r.e.diags.Seams().Resume(diagnostics.CheckpointBeforeTransitionTx)
	enginetest.AwaitVisitCount(t, r.e.diags.Seams(), base+1, 10*time.Second, done)
	assert.Equal(1, enginetest.CountRows(t, r.e, r.shard, "SELECT COUNT(*) FROM dwarf_steps WHERE step_id=? AND status='"+
		workflow.StatusCompleted+"' AND advancing=1 AND branch_exit=0", stepID), "the fenced arrival changed its step")
}

func (r *cohortRaceRig) stepCount(t *testing.T) int {
	return enginetest.CountRows(t, r.e, r.shard, "SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=?", r.flowID)
}

// TestTerminateVsNonFinalCohortArrival_Deterministic pins a non-final arrival landing on a flow that the tree's
// termination (terminateSubtree, the orphan sweep's) stopped after the arriving step was marked completed. The arrival
// takes no flow-row lock, so the flow's status does not guard it; the termination's bump of its lease generation does. It must write nothing: not the spawn's counter,
// not the terminated flow's row, not a step.
func TestTerminateVsNonFinalCohortArrival_Deterministic(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newCohortRaceRig(t, "tnfa")

	// X completes first, so its arrival is the non-final one. Freeze it before its transition.
	r.e.diags.Seams().Break(diagnostics.CheckpointBeforeTransitionTx)
	r.releaseX()
	assert.True(r.e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointBeforeTransitionTx, 10*time.Second), "X never reached checkpoint diagnostics.CheckpointBeforeTransitionTx")

	assert.NoError(terminateTree(ctx, r.e, r.fk, "test"))
	before, stepsBefore := r.flowRow(t), r.stepCount(t)
	assert.Equal(workflow.StatusTerminated, before.status)

	// Release X: its arrival is fenced at the bump.
	r.releaseFenced(t, "X")

	arrivals, size := r.arrivals(t)
	assert.Equal(2, size)
	assert.Equal(0, arrivals)
	assert.Equal(before, r.flowRow(t))        // no flow-row write: status, final_state, step_id and touch untouched
	assert.Equal(stepsBefore, r.stepCount(t)) // nothing inserted into the terminated flow
	assert.Equal(int32(0), r.jRuns.Load())
	enginetest.AssertInvariants(t, r.e) // cohort_arrivals <= cohort_size among them
}

// TestTerminateVsLastCohortArrival_Deterministic pins the arrival that would resolve the cohort, landing on a flow
// the tree's termination (terminateSubtree) stopped after the last branch was marked completed but before its
// transition. The termination's bump of its lease generation fences it at the bump, before the deferred terminal-status guard: no counter moves, no fan-in
// step is inserted, and the flow row is not written.
func TestTerminateVsLastCohortArrival_Deterministic(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newCohortRaceRig(t, "tlca")

	// X arrives normally, leaving Y as the last arrival.
	r.releaseX()
	r.awaitArrivals(t, 1)

	r.e.diags.Seams().Break(diagnostics.CheckpointBeforeTransitionTx)
	r.releaseY()
	assert.True(r.e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointBeforeTransitionTx, 10*time.Second), "Y never reached checkpoint diagnostics.CheckpointBeforeTransitionTx")

	assert.NoError(terminateTree(ctx, r.e, r.fk, "test"))
	before, stepsBefore := r.flowRow(t), r.stepCount(t)
	assert.Equal(workflow.StatusTerminated, before.status)

	// Release Y: its arrival is fenced at the bump, so the cohort never resolves.
	r.releaseFenced(t, "Y")

	arrivals, size := r.arrivals(t)
	assert.Equal(2, size)
	assert.Equal(1, arrivals)
	assert.Equal(0, enginetest.CountRows(t, r.e, r.shard, "SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND task_name='J'", r.flowID))
	assert.Equal(1, enginetest.CountRows(t, r.e, r.shard, "SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND task_name='A' AND fan_in_step_id=0", r.flowID))
	assert.Equal(before, r.flowRow(t)) // nothing reached the flow row
	assert.Equal(stepsBefore, r.stepCount(t))
	assert.Equal(int32(0), r.jRuns.Load())
	enginetest.AssertInvariants(t, r.e)
}

// TestCancelVsLastCohortArrival_Deterministic pins graceful Cancel landing while the last branch sits between its
// completion write and its transition. No step is in progress for Cancel's mark to reach - every branch is
// already completed - so the cancellation can only arrive through the fan-in step the transition inserts: J must
// be inserted under the cancel mark, preempted without running, and the flow must end cancelled.
func TestCancelVsLastCohortArrival_Deterministic(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newCohortRaceRig(t, "cvla")

	r.releaseX()
	r.awaitArrivals(t, 1)

	r.e.diags.Seams().Break(diagnostics.CheckpointBeforeTransitionTx)
	r.releaseY()
	assert.True(r.e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointBeforeTransitionTx, 10*time.Second), "Y never reached checkpoint diagnostics.CheckpointBeforeTransitionTx")

	assert.NoError(r.e.Cancel(ctx, r.fk, "withdrawn"))
	assert.Equal(workflow.StatusRunning, r.flowRow(t).status) // Cancel does not stop the flow; the mark does

	r.e.diags.Seams().Resume(diagnostics.CheckpointBeforeTransitionTx)
	enginetest.AwaitFlowStatus(t, r.e, r.fk, workflow.StatusCancelled, 10*time.Second)

	arrivals, size := r.arrivals(t)
	assert.Equal(2, size)
	assert.Equal(2, arrivals)
	var jStatus string
	assert.NoError(r.db.QueryRowContext(ctx, "SELECT status FROM dwarf_steps WHERE flow_id=? AND task_name='J'", r.flowID).Scan(&jStatus))
	assert.Equal(workflow.StatusCancelled, jStatus) // inserted, then preempted at its claim
	assert.Equal(int32(0), r.jRuns.Load())          // the fan-in task never ran
	out, err := r.e.Snapshot(ctx, r.fk)
	if assert.NoError(err) {
		assert.Equal("withdrawn", out.CancelReason)
	}
	enginetest.AssertInvariants(t, r.e)
}

// Terminate can fence a completed sibling's arrival. If Fork counts that sibling as arrived,
// the fork must link it to the new fan-in and keep the fan-in's output in its final state.
func TestFork_ReconnectsCompletedSiblingWithFencedArrival(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second*enginetest.TimeoutScale())
	defer cancel()
	r := newCohortRaceRig(t, "forkfencedarrival")

	r.releaseX()
	r.awaitArrivals(t, 1)
	seams := r.e.diags.Seams()
	seams.Break(diagnostics.CheckpointBeforeTransitionTx)
	defer seams.Resume(diagnostics.CheckpointBeforeTransitionTx)
	r.releaseY()
	assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointBeforeTransitionTx, 10*time.Second*enginetest.TimeoutScale())))
	assert.Must(assert.NoError(terminateTree(ctx, r.e, r.fk, "test")))
	r.releaseFenced(t, "Y")

	steps, err := r.e.History(ctx, r.fk)
	assert.Must(assert.NoError(err))
	var xKey string
	for _, step := range steps {
		if step.TaskName == "X" {
			xKey = step.StepKey
		}
	}
	assert.Must(assert.NotEqual("", xKey))
	forkKey, err := r.e.Fork(ctx, xKey, nil)
	assert.Must(assert.NoError(err))
	// Y is copied with its fenced transition and its lease expired: the orphan repair replays it, and its arrival
	// resolves the fan-in.
	r.e.drainJanitorKinds(ctx, janitor.JobOrphanRepair)
	out, err := r.e.Await(ctx, forkKey)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, out.Status)
	assert.Equal(int32(1), r.jRuns.Load())
	assert.Equal("yes", out.State.GetString("joined"), "the fan-in's output must reach the final state")

	forkHistory, err := r.e.History(ctx, forkKey)
	assert.Must(assert.NoError(err))
	var ySuccessor, joinKey string
	for _, step := range forkHistory {
		switch step.TaskName {
		case "Y":
			ySuccessor = step.SuccessorKey
		case "J":
			joinKey = step.StepKey
		}
	}
	assert.Must(assert.NotEqual("", joinKey))
	assert.Equal(joinKey, ySuccessor, "the kept sibling must link to the new fan-in")
	_, _, forkID, _, err := keys.ParseFlowKey(forkKey)
	assert.Must(assert.NoError(err))
	assert.Equal(1, enginetest.CountRows(t, r.e, r.shard,
		"SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND task_name='Y' AND branch_exit=1 AND successor_id=0", forkID))
}

// TestFork_ReplaysAFencedArrivalInAnInnerCohort is the nested form of TestFork_ReconnectsCompletedSiblingWithFencedArrival:
// the fenced arrival is inside a sibling's inner fan-out, which therefore never converged. Fork copies that fan-out as
// a frame of its own, the fenced step to replay. Its copy must lead to its branches as its source did: with no forward
// edge, once the replay converges its cohort it reads as a completed tail, and the fork's final state is taken from it
// rather than from the outer fan-in.
func TestFork_ReplaysAFencedArrivalInAnInnerCohort(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second*enginetest.TimeoutScale())
	defer cancel()

	mux := hosts.NewMux()
	g := workflow.NewGraph("InnerFencedArrival")
	for _, name := range []string{"Outer", "Rerun", "Inner", "Fast", "Held", "InnerJoin", "OuterJoin"} {
		g.SetURL(name, "innerfenced/"+name)
	}
	g.AddTransitionFanOut("Outer", "Rerun", "Inner")
	g.AddTransitionFanOut("Inner", "Fast", "Held")
	g.AddTransitionChain("Fast", "InnerJoin", "OuterJoin", workflow.End)
	g.AddTransition("Held", "InnerJoin")
	g.AddTransition("Rerun", "OuterJoin")
	g.SetFanIn("InnerJoin")
	g.SetFanIn("OuterJoin")
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("innerfenced/g", g)
	for _, name := range []string{"Outer", "Rerun", "Inner", "Fast", "InnerJoin"} {
		mux.HandleTask("innerfenced/"+name, func(context.Context, *workflow.Flow) error { return nil })
	}
	gate := make(chan struct{})
	open := sync.OnceFunc(func() { close(gate) })
	mux.HandleTask("innerfenced/Held", func(context.Context, *workflow.Flow) error {
		<-gate
		return nil
	})
	var outerJoins atomic.Int32
	mux.HandleTask("innerfenced/OuterJoin", func(_ context.Context, f *workflow.Flow) error {
		outerJoins.Add(1)
		f.SetString("joined", "yes")
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	defer open() // below the Shutdown, so no worker is left in Held when it drains
	e.SetHost(mux)
	assert.Must(assert.NoError(e.SetWorkers(5)))
	assert.Must(assert.NoError(e.Startup(ctx)))
	fk, err := e.Create(ctx, "innerfenced/g", nil, nil)
	assert.Must(assert.NoError(err))
	shard, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	sh, err := e.db.Shard(shard)
	assert.Must(assert.NoError(err))
	r := &cohortRaceRig{e: e, fk: fk, db: sh.DB(), shard: shard, flowID: flowID}

	// Rerun has arrived at OuterJoin and Fast at InnerJoin; Held's arrival is held before its transition, then fenced by
	// the tree's termination.
	assert.Must(assert.True(enginetest.WaitUntil(t, 5*time.Second, func() bool {
		return enginetest.CountRows(t, e, shard,
			"SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND task_name IN ('Outer', 'Inner') AND cohort_arrivals=1", flowID) == 2
	})))
	seams := e.diags.Seams()
	seams.Break(diagnostics.CheckpointBeforeTransitionTx)
	defer seams.Resume(diagnostics.CheckpointBeforeTransitionTx)
	open()
	assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointBeforeTransitionTx, 5*time.Second*enginetest.TimeoutScale())))
	assert.Must(assert.NoError(terminateTree(ctx, e, fk, "test")))
	r.releaseFenced(t, "Held")

	var rerunKey string
	steps, err := e.History(ctx, fk)
	assert.Must(assert.NoError(err))
	for _, step := range steps {
		if step.TaskName == "Rerun" {
			rerunKey = step.StepKey
		}
	}
	assert.Must(assert.NotEqual("", rerunKey))
	forkKey, err := e.Fork(ctx, rerunKey, nil)
	assert.Must(assert.NoError(err))
	e.drainJanitorKinds(ctx, janitor.JobOrphanRepair)
	out, err := e.Await(ctx, forkKey)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, out.Status)
	assert.Equal(int32(1), outerJoins.Load())
	assert.Equal("yes", out.State.GetString("joined"), "the outer fan-in's output must reach the final state")

	_, _, forkID, _, err := keys.ParseFlowKey(forkKey)
	assert.Must(assert.NoError(err))
	assert.Equal(1, enginetest.CountRows(t, e, shard,
		"SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND task_name='InnerJoin'", forkID))
	assert.Equal(0, enginetest.CountRows(t, e, shard,
		"SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND task_name='Inner' AND successor_id=0", forkID),
		"the inner fan-out's copy leads to its branches")
	enginetest.AssertInvariants(t, e)
}

// forkAtFencedSibling runs Outer -> {Rerun, A} with Rerun -> J, J the fan-in and A's branch added by branch, with A's
// task held until Rerun has arrived. A's transition is then held before its transaction and fenced by the tree's
// termination, beforeFork runs on the source, and the closed flow is forked at Rerun, whose fork replays A's
// transition through the orphan repair. tasks holds A's task and the branch's others; Outer, Rerun and J do nothing
// but J's write of joined.
func forkAtFencedSibling(t *testing.T, prefix string, branch func(g *workflow.Graph),
	tasks map[string]func(context.Context, *workflow.Flow) error, beforeFork func(r *cohortRaceRig)) (*Engine, string) {
	t.Helper()
	assert := testarossa.For(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second*enginetest.TimeoutScale())
	defer cancel()

	mux := hosts.NewMux()
	g := workflow.NewGraph("FencedSibling")
	g.AddTransitionFanOut("Outer", "Rerun", "A")
	g.AddTransition("Rerun", "J")
	g.SetFanIn("J")
	g.AddTransition("J", workflow.End)
	branch(g)
	gate := make(chan struct{})
	open := sync.OnceFunc(func() { close(gate) })
	handlers := map[string]func(context.Context, *workflow.Flow) error{
		"Outer": func(context.Context, *workflow.Flow) error { return nil },
		"Rerun": func(context.Context, *workflow.Flow) error { return nil },
		"J": func(_ context.Context, f *workflow.Flow) error {
			f.SetString("joined", "yes")
			return nil
		},
	}
	for name, h := range tasks {
		handlers[name] = h
	}
	act := handlers["A"]
	handlers["A"] = func(ctx context.Context, f *workflow.Flow) error {
		<-gate
		return act(ctx, f)
	}
	for name, h := range handlers {
		g.SetURL(name, prefix+"/"+name)
		mux.HandleTask(prefix+"/"+name, h)
	}
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph(prefix+"/g", g)

	e := NewEngineUnderTest(t.Name())
	e.SetHost(mux)
	assert.Must(assert.NoError(e.SetWorkers(4)))
	assert.Must(assert.NoError(e.Startup(t.Context())))
	// Cleanups run LIFO: the gate opens first, so no worker is left in A when Shutdown drains.
	t.Cleanup(func() { e.Shutdown(context.Background()) })
	t.Cleanup(open)

	fk, err := e.Create(ctx, prefix+"/g", nil, nil)
	assert.Must(assert.NoError(err))
	shard, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	sh, err := e.db.Shard(shard)
	assert.Must(assert.NoError(err))
	r := &cohortRaceRig{e: e, fk: fk, db: sh.DB(), shard: shard, flowID: flowID}
	assert.Must(assert.True(enginetest.WaitUntil(t, 5*time.Second, func() bool {
		return enginetest.CountRows(t, e, shard,
			"SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND task_name='Outer' AND cohort_arrivals=1", flowID) == 1
	})))
	seams := e.diags.Seams()
	seams.Break(diagnostics.CheckpointBeforeTransitionTx)
	defer seams.Resume(diagnostics.CheckpointBeforeTransitionTx)
	open()
	assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointBeforeTransitionTx, 5*time.Second*enginetest.TimeoutScale())))
	assert.Must(assert.NoError(terminateTree(ctx, e, fk, "test")))
	r.releaseFenced(t, "A")
	if beforeFork != nil {
		beforeFork(r)
	}

	var rerunKey string
	steps, err := e.History(ctx, fk)
	assert.Must(assert.NoError(err))
	for _, step := range steps {
		if step.TaskName == "Rerun" {
			rerunKey = step.StepKey
		}
	}
	assert.Must(assert.NotEqual("", rerunKey))
	forkKey, err := e.Fork(ctx, rerunKey, nil)
	assert.Must(assert.NoError(err))
	e.drainJanitorKinds(ctx, janitor.JobOrphanRepair)
	return e, forkKey
}

// successorTask returns the task name of the step History shows after the step running task, "" for none.
func successorTask(steps []workflow.FlowStep, task string) string {
	byKey := map[string]string{}
	for _, s := range steps {
		byKey[s.StepKey] = s.TaskName
	}
	for _, s := range steps {
		if s.TaskName == task {
			return byKey[s.SuccessorKey]
		}
	}
	return ""
}

// TestFork_ReplaysAFencedInteriorStep pins a sibling whose fenced step is inside its branch, not its exit: copied to
// replay, the step inserts the rest of its branch in the fork, which then arrives at the fan-in. Counted as arrived
// instead, the fan-in converges without the branch's later steps.
func TestFork_ReplaysAFencedInteriorStep(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var bRuns atomic.Int32
	e, forkKey := forkAtFencedSibling(t, "fencedinterior", func(g *workflow.Graph) {
		g.AddTransitionChain("A", "B", "J")
	}, map[string]func(context.Context, *workflow.Flow) error{
		"A": func(_ context.Context, f *workflow.Flow) error {
			f.SetString("a", "yes")
			return nil
		},
		"B": func(_ context.Context, f *workflow.Flow) error {
			bRuns.Add(1)
			f.SetString("b", f.GetString("a"))
			return nil
		},
	}, nil)
	out, err := e.Await(t.Context(), forkKey)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, out.Status)
	assert.Equal(int32(1), bRuns.Load(), "B runs once, in the fork")
	assert.Equal("yes", out.State.GetString("b"))
	assert.Equal("yes", out.State.GetString("joined"))
	steps, err := e.History(t.Context(), forkKey)
	assert.Must(assert.NoError(err))
	assert.Equal("B", successorTask(steps, "A"))
	assert.Equal("J", successorTask(steps, "B"))
	enginetest.AssertInvariants(t, e)
}

// TestFork_ReplaysAFencedGoto pins a sibling whose fenced step asked for a Goto to another step of its branch, where its
// graph also has an edge into the fan-in: the replay follows the recorded Goto, so the branch runs on, rather than
// arriving at the fan-in from the step.
func TestFork_ReplaysAFencedGoto(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var detourRuns atomic.Int32
	e, forkKey := forkAtFencedSibling(t, "fencedgoto", func(g *workflow.Graph) {
		g.AddTransition("A", "J")
		g.AddTransitionGoto("A", "Detour")
		g.AddTransition("Detour", "J")
	}, map[string]func(context.Context, *workflow.Flow) error{
		"A": func(_ context.Context, f *workflow.Flow) error {
			f.Goto("Detour")
			return nil
		},
		"Detour": func(_ context.Context, f *workflow.Flow) error {
			detourRuns.Add(1)
			f.SetString("detour", "yes")
			return nil
		},
	}, nil)
	out, err := e.Await(t.Context(), forkKey)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, out.Status)
	assert.Equal(int32(1), detourRuns.Load(), "the replay follows A's Goto")
	assert.Equal("yes", out.State.GetString("detour"))
	steps, err := e.History(t.Context(), forkKey)
	assert.Must(assert.NoError(err))
	assert.Equal("Detour", successorTask(steps, "A"))
	enginetest.AssertInvariants(t, e)
}

// TestFork_ReplaysAFencedErrorRoute pins a sibling whose fenced step failed into its onError handler: the replay takes
// the recorded error route, so the handler runs in the fork and arrives at the fan-in for the branch.
func TestFork_ReplaysAFencedErrorRoute(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var handled atomic.Int32
	e, forkKey := forkAtFencedSibling(t, "fencederror", func(g *workflow.Graph) {
		g.AddTransition("A", "J")
		g.AddTransitionOnError("A", "Handle")
		g.AddTransition("Handle", "J")
	}, map[string]func(context.Context, *workflow.Flow) error{
		"A": func(context.Context, *workflow.Flow) error {
			return errors.New("A is broken")
		},
		"Handle": func(_ context.Context, f *workflow.Flow) error {
			handled.Add(1)
			f.SetString("handled", "yes")
			return nil
		},
	}, nil)
	out, err := e.Await(t.Context(), forkKey)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, out.Status)
	assert.Equal(int32(1), handled.Load(), "the replay routes A to its handler")
	assert.Equal("yes", out.State.GetString("handled"))
	enginetest.AssertInvariants(t, e)
}

// TestFork_ACoveredRunReplaysUncovered pins that a fork is under no cancellation: a fenced step its source's Cancel
// covered (cancelling=1, its cancellation not yet routed) is copied without the mark, so its replay transitions as an
// ordinary completion. Copied with it, the replay would take the cancellation, and the fork would end cancelled.
func TestFork_ACoveredRunReplaysUncovered(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	e, forkKey := forkAtFencedSibling(t, "fencedcovered", func(g *workflow.Graph) {
		g.AddTransitionChain("A", "B", "J")
	}, map[string]func(context.Context, *workflow.Flow) error{
		"A": func(context.Context, *workflow.Flow) error { return nil },
		"B": func(_ context.Context, f *workflow.Flow) error {
			f.SetString("b", "yes")
			return nil
		},
	}, func(r *cohortRaceRig) {
		// The shape a held caller's completion leaves when the tree closes before its cancellation is routed.
		_, err := r.db.ExecContext(context.Background(),
			"UPDATE dwarf_steps SET cancelling=1 WHERE flow_id=? AND task_name='A'", r.flowID)
		assert.Must(assert.NoError(err))
	})
	out, err := e.Await(t.Context(), forkKey)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, out.Status)
	assert.Equal("yes", out.State.GetString("b"))
	enginetest.AssertInvariants(t, e)
}
