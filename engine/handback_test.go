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
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// redeliverOnCancel is a host that answers a call its context ended with flow.Redeliver after delay, as a host that
// cannot tell whether the remote finished might.
type redeliverOnCancel struct {
	*hosts.Mux
	delay time.Duration
}

func (h redeliverOnCancel) ExecuteTask(ctx context.Context, taskURL string, f *workflow.Flow) error {
	err := h.Mux.ExecuteTask(ctx, taskURL, f)
	if ctx.Err() != nil {
		f.Redeliver(h.delay, 1, h.delay, 0, 0)
		return nil
	}
	return err
}

// handbackRig is an engine running one flow whose one task, Work, runs work.
type handbackRig struct {
	e       *Engine
	flowKey string
	calls   atomic.Int32
	started chan struct{}
}

// newHandbackRig starts an engine on a graph of one task, Work, which runs work. With a redeliver delay, the host
// answers a call its context ended with flow.Redeliver after it. The flow is not created.
func newHandbackRig(t *testing.T, redeliver time.Duration, work func(ctx context.Context, f *workflow.Flow) error) *handbackRig {
	t.Helper()
	assert := testarossa.For(t)
	r := &handbackRig{started: make(chan struct{}, 1)}
	mux := hosts.NewMux()
	g := workflow.NewGraph("Handback")
	g.SetURL("Work", "handback/work")
	g.AddTransition("Work", workflow.End)
	mux.HandleGraph("handback/g", g)
	mux.HandleTask("handback/work", func(ctx context.Context, f *workflow.Flow) error {
		r.calls.Add(1)
		select {
		case r.started <- struct{}{}:
		default:
		}
		return work(ctx, f)
	})
	r.e = NewEngineUnderTest(t.Name())
	t.Cleanup(func() { r.e.Shutdown(context.Background()) })
	if redeliver > 0 {
		r.e.SetHost(redeliverOnCancel{Mux: mux, delay: redeliver})
	} else {
		r.e.SetHost(mux)
	}
	assert.MustNoError(r.e.Startup(t.Context()))
	return r
}

// create creates the flow.
func (r *handbackRig) create(t *testing.T) {
	t.Helper()
	assert := testarossa.For(t)
	var err error
	r.flowKey, err = r.e.Create(t.Context(), "handback/g", nil, nil)
	assert.MustNoError(err)
}

// awaitStarted waits for the task to be called.
func (r *handbackRig) awaitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-r.started:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("the task never started")
	}
}

// workRow is Work's step row as one read sees it.
type workRow struct {
	stepID, leaseSeq, attempt, redeliveries, parked, changesBytes int
	status                                                        string
	dueInMs                                                       float64
}

func (r *handbackRig) work(t *testing.T) workRow {
	t.Helper()
	var w workRow
	err := firstShard(r.e).DB().QueryRowContext(t.Context(),
		"SELECT step_id, lease_seq, attempt, redeliveries, parked, changes_bytes, status, DATE_DIFF_MILLIS(not_before, NOW_UTC()) FROM dwarf_steps WHERE task_name='Work'").
		Scan(&w.stepID, &w.leaseSeq, &w.attempt, &w.redeliveries, &w.parked, &w.changesBytes, &w.status, &w.dueInMs)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

// dispatchDone is the checkpoint Work's dispatches visit as each returns.
func (r *handbackRig) dispatchDone(t *testing.T) string {
	return diagnostics.Join(diagnostics.CheckpointClaimedDispatchDone, strconv.Itoa(firstShard(r.e).Index()), strconv.Itoa(r.work(t).stepID))
}

// TestHandback_AnInterruptedCall pins what an interrupted call leaves. One that fails - whatever its host made of the
// cancellation - is handed back as it was claimed: pending, its attempt, redeliveries, changes and generation
// untouched, due no sooner than its call's deadline plus the rerun margin (the default budget's, so parked asleep),
// not run again, its flow running. One that succeeds is recorded, and its flow goes on.
func TestHandback_AnInterruptedCall(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		work func(ctx context.Context, f *workflow.Flow) error
	}{
		{"its_contexts_error", func(ctx context.Context, f *workflow.Flow) error {
			<-ctx.Done()
			f.SetInt("x", 1)
			return ctx.Err()
		}},
		{"an_error_of_its_own", func(ctx context.Context, f *workflow.Flow) error {
			<-ctx.Done()
			return errors.New("the remote's own words for it")
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			r := newHandbackRig(t, 0, c.work)
			r.create(t)
			r.awaitStarted(t)
			claimed := r.work(t)
			r.e.crew.Load().Interrupt()
			enginetest.AwaitVisitCount(t, r.e.diags.Seams(), 1, 10*time.Second, r.dispatchDone(t))

			after := r.work(t)
			assert.Equal(workflow.StatusPending, after.status)
			assert.Equal(claimed.leaseSeq, after.leaseSeq, "the generation moved")
			assert.Zero(after.attempt)
			assert.Zero(after.redeliveries, "the hand-back counted a redelivery")
			assert.Equal(claimed.changesBytes, after.changesBytes, "the interrupted run's changes were kept")
			want := time.Duration(r.e.timeBudgetMs.Load())*time.Millisecond + defaultRerunMargin
			dueIn := time.Duration(after.dueInMs) * time.Millisecond
			assert.True(dueIn <= want && dueIn > want-10*time.Second*enginetest.TimeoutScale(), "due in %v, not about %v", dueIn, want)
			assert.Equal(parkedAsleep, after.parked)
			assert.Equal(int32(1), r.calls.Load())
			snap, err := r.e.Snapshot(t.Context(), r.flowKey)
			assert.MustNoError(err)
			assert.Equal(workflow.StatusRunning, snap.Status)
		})
	}

	t.Run("a_success", func(t *testing.T) {
		t.Parallel()
		assert := testarossa.For(t)
		r := newHandbackRig(t, 0, func(ctx context.Context, f *workflow.Flow) error {
			<-ctx.Done()
			f.SetInt("x", 1)
			return nil
		})
		r.create(t)
		r.awaitStarted(t)
		r.e.crew.Load().Interrupt()
		out, err := r.e.Await(t.Context(), r.flowKey)
		assert.MustNoError(err)
		assert.Equal(workflow.StatusCompleted, out.Status)
		assert.Equal(1, out.State.GetInt("x"))
	})
}

// TestHandback_ARedeliverOfAnInterruptedCall pins a Redeliver its host returned for a call the interrupt cut: it is
// redelivered as any Redeliver is - counted, the run's changes kept - and waits for the later of its backoff and the
// call's rerun time, since the remote may still be running it. A backoff shorter than the rerun time waits for the
// rerun time; a longer one keeps its own.
func TestHandback_ARedeliverOfAnInterruptedCall(t *testing.T) {
	t.Parallel()
	rerun := 2*time.Minute + defaultRerunMargin // the default budget, from the claim
	cases := []struct {
		name    string
		backoff time.Duration
		dueIn   time.Duration
	}{
		{"a_backoff_shorter_than_the_rerun_time", time.Second, rerun},
		{"a_backoff_longer_than_the_rerun_time", 10 * time.Minute, 10 * time.Minute},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			r := newHandbackRig(t, c.backoff, func(ctx context.Context, f *workflow.Flow) error {
				<-ctx.Done()
				f.SetInt("x", 1)
				return ctx.Err()
			})
			r.create(t)
			r.awaitStarted(t)
			claimed := r.work(t)
			r.e.crew.Load().Interrupt()
			enginetest.AwaitVisitCount(t, r.e.diags.Seams(), 1, 10*time.Second, r.dispatchDone(t))

			after := r.work(t)
			assert.Equal(workflow.StatusPending, after.status)
			assert.Equal(claimed.leaseSeq, after.leaseSeq)
			assert.Equal(1, after.redeliveries, "the redelivery was not counted")
			assert.True(after.changesBytes > claimed.changesBytes, "the run's changes were dropped")
			assert.Zero(after.attempt)
			dueIn := time.Duration(after.dueInMs) * time.Millisecond
			assert.True(dueIn <= c.dueIn && dueIn > c.dueIn-10*time.Second*enginetest.TimeoutScale(), "due in %v, not about %v", dueIn, c.dueIn)
			assert.Equal(parkedAsleep, after.parked)
			assert.Equal(int32(1), r.calls.Load())
		})
	}
}

// TestHandback_AnInterruptAfterRegistrationCutsTheCall pins an interrupt landing between a call's registration and
// the call: the call starts on a context already ended or about to end, the host reports the cancellation, and the step
// is handed back to wait out its rerun time like any interrupted call - not failed, nothing counted.
func TestHandback_AnInterruptAfterRegistrationCutsTheCall(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	r := newHandbackRig(t, 0, func(ctx context.Context, f *workflow.Flow) error {
		<-ctx.Done()
		return ctx.Err()
	})
	seams := r.e.diags.Seams()
	seams.Break(diagnostics.CheckpointTaskRegistered)
	defer seams.Resume(diagnostics.CheckpointTaskRegistered)
	r.create(t)
	assert.Must(assert.True(seams.WaitTimeout(t.Context(), diagnostics.CheckpointTaskRegistered, 10*time.Second*enginetest.TimeoutScale()), "the call was never registered"))
	r.e.crew.Load().Interrupt()
	seams.Resume(diagnostics.CheckpointTaskRegistered)
	enginetest.AwaitVisitCount(t, seams, 1, 10*time.Second, r.dispatchDone(t))

	after := r.work(t)
	assert.Equal(workflow.StatusPending, after.status)
	assert.Equal(parkedAsleep, after.parked, "not handed back at its rerun time")
	assert.True(after.dueInMs > 0, "due in %vms", after.dueInMs)
	assert.Zero(after.attempt)
}

// TestHandback_ARefusedCallIsNotMade pins Interruptible's refusal: a step claimed after the interrupt calls no host
// and goes back due at once.
func TestHandback_ARefusedCallIsNotMade(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	r := newHandbackRig(t, 0, func(ctx context.Context, f *workflow.Flow) error { return nil })
	r.e.crew.Load().Interrupt()
	r.create(t)
	enginetest.AwaitVisitCount(t, r.e.diags.Seams(), 1, 10*time.Second, r.dispatchDone(t))

	after := r.work(t)
	assert.Zero(r.calls.Load(), "the host was called after the interrupt")
	assert.Equal(workflow.StatusPending, after.status)
	assert.True(after.dueInMs <= 0, "due in %vms", after.dueInMs)
	assert.Zero(after.attempt)
}

// TestHandback_ASubgraphAskedForAsTheInterruptLandsIsSpawned pins the spawn's graph load on a context the interrupt
// does not reach: a task that answered the interrupt with flow.Subgraph asked for the child, its run stands, and the
// child is spawned - not resolved as a failed spawn with the interrupt's cancellation.
func TestHandback_ASubgraphAskedForAsTheInterruptLandsIsSpawned(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	mux := hosts.NewMux()
	root := workflow.NewGraph("HandbackSpawn")
	root.SetURL("Call", "handbackspawn/call")
	root.AddTransition("Call", workflow.End)
	mux.HandleGraph("handbackspawn/root", root)
	child := workflow.NewGraph("HandbackSpawnChild")
	child.SetURL("X", "handbackspawn/x")
	child.AddTransition("X", workflow.End)
	mux.HandleGraph("handbackspawn/child", child)
	started := make(chan struct{})
	mux.HandleTask("handbackspawn/call", func(ctx context.Context, f *workflow.Flow) error {
		close(started)
		<-ctx.Done()
		yield, err := f.Subgraph("handbackspawn/child", nil, nil)
		if yield {
			return nil
		}
		return err
	})
	mux.HandleTask("handbackspawn/x", noopTask)
	e := coverageEngine(t, mux)

	fk, err := e.Create(t.Context(), "handbackspawn/root", nil, nil)
	assert.MustNoError(err)
	<-started
	e.crew.Load().Interrupt()
	assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool {
		return treeRows(t, e, fk, false, "f.surgraph_flow_id<>0") == 1
	}), "the child was not spawned")
	assert.Equal(1, treeRows(t, e, fk, true, "s.task_name='Call' AND s.status='"+workflow.StatusRunning+"' AND s.parked=?", parkedSubgraph),
		"the caller is not parked on its child")
}

// TestHandback_ATerminateBeforeTheHandbackWins pins the hand-back's fence: a Terminate whose stops job took the step
// back between the interrupt and the hand-back leaves the hand-back matching nothing, and the step stays terminated.
func TestHandback_ATerminateBeforeTheHandbackWins(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	r := newHandbackRig(t, 0, func(ctx context.Context, f *workflow.Flow) error {
		<-ctx.Done()
		return ctx.Err()
	})
	seams := r.e.diags.Seams()
	seams.Break(diagnostics.CheckpointBeforeHandback)
	defer seams.Resume(diagnostics.CheckpointBeforeHandback)
	r.create(t)
	r.awaitStarted(t)
	done := r.dispatchDone(t)
	r.e.crew.Load().Interrupt()
	assert.Must(assert.True(seams.WaitTimeout(t.Context(), diagnostics.CheckpointBeforeHandback, 10*time.Second*enginetest.TimeoutScale()), "no hand-back"))

	assert.MustNoError(r.e.Terminate(t.Context(), r.flowKey, "stopped"))
	root := listedRoot(t, r.e, r.flowKey)
	finishWalk(t, r.e, root, beginWalk(t, r.e, root, 4000))
	out, err := r.e.Await(t.Context(), r.flowKey)
	assert.MustNoError(err)
	assert.Equal(workflow.StatusTerminated, out.Status)

	seams.Resume(diagnostics.CheckpointBeforeHandback)
	enginetest.AwaitVisitCount(t, seams, 2, 10*time.Second, done) // the preemption's dispatch, and the interrupted one
	assert.Equal(workflow.StatusTerminated, r.work(t).status, "the hand-back reopened a terminated step")
	enginetest.AssertInvariants(t, r.e)
}

// TestHandback_ContentionOnTheHandback pins the hand-back's write under lock contention: retried, it lands at the rerun
// time; contended on every attempt, it gives up leaving the step running at its claimed generation, for lease recovery,
// whose lease outlasts the call - never reset early, nor failed.
func TestHandback_ContentionOnTheHandback(t *testing.T) {
	t.Parallel()
	work := func(ctx context.Context, f *workflow.Flow) error {
		<-ctx.Done()
		return ctx.Err()
	}
	t.Run("retried", func(t *testing.T) {
		t.Parallel()
		assert := testarossa.For(t)
		r := newHandbackRig(t, 0, work)
		fault := diagnostics.Join(diagnostics.FaultHandbackContention, "Work")
		r.e.diags.Seams().InjectN(fault, 3)
		r.create(t)
		r.awaitStarted(t)
		r.e.crew.Load().Interrupt()
		enginetest.AwaitVisitCount(t, r.e.diags.Seams(), 1, 10*time.Second, r.dispatchDone(t))
		assert.Equal(3, r.e.diags.Seams().Trips(fault), "every armed contention tripped")
		after := r.work(t)
		assert.Equal(workflow.StatusPending, after.status)
		assert.Equal(parkedAsleep, after.parked, "not handed back at its rerun time")
	})
	t.Run("exhausted", func(t *testing.T) {
		t.Parallel()
		assert := testarossa.For(t)
		r := newHandbackRig(t, 0, work)
		fault := diagnostics.Join(diagnostics.FaultHandbackContention, "Work")
		r.e.diags.Seams().InjectN(fault, contentionMaxAttempts) // every attempt
		r.create(t)
		r.awaitStarted(t)
		claimed := r.work(t)
		r.e.crew.Load().Interrupt()
		enginetest.AwaitVisitCount(t, r.e.diags.Seams(), 1, 10*time.Second, r.dispatchDone(t))
		assert.Equal(contentionMaxAttempts, r.e.diags.Seams().Trips(fault))
		after := r.work(t)
		assert.Equal(workflow.StatusRunning, after.status, "a hand-back that never landed moved the step")
		assert.Equal(claimed.leaseSeq, after.leaseSeq)
		assert.Zero(after.attempt)
		snap, err := r.e.Snapshot(t.Context(), r.flowKey)
		assert.MustNoError(err)
		assert.Equal(workflow.StatusRunning, snap.Status)
	})
}
