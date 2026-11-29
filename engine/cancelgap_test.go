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
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestCancelInTransitionGap pins the one window Cancel's per-step mark cannot reach: a step whose completion
// write has landed (so it is terminal, never marked) but whose successor is not inserted yet (so there is
// nothing to mark). Without the flow-level cancel_watermark the successor is inserted unmarked and the flow
// runs to completed although Cancel returned nil; with it, the successor inherits the mark and is preempted.
// A and the Cancel routinely land in the same millisecond here, which is what a timestamp comparison lost.
func TestCancelInTransitionGap(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	var bRan atomic.Int32
	mux := hosts.NewMux()
	g := workflow.NewGraph("CancelGap")
	g.SetURL("A", "cgap/a")
	g.SetURL("B", "cgap/b")
	g.AddTransition("A", "B")
	g.AddTransition("B", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("cgap/g", g)
	mux.HandleTask("cgap/a", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("cgap/b", func(ctx context.Context, f *workflow.Flow) error { bRan.Add(1); return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// Freeze A after its completion write, before the transition inserts B.
	e.diags.Seams().Break(diagnostics.CheckpointBeforeTransitionTx)
	fk, err := e.Create(ctx, "cgap/g", nil, nil)
	assert.NoError(err)
	assert.True(e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointBeforeTransitionTx, 10*time.Second), "engine never reached checkpoint diagnostics.CheckpointBeforeTransitionTx")

	// Cancel lands in the gap: A is completed and B does not exist, so the per-step mark finds nothing.
	assert.NoError(e.Cancel(ctx, fk, "gap reason"))
	e.diags.Seams().Resume(diagnostics.CheckpointBeforeTransitionTx)

	outcome, err := e.Await(ctx, fk)
	if !assert.NoError(err) {
		return
	}
	assert.Equal(workflow.StatusCancelled, outcome.Status, "B must inherit the cancellation, not run the flow to completion")
	assert.Equal("gap reason", outcome.CancelReason)
	assert.Equal(int32(0), bRan.Load(), "B must be preempted, not run")
}

// TestCancelInTransitionGap_WideFanOut is the transition-gap Cancel on a fan-out wide enough to be inserted in
// several multi-row chunks - on PostgreSQL, a full array statement and a remainder of one row, which takes the
// single-row INSERT: every branch takes its mark from the watermark the transition's lock grab read, so every branch
// must be preempted and the flow must resolve cancelled.
func TestCancelInTransitionGap_WideFanOut(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	var workRan atomic.Int32
	mux := hosts.NewMux()
	g := workflow.NewGraph("CancelGapWide")
	g.SetURL("Seed", "cgapw/seed")
	g.SetURL("Work", "cgapw/work")
	g.SetURL("Join", "cgapw/join")
	g.SetFanIn("Join")
	g.AddTransitionForEach("Seed", "Work", "items", "n")
	g.AddTransitionChain("Work", "Join", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("cgapw/g", g)
	mux.HandleTask("cgapw/seed", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("cgapw/work", func(ctx context.Context, f *workflow.Flow) error { workRan.Add(1); return nil })
	mux.HandleTask("cgapw/join", func(ctx context.Context, f *workflow.Flow) error { return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	width := 150
	if sh, err := e.db.Shard(1); err == nil && sh.DB().DriverName() == "pgx" {
		width = successorArrayMax + 1
	}
	items := make([]int, width)
	e.diags.Seams().Break(diagnostics.CheckpointBeforeTransitionTx)
	fk, err := e.Create(ctx, "cgapw/g", map[string]any{"items": items}, nil)
	assert.NoError(err)
	assert.True(e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointBeforeTransitionTx, 10*time.Second), "engine never reached checkpoint diagnostics.CheckpointBeforeTransitionTx")

	assert.NoError(e.Cancel(ctx, fk, "wide gap"))
	e.diags.Seams().Resume(diagnostics.CheckpointBeforeTransitionTx)

	outcome, err := e.Await(ctx, fk)
	if !assert.NoError(err) {
		return
	}
	assert.Equal(workflow.StatusCancelled, outcome.Status, "every branch must inherit the cancellation")
	assert.Equal(int32(0), workRan.Load(), "every branch must be preempted, not run")
}

// TestCancelMarkSparesAHandlerInsertedAfterTheWatermark pins that Cancel's step mark stops at the watermark.
// The mark runs after the watermark commits, and in between a step can be preempted and route to its onError
// handler: the handler is inserted above the watermark, unmarked on purpose, since its source was covered.
// An unbounded mark then caught the handler and delivered the cancellation a second time - to the step
// written to catch it - and the flow settled cancelled instead of recovering.
func TestCancelMarkSparesAHandlerInsertedAfterTheWatermark(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	aStarted, aGo := make(chan struct{}), make(chan struct{})
	hStarted, hGo := make(chan struct{}), make(chan struct{})
	var bRan atomic.Int32
	mux := hosts.NewMux()
	g := workflow.NewGraph("CancelMarkWindow")
	g.SetURL("A", "cmark/a")
	g.SetURL("B", "cmark/b")
	g.SetURL("H", "cmark/h")
	g.AddTransition("A", "B")
	g.AddTransition("B", workflow.End)
	g.AddTransitionOnError("B", "H")
	g.AddTransition("H", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("cmark/g", g)
	mux.HandleTask("cmark/a", func(ctx context.Context, f *workflow.Flow) error {
		close(aStarted)
		<-aGo
		return nil
	})
	mux.HandleTask("cmark/b", func(ctx context.Context, f *workflow.Flow) error { bRan.Add(1); return nil })
	mux.HandleTask("cmark/h", func(ctx context.Context, f *workflow.Flow) error {
		close(hStarted)
		<-hGo
		f.SetBool("recovered", true)
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	fk, err := e.Create(ctx, "cmark/g", nil, nil)
	assert.NoError(err)
	<-aStarted

	// Cancel commits its watermark while A is running, and is held before it marks anything.
	e.diags.Seams().Break(diagnostics.CheckpointCancelBeforeMark)
	cancelled := make(chan error, 1)
	go func() { cancelled <- e.Cancel(ctx, fk, "window") }()
	assert.True(e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointCancelBeforeMark, 10*time.Second), "Cancel never reached its mark")

	// A finishes unmarked; B inherits the cancellation (A is at or below the watermark and was not covered),
	// is preempted, and routes to H - inserted above the watermark, unmarked.
	close(aGo)
	select {
	case <-hStarted:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("the handler never started")
	}

	// Now the mark runs, with H in flight.
	e.diags.Seams().Resume(diagnostics.CheckpointCancelBeforeMark)
	assert.NoError(<-cancelled)
	close(hGo)

	outcome, err := e.Await(ctx, fk)
	if !assert.NoError(err) {
		return
	}
	assert.Equal(int32(0), bRan.Load(), "B was preempted")
	assert.Equal(workflow.StatusCompleted, outcome.Status, "the handler that caught the cancellation recovers the flow")
	assert.True(outcome.State.GetBool("recovered"))
}

// TestCancelOncePerFlow pins that a flow is cancelled once. A handler catches the first cancellation and the
// flow carries on; a second Cancel - a host retrying a call whose response it lost - must not reach the
// recovered flow, so it neither re-marks the step now running nor overwrites the recorded reason. A re-mark
// would cancel a flow its author had recovered.
func TestCancelOncePerFlow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	aStarted, aGo := make(chan struct{}), make(chan struct{})
	cStarted, cGo := make(chan struct{}), make(chan struct{})
	mux := hosts.NewMux()
	g := workflow.NewGraph("CancelOnce")
	g.SetURL("A", "conce/a")
	g.SetURL("H", "conce/h")
	g.SetURL("C", "conce/c")
	g.AddTransition("A", workflow.End)
	g.AddTransitionOnError("A", "H")
	g.AddTransition("H", "C")
	g.AddTransition("C", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("conce/g", g)
	mux.HandleTask("conce/a", func(ctx context.Context, f *workflow.Flow) error {
		close(aStarted)
		<-aGo
		return nil
	})
	mux.HandleTask("conce/h", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("conce/c", func(ctx context.Context, f *workflow.Flow) error {
		close(cStarted)
		<-cGo
		f.SetBool("carriedOn", true)
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	fk, err := e.Create(ctx, "conce/g", nil, nil)
	assert.NoError(err)
	<-aStarted
	assert.NoError(e.Cancel(ctx, fk, "first"))
	close(aGo) // A finishes covered and routes to H, which recovers the flow into C
	select {
	case <-cStarted:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("the recovered flow never reached C")
	}

	assert.NoError(e.Cancel(ctx, fk, "second"), "a repeat is not an error")
	close(cGo)

	outcome, err := e.Await(ctx, fk)
	if !assert.NoError(err) {
		return
	}
	assert.Equal(workflow.StatusCompleted, outcome.Status, "the second Cancel must not reach the recovered flow")
	assert.True(outcome.State.GetBool("carriedOn"))
}

// TestCancel_RetryFinishesAFailedMark pins that a Cancel whose mark failed after its watermark committed is
// finished by the retry. The steps it left unmarked would otherwise run on, and a flow whose last step was among
// them completes uncancelled while the retry, finding the watermark set, reports success.
func TestCancel_RetryFinishesAFailedMark(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	aStarted, aGo := make(chan struct{}), make(chan struct{})
	mux := hosts.NewMux()
	g := workflow.NewGraph("CancelRetry")
	g.SetURL("A", "cretry/a")
	g.AddTransition("A", workflow.End) // A is the last step: no successor can inherit the mark
	mux.HandleGraph("cretry/g", g)
	mux.HandleTask("cretry/a", func(ctx context.Context, f *workflow.Flow) error {
		close(aStarted)
		<-aGo
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	release := sync.OnceFunc(func() { close(aGo) })
	defer release() // below the Shutdown defer, so it unwinds first

	fk, err := e.Create(ctx, "cretry/g", nil, nil)
	if !assert.NoError(err) {
		return
	}
	select {
	case <-aStarted:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("A never started")
	}

	e.diags.Seams().Inject(diagnostics.FaultCancelMarkErr)
	assert.Error(e.Cancel(ctx, fk, "stop"), "the mark failed after the watermark committed")
	assert.NoError(e.Cancel(ctx, fk, "again"), "the retry finishes the mark")
	release()

	outcome, err := e.Await(ctx, fk)
	if !assert.NoError(err) {
		return
	}
	assert.Equal(workflow.StatusCancelled, outcome.Status, "A was marked by the retry, so its completion is cancelled")
	assert.Equal("stop", outcome.CancelReason, "the first call's reason stands")
}

// TestCancelPreempt_ReasonReadErrorReleasesTheInFlightGauges pins that a Cancel-preempted step whose re-read of the
// cancel reason fails takes its bytes and step back out of the held-state gauges. The gauges count from before the
// read, and a return that skipped the decrement left them high for the life of the process.
func TestCancelPreempt_ReasonReadErrorReleasesTheInFlightGauges(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	var bRan atomic.Int32
	mux := hosts.NewMux()
	g := workflow.NewGraph("CancelReasonRead")
	g.SetURL("A", "creason/a")
	g.SetURL("B", "creason/b")
	g.AddTransition("A", "B")
	g.AddTransition("B", workflow.End)
	mux.HandleGraph("creason/g", g)
	// A's sleep holds B pending, so the Cancel marks B before it is claimed: its claim is the preempt. The sleep
	// outlasts the test and B is made due by hand once the mark has landed: a sleep sized to cover the Cancel is
	// outrun by a slow server, and B then runs unmarked.
	mux.HandleTask("creason/a", func(ctx context.Context, f *workflow.Flow) error {
		f.Sleep(time.Hour)
		return nil
	})
	mux.HandleTask("creason/b", func(ctx context.Context, f *workflow.Flow) error { bRan.Add(1); return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	e.diags.Seams().InjectN(diagnostics.FaultCancelReasonReadErr, 1)

	aDone := e.diags.Seams().Waiter(diagnostics.CheckpointClaimedDispatchDone)
	fk, err := e.Create(ctx, "creason/g", map[string]any{"doc": "held"}, nil)
	if !assert.NoError(err) {
		return
	}
	select {
	case <-aDone:
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("A was never dispatched")
	}
	bIDs := stepIDsByTask(t, e, "B")
	if !assert.Len(bIDs, 1) {
		return
	}
	assert.NoError(e.Cancel(ctx, fk, "stop"))
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	bDone := e.diags.Seams().Waiter(diagnostics.Join(diagnostics.CheckpointClaimedDispatchDone, "1", strconv.Itoa(bIDs[0])))
	_, err = db.ExecContext(ctx, "UPDATE dwarf_steps SET not_before=NOW_UTC() WHERE step_id=?", bIDs[0])
	assert.NoError(err)
	select {
	case <-bDone:
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("B was never dispatched")
	}

	assert.Equal(int64(0), e.inFlightStateSteps.Load(), "the failed dispatch still counts a step in flight")
	assert.Equal(int64(0), e.inFlightStateBytes.Load(), "the failed dispatch still counts its state bytes")
	assert.Equal(int32(0), bRan.Load(), "a preempted step runs no task")
	// The read failed, so the dispatch returned before preempting: B is left running, for lease recovery.
	var status string
	assert.NoError(db.QueryRowContext(ctx, "SELECT status FROM dwarf_steps WHERE step_id=?", bIDs[0]).Scan(&status))
	assert.Equal(workflow.StatusRunning, status)
}

// TestCancelWatermark_TakesNoStepLocks pins that Cancel's watermark transaction reads the steps without locking
// them. The orphan sweep's termination (terminateSubtree) locks steps, then flows; the watermark transaction locks
// flows, so a read of the steps that took shared locks there - as a subquery inside MySQL DML does - waits on the
// termination while holding the flow rows it wants next: a deadlock. Here the termination is held after locking its
// steps, and Cancel's watermark transaction must still commit. Meaningful on MySQL and Postgres; SQLite serializes the two writers outright,
// and SQL Server's plain reads take shared locks without READ_COMMITTED_SNAPSHOT.
func TestCancelWatermark_TakesNoStepLocks(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	g := workflow.NewGraph("CancelLocks")
	g.SetURL("A", "cancellocks/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph("cancellocks/g", g)
	started, release := make(chan struct{}, 1), make(chan struct{})
	mux.HandleTask("cancellocks/a", func(ctx context.Context, f *workflow.Flow) error {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	defer close(release)
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	if driver := db.DriverName(); driver != "mysql" && driver != "mariadb" && driver != "pgx" {
		t.Skip("the two writers serialize, or plain reads lock, on " + driver)
	}

	fk, err := e.Create(ctx, "cancellocks/g", nil, nil)
	assert.NoError(err)
	<-started

	e.diags.Seams().Break(diagnostics.CheckpointTerminateAfterStepsLocked)
	terminated := make(chan error, 1)
	go func() { terminated <- terminateTree(ctx, e, fk, "test") }()
	assert.True(e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointTerminateAfterStepsLocked, 10*time.Second*enginetest.TimeoutScale()),
		"the termination never locked the steps")

	marking := e.diags.Seams().Waiter(diagnostics.CheckpointCancelBeforeMark)
	cancelled := make(chan error, 1)
	go func() { cancelled <- e.Cancel(ctx, fk, "test") }()
	select {
	case <-marking:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		assert.True(false, "Cancel's watermark transaction waited on Terminate's step locks")
	}
	e.diags.Seams().Resume(diagnostics.CheckpointTerminateAfterStepsLocked)
	assert.NoError(<-terminated)
	assert.NoError(<-cancelled)
}
