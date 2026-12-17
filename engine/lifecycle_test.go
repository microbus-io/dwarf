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
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// heldShutdown starts e, holds a Create in a LoadGraph that ignores its ctx, and calls Shutdown, which then waits for
// that call. It returns once the Shutdown is under way, with the channels the Shutdown and the Create report on; the
// host's Release lets both finish.
func heldShutdown(t *testing.T, e *Engine, host *heldGraphHost) (stopped chan error, created chan error) {
	assert := testarossa.For(t)
	ctx := context.Background()
	e.SetHost(host)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	created = make(chan error, 1)
	go func() {
		_, err := e.Create(ctx, host.url, nil, nil)
		created <- err
	}()
	select {
	case <-host.entered:
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		assert.Must(assert.True(false, "Create never reached LoadGraph"))
	}
	stopped = make(chan error, 1)
	go func() {
		stopped <- e.Shutdown(ctx)
	}()
	select {
	case <-host.cancelled:
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		assert.Must(assert.True(false, "Shutdown never cancelled the call it admitted"))
	}
	return stopped, created
}

// receive waits for ch, failing the test if it does not report within the hang ceiling.
func receive(t *testing.T, ch chan error, what string) error {
	select {
	case err := <-ch:
		return err
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		assert := testarossa.For(t)
		assert.Must(assert.True(false, "%s never returned", what))
		return nil
	}
}

// TestLifecycle_StartupDuringShutdownRefusesAtOnce pins that a Startup called while a Shutdown's stop is under way
// refuses with a 409 at once: an engine does not start again once Shutdown has been called, and waiting behind a stop
// that a hung call holds would answer the same, later.
func TestLifecycle_StartupDuringShutdownRefusesAtOnce(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	host := newHeldGraphHost(ingressSoloMux("lifecycle.restart"), "lifecycle.restart/held", false)
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	defer host.Release() // below the Shutdown defer, so it unwinds first: a held LoadGraph would hold the drain
	stopped, created := heldShutdown(t, e, host)

	assert.Equal(http.StatusConflict, errors.StatusCode(e.Startup(t.Context())))
	select {
	case <-e.stopped:
		assert.Must(assert.True(false, "the stop finished while the host still held a call it admitted"))
	default:
	}
	host.Release()
	assert.NoError(receive(t, stopped, "Shutdown"))
	assert.False(e.started.Load())
	assert.Equal(http.StatusServiceUnavailable, errors.StatusCode(receive(t, created, "Create")))
}

// TestLifecycle_ShutdownDuringShutdownWaitsForIt pins that a Shutdown called while another is under way returns only
// once the engine has stopped, not at once because the first has already flipped started.
func TestLifecycle_ShutdownDuringShutdownWaitsForIt(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	host := newHeldGraphHost(ingressSoloMux("lifecycle.twice"), "lifecycle.twice/held", false)
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	defer host.Release() // below the Shutdown defer, so it unwinds first: a held LoadGraph would hold the drain
	stopped, created := heldShutdown(t, e, host)

	stoppedAgain := make(chan error, 1)
	go func() {
		stoppedAgain <- e.Shutdown(ctx)
	}()
	select {
	case <-stoppedAgain:
		assert.Must(assert.True(false, "a second Shutdown returned while the first was still under way"))
	case <-time.After(200 * time.Millisecond):
	}

	host.Release()
	assert.NoError(receive(t, stopped, "the first Shutdown"))
	assert.NoError(receive(t, stoppedAgain, "the second Shutdown"))
	assert.False(e.started.Load())
	assert.Equal(0, e.db.NumShards(), "the shards are still open")
	assert.Equal(http.StatusServiceUnavailable, errors.StatusCode(receive(t, created, "Create")))
}

// TestLifecycle_ShutdownDuringAFailingStartupWaitsForIt pins that a Shutdown called while Startup is under way waits
// for it. Held just after the engine reports itself started - before the crew is built, and with initRuntime set to
// fail there - a Shutdown that did not wait would take the engine over from the Startup and drain a runtime that was
// never finished; waiting, it finds the failed Startup's engine stopped. A Shutdown was called, so no retry starts it.
func TestLifecycle_ShutdownDuringAFailingStartupWaitsForIt(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(ingressSoloMux("lifecycle.failing"))
	seams := e.diags.Seams()
	seams.Break(diagnostics.CheckpointRuntimeStarted)
	defer seams.Resume(diagnostics.CheckpointRuntimeStarted)
	held := seams.Waiter(diagnostics.CheckpointRuntimeStarted)
	seams.Inject(diagnostics.FaultInitRuntime)

	started := make(chan error, 1)
	go func() {
		started <- e.Startup(t.Context())
	}()
	select {
	case <-held:
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		assert.Must(assert.True(false, "Startup never reached its runtime"))
	}
	stopped := make(chan error, 1)
	go func() {
		stopped <- e.Shutdown(ctx)
	}()
	select {
	case err := <-stopped:
		assert.Must(assert.True(false, "Shutdown ran while Startup was under way: %v", err))
	case <-time.After(200 * time.Millisecond):
	}

	seams.Resume(diagnostics.CheckpointRuntimeStarted)
	assert.Error(receive(t, started, "Startup"), "the injected fault")
	assert.NoError(receive(t, stopped, "Shutdown"))
	assert.False(e.started.Load())
	assert.Equal(0, e.db.NumShards(), "the shards are still open")
	assert.Equal(http.StatusConflict, errors.StatusCode(e.Startup(t.Context())), "a Startup after a Shutdown started the engine")
}

// countingMux serves prefix/g, one task A that runs work, and counts A's calls.
func countingMux(prefix string, calls *atomic.Int32, work func(ctx context.Context, f *workflow.Flow) error) *hosts.Mux {
	mux := hosts.NewMux()
	g := workflow.NewGraph("Counted")
	g.SetURL("A", prefix+"/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph(prefix+"/g", g)
	mux.HandleTask(prefix+"/a", func(ctx context.Context, f *workflow.Flow) error {
		calls.Add(1)
		return work(ctx, f)
	})
	return mux
}

// TestLifecycle_AFailedStartupCanBeRetriedAndAShutdownIsFinal pins what Startup and the construction-time setters
// accept: a failed Startup can be called again, a started engine refuses another with a 409, and once Shutdown has
// been called Startup and the setters refuse - on an engine never started too.
func TestLifecycle_AFailedStartupCanBeRetriedAndAShutdownIsFinal(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(ingressSoloMux("lifecycle.retry"))
	e.diags.Seams().Inject(diagnostics.FaultInitRuntime)
	assert.Error(e.Startup(t.Context()), "the injected fault")
	assert.Must(assert.NoError(e.Startup(t.Context()), "a failed Startup cannot be retried"))
	assert.Equal(http.StatusConflict, errors.StatusCode(e.Startup(t.Context())), "a started engine started again")
	runCtx, cancel := context.WithTimeout(ctx, 30*time.Second*enginetest.TimeoutScale())
	defer cancel()
	_, outcome, err := e.Run(runCtx, "lifecycle.retry/g", nil, nil)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusCompleted, outcome.Status)
	}
	assert.NoError(e.Shutdown(ctx))
	assert.Equal(http.StatusConflict, errors.StatusCode(e.Startup(t.Context())), "a shut down engine started again")
	assert.Equal(http.StatusConflict, errors.StatusCode(e.SetWorkers(4)), "a setter after Shutdown")

	never := NewEngine()
	assert.NoError(never.Shutdown(ctx))
	assert.Equal(http.StatusConflict, errors.StatusCode(never.SetWorkers(4)), "a setter after Shutdown of an engine never started")
	assert.Equal(http.StatusConflict, errors.StatusCode(never.Startup(t.Context())), "Startup after Shutdown of an engine never started")
}

// TestLifecycle_AShutdownBeforeTheLaunchStopsStartup pins Startup's last read of a Shutdown request: called while
// Startup is opening its shards - its migrations, say - Shutdown returns by its deadline, the stop waiting behind
// Startup, and Startup then launches nothing and returns 503, the stop finishing at once after it.
func TestLifecycle_AShutdownBeforeTheLaunchStopsStartup(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var calls atomic.Int32
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(countingMux("lifecycle.launch", &calls, func(ctx context.Context, f *workflow.Flow) error { return nil }))
	seams := e.diags.Seams()
	seams.Break(diagnostics.CheckpointBeforeLaunch)
	defer seams.Resume(diagnostics.CheckpointBeforeLaunch)
	held := seams.Waiter(diagnostics.CheckpointBeforeLaunch)
	started := make(chan error, 1)
	go func() {
		started <- e.Startup(t.Context())
	}()
	select {
	case <-held:
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		assert.Must(assert.True(false, "Startup never reached its launch"))
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	begin := time.Now()
	err := e.Shutdown(shutCtx)
	assert.True(errors.Is(err, context.DeadlineExceeded), "Shutdown returned %v", err)
	assert.True(time.Since(begin) < 10*time.Second*enginetest.TimeoutScale(), "Shutdown did not keep to its deadline")

	seams.Resume(diagnostics.CheckpointBeforeLaunch)
	assert.Equal(http.StatusServiceUnavailable, errors.StatusCode(receive(t, started, "Startup")))
	assert.NoError(e.Shutdown(context.Background()))
	assert.False(e.started.Load())
	assert.Equal(0, e.db.NumShards(), "the shards are still open")
	assert.Zero(calls.Load())
}

// TestLifecycle_AShutdownDuringTheLaunch pins a Shutdown that lands after Startup's last read of one: Startup finishes
// and returns nil, the stop follows at once, and nothing is claimed in between - a candidate already cached included.
// Called with no deadline, nothing interrupts, so only the claim gate keeps the step from running. Called with a
// cancelled ctx, its cutoff fires before the crew exists, and still reaches it.
func TestLifecycle_AShutdownDuringTheLaunch(t *testing.T) {
	t.Parallel()
	for _, cutoff := range []bool{false, true} {
		t.Run(map[bool]string{false: "no_deadline", true: "a_cancelled_ctx"}[cutoff], func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			var calls atomic.Int32
			e := NewEngineUnderTest(t.Name())
			defer e.Shutdown(context.Background())
			e.SetHost(countingMux("lifecycle.during", &calls, func(ctx context.Context, f *workflow.Flow) error { return nil }))
			seams := e.diags.Seams()
			seams.Break(diagnostics.CheckpointRuntimeStarted)
			defer seams.Resume(diagnostics.CheckpointRuntimeStarted)
			held := seams.Waiter(diagnostics.CheckpointRuntimeStarted)
			started := make(chan error, 1)
			go func() {
				started <- e.Startup(t.Context())
			}()
			select {
			case <-held:
			case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
				assert.Must(assert.True(false, "Startup never reached its runtime"))
			}
			// The engine reports itself started, so the call is admitted, and its step is offered to the cache before
			// the crew exists.
			_, err := e.Create(t.Context(), "lifecycle.during/g", nil, nil)
			assert.Must(assert.NoError(err))

			stopped := make(chan error, 1)
			if cutoff {
				cancelled, cancel := context.WithCancel(context.Background())
				cancel()
				assert.True(errors.Is(e.Shutdown(cancelled), context.Canceled), "a Shutdown on a cancelled ctx waited")
			} else {
				go func() {
					stopped <- e.Shutdown(context.Background())
				}()
				assert.Must(assert.True(enginetest.WaitUntil(t, 10*time.Second, e.stopRequested.Load), "Shutdown was never called"))
			}

			_, err = e.Create(t.Context(), "lifecycle.during/g", nil, nil)
			assert.Equal(http.StatusServiceUnavailable, errors.StatusCode(err), "a call was admitted after Shutdown was called")

			seams.Resume(diagnostics.CheckpointRuntimeStarted)
			assert.Must(assert.NoError(receive(t, started, "Startup")))
			if cutoff {
				assert.True(e.crew.Load().Interrupted(), "the cutoff that fired during the launch was lost")
				assert.NoError(e.Shutdown(context.Background()))
			} else {
				assert.NoError(receive(t, stopped, "Shutdown"))
			}
			assert.Zero(calls.Load(), "a step was claimed after Shutdown was called")
		})
	}
}

// TestLifecycle_ALaterShutdownsCutoffInterrupts pins that each Shutdown call arms its own cutoff: a first one with no
// deadline interrupts nothing, and a second with a deadline interrupts the call the stop is waiting on, so both return.
func TestLifecycle_ALaterShutdownsCutoffInterrupts(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var calls atomic.Int32
	inCall := make(chan struct{})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	defer e.interrupt() // ahead of the Shutdown defer: a test that fails with the call still running would hang on it
	e.SetHost(countingMux("lifecycle.later", &calls, func(ctx context.Context, f *workflow.Flow) error {
		close(inCall)
		<-ctx.Done()
		return ctx.Err()
	}))
	assert.Must(assert.NoError(e.Startup(t.Context())))
	_, err := e.Create(t.Context(), "lifecycle.later/g", nil, nil)
	assert.Must(assert.NoError(err))
	<-inCall

	first := make(chan error, 1)
	go func() {
		first <- e.Shutdown(context.Background())
	}()
	select {
	case err := <-first:
		assert.Must(assert.True(false, "a Shutdown with no deadline returned with a call running: %v", err))
	case <-time.After(300 * time.Millisecond):
	}
	second, cancel := context.WithTimeout(context.Background(), 2*time.Second*enginetest.TimeoutScale())
	defer cancel()
	// Its cutoff ends the call the stop waits on; the stop may outlast its own deadline, so what shows the cutoff
	// worked is the first call, which has none, returning once the stop is done.
	if err := e.Shutdown(second); err != nil {
		assert.True(errors.Is(err, context.DeadlineExceeded), "%v", err)
	}
	assert.NoError(receive(t, first, "the first Shutdown"), "the second Shutdown's cutoff did not end the stop")
	assert.Equal(int32(1), calls.Load())
}

// TestLifecycle_ACallThatIgnoresItsInterrupt pins Shutdown's deadline over a call that does not stop when interrupted:
// Shutdown returns ctx's error by its deadline while the stop goes on, and the call's outcome, when it finally
// returns, is recorded on shards still open - here a success, which completes the flow.
func TestLifecycle_ACallThatIgnoresItsInterrupt(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var calls atomic.Int32
	inCall, release := make(chan struct{}), make(chan struct{})
	mux := countingMux("lifecycle.ignores", &calls, func(ctx context.Context, f *workflow.Flow) error {
		close(inCall)
		<-release
		return nil
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	// A reader of the same database, outlasting e's stop, to read what it recorded.
	reader := NewEngineUnderTest(t.Name())
	defer reader.Shutdown(context.Background())
	reader.SetHost(mux)
	assert.Must(assert.NoError(reader.SetWorkers(0)))
	assert.Must(assert.NoError(reader.Startup(t.Context())))

	fk, err := e.Create(t.Context(), "lifecycle.ignores/g", nil, nil)
	assert.Must(assert.NoError(err))
	<-inCall
	shutCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	begin := time.Now()
	err = e.Shutdown(shutCtx)
	assert.True(errors.Is(err, context.DeadlineExceeded), "Shutdown returned %v", err)
	assert.True(time.Since(begin) < 10*time.Second*enginetest.TimeoutScale(), "Shutdown did not keep to its deadline")
	select {
	case <-e.stopped:
		assert.Must(assert.True(false, "the stop finished with a call still running"))
	default:
	}

	close(release)
	assert.NoError(e.Shutdown(context.Background()))
	out, err := reader.Snapshot(t.Context(), fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, out.Status, "the late success was not recorded")
	assert.Equal(int32(1), calls.Load())
}

// TestLifecycle_AStandbyRunsAHandedBackStepAtItsRerunTime pins the whole path through a real Shutdown: its cutoff
// interrupts a call, the step is handed back, the engine stops, and a standby on the same database runs the step only
// once its rerun time - the call's deadline from its claim plus the rerun margin - has passed.
func TestLifecycle_AStandbyRunsAHandedBackStepAtItsRerunTime(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	const budget, margin = 2 * time.Second, time.Second
	var calls atomic.Int32
	var rerunAt atomic.Int64
	inCall := make(chan struct{})
	mux := countingMux("lifecycle.standby", &calls, func(ctx context.Context, f *workflow.Flow) error {
		if calls.Load() > 1 {
			rerunAt.Store(time.Now().UnixNano())
			return nil
		}
		close(inCall)
		<-ctx.Done()
		return ctx.Err()
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(mux)
	e.leaseMargin = 5 * time.Second
	e.rerunMargin = margin
	assert.Must(assert.NoError(e.Startup(t.Context())))
	standby := NewEngineUnderTest(t.Name())
	defer standby.Shutdown(context.Background())
	standby.SetHost(mux)
	assert.Must(assert.NoError(standby.Startup(t.Context())))

	beforeClaim := time.Now()
	fk, err := e.Create(t.Context(), "lifecycle.standby/g", nil, &workflow.FlowOptions{TimeBudget: budget})
	assert.Must(assert.NoError(err))
	select {
	case <-inCall:
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		assert.Must(assert.True(false, "the task never started"))
	}
	shutCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	e.Shutdown(shutCtx)
	assert.NoError(e.Shutdown(context.Background())) // the stop, finished
	// Handed back by the interrupted worker itself: pending at the rerun time, nothing counted, the generation as
	// claimed. A take-back would have bumped the generation.
	var status string
	var leaseSeq, attempt, redeliveries int
	var dueInMs float64
	assert.Must(assert.NoError(firstShard(standby).DB().QueryRowContext(t.Context(),
		"SELECT status, lease_seq, attempt, redeliveries, DATE_DIFF_MILLIS(not_before, NOW_UTC()) FROM dwarf_steps WHERE task_name='A'").
		Scan(&status, &leaseSeq, &attempt, &redeliveries, &dueInMs)))
	if calls.Load() == 1 { // the standby has not run it yet
		assert.Equal(workflow.StatusPending, status)
		assert.Equal(1, leaseSeq, "the step was not handed back by its own worker")
		assert.True(dueInMs > 0, "due already")
	}
	assert.Zero(attempt)
	assert.Zero(redeliveries)

	awaitCtx, cancelAwait := context.WithTimeout(context.Background(), 60*time.Second*enginetest.TimeoutScale())
	defer cancelAwait()
	out, err := standby.Await(awaitCtx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, out.Status)
	assert.Equal(int32(2), calls.Load())
	ranAfter := time.Unix(0, rerunAt.Load()).Sub(beforeClaim)
	assert.True(ranAfter >= budget+margin-5*time.Millisecond, "the standby ran it %v after the claim, before its rerun time (%v)", ranAfter, budget+margin)
}

// TestLifecycle_AShutdownWhoseCtxEndsInterrupts pins the cutoff when a Shutdown's ctx ends while the stop waits on a
// call: the call that returns ctx's error has interrupted the crew before it returns. Armed with context.AfterFunc and
// disarmed as the call returns, the cutoff was lost in nearly every call.
func TestLifecycle_AShutdownWhoseCtxEndsInterrupts(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var calls atomic.Int32
	inCall := make(chan struct{})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	defer e.interrupt() // ahead of the Shutdown defer: a test that fails with the call still running would hang on it
	e.SetHost(countingMux("lifecycle.ctxends", &calls, func(ctx context.Context, f *workflow.Flow) error {
		close(inCall)
		<-ctx.Done()
		return ctx.Err()
	}))
	assert.Must(assert.NoError(e.Startup(t.Context())))
	_, err := e.Create(t.Context(), "lifecycle.ctxends/g", nil, nil)
	assert.Must(assert.NoError(err))
	<-inCall

	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() {
		stopped <- e.Shutdown(ctx)
	}()
	time.Sleep(100 * time.Millisecond) // the stop is under way, waiting on the call
	cancel()
	assert.True(errors.Is(receive(t, stopped, "Shutdown"), context.Canceled))
	assert.Must(assert.True(e.interruptRequested.Load(), "the Shutdown returned on its ctx's end without interrupting"))
	assert.Must(assert.True(enginetest.WaitUntil(t, 10*time.Second, e.crew.Load().Interrupted), "the crew was never interrupted"))
	assert.NoError(e.Shutdown(context.Background()))
}

// stuckCleanupCtx is a context whose cancellation cleanup blocks: a context derived from it registers through its own
// AfterFunc, and the stop that a cancelled child calls to deregister waits for release - as a tracer's or a host's
// context type might.
type stuckCleanupCtx struct {
	context.Context
	release chan struct{}
}

func (c stuckCleanupCtx) Done() <-chan struct{} { return make(chan struct{}) }

func (c stuckCleanupCtx) AfterFunc(f func()) (stop func() bool) {
	return func() bool {
		<-c.release
		return true
	}
}

// stuckCleanupTracer is a tracer whose span for task A has a stuckCleanupCtx.
type stuckCleanupTracer struct {
	noop.Tracer
	release chan struct{}
}

func (t stuckCleanupTracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	ctx, span := t.Tracer.Start(ctx, name, opts...)
	if name != "A" { // only the task's span, named for its task: the engine's own calls run on the others
		return ctx, span
	}
	return stuckCleanupCtx{Context: ctx, release: t.release}, span
}

type stuckCleanupProvider struct {
	noop.TracerProvider
	release chan struct{}
}

func (p stuckCleanupProvider) Tracer(name string, opts ...trace.TracerOption) trace.Tracer {
	return stuckCleanupTracer{release: p.release}
}

// TestLifecycle_ACancellationThatBlocksDoesNotHoldShutdown pins that the crew's interrupt runs off the Shutdown
// caller: a task context whose cancellation cleanup blocks - here a tracer's - holds only the goroutine that cancels
// it, and the Shutdown whose ctx ended returns at once, the cutoff published.
func TestLifecycle_ACancellationThatBlocksDoesNotHoldShutdown(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var calls atomic.Int32
	inCall := make(chan struct{})
	release := make(chan struct{})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	defer close(release) // ahead of the Shutdown defer: the stuck cleanup would hold the stop
	assert.NoError(e.SetTracerProvider(stuckCleanupProvider{release: release}))
	e.SetHost(countingMux("lifecycle.stuck", &calls, func(ctx context.Context, f *workflow.Flow) error {
		close(inCall)
		<-ctx.Done()
		return ctx.Err()
	}))
	assert.Must(assert.NoError(e.Startup(t.Context())))
	_, err := e.Create(t.Context(), "lifecycle.stuck/g", nil, nil)
	assert.Must(assert.NoError(err))
	<-inCall

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	returned := make(chan error, 1)
	go func() {
		returned <- e.Shutdown(cancelled)
	}()
	select {
	case err := <-returned:
		assert.True(errors.Is(err, context.Canceled), "%v", err)
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		assert.Must(assert.True(false, "a Shutdown whose ctx had ended was held by a task context's cleanup"))
	}
	assert.True(e.interruptRequested.Load())
}
