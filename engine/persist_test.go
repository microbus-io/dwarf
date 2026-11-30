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
	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
	"github.com/microbus-io/testarossa"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// shortPersistBackoff is the retry schedule tests use so they do not sit out the production 1+2+4 seconds.
// Set on the engine (e.persistBackoff = shortPersistBackoff) before Startup - it is a read-only value, not
// a mutable global, so parallel tests each shorten their own engine without racing.
// firstShard is the engine's shard 1, where these tests write their rows.
func firstShard(e *Engine) *database.Shard {
	sh, _ := e.db.Shard(1)
	return sh
}

var shortPersistBackoff = []time.Duration{5 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond}

// TestPersist_TransientWriteErrorIsAbsorbedWithoutReExecution is the payoff of retrying the WRITE rather than
// the task. The step-completion write fails once with a non-contention database error - a failover, a dropped
// connection, a momentary connection-limit rejection. The retry loop lands it on the next attempt, and the task
// is NOT re-executed: its side effects fire exactly once.
//
// Re-dispatching instead (which is what happens with no retry: the step is left `running` and lease recovery
// takes it) would have re-run the task. That is the difference this test exists to pin.
func TestPersist_TransientWriteErrorIsAbsorbedWithoutReExecution(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	// A one-task flow whose task counts its executions - the number the whole design turns on, since an
	// execution is where side effects fire.
	var runs atomic.Int32
	mux := hosts.NewMux()
	g := workflow.NewGraph("Persist")
	g.SetURL("A", "p/transient/a")
	g.AddTransition("A", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("p/transient/wf", g)
	mux.HandleTask("p/transient/a", func(ctx context.Context, f *workflow.Flow) error {
		runs.Add(1)
		f.SetString("out", "done")
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	e.persistBackoff = shortPersistBackoff
	assert.Must(assert.NoError(e.Startup(t.Context())))
	e.diags.Seams().InjectN(diagnostics.Join(diagnostics.FaultPersistErr, "A"), 1) // ONE failing attempt, then the database is fine again

	_, outcome, err := e.Run(ctx, "p/transient/wf", nil, nil)
	assert.NoError(err)
	assert.Equal(workflow.StatusCompleted, outcome.Status, "a transient write error must not fail the flow")
	assert.Equal("done", stateVal(outcome.State, "out"))
	assert.Equal(int32(1), runs.Load(), "the WRITE is retried, never the task - the task must run exactly once")
	assertTripped(t, e, diagnostics.Join(diagnostics.FaultPersistErr, "A"))
}

// TestPersist_CompletionWriteContentionIsAbsorbedWithoutReExecution pins the contention half of the same rule.
// The step-completion write is not a transaction, so Transact's contention retry does not cover it; it must
// retry its own. A contention error that escaped it would reach processStep's recovery defer while the step is
// still `running`, which rewinds it and re-runs the task - 4 runs here with the retry disabled. The live
// trigger is a deadlock between the lease sweep's scan and a completion write, seen on MySQL 8.
func TestPersist_CompletionWriteContentionIsAbsorbedWithoutReExecution(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	var runs atomic.Int32
	mux := hosts.NewMux()
	g := workflow.NewGraph("Persist")
	g.SetURL("A", "p/contention/a")
	g.AddTransition("A", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("p/contention/wf", g)
	mux.HandleTask("p/contention/a", func(ctx context.Context, f *workflow.Flow) error {
		runs.Add(1)
		f.SetString("out", "done")
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	e.diags.Seams().InjectN(diagnostics.Join(diagnostics.FaultCompletionContention, "A"), 3) // three lost deadlocks, then the write lands

	runCtx, cancel := context.WithTimeout(ctx, 30*time.Second*enginetest.TimeoutScale())
	defer cancel()
	_, outcome, err := e.Run(runCtx, "p/contention/wf", nil, nil)
	if assert.NoError(err) && assert.NotNil(outcome) {
		assert.Equal(workflow.StatusCompleted, outcome.Status)
		assert.Equal("done", stateVal(outcome.State, "out"))
	}
	assert.Equal(int32(1), runs.Load(), "contention on the completion write must retry the write, never the task")
	assert.Equal(3, e.diags.Seams().Trips(diagnostics.Join(diagnostics.FaultCompletionContention, "A")), "every armed deadlock tripped")
}

// TestPersist_PermanentWriteErrorFailsTheStepInsteadOfLoopingForever pins that a write that will NEVER land (an
// unstorable payload, a value past a column limit, a constraint violation) fails the step. Left `running` with
// error=” and attempt=0 - reading as perfectly healthy - lease recovery would re-dispatch it every
// `budget + leaseMargin`, RE-EXECUTING THE TASK and re-firing its side effects, forever. Silent and eternal:
// recoverOrphanedFlows cannot see it, because a non-terminal step does exist.
//
// Now the retries exhaust and the classifier asks the database itself: the CLEAN write (failStep - a status and
// an error message, none of the payload) lands, which proves the database is reachable and therefore that the
// PAYLOAD is at fault. The failure is permanent, so the step fails, naming the driver's error - and the task has
// run exactly ONCE.
func TestPersist_PermanentWriteErrorFailsTheStepInsteadOfLoopingForever(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	var runs atomic.Int32
	mux := hosts.NewMux()
	g := workflow.NewGraph("Persist")
	g.SetURL("A", "p/permanent/a")
	g.AddTransition("A", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("p/permanent/wf", g)
	mux.HandleTask("p/permanent/a", func(ctx context.Context, f *workflow.Flow) error {
		runs.Add(1)
		f.SetString("out", "done")
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	e.persistBackoff = shortPersistBackoff
	assert.Must(assert.NoError(e.Startup(t.Context())))
	e.diags.Seams().InjectN(diagnostics.Join(diagnostics.FaultPersistErr, "A"), 1000) // every attempt fails: the payload, not the database

	_, outcome, err := e.Run(ctx, "p/permanent/wf", nil, nil)
	assert.NoError(err)
	assert.Equal(workflow.StatusFailed, outcome.Status, "a write that will never land must terminalize the flow, not loop")
	assert.Contains(outcome.Error, diagnostics.FaultPersistErr, "the flow's error must name the driver's actual failure")

	// The whole point: ONE execution. Every extra run here is a side effect fired again.
	assert.Equal(int32(1), runs.Load(), "the task must execute exactly once, not once per lease expiry forever")

	// And it is genuinely terminal - not a step left `running` for lease recovery to pick up again.
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	var status string
	var errMsg string
	assert.NoError(db.QueryRowContext(ctx, "SELECT status, error FROM dwarf_steps WHERE task_name='A'").Scan(&status, &errMsg))
	// `status` is CHAR(16), which Postgres and SQL Server blank-pad on retrieval while SQLite/MySQL do not,
	// so a raw column read is trimmed at the boundary - the same convention the engine itself follows.
	assert.Equal(workflow.StatusFailed, status)
	assert.NotEqual("", errMsg, "the step records why it could not be persisted")

	// Run lease recovery, then let every shard's piston scan and push twice: had either re-offered the step, a
	// worker would have run it again by then.
	e.recoverLeases(ctx)
	enginetest.AwaitShardCycles(t, e, 2)
	assert.Equal(int32(1), runs.Load(), "nothing re-dispatches a terminalized step")
}

// countingEngine is a one-task flow whose task counts its executions, on an engine with a short persist ladder.
func countingEngine(t *testing.T, prefix string, runs *atomic.Int32) (*Engine, sdkmetric.Reader) {
	mux := hosts.NewMux()
	g := workflow.NewGraph("Persist")
	g.SetURL("A", prefix+"/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph(prefix+"/wf", g)
	mux.HandleTask(prefix+"/a", func(ctx context.Context, f *workflow.Flow) error {
		runs.Add(1)
		f.SetString("out", "done")
		return nil
	})
	e := NewEngineUnderTest(t.Name())
	e.SetHost(mux)
	e.persistBackoff = shortPersistBackoff
	reader := withManualReader(e)
	return e, reader
}

// TestPersist_ProbeStatusGuard pins that persist's payload-free probe (probeLease) is guarded on
// `status IN ('running','completed')` - the two states a worker legitimately holds a step in - and that persist moves
// no lease. Recovery resets an expired step running->pending WITHOUT bumping lease_seq, so the generation fence alone
// still matches it; the guard is what reads such a step as no longer ours.
//
// Both directions are pinned, because the guard must be neither too wide (fence the pending reset) nor too
// narrow (running-only would wrongly fence the transition retry, which runs while the step is `completed`).
func TestPersist_ProbeStatusGuard(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// setup inserts one running flow (flow_id=1) and its single step (step_id=1) in the given status under
	// generation 5, with not_before/lease_expires far in the future so the engine's own candidate scan (a
	// pending step needs both <= NOW) leaves it alone for the test.
	setup := func(t *testing.T, status string) (*Engine, *sequel.DB) {
		assert := testarossa.For(t)
		e := NewEngineUnderTest(t.Name())
		e.SetHost(hosts.NewMux())
		e.persistBackoff = shortPersistBackoff
		assert.Must(assert.NoError(e.Startup(t.Context())))
		sh, err := e.db.Shard(1)
		assert.Must(assert.NoError(err))
		db := sh.DB()
		_, err = db.ExecContext(ctx,
			"INSERT INTO dwarf_flows (flow_token, workflow_url, workflow_name, graph, graph_hash, status, root_flow_id, time_budget_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
			"ftok", "u", "W", []byte("{}"), "", workflow.StatusRunning, 1, 1000,
		)
		assert.NoError(err)
		_, err = db.ExecContext(ctx,
			"INSERT INTO dwarf_steps (flow_created_hour, flow_id, step_depth, step_token, task_name, task_url, status, time_budget_ms, lease_seq, not_before, lease_expires)"+
				" VALUES ((SELECT created_hour FROM dwarf_flows WHERE flow_id=?), ?, ?, ?, ?, ?, ?, ?, ?, DATE_ADD_MILLIS(NOW_UTC(), 999000), DATE_ADD_MILLIS(NOW_UTC(), 999000))",
			1, 1, 1, "stok", "T", "u", status, 1000, 5,
		)
		assert.NoError(err)
		return e, db
	}
	leaseMsOut := func(t *testing.T, db *sequel.DB) float64 {
		assert := testarossa.For(t)
		var ms float64
		assert.NoError(db.QueryRowContext(ctx, "SELECT DATE_DIFF_MILLIS(lease_expires, NOW_UTC()) FROM dwarf_steps WHERE step_id=1").Scan(&ms))
		return ms
	}

	failingWrite := func(calls *int) func() error {
		return func() error {
			*calls++
			return errors.New("injected non-contention write error")
		}
	}

	// A step recovery reset to `pending` (same generation) is no longer ours: once the ladder is spent the probe
	// matches no row, persist returns errPersistFenced without retrying again, and lease_expires is untouched.
	t.Run("pending_is_fenced_and_lease_untouched", func(t *testing.T) {
		assert := testarossa.For(t)
		e, db := setup(t, workflow.StatusPending)
		defer e.Shutdown(ctx)

		before := leaseMsOut(t, db)
		assert.True(before > 100000)
		var writeCalls int
		err := e.persist(ctx, firstShard(e), 1, 5, failingWrite(&writeCalls), nil)
		assert.True(errors.Is(err, errPersistFenced), "a recovery-reset pending step must fence the probe, got: %v", err)
		assert.Equal(1+len(shortPersistBackoff), writeCalls, "the probe fences before the write runs again")
		assert.True(leaseMsOut(t, db) > 100000, "lease_expires must be untouched on the reclaimed pending step (was %.0fms out)", before)
	})

	// A `completed` step whose transition write is retrying IS still ours (that is the second persist site): the
	// probe must not fence it, the write runs again after it, and no lease moves - neither a short one nor a long one.
	t.Run("completed_is_not_fenced_and_lease_untouched", func(t *testing.T) {
		assert := testarossa.For(t)
		e, db := setup(t, workflow.StatusCompleted)
		defer e.Shutdown(ctx)

		for _, leaseMs := range []int{1000, 999000} {
			_, err := db.ExecContext(ctx, "UPDATE dwarf_steps SET lease_expires=DATE_ADD_MILLIS(NOW_UTC(), ?) WHERE step_id=1", leaseMs)
			assert.NoError(err)
			before := leaseMsOut(t, db)
			var writeCalls int
			err = e.persist(ctx, firstShard(e), 1, 5, failingWrite(&writeCalls), nil)
			assert.False(errors.Is(err, errPersistFenced), "a completed step we own (transition retry) must NOT be fenced")
			assert.True(writeCalls > 1+len(shortPersistBackoff), "the write must run again after the probe, got %d write(s)", writeCalls)
			assert.True(leaseMsOut(t, db) <= before, "persist moved the lease (%.0fms out, was %.0fms)", leaseMsOut(t, db), before)
		}
	})
}

// TestPersist_PermanentErrorOnARetryStopsTheLadder pins that a permanentError ends the retry ladder wherever it
// appears, not only on the first attempt: a write that fails transiently and then deterministically returns at
// once, rather than sleeping out the remaining backoffs to recompute the same failure.
func TestPersist_PermanentErrorOnARetryStopsTheLadder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(hosts.NewMux())
	e.persistBackoff = shortPersistBackoff
	assert.Must(assert.NoError(e.Startup(t.Context())))
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	// A running step this worker holds under generation 5, out of the engine's own reach (see
	// TestPersist_ProbeStatusGuard).
	_, err = db.ExecContext(ctx,
		"INSERT INTO dwarf_flows (flow_token, workflow_url, workflow_name, graph, graph_hash, status, root_flow_id, time_budget_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
		"ftok", "u", "W", []byte("{}"), "", workflow.StatusRunning, 1, 1000,
	)
	assert.NoError(err)
	_, err = db.ExecContext(ctx,
		"INSERT INTO dwarf_steps (flow_created_hour, flow_id, step_depth, step_token, task_name, task_url, status, time_budget_ms, lease_seq, not_before, lease_expires)"+
			" VALUES ((SELECT created_hour FROM dwarf_flows WHERE flow_id=?), ?, ?, ?, ?, ?, ?, ?, ?, DATE_ADD_MILLIS(NOW_UTC(), 999000), DATE_ADD_MILLIS(NOW_UTC(), 999000))",
		1, 1, 1, "stok", "T", "u", workflow.StatusRunning, 1000, 5,
	)
	assert.NoError(err)

	var writeCalls int
	err = e.persist(ctx, sh, 1, 5, func() error {
		writeCalls++
		if writeCalls == 1 {
			return errors.New("injected transient write error")
		}
		return errors.Trace(&permanentError{errors.New("injected deterministic failure")})
	}, nil)
	assert.True(isPermanentError(err), "the permanent error is returned as such, got: %v", err)
	assert.Equal(2, writeCalls, "the ladder stops at the permanent error instead of retrying it")
}

// TestPersist_FencedRerouteWriteAbandons pins that a zombie whose Cancel-covered reroute write matches no row
// abandons there, as every other fenced write does: it neither counts an error route nor builds the transition to
// the handler. Ignoring the zero-row match, it counted dwarf_steps_executed{error_routed} for a route a peer owns.
func TestPersist_FencedRerouteWriteAbandons(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	var handlerRuns atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	mux := hosts.NewMux()
	g := workflow.NewGraph("FencedReroute")
	g.SetURL("Work", "p/fencedreroute/work")
	g.SetURL("Handler", "p/fencedreroute/handler")
	g.AddTransition("Work", workflow.End)
	g.AddTransitionOnError("Work", "Handler")
	g.AddTransition("Handler", workflow.End)
	mux.HandleGraph("p/fencedreroute/wf", g)
	mux.HandleTask("p/fencedreroute/work", func(ctx context.Context, f *workflow.Flow) error {
		close(started)
		<-release
		return nil
	})
	mux.HandleTask("p/fencedreroute/handler", func(ctx context.Context, f *workflow.Flow) error {
		handlerRuns.Add(1)
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	reader := withManualReader(e)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	e.diags.Seams().Inject(diagnostics.Join(diagnostics.FaultRerouteStaleWrite, "Work"))

	fk, err := e.Create(ctx, "p/fencedreroute/wf", nil, nil)
	if !assert.NoError(err) {
		return
	}
	<-started
	dispatched := e.diags.Seams().Waiter(diagnostics.CheckpointClaimedDispatchDone) // Work's is the dispatch in flight
	assert.NoError(e.Cancel(ctx, fk, "stop"))
	close(release)
	select {
	case <-dispatched:
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		assert.True(false, "the Work dispatch never returned")
		return
	}

	var rm metricdata.ResourceMetrics
	assert.NoError(reader.Collect(ctx, &rm))
	routed, _ := sumCounter(rm, "dwarf_steps_executed", "status", "error_routed")
	assert.Equal(int64(0), routed, "a fenced reroute counts no error route")
	assert.Equal(int32(0), handlerRuns.Load(), "a fenced reroute builds no transition")
	assert.NoError(e.Terminate(ctx, fk, "done"))
}

// TestPersist_CancelRerouteWriteIsPersisted pins that the follow-up write of a held caller - revived after its child,
// covered by the Cancel that landed while the child ran - recording its route to the onError handler goes through
// persist like the completion write. A blip is retried in place (dwarf_steps_write_retried), and a write that never
// lands fails the step through the classifier (dwarf_steps_write_failed) instead of being replayed forever; the task
// runs no more than its spawn and its held run either way.
func TestPersist_CancelRerouteWriteIsPersisted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	run := func(t *testing.T, faults int) (*workflow.FlowOutcome, int32, int32, metricdata.ResourceMetrics) {
		assert := testarossa.For(t)
		var workRuns, handlerRuns atomic.Int32
		started := make(chan struct{})
		release := make(chan struct{})
		mux := hosts.NewMux()
		g := workflow.NewGraph("Reroute")
		g.SetURL("Work", "p/reroute/work")
		g.SetURL("Handler", "p/reroute/handler")
		g.AddTransition("Work", workflow.End)
		g.AddTransitionOnError("Work", "Handler")
		g.AddTransition("Handler", workflow.End)
		mux.HandleGraph("p/reroute/wf", g)
		child := workflow.NewGraph("RerouteChild")
		child.SetURL("X", "p/reroute/x")
		child.AddTransition("X", workflow.End)
		mux.HandleGraph("p/reroute/child", child)
		mux.HandleTask("p/reroute/work", func(ctx context.Context, f *workflow.Flow) error {
			workRuns.Add(1)
			yield, err := f.Subgraph("p/reroute/child", nil, nil)
			if yield {
				return nil
			}
			return err
		})
		var xRuns atomic.Int32
		mux.HandleTask("p/reroute/x", func(ctx context.Context, f *workflow.Flow) error {
			if xRuns.Add(1) == 1 {
				close(started)
				<-release
			}
			return nil
		})
		mux.HandleTask("p/reroute/handler", func(ctx context.Context, f *workflow.Flow) error {
			handlerRuns.Add(1)
			return nil
		})

		e := NewEngineUnderTest(t.Name())
		defer e.Shutdown(ctx)
		e.SetHost(mux)
		e.persistBackoff = shortPersistBackoff
		reader := withManualReader(e)
		assert.Must(assert.NoError(e.Startup(t.Context())))
		e.diags.Seams().InjectN(diagnostics.Join(diagnostics.FaultRerouteWriteErr, "Work"), faults)

		fk, err := e.Create(ctx, "p/reroute/wf", nil, nil)
		if !assert.NoError(err) {
			t.FailNow()
		}
		<-started
		// The flow stops when failStep commits, and the classifier counts dwarf_steps_write_failed only after
		// that, so Await can return before the count. Work's second dispatch - its held run - returning is what
		// follows both.
		shard, _, _, _, err := keys.ParseFlowKey(fk)
		assert.NoError(err)
		_, _, workStepID := flowRows(t, e, fk)
		assert.NoError(e.Cancel(ctx, fk, "stop"))
		close(release)
		awaitCtx, cancel := context.WithTimeout(ctx, 30*time.Second*enginetest.TimeoutScale())
		defer cancel()
		out, err := e.Await(awaitCtx, fk)
		if !assert.NoError(err) || !assert.NotNil(out) {
			t.FailNow()
		}
		enginetest.AwaitVisitCount(t, e.diags.Seams(), 2, 30*time.Second, diagnostics.Join(diagnostics.CheckpointClaimedDispatchDone, strconv.Itoa(shard), strconv.Itoa(workStepID)))
		var rm metricdata.ResourceMetrics
		assert.NoError(reader.Collect(ctx, &rm))
		return out, workRuns.Load(), handlerRuns.Load(), rm
	}

	t.Run("blip_is_retried_in_place", func(t *testing.T) {
		assert := testarossa.For(t)
		out, workRuns, handlerRuns, rm := run(t, 1)
		assert.Equal(workflow.StatusCompleted, out.Status, "the handler caught the cancellation")
		assert.Equal(int32(2), workRuns, "the spawn and the held run, and no more")
		assert.Equal(int32(1), handlerRuns)
		retried, _ := sumCounter(rm, "dwarf_steps_write_retried", "", "")
		assert.Equal(int64(1), retried, "the failed write was retried by persist")
	})

	t.Run("write_that_never_lands_fails_the_step", func(t *testing.T) {
		assert := testarossa.For(t)
		out, workRuns, handlerRuns, rm := run(t, 1000)
		assert.Equal(workflow.StatusFailed, out.Status, "the classifier fails the step rather than replaying it")
		assert.Contains(out.Error, diagnostics.FaultRerouteWriteErr)
		assert.Equal(int32(2), workRuns, "the spawn and the held run, and no more")
		assert.Equal(int32(0), handlerRuns)
		failed, _ := sumCounter(rm, "dwarf_steps_write_failed", "", "")
		assert.Equal(int64(1), failed)
	})
}

// TestPersist_DrainReleasesTheLeaseInsteadOfSleepingItOut pins the shutdown path. A worker sitting out a
// persistence backoff must notice the drain, hand the step back immediately (fenced), and let Shutdown proceed -
// rather than making the drain wait out a window nobody is watching, or holding the step until its lease lapses.
//
// The released step goes back to `pending` with an expired lease, so a peer (or this engine on restart) claims it
// at once. That DOES re-execute the task - it is the at-least-once contract, and it is what would have happened
// at lease expiry anyway, only sooner.
func TestPersist_DrainReleasesTheLeaseInsteadOfSleepingItOut(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	var runs atomic.Int32
	mux := hosts.NewMux()
	g := workflow.NewGraph("Drain")
	g.SetURL("A", "p/drain/a")
	g.AddTransition("A", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("p/drain/wf", g)
	mux.HandleTask("p/drain/a", func(ctx context.Context, f *workflow.Flow) error {
		runs.Add(1)
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	// A long backoff, so the worker is provably ASLEEP in the retry loop when the drain lands. If it did not
	// select on drainStop, Shutdown would block for this long.
	e.persistBackoff = []time.Duration{30 * time.Second}
	assert.Must(assert.NoError(e.Startup(ctx)))
	fault := diagnostics.Join(diagnostics.FaultPersistErr, "A")
	e.diags.Seams().InjectN(fault, 1000)

	_, err := e.Create(ctx, "p/drain/wf", nil, nil)
	assert.NoError(err)

	// Wait until the write has failed once and the worker is therefore inside the retry backoff.
	deadline := time.Now().Add(5 * time.Second * enginetest.TimeoutScale())
	for e.diags.Seams().Trips(fault) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	assertTripped(t, e, fault)
	assert.Equal(int32(1), runs.Load())

	start := time.Now()
	assert.NoError(e.Shutdown(ctx))
	assert.True(time.Since(start) < 10*time.Second,
		"a worker asleep in a persistence backoff must wake on the drain, not sleep it out (Shutdown took %v)", time.Since(start))
}

// TestPersist_LandedWriteReportingAnErrorIsNotFailed pins that failStep, after a failed persist, matches only the
// state the failed write started from. The completion write lands on every attempt but reports an error, as when
// a commit's acknowledgement is lost, until the ladder is spent. The step is `completed` by then, so failStep
// matches nothing; the landed completion is replayed rather than re-run, and the flow completes with the task run
// once. Fenced on `running` or `completed`, failStep matched the landed row and failed the flow.
func TestPersist_LandedWriteReportingAnErrorIsNotFailed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	var runs atomic.Int32
	e, _ := countingEngine(t, "p/landed", &runs)
	defer e.Shutdown(ctx)
	// The lease the sweep waits out is the claim's: budget + margin.
	e.leaseMargin = 200 * time.Millisecond
	assert.Must(assert.NoError(e.Startup(t.Context())))
	e.diags.Seams().InjectN(diagnostics.Join(diagnostics.FaultPersistLandedErr, "A"), 1+len(shortPersistBackoff))

	_, outcome, err := e.Run(ctx, "p/landed/wf", nil, &workflow.FlowOptions{TimeBudget: 500 * time.Millisecond})
	if !assert.NoError(err) || !assert.NotNil(outcome) {
		return
	}
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	assert.Equal("done", stateVal(outcome.State, "out"))
	assert.Equal(int32(1), runs.Load(), "a landed completion is replayed, never re-run")
	assert.Equal(1+len(shortPersistBackoff), e.diags.Seams().Trips(diagnostics.Join(diagnostics.FaultPersistLandedErr, "A")), "every attempt of the ladder reported an error")
}

// TestPersist_RecoveryAfterTheLadderLandsTheWrite pins that a database which comes back after the last retry of the
// ladder lands the write rather than failing the step. Every write of the ladder fails, as through a failover, and
// the database is fine from then on. Classified straight off the ladder, failStep landed a moment later and failed
// a healthy flow as a payload fault - a successful later write proves only that the database is up now. persist
// instead probes the step (a payload-free write) and retries the write once more before anything is classified.
func TestPersist_RecoveryAfterTheLadderLandsTheWrite(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	var runs atomic.Int32
	e, reader := countingEngine(t, "p/afterladder", &runs)
	defer e.Shutdown(ctx)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	e.diags.Seams().InjectN(diagnostics.Join(diagnostics.FaultPersistErr, "A"), 1+len(shortPersistBackoff))

	_, outcome, err := e.Run(ctx, "p/afterladder/wf", nil, nil)
	if !assert.NoError(err) || !assert.NotNil(outcome) {
		return
	}
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	assert.Equal("done", stateVal(outcome.State, "out"))
	assert.Equal(int32(1), runs.Load(), "the WRITE is retried, never the task")
	var rm metricdata.ResourceMetrics
	assert.NoError(reader.Collect(ctx, &rm))
	failed, _ := sumCounter(rm, "dwarf_steps_write_failed", "", "")
	assert.Zero(failed, "a write that landed is no payload fault")
	assert.Equal(1+len(shortPersistBackoff), e.diags.Seams().Trips(diagnostics.Join(diagnostics.FaultPersistErr, "A")), "the ladder ran out before recovery landed the write")
}

// TestPersist_UnreachableAfterTheLadderIsNotClassified pins the other half of the bracket: when the database still
// refuses the payload-free probe after the ladder, nothing is classified, even though failStep itself would land.
// The step stays running under its lease, for lease recovery, and no write is counted as failed.
func TestPersist_UnreachableAfterTheLadderIsNotClassified(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	var runs atomic.Int32
	e, reader := countingEngine(t, "p/unreachable", &runs)
	defer e.Shutdown(ctx)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	e.diags.Seams().InjectN(diagnostics.FaultProbeLeaseErr, 1000)
	e.diags.Seams().InjectN(diagnostics.Join(diagnostics.FaultPersistErr, "A"), 1000)

	fk, err := e.Create(ctx, "p/unreachable/wf", nil, nil)
	assert.Must(assert.NoError(err))
	shard, _, _, _, err := keys.ParseFlowKey(fk)
	assert.NoError(err)
	_, _, stepID := flowRows(t, e, fk)
	enginetest.AwaitVisitCount(t, e.diags.Seams(), 1, 15*time.Second,
		diagnostics.Join(diagnostics.CheckpointClaimedDispatchDone, strconv.Itoa(shard), strconv.Itoa(stepID)))

	held := enginetest.CountRows(t, e, shard, "SELECT COUNT(*) FROM dwarf_steps WHERE step_id=? AND status='"+
		workflow.StatusRunning+"' AND lease_expires>NOW_UTC()", stepID)
	assert.Equal(1, held, "a step whose database refused the probe must stay running for lease recovery")
	assert.Equal(1, enginetest.CountRows(t, e, shard, "SELECT COUNT(*) FROM dwarf_flows WHERE status='"+workflow.StatusRunning+"'"))
	assert.Equal(int32(1), runs.Load())
	var rm metricdata.ResourceMetrics
	assert.NoError(reader.Collect(ctx, &rm))
	failed, _ := sumCounter(rm, "dwarf_steps_write_failed", "", "")
	assert.Zero(failed, "an unreachable database says nothing about the payload")
}

// TestPersist_LostConnectionInTheBracketRunsItAgain pins that a write failing on a lost connection between two
// writes the database accepted is not taken for the payload's fault. Every write of the ladder fails, and so does
// the first bracketed write, on a severed connection (an error sequel.IsConnectionError recognizes), as when a
// failover kills the connection that write went out on while the probe took a fresh one. Classified at once,
// failStep landed and failed a healthy flow; the bracket runs again instead, and the write lands.
func TestPersist_LostConnectionInTheBracketRunsItAgain(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	var runs atomic.Int32
	e, reader := countingEngine(t, "p/lostconn", &runs)
	defer e.Shutdown(ctx)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	e.diags.Seams().InjectN(diagnostics.Join(diagnostics.FaultPersistConnErr, "A"), 1+len(shortPersistBackoff)+1)

	_, outcome, err := e.Run(ctx, "p/lostconn/wf", nil, nil)
	if !assert.NoError(err) || !assert.NotNil(outcome) {
		return
	}
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	assert.Equal(int32(1), runs.Load(), "the WRITE is retried, never the task")
	var rm metricdata.ResourceMetrics
	assert.NoError(reader.Collect(ctx, &rm))
	failed, _ := sumCounter(rm, "dwarf_steps_write_failed", "", "")
	assert.Zero(failed, "a write that landed is no payload fault")
	assert.Equal(1+len(shortPersistBackoff)+1, e.diags.Seams().Trips(diagnostics.Join(diagnostics.FaultPersistConnErr, "A")), "every armed lost connection tripped")
}

// TestPersist_ConnectionLostEveryTimeIsClassified pins the bracket's bound. A payload can end its own connection
// (MySQL closes it on a packet over max_allowed_packet), so a write that loses its connection on every attempt
// while the database answers the probes must still fail the step, the task run once, rather than loop.
func TestPersist_ConnectionLostEveryTimeIsClassified(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	var runs atomic.Int32
	e, reader := countingEngine(t, "p/alwayslost", &runs)
	defer e.Shutdown(ctx)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	e.diags.Seams().InjectN(diagnostics.Join(diagnostics.FaultPersistConnErr, "A"), 1000)

	fk, outcome, err := e.Run(ctx, "p/alwayslost/wf", nil, nil)
	if !assert.NoError(err) || !assert.NotNil(outcome) {
		return
	}
	assert.Equal(workflow.StatusFailed, outcome.Status)
	assert.Contains(outcome.Error, diagnostics.FaultPersistConnErr)
	assert.Equal(int32(1), runs.Load())
	// The classifier counts the failed write after failStep commits, so wait for the dispatch to return.
	shard, _, _, _, err := keys.ParseFlowKey(fk)
	assert.NoError(err)
	_, _, stepID := flowRows(t, e, fk)
	enginetest.AwaitVisitCount(t, e.diags.Seams(), 1, 15*time.Second,
		diagnostics.Join(diagnostics.CheckpointClaimedDispatchDone, strconv.Itoa(shard), strconv.Itoa(stepID)))
	var rm metricdata.ResourceMetrics
	assert.NoError(reader.Collect(ctx, &rm))
	failed, _ := sumCounter(rm, "dwarf_steps_write_failed", "", "")
	assert.Equal(int64(1), failed)
}

// TestPersist_ADeadlineInTheBracketRunsItAgain pins that a write cut off by its deadline is retried as a lost
// connection is - through the ladder, then in the bracket while the probes land - so a write that waited on a lock
// lands instead of being taken for its payload's fault. A write cut off every time is returned once the bracket's
// attempts are spent, rather than looping, and settlePersist then hands its step back.
func TestPersist_ADeadlineInTheBracketRunsItAgain(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(hosts.NewMux())
	e.persistBackoff = shortPersistBackoff
	assert.Must(assert.NoError(e.Startup(t.Context())))
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	// A running step this worker holds under generation 5, so the probes find it ours.
	_, err = db.ExecContext(ctx,
		"INSERT INTO dwarf_flows (flow_token, workflow_url, workflow_name, graph, graph_hash, status, root_flow_id, time_budget_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
		"ftok", "u", "W", []byte("{}"), "", workflow.StatusRunning, 1, 1000,
	)
	assert.NoError(err)
	_, err = db.ExecContext(ctx,
		"INSERT INTO dwarf_steps (flow_created_hour, flow_id, step_depth, step_token, task_name, task_url, status, time_budget_ms, lease_seq, not_before, lease_expires)"+
			" VALUES ((SELECT created_hour FROM dwarf_flows WHERE flow_id=?), ?, ?, ?, ?, ?, ?, ?, ?, DATE_ADD_MILLIS(NOW_UTC(), 999000), DATE_ADD_MILLIS(NOW_UTC(), 999000))",
		1, 1, 1, "stok", "T", "u", workflow.StatusRunning, 1000, 5,
	)
	assert.NoError(err)

	// Cut off on the first try, every rung of the ladder and the bracket's first run: the second run lands.
	cutOff := 1 + len(shortPersistBackoff) + 1
	var writeCalls int
	err = e.persist(ctx, sh, 1, 5, func() error {
		writeCalls++
		if writeCalls <= cutOff {
			return errors.Trace(context.DeadlineExceeded)
		}
		return nil
	}, nil)
	assert.NoError(err)
	assert.Equal(cutOff+1, writeCalls)

	// Cut off every time: the bracket's attempts are spent and the deadline is returned, for settlePersist.
	writeCalls = 0
	err = e.persist(ctx, sh, 1, 5, func() error {
		writeCalls++
		return errors.Trace(context.DeadlineExceeded)
	}, nil)
	assert.True(errors.Is(err, context.DeadlineExceeded), "got: %v", err)
	assert.Equal(1+len(shortPersistBackoff)+persistConfirmAttempts, writeCalls)
}

// TestPersist_ADeadlineEveryTimeIsLeftForRecovery pins that a deadline never fails a step. A write cut off on every
// attempt, the probes landing between them, is not taken for its payload's fault - a probe proves only the step's
// own row writable, and the write may wait on another - so the step goes back for another dispatch, which runs the
// task again and lands its write.
func TestPersist_ADeadlineEveryTimeIsLeftForRecovery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	var runs atomic.Int32
	e, reader := countingEngine(t, "p/deadline", &runs)
	defer e.Shutdown(ctx)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	// Cut off on the first try, every rung of the ladder and every run of the bracket.
	e.diags.Seams().InjectN(diagnostics.Join(diagnostics.FaultPersistDeadline, "A"), 1+len(shortPersistBackoff)+persistConfirmAttempts)

	_, outcome, err := e.Run(ctx, "p/deadline/wf", nil, nil)
	if !assert.NoError(err) || !assert.NotNil(outcome) {
		return
	}
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	assert.Equal(int32(2), runs.Load(), "the step went back and its task ran again")
	var rm metricdata.ResourceMetrics
	assert.NoError(reader.Collect(ctx, &rm))
	failed, _ := sumCounter(rm, "dwarf_steps_write_failed", "", "")
	assert.Zero(failed, "a deadline is no payload fault")
}

// TestPersist_ReleaseKeepsAClosedStepClosed pins the drain's hand-back: releaseLease sends a running step, and a
// completed one still advancing, back to pending, but never a completed step whose transition or flow completion
// committed - that would reopen a closed flow's step.
func TestPersist_ReleaseKeepsAClosedStepClosed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(hosts.NewMux())
	assert.Must(assert.NoError(e.Startup(t.Context())))
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	_, err = db.ExecContext(ctx,
		"INSERT INTO dwarf_flows (flow_token, workflow_url, workflow_name, graph, graph_hash, status, root_flow_id, time_budget_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
		"ftok", "u", "W", []byte("{}"), "", workflow.StatusRunning, 1, 1000,
	)
	assert.NoError(err)
	steps := []struct {
		status    string
		advancing int
		want      string
	}{
		{workflow.StatusRunning, 0, workflow.StatusPending},
		{workflow.StatusCompleted, 1, workflow.StatusPending},
		{workflow.StatusCompleted, 0, workflow.StatusCompleted},
	}
	for i, s := range steps {
		_, err = db.ExecContext(ctx,
			"INSERT INTO dwarf_steps (flow_created_hour, flow_id, step_depth, step_token, task_name, task_url, status, advancing, time_budget_ms, lease_seq, not_before, lease_expires)"+
				" VALUES ((SELECT created_hour FROM dwarf_flows WHERE flow_id=?), ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW_UTC(), DATE_ADD_MILLIS(NOW_UTC(), 999000))",
			1, 1, 1, "stok"+strconv.Itoa(i), "T", "u", s.status, s.advancing, 1000, 5,
		)
		assert.NoError(err)
	}
	for i, s := range steps {
		e.releaseLease(ctx, sh, i+1, 5)
		var status string
		assert.NoError(db.QueryRowContext(ctx, "SELECT status FROM dwarf_steps WHERE step_id=?", i+1).Scan(&status))
		assert.Equal(s.want, status, "a %s step with advancing=%d", s.status, s.advancing)
	}
}
