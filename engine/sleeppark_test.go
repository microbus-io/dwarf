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
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
	"github.com/microbus-io/testarossa"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// parkEngine starts an engine on host with its janitors manual: the test drives the wake job (drainJanitorKinds), so
// nothing is woken but by it.
func parkEngine(t *testing.T, host Host) *Engine {
	t.Helper()
	e := NewEngineUnderTest(t.Name())
	t.Cleanup(func() { e.Shutdown(context.Background()) })
	e.SetHost(host)
	e.janitorManual = true
	if err := e.SetMaxWorkers(8); err != nil {
		t.Fatal(err)
	}
	if err := e.Startup(t.Context()); err != nil {
		t.Fatal(err)
	}
	return e
}

// awaitTreeRows waits until rootKey's tree holds want rows matching cond (treeRows), and fails the test after a minute.
func awaitTreeRows(t *testing.T, e *Engine, rootKey string, steps bool, want int, cond string, args ...any) {
	t.Helper()
	deadline := time.Now().Add(time.Minute * enginetest.TimeoutScale())
	for treeRows(t, e, rootKey, steps, cond, args...) != want {
		if time.Now().After(deadline) {
			t.Fatalf("never %d rows of the tree matching %s", want, cond)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// setNotBefore moves the not_before of rootKey's step of task to ms milliseconds from now, as time passing would. It
// updates the step by its id: at REPEATABLE READ, MySQL locks every row that an UPDATE by task name scans, and so
// deadlocks with the transition of any other flow.
func setNotBefore(t *testing.T, e *Engine, rootKey, task string, ms int64) {
	t.Helper()
	_, _, rootID, _, err := keys.ParseFlowKey(rootKey)
	if err != nil {
		t.Fatal(err)
	}
	db := firstShard(e).DB()
	ids, err := selectIDs(t.Context(), db, "SELECT s.step_id FROM dwarf_steps s JOIN dwarf_flows f ON f.flow_id=s.flow_id"+
		" WHERE f.root_flow_id=? AND s.task_name=? AND s.status='"+workflow.StatusPending+"'", []any{rootID, task})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if _, err := db.ExecContext(t.Context(), "UPDATE dwarf_steps SET not_before=DATE_ADD_MILLIS(NOW_UTC(), ?) WHERE step_id=?", ms, id); err != nil {
			t.Fatal(err)
		}
	}
}

// TestSleepPark_ASleeperWaitsParkedUntilTheWakeJobUnparksIt pins a long sleep's whole course. The step after a Sleep
// longer than the park lead is inserted parked; the wake job leaves it parked while it is due further off than the lead.
// Parked, it is not dispatched even once its time has passed - the selection and the claim pass it - and the wake lag
// reads it overdue. Due within the lead, the job unparks it, and it still waits for its time; once that comes it runs
// and the flow completes.
func TestSleepPark_ASleeperWaitsParkedUntilTheWakeJobUnparksIt(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	g := workflow.NewGraph("Park")
	g.SetURL("Nap", "park/Nap")
	g.SetURL("After", "park/After")
	g.AddTransition("Nap", "After")
	g.AddTransition("After", workflow.End)
	mux.HandleGraph("park/root", g)
	mux.HandleTask("park/Nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(3 * time.Hour); return nil })
	var ran atomic.Int32
	mux.HandleTask("park/After", func(ctx context.Context, f *workflow.Flow) error { ran.Add(1); return nil })
	e := parkEngine(t, mux)
	db := firstShard(e).DB()

	rootKey, err := e.Create(ctx, "park/root", nil, nil)
	assert.MustNoError(err)
	afterAt := func(parked int) int {
		return treeRows(t, e, rootKey, true, "s.task_name='After' AND s.status='"+workflow.StatusPending+"' AND s.parked=?", parked)
	}
	awaitTreeRows(t, e, rootKey, true, 1, "s.task_name='After' AND s.status='"+workflow.StatusPending+"' AND s.parked=?", parkedAsleep)

	e.drainJanitorKinds(ctx, janitor.JobWake)
	assert.Equal(1, afterAt(parkedAsleep), "due in three hours, past the lead: still parked")
	lag, err := e.readWakeLag(ctx, db, 1)
	assert.NoError(err)
	assert.Zero(lag, "a sleeper not yet at its wake")

	setNotBefore(t, e, rootKey, "After", -time.Second.Milliseconds())
	enginetest.AwaitShardCycles(t, e, 2)
	assert.Equal(1, afterAt(parkedAsleep), "a parked sleeper past its time is not dispatched")
	assert.Zero(ran.Load())
	lag, err = e.readWakeLag(ctx, db, 1)
	assert.NoError(err)
	assert.True(lag >= parkLead, "the wake lag reads the parked sleeper past its wake: %v", lag)

	setNotBefore(t, e, rootKey, "After", (30 * time.Second).Milliseconds())
	e.drainJanitorKinds(ctx, janitor.JobWake)
	assert.Equal(1, afterAt(parkedNone), "due within the lead: unparked")
	enginetest.AwaitShardCycles(t, e, 2)
	assert.Zero(ran.Load(), "unparked, it still waits for its time")
	lag, err = e.readWakeLag(ctx, db, 1)
	assert.NoError(err)
	assert.Zero(lag, "no sleeper is parked")

	setNotBefore(t, e, rootKey, "After", 0)
	enginetest.AwaitFlowStatus(t, e, rootKey, workflow.StatusCompleted, time.Minute)
	assert.Equal(int32(1), ran.Load())
	enginetest.AssertInvariants(t, e)
}

// TestSleepPark_EveryWaitPastTheLeadIsParked pins each write that arms a wait: a Sleep's successor, a Retry's backoff,
// a redelivery's backoff and a fan-in whose arriving branches slept are parked for a wait past the lead, and a Sleep
// within it is not.
func TestSleepPark_EveryWaitPastTheLeadIsParked(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	linear := func(name string, first func(ctx context.Context, f *workflow.Flow) error) {
		g := workflow.NewGraph(name)
		g.SetURL("First", "wait"+name+"/First")
		g.SetURL("After", "wait"+name+"/After")
		g.AddTransition("First", "After")
		g.AddTransition("After", workflow.End)
		mux.HandleGraph("wait"+name+"/root", g)
		mux.HandleTask("wait"+name+"/First", first)
		mux.HandleTask("wait"+name+"/After", func(ctx context.Context, f *workflow.Flow) error { return nil })
	}
	linear("Long", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(3 * time.Hour); return nil })
	linear("Short", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(30 * time.Second); return nil })
	linear("Retry", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Retry(3*time.Hour, 1, 0, 0, 0)
		if yield || err != nil {
			return err
		}
		return nil
	})
	linear("Redeliver", func(ctx context.Context, f *workflow.Flow) error { return nil })
	fan := workflow.NewGraph("FanIn")
	for _, name := range []string{"Src", "X", "Y", "J"} {
		fan.SetURL(name, "waitFan/"+name)
	}
	fan.SetFanIn("J")
	fan.AddTransition("Src", "X")
	fan.AddTransition("Src", "Y")
	fan.AddTransition("X", "J")
	fan.AddTransition("Y", "J")
	fan.AddTransition("J", workflow.End)
	mux.HandleGraph("waitFan/root", fan)
	mux.HandleTask("waitFan/Src", func(ctx context.Context, f *workflow.Flow) error { return nil })
	napThenJoin := func(ctx context.Context, f *workflow.Flow) error { f.Sleep(3 * time.Hour); return nil }
	mux.HandleTask("waitFan/X", napThenJoin)
	mux.HandleTask("waitFan/Y", napThenJoin)
	mux.HandleTask("waitFan/J", func(ctx context.Context, f *workflow.Flow) error { return nil })

	var redelivered atomic.Bool
	host := redeliveringHost{Mux: mux, redeliver: func(taskURL string, f *workflow.Flow) (time.Duration, bool) {
		if taskURL == "waitRedeliver/First" && redelivered.CompareAndSwap(false, true) {
			return 3 * time.Hour, true
		}
		return 0, false
	}}
	e := parkEngine(t, host)

	pending := "s.status='" + workflow.StatusPending + "' AND s.task_name=? AND s.parked=?"
	for _, c := range []struct {
		root, task string
		parked     int
	}{
		{"waitLong/root", "After", parkedAsleep},
		{"waitShort/root", "After", parkedNone},
		{"waitRetry/root", "First", parkedAsleep},
		{"waitRedeliver/root", "First", parkedAsleep},
		{"waitFan/root", "J", parkedAsleep},
	} {
		rootKey, err := e.Create(ctx, c.root, nil, nil)
		assert.MustNoError(err)
		awaitTreeRows(t, e, rootKey, true, 1, pending, c.task, c.parked)
	}
	enginetest.AssertInvariants(t, e)
}

// TestSleepPark_TheWakeTakesABatchEarliestFirst pins the wake's statement: it unparks at most its limit, the sleepers
// due soonest first, only those due within the lead, and only those its restriction admits.
func TestSleepPark_TheWakeTakesABatchEarliestFirst(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	g := workflow.NewGraph("Batch")
	g.SetURL("Nap", "batch/Nap")
	g.SetURL("After", "batch/After")
	g.AddTransition("Nap", "After")
	g.AddTransition("After", workflow.End)
	mux.HandleGraph("batch/root", g)
	mux.HandleTask("batch/Nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(3 * time.Hour); return nil })
	mux.HandleTask("batch/After", func(ctx context.Context, f *workflow.Flow) error { return nil })
	e := parkEngine(t, mux)

	// Five sleepers, the i-th due in i minutes, created in the reverse of that order.
	roots := make([]string, 5)
	for i := range roots {
		var err error
		roots[i], err = e.Create(ctx, "batch/root", nil, nil)
		assert.MustNoError(err)
	}
	for i, key := range roots {
		awaitTreeRows(t, e, key, true, 1, "s.task_name='After' AND s.parked=?", parkedAsleep)
		setNotBefore(t, e, key, "After", (time.Duration(len(roots)-i) * time.Minute).Milliseconds())
	}
	awake := func(key string) bool {
		return treeRows(t, e, key, true, "s.task_name='After' AND s.parked=?", parkedNone) == 1
	}

	wake := e.wakePass(1, 3*time.Minute+30*time.Second)
	woken, err := wake(ctx, "", nil, 2)
	assert.NoError(err)
	assert.Equal(2, woken, "a batch is the limit")
	assert.True(awake(roots[4]) && awake(roots[3]), "the two due soonest")
	assert.False(awake(roots[2]))
	woken, err = wake(ctx, "", nil, 2)
	assert.NoError(err)
	assert.Equal(1, woken, "only the sleepers due within the lead")
	assert.True(awake(roots[2]))
	assert.False(awake(roots[1]))

	// A restriction no sleeper passes wakes none.
	wide := e.wakePass(1, time.Hour)
	woken, err = wide(ctx, " AND step_id<0", nil, 10)
	assert.NoError(err)
	assert.Zero(woken)
	woken, err = wide(ctx, "", nil, 10)
	assert.NoError(err)
	assert.Equal(2, woken)
	woken, err = wide(ctx, "", nil, 10)
	assert.NoError(err)
	assert.Zero(woken, "nothing left parked")
	enginetest.AssertInvariants(t, e)
}

// TestSleepPark_TheWakeReadsTheSleeperIndex pins that the wake's batch read and the wake lag's probe read
// idx_dwarf_steps_sleepers, with the other step indexes dropped and sequential scans priced out: without it the wake
// reads every parked sleeper on every pass, and the probe does on every refresh.
func TestSleepPark_TheWakeReadsTheSleeperIndex(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(hosts.NewMux())
	assert.NoError(e.SetMaxWorkers(0))
	assert.MustNoError(e.Startup(t.Context()))
	db := firstShard(e).DB()
	var explain, priceOutScans string
	switch db.DriverName() {
	case "pgx":
		explain, priceOutScans = "EXPLAIN ", "SET LOCAL enable_seqscan = off"
	case "sqlite":
		explain = "EXPLAIN QUERY PLAN "
	default:
		t.Skip("the plan shapes pinned here are Postgres's and SQLite's")
	}
	plans := map[string]string{}
	errRollback := errors.New("rollback")
	err := db.Transact(ctx, func(tx *sequel.Tx) error {
		for _, idx := range []string{"idx_dwarf_steps_selection", "idx_dwarf_steps_due"} {
			if _, err := tx.ExecContext(ctx, "DROP INDEX "+idx); err != nil {
				return err
			}
		}
		if priceOutScans != "" {
			if _, err := tx.ExecContext(ctx, priceOutScans); err != nil {
				return err
			}
		}
		for name, q := range map[string]struct {
			stmt string
			args []any
		}{
			"wake":  {wakeBatchSQL(""), []any{parkLead.Milliseconds(), 4000}},
			"probe": {wakeLagSQL, nil},
		} {
			rows, err := tx.QueryContext(ctx, explain+q.stmt, q.args...)
			if err != nil {
				return err
			}
			var plan strings.Builder
			cols, _ := rows.Columns()
			for rows.Next() {
				vals := make([]any, len(cols))
				ptrs := make([]any, len(cols))
				for i := range vals {
					ptrs[i] = &vals[i]
				}
				if err := rows.Scan(ptrs...); err != nil {
					rows.Close()
					return err
				}
				plan.WriteString(fmt.Sprint(vals...))
				plan.WriteString("\n")
			}
			rows.Close()
			plans[name] = plan.String()
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		assert.NoError(err)
	}
	for name, plan := range plans {
		assert.True(strings.Contains(plan, "idx_dwarf_steps_sleepers"), "the %s must read the sleeper index:\n%s", name, plan)
	}
}

// TestSleepPark_TheUnparkCannotUseAPartialIndex pins that the wake's unpark (unparkSQL) cannot be planned onto a
// partial index that holds sleepers - idx_dwarf_steps_selection, idx_dwarf_steps_due or idx_dwarf_steps_sleepers -
// under any statistics. The primary key is dropped and sequential scans priced out, so the question is only what the
// statement may use, and the plan is custom over four ids, which imply the due index's step_id<>0 gate. The control -
// the same statement with status='pending' stated - must take one of them, which is what keeps this able to fail.
func TestSleepPark_TheUnparkCannotUseAPartialIndex(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(hosts.NewMux())
	assert.NoError(e.SetMaxWorkers(0))
	assert.MustNoError(e.Startup(t.Context()))
	db := firstShard(e).DB()
	if db.DriverName() != "pgx" {
		t.Skip("the plan pinned here is Postgres's")
	}
	ph, ids := database.IDList([]int{1, 2, 3, 4})
	args := append(ids, parkLead.Milliseconds())
	unpark := unparkSQL(ph)
	control := unpark + " AND status='" + workflow.StatusPending + "'"
	var unparkPlan, controlPlan string
	errRollback := errors.New("rollback")
	err := db.Transact(ctx, func(tx *sequel.Tx) error {
		for _, stmt := range []string{
			"SET LOCAL enable_seqscan = off",
			"SET LOCAL plan_cache_mode = force_custom_plan",
			"ALTER TABLE dwarf_steps DROP CONSTRAINT dwarf_steps_pkey",
		} {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
		explain := func(stmt string) (string, error) {
			rows, err := tx.QueryContext(ctx, "EXPLAIN "+stmt, args...)
			if err != nil {
				return "", err
			}
			defer rows.Close()
			var plan strings.Builder
			for rows.Next() {
				var line string
				if err := rows.Scan(&line); err != nil {
					return "", err
				}
				plan.WriteString(line)
				plan.WriteString("\n")
			}
			return plan.String(), rows.Err()
		}
		var err error
		if unparkPlan, err = explain(unpark); err != nil {
			return err
		}
		if controlPlan, err = explain(control); err != nil {
			return err
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		assert.NoError(err)
	}
	partial := func(plan string) bool {
		return strings.Contains(plan, "idx_dwarf_steps_selection") || strings.Contains(plan, "idx_dwarf_steps_due") ||
			strings.Contains(plan, "idx_dwarf_steps_sleepers")
	}
	assert.False(partial(unparkPlan), "the unpark must not use a partial index:\n%s", unparkPlan)
	assert.True(partial(controlPlan), "control: with the status stated a partial index serves it:\n%s", controlPlan)
}

// TestSleepPark_AStaleWakeLeavesANewParkAlone pins the wake's recheck of the due time on the row it updates. A sleeper
// due within the lead is read into the batch while another transaction holds its row and moves it three hours out, as
// a peer's wake, a claim and a new long Retry would: once the row is released, the wake leaves it parked. Held on
// PostgreSQL's row locks, where the update rechecks the row it waited for against its own conditions.
func TestSleepPark_AStaleWakeLeavesANewParkAlone(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	g := workflow.NewGraph("Stale")
	g.SetURL("Nap", "stale/Nap")
	g.SetURL("After", "stale/After")
	g.AddTransition("Nap", "After")
	g.AddTransition("After", workflow.End)
	mux.HandleGraph("stale/root", g)
	mux.HandleTask("stale/Nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(3 * time.Hour); return nil })
	mux.HandleTask("stale/After", func(ctx context.Context, f *workflow.Flow) error { return nil })
	e := parkEngine(t, mux)
	db := firstShard(e).DB()
	if db.DriverName() != "pgx" {
		t.Skip("the race is held on PostgreSQL's row locks")
	}

	rootKey, err := e.Create(ctx, "stale/root", nil, nil)
	assert.MustNoError(err)
	asleep := "s.task_name='After' AND s.status='" + workflow.StatusPending + "' AND s.parked=?"
	awaitTreeRows(t, e, rootKey, true, 1, asleep, parkedAsleep)
	setNotBefore(t, e, rootKey, "After", (30 * time.Second).Milliseconds())
	_, _, rootID, _, err := keys.ParseFlowKey(rootKey)
	assert.MustNoError(err)
	afterID := stepIDOf(t, e, 1, rootID, "After")

	holder, err := db.BeginTx(ctx, nil)
	assert.MustNoError(err)
	defer holder.Rollback()
	_, err = holder.ExecContext(ctx, "UPDATE dwarf_steps SET not_before=DATE_ADD_MILLIS(NOW_UTC(), ?) WHERE step_id=?",
		(3 * time.Hour).Milliseconds(), afterID)
	assert.MustNoError(err)
	woken := make(chan int, 1)
	go func() {
		n, err := e.wakePass(1, parkLead)(ctx, "", nil, 10)
		assert.NoError(err)
		woken <- n
	}()
	awaitLockWaiter(t, db, "UPDATE dwarf_steps SET parked=%", 0, "the wake never waited for the held sleeper")
	assert.MustNoError(holder.Commit())
	select {
	case n := <-woken:
		assert.Zero(n, "the sleeper moved past the lead while the wake waited")
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("the wake never returned")
	}
	assert.Equal(1, treeRows(t, e, rootKey, true, asleep, parkedAsleep), "still parked")
	enginetest.AssertInvariants(t, e)
}

// TestSleepPark_AStopReachesAnOverdueParkedSleeper pins the stop walk's reach with the wake job stopped: a parked
// sleeper already past its time - which nothing dispatches until it is unparked - is made due and unparked by
// Terminate's walk and by Cancel's, and each tree closes.
func TestSleepPark_AStopReachesAnOverdueParkedSleeper(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	g := workflow.NewGraph("Overdue")
	g.SetURL("Nap", "overdue/Nap")
	g.SetURL("After", "overdue/After")
	g.AddTransition("Nap", "After")
	g.AddTransition("After", workflow.End)
	mux.HandleGraph("overdue/root", g)
	mux.HandleTask("overdue/Nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(3 * time.Hour); return nil })
	var ran atomic.Int32
	mux.HandleTask("overdue/After", func(ctx context.Context, f *workflow.Flow) error { ran.Add(1); return nil })
	e := parkEngine(t, mux)

	asleep := "s.task_name='After' AND s.status='" + workflow.StatusPending + "' AND s.parked=?"
	for _, c := range []struct {
		stop   func(rootKey string) error
		status string
	}{
		{func(rootKey string) error { return e.Terminate(ctx, rootKey, "stop") }, workflow.StatusTerminated},
		{func(rootKey string) error { return e.Cancel(ctx, rootKey, "stop") }, workflow.StatusCancelled},
	} {
		rootKey, err := e.Create(ctx, "overdue/root", nil, nil)
		assert.MustNoError(err)
		awaitTreeRows(t, e, rootKey, true, 1, asleep, parkedAsleep)
		setNotBefore(t, e, rootKey, "After", -time.Minute.Milliseconds())
		assert.MustNoError(c.stop(rootKey))
		enginetest.AwaitDrainedKinds(t, e, rootKey, c.status, time.Minute, janitor.JobStops)
	}
	assert.Zero(ran.Load(), "each stop preempts the sleeper")
	enginetest.AssertInvariants(t, e)
}

// TestSleepPark_TheWakeLagIsReadWhenTheBacklogCountFails pins the wake lag's own read: with the shard's backlog
// aggregate failing, as one timing out against a deep backlog does, a refresh still reads the wake lag, and the gauge
// reports a parked sleeper a minute past due, about two minutes past its wake.
func TestSleepPark_TheWakeLagIsReadWhenTheBacklogCountFails(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	g := workflow.NewGraph("Lag")
	g.SetURL("Nap", "lag/Nap")
	g.SetURL("After", "lag/After")
	g.AddTransition("Nap", "After")
	g.AddTransition("After", workflow.End)
	mux.HandleGraph("lag/root", g)
	mux.HandleTask("lag/Nap", func(ctx context.Context, f *workflow.Flow) error { f.Sleep(3 * time.Hour); return nil })
	mux.HandleTask("lag/After", func(ctx context.Context, f *workflow.Flow) error { return nil })
	reader := sdkmetric.NewManualReader()
	e := NewEngineUnderTest(t.Name())
	t.Cleanup(func() { e.Shutdown(context.Background()) })
	assert.NoError(e.SetHost(mux))
	assert.NoError(e.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	e.janitorManual = true
	assert.MustNoError(e.Startup(t.Context()))

	rootKey, err := e.Create(ctx, "lag/root", nil, nil)
	assert.MustNoError(err)
	awaitTreeRows(t, e, rootKey, true, 1, "s.task_name='After' AND s.status='"+workflow.StatusPending+"' AND s.parked=?", parkedAsleep)
	setNotBefore(t, e, rootKey, "After", -time.Minute.Milliseconds())

	e.diags.Seams().InjectN(diagnostics.FaultBacklogQueryErr, 1)
	e.refreshBacklog(ctx)
	assertTripped(t, e, diagnostics.FaultBacklogQueryErr)
	var rm metricdata.ResourceMetrics
	assert.NoError(reader.Collect(ctx, &rm))
	lag, ok := gaugeAt(rm, "dwarf_steps_wake_lag_seconds", map[string]string{"shard": "1"})
	assert.True(ok, "the wake lag is reported")
	assert.True(lag >= 110, "about two minutes past its wake, got %v", lag)
}
