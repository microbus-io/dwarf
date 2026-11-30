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
	"github.com/microbus-io/testarossa"
)

// TestCancelInTransitionGap pins the window between a step's completion write and its transition: Cancel lands with A
// completed (terminal, so no mark reaches it) and B not inserted yet. B is inserted above the cutoff with A at or
// under it and uncovered, so B inherits the cancellation at its claim and is preempted, and the flow ends cancelled
// although nothing covered A. A and the Cancel routinely land in the same millisecond here, which is what a timestamp
// comparison lost.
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
// single-row INSERT: every branch is inserted unmarked and inherits the cancellation at its claim from the source,
// at or under the cutoff and uncovered, so every branch must be preempted and the flow must resolve cancelled.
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

// TestCancelOncePerFlow pins that a flow is cancelled once. A handler catches the first cancellation and the
// flow carries on; a second Cancel - a host retrying a call whose response it lost - must not reach the
// recovered flow, so it neither covers the step the recovered flow starts after it nor overwrites the recorded
// reason. A re-mark would cancel a flow its author had recovered.
func TestCancelOncePerFlow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	aStarted, aGo := make(chan struct{}), make(chan struct{})
	cStarted, cGo := make(chan struct{}), make(chan struct{})
	mux := hosts.NewMux()
	g := workflow.NewGraph("CancelOnce")
	g.SetURL("A", "conce/a")
	g.SetURL("B", "conce/b")
	g.SetURL("H", "conce/h")
	g.SetURL("C", "conce/c")
	g.SetURL("D", "conce/d")
	g.AddTransitionChain("A", "B", workflow.End)
	g.AddTransitionOnError("B", "H")
	g.AddTransitionChain("H", "C", "D", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("conce/g", g)
	mux.HandleTask("conce/a", func(ctx context.Context, f *workflow.Flow) error {
		close(aStarted)
		<-aGo
		return nil
	})
	mux.HandleTask("conce/b", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("conce/h", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("conce/c", func(ctx context.Context, f *workflow.Flow) error {
		close(cStarted)
		<-cGo
		return nil
	})
	// D starts after the second Cancel, from C, which ran across it: a re-mark would preempt it.
	mux.HandleTask("conce/d", func(ctx context.Context, f *workflow.Flow) error {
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
	close(aGo) // A completes, and B, the step after it, is preempted to H, which recovers the flow into C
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
	assert.True(outcome.State.GetBool("carriedOn"), "the step after the second Cancel runs")
	_, _, rootID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	var reason string
	assert.Must(assert.NoError(firstShard(e).DB().QueryRowContext(ctx, "SELECT cancel_reason FROM dwarf_flows WHERE flow_id=?", rootID).Scan(&reason)))
	assert.Equal("first", reason, "the second Cancel leaves the recorded reason")
}

// TestCancel_TakesNoStepLock pins that Cancel's mark waits on no step: every step row of the tree and the child's flow
// row held by another transaction, Cancel locks the root, reads the cutoff - a consistent read - and marks the root,
// and returns; the tree then closes cancelled once let go. A step lock in its path would meet a completion, a revive or
// a spawn in a lock order.
func TestCancel_TakesNoStepLock(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	root := workflow.NewGraph("CancelNoStepLock")
	root.SetURL("Call", "cancelnosteplock/call")
	root.AddTransition("Call", workflow.End)
	mux.HandleGraph("cancelnosteplock/root", root)
	child := workflow.NewGraph("CancelNoStepLockChild")
	child.SetURL("Work", "cancelnosteplock/work")
	child.AddTransition("Work", workflow.End)
	mux.HandleGraph("cancelnosteplock/child", child)
	mux.HandleTask("cancelnosteplock/call", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Subgraph("cancelnosteplock/child", nil, nil)
		return err
	})
	working := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	letGo := func() { releaseOnce.Do(func() { close(release) }) }
	mux.HandleTask("cancelnosteplock/work", func(ctx context.Context, f *workflow.Flow) error {
		select {
		case working <- struct{}{}:
		default:
		}
		<-release
		return nil
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	defer letGo() // below the Shutdown defer, so it unwinds first
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(ctx)))
	db := firstShard(e).DB()
	if driver := db.DriverName(); driver != "pgx" && driver != "mysql" && driver != "mariadb" {
		t.Skip("the writers serialize, or plain reads lock, on " + driver)
	}

	fk, err := e.Create(ctx, "cancelnosteplock/root", nil, nil)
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

	cancelled := make(chan error, 1)
	go func() { cancelled <- e.Cancel(ctx, fk, "stop gently") }()
	select {
	case err := <-cancelled:
		assert.NoError(err)
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		holder.Rollback()
		t.Fatal("Cancel waited on a lock the tree's steps hold")
	}
	assert.NoError(holder.Rollback())
	letGo()
	enginetest.AwaitDrainedKinds(t, e, fk, workflow.StatusCancelled, time.Minute, janitor.JobStops)
}

// TestCancel_TheCutoffCoversAStepCommittedWhileItWaited pins that Cancel reads its cutoff after it holds the root's
// row: a transaction holding that row inserts a step and commits while Cancel waits for the row, and the cutoff covers
// the step. At REPEATABLE READ, MySQL and MariaDB fix a transaction's snapshot at its first plain read, so a plain read
// ahead of the lock would take the cutoff from before the step committed; CI runs the test at that level too. The test
// commits only once the database shows Cancel waiting on a lock.
func TestCancel_TheCutoffCoversAStepCommittedWhileItWaited(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	g := workflow.NewGraph("CutoffHandoff")
	g.SetURL("Hold", "cutoffhandoff/hold")
	g.AddTransition("Hold", workflow.End)
	mux.HandleGraph("cutoffhandoff/g", g)
	hold := newBlocking()
	mux.HandleTask("cutoffhandoff/hold", func(ctx context.Context, f *workflow.Flow) error { hold.run(); return nil })
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	defer hold.let() // below the Shutdown defer, so it unwinds first
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(ctx)))
	db := firstShard(e).DB()
	waiting := lockWaitsSQL(db.DriverName())
	if waiting == "" {
		t.Skip("no lock wait to observe on " + db.DriverName())
	}

	fk, err := e.Create(ctx, "cutoffhandoff/g", nil, nil)
	assert.Must(assert.NoError(err))
	select {
	case <-hold.entered:
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("Hold never ran")
	}
	_, _, rootID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))

	holder, err := db.BeginTx(ctx, nil)
	assert.Must(assert.NoError(err))
	defer holder.Rollback()
	locked, err := lockFlowRows(ctx, holder, "flow_id=?", rootID)
	assert.Must(assert.NoError(err))
	assert.Must(assert.Equal(int64(1), locked))
	var inserted int64
	b := newTxBatch(ctx, holder)
	queueInsertID(b, "step_id", func(v int64) { inserted = v },
		"INSERT INTO dwarf_steps (flow_id, step_depth, step_token, task_name, task_url, status, time_budget_ms, flow_created_hour)"+
			" VALUES (0, 1, ?, 'Late', 'cutoffhandoff/late', '"+workflow.StatusCompleted+"', 1, 0)", keys.RandomIdentifier(16))
	assert.Must(assert.NoError(b.flush()))

	cancelled := make(chan error, 1)
	go func() { cancelled <- e.Cancel(ctx, fk, "after the insert") }()
	deadline := time.Now().Add(30 * time.Second * enginetest.TimeoutScale())
	for {
		select {
		case err := <-cancelled:
			t.Fatal("Cancel returned while the root's row was held", err)
		default:
		}
		var n int
		assert.Must(assert.NoError(db.QueryRowContext(ctx, waiting).Scan(&n)))
		if n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Cancel never waited on the root's row")
		}
		time.Sleep(10 * time.Millisecond)
	}
	assert.Must(assert.NoError(holder.Commit()))
	select {
	case err := <-cancelled:
		assert.Must(assert.NoError(err))
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("Cancel never returned")
	}
	var cutoff int64
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT cancel_watermark FROM dwarf_flows WHERE flow_id=?", rootID).Scan(&cutoff)))
	assert.True(cutoff >= inserted, "the cutoff covers the step committed while Cancel waited", cutoff, inserted)
}

// lockWaitsSQL counts the transactions of this database waiting on a lock, or is empty where the test does not read it.
func lockWaitsSQL(driver string) string {
	switch driver {
	case "pgx":
		return "SELECT COUNT(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'"
	case "mysql", "mariadb":
		return "SELECT COUNT(*) FROM information_schema.INNODB_TRX WHERE trx_state='LOCK WAIT'" +
			" AND trx_mysql_thread_id IN (SELECT ID FROM information_schema.PROCESSLIST WHERE DB=DATABASE())"
	}
	return ""
}
