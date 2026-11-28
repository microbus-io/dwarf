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
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// TestDeadline_ABlockedCompletionWriteRetriesInPlace pins the short deadline on the dispatch path. The task's
// completion write waits on its step row, which another transaction holds; the deadline cuts the write off, the
// shard counts it, and persist retries it in place, so once the row is let go the step lands - neither failed nor
// run again. PostgreSQL only: there the cancel also ends the waiting statement on the server, where MySQL leaves it
// waiting for the row after its client has gone.
func TestDeadline_ABlockedCompletionWriteRetriesInPlace(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	g := workflow.NewGraph("DeadlineWrite")
	g.SetURL("Work", "deadlinewrite/work")
	g.AddTransition("Work", workflow.End)
	mux.HandleGraph("deadlinewrite/g", g)
	var runs atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	mux.HandleTask("deadlinewrite/work", func(ctx context.Context, f *workflow.Flow) error {
		if runs.Add(1) == 1 {
			close(started)
			<-release
		}
		return f.Set("done", true)
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	defer unblock() // ahead of Shutdown, which waits for a worker parked in the task
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	if db.DriverName() != "pgx" {
		t.Skip("a statement cancelled while waiting on a row lock ends on the server on PostgreSQL")
	}

	fk, err := e.Create(ctx, "deadlinewrite/g", nil, nil)
	assert.Must(assert.NoError(err))
	_, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	select {
	case <-started:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("the task never started")
	}
	var stepID int
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name='Work'", flowID).Scan(&stepID)))

	// Hold the step row, then let the task return: its completion write waits on the row past its deadline.
	holder, err := db.BeginTx(ctx, nil)
	assert.Must(assert.NoError(err))
	defer holder.Rollback()
	_, err = holder.ExecContext(ctx, "SELECT step_id FROM dwarf_steps WHERE step_id=? FOR UPDATE", stepID)
	assert.Must(assert.NoError(err))
	sh.SetTimeoutShort(300 * time.Millisecond)
	unblock()

	giveUp := time.Now().Add(10 * time.Second * enginetest.TimeoutScale())
	for {
		if short, _, _ := sh.Deadlines(); short > 0 {
			break
		}
		if time.Now().After(giveUp) {
			t.Fatal("the blocked write never ran past its deadline")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Let the row go while persist is still retrying the write in place (its first backoff is a second).
	sh.SetTimeoutShort(0)
	assert.NoError(holder.Rollback())

	awaitCtx, cancel := context.WithTimeout(ctx, 30*time.Second*enginetest.TimeoutScale())
	defer cancel()
	outcome, err := e.Await(awaitCtx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, outcome.Status)
	assert.Equal(int32(1), runs.Load(), "the task ran again")
}

// TestDeadline_AStateRefsDeadlineSendsTheStepBack pins that a deadline in a dispatch's resolve of its state refs - a
// database read - sends the step back for another dispatch before its task runs, rather than failing it as a ref the
// stored rows cannot satisfy would.
func TestDeadline_AStateRefsDeadlineSendsTheStepBack(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	var runs atomic.Int32
	e, _ := countingEngine(t, "dl/refs", &runs)
	defer e.Shutdown(ctx)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	e.diags.Seams().InjectN(diagnostics.FaultStateRefsDeadline, 1)

	_, outcome, err := e.Run(ctx, "dl/refs/wf", nil, nil)
	if !assert.NoError(err) || !assert.NotNil(outcome) {
		return
	}
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	assert.Equal(int32(1), runs.Load(), "the task runs once, on the dispatch after the one the deadline sent back")
}

// TestDeadline_AReviveCutOffLeavesTheClosedChildClosed pins that a deadline after a flow closed never reopens it. A
// child flow completes, and the revive of its parent's caller - a transaction after the completion's - waits on the
// caller's row, which another transaction holds, until its deadlines are spent. The dispatch gives up, and its
// recovery must leave the child's step completed: the completion cleared its advancing flag, so the step is not one
// the reset may send back. The wedge sweep re-drives the revive. PostgreSQL only, for its row locks.
func TestDeadline_AReviveCutOffLeavesTheClosedChildClosed(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	root := workflow.NewGraph("DeadlineRevive")
	root.SetURL("Caller", "deadlinerevive/caller")
	root.AddTransition("Caller", workflow.End)
	mux.HandleGraph("deadlinerevive/root", root)
	child := workflow.NewGraph("DeadlineReviveChild")
	child.SetURL("Work", "deadlinerevive/work")
	child.AddTransition("Work", workflow.End)
	mux.HandleGraph("deadlinerevive/child", child)
	mux.HandleTask("deadlinerevive/caller", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("deadlinerevive/child", nil, nil)
		if yield || err != nil {
			return err
		}
		return nil
	})
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	mux.HandleTask("deadlinerevive/work", func(ctx context.Context, f *workflow.Flow) error {
		close(started)
		<-release
		return f.Set("done", true)
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	defer unblock() // ahead of Shutdown, which waits for a worker parked in the task
	e.SetHost(mux)
	e.persistBackoff = shortPersistBackoff
	assert.Must(assert.NoError(e.Startup(t.Context())))
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	if db.DriverName() != "pgx" {
		t.Skip("a statement cancelled while waiting on a row lock ends on the server on PostgreSQL")
	}

	fk, err := e.Create(ctx, "deadlinerevive/root", nil, nil)
	assert.Must(assert.NoError(err))
	_, _, rootFlowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	select {
	case <-started:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("the child's task never started")
	}
	var callerID, childStepID int
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name='Caller'", rootFlowID).Scan(&callerID)))
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT s.step_id FROM dwarf_steps s JOIN dwarf_flows f ON f.flow_id=s.flow_id WHERE f.surgraph_step_id=? AND s.task_name='Work'", callerID).Scan(&childStepID)))

	// Hold the caller's row, then let the child's task return: the child completes, and its caller's revive waits.
	holder, err := db.BeginTx(ctx, nil)
	assert.Must(assert.NoError(err))
	defer holder.Rollback()
	_, err = holder.ExecContext(ctx, "SELECT step_id FROM dwarf_steps WHERE step_id=? FOR UPDATE", callerID)
	assert.Must(assert.NoError(err))
	sh.SetTimeoutShort(300 * time.Millisecond)
	unblock()

	enginetest.AwaitVisitCount(t, e.diags.Seams(), 1, 60*time.Second,
		diagnostics.Join(diagnostics.CheckpointClaimedDispatchDone, "1", strconv.Itoa(childStepID)))
	sh.SetTimeoutShort(0)
	short, _, _ := sh.Deadlines()
	assert.True(short > 0, "the revive never ran past its deadline")
	var status string
	var advancing int
	assert.NoError(db.QueryRowContext(ctx, "SELECT status, advancing FROM dwarf_steps WHERE step_id=?", childStepID).Scan(&status, &advancing))
	assert.Equal(workflow.StatusCompleted, status, "the closed child's step was reopened")
	assert.Equal(0, advancing)
}

// TestDeadline_AFailureWriteCutOffIsWrittenAgain pins that a task's failure, once decided, is written again when a
// deadline cuts the write off, rather than the step being handed back to run its task again. The task errors while
// another transaction holds its step row; the failure write runs past its deadline, the row is let go, and the next
// write stores the original error with the task run once. PostgreSQL only, for its row locks.
func TestDeadline_AFailureWriteCutOffIsWrittenAgain(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	g := workflow.NewGraph("DeadlineFail")
	g.SetURL("Work", "deadlinefail/work")
	g.AddTransition("Work", workflow.End)
	mux.HandleGraph("deadlinefail/g", g)
	var runs atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	mux.HandleTask("deadlinefail/work", func(ctx context.Context, f *workflow.Flow) error {
		if runs.Add(1) == 1 {
			close(started)
			<-release
		}
		return errors.New("the task's own failure")
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	defer unblock() // ahead of Shutdown, which waits for a worker parked in the task
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	if db.DriverName() != "pgx" {
		t.Skip("a statement cancelled while waiting on a row lock ends on the server on PostgreSQL")
	}

	fk, err := e.Create(ctx, "deadlinefail/g", nil, nil)
	assert.Must(assert.NoError(err))
	_, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	select {
	case <-started:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("the task never started")
	}
	var stepID int
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name='Work'", flowID).Scan(&stepID)))

	holder, err := db.BeginTx(ctx, nil)
	assert.Must(assert.NoError(err))
	defer holder.Rollback()
	_, err = holder.ExecContext(ctx, "SELECT step_id FROM dwarf_steps WHERE step_id=? FOR UPDATE", stepID)
	assert.Must(assert.NoError(err))
	sh.SetTimeoutMedium(time.Second) // the failure write is medium
	unblock()

	giveUp := time.Now().Add(10 * time.Second * enginetest.TimeoutScale())
	for {
		if _, medium, _ := sh.Deadlines(); medium > 0 {
			break
		}
		if time.Now().After(giveUp) {
			t.Fatal("the failure write never ran past its deadline")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Let the row go while the failure is still being written again (three attempts, a second each).
	sh.SetTimeoutMedium(0)
	assert.NoError(holder.Rollback())

	awaitCtx, cancel := context.WithTimeout(ctx, 30*time.Second*enginetest.TimeoutScale())
	defer cancel()
	outcome, err := e.Await(awaitCtx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusFailed, outcome.Status)
	assert.Contains(outcome.Error, "the task's own failure")
	assert.Equal(int32(1), runs.Load(), "the task ran again before its failure was stored")
}

// TestDeadline_ACallEndsWithTheLease pins that every database call after the claim runs on the step's lease: a
// failure write held on the flow row ends when the lease runs out, long before its own medium deadline, and is not
// counted as one. Lease recovery then takes the step back and its task runs again - the lease's ordinary outcome.
// PostgreSQL only, for its row locks.
func TestDeadline_ACallEndsWithTheLease(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	g := workflow.NewGraph("DeadlineLease")
	g.SetURL("Work", "deadlinelease/work")
	g.AddTransition("Work", workflow.End)
	mux.HandleGraph("deadlinelease/g", g)
	var runs atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	mux.HandleTask("deadlinelease/work", func(ctx context.Context, f *workflow.Flow) error {
		if runs.Add(1) == 1 {
			close(started)
			<-release
		}
		return errors.New("the task's own failure")
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	defer unblock() // ahead of Shutdown, which waits for a worker parked in the task
	e.SetHost(mux)
	e.leaseMargin = time.Second
	assert.Must(assert.NoError(e.Startup(t.Context())))
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	if db.DriverName() != "pgx" {
		t.Skip("a statement cancelled while waiting on a row lock ends on the server on PostgreSQL")
	}

	fk, err := e.Create(ctx, "deadlinelease/g", nil, &workflow.FlowOptions{TimeBudget: time.Second})
	assert.Must(assert.NoError(err))
	_, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	select {
	case <-started:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("the task never started")
	}

	// Hold the flow row, which the failure write locks first, then let the task return its error.
	holder, err := db.BeginTx(ctx, nil)
	assert.Must(assert.NoError(err))
	defer holder.Rollback()
	_, err = holder.ExecContext(ctx, "SELECT flow_id FROM dwarf_flows WHERE flow_id=? FOR UPDATE", flowID)
	assert.Must(assert.NoError(err))
	unblock()

	waiting := func() int {
		var n int
		assert.NoError(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'").Scan(&n))
		return n
	}
	giveUp := time.Now().Add(10 * time.Second * enginetest.TimeoutScale())
	for waiting() == 0 {
		if time.Now().After(giveUp) {
			t.Fatal("the failure write never waited on the flow row")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The dispatch returns only once the write gives up, which it cannot do by finishing while the row is held: the
	// lease ends it, the 1 s budget plus the 1 s margin from the claim, long before its 5-minute medium deadline.
	// Do not wait for the session to stop waiting instead: a lock waiter reads as not waiting for a moment when its
	// deadlock check runs, deadlock_timeout into the wait, and a holder released then lets the write commit inside
	// its lease.
	enginetest.AwaitVisitCount(t, e.diags.Seams(), 1, 10*time.Second, diagnostics.CheckpointClaimedDispatchDone)
	short, medium, long := sh.Deadlines()
	assert.Equal(int64(0), short+medium+long, "the lease ended the call, not the call's own deadline")
	assert.NoError(holder.Rollback())
	assert.Equal(1, enginetest.CountRows(t, e, 1, "SELECT COUNT(*) FROM dwarf_flows WHERE flow_id=? AND status='"+workflow.StatusRunning+"'", flowID),
		"the first run's failure landed after its lease ended")

	// Test mode runs no recovery pass of its own.
	driveLeaseRecovery(t, e, 10*time.Second*enginetest.TimeoutScale(), func() bool { return runs.Load() == 2 })
	awaitCtx, cancel := context.WithTimeout(ctx, 30*time.Second*enginetest.TimeoutScale())
	defer cancel()
	outcome, err := e.Await(awaitCtx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusFailed, outcome.Status)
	assert.Contains(outcome.Error, "the task's own failure")
	assert.Equal(int32(2), runs.Load(), "lease recovery runs the task again once its lease ran out")
}
