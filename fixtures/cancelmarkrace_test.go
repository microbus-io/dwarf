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

package fixtures

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/accessors"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// TestCancelMarkVsChildEnd_Overlapping pins the deadlock Cancel's mark meets with a subgraph child's end, and that
// Cancel returns nil through it. Each arm holds the child's completion or failure inside its transaction before it
// goes for the parked caller, lets the mark lock the caller and wait on the child's step, then releases the child's
// transaction into the caller's lock. It requires that the database ended exactly one of the two, read from this
// engine's own seams so that no other session's deadlock can stand in for it: a second attempt at the mark, or a
// second pass of the child's transaction through its checkpoint. Either settles:
//
//   - the mark ended: Cancel retries it, and the retry marks the caller the child settled. The caller is held running
//     until Cancel returns, so the retry finds it open.
//   - the child's transaction ended: Transact retries it once the mark committed, and it settles the marked caller.
//
// On PostgreSQL a completion's mark passes the completed step by, so that arm requires instead that Cancel returns
// with the completion still held and that neither runs twice. The nested arm fails the child's step inside nested
// single-branch fan-outs, which makes the child's transaction the heavier of the two; on MySQL and MariaDB it requires
// that InnoDB ended the mark, which InnoDB does there at either isolation level, so that arm fails without the retry
// at REPEATABLE READ as well as at READ COMMITTED.
//
// PostgreSQL, MySQL and MariaDB only, for their row locks and the views a test reads a lock wait from.
func TestCancelMarkVsChildEnd_Overlapping(t *testing.T) {
	t.Parallel()
	t.Run("the_child_completes", func(t *testing.T) {
		t.Parallel()
		overlapCancelMarkAndChildEnd(t, false, 0)
	})
	t.Run("the_child_fails", func(t *testing.T) {
		t.Parallel()
		overlapCancelMarkAndChildEnd(t, true, 0)
	})
	t.Run("a_nested_child_fails", func(t *testing.T) {
		t.Parallel()
		// At REPEATABLE READ InnoDB ended the child's transaction at a depth of 0 and 1, and the mark from 2 on, on
		// MySQL 8.4 and MariaDB 10.11 alike; 3 keeps a level of margin, and ended the mark on MariaDB 10.6 too.
		overlapCancelMarkAndChildEnd(t, true, 3)
	})
}

// overlapCancelMarkAndChildEnd runs one arm of TestCancelMarkVsChildEnd_Overlapping: childFails says whether the
// child's step fails, or completes, and depth how many single-branch fan-outs the child nests it in.
func overlapCancelMarkAndChildEnd(t *testing.T, childFails bool, depth int) {
	assert := testarossa.For(t)
	ctx := context.Background()
	const url = "cancelmarkrace.verify:428/"

	mux := hosts.NewMux()
	parent := workflow.NewGraph("Parent")
	parent.SetURL("Call", url+"call")
	parent.AddTransition("Call", workflow.End)
	mux.HandleGraph(url+"parent", parent)
	// The child is X alone, or X nested in depth single-branch fan-outs: Level1 fans out to Level2, and so on down to
	// X, whose fan-ins Join<depth> up to Join1 close them in turn.
	child := workflow.NewGraph("Child")
	chain := []string{"X"}
	for i := 1; i <= depth; i++ {
		child.SetURL("Level"+strconv.Itoa(i), url+"level")
	}
	child.SetURL("X", url+"x")
	for i := depth; i >= 1; i-- {
		next := "X"
		if i < depth {
			next = "Level" + strconv.Itoa(i+1)
		}
		join := "Join" + strconv.Itoa(i)
		child.SetURL(join, url+"join")
		child.SetFanIn(join)
		child.AddTransitionForEach("Level"+strconv.Itoa(i), next, "items", "item")
		chain = append(chain, join)
	}
	child.AddTransitionChain(append(chain, workflow.End)...)
	mux.HandleGraph(url+"child", child)
	mux.HandleTask(url+"level", func(ctx context.Context, f *workflow.Flow) error {
		f.Set("items", []string{"a"})
		return nil
	})
	mux.HandleTask(url+"join", func(ctx context.Context, f *workflow.Flow) error {
		return nil
	})
	callerRelease := make(chan struct{})
	var callerOnce sync.Once
	releaseCaller := func() { callerOnce.Do(func() { close(callerRelease) }) }
	mux.HandleTask(url+"call", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph(url+"child", nil, nil)
		if yield {
			return nil
		}
		// Settled: hold the caller running until Cancel returns, so a mark retried after the child settled the
		// caller finds it open rather than already ended on its child's outcome.
		select {
		case <-callerRelease:
		case <-ctx.Done():
		}
		return err
	})
	xRunning := make(chan struct{}, 1)
	xRelease := make(chan struct{})
	var releaseOnce sync.Once
	releaseX := func() { releaseOnce.Do(func() { close(xRelease) }) }
	mux.HandleTask(url+"x", func(ctx context.Context, f *workflow.Flow) error {
		if !childFails {
			f.SetString("x", "ran")
			return nil
		}
		select {
		case xRunning <- struct{}{}:
		default:
		}
		select {
		case <-xRelease:
		case <-ctx.Done():
		}
		return errors.New("the child failed")
	})

	e := engine.NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	defer releaseX() // ahead of Shutdown, which waits for a worker held in a task
	defer releaseCaller()
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	sh, err := accessors.DB(e).Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	driver := db.DriverName()
	if driver != "pgx" && driver != "mysql" && driver != "mariadb" {
		t.Skip("the overlap is held on row locks and read from a view of lock waits")
	}
	markWaiting := func() bool {
		var n int
		if driver == "pgx" {
			assert.NoError(db.QueryRowContext(ctx,
				"SELECT COUNT(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND query LIKE ?", "%cancelling=1%",
			).Scan(&n))
		} else {
			// InnoDB refreshes its transaction view only once the view has gone unread for 100 ms, so a faster poll
			// reads the same stale view for as long as it polls.
			time.Sleep(150 * time.Millisecond)
			assert.NoError(db.QueryRowContext(ctx,
				"SELECT COUNT(*) FROM information_schema.INNODB_TRX t JOIN information_schema.PROCESSLIST p ON p.ID=t.trx_mysql_thread_id"+
					" WHERE p.DB=DATABASE() AND t.trx_state='LOCK WAIT' AND t.trx_query LIKE ?", "%cancelling=1%",
			).Scan(&n))
		}
		return n > 0
	}
	seams := accessors.Seams(e)
	hold := 10 * time.Second * enginetest.TimeoutScale()

	// The child's end is about to begin: a failure's task is held running, a completion before its transaction. Each
	// breakpoint is released by a defer as well, which runs before Shutdown, so a failed assertion leaves no worker
	// held for Shutdown to wait on.
	settle := diagnostics.CheckpointBeforeCallerRevive
	if childFails {
		settle = diagnostics.CheckpointBeforeFailureDelivery
	} else {
		seams.Break(diagnostics.CheckpointBeforeCompleteFlowWrite)
		defer seams.Resume(diagnostics.CheckpointBeforeCompleteFlowWrite)
	}
	fk, err := e.Create(ctx, url+"parent", nil, nil)
	assert.Must(assert.NoError(err))
	if childFails {
		select {
		case <-xRunning:
		case <-time.After(hold):
			t.Fatal("the child's step never ran")
		}
	} else {
		assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointBeforeCompleteFlowWrite, hold), "the child's completion never began"))
	}
	_, _, rootFlowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	var callerID int
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name='Call'", rootFlowID).Scan(&callerID)))

	// Cancel commits its watermark and holds before its mark.
	seams.Break(diagnostics.CheckpointCancelBeforeMark)
	defer seams.Resume(diagnostics.CheckpointCancelBeforeMark)
	cancelled := make(chan error, 1)
	go func() { cancelled <- e.Cancel(ctx, fk, "overlap") }()
	assert.Must(assert.True(seams.WaitTimeout(ctx, diagnostics.CheckpointCancelBeforeMark, hold), "Cancel never reached its mark"))

	// The child's transaction locks its steps and its flow row, and holds before the caller's.
	seams.Break(settle)
	defer seams.Resume(settle)
	if childFails {
		releaseX()
	} else {
		seams.Resume(diagnostics.CheckpointBeforeCompleteFlowWrite)
	}
	assert.Must(assert.True(seams.WaitTimeout(ctx, settle, hold), "the child's transaction never reached its caller"))

	// The mark locks the caller and waits on the child's transaction; then that transaction goes for the caller. On
	// PostgreSQL a completion's mark passes the completed step by instead, and Cancel returns with the completion
	// still held.
	seams.Resume(diagnostics.CheckpointCancelBeforeMark)
	cycle := childFails || driver != "pgx"
	if cycle {
		assert.Must(assert.True(enginetest.WaitUntil(t, 10*time.Second, markWaiting), "the mark never waited on the child's transaction"))
		seams.Resume(settle)
	}
	select {
	case err := <-cancelled:
		assert.NoError(err)
	case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("Cancel never returned")
	}
	seams.Resume(settle)
	releaseCaller()

	outcome, err := enginetest.BoundedAwait(t, e, fk)
	assert.Must(assert.NoError(err))
	if childFails {
		// The caller returns its child's failure, a real error, which wins over the cancellation.
		assert.Equal(workflow.StatusFailed, outcome.Status)
		assert.Contains(outcome.Error, "the child failed")
	} else {
		// The caller ran on its child's result, and its completion carried the mark.
		assert.Equal(workflow.StatusCancelled, outcome.Status)
		assert.Equal("overlap", outcome.CancelReason)
	}
	var marked int
	assert.NoError(db.QueryRowContext(ctx, "SELECT cancelling FROM dwarf_steps WHERE step_id=?", callerID).Scan(&marked))
	assert.Equal(1, marked, "the mark missed the caller")

	// The outcome is in, so every retry has run. The tree's flows are one chunk, so one mark without a retry.
	marks, settles := seams.Visits(diagnostics.CheckpointCancelMarkAttempt), seams.Visits(settle)
	switch {
	case !cycle:
		assert.Equal(1, marks, "the mark ran again")
		assert.Equal(1, settles, "the completion ran again")
	case depth > 0 && driver != "pgx":
		assert.Equal(2, marks, "InnoDB ended the child's transaction, not the mark")
		assert.Equal(1, settles, "InnoDB ended the child's transaction, not the mark")
	default:
		assert.True(marks == 2 && settles == 1 || marks == 1 && settles == 2,
			"the database never ended one of the two: the mark ran %d times, the child's transaction %d", marks, settles)
	}
	enginetest.AssertInvariants(t, e)
}
