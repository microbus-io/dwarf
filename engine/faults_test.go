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

// White-box tests for the fault-injection seam (debug.go). Each arms a named fault and asserts the engine
// takes the recovery/routing path it exists to guard, without DB forging or timing races.
package engine

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/candidates"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// linear2 registers a two-node graph A->B->END whose tasks succeed, so a fault on A's transition (which
// inserts B) can be exercised. calls records how many times each node ran.
func linear2(mux *hosts.Mux, prefix string, calls map[string]*int) {
	g := workflow.NewGraph("Lin")
	g.SetURL("A", prefix+"/a")
	g.SetURL("B", prefix+"/b")
	g.AddTransition("A", "B")
	g.AddTransition("B", workflow.End)
	mux.HandleGraph(prefix+"/g", g)
	for _, node := range []string{"a", "b"} {
		n := node
		mux.HandleTask(prefix+"/"+n, func(ctx context.Context, f *workflow.Flow) error {
			if c := calls[n]; c != nil {
				*c++
			}
			return nil
		})
	}
}

// awaitNextStop arms a rendezvous for the NEXT flow stop (completed/failed/cancelled/interrupted) and returns
// the wait half, replacing a status poll / sleep with an exact wait on the (post-commit) signalStop. Call it
// BEFORE the action that triggers the stop, then call the returned func after: the waiter is registered by the
// time awaitNextStop returns, so a stop firing in between is observed rather than lost. That closes both the
// "a background poll drove it first" race and the "slow CI missed the window" flake a poll loop carries.
//
// A Waiter is race-free on its own, so no Break is armed: freezing a worker at signalStop would only perturb
// the timing under test.
//
// Two constraints. It catches the FIRST stop of ANY flow, so use it only in single-flow-of-interest windows.
// And chaining two of them - wait for stop A, then arm for stop B - is safe only where B genuinely cannot
// happen until the test drives it: nothing holds the engine between the first wait returning and the second
// arming, so an unblocked B could slip through that gap unobserved.
func awaitNextStop(t *testing.T, e *Engine) func() {
	t.Helper()
	assert := testarossa.For(t)
	reached := e.diags.Seams().Waiter(diagnostics.CheckpointFlowStopped)
	return func() {
		t.Helper()
		select {
		case <-reached:
		case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
			assert.True(false, "no flow reached a stop")
			return
		}
	}
}

// driveLeaseRecovery drives lease recovery until `landed` reports the re-dispatch happened, or retryDuration
// elapses and the caller's own assertion reports it.
//
// This DRIVES the engine rather than merely observing it, which is why it is the one helper here that still
// loops: without the e.recoverLeases call the recovery never happens inside a test's lifetime, measured -
// every run of the lease-fence battery fails on the wait. A loop that makes the thing happen is not the
// spin-wait-on-an-observation that every other wait in this package was converted away from.
//
// Drive it in a loop rather than sleeping past the lease and polling once. recoverExpiredLeases only resets a
// `running` step whose lease has ALREADY expired, so a single fixed-sleep poll has to land between the lease
// lapsing and the caller giving up - and the delay before the lease even starts is variable (the dispatch,
// and for a subgraph the spawn and the child's claim too). A poll that lands early resets nothing, and a
// fenced or abandoned attempt schedules no recovery of its own, so nothing re-polls and the flow never
// advances. Measured on SQL Server: the poll arriving 7ms early, failing 7% idle and 45% under load. Looping
// is timing-independent - whichever poll first sees the lapsed lease does the reset - and cannot
// over-dispatch, since the reset needs `running` plus an expired lease, true only once the previous attempt
// has finished and its lease has run out.
func driveLeaseRecovery(t *testing.T, e *Engine, retryDuration time.Duration, landed func() bool) {
	t.Helper()
	ctx := context.Background()
	for range max(1, int(retryDuration/retryInterval)) {
		if landed() {
			return
		}
		time.Sleep(retryInterval)
		e.recoverLeases(ctx)
	}
}

// expireLease lapses the lease of the flow's running step named taskName, by primary key, and drives lease
// recovery until that step has left its current generation's `running` state - so the re-dispatch that follows
// claims with a full-length lease and cannot lapse again inside the test.
//
// Three choices here are load-bearing:
//   - Expire by primary key. An UPDATE filtered on status and task name scans dwarf_steps, and on MySQL/MariaDB
//     it locks every row it scans, so it can deadlock with a sibling branch's transition.
//   - Drive the sweep rather than run it once. A failed sweep only logs, and test mode runs no pass of its own.
//   - Stop the moment the reset is visible in the row, not when the task re-runs. A sweep still in flight when
//     the re-run's completion write lands can deadlock with it, and the write's contention retry is then all
//     that keeps the task from running a third time - a test that relied on it would not be testing the fence.
func expireLease(t *testing.T, e *Engine, flowKey, taskName string) {
	t.Helper()
	assert := testarossa.For(t)
	ctx := context.Background()
	shardNum, _, flowID, _, err := keys.ParseFlowKey(flowKey)
	if !assert.NoError(err) {
		return
	}
	sh, err := e.db.Shard(shardNum)
	if !assert.NoError(err) {
		return
	}
	db := sh.DB()
	var stepID, leaseSeq int
	err = db.QueryRowContext(ctx,
		"SELECT step_id, lease_seq FROM dwarf_steps WHERE flow_id=? AND task_name=? AND status='"+workflow.StatusRunning+"'",
		flowID, taskName).Scan(&stepID, &leaseSeq)
	if !assert.NoError(err, "%s is not running", taskName) {
		return
	}
	_, err = db.ExecContext(ctx, "UPDATE dwarf_steps SET lease_expires=DATE_ADD_MILLIS(NOW_UTC(), -60000) WHERE step_id=?", stepID)
	if !assert.NoError(err) {
		return
	}
	reset := func() bool {
		var status string
		var seq int
		if db.QueryRowContext(ctx, "SELECT status, lease_seq FROM dwarf_steps WHERE step_id=?", stepID).Scan(&status, &seq) != nil {
			return false
		}
		return status != workflow.StatusRunning || seq != leaseSeq
	}
	driveLeaseRecovery(t, e, leaseRecoveryWait, reset)
	assert.True(reset(), "lease recovery never reset %s", taskName)
}

// --- Dispatch faults (scoped by task name) ---

func TestFault_ExecuteTask(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	mux := hosts.NewMux()
	mux.HandleTask("fexec/work", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("fexec/rescue", func(ctx context.Context, f *workflow.Flow) error {
		f.SetString("rescued", "yes")
		return nil
	})
	bare := workflow.NewGraph("Bare")
	bare.SetURL("Work", "fexec/work")
	bare.AddTransition("Work", workflow.End)
	mux.HandleGraph("fexec/bare", bare)
	handled := workflow.NewGraph("Handled")
	handled.SetURL("Work", "fexec/work")
	handled.SetURL("Rescue", "fexec/rescue")
	handled.AddTransition("Work", workflow.End)
	handled.AddTransitionOnError("Work", "Rescue")
	handled.AddTransition("Rescue", workflow.End)
	mux.HandleGraph("fexec/handled", handled)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(t.Context())
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// No onError -> the injected failure fails the flow.
	e.diags.Seams().Inject(diagnostics.Join(diagnostics.FaultExecuteTask, "Work"))
	if out := enginetest.BoundedRun(t, e, "fexec/bare"); assert.NotNil(out) {
		assert.Equal(workflow.StatusFailed, out.Status)
	}
	// With onError -> routed to the handler and the flow completes. Fault consumed, so re-arm.
	e.diags.Seams().Inject(diagnostics.Join(diagnostics.FaultExecuteTask, "Work"))
	if out := enginetest.BoundedRun(t, e, "fexec/handled"); assert.NotNil(out) {
		assert.Equal(workflow.StatusCompleted, out.Status)
		assert.Equal("yes", stateVal(out.State, "rescued"))
	}
	// Disarmed: the bare flow now completes.
	if out := enginetest.BoundedRun(t, e, "fexec/bare"); assert.NotNil(out) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}
}

func TestFault_PanicExecuteTask(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	mux := hosts.NewMux()
	mux.HandleTask("fpanic/boom", func(ctx context.Context, f *workflow.Flow) error { return nil })
	g := workflow.NewGraph("Boom")
	g.SetURL("Boom", "fpanic/boom")
	g.AddTransition("Boom", workflow.End)
	mux.HandleGraph("fpanic/g", g)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(t.Context())
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// A panic in the host call is caught at the boundary and fails the step (no wedge/crash-loop).
	e.diags.Seams().Inject(diagnostics.Join(diagnostics.FaultPanicExecuteTask, "Boom"))
	if out := enginetest.BoundedRun(t, e, "fpanic/g"); assert.NotNil(out) {
		assert.Equal(workflow.StatusFailed, out.Status)
	}
	if out := enginetest.BoundedRun(t, e, "fpanic/g"); assert.NotNil(out) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}
}

func TestFault_LoadGraph(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	mux := hosts.NewMux()
	g := workflow.NewGraph("G")
	g.SetURL("A", "floadg/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph("floadg/g", g)
	mux.HandleTask("floadg/a", func(ctx context.Context, f *workflow.Flow) error { return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// Armed: Create fails (the graph "cannot be loaded"). Disarmed: it creates and completes.
	e.diags.Seams().Inject(diagnostics.Join(diagnostics.FaultLoadGraph, "floadg/g"))
	_, err := e.Create(ctx, "floadg/g", nil, nil)
	assert.Error(err)
	assert.Equal(500, errors.StatusCode(err))

	if out := enginetest.BoundedRun(t, e, "floadg/g"); assert.NotNil(out) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}
}

// --- Transaction / recovery faults ---

func TestFault_TransitionCommit(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	mux := hosts.NewMux()
	calls := map[string]*int{"a": new(int), "b": new(int)}
	linear2(mux, "ftrans", calls)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(t.Context())
	e.persistBackoff = shortPersistBackoff
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// A's transition transaction fails once with a non-contention error, after A was marked completed. It is
	// retried IN PLACE (see persist), so it lands on the next attempt and the flow completes - and A runs ONCE.
	//
	// Retrying the write instead of the task is the whole point - a task's side effects must not re-fire
	// because a transaction lost a connection.
	e.diags.Seams().Inject(diagnostics.Join(diagnostics.FaultTransitionCommit, "A"))
	if out := enginetest.BoundedRun(t, e, "ftrans/g"); assert.NotNil(out) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}
	assert.Equal(1, *calls["a"]) // the WRITE was retried, not the task
	assert.Equal(1, *calls["b"])
	assertTripped(t, e, diagnostics.Join(diagnostics.FaultTransitionCommit, "A"))
}

func TestFault_Contention(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	mux := hosts.NewMux()
	calls := map[string]*int{"a": new(int), "b": new(int)}
	linear2(mux, "fcont", calls)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(t.Context())
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// A's transition transaction returns a lock-contention error once: Transact retries the closure to a
	// clean commit, transparently - the flow completes and A ran only once (retry is inside the tx).
	e.diags.Seams().Inject(diagnostics.Join(diagnostics.FaultContention, "A"))
	if out := enginetest.BoundedRun(t, e, "fcont/g"); assert.NotNil(out) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}
	assert.Equal(1, *calls["a"])
	assert.Equal(1, *calls["b"])
	assertTripped(t, e, diagnostics.Join(diagnostics.FaultContention, "A"))
}

func TestFault_CompleteFlowCommit(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	mux := hosts.NewMux()
	g := workflow.NewGraph("Solo")
	g.SetURL("A", "fcfc/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph("fcfc/g", g)
	var runs int
	mux.HandleTask("fcfc/a", func(ctx context.Context, f *workflow.Flow) error { runs++; return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(t.Context())
	e.persistBackoff = shortPersistBackoff
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// The flow-completion transaction fails once after the terminal step was marked completed with a
	// non-contention error: persist retries the transaction in place, so the flow still completes (no `running`
	// orphan with all steps terminal) and the task runs ONCE.
	e.diags.Seams().Inject(diagnostics.FaultCompleteFlowCommit)
	if out := enginetest.BoundedRun(t, e, "fcfc/g"); assert.NotNil(out) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}
	assert.Equal(1, runs) // the WRITE was retried, not the task
	assertTripped(t, e, diagnostics.FaultCompleteFlowCommit)
}

func TestFault_LeaseStaleWrite(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Solo")
	g.SetURL("A", "flease/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph("flease/g", g)
	// Atomic: the worker goroutine writes it while the test goroutine waits on it below.
	var runs atomic.Int32
	mux.HandleTask("flease/a", func(ctx context.Context, f *workflow.Flow) error { runs.Add(1); return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.setClaimsTrackerEnabled(false)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// A's completion write carries a stale lease generation (a zombie): the fence rejects it (no-op), so the
	// step stays claimable and lease recovery re-runs it cleanly - a stale write never corrupts or
	// terminalizes the flow. The first dispatch's write is fenced out; once its lease lapses, lease recovery
	// resets the step and it re-runs (fault consumed) to a clean completion, so A ran exactly twice.
	e.diags.Seams().Inject(diagnostics.Join(diagnostics.FaultLeaseStaleWrite, "A"))
	// Both armed before Create. The fenced first dispatch returns without stopping the flow, so the first - and
	// only - stop is the recovered completion.
	firstDone := e.diags.Seams().Waiter(diagnostics.CheckpointClaimedDispatchDone)
	waitDone := awaitNextStop(t, e)
	fk, err := e.Create(ctx, "flease/g", nil, nil)
	assert.NoError(err)
	select {
	case <-firstDone:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("A's first dispatch never returned")
	}
	// Lapse the FENCED generation's lease, and only that one. Do not shorten the lease instead: the re-run's
	// claim gets the same short lease, and a re-run slower than it (measured ~1 in 30 on MariaDB at 300ms) is
	// itself recovered and runs A a third time.
	expireLease(t, e, fk, "A")
	waitDone()
	assert.Equal(workflow.StatusCompleted, enginetest.FlowStatus(t, e, fk))
	assert.Equal(int32(2), runs.Load())
}

// --- Signal / doorbell faults (process-wide) ---

func TestFault_DropSignalStop(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	mux := hosts.NewMux()
	g := workflow.NewGraph("Solo")
	g.SetURL("A", "fsig/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph("fsig/g", g)
	mux.HandleTask("fsig/a", func(ctx context.Context, f *workflow.Flow) error { return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(t.Context())
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// The terminal wake is dropped, so Await cannot rely on the signal; it must return via the latch
	// detector reading the DB-committed stop. The detector can return it before signalStop consults the fault, so
	// the test waits for the stop's checkpoint, which signalStop fires after the consult.
	e.diags.Seams().Inject(diagnostics.FaultDropSignalStop)
	waitStop := awaitNextStop(t, e)
	if out := enginetest.BoundedRun(t, e, "fsig/g"); assert.NotNil(out) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}
	waitStop()
	assertTripped(t, e, diagnostics.FaultDropSignalStop)
}

func TestFault_DropDoorbell(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Solo")
	g.SetURL("A", "fdoor/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph("fdoor/g", g)
	mux.HandleTask("fdoor/a", func(ctx context.Context, f *workflow.Flow) error { return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// The create-time doorbell is dropped, so nothing hands the entry step to a worker directly. It is
	// `pending` and due, so the shard's next piston cycle selects it on its own - which is the whole
	// backstop, and needs no help from this test. Lease recovery is NOT what covers this (it only resets
	// `running` rows), so the flow simply has to complete within a few cycles.
	e.diags.Seams().Inject(diagnostics.FaultDropDoorbell)
	fk, err := e.Create(ctx, "fdoor/g", nil, nil)
	assert.NoError(err)
	enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusCompleted, 10*time.Second)
	assertTripped(t, e, diagnostics.FaultDropDoorbell)
}

// --- Background-recovery faults ---

func TestFault_SubgraphReviveLost(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	mux := hosts.NewMux()
	parent := workflow.NewGraph("Parent")
	parent.SetURL("Call", "fsub/call")
	parent.AddTransition("Call", workflow.End)
	mux.HandleGraph("fsub/parent", parent)
	child := workflow.NewGraph("Child")
	child.SetURL("X", "fsub/x")
	child.AddTransition("X", workflow.End)
	mux.HandleGraph("fsub/child", child)
	mux.HandleTask("fsub/x", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("fsub/call", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("fsub/child", nil, nil)
		if yield || err != nil {
			return err
		}
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// The child completes without reviving the parked caller: the caller wedges running+parkedSubgraph with a
	// terminal child. The wedge sweep must re-drive the release. Arm, create, wait for the wedge, then
	// invoke the sweep with minAge 0 (bypassing the steady-state age guard) and the parent completes.
	//
	// The child's completion consults the fault inside its transaction, before the commit and so before the stop
	// waitChild waits on: its one fire is spent by then, and the sweep's revive is not the one dropped.
	e.diags.Seams().Inject(diagnostics.FaultSubgraphReviveLost)
	waitChild := awaitNextStop(t, e) // rendezvous on the child's completion (the first stop; parent is parked)
	fk, err := e.Create(ctx, "fsub/parent", nil, nil)
	assert.NoError(err)
	shard, _, _, _, err := keys.ParseFlowKey(fk)
	assert.NoError(err)
	sh, err := e.db.Shard(shard)
	assert.Must(assert.NoError(err))
	db := sh.DB()

	// The child has now gone terminal; its revive is (faultily) lost, so the caller is wedged.
	waitChild()
	assertTripped(t, e, diagnostics.FaultSubgraphReviveLost)
	// Rendezvous on the parent's completion after the sweep re-drives the release (armed before the sweep).
	waitParent := awaitNextStop(t, e)
	e.recoverWedgedSubgraphParks(ctx, db, shard, 0) // the sweep, no age guard
	waitParent()
	assert.Equal(workflow.StatusCompleted, enginetest.FlowStatus(t, e, fk))
}

func TestFault_ReapMidTree(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Solo")
	g.SetURL("A", "freap/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph("freap/g", g)
	mux.HandleTask("freap/a", func(ctx context.Context, f *workflow.Flow) error { return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	shortenDeletion(e, time.Millisecond, time.Hour) // due immediately; the test drives reaps
	e.sweepOverdue = 0                              // the tree fast deletion failed on and passed is the sweep's at once
	assert.Must(assert.NoError(e.Startup(t.Context())))

	waitDone := awaitNextStop(t, e) // rendezvous on completion instead of polling status
	fk, err := e.Create(ctx, "freap/g", nil, &workflow.FlowOptions{DeleteOnCompletion: true})
	assert.NoError(err)
	waitDone()
	shard, _, _, _, err := keys.ParseFlowKey(fk)
	assert.NoError(err)
	time.Sleep(5 * time.Millisecond) // inherent wall-clock: let the 1ms deletion window elapse

	// Reap aborts mid-tree (after steps, before flows) and rolls back: the tree is left intact, not a
	// half-deleted flow. The next reap pass after the fault clears removes it cleanly.
	e.diags.Seams().InjectN(diagnostics.FaultReapMidTree, 1000)
	e.drainJanitors(ctx)
	assert.Equal(1, shardFlowCount(t, e, shard)) // rolled back - still present
	e.diags.Seams().Withdraw(diagnostics.FaultReapMidTree)

	e.drainJanitors(ctx)
	assert.Equal(0, shardFlowCount(t, e, shard)) // clean removal
}

// --- Poll / refill clamp faults (process-wide) ---

func TestFault_RefillScanErr(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	mux := hosts.NewMux()
	g := workflow.NewGraph("Solo")
	g.SetURL("A", "frefill/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph("frefill/g", g)
	mux.HandleTask("frefill/a", func(ctx context.Context, f *workflow.Flow) error { return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(t.Context())
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// The refiller's band scan errors once. Instead of refilling empty and idling every worker forever, it
	// logs and shortens the next poll, so the flow is still dispatched and completes (just after a re-scan).
	// Create's doorbell is dropped, so the entry step is dispatched only through a scan: offered directly, it
	// completes before any scan consults the fault.
	e.diags.Seams().Inject(diagnostics.FaultRefillScanErr)
	e.diags.Seams().Inject(diagnostics.FaultDropDoorbell)
	if out := enginetest.BoundedRun(t, e, "frefill/g"); assert.NotNil(out) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}
	assertTripped(t, e, diagnostics.FaultRefillScanErr)
	assertTripped(t, e, diagnostics.FaultDropDoorbell)
}

// TestFault_RefillScanErrPreservesCache pins the scan-error policy THROUGH THE ENGINE'S WIRING: the fault
// is armed on the engine's seams, which must have reached the piston for this to fire at all. Refill is a
// wholesale partition replace that HONORS an empty batch (an empty scan means nothing is due, so the
// cached hints are dead), so a FAILED scan must not be routed into it: an error means "unknown", not
// "nothing is due", and replacing a healthy partition with nothing on a transient DB blip would idle its
// workers in Pop. The hints cost nothing to keep - a worker popping a stale one just loses its claim CAS.
func TestFault_RefillScanErrPreservesCache(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(hosts.NewMux())
	assert.NoError(e.SetWorkers(0)) // no workers, so nothing drains the cache underneath the assertion
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// Seed the cache as a healthy cycle would have, then make every scan fail (sticky, so a background
	// cycle cannot slip a legitimate empty refill in and wipe the cache on its own).
	e.cache.Refill(1, []candidates.Job{{StepID: 101, Shard: 1}, {StepID: 102, Shard: 1}}, 5)
	assert.Equal(2, e.cache.Len())
	e.diags.Seams().InjectN(diagnostics.FaultRefillScanErr, 1<<20)

	_, _, err := e.actorsOn(1).piston.ScanBand(ctx, 1)
	assert.Error(err, "the engine's seams must reach its pistons")
	assert.Equal(2, e.cache.Len(), "a failed scan does not discard the healthy candidates")
}
