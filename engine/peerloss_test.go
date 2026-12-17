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
	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/internal/peers"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/sequel"
	"github.com/microbus-io/testarossa"
)

// goneEngineID is an engine id, and a run, no registry row holds: a step claimed by it reads as its owner's being
// gone.
const goneEngineID = 424242

// peerLossRig is one flow whose single task blocks on its first run, on an engine whose registry is trusted at once
// unless the test keeps the default patience.
type peerLossRig struct {
	mux     *hosts.Mux
	e       *Engine
	db      *sequel.DB
	shard   int
	flowKey string
	stepID  int
	runs    atomic.Int32
	release func()
	// rerunAt is when the task's second run started, in Unix nanoseconds.
	rerunAt atomic.Int64
	// beforeClaim is the local time just before the flow was created, so before its step's claim.
	beforeClaim time.Time
}

func newPeerLossRig(t *testing.T, trusted bool) *peerLossRig {
	t.Helper()
	return newPeerLossRigWith(t, trusted, nil, nil)
}

// newPeerLossRigWith is newPeerLossRig with the flow created under opts, and setup applied to the engine before it
// starts.
func newPeerLossRigWith(t *testing.T, trusted bool, opts *workflow.FlowOptions, setup func(e *Engine)) *peerLossRig {
	t.Helper()
	assert := testarossa.For(t)
	ctx := context.Background()
	r := &peerLossRig{}

	mux := hosts.NewMux()
	r.mux = mux
	g := workflow.NewGraph("PeerLoss")
	g.SetURL("Work", "peerloss/work")
	g.AddTransition("Work", workflow.End)
	mux.HandleGraph("peerloss/g", g)
	started := make(chan struct{})
	released := make(chan struct{})
	var once sync.Once
	r.release = func() { once.Do(func() { close(released) }) }
	mux.HandleTask("peerloss/work", func(ctx context.Context, f *workflow.Flow) error {
		n := r.runs.Add(1)
		if n == 2 {
			r.rerunAt.Store(time.Now().UnixNano())
		}
		if n == 1 {
			close(started)
			<-released
		}
		f.SetInt("run", int(n))
		return nil
	})

	r.e = NewEngineUnderTest(t.Name())
	t.Cleanup(func() { r.e.Shutdown(ctx) })
	t.Cleanup(r.release) // ahead of Shutdown, which waits for a worker parked in the task
	r.e.SetHost(mux)
	if setup != nil {
		setup(r.e)
	}
	if trusted {
		r.e.peerLossPatience = 0
		r.e.peerLossClaimAge = 0 // a step claimed a moment ago is old enough (TestPeerLoss_ARecentClaimIsLeftToItsOwner)
	}
	assert.Must(assert.NoError(r.e.Startup(t.Context())))

	var err error
	r.beforeClaim = time.Now()
	r.flowKey, err = r.e.Create(ctx, "peerloss/g", nil, opts)
	assert.Must(assert.NoError(err))
	select {
	case <-started:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("the task never started")
	}
	var flowID int
	r.shard, _, flowID, _, err = keys.ParseFlowKey(r.flowKey)
	assert.Must(assert.NoError(err))
	sh, err := r.e.db.Shard(r.shard)
	assert.Must(assert.NoError(err))
	r.db = sh.DB()
	assert.Must(assert.NoError(r.db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name='Work'", flowID).Scan(&r.stepID)))
	return r
}

// ownedByAGoneEngine makes the running step read as claimed by an engine that is gone: its lease is live, its run in
// no registry row. The worker that claimed it is still running its task - an owner alive after all.
func (r *peerLossRig) ownedByAGoneEngine(t *testing.T) (leaseSeq int) {
	t.Helper()
	assert := testarossa.For(t)
	ctx := context.Background()
	_, err := r.db.ExecContext(ctx, "UPDATE dwarf_steps SET engine_id=?, run_id=? WHERE step_id=?", goneEngineID, goneEngineID, r.stepID)
	assert.Must(assert.NoError(err))
	assert.Must(assert.NoError(r.db.QueryRowContext(ctx, "SELECT lease_seq FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&leaseSeq)))
	return leaseSeq
}

// takenBack drives lease recovery until the step's generation moves past leaseSeq, and returns its status and
// generation then. It drives rather than runs one pass: under load the test cadence's Sonar can be blind for a pass,
// and an untrusted registry defers the take-back to the next, as production's next pass a minute later.
func (r *peerLossRig) takenBack(t *testing.T, leaseSeq int) (status string, seq int) {
	t.Helper()
	assert := testarossa.For(t)
	ctx := context.Background()
	deadline := time.Now().Add(10 * time.Second * enginetest.TimeoutScale())
	for {
		r.e.recoverLeases(ctx)
		assert.Must(assert.NoError(r.db.QueryRowContext(ctx, "SELECT status, lease_seq FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&status, &seq)))
		if seq > leaseSeq || time.Now().After(deadline) {
			return status, seq
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waitsForItsRerun asserts the step was taken back to wait out its abandoned call: pending, not run again, and due no
// sooner than the call's deadline plus the rerun margin - the engine's budget's, so asleep - by the database's clock.
// The claim was a moment before the take-back, so the wait left is at most that and not much less.
func (r *peerLossRig) waitsForItsRerun(t *testing.T) {
	t.Helper()
	assert := testarossa.For(t)
	var status string
	var parked int
	var dueInMs float64
	assert.Must(assert.NoError(r.db.QueryRowContext(context.Background(),
		"SELECT status, parked, DATE_DIFF_MILLIS(not_before, NOW_UTC()) FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&status, &parked, &dueInMs)))
	assert.Equal(workflow.StatusPending, status)
	want := time.Duration(r.e.timeBudgetMs.Load())*time.Millisecond + defaultRerunMargin
	dueIn := time.Duration(dueInMs) * time.Millisecond
	assert.True(dueIn <= want && dueIn > want-10*time.Second*enginetest.TimeoutScale(), "due in %v, not about %v", dueIn, want)
	assert.Equal(parkedAsleep, parked, "a rerun further off than the park lead is parked")
	assert.Equal(int32(1), r.runs.Load(), "the step ran again before its abandoned call's deadline")
}

// rerunNow makes the step taken back due now, as the passing of its abandoned call's deadline and the wake job would.
func (r *peerLossRig) rerunNow(t *testing.T) {
	t.Helper()
	assert := testarossa.For(t)
	_, err := r.db.ExecContext(context.Background(), "UPDATE dwarf_steps SET not_before=NOW_UTC(), parked=? WHERE step_id=? AND status='"+workflow.StatusPending+"'",
		parkedNone, r.stepID)
	assert.Must(assert.NoError(err))
}

// TestPeerLoss_AGoneOwnersRunningStepIsTakenBack pins lease recovery's early take-back: a running step whose lease
// has not run out, owned by an engine gone from the registry, is reset and bumped, waits out its abandoned call, runs
// again, and completes the flow. The worker that claimed it is alive after all, and its late completion write is
// fenced: the second run's output stands and the flow completes once.
func TestPeerLoss_AGoneOwnersRunningStepIsTakenBack(t *testing.T) {
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newPeerLossRig(t, true)
	leaseSeq := r.ownedByAGoneEngine(t)

	_, seq := r.takenBack(t, leaseSeq)
	assert.Equal(leaseSeq+1, seq, "the reset did not bump the generation")
	r.waitsForItsRerun(t)
	r.rerunNow(t)
	awaitCtx, cancel := context.WithTimeout(ctx, 30*time.Second*enginetest.TimeoutScale())
	defer cancel()
	outcome, err := r.e.Await(awaitCtx, r.flowKey)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	assert.Equal(2, outcome.State.GetInt("run"), "the second run's output")
	assert.Equal(int32(2), r.runs.Load())

	// The first worker now finishes its task; its completion write is fenced on the bumped generation.
	r.release()
	assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool {
		return enginetest.CountRows(t, r.e, r.shard, "SELECT COUNT(*) FROM dwarf_steps WHERE step_id=? AND status='"+workflow.StatusRunning+"'", r.stepID) == 0
	}))
	snap, err := r.e.Snapshot(ctx, r.flowKey)
	assert.Must(assert.NoError(err))
	assert.Equal(2, snap.State.GetInt("run"), "the fenced first run changed nothing")
	enginetest.AssertInvariants(t, r.e)
}

// TestPeerLoss_ATakenBackStepRunsAgainOnlyAfterItsCallsDeadline pins the rerun time as it passes: a step taken back
// while its task is still running - its owner gone from the registry, the task blocked as a remote ignoring its
// cancellation would be - runs again no sooner than the task's deadline, measured from the claim, plus the rerun
// margin, and then completes the flow.
func TestPeerLoss_ATakenBackStepRunsAgainOnlyAfterItsCallsDeadline(t *testing.T) {
	assert := testarossa.For(t)
	ctx := context.Background()
	// The budget outlasts the window in which this replica skips a step it claimed itself (claimstracker, at most
	// 4 s), which would hold an immediate rerun back as well.
	const budget, margin = 5 * time.Second, time.Second
	r := newPeerLossRigWith(t, true, &workflow.FlowOptions{TimeBudget: budget}, func(e *Engine) {
		e.leaseMargin = 8 * time.Second // the lease outlasts the rerun time, so lease expiry plays no part
		e.rerunMargin = margin
	})
	leaseSeq := r.ownedByAGoneEngine(t)
	_, seq := r.takenBack(t, leaseSeq)
	assert.Must(assert.True(seq > leaseSeq, "not taken back"))

	awaitCtx, cancel := context.WithTimeout(ctx, 30*time.Second*enginetest.TimeoutScale())
	defer cancel()
	outcome, err := r.e.Await(awaitCtx, r.flowKey)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	assert.Equal(2, outcome.State.GetInt("run"), "the step taken back ran again")
	// The database's clock rounds to the millisecond.
	ranAfter := time.Unix(0, r.rerunAt.Load()).Sub(r.beforeClaim)
	assert.True(ranAfter >= budget+margin-5*time.Millisecond, "ran again %v after the claim, before its call's deadline and the margin (%v)", ranAfter, budget+margin)
	r.release()
	enginetest.AssertInvariants(t, r.e)
}

// TestPeerLoss_ARunningReplayTakenBackIsDueAtOnce pins that a replay waits for no rerun time: a running step whose
// task already completed (advancing=1, a replay's claim) calls no host when it runs again, so its take-back makes it due
// at once rather than holding the flow for its budget.
func TestPeerLoss_ARunningReplayTakenBackIsDueAtOnce(t *testing.T) {
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newPeerLossRig(t, true)
	_, err := r.db.ExecContext(ctx, "UPDATE dwarf_steps SET advancing=1 WHERE step_id=?", r.stepID)
	assert.Must(assert.NoError(err))
	leaseSeq := r.ownedByAGoneEngine(t)
	_, seq := r.takenBack(t, leaseSeq)
	assert.Must(assert.True(seq > leaseSeq, "not taken back"))

	// One read, so the status and the generation agree: a worker can claim the replay again between two.
	var status string
	var parked, nowSeq int
	var dueInMs float64
	assert.Must(assert.NoError(r.db.QueryRowContext(ctx,
		"SELECT status, parked, lease_seq, DATE_DIFF_MILLIS(not_before, NOW_UTC()) FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&status, &parked, &nowSeq, &dueInMs)))
	if status == workflow.StatusPending {
		assert.True(dueInMs <= 0, "the replay waits %vms for a rerun time", dueInMs)
		assert.Equal(parkedNone, parked, "the replay is parked")
	} else {
		assert.True(nowSeq > leaseSeq+1, "neither pending nor claimed again")
	}
}

// TestPeerLoss_NothingIsTakenBackBeforeTheRegistryIsTrusted pins the health window: until the shard's registry has
// been healthy for the patience - after a start, or after a stall that this replica's own beat came out of first, while
// every peer still reads stale - a live lease is left alone whatever its owner's row says.
func TestPeerLoss_NothingIsTakenBackBeforeTheRegistryIsTrusted(t *testing.T) {
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newPeerLossRig(t, false)
	leaseSeq := r.ownedByAGoneEngine(t)

	r.e.recoverLeases(ctx)
	var status string
	var seq int
	assert.Must(assert.NoError(r.db.QueryRowContext(ctx, "SELECT status, lease_seq FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&status, &seq)))
	assert.Equal(workflow.StatusRunning, status, "taken back before the registry was trusted")
	assert.Equal(leaseSeq, seq)
	assert.Equal(int32(1), r.runs.Load())
}

func TestPeerLoss_ARegistryGapAfterSelectionLeavesTheLiveLeaseAlone(t *testing.T) {
	assert := testarossa.For(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second*enginetest.TimeoutScale())
	defer cancel()
	r := newPeerLossRig(t, true)
	before := r.ownedByAGoneEngine(t)
	_, err := r.db.ExecContext(ctx,
		"UPDATE dwarf_steps SET lease_expires=DATE_ADD_MILLIS(lease_expires, -90000), updated_at=DATE_ADD_MILLIS(NOW_UTC(), -90000) WHERE step_id=?",
		r.stepID,
	)
	assert.Must(assert.NoError(err))
	_, err = r.db.ExecContext(ctx, "INSERT INTO dwarf_peers (engine_id, run_id, ordering_seq) VALUES (?, ?, ?)", goneEngineID, goneEngineID, goneEngineID)
	assert.Must(assert.NoError(err))

	seams := r.e.diags.Seams()
	selected := diagnostics.CheckpointLeaseRecoverySelected
	visits := seams.Visits(selected)
	seams.Break(selected)
	defer seams.Resume(selected)
	done := make(chan error, 1)
	go func() {
		// A pass that starts while Sonar is blind defers selection to the next pass.
		for ctx.Err() == nil {
			turnCtx, release := r.e.dbTurn(ctx, r.shard)
			err := r.e.recoverExpiredLeases(turnCtx, r.db, r.shard)
			release()
			if err != nil || seams.Visits(selected) > visits {
				done <- err
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		done <- ctx.Err()
	}()
	assert.Must(assert.True(seams.Wait(ctx, selected), "lease recovery did not select the live lease"))

	// Hold Sonar across a registry gap after recovery has already selected its candidates.
	peerPass := diagnostics.Join(diagnostics.CheckpointPeerPass, strconv.Itoa(r.shard))
	seams.Break(peerPass)
	defer seams.Resume(peerPass)
	assert.Must(assert.True(seams.Wait(ctx, peerPass), "Sonar did not reach its next pass"))
	assert.Must(assert.True(enginetest.WaitUntil(t, 5*time.Second, r.e.sonarFor(r.shard).Blind), "Sonar did not go blind"))
	_, err = r.db.ExecContext(ctx, "UPDATE dwarf_peers SET seen_at=DATE_ADD_MILLIS(NOW_UTC(), -90000)")
	assert.Must(assert.NoError(err))
	seams.Resume(selected)
	select {
	case err = <-done:
		assert.Must(assert.NoError(err))
	case <-ctx.Done():
		t.Fatal("lease recovery did not finish")
	}

	var after int
	assert.Must(assert.NoError(r.db.QueryRowContext(ctx, "SELECT lease_seq FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&after)))
	assert.Equal(before, after, "the sweep reset an unexpired lease after losing registry trust")
}

// TestPeerLoss_AStepReclaimedAfterTheReadIsLeftAlone pins the reset's match on the owner and the generation read: a
// step that changed hands between the pass's read and its reset - a re-claim, here by a live engine - is left to its
// new owner.
func TestPeerLoss_AStepReclaimedAfterTheReadIsLeftAlone(t *testing.T) {
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newPeerLossRig(t, true)
	r.ownedByAGoneEngine(t)

	r.e.diags.Seams().Break(diagnostics.CheckpointLeaseRecoverySelected)
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Until a pass reads the step as a candidate: a pass on a blind registry reads only expired leases.
		for deadline := time.Now().Add(10 * time.Second * enginetest.TimeoutScale()); time.Now().Before(deadline); {
			r.e.recoverLeases(ctx)
			if r.e.diags.Seams().Visits(diagnostics.CheckpointLeaseRecoverySelected) > 0 {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	assert.Must(assert.True(r.e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointLeaseRecoverySelected, 10*time.Second*enginetest.TimeoutScale()),
		"lease recovery never read its candidates"))
	_, err := r.db.ExecContext(ctx, "UPDATE dwarf_steps SET engine_id=?, lease_seq=lease_seq+1 WHERE step_id=?", r.e.engineID, r.stepID)
	assert.Must(assert.NoError(err))
	var seq int
	assert.Must(assert.NoError(r.db.QueryRowContext(ctx, "SELECT lease_seq FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&seq)))
	r.e.diags.Seams().Resume(diagnostics.CheckpointLeaseRecoverySelected)
	<-done

	var status string
	var after int
	assert.Must(assert.NoError(r.db.QueryRowContext(ctx, "SELECT status, lease_seq FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&status, &after)))
	assert.Equal(workflow.StatusRunning, status, "a re-claimed step was taken back")
	assert.Equal(seq, after)
}

// TestPeerLoss_AGoneOwnersAdvancingStepIsReplayed pins the orphan repair's early take-back: a completed step still
// advancing, its lease live and its owner gone from the registry, is rewound and bumped, replayed without its task,
// and the flow completes. The frozen worker that owned it is fenced when it resumes.
func TestPeerLoss_AGoneOwnersAdvancingStepIsReplayed(t *testing.T) {
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	g := workflow.NewGraph("PeerLossAdvancing")
	g.SetURL("A", "peerlossadv/a")
	g.SetURL("B", "peerlossadv/b")
	g.AddTransitionChain("A", "B", workflow.End)
	mux.HandleGraph("peerlossadv/g", g)
	var runsA, runsB atomic.Int32
	mux.HandleTask("peerlossadv/a", func(ctx context.Context, f *workflow.Flow) error { runsA.Add(1); return nil })
	mux.HandleTask("peerlossadv/b", func(ctx context.Context, f *workflow.Flow) error { runsB.Add(1); return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	e.peerLossPatience = 0
	e.peerLossClaimAge = 0
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// Freeze A after its completion write, before its transition.
	e.diags.Seams().Break(diagnostics.CheckpointBeforeTransitionTx)
	fk, err := e.Create(ctx, "peerlossadv/g", nil, nil)
	assert.Must(assert.NoError(err))
	assert.Must(assert.True(e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointBeforeTransitionTx, 10*time.Second*enginetest.TimeoutScale()),
		"A never reached its transition"))
	shard, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	sh, err := e.db.Shard(shard)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	var stepID int
	assert.Must(assert.NoError(db.QueryRowContext(ctx,
		"SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name='A' AND status='"+workflow.StatusCompleted+"' AND advancing=1", flowID).Scan(&stepID)))
	_, err = db.ExecContext(ctx, "UPDATE dwarf_steps SET engine_id=?, run_id=? WHERE step_id=?", goneEngineID, goneEngineID, stepID)
	assert.Must(assert.NoError(err))
	var before int
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT lease_seq FROM dwarf_steps WHERE step_id=?", stepID).Scan(&before)))

	// Driven until it lands: under load the test cadence's Sonar can be blind for a pass (peerLossRig.takenBack).
	var after int
	for deadline := time.Now().Add(10 * time.Second * enginetest.TimeoutScale()); ; {
		turnCtx, doneTurn := e.dbTurn(ctx, shard)
		_ = e.recoverOrphanedFlows(turnCtx, db, shard)
		doneTurn()
		assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT lease_seq FROM dwarf_steps WHERE step_id=?", stepID).Scan(&after)))
		if after > before || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	assert.True(after > before, "the repair did not take the gone owner's step back (generation %d, then %d)", before, after)
	e.diags.Seams().Resume(diagnostics.CheckpointBeforeTransitionTx)

	awaitCtx, cancel := context.WithTimeout(ctx, 30*time.Second*enginetest.TimeoutScale())
	defer cancel()
	outcome, err := e.Await(awaitCtx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	assert.Equal(int32(1), runsA.Load(), "a replay runs no task")
	assert.Equal(int32(1), runsB.Load(), "the transition committed once")
	enginetest.AssertInvariants(t, e)
}

func TestPeerLoss_ExpiredAdvancingStepIsRewoundWhenThePeerReadFails(t *testing.T) {
	assert := testarossa.For(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second*enginetest.TimeoutScale())
	defer cancel()
	// Widen the blindness grace while Sonar is paused so the fault is consumed by orphan repair.
	cadence := testPeerCadence
	testPeerCadence = time.Second
	t.Cleanup(func() { testPeerCadence = cadence })
	r := newPeerLossRig(t, true)
	before := r.ownedByAGoneEngine(t)

	_, err := r.db.ExecContext(ctx,
		"UPDATE dwarf_steps SET status=?, advancing=1, lease_expires=DATE_ADD_MILLIS(NOW_UTC(), -1000) WHERE step_id=?",
		workflow.StatusCompleted, r.stepID,
	)
	assert.Must(assert.NoError(err))
	// A second advancing step still holds its lease, so the repair has a reason to read the registry.
	budget := time.Minute
	_, err = r.db.ExecContext(ctx,
		"INSERT INTO dwarf_steps (flow_id, flow_created_hour, step_depth, step_token, task_name, task_url, status, time_budget_ms, engine_id, run_id, advancing, lease_expires, updated_at)"+
			" SELECT flow_id, flow_created_hour, step_depth+1, 'peer-loss-other', 'Other', 'other/task', ?, ?, ?, ?, 1, DATE_ADD_MILLIS(NOW_UTC(), ?), DATE_ADD_MILLIS(NOW_UTC(), -90000)"+
			" FROM dwarf_steps WHERE step_id=?",
		workflow.StatusCompleted, budget.Milliseconds(), goneEngineID, goneEngineID, (r.e.leaseMargin + budget - 90*time.Second).Milliseconds(), r.stepID,
	)
	assert.Must(assert.NoError(err))

	seams := r.e.diags.Seams()
	peerPass := diagnostics.Join(diagnostics.CheckpointPeerPass, strconv.Itoa(r.shard))
	seams.Break(peerPass)
	defer seams.Resume(peerPass)
	assert.Must(assert.True(seams.Wait(ctx, peerPass), "Sonar did not reach its next pass"))
	fault := diagnostics.Join(diagnostics.FaultPeerReadErr, strconv.Itoa(r.shard))
	seams.Inject(fault)
	defer seams.Withdraw(fault)

	turnCtx, release := r.e.dbTurn(ctx, r.shard)
	_ = r.e.recoverOrphanedFlows(turnCtx, r.db, r.shard)
	release()
	assert.True(seams.Trips(fault) > 0, "orphan repair did not attempt the registry read")
	var after int
	assert.Must(assert.NoError(r.db.QueryRowContext(ctx, "SELECT lease_seq FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&after)))
	assert.True(after > before, "the peer read failure blocked the expired step's rewind")
}

// TestPeerLoss_ARestartUnderAPinnedIDReleasesItsPreviousRunsSteps pins lease recovery's release of a previous run's
// steps: a replica restarting under a pinned engine id finds a running step claimed under that id before it started -
// one the early take-back would leave alone, since the restarted run's fresh row makes its owner read as live - and
// takes it back on its first pass, its lease live. The step waits out its abandoned call, runs again and completes the
// flow; the worker that held it is fenced.
func TestPeerLoss_ARestartUnderAPinnedIDReleasesItsPreviousRunsSteps(t *testing.T) {
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newPeerLossRig(t, false) // the early take-back stays off: only the release can take the step back
	const pinned = 777777
	// Claimed under the pinned id by the run the restart replaces, whose run id the claim stamped.
	_, err := r.db.ExecContext(ctx, "UPDATE dwarf_steps SET engine_id=? WHERE step_id=?", pinned, r.stepID)
	assert.Must(assert.NoError(err))
	var before int
	assert.Must(assert.NoError(r.db.QueryRowContext(ctx, "SELECT lease_seq FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&before)))

	restarted := NewEngineUnderTest(t.Name())
	t.Cleanup(func() { restarted.Shutdown(ctx) })
	restarted.SetHost(r.mux)
	assert.Must(assert.NoError(restarted.SetEngineID(pinned)))
	assert.Must(assert.NoError(restarted.Startup(t.Context())))
	restarted.recoverLeases(ctx) // the janitor's first pass, which test mode runs only when driven
	r.waitsForItsRerun(t)
	r.rerunNow(t)

	awaitCtx, cancel := context.WithTimeout(ctx, 30*time.Second*enginetest.TimeoutScale())
	defer cancel()
	outcome, err := r.e.Await(awaitCtx, r.flowKey)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	assert.Equal(2, outcome.State.GetInt("run"), "the released step ran again")
	var after int
	assert.Must(assert.NoError(r.db.QueryRowContext(ctx, "SELECT lease_seq FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&after)))
	assert.True(after >= before+2, "the release bumps the generation, and so does the claim after it (%d, then %d)", before, after)
	r.release()
}

// TestPeerLoss_ARecentClaimIsLeftToItsOwner pins the claim age: a gone owner's step is taken back early only once it
// was claimed longer ago than the straggler age. An owner that died stopped claiming when it stopped refreshing its
// row, so its steps are that old by the time its row is; a younger claim under a stale row is a live replica whose
// beats are failing, left to finish rather than run twice. Backdated past the age, the same step is taken back.
func TestPeerLoss_ARecentClaimIsLeftToItsOwner(t *testing.T) {
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newPeerLossRig(t, true)
	r.e.peerLossClaimAge = peers.StragglerAge
	leaseSeq := r.ownedByAGoneEngine(t)

	r.e.recoverLeases(ctx)
	var status string
	var seq int
	assert.Must(assert.NoError(r.db.QueryRowContext(ctx, "SELECT status, lease_seq FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&status, &seq)))
	assert.Equal(workflow.StatusRunning, status, "a claim younger than the straggler age was taken back")
	assert.Equal(leaseSeq, seq)

	_, err := r.db.ExecContext(ctx, "UPDATE dwarf_steps SET updated_at=DATE_ADD_MILLIS(NOW_UTC(), ?) WHERE step_id=?",
		-(peers.StragglerAge + 10*time.Second).Milliseconds(), r.stepID)
	assert.Must(assert.NoError(err))
	_, seq = r.takenBack(t, leaseSeq)
	assert.True(seq > leaseSeq, "a claim older than the straggler age was not taken back")
}

// TestPeerLoss_ASlowPassLeavesThisRunsClaimsAlone pins that the previous-run release reads no clock: a pass whose
// statement reaches the database late - here behind a pool whose every connection is held for three seconds - leaves
// this run's own running claim alone. A cutoff taken as the time elapsed in this process, subtracted from the
// database's clock when the statement runs, moves into the run by the delay and releases it.
func TestPeerLoss_ASlowPassLeavesThisRunsClaimsAlone(t *testing.T) {
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newPeerLossRig(t, false)
	var leaseSeq int
	assert.Must(assert.NoError(r.db.QueryRowContext(ctx, "SELECT lease_seq FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&leaseSeq)))

	limit := r.db.Stats().MaxOpenConnections
	assert.Must(assert.True(limit > 0, "the shard's pool is unbounded"))
	conns := make([]*sequel.Conn, 0, limit)
	for range limit {
		c, err := r.db.Conn(ctx)
		assert.Must(assert.NoError(err))
		conns = append(conns, c)
	}
	passed := make(chan struct{})
	go func() {
		defer close(passed)
		r.e.recoverLeases(ctx)
	}()
	time.Sleep(3 * time.Second)
	for _, c := range conns {
		c.Close()
	}
	<-passed

	var status string
	var seq int
	assert.Must(assert.NoError(r.db.QueryRowContext(ctx, "SELECT status, lease_seq FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&status, &seq)))
	assert.Equal(workflow.StatusRunning, status, "a slow pass released this run's claim as a previous run's")
	assert.Equal(leaseSeq, seq)
	r.release()
	awaitCtx, cancel := context.WithTimeout(ctx, 30*time.Second*enginetest.TimeoutScale())
	defer cancel()
	outcome, err := r.e.Await(awaitCtx, r.flowKey)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	assert.Equal(int32(1), r.runs.Load(), "the task ran again")
}

// TestPeerLoss_ARestartUnderAPinnedIDReplaysItsPreviousRunsAdvancingStep pins the orphan repair's half of the
// previous-run release: a completed step still advancing, with a live lease under a pinned id, is rewound on
// the first pass after a restart even when its completion and the shard open share a database timestamp.
// The replay skips the task, and the worker that recorded the completion is fenced when it resumes.
func TestPeerLoss_ARestartUnderAPinnedIDReplaysItsPreviousRunsAdvancingStep(t *testing.T) {
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	g := workflow.NewGraph("PeerLossPinnedAdvancing")
	g.SetURL("A", "peerlosspinned/a")
	g.SetURL("B", "peerlosspinned/b")
	g.AddTransitionChain("A", "B", workflow.End)
	mux.HandleGraph("peerlosspinned/g", g)
	var runsA, runsB atomic.Int32
	mux.HandleTask("peerlosspinned/a", func(ctx context.Context, f *workflow.Flow) error { runsA.Add(1); return nil })
	mux.HandleTask("peerlosspinned/b", func(ctx context.Context, f *workflow.Flow) error { runsB.Add(1); return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// Freeze A after its completion write, before its transition, and give it to the pinned id.
	e.diags.Seams().Break(diagnostics.CheckpointBeforeTransitionTx)
	defer e.diags.Seams().Resume(diagnostics.CheckpointBeforeTransitionTx)
	fk, err := e.Create(ctx, "peerlosspinned/g", nil, nil)
	assert.Must(assert.NoError(err))
	assert.Must(assert.True(e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointBeforeTransitionTx, 10*time.Second*enginetest.TimeoutScale()),
		"A never reached its transition"))
	shard, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	sh, err := e.db.Shard(shard)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	const pinned = 777778
	var stepID, before int
	assert.Must(assert.NoError(db.QueryRowContext(ctx,
		"SELECT step_id, lease_seq FROM dwarf_steps WHERE flow_id=? AND task_name='A' AND status='"+workflow.StatusCompleted+"' AND advancing=1", flowID).Scan(&stepID, &before)))
	_, err = db.ExecContext(ctx, "UPDATE dwarf_steps SET engine_id=? WHERE step_id=?", pinned, stepID)
	assert.Must(assert.NoError(err))

	restarted := NewEngineUnderTest(t.Name())
	defer restarted.Shutdown(ctx)
	restarted.SetHost(mux)
	assert.Must(assert.NoError(restarted.SetEngineID(pinned)))
	assert.Must(assert.NoError(restarted.Startup(t.Context())))
	rsh, err := restarted.db.Shard(shard)
	assert.Must(assert.NoError(err))
	opened, _ := rsh.Opened()
	assert.Must(assert.False(opened.IsZero(), "the restart did not read the shard clock"))

	// A fast restart can open the shard in the same millisecond that the previous run wrote its completion.
	stamp, stampArg := database.SQLTime(db.DriverName(), opened)
	_, err = db.ExecContext(ctx, "UPDATE dwarf_steps SET updated_at="+stamp+" WHERE step_id=?", stampArg, stepID)
	assert.Must(assert.NoError(err))

	turnCtx, doneTurn := restarted.dbTurn(ctx, shard)
	err = restarted.recoverOrphanedFlows(turnCtx, rsh.DB(), shard) // the janitor's first pass, which test mode runs only when driven
	doneTurn()
	assert.Must(assert.NoError(err))
	var after, advancing int
	var status string
	var owner, run int64
	assert.Must(assert.NoError(db.QueryRowContext(ctx,
		"SELECT lease_seq, status, advancing, engine_id, run_id FROM dwarf_steps WHERE step_id=?", stepID).Scan(&after, &status, &advancing, &owner, &run)))
	assert.True(after > before, "the restarted run did not rewind its previous run's step (generation %d, then %d): %s advancing=%d engine=%d run=%d, the restarted run is %d",
		before, after, status, advancing, owner, run, restarted.runID)
	e.diags.Seams().Resume(diagnostics.CheckpointBeforeTransitionTx)

	awaitCtx, cancel := context.WithTimeout(ctx, 30*time.Second*enginetest.TimeoutScale())
	defer cancel()
	outcome, err := e.Await(awaitCtx, fk)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	assert.Equal(int32(1), runsA.Load(), "a replay runs no task")
	assert.Equal(int32(1), runsB.Load(), "the transition committed once")
	enginetest.AssertInvariants(t, e)
}

// TestPeerLoss_APinnedRestartAsAReaderLeavesItsOldRunGone pins that a step's owner is the run that claimed it, not
// the engine id: a replica restarted under a pinned id as a reader (SetWorkers(0)) dispatches no shard, so its own
// recovery never runs there, and its fresh registry row keeps the id live. The row names its new run, so its old
// run's step reads as a gone owner's to the shard's dispatcher, which takes it back, to wait out its abandoned call.
func TestPeerLoss_APinnedRestartAsAReaderLeavesItsOldRunGone(t *testing.T) {
	assert := testarossa.For(t)
	ctx := context.Background()
	r := newPeerLossRig(t, true)
	const pinned, oldRun = 777779, 555555
	_, err := r.db.ExecContext(ctx, "UPDATE dwarf_steps SET engine_id=?, run_id=? WHERE step_id=?", pinned, oldRun, r.stepID)
	assert.Must(assert.NoError(err))
	var leaseSeq int
	assert.Must(assert.NoError(r.db.QueryRowContext(ctx, "SELECT lease_seq FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&leaseSeq)))

	reader := NewEngineUnderTest(t.Name())
	t.Cleanup(func() { reader.Shutdown(ctx) })
	reader.SetHost(r.mux)
	assert.Must(assert.NoError(reader.SetEngineID(pinned)))
	assert.Must(assert.NoError(reader.SetWorkers(0)))
	assert.Must(assert.NoError(reader.Startup(t.Context())))
	var rowRun int64
	assert.Must(assert.NoError(r.db.QueryRowContext(ctx, "SELECT run_id FROM dwarf_peers WHERE engine_id=?", pinned).Scan(&rowRun)))
	assert.Must(assert.Equal(reader.runID, rowRun, "the reader's row names its new run"))

	_, seq := r.takenBack(t, leaseSeq)
	assert.True(seq > leaseSeq, "the dispatcher left the old run's step to its lease while the pinned id's row was fresh")
	r.waitsForItsRerun(t)
	r.rerunNow(t)
	r.release()
	awaitCtx, cancel := context.WithTimeout(ctx, 30*time.Second*enginetest.TimeoutScale())
	defer cancel()
	outcome, err := r.e.Await(awaitCtx, r.flowKey)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	assert.Equal(2, outcome.State.GetInt("run"), "the step taken back ran again")
}
