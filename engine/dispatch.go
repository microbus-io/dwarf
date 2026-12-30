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
	"database/sql"
	"database/sql/driver"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/microbus-io/dwarf/internal/cancelmarker"
	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/faninmap"
	"github.com/microbus-io/dwarf/internal/graphcache"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/internal/staterefs"
	"github.com/microbus-io/dwarf/internal/workers"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// dispatch is one run of processStep over one step: claim, load, execute, record the outcome, transition. It is
// data only. Each stage is an Engine method taking it, and the fields are grouped by the stage that sets them: a
// later stage reads a group and does not rewrite it, except where a field says otherwise and where the payload is
// let go (dropInput, dropPayload). It lives for one call and is never reused: the step's next claim takes a new lease
// generation.
type dispatch struct {
	// Set by processStep, before the claim. db and sh are set by claim.
	shard           int
	stepID          int
	db              *sequel.DB
	sh              *database.Shard
	job             *workers.Job // the crew's job: its Release hands back the turn the crew took to pick it up
	closeEntryPhase func()       // idempotent; execute closes the entry phase at the host call

	// Set by claim. row holds the claimed step's columns and its flow's (a value, so the claim scans into it
	// without a heap allocation per column). row.leaseSeq is this dispatch's lease generation, 0 until the claim
	// captures it; every post-execution write to the step is fenced on it. A covered step's cancellation carries the
	// root's reason, read with the cancel bit at the claim.
	row     claimRow
	claimed bool
	// covered is the claim's verdict that a Cancel covers the step (claimCoverage), and sawCancel that the claim read
	// its root's cancel bit, and with it the root's reason in row.rootCancelReason.
	covered, sawCancel bool
	// leaseFrom is the local time just before the claim was sent. The claim sets the lease on the database clock to
	// its own NOW plus the step's budget and the lease margin, so leaseFrom plus the same is a lower bound on when
	// the lease runs out (leaseDeadline). Nothing between the claim and the transition shortens a lease.
	leaseFrom time.Time
	// cancelLease ends the context every call after the claim runs on, which processStep bounds by the lease.
	cancelLease context.CancelFunc

	// Set by load: the step's graph, its resolved input, and the carrier the task runs on.
	graph         *workflow.Graph
	fanIn         *faninmap.Map
	conditions    graphcache.Conditions // the graph's when expressions, parsed
	state         workflow.State        // the resolved input, kept pristine: the successors are folded from it
	inheritedRefs staterefs.Refs
	heldBytes     int // the input bytes the host call holds: the claimed state and changes, and the refs resolved
	priorChanges  workflow.Changes
	flow          *workflow.RawFlow
	baggage       workflow.State

	// Set by startTask: the step's span, and the context the host call runs on.
	taskCtx    context.Context
	taskSpan   trace.Span
	cancelTask context.CancelFunc // ends taskCtx: the budget's deadline, or the crew's interrupt (Job.Interruptible)

	// Set by execute: whether the step goes back to pending rather than recording an outcome, and when it may run
	// again (handStepBack); and whether the crew's interrupt cut the host call, so a Redeliver it returned waits out the
	// call too (redeliverStep).
	handBack    handBack
	interrupted bool

	// Set by execute: the step is a covered subgraph caller revived after its child, run holding the cancellation.
	held bool
	// Set by outcome for a held caller: the message of the real error its run returned, which its completion write
	// records in the step's error column, else empty.
	heldErr string

	// Set by processStep after the host call: the turn every outcome write runs under. yieldTurn swaps it, so it
	// is returned through a closure that reads it at the end. arriveInBatch leaves it returned for a batch member
	// with no database work left.
	pass database.Pass
	// heldTurn is the turn the dispatch holds at the moment, nil when none: &pass from the host call on, or the
	// entry phase's failure turn (entryTurn). failStep hands it back while it waits on the cohort stripe.
	heldTurn *database.Pass

	// Set by outcome; complete rewrites them for a Cancel-covered step it reroutes to its handler.
	result         *workflow.RawFlow
	errorRouted    bool
	errorTarget    string
	changes        workflow.Changes
	changesJSON    []byte
	successorBase  workflow.State
	sleep          time.Duration // set by processStep once no park was requested; complete zeroes it on a reroute
	markedComplete bool          // set by complete: the step is `completed` and its transition has not committed

	// Set by transition, read by its transaction.
	normalNexts      []nextStep
	fanInTaskName    string
	fanInArrivals    int
	isPushTransition bool
	cohortSize       int
	cohortSpawnID    int
	childLineageID   int
	linearStateJSON  []byte
	linearRefsJSON   []byte
	inlineFolded     map[string]bool
	folds            map[string]staterefs.Fold
	// successorLineageJSON is the lineage_changes every successor of the transition records.
	successorLineageJSON []byte
	// firedFault is a transition test seam that fired while the arrival batch consulted it for this step (see
	// arrivalBatch). The step's own transaction then returns it on its first attempt, as if it had fired there.
	firedFault error

	// atFanIn is set while this dispatch's worker is counted at its cohort's fan-in (enterFanIn).
	atFanIn bool

	// Set by the transition's transaction, and reset at the top of each attempt.
	firstStepID int // the first successor the transition inserted, which its successor link names
	fanInStepID int // the fan-in step a resolving arrival inserted
	// fanInLineageID is the lineage of the fan-in step a resolving arrival inserted: its spawn's.
	fanInLineageID int
	loss           flowLoss       // a cohort resolving as a loss fails the flow in the transaction
	txBytes        stateByteCount // emitted only after commit (see stateByteCount)
	flowRowLocked  bool
}

// dropInput lets go of the step's input - its decoded state and prior changes, the carrier, the baggage - and of the
// changes the completion wrote, once the transition has minted the successors' states from them. Nothing past the
// mint reads them, and a worker can wait long after it: queued at its cohort's fan-in, or backing off a write.
func dropInput(d *dispatch) {
	d.state, d.priorChanges, d.baggage = workflow.State{}, workflow.Changes{}, workflow.State{}
	d.flow, d.result = nil, nil
	d.changesJSON, d.row.baggageJSON = nil, nil
}

// dropPayload lets go of all of the step's payload the dispatch holds, the output and the successors' minted states
// included, for a worker whose remaining writes carry none of it: a pure fan-in arrival, and a failing step.
func dropPayload(d *dispatch) {
	dropInput(d)
	d.changes, d.successorBase, d.inheritedRefs = workflow.Changes{}, workflow.State{}, nil
	d.linearStateJSON, d.linearRefsJSON, d.folds, d.inlineFolded = nil, nil, nil, nil
}

// processStep acquires a step, executes its task, and enqueues the next step if applicable.
//
// THE CTX CARRIES THIS JOB'S PLACE IN LINE, stamped by the crew's gate at the moment the candidate was
// picked up, and every database call below takes its turn on it (turnstile.WaitTurn). The host call's
// duration is taken off it when the call returns (see there), so the step ranks by its time at the
// database: ahead of work that arrived after its own began, and never ahead of everything.
//
// j.Release hands back the turn the crew took on this worker's behalf. It is released as soon as the
// claim CAS is done, because that is the only database work it was ever covering: the calls after it take
// their own turns, and holding one turn across the whole entry phase would bound admission by phases
// rather than by round trips. The crew calls it again on the way out, so every early return below is
// covered, and a double call is a no-op.
func (e *Engine) processStep(ctx context.Context, j *workers.Job) (err error) {
	shardNum, stepID := j.Shard, j.StepID
	// The ENTRY phase runs from here to the host call. Closed through the returned closure rather than at
	// that one line, because every early return in between - a lost claim, a closed flow, a failed load -
	// must close it too, and a missed close leaks the count upward for the life of the process. Idempotent,
	// so closing it explicitly at the boundary AND deferring costs nothing.
	closeEntryPhase := e.enterDBPhase(phaseEnter)
	defer closeEntryPhase()
	d := &dispatch{shard: shardNum, stepID: stepID, job: j, closeEntryPhase: closeEntryPhase}
	// d.claimed is set once this dispatch wins its claim. The checkpoint's defer is registered before the
	// recovery defer so it runs after it: a test waiting for a dispatch to return sees its recovery reset too.
	if e.diags.Seams().Enabled() { // a production dispatch registers no defer for it
		defer func() {
			if d.claimed {
				e.diags.CheckpointBy(ctx, diagnostics.CheckpointClaimedDispatchDone, shardNum, stepID)
			}
		}()
	}
	// Registered before the recovery's defer so it runs after it: the recovery's writes run on the lease too.
	defer func() {
		if d.cancelLease != nil {
			d.cancelLease()
		}
	}()
	// Through a closure, so the recovery reads the ctx this function holds at the end: by then it carries the
	// host call's duration and the persist turn.
	defer func() { e.recoverStep(ctx, d, err) }()

	if done, err := e.claim(ctx, d); done || err != nil {
		return err
	}
	// Every database call from here on derives its deadline from the step's lease, so none runs past it: past it the
	// step is lease recovery's or the orphan repair's, and every write to it is fenced. The task's budget is shorter.
	ctx, d.cancelLease = context.WithDeadlineCause(ctx, e.leaseDeadline(d), errLeaseLapsed)
	if done, err := e.load(ctx, d); done || err != nil {
		return err
	}
	e.startTask(ctx, d)
	defer d.taskSpan.End()
	defer d.cancelTask()
	execErr, hostCall := e.execute(ctx, d)

	// The task has now RUN. Everything below records that fact, and it holds a connection to do so, so it
	// takes a turn like every other database call - on this job's pickup claim, moved forward by the host
	// call's duration. The job therefore ranks by the time it has spent at the database: ahead of entries that
	// arrived after its own entry did, which keeps finishing work ahead of starting work under saturation,
	// but never ahead of everything. Keeping the pickup stamp unmoved would age it by the whole task, so once
	// tasks outlast the queue every exit would outrank every entry and every Create - a strict precedence that
	// alternates exit and entry bursts with the pool idle in between.
	//
	// A turn is never refused, so a drain records the work anyway: the outcome exists nowhere but in this
	// goroutine. The return is still mandatory - a lost one shrinks this shard's ceiling permanently - and
	// has no crew-side backstop, the gate's turn having been handed back long ago.
	ctx = database.Away(ctx, hostCall)
	turnWaitStart := time.Now()
	d.pass = database.WaitTurn(ctx)
	// Through a CLOSURE, not `defer d.pass.Return()`: the pass is handed back and re-taken around every
	// wait below that is not the database (yieldTurn), so the deferred call has to see whichever pass is
	// current at the end, not the one that existed when the defer was written.
	defer func() { d.pass.Return() }()
	// Recorded on the dispatch, so failStep, which must park on the cohort stripe holding no turn, hands it back.
	d.heldTurn = &d.pass
	// The EXIT phase runs from here to the end of the step. One line rather than the two-sided guard entry
	// needs, because there is no early return between this point and the function's end.
	closeExitPhase := e.enterDBPhase(phaseExit)
	defer closeExitPhase()
	// Timed HERE rather than inside the turnstile, which holds no metrics. Recorded on EVERY completion,
	// not only the ones that waited: count is then completions and sum/count the mean, so the exit side
	// becoming the constraint shows up as a shift in the distribution - where the free-turn gauge, being
	// instantaneous, can miss a reservation that was saturated all window without being sampled empty.
	e.metrics.turnWait.Record(ctx, time.Since(turnWaitStart).Seconds(), e.metrics.shardAttrOpts(shardNum).rec...)

	if d.handBack != handBackNone {
		// Never an error: recoverStep would reset the step due at once.
		e.handStepBack(ctx, d)
		return nil
	}
	if execErr == nil && !d.row.replaying && e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultExecuteTask, d.row.taskName)) {
		execErr = errors.New("injected fault: "+diagnostics.FaultExecuteTask+" "+d.row.taskName, http.StatusInternalServerError)
	}
	recordSpanError(d.taskSpan, execErr)

	if done, err := e.outcome(ctx, d, execErr); done || err != nil {
		return err
	}
	if interruptName, interruptPayload, interrupted := d.result.InterruptRequested(); interrupted {
		return e.parkInterrupt(ctx, d, interruptName, interruptPayload)
	}
	if subgraphURL, subgraphInput, subgraphRequested := d.result.SubgraphRequested(); subgraphRequested {
		return e.parkSubgraph(ctx, d, subgraphURL, subgraphInput)
	}
	d.sleep = d.result.SleepRequested()
	if _, _, _, retryRequested := d.result.RetryRequested(); retryRequested {
		return e.retry(ctx, d)
	}
	if _, _, _, redeliverRequested := d.result.RedeliverRequested(); redeliverRequested {
		return e.redeliverStep(ctx, d)
	}
	if done, err := e.complete(ctx, d); done || err != nil {
		return err
	}
	return e.transition(ctx, d)
}

// recoverStep runs as processStep's deferred recovery. On an error return it resets a step that processStep left in
// a non-pending state so recovery can re-dispatch it, then re-polls. Two mutually-exclusive cases per step, selected
// by from-status:
//
//	running→pending    a lock-contention error or a database deadline left the step leased mid-processStep;
//	                    both are transient, so the step goes back now rather than at its lease's expiry.
//	completed→pending  the step was marked `completed` but the follow-up transaction that
//	                    inserts successors / bumps cohort_arrivals / completes the flow failed
//	                    to commit, so it is still advancing. Re-dispatch replays the step (advancing=1: the task does not run
//	                    again) and re-evaluates its transitions.
//
// Both are guarded on the from-status for idempotency and retried via Transact since this
// recovery can itself race a contention storm; the reset UPDATE losing that race leaves the step
// `completed` with advancing=1, which recoverOrphanedFlows rewinds once its lease lapses.
func (e *Engine) recoverStep(ctx context.Context, d *dispatch, err error) {
	// Without a captured generation we cannot prove ownership; lease expiry handles an uncertain claim.
	if err == nil || d.row.leaseSeq <= 0 {
		return
	}
	fromStatus := ""
	if d.markedComplete {
		fromStatus = workflow.StatusCompleted
	} else if sequel.IsLockContentionError(err) || database.IsDeadline(err) {
		// IsDeadline also matches a task's own budget timeout, which failAndReturn returns once the step is failed;
		// the reset then matches nothing - a turn and an UPDATE, accepted.
		fromStatus = workflow.StatusRunning
	}
	if fromStatus == "" {
		return
	}
	if sh, derr := e.db.Shard(d.shard); derr == nil {
		db := sh.DB()
		// Its own turn: every turn this dispatch took has been handed back by now (the persist pass's
		// defer runs before this one), and the reset is a database call like any other.
		ctx, doneTurn := e.dbTurn(ctx, d.shard)
		defer doneTurn()
		// Fence every reset, including a claim-read failure, on the generation this dispatch acquired.
		// A parked step is not this worker's to rewind: it is waiting on its child, and a rewind would leave
		// it pending AND parked, which nothing selects or recovers.
		resetSQL := "UPDATE dwarf_steps SET status=?, not_before=NOW_UTC(), lease_expires=NOW_UTC(), updated_at=NOW_UTC() WHERE step_id=? AND status='" + fromStatus + "' AND parked=? AND lease_seq=?"
		if fromStatus == workflow.StatusCompleted {
			// Only a step still advancing. A cleared flag means its transition or its flow's completion committed -
			// a commit whose reply was lost, its retries then failing - and the reset must not reopen a closed flow's
			// step.
			resetSQL += " AND advancing=1"
		}
		resetArgs := []any{workflow.StatusPending, d.stepID, parkedNone, d.row.leaseSeq}
		// Test checkpoint: a breakpoint here freezes a zombie between capturing its (stale) reset and
		// running it, so a test can let a peer re-claim+bump the step first and prove the lease_seq fence
		// makes the zombie's reset a zero-row no-op (never rewinding the peer's freshly-claimed step).
		e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointBeforeRecoveryReset)
		dbCtx, dbCancel := sh.DeadlineShort(ctx)
		db.Transact(dbCtx, func(tx *sequel.Tx) error {
			// diagnostics.FaultRecoveryResetErr makes this last-resort reset itself fail (a non-retryable error, as if
			// it lost to a contention storm), so the step stays `completed` and the flow strands `running`
			// with every step terminal until recoverOrphanedFlows rewinds the step.
			// Process-wide (no scope): the reset may run before the claim read the task's name.
			if e.diags.Seams().IsFault(diagnostics.FaultRecoveryResetErr) {
				return errors.New("injected fault: " + diagnostics.FaultRecoveryResetErr)
			}
			_, terr := tx.ExecContext(dbCtx, resetSQL, resetArgs...)
			return terr
		})
		dbCancel()
	}
	// This step is being deliberately re-offered to the same replica, so drop its in-flight reservation
	// rather than let it linger the full window - otherwise the immediate re-poll below re-selects the
	// step and this replica skips its own re-dispatch until the reservation expires (up to ~2s). A peer
	// would still take it, but a solo replica would eat the delay. Safe in the fenced-zombie case too: a
	// peer that re-claimed owns it via its own tracker, and this relinquish at worst costs one lost CAS.
	e.claims.RelinquishClaim(d.shard, d.stepID)
}

// claim claims the step and reads its row and its flow's, then gates on the flow: a closed flow reaps the step,
// and a flow in a newer payload format defers it. done means the dispatch ends here.
func (e *Engine) claim(ctx context.Context, d *dispatch) (done bool, err error) {
	sh, err := e.db.Shard(d.shard)
	if err != nil {
		return true, errors.Trace(err)
	}
	db := sh.DB()
	d.db = db
	d.sh = sh
	// Lease = the step's own time_budget_ms (added in the claim UPDATE below) + a fixed margin, so it always
	// outlasts the ExecuteTask deadline. Only the margin is bound; the per-step budget comes from the column.
	leaseMarginMs := int(e.leaseMargin.Milliseconds())
	d.leaseFrom = time.Now()

	// Claim the step and read its data in one round-trip where the driver supports RETURNING. The flow row's
	// columns come back too on Postgres, joined in: one round trip instead of two on every step. The other
	// drivers read them after the claim (below).
	//
	// row.replaying is the step's advancing flag as of the claim: its completion write landed and its transition
	// never committed, so the task has already run and is not run again. The step is REPLAYED instead - its recorded
	// output and disposition (the Goto target, the Sleep and whether it was error-routed, stored by that same
	// completion write) stand in for the task's return, and dispatch resumes at the completion write. The
	// transition is a pure function of the frozen graph, the step's state and those recorded values, so a replay
	// commits exactly what the original worker would have. row.replaySleepLeftMs is what remains of the recorded
	// Sleep: the completion write stored a deadline, so a replay keeps the original wake time instead of restarting
	// the sleep. Fractional on SQLite; negative once it passed.
	var n int64
	flowRead := true
	stepDest, flowDest := d.row.destinations()
	switch db.DriverName() {
	case "pgx":
		// The joined flow row is READ, not locked: Postgres locks only an UPDATE's target rows, so the claim
		// takes no lock on dwarf_flows and cannot deadlock with a transaction that locks the flow row before
		// its steps (Cancel), nor wait on the root's row it joins for the stop bits. Do not extend this to SQL Server
		// without READ_COMMITTED_SNAPSHOT:
		// there the join takes a shared lock on the flow row while holding the step row - the reverse order.
		// Every claim-side column is qualified, because dwarf_flows shares several names with dwarf_steps
		// (status, created_at, updated_at, time_budget_ms).
		dbCtx, dbCancel := sh.DeadlineShort(ctx)
		err = db.QueryRowContext(dbCtx,
			claimSQLPostgres,
			workflow.StatusRunning, leaseMarginMs, e.engineID, e.runID, d.stepID, parkedNone,
		).Scan(d.row.dest[:]...)
		err = database.Deadlined(dbCtx, err)
		dbCancel()
		if err == sql.ErrNoRows {
			n, err = 0, nil
		} else if err == nil {
			n, flowRead = 1, false
		}
	case "sqlite", "mssql":
		// One statement that reads the claimed step back: RETURNING on SQLite, OUTPUT on SQL Server.
		claimSQL := claimSQLSQLite
		if db.DriverName() == "mssql" {
			claimSQL = claimSQLMSSQL
		}
		dbCtx, dbCancel := sh.DeadlineShort(ctx)
		err = db.QueryRowContext(dbCtx,
			claimSQL,
			workflow.StatusRunning, leaseMarginMs, e.engineID, e.runID, d.stepID, parkedNone,
		).Scan(stepDest...)
		err = database.Deadlined(dbCtx, err)
		dbCancel()
		if err == sql.ErrNoRows {
			n, err = 0, nil
		} else if err == nil {
			n = 1
		}
	default:
		// MySQL lacks RETURNING, so claim and read are two statements. They must run SERIALLY, not in
		// parallel: the read pulls columns a concurrent Resume/flow.Retry/subgraph-completion mutates
		// (resume_data, subgraph_result, attempt, interrupt_done, subgraph_done) in the SAME transaction
		// that flips the step to pending. On separate connections with independent snapshots, the read
		// could observe the pre-transition row (empty resume_data) while the claim observes the committed
		// pending row and succeeds - delivering an empty resume payload to the task. Claiming first, then
		// reading only on a successful claim, guarantees the read's snapshot is after the claim commit (and
		// thus after the pending-setter's commit). A lost claim skips the read entirely (n==0 returns below).
		// The read is fenced on the generation this claim took, so a later claim that slipped in between
		// leaves it no row and this dispatch abandons (flowID stays 0).
		dbCtx, dbCancel := sh.DeadlineShort(ctx)
		res, claimErr := db.ExecContext(dbCtx,
			claimSQLMySQL,
			workflow.StatusRunning, leaseMarginMs, e.engineID, e.runID, d.stepID, parkedNone,
		)
		claimErr = database.Deadlined(dbCtx, claimErr)
		dbCancel()
		if claimErr != nil {
			err = claimErr
			break
		}
		n, _ = res.RowsAffected()
		if n == 1 {
			leaseSeq, seqErr := res.LastInsertId()
			if seqErr != nil {
				err = seqErr
				break
			}
			if leaseSeq <= 0 {
				err = errors.New("claim of step %d returned lease generation %d", d.stepID, leaseSeq)
				break
			}
			// Retain ownership even if the read fails before scanning the generation.
			d.row.leaseSeq = int(leaseSeq)
			if e.diags.Seams().Enabled() { // Enabled gates the assembled name in production
				e.diags.Seams().Checkpoint(ctx, diagnostics.Join(diagnostics.CheckpointClaimBeforeRead, strconv.Itoa(d.shard), strconv.Itoa(d.stepID), strconv.FormatInt(leaseSeq, 10)))
			}
			var readErr error
			if e.diags.Seams().IsFault(diagnostics.FaultClaimReadContention) {
				readErr = errors.New("database is locked (injected fault: " + diagnostics.FaultClaimReadContention + ")")
			} else {
				dbCtx, dbCancel := sh.DeadlineShort(ctx)
				readErr = db.QueryRowContext(dbCtx,
					claimReadMySQL,
					d.stepID, leaseSeq,
				).Scan(stepDest...)
				readErr = database.Deadlined(dbCtx, readErr)
				dbCancel()
			}
			if readErr != nil && readErr != sql.ErrNoRows {
				err = readErr
			}
		}
	}
	// The gate's turn covered the claim CAS and nothing after it. Handing it back here rather than at the
	// host call keeps a turn worth one round trip rather than a whole phase, so the turn count means
	// concurrent round trips: everything below takes its own turn on this job's own place in line.
	d.job.Release()
	if err != nil {
		return true, errors.Trace(err)
	}
	if n == 0 {
		// A lost claim is routine, not an error: the candidate cache holds hints, not ownership, so the row
		// may have been claimed by a peer or left the claimable state between selection and claim. Counted
		// because the RATE is the lease-contention signal - it is the one cost of overlapping candidate
		// selection that no other instrument sees (refill waste counts candidates dropped before dispatch,
		// not round trips spent losing the CAS).
		//
		// Gated on n==0 ALONE, not on the flowID==0 arm below: on the MySQL path a successful claim (n==1)
		// whose follow-up read finds no row at its generation (a later claim took the step in between) leaves
		// flowID at 0, and counting that as a lost claim would attribute a superseded claim to candidate
		// contention - in the one instrument whose whole purpose is attribution.
		// On PostgreSQL the claim joins the flow row, so a step whose flow row is gone matches nothing and
		// does count here; the janitor and Fork delete a flow's steps before the flow, so such a row should not
		// exist.
		e.metricStepClaimLost(ctx)
		return true, nil
	}
	if d.row.flowID == 0 {
		return true, nil
	}
	d.claimed = true

	if flowRead {
		// The root joins the flow row's own read, so it costs no round trip. On SQL Server without
		// READ_COMMITTED_SNAPSHOT a child's read then waits behind a transaction holding its root's row, where it waits
		// only on its own flow's.
		flowPass := database.WaitTurn(ctx)
		dbCtx, dbCancel := sh.DeadlineShort(ctx)
		err = database.Deadlined(dbCtx, db.QueryRowContext(dbCtx, claimFlowRead, d.row.flowID).Scan(flowDest...))
		dbCancel()
		flowPass.Return()
		if err != nil {
			return true, errors.Trace(err)
		}
	}
	// The flow's frozen budget seeds the steps this dispatch creates. The fallback is pure defense;
	// insertFlowTx always stores a concrete value.
	if d.row.flowTimeBudgetMs <= 0 {
		d.row.flowTimeBudgetMs = int(e.taskTimeBudget().Milliseconds())
	}
	e.metricStateReadBytes(ctx, "state", len(d.row.stateJSON))
	e.metricStateReadBytes(ctx, "changes", len(d.row.priorChangesJSON))
	e.metricStateReadBytes(ctx, "resume_data", len(d.row.resumeDataJSON))
	e.metricStateReadBytes(ctx, "subgraph_result", len(d.row.subgraphResultJSON))

	if workflow.IsTerminalStatus(d.row.flowStatus) {
		reapPass := database.WaitTurn(ctx)
		dbCtx, dbCancel := sh.DeadlineShort(ctx)
		_, err = db.ExecContext(dbCtx,
			"UPDATE dwarf_steps SET status=?, parked=?, lease_expires=NOW_UTC(), updated_at=NOW_UTC() WHERE step_id=?",
			d.row.flowStatus, parkedNone, d.stepID,
		)
		err = database.Deadlined(dbCtx, err)
		dbCancel()
		reapPass.Return()
		return true, errors.Trace(err)
	}

	e.diags.CheckpointBy(ctx, diagnostics.CheckpointClaimRead, d.shard, d.stepID)
	// A step marked covered whose claim read no cancel bit read its root from an older snapshot than its own row. A mark
	// is written at a fan-in's insert, after its resolving arrival read the bit, or by the run that ends the row, after a
	// claim that read it, so the split takes a PostgreSQL claim that re-checks a newer version of the row while its root
	// join keeps the statement's snapshot, from before the Cancel. For a fresh fan-in that newer version is a rival's
	// claim, which leaves the row no longer pending (TestClaim_ACoveredFanInHeldBehindARivalClaimIsLost); but a covered
	// run's row can be pending again at once - its dispatch's recovery (recoverStep) re-pends it after its completion,
	// with no lease to wait out - and pass the claim's due checks within the database millisecond the claim began in.
	// So the root is read again, its bits, reason and cutoff in one row, before they are read below.
	if d.row.stepCancelling && d.row.rootStops&stopCancel == 0 {
		rootPass := database.WaitTurn(ctx)
		dbCtx, dbCancel := sh.DeadlineShort(ctx)
		err = db.QueryRowContext(dbCtx, "SELECT r.parked, r.cancel_reason, r.cancel_watermark FROM dwarf_flows f JOIN dwarf_flows r ON r.flow_id=f.root_flow_id WHERE f.flow_id=?",
			d.row.flowID).Scan(&d.row.rootStops, &d.row.rootCancelReason, &d.row.rootCutoff)
		err = database.Deadlined(dbCtx, err)
		dbCancel()
		rootPass.Return()
		if err != nil {
			return true, errors.Trace(err)
		}
	}
	// A step of a terminating tree is preempted before the format check: the preemption reads no payload and writes
	// none - the step's status, and a terminated flow's empty final state - so a replica stops a flow it cannot read.
	if d.row.rootStops&stopTerminate != 0 {
		return true, errors.Trace(e.preemptTerminated(ctx, d))
	}
	// A flow a newer build created is in a format this replica does not read, and so is every row of it. Defer the
	// step, before anything decodes it, for a replica that can. Past this check, every row the step reaches - its
	// own, its anchors, its cohort, the flow's tails - is readable here.
	if d.row.flowPayloadVer > payloadVer {
		return true, errors.Trace(e.deferNewerPayload(ctx, d))
	}
	if err := e.claimCoverage(ctx, d); err != nil {
		return true, errors.Trace(err)
	}
	return false, nil
}

// preemptTerminated fails a claimed step of a terminating tree terminated, without running its task: Terminate is
// forceful, so the failure routes to no handler, and it comes before load, since nothing of the step's graph or state
// is needed. A subgraph caller revived after its child is preempted too, and a replay, whose transition would only
// insert steps to preempt. Its flow closes through the failure accounting it has - at once for a trunk step, once its
// cohort resolves for a branch - and a child that closes delivers to its caller, so the tree closes from the bottom up.
// A step whose claim read the root before the mark committed runs its task, and its later writes meet the mark.
func (e *Engine) preemptTerminated(ctx context.Context, d *dispatch) error {
	fctx, doneTurn := e.entryTurn(ctx, d)
	defer doneTurn()
	_, err := e.failStepRetrying(fctx, d, terminatedError(d.row.rootCancelReason), heldRunning)
	return errors.Trace(err)
}

// readFlowRow reads columns of the dispatch's flow row, on a turn of its own.
func (e *Engine) readFlowRow(ctx context.Context, d *dispatch, cols string, dest ...any) error {
	flowPass := database.WaitTurn(ctx)
	defer flowPass.Return()
	dbCtx, dbCancel := d.sh.DeadlineShort(ctx)
	defer dbCancel()
	return database.Deadlined(dbCtx, d.db.QueryRowContext(dbCtx, "SELECT "+cols+" FROM dwarf_flows WHERE flow_id=?", d.row.flowID).Scan(dest...))
}

// failEntry fails the step from the entry phase, on a turn of its own: the persist turn that covers every LATER
// failStep does not exist yet, and failStep runs a whole transaction. Without it the two failure paths would
// disagree about whether failing a step is ordered work.
func (e *Engine) failEntry(ctx context.Context, d *dispatch, taskErr error) error {
	fctx, doneTurn := e.entryTurn(ctx, d)
	err := e.failAndReturn(fctx, d, taskErr)
	doneTurn()
	return errors.Trace(err)
}

// load finds the step's graph, resolves its input and builds the carrier the task runs on. A graph, a state or a
// side column this replica cannot read fails the step. done means the dispatch ends here.
func (e *Engine) load(ctx context.Context, d *dispatch) (done bool, err error) {
	// The graph is frozen at flow creation, so a cached parse makes its JSON - the largest payload on the flow
	// row - dead weight. A flow this replica has not dispatched finds its parse by the graph_hash the flow row
	// carries, so the graph column is read only for a graph this replica has not parsed at all.
	graphKey := graphcache.Key{Shard: d.shard, FlowID: d.row.flowID, Token: d.row.flowToken}
	cg, perFlow := e.graphs.Flow(graphKey)
	cached := perFlow
	if !cached {
		cg, cached = e.graphs.Shared(d.row.workflowURL, d.row.graphHash)
	}
	if !cached {
		var graphJSON []byte
		err = e.readFlowRow(ctx, d, "graph", &graphJSON)
		if err != nil {
			return true, errors.Trace(err)
		}
		e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointGraphRead)
		cg, err = e.internGraph(graphJSON, d.row.workflowURL, d.row.graphHash)
		if err != nil {
			return true, e.failEntry(ctx, d, err)
		}
	}
	if !perFlow {
		e.graphs.Point(graphKey, cg)
	}
	d.graph, d.fanIn, d.conditions = cg.Graph, cg.FanIn, cg.Conditions

	// Build the Flow carrier. A State built from JSON holds each field as JSON and decodes it only if
	// something reads it - a step's state is a full input snapshot, so most fields on most steps are carried
	// rather than read, and decoding them would cost several times their byte length for the whole duration
	// of the host call.
	d.state, err = workflow.NewState(d.row.stateJSON)
	// Materialize any field this step carries BY REFERENCE (see staterefs.go). Resolving here, once, is what
	// keeps the ref encoding out of everything downstream: the carrier, `when` evaluation, forEach expansion,
	// the transport to a remote task, and the transition machinery all work on literals and never learn refs
	// exist. The refs the step inherited are kept, because minting the successors' state needs to know which
	// fields arrived as refs (and so must be carried, never re-anchored against this step). resolveStateRefs
	// mutates the state map in place, so it gets the live backing map.
	//
	// A state or refs column this replica cannot read fails the step, like a ref it cannot resolve: running the
	// task on empty input, or without the fields the refs point at, would lose them silently.
	if err == nil {
		d.inheritedRefs, err = staterefs.Parse(d.row.stateRefsJSON)
	}
	refBytes := 0
	if err == nil {
		// No turn here: the resolve takes one only around an anchor read, so a step with no refs, a cache hit
		// and a wait on another dispatch's read touch no connection and queue for nothing.
		if e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.FaultStateRefsDeadline) {
			err = errors.Join(errors.New("injected fault: "+diagnostics.FaultStateRefsDeadline), context.DeadlineExceeded)
		} else {
			refBytes, err = e.resolveDispatchRefs(ctx, d.db, d.shard, d.row.flowToken, d.state, d.inheritedRefs)
		}
		// A read that failed is the database's trouble, not the step's: the step goes back for another dispatch
		// (recoverStep) before its task has run. Only a ref the stored rows cannot satisfy is the step's.
		if err != nil && !isPermanentError(err) {
			return true, errors.Trace(err)
		}
	}
	// Unreadable prior changes fail the step too: running the task without its earlier runs' writes would
	// lose them silently.
	if err == nil {
		d.priorChanges, err = changesOf(d.row.priorChangesJSON)
	}
	if err != nil {
		// Its own turn, for the reason above: still the entry phase, so nothing covers this transaction.
		return true, e.failEntry(ctx, d, err)
	}
	// The carrier's view is the step's input with the changes of its earlier runs (a Retry, a resumed
	// Interrupt, a Subgraph re-entry) applied, and its changes are those runs' changes: a step is one unit of work
	// however many times its task runs, so this run's writes compose onto theirs.
	// Clone so `state` stays the pristine resolved input the successors are built from below.
	mergedInputState := d.state.Clone()
	if err := mergedInputState.Apply(d.priorChanges); err != nil {
		return true, e.failEntry(ctx, d, err)
	}
	flow := workflow.NewRawFlow()
	d.flow = flow
	flow.SetRawState(mergedInputState)
	flow.SetRawChanges(d.priorChanges)
	flow.SetAttempt(d.row.attempt)
	flow.SetRedeliveries(d.row.redeliveries)
	flow.SetCreatedAt(d.row.flowCreatedAt)
	flow.SetUpdatedAt(d.row.flowUpdatedAt)
	flow.SetStepCreatedAt(d.row.stepCreatedAt)
	// The task's own identity, so it can correlate logs/traces or call back into the engine
	// (e.g. History/Step) with its own keys. flow_token is loaded with the flow row, step_token
	// alongside the claim - both available here.
	flow.SetFlowKey(keys.NewFlowKey(d.shard, d.row.createdHour, d.row.flowID, d.row.flowToken))
	flow.SetStepKey(keys.NewStepKey(d.shard, d.row.createdHour, d.row.flowID, d.stepID, d.row.stepToken))

	// A side column this replica cannot read fails the step, as an unreadable state does: the task would
	// otherwise run on an empty resume payload, child result or baggage, and nothing would say so. A "null"
	// baggage column (from a nil FlowOptions.Baggage) and an empty one both decode to an empty State,
	// delivered as "no baggage".
	var sideErr error
	if d.row.interruptDone {
		resumeData, derr := workflow.NewState(d.row.resumeDataJSON)
		if derr != nil {
			sideErr = errors.New("unreadable resume data: %v", derr)
		}
		flow.SetInterruptResolution(resumeData)
	}
	if d.row.subgraphDone && sideErr == nil {
		subgraphResult, derr := workflow.NewState(d.row.subgraphResultJSON)
		if derr != nil {
			sideErr = errors.New("unreadable subgraph result: %v", derr)
		}
		flow.SetSubgraphResolution(subgraphResult, subgraphErrorOf(d.row.subgraphErrorJSON))
	}
	var derr error
	d.baggage, derr = workflow.NewState(d.row.baggageJSON)
	if derr != nil && sideErr == nil {
		sideErr = errors.New("unreadable baggage: %v", derr)
	}
	if sideErr != nil {
		// Its own turn: still the entry phase, as for an unreadable state above.
		return true, e.failEntry(ctx, d, sideErr)
	}

	// A replay's carrier already holds the task's output: the claim read the step's changes as priorChanges, so
	// they are the carrier's changes and are merged into its state exactly as the task left them. Only the control
	// signals were not, and the completion write recorded them.
	if d.row.replaying {
		flow.Goto(d.row.replayGoto)
		flow.Sleep(time.Duration(max(d.row.replaySleepLeftMs, 0)) * time.Millisecond)
	}
	// The resolved refs count by what the resolve put into the carrier, not by the read bytes reported to
	// dwarf_state_read_bytes: those are whole anchor ROWS and are zero on a resolve-cache hit, which is the common
	// case across a fan-out's branches - so a large carried document would read as nothing on all but the first
	// branch, in the one measurement the in-flight gauge exists to make.
	d.heldBytes = len(d.row.stateJSON) + len(d.row.priorChangesJSON) + refBytes
	// The decode copied every field out of the claimed columns, so their bytes are a second copy of the input that
	// nothing reads past here, and the host call would hold them for as long as the task runs. The baggage column
	// stays until the transition: a subgraph spawn hands it to the child as stored.
	d.row.stateJSON, d.row.priorChangesJSON, d.row.stateRefsJSON = nil, nil, nil
	d.row.resumeDataJSON, d.row.subgraphResultJSON, d.row.subgraphErrorJSON = nil, nil, nil
	return false, nil
}

// startTask opens the step's span and bounds the host call by the step's budget. processStep defers the span's
// End and the budget's cancel, so both last until the dispatch returns.
func (e *Engine) startTask(ctx context.Context, d *dispatch) {
	// The Debug lines on the per-step path are guarded because their arguments are boxed into interfaces, and
	// so allocated, before the logger can decline them.
	if !d.row.replaying && e.diags.Logger().Enabled(ctx, slog.LevelDebug) {
		e.diags.Logger().DebugContext(ctx, "Executing task", "task", d.row.taskName, "workflow", d.row.workflowURL)
	}
	taskCtx := workflow.ContextWithBaggage(ctx, d.baggage)

	// Open a per-step span parented to the flow's root "workflow" span (reconstructed from the stored
	// trace_parent), and place it on the executor's context so the task's downstream spans nest under it.
	// The span is named by the task; no-op unless a TracerProvider is configured. workflow.id carries the
	// token-free correlation id, never the flowKey: a trace backend is typically readable far more broadly
	// than the workflow data, and the key is a bearer write-capability.
	taskCtx = injectTraceParent(taskCtx, d.row.traceParent)
	taskCtx, d.taskSpan = e.diags.Tracer().Start(taskCtx, d.row.taskName,
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(
			attribute.String("workflow.id", keys.CorrelationID(d.shard, d.row.createdHour, d.row.flowID)),
			attribute.String("workflow.name", d.row.workflowURL),
			attribute.Bool("workflow.replay", d.row.replaying),
		),
	)
	// The step's time_budget_ms bounds the executor call's context deadline; the surrounding DB work keeps using
	// the undeadlined ctx so persistence is never cut short. The budget runs from the claim, not from here: the
	// deadline is then no later than the rerun time a take-back computes from the lease (rerunAfterSQL), whatever
	// load took.
	// Always cancellable: the cancel is what the crew's interrupt calls.
	if d.row.timeBudgetMs > 0 {
		taskCtx, d.cancelTask = context.WithDeadline(taskCtx, d.leaseFrom.Add(time.Duration(d.row.timeBudgetMs)*time.Millisecond))
	} else {
		taskCtx, d.cancelTask = context.WithCancel(taskCtx)
	}
	d.taskCtx = taskCtx
}

// execute runs the task on the host, or stands in for it: a replay runs nothing, and a step a Cancel covers at its
// claim (claimCoverage) is preempted with the cancellation. It returns the task's error and how long the host call
// took.
func (e *Engine) execute(ctx context.Context, d *dispatch) (execErr error, hostCall time.Duration) {
	dispatchURL := dispatchURLOf(d.graph, d.row.taskName)
	// Belt and braces on the gate's turn, which was handed back at the claim CAS: this is the last line
	// before the worker stops competing for a connection at all, so an early return between the two that
	// somehow skipped it is caught here. Release is once-only, so the repeat costs nothing.
	d.job.Release()
	d.closeEntryPhase()
	// Count what this worker holds for the duration of the host call. The window is the CALL, not this
	// function: the carrier is live for the whole of processStep, but only here is the worker parked on
	// something unbounded while holding no connection - which is what makes held state a memory question
	// rather than a throughput one. Bracketed rather than deferred for the same reason the gate's turn is
	// not deferred; the release is safe unbracketed because CatchPanic converts a host panic into a return
	// rather than unwinding past it, and a runtime throw takes the process with it either way.
	heldBytes := int64(d.heldBytes)
	e.inFlightStateBytes.Add(heldBytes)
	e.inFlightStateSteps.Add(1)
	hostCallStart := time.Now()
	// A step a Cancel covers at its claim is preempted: the task is not run, and the cancellation takes the path a
	// task error would. The one exemption is a subgraph caller resuming after its child returned - it runs once more
	// so the child's result reaches its code, and then takes the cancellation on its onError whatever it returns
	// (outcome). It runs holding the cancellation, which flow.Retry and flow.Redeliver return instead of arming. An
	// interrupted step resumed after Cancel is NOT exempt: its resume data is new input arriving after the
	// cancellation, and acting on it would keep a cancelled flow alive.
	//
	// A replay runs neither the task nor the preempt: the task already ran to completion, and the replay takes the
	// verdict its run recorded (claimCoverage), finishing the cancellation in complete when the run was covered.
	preempted := false
	if !d.row.replaying && d.covered {
		// The claim read the root's bits and reason in one row, and one statement writes both - read again for a step
		// marked whose claim read no bit (claim) - so the reason is the Cancel's.
		d.row.flowCancelReason = d.row.rootCancelReason
		if d.row.subgraphDone {
			d.flow.SetCancellation(cancelmarker.New(d.row.flowCancelReason))
			d.held = true
		} else {
			execErr = cancelmarker.New(d.row.flowCancelReason)
			preempted = true
		}
	}
	switch {
	case d.row.replaying || preempted:
		// No host call, so nothing to interrupt.
	case d.taskCtx.Err() != nil:
		// The budget runs from the claim, so load can spend it all; nothing else can have ended the context, which no
		// interrupt reaches before it is registered. No host call: the step takes the path of a task that ran out of
		// its budget.
		execErr = errors.New("task did not start within its time budget: %w", d.taskCtx.Err(), http.StatusRequestTimeout)
	case !d.job.Interruptible(d.cancelTask):
		// The crew is interrupting: the call is not made, and the step goes back as it was, due at once.
		d.handBack = handBackNow
	default:
		// Registered last before the call. An interrupt landing between the two cancels the call as it starts - a
		// host starts nothing on an ended context - and the step waits out its rerun time like any interrupted call.
		e.diags.CheckpointBy(ctx, diagnostics.CheckpointTaskRegistered, d.shard, d.stepID)
		// A panic in the in-process host is caught here so it flows through the normal error disposition
		// rather than wedging this leased step until lease expiry.
		execErr = errors.CatchPanic(func() error {
			// diagnostics.FaultPanicExecuteTask panics inside the wrapper so it exercises the host-call panic isolation
			// (caught here, routed as a normal task error), scoped to this task name.
			if e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultPanicExecuteTask, d.row.taskName)) {
				panic("injected fault: " + diagnostics.FaultPanicExecuteTask + " " + d.row.taskName)
			}
			return e.host.ExecuteTask(d.taskCtx, dispatchURL, &d.flow.Flow)
		})
		// An interrupted call that failed - in whatever words its host reports a cancellation - may still be running at
		// the remote, so the step is handed back to wait out the call. One its host redelivers is redelivered as any
		// is, waiting out the call as well (redeliverStep). A success, or a request the task's own code armed, stands
		// as it would have.
		if d.job.Settled() {
			d.interrupted = true
			if execErr != nil {
				d.handBack = handBackRerun
			}
		}
	}
	e.inFlightStateBytes.Add(-heldBytes)
	e.inFlightStateSteps.Add(-1)
	return execErr, time.Since(hostCallStart)
}

// outcome turns the task's return into the step's outcome: an error is routed to the task's onError handler or
// fails the step, and the changes are checked, recorded as additions where they extend a list, sized and folded
// into the successors' base. A step that armed competing control signals, or a second park, fails. done means
// the dispatch ends here.
func (e *Engine) outcome(ctx context.Context, d *dispatch, execErr error) (done bool, err error) {
	taskName := d.row.taskName
	if d.held {
		// A held caller takes the cancellation on its own onError whatever its run returns: it ran only so its code
		// could see its subgraph's result. Its changes are kept, a real error it returned is recorded on its row, and
		// nothing it asked for next is honored - so the carrier the rest of the dispatch reads is a fresh one, with
		// the run's changes and no request. complete writes the completion with no error route and then reroutes it
		// (rerouteCancelled), so a worker lost between the two leaves a covered step its replay finishes. Do not route
		// a real error by onError here: that commits it as the route, and a worker lost before the cancellation is
		// rerouted leaves a replay that delivers the real error to the handler.
		if execErr != nil && !workflow.IsCancelled(execErr) {
			d.heldErr = sanitizeErrorMessage(execErr.Error())
		}
		execErr = nil
		heldResult := workflow.NewRawFlow()
		heldResult.SetRawChanges(d.flow.RawChanges())
		d.flow = heldResult
	}
	if execErr != nil {
		// The engine never inspects status codes or error text: a task that wants to back off (rate limit,
		// transient unavailability) reads its own signal and arms flow.Retry. Any error that reaches here is
		// terminal for this attempt - routed via the graph's onError transition if one exists, else it fails
		// the step.
		if tr, ok := d.graph.ErrorTransition(taskName); ok {
			e.diags.Logger().DebugContext(ctx, "Task error routed", "task", taskName, "workflow", d.row.workflowURL, "error", execErr)
			// A FRESH flow, deliberately: an error voids the task's changes. Whatever it wrote before
			// returning the error is dropped rather than carried to the handler - execution is at-least-once,
			// so a lease-lost re-run recomputes those changes and a half-written attempt is not a fact
			// anything can be built on. failStep does the same (it writes status/error only), so the contract
			// does not turn on whether the author declared a handler. Do not carry the task's changes to the handler here.
			// Its state is the carrier's input, rebuilt here rather than kept on the dispatch: kept, the clone would
			// escape on every step for the few that are error-routed. The apply succeeded in load on the same values.
			mergedInputState := d.state.Clone()
			_ = mergedInputState.Apply(d.priorChanges)
			d.result = workflow.NewRawFlow()
			d.result.SetRawState(mergedInputState)
			d.result.SetRawChanges(d.priorChanges)
			d.result.Set("onErr", e.deliveredError(execErr))
			d.errorRouted = true
			d.errorTarget = tr.To
		} else {
			return true, errors.Trace(e.failAndReturn(ctx, d, execErr))
		}
	} else {
		// Re-read the flow's changes after execution: the task executor wrote to the Flow
		// directly (it receives *workflow.Flow, which is the embedded Flow inside our RawFlow).
		d.result = d.flow
		// An error-routed step's recorded changes already carry its onErr; only the route is re-derived. The
		// graph is frozen on the flow, so the handler is the one the original worker routed to.
		if d.row.replaying && d.row.replayOnError {
			if tr, ok := d.graph.ErrorTransition(taskName); ok {
				d.errorRouted = true
				d.errorTarget = tr.To
			}
		}
	}

	// Accumulate changes
	// The carrier was seeded with the earlier runs' changes, so what it returns is the step's whole delta. It is
	// the task's output, so it is checked rather than trusted.
	d.changes = d.result.RawChanges()
	if err := checkChanges(d.changes); err != nil {
		return true, errors.Trace(e.failAndReturn(ctx, d, err))
	}
	// A field whose new value only extends the array it held is stored as what it gained, so a task that rewrites a
	// growing list each step stores each element once - in a branch too: every step's changes apply onto its own
	// input, a branch's last step's at its fan-in included. The common case is a byte compare; decoding both arrays,
	// when that misses, runs with the turn handed back.
	recordAdditions(d.changes, d.state, func(decode func()) { yieldTurn(ctx, &d.pass, decode) })
	// Every outcome write below carries these changes (completion, retry, interrupt, subgraph park). A value the
	// database cannot store fails the step now, before hundreds of megabytes go out to be refused, and without the
	// write retries: the task has run, and running it again would produce the same value.
	changesJSON, err := e.marshalPayload("changes of task '"+stripProto(taskName)+"'", d.changes)
	if err != nil {
		return true, errors.Trace(e.failAndReturn(ctx, d, err))
	}
	d.changesJSON = changesJSON
	// What the successors are handed, and what routing reads: the input with the step's changes applied. An
	// addition to a field that holds no list fails the step here, naming the field, before anything is written.
	d.successorBase = d.state.Clone()
	if err := d.successorBase.Apply(d.changes); err != nil {
		return true, errors.Trace(e.failAndReturn(ctx, d, err))
	}

	// Competing signals, a second park and an invalid interrupt name, like an invalid name in the changes above and a negative retry delay, are
	// the task breaking the carrier's contract - its own bug, which a retry repeats and a handler cannot repair - so
	// they fail the step outright rather than take onError. A failure outside the task's code that it can act on,
	// such as a subgraph that cannot be spawned, is delivered to the task instead (resolveFailedSpawn).
	signalCount := 0
	if _, _, interrupted := d.result.InterruptRequested(); interrupted {
		signalCount++
	}
	if _, _, _, retryRequested := d.result.RetryRequested(); retryRequested {
		signalCount++
	}
	if _, _, _, redeliverRequested := d.result.RedeliverRequested(); redeliverRequested {
		signalCount++
	}
	if d.result.GotoRequested() != "" {
		signalCount++
	}
	if _, _, ok := d.result.SubgraphRequested(); ok {
		signalCount++
	}
	if signalCount > 1 {
		err = errors.New("task '%s' set multiple competing control signals", taskName)
		return true, errors.Trace(e.failAndReturn(ctx, d, err))
	}

	// Single-park guard
	interruptName, _, interruptArmed := d.result.InterruptRequested()
	_, _, subgraphArmed := d.result.SubgraphRequested()
	if (interruptArmed || subgraphArmed) && (d.row.interruptDone || d.row.subgraphDone) {
		err = errors.New("task '%s' armed a second park on an already-resolved step", taskName)
		return true, errors.Trace(e.failAndReturn(ctx, d, err))
	}
	// Flow.Interrupt refuses such a name; one from the wire did not come through it.
	if interruptArmed && interruptName != "" && !workflow.IsValidName(interruptName) {
		err = errors.New("task '%s' interrupted under an invalid name %q", taskName, interruptName)
		return true, errors.Trace(e.failAndReturn(ctx, d, err))
	}
	return false, nil
}

// parkInterrupt records the step's interrupt, under a generated name if interruptName is empty, and parks the flow for
// external input.
func (e *Engine) parkInterrupt(ctx context.Context, d *dispatch, interruptName string, interruptPayload workflow.State) error {
	e.diags.Logger().DebugContext(ctx, "Task interrupted", "task", d.row.taskName, "workflow", d.row.workflowURL)
	landed, err := e.settlePersist(ctx, d, e.persistYielding(ctx, d, func() error {
		return e.handleInterrupt(ctx, d, interruptName, interruptPayload)
	}), heldRunning)
	if landed {
		e.metricStepExecuted(ctx, workflow.StatusInterrupted, d.shard)
	}
	return err
}

// parkSubgraph spawns the subgraph the step requested and parks the step on it.
func (e *Engine) parkSubgraph(ctx context.Context, d *dispatch, subgraphURL string, subgraphInput workflow.State) error {
	taskName := d.row.taskName
	e.diags.Logger().DebugContext(ctx, "Task requested subgraph", "task", taskName, "workflow", d.row.workflowURL, "subgraph", subgraphURL)
	// The child's input is the caller's state handed across, checked as Create checks its caller's. A bad name is
	// delivered to the task as the subgraph's error, like a child that cannot be spawned.
	if err := checkFieldNames(subgraphInput); err != nil {
		return errors.Trace(e.resolveFailedSpawn(ctx, d, subgraphURL, err))
	}
	// Refused as Create refuses it. flow.Subgraph does already, but a carrier from a host that is not this
	// package's code arms the URL without it.
	if !workflow.IsValidURL(subgraphURL) {
		return errors.Trace(e.resolveFailedSpawn(ctx, d, subgraphURL, errors.New("cannot start subgraph: invalid workflow URL %q", subgraphURL, http.StatusBadRequest)))
	}
	// Before LoadGraph, so a refused spawn costs the host nothing. The claim read the depth, which never changes.
	if d.row.flowDepth >= maxDepth {
		return errors.Trace(e.resolveFailedSpawn(ctx, d, subgraphURL, errors.New("subgraph depth overflow: subgraphs nest at most %d levels deep", maxDepth, http.StatusLoopDetected)))
	}
	// The spawn's LoadGraph is part of the task's execution, so it runs on the task's context and ends with what is
	// left of the task's budget; the lease's margin stays for the writes after it. Given a budget of its own, it
	// outlives the lease after a task that ran long, and lease recovery runs the task again - on every recovery,
	// for a task that always does. A budget already spent costs the host nothing.
	//
	// It ignores the crew's interrupt: a task that returned flow.Subgraph as the interrupt landed asked for the child,
	// and its run stands, so only the budget's deadline reaches the load.
	loadCtx := context.WithoutCancel(d.taskCtx)
	if deadline, ok := d.taskCtx.Deadline(); ok {
		var cancelLoad context.CancelFunc
		loadCtx, cancelLoad = context.WithDeadline(loadCtx, deadline)
		defer cancelLoad()
	}
	var subgraphGraph *workflow.Graph
	lerr := loadCtx.Err()
	if lerr == nil {
		lerr = errors.CatchPanic(func() error {
			var e2 error
			// The host call holds no connection and can take the rest of the task's budget, so the turn goes back
			// for its duration - otherwise one slow LoadGraph per worker parks the shard's turns on something that
			// is not the database at all - and, like ExecuteTask's, its duration does not age the claim.
			yieldTurnAway(&ctx, &d.pass, func() {
				subgraphGraph, e2 = e.host.LoadGraph(loadCtx, subgraphURL)
			})
			return e2
		})
		if lerr == nil && e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultLoadGraph, subgraphURL)) {
			lerr = errors.New("injected fault: "+diagnostics.FaultLoadGraph+" "+subgraphURL, http.StatusInternalServerError)
		}
	}
	// Past the deadline the budget cut the load short, whatever the host made of it. A graph that loaded late is
	// spawned, as a task's late result is taken.
	if lerr != nil && errors.Is(loadCtx.Err(), context.DeadlineExceeded) {
		lerr = errors.New("subgraph graph %s did not load within the calling task's time budget", subgraphURL, http.StatusRequestTimeout)
	}
	// A child that cannot be spawned is delivered to the caller as its subgraph's result, the way a failed child
	// is: LoadGraph's own error (a panic caught as one), a missing graph as a 404 and a structurally invalid one
	// as a 400, the same create-time guarantees Create gives. Validation is pure; the child's fan-in map is
	// derived once per graph per replica (internal/faninmap), not frozen into its JSON.
	if lerr != nil {
		return errors.Trace(e.resolveFailedSpawn(ctx, d, subgraphURL, lerr))
	}
	if subgraphGraph == nil {
		return errors.Trace(e.resolveFailedSpawn(ctx, d, subgraphURL, errors.New("subgraph graph not found: %s", subgraphURL, http.StatusNotFound)))
	}
	if verr := subgraphGraph.Validate(); verr != nil {
		return errors.Trace(e.resolveFailedSpawn(ctx, d, subgraphURL, errors.New("invalid subgraph graph %s: %v", subgraphURL, verr, http.StatusBadRequest)))
	}
	// Persist the task's changes and park the caller step in the SAME transaction that inserts the child.
	// Two orderings are load-bearing here:
	//
	//   - The park must be visible before the child can complete: the child's completion revives this caller
	//     only WHERE parked=parkedSubgraph, and a parkedSubgraph step is excluded from lease recovery, so a
	//     revive that ran before the park landed would lose the wakeup and strand the caller - its fan-in
	//     then never fires and the flow hangs. One transaction makes the two visible together.
	//   - The orphan sweep's termination must not miss the child. terminateSubtree locks every live step of the
	//     tree, this caller included, before scanning for children inside its own transaction. So this spawn
	//     either commits first, and its scan sees the child, or it waits on that lock and its park then matches
	//     no row, rolling back so no child is created. A Terminate's mark needs none of it: the child's first
	//     claim reads the root's bits and preempts it.
	//
	// The park is guarded on status=running and the lease, so a terminated or re-claimed caller rolls the
	// spawn back too, and this worker returns quietly.
	var cancelledBy string // the root's reason, when the spawn rolled back as one the Cancel covers
	parkCaller := func(ctx context.Context, tx *sequel.Tx) error {
		var rootStopsAt, rootCutoff int
		var rootReason string
		batch := newTxBatch(ctx, tx)
		batch.queue(func(res *sequel.BatchResults) error {
			result, err := res.Exec()
			if err != nil {
				return errors.Trace(err)
			}
			if n, _ := result.RowsAffected(); n == 0 {
				return errCallerGone
			}
			return nil
		},
			"UPDATE dwarf_steps SET changes=?, changes_bytes=?, parked=?, updated_at=NOW_UTC() WHERE step_id=? AND status='"+workflow.StatusRunning+"' AND parked=? AND lease_seq=?",
			d.changesJSON, len(d.changesJSON), parkedSubgraph, d.stepID, parkedNone, d.row.leaseSeq,
		)
		// The root's stops and cutoff ride the park's batch, so PostgreSQL pays no round trip for them; elsewhere they are
		// a read of their own, and a park that matched nothing never runs it. Read after the park, so the transaction
		// writes first, as SQLite needs. A plain SELECT, not a subquery inside the park or an INSERT: on MySQL a subquery
		// inside DML share-locks the flow row after this transaction holds the caller's step, against failFlowTx's
		// flow-then-steps order. On SQL Server without READ_COMMITTED_SNAPSHOT the read waits behind a transaction
		// holding the flow row or its root's, as a sibling's transition does.
		batch.queue(func(res *sequel.BatchResults) error {
			return errors.Trace(res.QueryRow().Scan(&rootStopsAt, &rootCutoff, &rootReason))
		}, "SELECT COALESCE(r.parked, f.parked), COALESCE(r.cancel_watermark, f.cancel_watermark), COALESCE(r.cancel_reason, f.cancel_reason) FROM "+claimFlowFrom+" WHERE f.flow_id=?", d.row.flowID)
		if err := batch.flush(); err != nil {
			return err
		}
		// A subgraph asked for after the Cancel is not started. A caller its root's Cancel covers, by the rule its claim
		// would apply (coveredByCutoff) - one whose claim read no cancel bit, since a claim that read it covered runs no
		// task, or ran held and asks for nothing - rolls the spawn back, and the spawn resolves as a spawn that failed
		// before any child existed, with the cancellation (resolveFailedSpawn). Revived, the caller's claim covers it
		// again, the same, and it runs held, so flow.Subgraph returns the cancellation and its onError receives it.
		// Not under the terminate bit: a Terminate's spawn goes through, and its child is preempted at its claim.
		// Do not spawn the child born cancelled instead: its first step's onError would run the child on after the
		// Cancel, with nothing to undo, since the child had done nothing. A spawn whose read came before the Cancel
		// committed spawns an ordinary child, which runs to its end before its covered caller takes the cancellation.
		if rootStopsAt&(stopCancel|stopTerminate) == stopCancel && !d.sawCancel {
			covered, err := coveredByCutoff(rootCutoff, d.stepID, d.row.predecessorID, func() (bool, error) {
				return stepMarked(ctx, tx, d.row.predecessorID)
			})
			if err != nil {
				return errors.Trace(err)
			}
			if covered {
				cancelledBy = rootReason
				return errSpawnCancelled
			}
		}
		return nil
	}
	childInputState := subgraphInput
	if childInputState.IsZero() {
		childInputState, _ = workflow.NewState()
	}
	// The caller step's span is still live on taskCtx; parent the subgraph's "workflow" span under it
	// so the subgraph subtree nests beneath this task in the trace.
	callerTraceParent := extractTraceParent(d.taskCtx)
	e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointBeforeSubgraphSpawn)
	// createSubgraphFlow inserts the child already surgraph-linked and running, so no separate start. The
	// spawn is one transaction, so persist may re-run it whole.
	callerGone, spawnCancelled := false, false
	landed, err := e.settlePersist(ctx, d, e.persistYielding(ctx, d, func() error {
		_, err := e.createSubgraphFlow(ctx, d.shard, d.row.flowID, d.row.stepDepth, d.stepID, subgraphURL, subgraphGraph, childInputState, d.row.baggageJSON, callerTraceParent, parkCaller)
		callerGone, spawnCancelled = errors.Is(err, errCallerGone), errors.Is(err, errSpawnCancelled)
		if callerGone || spawnCancelled {
			return nil
		}
		return err
	}), heldRunning)
	if !landed {
		return err
	}
	if callerGone {
		e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointSubgraphSpawnAbandoned)
		return nil
	}
	if spawnCancelled {
		return errors.Trace(e.resolveFailedSpawn(ctx, d, subgraphURL, cancelmarker.New(cancelledBy)))
	}
	e.metricStateWriteBytes(ctx, "changes", len(d.changesJSON))
	e.metricStepExecuted(ctx, "subgraph", d.shard)
	return nil
}

// resolveFailedSpawn delivers a subgraph spawn that failed before any child existed as the subgraph's result: the
// step is resolved and re-pended with the task's changes and the error in subgraph_error, so the re-dispatch's
// flow.Subgraph returns it and the task decides - return it (onError included) or flow.Retry, which clears the
// slot and spawns again. Failing the step here instead would skip both, though a spawn failure is the same failure
// to the author as a failed child.
//
// The write is fenced on the lease and guarded to running and unparked, the state the task's outcome finds the
// step in; a zero-row match (a Terminate, or a peer's re-claim) is a benign no-op. It moves the status, so
// RowsAffected stays honest on MySQL.
func (e *Engine) resolveFailedSpawn(ctx context.Context, d *dispatch, subgraphURL string, spawnErr error) error {
	taskName := d.row.taskName
	e.diags.Logger().DebugContext(ctx, "Subgraph spawn failed", "task", taskName, "workflow", d.row.workflowURL, "subgraph", subgraphURL, "error", spawnErr)
	encoded, err := e.encodeSubgraphError(spawnErr)
	if err != nil {
		return errors.Trace(e.failAndReturn(ctx, d, err))
	}
	// Test checkpoint: freezes the worker before the write, so a test can terminate the flow in the window the
	// status='running' guard protects.
	e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointBeforeSpawnResolve)
	var resolved bool
	landed, err := e.settlePersist(ctx, d, e.persistYielding(ctx, d, func() error {
		// Not a transaction, so it retries its own contention: one escaping deadlock would rewind the still-running
		// step and run the task again.
		return retryContention(ctx, func() error {
			resolved = false
			if e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultSpawnResolveContention, taskName)) {
				return errors.New("database is locked (injected fault: " + diagnostics.FaultSpawnResolveContention + " " + taskName + ")")
			}
			dbCtx, dbCancel := d.sh.DeadlineShort(ctx)
			res, err := d.db.ExecContext(dbCtx,
				"UPDATE dwarf_steps SET status=?, changes=?, changes_bytes=?, redeliveries=0, subgraph_done=1, subgraph_result=?, subgraph_result_bytes=?, subgraph_error=?, not_before=NOW_UTC(), lease_expires=NOW_UTC(), updated_at=NOW_UTC() WHERE step_id=? AND status='"+workflow.StatusRunning+"' AND parked=? AND lease_seq=?",
				workflow.StatusPending, d.changesJSON, len(d.changesJSON), emptyJSON, len(emptyJSON), encoded, d.stepID, parkedNone, d.row.leaseSeq,
			)
			err = database.Deadlined(dbCtx, err)
			dbCancel()
			if err != nil {
				return errors.Trace(err)
			}
			n, _ := res.RowsAffected()
			resolved = n > 0
			return nil
		})
	}), heldRunning)
	if !landed || !resolved {
		return err
	}
	// Re-pended in place for re-dispatch; drop this replica's reservation so the offer below is not skipped by its
	// own still-live entry.
	e.claims.RelinquishClaim(d.shard, d.stepID)
	e.metricStateWriteBytes(ctx, "changes", len(d.changesJSON))
	e.metricStepExecuted(ctx, "subgraph", d.shard)
	e.enqueueStepDue(ctx, d.shard, d.stepID, d.row.lineageID, d.row.flowPriority)
	return nil
}

// retry rewinds the step in place for the retry the task requested, reaping the subgraph children of its earlier
// attempts.
func (e *Engine) retry(ctx context.Context, d *dispatch) error {
	taskName := d.row.taskName
	// Sleep is the floor and the backoff adds on top: total = Sleep + min(backoff, maxDelay). This lets a
	// task set a precise wait (e.g. a downstream's Retry-After via Sleep) and still get exponential backoff
	// on repeated attempts. maxDelay caps the backoff component, not the total.
	retrySleepMs := d.sleep.Milliseconds() + d.result.RetryDelay(d.row.attempt).Milliseconds()
	if retrySleepMs < 0 {
		// Retry refuses a negative initialDelay, but a remote host's carrier is not bound by it, and a past
		// not_before would re-dispatch the step at once on every attempt.
		err := errors.New("task '%s' requested a retry with a negative delay", stripProto(taskName))
		return errors.Trace(e.failAndReturn(ctx, d, err))
	}
	e.diags.Logger().DebugContext(ctx, "Task retried", "task", taskName, "workflow", d.row.workflowURL, "step", d.stepID, "attempt", d.row.attempt)
	// A retry rewinds this step in place and clears its subgraph park slot, so on
	// re-dispatch flow.Subgraph re-arms and spawns a *fresh* child. The prior attempt's
	// child is retired in the same transaction as the rewind - taken out of this tree as a
	// root stamped for deletion: left under this caller, the execution DAG would claim two
	// paths (X -> iter1 -> iter2 -> Y) when the model is single-path, and History would
	// attach the discarded child's subtree to this caller. The retirement is step-scoped
	// (only this caller's children), so a retrying fan-out sibling's cohort is untouched.
	// The rewind is guarded to status='running' and fenced on the lease: a termination landing mid-task - the
	// stops job taking the step back, a new generation, and its claim preempting it, or terminateSubtree flipping it
	// terminated outright - leaves this step terminal, and an unguarded rewind would both revive an immutable
	// terminal step and, via the retirement, take the now-closed tree's subgraph children out of it. So rewind first
	// under the guard and retire (and re-dispatch) only when it actually rewound a still-running step; a lost guard
	// (n==0) leaves the step terminal and returns without retiring or re-dispatching.
	// Test checkpoint: a breakpoint here freezes the worker before the rewind, so a test can terminate the
	// flow (terminalizing this running step) in exactly the window the status='running' rewind guard protects.
	e.diags.CheckpointBy(ctx, diagnostics.CheckpointBeforeRetryRewind, d.shard, d.stepID)
	var rewound bool
	landed, err := e.settlePersist(ctx, d, e.persistYielding(ctx, d, func() error {
		rewound = false
		if e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultRetryRewindErr, taskName)) {
			return errors.New("injected fault: " + diagnostics.FaultRetryRewindErr + " " + taskName)
		}
		// Medium: the rewind moves the step's child tree, a flow row for each of its flows.
		dbCtx, dbCancel := d.sh.DeadlineMedium(ctx)
		defer dbCancel()
		err := d.db.Transact(dbCtx, func(tx *sequel.Tx) error {
			rewound = false
			res, execErr := tx.ExecContext(dbCtx,
				"UPDATE dwarf_steps SET status=?, changes=?, changes_bytes=?, attempt=?, redeliveries=0, not_before=DATE_ADD_MILLIS(NOW_UTC(), ?), parked=?, lease_expires=NOW_UTC(), updated_at=NOW_UTC(), interrupt_done=0, resume_data=?, resume_data_bytes=?, subgraph_done=0, subgraph_result=?, subgraph_result_bytes=?, subgraph_error=?, parked_child_flow_id=0 WHERE step_id=? AND status='"+workflow.StatusRunning+"' AND lease_seq=?",
				workflow.StatusPending, d.changesJSON, len(d.changesJSON), d.row.attempt+1, retrySleepMs, parkFor(retrySleepMs), emptyJSON, len(emptyJSON), emptyJSON, len(emptyJSON), emptyJSON, d.stepID, d.row.leaseSeq,
			)
			if execErr != nil {
				return errors.Trace(execErr)
			}
			if n, _ := res.RowsAffected(); n == 0 {
				return nil
			}
			rewound = true
			return errors.Trace(e.retireSubgraphChildren(dbCtx, tx, d.stepID))
		})
		return database.Deadlined(dbCtx, err)
	}), heldRunning)
	if !landed || !rewound {
		return err
	}
	// The step was rewound in place for re-dispatch; drop this replica's reservation so the immediate
	// re-offer below (enqueueStepDue on a zero-backoff retry) is not skipped by its own still-live entry.
	e.claims.RelinquishClaim(d.shard, d.stepID)
	e.metricStateWriteBytes(ctx, "changes", len(d.changesJSON))
	if retrySleepMs == 0 {
		// The step was reset in place (same row, same denormalized priority) due now. A BACKED-OFF
		// retry needs nothing here: its not_before is in the future, so the piston's scan picks it up
		// within a cycle of coming due, and offering it now would only cache a hint no worker may claim.
		e.enqueueStepDue(ctx, d.shard, d.stepID, d.row.lineageID, d.row.flowPriority)
	}
	e.metricStepExecuted(ctx, "retried", d.shard)
	return nil
}

// handBack is whether a dispatch hands its step back to pending instead of recording an outcome, and when the step
// may run again.
type handBack int

const (
	handBackNone  handBack = iota
	handBackNow            // no host call was made: due at once
	handBackRerun          // an interrupted call may still be running: due at its rerun time (rerunAfterSQL)
)

// handStepBack returns a step whose host call the crew's interrupt stopped, or kept from starting, to pending as it
// was claimed: attempt, redeliveries and changes untouched, the run's changes dropped. A call that started waits for
// its rerun time; one that never did is due at once. It returns no error whatever the write did, and processStep returns
// nil after it, so recoverStep, which resets with no rerun time, never touches the step: a hand-back that does not land
// leaves the step to lease recovery, whose lease outlasts the call. Fenced on the claim's generation, so a step a Terminate, the stops job or a
// take-back reached first is left as they left it.
func (e *Engine) handStepBack(ctx context.Context, d *dispatch) {
	e.diags.CheckpointBy(ctx, diagnostics.CheckpointBeforeHandback, d.shard, d.stepID)
	if d.handBack == handBackNow {
		e.releaseLease(ctx, d.sh, d.stepID, d.row.leaseSeq)
		return
	}
	var handed bool
	err := retryContention(ctx, func() error {
		if e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultHandbackContention, d.row.taskName)) {
			return errors.New("database is locked (injected fault: " + diagnostics.FaultHandbackContention + " " + d.row.taskName + ")")
		}
		dbCtx, dbCancel := d.sh.DeadlineShort(ctx)
		// The rerun time before lease_expires moves (rerunAfterSQL).
		res, err := d.db.ExecContext(dbCtx,
			"UPDATE dwarf_steps SET status=?, "+rerunAfterSQL+", lease_expires=NOW_UTC(), updated_at=NOW_UTC()"+
				" WHERE step_id=? AND status='"+workflow.StatusRunning+"' AND parked=? AND lease_seq=?",
			append(append([]any{workflow.StatusPending}, e.rerunAfterArgs()...), d.stepID, parkedNone, d.row.leaseSeq)...,
		)
		err = database.Deadlined(dbCtx, err)
		dbCancel()
		if err == nil {
			n, _ := res.RowsAffected()
			handed = n > 0
		}
		return err
	})
	if err != nil {
		e.diags.Logger().WarnContext(ctx, "Handing back an interrupted step failed; lease recovery takes it",
			"step", d.stepID, "task", d.row.taskName, "error", err)
		return
	}
	if !handed {
		return
	}
	e.diags.Logger().InfoContext(ctx, "Handed back an interrupted step; it runs again once its call's deadline has passed",
		"step", d.stepID, "task", d.row.taskName)
	e.metricStepExecuted(ctx, "handed_back", d.shard)
}

// redeliverStep re-pends the step for the later run its host asked for, as it stands: its changes, its attempt, its
// resolved park and its subgraph children stay, and only its redelivery count rises. Like the retry rewind it is
// guarded to status='running' and fenced on the lease, so a Terminate that landed mid-task, or a peer's re-claim,
// leaves it a no-op.
func (e *Engine) redeliverStep(ctx context.Context, d *dispatch) error {
	taskName := d.row.taskName
	// As for a retry: Sleep is the floor and the backoff adds on top.
	redeliverSleepMs := d.sleep.Milliseconds() + d.result.RedeliverDelay(d.row.redeliveries).Milliseconds()
	if redeliverSleepMs < 0 {
		err := errors.New("the host of task '%s' requested a redelivery with a negative delay", stripProto(taskName))
		return errors.Trace(e.failAndReturn(ctx, d, err))
	}
	e.diags.Logger().DebugContext(ctx, "Step redelivered", "task", taskName, "workflow", d.row.workflowURL, "step", d.stepID, "redeliveries", d.row.redeliveries)
	e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointBeforeRedeliverRewind)
	var redelivered bool
	landed, err := e.settlePersist(ctx, d, e.persistYielding(ctx, d, func() error {
		// Not a transaction, so it retries its own contention, as resolveFailedSpawn does.
		return retryContention(ctx, func() error {
			redelivered = false
			// A call the crew's interrupt cut may still be running at the remote: the step waits for the later of its
			// backoff and its rerun time. The wait before lease_expires moves (rerunAfterSQL).
			wait, waitArgs := "not_before=DATE_ADD_MILLIS(NOW_UTC(), ?), parked=?", []any{redeliverSleepMs, parkFor(redeliverSleepMs)}
			if d.interrupted {
				wait, waitArgs = redeliverAfterRerunSQL, e.redeliverAfterRerunArgs(redeliverSleepMs)
			}
			dbCtx, dbCancel := d.sh.DeadlineShort(ctx)
			args := append([]any{workflow.StatusPending, d.changesJSON, len(d.changesJSON), d.row.redeliveries + 1}, waitArgs...)
			res, err := d.db.ExecContext(dbCtx,
				"UPDATE dwarf_steps SET status=?, changes=?, changes_bytes=?, redeliveries=?, "+wait+", lease_expires=NOW_UTC(), updated_at=NOW_UTC() WHERE step_id=? AND status='"+workflow.StatusRunning+"' AND lease_seq=?",
				append(args, d.stepID, d.row.leaseSeq)...,
			)
			err = database.Deadlined(dbCtx, err)
			dbCancel()
			if err != nil {
				return errors.Trace(err)
			}
			n, _ := res.RowsAffected()
			redelivered = n > 0
			return nil
		})
	}), heldRunning)
	if !landed || !redelivered {
		return err
	}
	e.claims.RelinquishClaim(d.shard, d.stepID)
	e.metricStateWriteBytes(ctx, "changes", len(d.changesJSON))
	if redeliverSleepMs == 0 && !d.interrupted {
		e.enqueueStepDue(ctx, d.shard, d.stepID, d.row.lineageID, d.row.flowPriority)
	}
	e.metricStepExecuted(ctx, "redelivered", d.shard)
	return nil
}

// complete writes the step's completion, and reroutes a step its claim covered that ran - a held caller, or the
// replay of a covered run - to its handler, or fails it cancelled. done means the dispatch ends here.
func (e *Engine) complete(ctx context.Context, d *dispatch) (done bool, err error) {
	taskName := d.row.taskName
	// The completion write records the Goto target in advance_goto. A target Graph.Validate would refuse as a task
	// name names no task, so it fails here with the error the transition would have given it, rather than as a column
	// overflow or a refused NUL on the completion write (retried, then classified as a payload fault).
	if gotoTarget := d.result.GotoRequested(); gotoTarget != "" && !workflow.IsValidName(gotoTarget) {
		err = errors.New("task '%s' requested goto to '%s' but no goto transition exists from this task", stripProto(taskName), stripProto(gotoTarget))
		return true, errors.Trace(e.failAndReturn(ctx, d, err))
	}

	// Complete the step.
	//
	// diagnostics.FaultLeaseStaleWrite makes this completion write carry a stale lease generation, exactly as a zombie
	// worker (whose lease was re-granted to a peer) would. The fence must reject it (zero rows -> benign
	// no-op below), so the step stays claimable and lease recovery re-runs it cleanly - the test proves a
	// late/slow worker's write can never corrupt or terminalize a flow a peer is healthily re-executing.
	writeSeq := d.row.leaseSeq
	if e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultLeaseStaleWrite, taskName)) {
		writeSeq = d.row.leaseSeq - 1
	}
	// THE task has already run - its side effects have fired - so this write is the only record that it did.
	// A database error here must therefore retry the WRITE, never the task (see persist): an ephemeral blip is
	// absorbed with zero re-execution, and a write that will never land is classified and terminalized rather
	// than left to lease recovery, which would re-execute the task every `budget + leaseMargin`, forever.
	//
	// The status always moves running -> completed, which keeps RowsAffected an honest fence on MySQL (it counts
	// CHANGED rows): a covered step is settled by a write of its own below, never by a variant of this one that could
	// leave the row unchanged. Nothing about the Cancel is read here: a step's coverage is its claim's verdict, carried
	// in the dispatch, and nothing writes a mark to a running step.
	//
	// advancing=1 marks the step completed but not yet transitioned, and the advance_* columns record what a replay
	// of the transition needs (the Goto target, the Sleep, whether it was error-routed), so a worker that dies before
	// the transition commits leaves a step replayed without re-running the task (row.replaying in claim). The
	// transition clears the flag in a statement that already writes this row.
	// A fan-out past the width limit is the engine's refusal, not the task's bug: the task completed, so its changes
	// stand, and an onError handler receives the error in this completion write itself, onErr added to the changes, as
	// any error route is recorded. Only a fan-out source with a handler is counted here (takenEdges, nothing split): no
	// other step can be routed by it. Without a handler - or with onErr too large beside the task's changes for the
	// payload limit - the completion write saves the task's changes as they are, and the step fails in its transition,
	// as every other failure there does.
	if !d.errorRouted && !d.covered && d.graph.IsFanOutSource(taskName) {
		if tr, ok := d.graph.ErrorTransition(taskName); ok {
			if _, width, werr := takenEdges(d.graph, d.conditions, taskName, d.result, d.successorBase); werr == nil && width > e.maxFanOutWidth {
				if e.addOnErr(d, fanOutTooWide(taskName, width, e.maxFanOutWidth)) == nil {
					d.errorRouted, d.errorTarget, d.sleep = true, tr.To, 0
				}
			}
		}
	}
	const advanceSet = "advancing=1, advance_goto=?, advance_sleep_until=DATE_ADD_MILLIS(NOW_UTC(), ?), advance_on_error=?"
	advanceGoto, advanceSleepMs, advanceOnError := d.result.GotoRequested(), d.sleep.Milliseconds(), 0
	if d.errorRouted {
		advanceOnError = 1
	}
	db := d.db
	// The claim's verdict is recorded on the row, so a successor's claim reads its predecessor's coverage from it, and
	// a replay takes it as its own verdict (claimCoverage) - for a replay the verdict is the row's, so this leaves it.
	covered := 0
	if d.covered {
		covered = 1
	}
	var stepRowsAffected int64
	err = e.persistYielding(ctx, d, func() error {
		// Not a transaction, so it retries its own contention (see retryContention).
		return retryContention(ctx, func() error {
			stepRowsAffected = 0
			// diagnostics.FaultCompletionContention makes this write lose a lock-contention race, consumed per
			// attempt - so InjectN(1) is a deadlock the retry must absorb without re-running the task.
			if e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultCompletionContention, taskName)) {
				return errors.New("database is locked (injected fault: " + diagnostics.FaultCompletionContention + " " + taskName + ")")
			}
			// diagnostics.FaultPersistErr makes this write fail with a synthetic NON-contention error, consumed per attempt -
			// so InjectN(1) is a transient blip the retry must absorb with NO re-execution, and InjectN(large) is a
			// permanent failure the classifier must terminalize rather than loop on.
			if e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultPersistErr, taskName)) {
				return errors.New("injected fault: " + diagnostics.FaultPersistErr + " " + taskName)
			}
			if e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultPersistConnErr, taskName)) {
				return errors.Join(errors.New("injected fault: "+diagnostics.FaultPersistConnErr+" "+taskName), driver.ErrBadConn)
			}
			if e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultPersistDeadline, taskName)) {
				return errors.Join(errors.New("injected fault: "+diagnostics.FaultPersistDeadline+" "+taskName), context.DeadlineExceeded)
			}
			const where = " WHERE step_id=? AND status NOT IN ('" + workflow.StatusTerminated + "', '" + workflow.StatusCancelled + "') AND lease_seq=?"
			const update = "UPDATE dwarf_steps SET status=?, changes=?, changes_bytes=?, " + advanceSet + ", cancelling=CASE WHEN ?=1 THEN 1 ELSE cancelling END, updated_at=NOW_UTC()"
			completeSQL, args := update+where, []any{workflow.StatusCompleted, d.changesJSON, len(d.changesJSON), advanceGoto, advanceSleepMs, advanceOnError, covered, d.stepID, writeSeq}
			if d.heldErr != "" {
				// A held caller's real error, recorded beside its completion (outcome). failStep keeps it when the
				// step is settled cancelled.
				completeSQL = update + ", error=?" + where
				args = []any{workflow.StatusCompleted, d.changesJSON, len(d.changesJSON), advanceGoto, advanceSleepMs, advanceOnError, covered, d.heldErr, d.stepID, writeSeq}
			}
			dbCtx, dbCancel := d.sh.DeadlineShort(ctx)
			res, werr := db.ExecContext(dbCtx, completeSQL, args...)
			werr = database.Deadlined(dbCtx, werr)
			dbCancel()
			if werr != nil {
				return errors.Trace(werr)
			}
			stepRowsAffected, _ = res.RowsAffected()
			// diagnostics.FaultPersistLandedErr reports an error for a write that landed, as a lost acknowledgement
			// of a commit does, consumed per attempt.
			if stepRowsAffected > 0 && e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultPersistLandedErr, taskName)) {
				return errors.New("injected fault: " + diagnostics.FaultPersistLandedErr + " " + taskName)
			}
			return nil
		})
	})
	if landed, err := e.settlePersist(ctx, d, err, heldRunning); !landed {
		return true, err
	}
	if stepRowsAffected == 0 {
		return true, nil
	}
	d.markedComplete = true
	e.metricStateWriteBytes(ctx, "changes", len(d.changesJSON))

	// A step its claim covered that ran anyway - a revived caller, or the replay of a covered run, which finishes the
	// cancellation the run may have left outstanding: the task genuinely ran, so its changes stand (the write above
	// persisted them), but what it asked for next is not honored. The reason is the one the claim read with the cancel
	// bit. An errorRouted step is already on its way to its handler and needs nothing more.
	if d.covered && !d.errorRouted {
		// Test checkpoint: a breakpoint here freezes the worker with the step completed and still advancing,
		// before the write that routes it or the failure, so a test can lose the worker in between.
		e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointBeforeCancelRoute)
		if done, err := e.rerouteCancelled(ctx, d, d.row.rootCancelReason); done {
			return true, err
		}
	}
	debugLog := e.diags.Logger().Enabled(ctx, slog.LevelDebug)
	if d.row.replaying {
		// The task ran once, on the worker that recorded this completion, and dwarf_steps_executed counted it there.
		if debugLog {
			e.diags.Logger().DebugContext(ctx, "Task replayed", "task", taskName, "workflow", d.row.workflowURL)
		}
	} else if d.errorRouted {
		if debugLog {
			e.diags.Logger().DebugContext(ctx, "Task error routed", "task", taskName, "workflow", d.row.workflowURL)
		}
		e.metricStepExecuted(ctx, "error_routed", d.shard)
	} else {
		if debugLog {
			e.diags.Logger().DebugContext(ctx, "Task completed", "task", taskName, "workflow", d.row.workflowURL)
		}
		e.metricStepExecuted(ctx, workflow.StatusCompleted, d.shard)
	}
	return false, nil
}

// addOnErr adds routeErr to a completed step's changes as its onErr, keeping the task's own changes - it ran to its end,
// so they are a fact - and rebuilds what its successors are handed. It fails, changing nothing, on changes onErr pushes
// past the payload limit.
func (e *Engine) addOnErr(d *dispatch, routeErr error) error {
	changes := d.changes.Clone()
	if err := changes.Set("onErr", e.deliveredError(routeErr)); err != nil {
		return errors.Trace(err)
	}
	changesJSON, err := e.marshalPayload("changes of task '"+stripProto(d.row.taskName)+"'", changes)
	if err != nil {
		return err
	}
	base := d.state.Clone()
	if err := base.Apply(changes); err != nil {
		return errors.Trace(err)
	}
	d.changes, d.changesJSON, d.successorBase = changes, changesJSON, base
	return nil
}

// rerouteCancelled delivers the cancellation, with reason, to a step that completed covered: the task ran to its end,
// so its changes are a fact and stand, and what it asked for next is replaced by its onError handler, with onErr added
// to its changes; without a handler failStep flips it completed -> cancelled and escalates exactly as a failure does.
// The route is recorded with the changes and the mark (cancelling=1), so a replay routes to the handler too and the
// handler, its predecessor covered, does not inherit the cancellation. done means the dispatch ends here.
func (e *Engine) rerouteCancelled(ctx context.Context, d *dispatch, reason string) (done bool, err error) {
	taskName, db := d.row.taskName, d.db
	d.row.flowCancelReason = reason
	tr, ok := d.graph.ErrorTransition(taskName)
	if !ok {
		// failStep flips it completed -> cancelled, the same completed-to-terminal escape failOnPersistError uses, so
		// the recovery defer - which rewinds only a `completed` row - has nothing to rewind once it lands, and rewinds
		// it for a re-dispatch (where the claim preempts it) if it does not.
		return true, errors.Trace(e.failAndReturn(ctx, d, cancelmarker.New(reason)))
	}
	// Route to the handler exactly as a task error would, except that the task's own changes are kept - it ran to
	// completion, so they are a fact, not a half-written attempt - and onErr is added to them. The extra write puts
	// onErr into the step's persisted changes, so the step reads afterwards the way an error-routed step does; it runs
	// only on this rare path, so the completion write never carries a second copy of the changes.
	// onErr carries the caller's cancel reason, so it can push changes that passed the check above over the limit. The
	// step fails on the size, not as cancelled: a real error wins over a cancellation.
	if err := e.addOnErr(d, cancelmarker.New(reason)); err != nil {
		return true, errors.Trace(e.failAndReturn(ctx, d, err))
	}
	// The route is part of the step's recorded outcome, so it goes through persist like the completion write.
	err = e.persistYielding(ctx, d, func() error {
		return retryContention(ctx, func() error {
			// diagnostics.FaultRerouteWriteErr makes this write fail with a NON-contention error, consumed per
			// attempt: InjectN(1) is a blip persist absorbs in place, InjectN(large) a failure it classifies.
			if e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultRerouteWriteErr, taskName)) {
				return errors.New("injected fault: " + diagnostics.FaultRerouteWriteErr + " " + taskName)
			}
			// diagnostics.FaultRerouteStaleWrite makes it carry a stale lease generation, as a zombie's would.
			writeSeq := d.row.leaseSeq
			if e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultRerouteStaleWrite, taskName)) {
				writeSeq = d.row.leaseSeq - 1
			}
			dbCtx, dbCancel := d.sh.DeadlineShort(ctx)
			res, uerr := db.ExecContext(dbCtx,
				"UPDATE dwarf_steps SET changes=?, changes_bytes=?, advance_sleep_until=NOW_UTC(), advance_on_error=1, cancelling=1 WHERE step_id=? AND lease_seq=?",
				d.changesJSON, len(d.changesJSON), d.stepID, writeSeq,
			)
			uerr = database.Deadlined(dbCtx, uerr)
			dbCancel()
			if uerr != nil {
				return errors.Trace(uerr)
			}
			// A zero-row match is a peer's re-claim: abandon quietly, before the route is counted or built.
			// advance_on_error moves 0 -> 1 on every row it matches, so RowsAffected is honest on MySQL.
			if n, _ := res.RowsAffected(); n == 0 {
				return errLeaseFenced
			}
			return nil
		})
	})
	if landed, err := e.settlePersist(ctx, d, err, heldRerouting); !landed {
		return true, err
	}
	d.errorRouted = true
	d.errorTarget = tr.To
	d.sleep = 0
	return false, nil
}

// transition routes the completed step: a fan-out source straight to its own fan-in, a step with nowhere to go to
// the flow's completion, and everything else to its successors and cohort arrivals (advance).
func (e *Engine) transition(ctx context.Context, d *dispatch) error {
	taskName, lineageID, graph := d.row.taskName, d.row.lineageID, d.graph
	// Test checkpoint: a breakpoint here freezes the worker after the step is marked completed but before
	// whichever transaction transitions it - the transition transaction, fireFanInDirect, or the flow's
	// completion - so a test can terminate the flow in exactly the window the write-first terminal-status guard
	// exists to survive (the transition must become a no-op, inserting no successors into the terminated flow), or
	// take the step back from under a worker that has stalled there.
	e.diags.CheckpointBy(ctx, diagnostics.CheckpointBeforeTransitionTx, d.shard, d.stepID)

	// Evaluate transitions
	var nextTasks []nextStep
	if d.errorRouted {
		nextTasks = []nextStep{{taskName: d.errorTarget}}
	} else {
		var err error
		nextTasks, err = evaluateTransitions(graph, d.conditions, taskName, d.result, d.successorBase, e.maxFanOutWidth)
		if err != nil {
			return errors.Trace(e.failAndReturn(ctx, d, err))
		}
	}

	var realTasks []nextStep
	routedToEnd := false
	for _, t := range nextTasks {
		if t.taskName == workflow.End {
			routedToEnd = true
		}
		if t.taskName != "" && t.taskName != workflow.End {
			realTasks = append(realTasks, t)
		}
	}

	isFanOutSource := graph.IsFanOutSource(taskName)
	d.isPushTransition = isFanOutSource && !d.errorRouted && d.result.GotoRequested() == ""
	d.cohortSize = len(realTasks)

	// The remaining post-completion writes. Like the transition transaction, these run with the step already
	// `completed`, so a database error here would drive the recovery defer to rewind and replay the step - forever,
	// if the error is permanent. Same class, same treatment: retry the write in place, and classify it if it will not
	// land (see persistStep).

	// A fan-out source can route STRAIGHT to its own fan-in with no branches - its forEach array was empty, or
	// the task steered there directly (Goto/onError/a `when` or `switch` edge), e.g. "if the array to fan out on
	// is empty, Goto the fan-in". In every such case the source IS the spawn, and the fan-in converges
	// immediately on the source's own state, exactly as an empty cohort would (fireFanInDirect). The source's
	// lineage_id carries through, so a NESTED source's direct fan-in stays a member of its outer cohort. This
	// must be detected regardless of edge kind: a Goto/onError makes isPushTransition false and a `when`/`switch`
	// leaves cohortSize at 1, so the plain cohort path below would otherwise mis-attribute the fan-in arrival -
	// the trunk case fails the not-in-a-cohort guard, and a nested source bumps arrivals on its OUTER spawn and
	// silently drops the branch. The shape is legal, not rejected.
	//
	// routedToEnd is what keeps that convenience from swallowing a deliberate termination. An explicit route to
	// END and "no candidates at all" both leave cohortSize at 0, but only the second is the empty-cohort shape:
	// a task on a fan-out source that calls Goto(workflow.End) - "fan out over the array, or end the flow when there is
	// nothing to do" - has asked to terminate, and converging on the fan-in instead sends the flow back around
	// the loop that reaches the source again, writing a step per lap until something outside kills it.
	fanInOfSource := ""
	if isFanOutSource {
		fanInOfSource = d.fanIn.For(taskName)
	}
	if isFanOutSource && fanInOfSource != "" &&
		((d.cohortSize == 0 && !routedToEnd) || (d.cohortSize == 1 && realTasks[0].taskName == fanInOfSource)) {
		return e.persistStepYielding(ctx, d, heldAdvancing, func() error {
			return e.fireFanInDirect(ctx, d, fanInOfSource)
		})
	}
	if isFanOutSource && d.cohortSize == 0 {
		// Either a fan-out source that routed to END, or an empty forEach with NO fan-in to converge on
		// (fanInOfSource == ""). Only a TRUNK source (lineage_id == 0) may complete the flow; a fan-out source
		// that is itself a cohort MEMBER (a nested fan-out) would terminalize the flow while its outer siblings
		// are still running. (Unreachable for a validated graph - Validate requires a fan-out source to converge
		// on a SetFanIn task, and rejects a route to END that leaves the outer frame unpopped - so this is
		// defense in depth for a graph frozen before those checks.)
		if lineageID != 0 {
			reason := "has no fan-in task to converge on"
			if routedToEnd {
				reason = "routed to END without converging on its fan-in task"
			}
			return e.failAndReturn(ctx, d, errors.New("fan-out source '%s' is inside a cohort but %s", taskName, reason))
		}
		return e.persistStepYielding(ctx, d, heldAdvancing, func() error {
			return e.completeFlowSequential(ctx, d.shard, d.row.flowID, d.stepID, d.row.leaseSeq, d.row.createdHour, d.row.flowToken)
		})
	}

	if d.cohortSize == 0 {
		// No matching transition. Only a TRUNK step (lineage_id == 0) completes the flow. A cohort MEMBER
		// (lineage_id != 0) that matched no onward transition has dead-ended before reaching its fan-in -
		// whether the dead end came from a `when` guard that evaluated false or a `switch`/`goto` with no
		// live target. Completing the flow here would terminalize it while sibling branches are still running
		// and skip the fan-in entirely, silently dropping every downstream task and the siblings' work. Fail
		// the branch loudly instead: every branch of a fan-out must reach a fan-in task. This mirrors the
		// fan-in-from-outside-a-cohort guard below, and a fan-in step is always trunk (its lineage_id is its
		// spawn source's OWN lineage, 0 for a top-level cohort), so a legitimate `<fan-in> -> END` still
		// completes here.
		if lineageID != 0 {
			return e.failAndReturn(ctx, d,
				errors.New("task '%s' is inside a fan-out cohort but matched no onward transition; every branch must reach a fan-in task", taskName))
		}
		return e.persistStepYielding(ctx, d, heldAdvancing, func() error {
			return e.completeFlowSequential(ctx, d.shard, d.row.flowID, d.stepID, d.row.leaseSeq, d.row.createdHour, d.row.flowToken)
		})
	}

	d.cohortSpawnID = lineageID
	d.childLineageID = lineageID
	if d.isPushTransition {
		d.cohortSpawnID = d.stepID
		d.childLineageID = d.stepID
	}

	for _, next := range realTasks {
		if graph.IsFanIn(next.taskName) {
			d.fanInTaskName = next.taskName
			d.fanInArrivals++
		} else {
			d.normalNexts = append(d.normalNexts, next)
		}
	}

	// A fan-in arrival must have a cohort to arrive at. cohortSpawnID is the dispatched step's lineage_id,
	// which is 0 for any step OUTSIDE a fan-out cohort - so a trunk step routed into a fan-in task would
	// bump cohort_arrivals on step_id=0 (zero rows, no error) and then SELECT that step: sql.ErrNoRows,
	// which aborts the transition transaction. The recovery defer then rewinds the just-completed step to
	// pending, it is replayed, and it fails identically. An unbounded hot loop that hammers the database and never
	// advances the flow.
	//
	// A fan-out source routing to its OWN fan-in is legal and was already handled above (fireFanInDirect) -
	// it never reaches here. What remains is a step with no cohort of its own reaching a fan-in: a trunk
	// non-source step routed into a fan-in task (validateLineage rejects it, so a graph validated today
	// cannot produce it; the guard covers a graph frozen onto a flow BEFORE that check, replayed unvalidated
	// on every dispatch). Failing the step is the honest outcome - the flow terminates with a clear error
	// instead of hot-looping forever.
	if d.fanInArrivals > 0 && d.cohortSpawnID == 0 {
		return e.failAndReturn(ctx, d,
			errors.New("task '%s' is routed to fan-in task '%s' but is not part of a fan-out cohort", taskName, d.fanInTaskName))
	}

	// The successors' base state is the input with the step's changes applied (successorBase); a forEach branch
	// re-mints per element below. A field the step extended by an addition holds a value that is in no row - not
	// in this step's state, which predates the addition, nor its changes, which hold only what it gained - so it is
	// never ref'd at this step: it is a list of the rows holding its elements (folds), or stored inline.
	added := addedFields(d.changes)
	d.folds = appendFolds(d.state, d.changes, d.stepID)
	d.inlineFolded = withoutKeys(added, d.folds)
	// The successors record what their lineage wrote: a fan-out's branches start a lineage of their own, and a step
	// continuing this one's adds what it wrote.
	d.successorLineageJSON = emptyListJSON
	if !d.isPushTransition {
		var lerr error
		if d.successorLineageJSON, lerr = continuedLineage(d.row.lineageID, d.row.lineageChangesJSON, d.changes); lerr != nil {
			return errors.Trace(e.failAndReturn(ctx, d, lerr))
		}
		// The list grows with every field the branch writes, so it can outgrow the column though no step's
		// changes did.
		if err := e.checkPayload("lineage of task '"+stripProto(taskName)+"'", d.successorLineageJSON); err != nil {
			return errors.Trace(e.failAndReturn(ctx, d, err))
		}
	}
	// Mint state refs for the successors: a field big enough to be worth an anchor is omitted from their
	// `state` and recorded in `state_refs` instead, pointing at THIS step (which holds the bytes in its
	// `changes` if the task just wrote them, or in its `state` if it merely carried them). A field that
	// arrived here as a ref keeps that ref. The bar scales with the fan-out width - see staterefs' candidateFloor.
	//
	// The linear/static-fan-out successors all share this one snapshot, so it is minted once; a forEach
	// branch re-mints because its state carries the injected element (below).
	var err error
	d.linearStateJSON, d.linearRefsJSON, err = e.linkerFor(d.shard).Mint(d.successorBase, d.changes, d.inheritedRefs, d.stepID, len(d.normalNexts), d.inlineFolded, nil, d.folds)
	if err == nil {
		// Refs keep a carried field out of this column, but a reduced field's folded value, and fields over the
		// anchor cap, are stored inline - so a state can outgrow the column though no single step wrote that much.
		err = e.checkPayload("successor state of task '"+stripProto(taskName)+"'", d.linearStateJSON)
	}
	if err != nil {
		return errors.Trace(e.failAndReturn(ctx, d, err))
	}
	dropInput(d)
	return e.advance(ctx, d)
}

// advance commits the transition - the successors, the cohort arrival, a cohort resolving as a loss - in one
// retryable transaction (transitionTx), then rings the doorbell for the first successor.
func (e *Engine) advance(ctx context.Context, d *dispatch) error {
	// The transition (insert next steps, then advance or fail the flow) runs as one retryable
	// transaction. Under pessimistic locking it can deadlock with a concurrent worker, and a deadlocked
	// attempt MUST re-run rather than leave the just-completed step with no successor — which would wedge
	// the flow, since a completed step is not lease-recoverable. Transact rolls back and re-runs the
	// closure (re-reading the fan-in counts so the decision stays correct), and its Tx records any
	// statement error so a partial transition can never commit.
	// The step is already `completed` at this point, so a database error here is the OTHER half of the eternal
	// loop: the recovery defer rewinds it to pending and it is replayed, failing the same way. Retry the transaction in place
	// first (Transact re-runs its own closure, which re-derives every value it writes), and if it will not land,
	// classify it rather than spin - see persist / failOnPersistError.
	//
	// Serialize this cohort's arrivals through a per-peer stripe (e.cohortLocks) BEFORE the transition tx
	// opens - the point a losing sibling would otherwise take its connection and then queue on the spawn
	// row's write lock, tying that connection up until the holder commits. cohortSpawnID (the dispatched
	// step's lineage_id) is already in hand from the claim, so the key costs no read. It is released the
	// instant persist returns (below), NOT at function exit: a non-contention persist error runs
	// failOnPersistError -> failStep on this SAME stripe, and the stripe is not reentrant. The deferred
	// unlock is only the panic backstop; the normal release is the explicit one before the switch.
	var cohortMu *cohortStripe
	if d.fanInArrivals > 0 && d.cohortSpawnID != 0 {
		pureArrival := len(d.normalNexts) == 0 && !d.isPushTransition
		if pureArrival {
			// It inserts nothing, and the fan-in is folded from the members' rows, so none of its payload is read
			// again - and the wait below lasts as long as the arrivals ahead of it take to land.
			dropPayload(d)
		}
		stripe := &e.cohortLocks[cohortLockStripe(d.shard, d.cohortSpawnID)]
		if e.enterFanIn(stripe, d.shard, d.cohortSpawnID, d) {
			defer e.leaveFanIn(stripe, d.shard, d.cohortSpawnID, d)
		}
		// A PURE arrival that finds the stripe held joins the batch of arrivals queued for its cohort, which one
		// transaction lands together (arriveInBatch). It runs its own transaction below only when the batch hands it
		// back, or when the stripe was free - and then it already holds it.
		if pureArrival {
			outcome, holds := e.arriveInBatch(ctx, stripe, d)
			switch outcome {
			case arrivalLanded:
				return e.advanced(ctx, d)
			case arrivalFenced:
				return nil // the step was taken back while it waited; its new owner replays it
			case arrivalLapsed:
				return nil // its lease ran out while it waited; the orphan repair replays it
			}
			if holds {
				cohortMu = stripe
			}
		}
		if cohortMu == nil {
			// Park on the stripe holding NO turn. The stripe exists precisely so a losing sibling waits without
			// occupying a connection, and a turn is that occupancy one level up - holding one here would put a
			// whole cohort's losers into the turnstile, which is the queue the stripe was built to keep them
			// out of. Yielding restores the property the stripe is for.
			held := false
			yieldTurn(ctx, &d.pass, func() {
				held = e.lockCohortStripe(stripe, d)
			})
			if !held {
				return nil // its lease ran out while it waited; the orphan repair replays it
			}
			cohortMu = stripe
		}
		defer func() {
			if cohortMu != nil {
				cohortMu.unlock()
			}
		}()
	}
	err := e.persistYielding(ctx, d, func() error {
		// A fan-in arrival can resolve its cohort and fold every member, and a forEach spawn inserts a row a branch:
		// both grow with the fan-out's width, so they take the medium deadline. Any other transition is short.
		dbCtx, dbCancel := d.sh.DeadlineShort(ctx)
		if d.fanInArrivals > 0 || d.isPushTransition {
			dbCancel()
			dbCtx, dbCancel = d.sh.DeadlineMedium(ctx)
		}
		err := d.db.Transact(dbCtx, func(tx *sequel.Tx) error {
			return e.transitionTx(dbCtx, d, tx)
		})
		err = database.Deadlined(dbCtx, err)
		dbCancel()
		if err == nil && e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultAdvanceCommitLost, d.row.taskName)) {
			err = e.commitLostErr(ctx, diagnostics.FaultAdvanceCommitLost, d.row.taskName)
		}
		if errors.Is(err, errTransitionFlowTerminal) {
			d.txBytes = stateByteCount{} // nothing the transaction wrote survived the rollback
			return nil
		}
		return err
	})
	if cohortMu != nil {
		// Release before the post-commit switch: a non-contention error routes to failOnPersistError ->
		// failStep, which re-locks this same stripe, and the stripe is not reentrant. The arrival's DB work
		// is committed by here, so no sibling needs us to hold it any longer.
		cohortMu.unlock()
		cohortMu = nil
	}
	if landed, err := e.settlePersist(ctx, d, err, heldAdvancing); !landed {
		return err
	}
	return e.advanced(ctx, d)
}

// advanced is what follows a transition that committed: the byte metrics, a lost flow's post-commit tail, and the
// doorbell for the first successor.
func (e *Engine) advanced(ctx context.Context, d *dispatch) error {
	e.metricStateWriteBytes(ctx, "state", d.txBytes.stateWritten)
	e.metricStateWriteBytes(ctx, "state_refs", d.txBytes.refsWritten)
	e.metricStateReadBytes(ctx, "state", d.txBytes.stateRead)
	e.metricStateReadBytes(ctx, "changes", d.txBytes.changesRead)

	if d.loss.status != "" {
		e.endLostFlow(ctx, d.shard, d.row.flowID, d.row.createdHour, d.row.flowToken, d.row.flowPriority, d.loss)
		return nil
	}

	// The doorbell below offers the first successor to this replica, so whatever it refs at this step is served
	// from the cache on its dispatch rather than read back. Seeding from the linear mint usually covers a forEach
	// branch's array ref too (both mint at the same width); where a branch anchors what the linear mint inlined,
	// the branch's resolve simply misses.
	if d.firstStepID != 0 && !e.diags.Seams().IsFault(diagnostics.FaultSkipRefSeed) {
		e.linkerFor(d.shard).Seed(d.row.flowToken, d.stepID, d.successorBase, d.changes, d.linearRefsJSON)
	}

	// A sleeping successor is left to the piston: its not_before is in the future, so it is invisible to
	// selection until it comes due and then visible to the very next cycle.
	if d.sleep == 0 && (d.firstStepID != 0 || d.fanInStepID != 0) {
		// Priority is the flow's, just bound into the successor INSERTs; the sleep branch diverged above. The step
		// offered is the first ordinary successor if there is one, else the fan-in this arrival resolved.
		stepID, lineageID := d.firstStepID, d.childLineageID
		if stepID == 0 {
			stepID, lineageID = d.fanInStepID, d.fanInLineageID
		}
		e.enqueueStepDue(ctx, d.shard, stepID, lineageID, d.row.flowPriority)
	}
	return nil
}

// transitionTx is the transition's transaction: the flow-row grab, the successor INSERTs, the dispatched row's own
// fenced write and, for a fan-in arrival, the cohort bump and what it resolves (arriveAtCohort). Transact may run it
// more than once, so it starts from a clean slate each time.
func (e *Engine) transitionTx(ctx context.Context, d *dispatch, tx *sequel.Tx) error {
	d.firstStepID, d.fanInStepID = 0, 0
	d.fanInLineageID = 0
	d.loss = flowLoss{}
	d.txBytes = stateByteCount{}
	d.flowRowLocked = false
	taskName, graph := d.row.taskName, d.graph

	// diagnostics.FaultContention returns a retryable lock-contention error (consumed on the first attempt), so the
	// test proves Transact rolls back and re-runs the closure to a clean commit. diagnostics.FaultTransitionCommit
	// returns a non-retryable error, so the tx fails after the step was already marked completed and the
	// processStep recovery defer must reset it (completed->pending) and re-dispatch. Both are scoped to
	// the completing task and checked before the flow-row write, so a fired fault rolls back nothing.
	if err := d.firedFault; err != nil {
		d.firedFault = nil
		return err
	}
	if err := e.transitionFault(taskName); err != nil {
		return err
	}

	// A NON-FINAL cohort arrival is the one disposition that neither extends nor terminalizes the flow:
	// it inserts no successor, and its entire durable effect is the cohort_arrivals bump on the SPAWN step
	// below. Grabbing the flow row for it serializes EVERY sibling of a cohort on one row - measured at
	// fan-out width 64: 20 of 43 active backends queued on this exact statement, each holding a pool
	// connection - for a lock that guards nothing it writes. So the grab is DEFERRED to
	// the arrival that resolves the cohort, which is the only one that inserts a fan-in step or fails the
	// flow. failStep/propagateCohortFailure, the failure-side twin of this path, bumps the same counters
	// steps-first with no flow-row lock at all.
	//
	// Three properties hold with the grab deferred:
	//   - Write-first: the bump IS a write, so it is the transaction's first statement and the SQLite
	//     SHARED->EXCLUSIVE upgrade deadlock stays closed (the same argument that makes handleInterrupt
	//     legitimately steps-first).
	//   - The terminal-status guard sits in front of every write that can extend or terminalize the flow.
	//     A non-final arrival is not guarded by it: on a flow terminateSubtree already closed, the arrival is fenced
	//     instead, since the termination bumped its lease generation and the bump's own-row fence matches nothing - so
	//     it rolls back and abandons, and the closed flow's counters do not move. Pinned by
	//     TestTerminateVsNonFinalCohortArrival_Deterministic and TestTerminateVsLastCohortArrival_Deterministic.
	//   - Exactly-one-resolver comes from the spawn row's write lock, held across the bump and the re-read
	//     below within one transaction - never from the flow row.
	// isPushTransition is excluded because a fan-out SOURCE writes cohort_size to its own step row and
	// may carry successors, so it is not a pure arrival.
	pureArrival := d.fanInArrivals > 0 && len(d.normalNexts) == 0 && !d.isPushTransition

	// The transition's statements go out as statement batches - one round trip each where the driver
	// pipelines.
	batch := newTxBatch(ctx, tx)

	// A transition on a closed flow rolls back what was batched with the grab, which leaves it the same
	// clean no-op as a bail before any write.
	if !pureArrival {
		e.queueFlowGrab(ctx, d, batch, errTransitionFlowTerminal)
	}

	succ := e.successorsOf(d)
	for i, next := range d.normalNexts {
		// fan_out_ordinal identifies the BRANCH within a cohort so the fan-in folds order-sensitive
		// reducers (append/concat/union) in input-array order. A fan-out SOURCE stamps each new branch
		// with its spawn-loop position i. A step CONTINUING an existing branch (a single linear/goto
		// successor, i is always 0 here) must instead INHERIT its own ordinal, or every second-or-later
		// step of the branch lands in the ordinal-0 bucket and folds by completion order. A trunk step's
		// ordinal is 0 and irrelevant.
		successorOrdinal := i
		if !d.isPushTransition {
			successorOrdinal = d.row.fanOutOrdinal
		}
		stepStateJSON, stepRefsJSON := d.linearStateJSON, d.linearRefsJSON
		if next.itemKey != "" {
			// A forEach branch's state is the flow state plus its element and ordinal context. Do not strip
			// the source array from it to save N copies: that is a byte optimization for the one field the
			// engine happens to know the name of, while every other carried field pays the same cost; it
			// makes a branch's state a LIE - the branch cannot see the array its own element came from -
			// and it makes a failed fan-out's final_state come back missing the array (a completed
			// sibling's branch-local snapshot is the merge base there). The general mechanism that owns the
			// cost is state refs: the array is REF'd, so the branches share one copy of it and each still
			// sees it whole.
			perStepState := d.successorBase.Clone()
			_ = perStepState.Set(next.itemKey, next.item)
			_ = perStepState.Set(next.itemKey+"Index", next.cohortIndex)
			_ = perStepState.Set(next.itemKey+"Count", next.cohortCount)
			// The ordinal context is SYNTHESIZED per branch - its bytes are in no step row at all - so it
			// can never be ref'd; a ref to it would dangle. The element is one element of the source
			// array, so Mint may point it into whichever anchor holds the array. Everything else in the
			// branch's state comes from this step and re-mints exactly as the linear case.
			noRef := map[string]bool{next.itemKey + "Index": true, next.itemKey + "Count": true}
			for k := range d.inlineFolded {
				noRef[k] = true
			}
			item := &staterefs.Item{Key: next.itemKey, Source: next.forEachKey, Index: next.cohortIndex}
			var mintErr error
			stepStateJSON, stepRefsJSON, mintErr = e.linkerFor(d.shard).Mint(perStepState, d.changes, d.inheritedRefs, d.stepID, len(d.normalNexts), noRef, item, d.folds)
			if mintErr != nil {
				return errors.Trace(mintErr)
			}
			if err := e.checkPayload("successor state of task '"+stripProto(taskName)+"'", stepStateJSON); err != nil {
				return err
			}
		}
		// A wide fan-out is sent a batch at a time, so it never holds every branch's state at once.
		err := succ.add(batch, &d.firstStepID, successorRow{
			taskName: next.taskName, taskURL: dispatchURLOf(graph, next.taskName),
			stateJSON: stepStateJSON, refsJSON: stepRefsJSON, ordinal: successorOrdinal,
			lineageJSON: d.successorLineageJSON,
		})
		if err != nil {
			return err
		}
		d.txBytes.stateWritten += len(stepStateJSON)
		d.txBytes.refsWritten += len(stepRefsJSON)
	}
	succ.queue(batch, &d.firstStepID)

	// The own-row write takes the new step's id. successor_id is the FIRST successor, which History's step
	// navigation follows, and PostgreSQL's currval names the last id a multi-row INSERT drew, so only a lone
	// successor can be named in SQL.
	successor, successorArgs := "", []any(nil)
	switch {
	case len(d.normalNexts) == 1:
		var err error
		successor, successorArgs, err = batch.insertedID(lastStepIDSQL, func() any { return d.firstStepID })
		if err != nil {
			return err
		}
	case len(d.normalNexts) > 1:
		if err := batch.flush(); err != nil {
			return err
		}
		successor, successorArgs = "?", []any{d.firstStepID}
	}

	// The dispatched row's own write - its successor link, its cohort size, and the advancing clear - is ONE
	// statement fenced on this dispatch's lease generation. The fence is what makes the orphan sweep's rewind
	// safe: the rewind bumps lease_seq, so a worker that was merely slow (not dead) rolls this transaction
	// back here instead of committing a second set of successors next to the re-dispatch's. Requiring
	// advancing=1 fences one more case: persist re-running this transaction after a COMMIT that landed but
	// reported an error finds the flag already cleared, and abandons rather than advancing the flow twice. A
	// fan-in arrival clears the flag in its cohort bump below instead, so every transaction that commits while
	// the flow stays open clears it.
	if len(d.normalNexts) > 0 || d.isPushTransition {
		set, args := "", append([]any{}, successorArgs...)
		if successor != "" {
			set += "successor_id=" + successor + ", "
		}
		if d.isPushTransition {
			set += "cohort_size=?, "
			args = append(args, d.cohortSize)
		}
		args = append(args, d.stepID, d.row.leaseSeq)
		batch.queue(func(res *sequel.BatchResults) error {
			fence, err := res.Exec()
			if err != nil {
				return errors.Trace(err)
			}
			if n, _ := fence.RowsAffected(); n == 0 {
				return errLeaseFenced
			}
			if d.isPushTransition {
				e.diags.Logger().DebugContext(ctx, "Fan-out cohort spawned", "flow", keys.CorrelationID(d.shard, d.row.createdHour, d.row.flowID), "spawnStep", d.stepID, "task", taskName, "cohortSize", d.cohortSize)
			}
			return nil
		}, "UPDATE dwarf_steps SET "+set+"advancing=0 WHERE step_id=? AND lease_seq=? AND advancing=1", args...)
	}
	if d.fanInArrivals > 0 {
		if err := e.arriveAtCohort(ctx, d, tx, batch, &succ, pureArrival); err != nil {
			return err
		}
	}

	// The flow row is not written here: its stopped_step_id records only the step a flow STOPPED at, written by the
	// terminal and interrupt writes. A per-step advance is a row version on the flow's hottest row every step.
	return batch.flush()
}

// successorsOf is the successor batch a dispatch's transition inserts into: its rows' shared columns, from the
// dispatched step and its flow.
func (e *Engine) successorsOf(d *dispatch) successorBatch {
	return successorBatch{
		flowID: d.row.flowID, flowHour: d.row.createdHour, stepDepth: d.row.stepDepth + 1, timeBudgetMs: d.row.flowTimeBudgetMs, lineageID: d.childLineageID,
		predecessorID: d.stepID, sleepMs: d.sleep.Milliseconds(), parked: parkFor(d.sleep.Milliseconds()), priority: d.row.flowPriority, fairnessKey: d.row.flowFairnessKey,
		fairnessWeight: d.row.flowFairnessWeight, engineID: e.engineID,
		maxBytes: successorBatchBytes(d.db.DriverName(), e.maxPayloadBytes), maxChunk: successorBatchRows(d.db.DriverName()),
		arrays: d.db.DriverName() == "pgx",
	}
}

// commitLostErr is the error a lost-commit-acknowledgement fault reports for a transaction that committed: a lost
// connection, as a COMMIT whose reply never arrived reports. It first passes CheckpointCommitLost for the fault, where
// a test holds the operation between the commit and its retry. Called only once the fault fired, so only in a test.
func (e *Engine) commitLostErr(ctx context.Context, fault, target string) error {
	e.diags.Seams().Checkpoint(ctx, diagnostics.Join(diagnostics.CheckpointCommitLost, fault))
	return errors.Join(errors.New("injected fault: "+fault+" "+target), driver.ErrBadConn)
}

// transitionFault consults the transition's two test seams for a task, consuming whichever fires. Free in production.
func (e *Engine) transitionFault(taskName string) error {
	if !e.diags.Seams().Enabled() {
		return nil
	}
	if e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultContention, taskName)) {
		return errors.New("database is locked (injected fault: " + diagnostics.FaultContention + " " + taskName + ")")
	}
	if e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultTransitionCommit, taskName)) {
		return errors.New("injected fault: " + diagnostics.FaultTransitionCommit + " " + taskName)
	}
	return nil
}

// queueFlowGrab queues the transition's write-first grab of the flow row's lock, before any step is written (except
// the deferred grab of a cohort arrival), guarded on non-terminal status, so a transition racing a close -
// terminateSubtree, failStep - inserts nothing into a closed flow. Under a terminate mark the flow is open, and the
// transition goes through: its successors are preempted at their claims. It is batched with what follows it, so its guard is read only after
// those statements ran: a closed flow matches no row, and its reader returns bail and leaves d.flowRowLocked false.
func (e *Engine) queueFlowGrab(ctx context.Context, d *dispatch, batch *txBatch, bail error) {
	if e.diags.Seams().Enabled() { // counting checkpoint; Enabled gates the assembled name in production
		e.diags.Seams().Checkpoint(ctx, diagnostics.Join(diagnostics.CheckpointFlowRowWrite, strconv.Itoa(d.row.flowID)))
	}
	driver := batch.tx.DriverName() // the reader captures the name, not the batch, which then stays on the stack
	batch.queue(func(res *sequel.BatchResults) error {
		n, err := lockedFlowRows(driver, res)
		if err != nil {
			return err
		}
		if n == 0 {
			return bail
		}
		d.flowRowLocked = true
		return nil
	}, lockFlowRowsSQL(driver, liveFlowWhere), d.row.flowID)
}

// arriveAtCohort bumps the cohort's arrivals and, when this arrival resolves it, inserts the fan-in step or fails the
// flow. The bump runs alone, on no open batch: whether the cohort resolved is decided from it.
func (e *Engine) arriveAtCohort(ctx context.Context, d *dispatch, tx *sequel.Tx, batch *txBatch, succ *successorBatch, pureArrival bool) error {
	if err := batch.flush(); err != nil {
		return err
	}
	// Bump the cohort counter and read the post-bump values in ONE round-trip where the driver
	// supports it (the same RETURNING/OUTPUT split as the claim CAS).
	//
	// This is a CONTENTION fix, not merely a round-trip saving. The bump takes the spawn row's
	// write lock and holds it until COMMIT, so every sibling of a cohort queues on it - and the
	// queue drains at the rate of the LOCK HOLD, i.e. the work still outstanding after the bump
	// returns. Dropping this read from the hold shortens it by roughly a third, and each sibling
	// waiting behind the lock is paid that saving. Measured on PostgreSQL at fan-out width 64:
	// the cohort-row statement went 10.1ms -> 6.7ms and the whole arrival transaction 11.3ms ->
	// 7.9ms, for +7-13% fan-out throughput and a halved p99 on the statement.
	//
	// The two forms are equivalent: RETURNING/OUTPUT INSERTED yields the row AS UPDATED, which is
	// exactly what the follow-up SELECT read inside this transaction. cohort_size/cohort_failures/
	// lineage_id are untouched by this statement, and cohort_arrivals is read post-increment either
	// way. A missing spawn row yields sql.ErrNoRows, preserving the existing error path (the
	// trunk-step-into-a-fan-in case, guarded in transition).
	//
	// The same statement clears this step's own advancing flag, fenced on its lease generation, so a
	// pure arrival - which writes nothing else to its own row - still clears it without a round trip.
	var c cohortCounts
	var err error
	c.arrivals, c.size, c.failures, c.cancellations, c.spawnLineageID, err = bumpCohortArrivals(ctx, tx, d.cohortSpawnID, d.fanInArrivals, d.stepID, d.row.leaseSeq)
	if err != nil {
		return errors.Trace(err)
	}
	return e.resolveCohort(ctx, d, tx, batch, succ, pureArrival, c)
}

// cohortCounts is a cohort spawn's counters as an arrival's bump left them.
type cohortCounts struct {
	arrivals, size, failures, cancellations, spawnLineageID int
}

// resolveCohort runs what an arrival that resolves its cohort does - inserts the fan-in step, or fails the flow - and
// nothing for one that does not. c is the spawn's counters after the bump, in the same transaction.
func (e *Engine) resolveCohort(ctx context.Context, d *dispatch, tx *sequel.Tx, batch *txBatch, succ *successorBatch, pureArrival bool, c cohortCounts) error {
	failures, cancellations, spawnLineageID := c.failures, c.cancellations, c.spawnLineageID
	fullyResolved := c.size > 0 && c.arrivals >= c.size
	if !fullyResolved {
		return nil
	}
	// The cohort resolves here, so this arrival is about to extend (fan-in step) or terminalize
	// (cohort failure) the flow - exactly the writes the terminal guard protects - so a deferred grab is
	// taken now, before either. A zero-row match means the flow closed first: bail as a clean no-op, which still
	// commits the bump (arrivals then equals size, never exceeds it). terminateSubtree never reaches it, as it fences
	// the arrival before the bump; the bail covers any other close. A graceful Cancel that landed while this step sat
	// between its completion write and here leaves it as its own, and reaches the flow through the fan-in, covered at
	// its claim (below). Pinned by TestCancelVsLastCohortArrival_Deterministic.
	//
	// The cohort's reads go out in the same batch as the grab. They are reads, so a bail that commits the
	// bump commits nothing else.
	var cohort cohortRead
	if pureArrival {
		e.queueFlowGrab(ctx, d, batch, nil)
	}
	// A child's arrival whose claim read no cancel bit reads its root's bits and cutoff, for the fan-in's coverage
	// (below), by a plain read batched with the cohort's, as completeFlow reads a child's root.
	readRoot := failures == 0 && !d.sawCancel && d.row.flowDepth > 0
	var rootStops, rootCutoff int
	if failures == 0 {
		queueCohortRead(batch, d.row.flowID, d.cohortSpawnID, &cohort)
		if readRoot {
			batch.queue(func(res *sequel.BatchResults) error {
				err := res.QueryRow().Scan(&rootStops, &rootCutoff)
				if err == sql.ErrNoRows {
					return nil // no root: no Cancel
				}
				return errors.Trace(err)
			}, "SELECT r.parked, r.cancel_watermark FROM dwarf_flows f JOIN dwarf_flows r ON r.flow_id=f.root_flow_id WHERE f.flow_id=?", d.row.flowID)
		}
	}
	if err := batch.flush(); err != nil {
		return err
	}
	if !d.flowRowLocked {
		return nil
	}
	if failures == 0 {
		// A fan-in whose cohort was open at the Cancel is decided over every exit, not from the arrival that resolved
		// it, its recorded predecessor: it is born covered when an exit existed at the Cancel and ran uncovered, so it
		// runs only if every branch reached it through a handler of the Cancel or a step after one. Decided from the
		// inheritance alone, the outcome would turn on which branch arrived last. The bits and cutoff are the ones this
		// arrival's claim read with the cancel bit. A root-flow arrival claimed before the bit is at or under the
		// cutoff - every root-flow insert and the Cancel hold the root's lock - and ran uncovered, so the fan-in
		// inherits from it at its claim, and needs no mark. A child's can be above it, inserted between the read of the
		// cutoff and the Cancel's commit and claimed before the bit: its root is read now (above). Under the terminate
		// bit the fan-in is preempted terminated whatever it carries.
		stops, cutoff := 0, 0
		switch {
		case d.sawCancel:
			stops, cutoff = d.row.rootStops, d.row.rootCutoff
		case readRoot:
			stops, cutoff = rootStops, rootCutoff
		}
		if stops&(stopCancel|stopTerminate) != stopCancel {
			cutoff = 0
		}
		row, depth, covered, fanInBytes, err := e.fanInRow(ctx, tx, d.shard, d.row.flowToken, d.row.stepDepth+1, d.cohortSpawnID, &cohort, d.fanInTaskName, d.graph, cutoff)
		if err != nil {
			return errors.Trace(err)
		}
		d.txBytes.add(fanInBytes)
		fanIn := *succ
		fanIn.stepDepth, fanIn.lineageID, fanIn.rows = depth, spawnLineageID, []successorRow{row}
		d.fanInLineageID = spawnLineageID
		fanIn.queue(batch, &d.fanInStepID)
		// The spawn supplies the successor for every flagged branch exit.
		fanInID, fanInArgs, err := batch.insertedID(lastStepIDSQL, func() any { return d.fanInStepID })
		if err != nil {
			return err
		}
		batch.queue(execOnly, "UPDATE dwarf_steps SET fan_in_step_id="+fanInID+" WHERE step_id=?",
			append(append([]any{}, fanInArgs...), d.cohortSpawnID)...)
		if covered {
			// The mark is written in the insert's transaction, before any claim can see the row. PostgreSQL compares
			// with currval as a scalar subquery, so the step is found by its primary key.
			where := "step_id=" + fanInID
			if batch.tx.DriverName() == "pgx" {
				where = "step_id=(SELECT " + fanInID + ")"
			}
			batch.queue(execOnly, "UPDATE dwarf_steps SET cancelling=1 WHERE "+where, fanInArgs...)
		}
		return nil
	}
	// The cohort resolves as a loss, and is a cancellation only if every failure in it was one.
	failFlow := spawnLineageID == 0
	flowCancelled := cancellations == failures
	if !failFlow {
		var pcfErr error
		failFlow, flowCancelled, pcfErr = e.propagateCohortFailure(ctx, tx, spawnLineageID, flowCancelled)
		if pcfErr != nil {
			return errors.Trace(pcfErr)
		}
	}
	if failFlow {
		// The cohort fully resolved here (this branch completed last), so every sibling has
		// settled - nothing is stranded.
		var parentStepID int
		if rerr := tx.QueryRowContext(ctx, "SELECT surgraph_step_id FROM dwarf_flows WHERE flow_id=?", d.row.flowID).Scan(&parentStepID); rerr != nil {
			return errors.Trace(rerr)
		}
		var lerr error
		d.loss, lerr = e.failFlowTx(ctx, tx, d.shard, d.row.flowID, d.row.createdHour, d.row.flowToken, flowCancelled, nil, parentStepID, 0)
		if lerr != nil {
			return errors.Trace(lerr)
		}
	}
	return nil
}
