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
	"maps"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/internal/staterefs"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// bumpCohortArrivals adds n arrivals to the cohort spawned by spawnID and returns the spawn row's counters as
// updated. The same statement records a branch exit and clears the arriving step's advancing flag, fenced on
// leaseSeq and on the flag still being set. A fenced arrival returns errLeaseFenced and the caller rolls back
// the bump. A missing spawn row returns sql.ErrNoRows.
//
// One statement covers two rows rather than adding a second one for the arriving step, because the bump holds
// the spawn row's lock until commit and every sibling of the cohort queues on it. The arriving row is its own
// worker's and uncontended, and it always sorts after its spawn (a later insert, a larger step_id), so the lock
// order is the one every other writer takes. A fan-out source arriving at its own fan-in is its own spawn
// (spawnID == stepID): the one row takes both writes, and the source's own fenced write has already run.
func bumpCohortArrivals(ctx context.Context, tx *sequel.Tx, spawnID, n, stepID, leaseSeq int) (arrivals, size, failures, cancellations, spawnLineageID int, err error) {
	const set = "SET cohort_arrivals = cohort_arrivals + CASE WHEN step_id=? THEN ? ELSE 0 END," +
		" advancing = CASE WHEN step_id=? THEN 0 ELSE advancing END," +
		" branch_exit = CASE WHEN step_id=? AND step_id<>? THEN 1 ELSE branch_exit END"
	const where = " SEEK_FROM(dwarf_steps, 1(step_id)) WHERE step_id IN (?, ?) AND (step_id=? OR (lease_seq=? AND advancing=1))"
	const cols = "step_id, cohort_arrivals, cohort_size, cohort_failures, cohort_cancellations, lineage_id"
	args := []any{spawnID, n, stepID, stepID, spawnID, spawnID, stepID, spawnID, leaseSeq}
	var rows *sequel.Rows
	switch tx.DriverName() {
	case "pgx", "sqlite":
		rows, err = tx.QueryContext(ctx, "UPDATE dwarf_steps "+set+where+" RETURNING "+cols, args...)
	case "mssql":
		rows, err = tx.QueryContext(ctx, "UPDATE dwarf_steps "+set+
			" OUTPUT INSERTED.step_id, INSERTED.cohort_arrivals, INSERTED.cohort_size, INSERTED.cohort_failures, INSERTED.cohort_cancellations, INSERTED.lineage_id"+
			where, args...)
	default:
		// MySQL lacks RETURNING, so the bump and the read are two statements, serial on the transaction's one
		// connection. The fence is RowsAffected, which is honest here although MySQL counts CHANGED rows: every
		// row this statement matches changes - the spawn's arrivals rise by n (always at least one) and the arriving
		// step's flag goes 1 -> 0, the fence requiring it set. The read then needs only the spawn row, which this
		// transaction just wrote, so it sees the bump whatever snapshot the transaction holds.
		res, xerr := tx.ExecContext(ctx, "UPDATE dwarf_steps "+set+where, args...)
		if xerr != nil {
			return 0, 0, 0, 0, 0, errors.Trace(xerr)
		}
		want := int64(2)
		if spawnID == stepID {
			want = 1
		}
		changed, _ := res.RowsAffected()
		if xerr := tx.QueryRowContext(ctx,
			"SELECT cohort_arrivals, cohort_size, cohort_failures, cohort_cancellations, lineage_id FROM dwarf_steps WHERE step_id=?", spawnID,
		).Scan(&arrivals, &size, &failures, &cancellations, &spawnLineageID); xerr != nil {
			return 0, 0, 0, 0, 0, errors.Trace(xerr) // sql.ErrNoRows for a missing spawn, as from the other dialects
		}
		if changed < want {
			return 0, 0, 0, 0, 0, errLeaseFenced
		}
		return arrivals, size, failures, cancellations, spawnLineageID, nil
	}
	if err != nil {
		return 0, 0, 0, 0, 0, errors.Trace(err)
	}
	defer rows.Close()
	spawnSeen, stepSeen := false, false
	for rows.Next() {
		var id, a, s, f, c, l int
		if err := rows.Scan(&id, &a, &s, &f, &c, &l); err != nil {
			return 0, 0, 0, 0, 0, errors.Trace(err)
		}
		if id == spawnID {
			spawnSeen = true
			arrivals, size, failures, cancellations, spawnLineageID = a, s, f, c, l
		}
		if id == stepID {
			stepSeen = true
		}
	}
	if err := rows.Err(); err != nil {
		return 0, 0, 0, 0, 0, errors.Trace(err)
	}
	if !spawnSeen {
		return 0, 0, 0, 0, 0, sql.ErrNoRows
	}
	if !stepSeen {
		return 0, 0, 0, 0, 0, errLeaseFenced
	}
	return arrivals, size, failures, cancellations, spawnLineageID, nil
}

// fireFanInDirect creates the fan-in step immediately for a fan-out source that converges with no branches:
// an empty forEach, or a goto/onError/when/switch route straight to the source's own fan-in. The source is the
// spawn, so the fan-in runs on the source's own state and changes.
func (e *Engine) fireFanInDirect(ctx context.Context, d *dispatch, fanInTarget string) error {
	shardNum, db, flowID, flowHour, flowToken := d.shard, d.db, d.row.flowID, d.row.createdHour, d.row.flowToken
	stepID, leaseSeq, stepDepth, lineageID, fanOutOrdinal := d.stepID, d.row.leaseSeq, d.row.stepDepth, d.row.lineageID, d.row.fanOutOrdinal
	workflowURL, graph, sleepDur := d.row.workflowURL, d.graph, d.sleep
	priority, fairnessKey, fairnessWeight, timeBudgetMs := d.row.flowPriority, d.row.flowFairnessKey, d.row.flowFairnessWeight, d.row.flowTimeBudgetMs
	fanInURL := dispatchURLOf(graph, fanInTarget)
	var fanInStepID int64
	var txBytes stateByteCount
	// Medium: a reduced field carried by a list ref resolves every anchor of the list.
	dbCtx, dbCancel := d.sh.DeadlineMedium(ctx)
	err := db.Transact(dbCtx, func(tx *sequel.Tx) error {
		fanInStepID = 0
		txBytes = stateByteCount{}
		// Write-first, guarded on non-terminal status - the same lock-grab the transition tx uses. If a
		// concurrent close (failStep, terminateSubtree) terminalized this flow, the guard yields zero rows and this becomes a
		// clean no-op; without it we would insert a pending fan-in step and link the spawn to it on a terminal
		// flow (orphan work reaped only later by the claim-time terminal-flow guard).
		locked, flowErr := lockFlowRows(dbCtx, tx, liveFlowWhere, flowID)
		if flowErr != nil {
			return flowErr
		}
		if locked == 0 {
			return nil
		}

		var ourStateJSON, ourChangesJSON, ourRefsJSON []byte
		if rerr := tx.QueryRowContext(dbCtx, "SELECT state, changes, state_refs FROM dwarf_steps WHERE step_id=?", stepID).Scan(&ourStateJSON, &ourChangesJSON, &ourRefsJSON); rerr != nil {
			return errors.Trace(rerr)
		}
		txBytes.stateRead = len(ourStateJSON)
		txBytes.changesRead = len(ourChangesJSON)
		ourState, serr := workflow.NewState(ourStateJSON)
		if serr != nil {
			return errors.Trace(&permanentError{serr})
		}
		ourChanges, cerr := changesOf(ourChangesJSON)
		if cerr != nil {
			return errors.Trace(cerr)
		}
		ourRefs, rerr := staterefs.Parse(ourRefsJSON)
		if rerr != nil {
			return errors.Trace(&permanentError{rerr})
		}
		// With no branches there is nothing to fold: the fan-in's state is this step's changes applied to its
		// state, exactly as fanInRow builds its base and as a linear transition does. So it mints as a linear
		// successor would, carried refs and all - except that a field the step extended by an addition needs its
		// base, which may be carried by a ref, and its value is in no row, so it is a list or inline.
		added := addedFields(ourChanges)
		if len(added) > 0 && len(ourRefs) > 0 {
			if _, err := e.resolveStateRefs(dbCtx, tx, shardNum, flowToken, ourState, ourRefs, added, workflowURL); err != nil {
				return errors.Trace(err)
			}
		}
		mergedState := ourState.Clone()
		if err := mergedState.Apply(ourChanges); err != nil {
			return errors.Trace(&permanentError{err})
		}
		// The fan-in continues this step's lineage, so inside a branch it records what the branch wrote, this step's
		// changes included.
		lineageJSON, lerr := continuedLineage(lineageID, d.row.lineageChangesJSON, ourChanges)
		if lerr != nil {
			return errors.Trace(lerr)
		}
		if err := e.checkPayload("lineage of task '"+stripProto(fanInTarget)+"'", lineageJSON); err != nil {
			return err
		}
		folds := appendFolds(ourState, ourChanges, stepID)
		mergedJSON, refsJSON, merr := e.linkerFor(shardNum).Mint(mergedState, ourChanges, ourRefs, stepID, staterefs.Linear, withoutKeys(added, folds), nil, folds)
		if merr != nil {
			return errors.Trace(merr)
		}
		if err := e.checkPayload("fan-in state of task '"+stripProto(fanInTarget)+"'", mergedJSON); err != nil {
			return err
		}
		txBytes.stateWritten = len(mergedJSON)
		txBytes.refsWritten = len(refsJSON)

		nextStepDepth := stepDepth + 1
		sleepMs := sleepDur.Milliseconds()
		var err error
		fanInStepID, err = tx.InsertReturnID(dbCtx, "step_id", successorInsertSQL,
			flowID, nextStepDepth, keys.RandomIdentifier(16), fanInTarget, fanInURL, mergedJSON, len(mergedJSON), refsJSON, lineageJSON, workflow.StatusPending, parkedNone, timeBudgetMs, lineageID, fanOutOrdinal, stepID, sleepMs, priority, fairnessKey, fairnessWeight, e.engineID, flowHour,
		)
		if err != nil {
			return errors.Trace(err)
		}
		// The dispatched row's own write - its successor link, its (empty) cohort size and the advancing clear - is
		// ONE statement fenced exactly as in the transition transaction, and like it, it follows the INSERT: a
		// fenced attempt returns errLeaseFenced and the rollback takes the INSERT with it.
		stepRes, stepErr := tx.ExecContext(dbCtx, "UPDATE dwarf_steps SET successor_id=?, cohort_size=0, advancing=0 WHERE step_id=? AND lease_seq=? AND advancing=1", int(fanInStepID), stepID, leaseSeq)
		if stepErr != nil {
			return errors.Trace(stepErr)
		}
		if n, _ := stepRes.RowsAffected(); n == 0 {
			return errLeaseFenced
		}
		return nil
	})
	err = database.Deadlined(dbCtx, err)
	dbCancel()
	if err == nil && e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultFanInDirectCommitLost, d.row.taskName)) {
		err = e.commitLostErr(ctx, diagnostics.FaultFanInDirectCommitLost, d.row.taskName)
	}
	if err != nil {
		return errors.Trace(err)
	}
	if fanInStepID == 0 {
		// The terminal-status guard bailed - the flow was terminated/failed/cancelled concurrently, no fan-in
		// step was inserted, nothing to dispatch.
		return nil
	}
	e.metricStateWriteBytes(ctx, workflowURL, "state", txBytes.stateWritten)
	e.metricStateWriteBytes(ctx, workflowURL, "state_refs", txBytes.refsWritten)
	e.metricStateReadBytes(ctx, workflowURL, "state", txBytes.stateRead)
	e.metricStateReadBytes(ctx, workflowURL, "changes", txBytes.changesRead)

	// A sleeping fan-in step is left to the piston; see the sibling site above.
	if sleepDur == 0 {
		// Priority was just bound into the fan-in INSERT; the sleep branch diverged above.
		e.enqueueStepDue(ctx, shardNum, int(fanInStepID), lineageID, priority)
	}
	return nil
}

// stateByteCount accumulates state/changes payload bytes moved by a transaction, emitted to the
// dwarf_state_*_bytes counters by the caller only after the transaction commits (a contention retry
// re-runs the closure, so inline emission would double-count).
type stateByteCount struct {
	stateWritten int // "state" column: snapshots written (successor, fan-in inserts)
	refsWritten  int // "state_refs" column: refs written beside those snapshots, lists included
	stateRead    int // "state" column: snapshots read (fan-in spawn/own state)
	changesRead  int // "changes" column: deltas read (fan-in spawn + cohort members)
}

// add adds o's counts to c.
func (c *stateByteCount) add(o stateByteCount) {
	c.stateWritten += o.stateWritten
	c.refsWritten += o.refsWritten
	c.stateRead += o.stateRead
	c.changesRead += o.changesRead
}

// cohortRead is what a resolving arrival reads of its cohort: the spawn step's row and the last step of every
// branch, flagged at its arrival (branch_exit).
type cohortRead struct {
	spawnTaskName      string
	spawnStateJSON     []byte
	spawnChangesJSON   []byte
	spawnRefsJSON      []byte
	spawnLineageJSON   []byte
	spawnFanOutOrdinal int
	spawnLineageID     int
	exits              []exitRow
	changesRead        int // bytes of the exits' changes columns
	stateRead          int // bytes of the exits' state columns
}

// queueCohortRead queues the reads of a resolving arrival's cohort into c: the spawn, and each branch's last step in
// fan-out order. A branch's every field is in its last step's state and changes, so no other member is read.
func queueCohortRead(b *txBatch, flowID, cohortSpawnID int, c *cohortRead) {
	b.queue(func(res *sequel.BatchResults) error {
		err := res.QueryRow().Scan(&c.spawnStateJSON, &c.spawnChangesJSON, &c.spawnRefsJSON, &c.spawnLineageJSON, &c.spawnTaskName, &c.spawnFanOutOrdinal, &c.spawnLineageID)
		return errors.Trace(err)
	}, "SELECT state, changes, state_refs, lineage_changes, task_name, fan_out_ordinal, lineage_id FROM dwarf_steps WHERE step_id=?", cohortSpawnID)
	b.queue(func(res *sequel.BatchResults) error {
		rows, err := res.Query()
		if err != nil {
			return errors.Trace(err)
		}
		for rows.Next() {
			var r exitRow
			if err := r.scan(rows); err != nil {
				return errors.Trace(err)
			}
			state, changes := r.payloadBytes()
			c.stateRead += state
			c.changesRead += changes
			c.exits = append(c.exits, r)
		}
		return errors.Trace(rows.Err())
	}, "SELECT "+exitCols+" FROM dwarf_steps WHERE flow_id=? AND lineage_id=? AND branch_exit=1 ORDER BY fan_out_ordinal, step_id", flowID, cohortSpawnID)
}

// fanInRow folds a resolved cohort, as read by queueCohortRead, into its fan-in step's row. It returns the row,
// the fan-in's step_depth, whether Cancel covers the fan-in, and the state bytes it moved. The caller emits
// those byte counts after committing.
//
// cutoff is the cutoff of the Cancel the cohort resolves under, or 0. covered reports that an exit existed at the Cancel
// and ran uncovered - at or under the cutoff, unmarked - so the fan-in is born covered.
func (e *Engine) fanInRow(ctx context.Context, tx sequel.Executor, shardNum int, flowToken string, nextStepDepth, cohortSpawnID int, c *cohortRead, fanInTaskName string, graph *workflow.Graph, workflowURL string, cutoff int) (row successorRow, depth int, covered bool, bytes stateByteCount, err error) {
	bytes = stateByteCount{stateRead: len(c.spawnStateJSON) + c.stateRead, changesRead: len(c.spawnChangesJSON) + c.changesRead}
	spawnState, err := workflow.NewState(c.spawnStateJSON)
	if err != nil {
		return row, 0, false, bytes, errors.Trace(&permanentError{err})
	}
	spawnChanges, err := changesOf(c.spawnChangesJSON)
	if err != nil {
		return successorRow{}, 0, false, stateByteCount{}, errors.Trace(err)
	}
	spawnRefs, err := staterefs.Parse(c.spawnRefsJSON)
	if err != nil {
		return successorRow{}, 0, false, stateByteCount{}, errors.Trace(&permanentError{err})
	}
	spawnLineage, err := lineageNames(c.spawnLineageJSON)
	if err != nil {
		return successorRow{}, 0, false, stateByteCount{}, errors.Trace(err)
	}
	reducers := graph.Reducers()
	excluded := forEachNames(graph, c.spawnTaskName)

	// What each branch hands the fan-in, from its last step alone: the fields its lineage wrote before that step
	// and the fields the step wrote, as the step's changes applied to its state leave them. Each row is let go as
	// it is decoded; the refs every branch's fold reads are resolved together.
	views := make([]*exitView, 0, len(c.exits))
	maxExitDepth := 0
	for i := range c.exits {
		x := &c.exits[i]
		maxExitDepth = max(maxExitDepth, x.depth)
		covered = covered || cutoff > 0 && x.status == workflow.StatusCompleted && x.stepID <= cutoff && !x.cancelling
		v, err := viewOf(x, excluded)
		if err != nil {
			return successorRow{}, 0, false, stateByteCount{}, errors.Trace(err)
		}
		views = append(views, v)
		*x = exitRow{}
	}
	if err := e.resolveExitRefs(ctx, tx, shardNum, flowToken, views, reducers, workflowURL); err != nil {
		return successorRow{}, 0, false, stateByteCount{}, errors.Trace(err)
	}
	branches := make([]branchValue, 0, len(views))
	for _, v := range views {
		bv, err := branchValueFrom(v)
		if err != nil {
			return successorRow{}, 0, false, stateByteCount{}, errors.Trace(err)
		}
		branches = append(branches, bv)
	}

	// The fold's base is the spawn's changes applied to its state. A spawn field the fold reads must be in hand,
	// not carried by a ref: one it folds in as its first contribution, and one its addition extends. A merely
	// carried ref is left alone, still pointing at its anchor, and Mint carries it forward from the spawn's refs.
	own := spawnOwns(c.spawnLineageID, spawnLineage, spawnChanges)
	need := addedFields(spawnChanges)
	for _, b := range branches {
		for k := range b.values.Names() {
			if reducers[k].Combines() && b.values.Has(k) && own(k) && spawnChanges.Writes().GetJSON(k) == nil {
				if need == nil {
					need = map[string]bool{}
				}
				need[k] = true
			}
		}
	}
	if len(need) > 0 && len(spawnRefs) > 0 {
		if _, err := e.resolveStateRefs(ctx, tx, shardNum, flowToken, spawnState, spawnRefs, need, workflowURL); err != nil {
			return successorRow{}, 0, false, stateByteCount{}, errors.Trace(err)
		}
	}
	merged := spawnState.Clone()
	if err := merged.Apply(spawnChanges); err != nil {
		return successorRow{}, 0, false, stateByteCount{}, errors.Trace(&permanentError{err})
	}
	written, entering, err := foldBranches(merged, own, branches, reducers)
	if err != nil {
		return successorRow{}, 0, false, stateByteCount{}, errors.Trace(&permanentError{err})
	}

	// The fan-in sits one level below the DEEPEST branch, not merely below the last to complete - branch lengths
	// differ (loops, gotos, varying chains). Each branch's last step is its deepest. nextStepDepth
	// (last-completer+1) is the floor for the defensive empty case.
	depth = max(maxExitDepth+1, nextStepDepth)

	// Mint against the SPAWN step, not this one: a field the cohort merely carried has its bytes in the spawn's
	// row (its `state` if the spawn received it - e.g. the entry step holding the flow's initial input - or its
	// `changes` if the spawn's task wrote it), so the spawn is a legitimate anchor and the fan-in must not
	// re-copy the payload into its own row. A field that arrived at the spawn as a ref keeps that ref, so the
	// chain stays one hop. A field the fold wrote, or the spawn's addition extended, holds a value in no row the
	// spawn's refs could name: it is a list of the rows holding its elements (cohortListFolds), else inline.
	folds := cohortListFolds(cohortSpawnID, spawnState, spawnRefs, spawnChanges, own, branches, written, entering, reducers)
	inline := maps.Clone(written)
	for k := range addedFields(spawnChanges) {
		inline[k] = true
	}
	mergedJSON, refsJSON, err := e.linkerFor(shardNum).Mint(merged, spawnChanges, spawnRefs, cohortSpawnID, staterefs.Linear, withoutKeys(inline, folds), nil, folds)
	if err != nil {
		return successorRow{}, 0, false, stateByteCount{}, errors.Trace(err)
	}
	// The fold is where the branches' values meet: an append over N branches can outgrow the column though no
	// branch wrote that much.
	if err := e.checkPayload("fan-in state of task '"+stripProto(fanInTaskName)+"'", mergedJSON); err != nil {
		return successorRow{}, 0, false, stateByteCount{}, err
	}
	lineageJSON := fanInLineage(c.spawnLineageID, spawnLineage, spawnChanges, written)
	if err := e.checkPayload("lineage of task '"+stripProto(fanInTaskName)+"'", lineageJSON); err != nil {
		return successorRow{}, 0, false, stateByteCount{}, err
	}
	bytes.stateWritten = len(mergedJSON)
	bytes.refsWritten = len(refsJSON)
	row = successorRow{
		taskName: fanInTaskName, taskURL: dispatchURLOf(graph, fanInTaskName),
		stateJSON: mergedJSON, refsJSON: refsJSON, ordinal: c.spawnFanOutOrdinal, lineageJSON: lineageJSON,
	}
	return row, depth, covered, bytes, nil
}
