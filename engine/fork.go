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
	"cmp"
	"context"
	"database/sql"
	"encoding/json/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/internal/migrations"
	"github.com/microbus-io/dwarf/internal/staterefs"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// forkFlow forks a closed flow at a chosen step into a new root flow that re-runs that step, with optional state
// overrides, in one transaction. The fork point may be any recorded step - in the root flow or deep inside a
// subgraph. The fork copies only what re-running the step needs: the line of callers from the root to it, and the
// fan-outs it runs inside (forkPlan). The original is never mutated.
func (e *Engine) forkFlow(ctx context.Context, stepKey string, stateOverrides any, opts *workflow.FlowOptions) (_ string, err error) {
	shardNum, forkStepHour, forkFlowID, forkStepID, forkStepToken, err := keys.ParseStepKey(stepKey)
	if err != nil {
		return "", errors.Trace(err)
	}
	overrides, err := workflow.NewState(stateOverrides)
	if err != nil {
		return "", errors.Trace(err, http.StatusBadRequest)
	}
	if err := checkFieldNames(overrides); err != nil {
		return "", errors.Trace(err)
	}
	newBaggage, err := e.derivedBaggage(opts)
	if err != nil {
		return "", errors.Trace(err)
	}
	sh, err := e.db.Shard(shardNum)
	if err != nil {
		return "", errors.New("step not found", http.StatusNotFound) // an unknown shard reads as an unknown step
	}
	db := sh.DB()

	// One turn for this operation's whole database interaction, taken at the entry point so nothing it
	// calls has to know about turns. Its age is stamped here, so it queues behind work already running
	// and ahead of anything arriving after it.
	ctx, doneTurn := e.opTurn(ctx, shardNum, "fork")
	defer doneTurn()
	ctx, endDeadline := e.opDeadline(ctx, shardNum, (*database.Shard).DeadlineMedium)
	defer endDeadline(&err)

	// The live tables first, then the day the tree was archived in. Each pass opens its transaction by locking the
	// source root, and reads the source only under that lock: the janitor locks a root before it moves the tree, so a
	// tree the live pass locked stays live for the whole fork, and a live pass that locks nothing finds the tree
	// archived or never there. Nothing moves back out of the archive. The fork's root span is minted once, by
	// whichever pass first gets that far.
	e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointForkBeforeClone)
	var traceParent string
	flowKey, err := e.forkFrom(ctx, db, liveTables, shardNum, forkFlowID, forkStepID, forkStepToken, forkStepHour, overrides, opts, newBaggage, &traceParent)
	if !errors.Is(err, errForkSourceNotHere) {
		return flowKey, errors.Trace(err)
	}
	a := e.archiveOn(shardNum)
	if a == nil {
		return "", errors.New("step not found", http.StatusNotFound)
	}
	day, err := e.locateRetained(ctx, a, forkFlowID, forkStepHour)
	if errors.StatusCode(err) == http.StatusNotFound {
		return "", errors.New("step not found", http.StatusNotFound)
	}
	if err != nil {
		return "", errors.Trace(err)
	}
	src := flowTables{flows: migrations.FlowsTable(day), steps: migrations.StepsTable(day)}
	flowKey, err = e.forkFrom(ctx, db, src, shardNum, forkFlowID, forkStepID, forkStepToken, forkStepHour, overrides, opts, newBaggage, &traceParent)
	// A day dropped since the locate, or a directory row outliving its day, fails on its missing table: the source is
	// gone.
	if errors.Is(err, errForkSourceNotHere) || sequel.IsUndefinedTableError(err) {
		return "", errors.New("step not found", http.StatusNotFound)
	}
	return flowKey, errors.Trace(err)
}

// errForkSourceNotHere is forkFrom's report that the tables it was given do not hold the fork step's flow.
var errForkSourceNotHere = errors.New("fork source not in these tables")

// forkFrom forks the fork step read from src - the live tables, or the archive day's tables the tree is in - into a
// new tree in the live tables, in one transaction. It returns errForkSourceNotHere when src does not hold the step's
// flow. traceParent holds the fork's root span once minted.
func (e *Engine) forkFrom(ctx context.Context, db *sequel.DB, src flowTables, shardNum, forkFlowID, forkStepID int,
	forkStepToken string, forkStepHour int, overrides workflow.State, opts *workflow.FlowOptions, newBaggage []byte, traceParent *string) (string, error) {
	var fk *forkCopy
	reachedCommit := false
	err := db.Transact(ctx, func(tx *sequel.Tx) error {
		reachedCommit = false
		// diagnostics.FaultForkCommit fails this transaction once, before the fork is written, so a test proves the
		// whole fork rolls back (the source byte-identical, no row of the fork) and a retry then forks cleanly.
		if e.diags.Seams().IsFault(diagnostics.FaultForkCommit) {
			return errors.New("injected fault: " + diagnostics.FaultForkCommit)
		}
		// Write-first, on the source root named by the fork step's flow. The fork reads the source before its first
		// write, and on SQLite a transaction that reads first holds a SHARED lock it must upgrade at that write:
		// against a concurrent writer the upgrade cannot wait, so SQLite returns SQLITE_BUSY (SQLITE_LOCKED under a
		// shared cache) at once whatever the busy timeout, and every Transact retry is read-first again (measured:
		// ~1 Fork in 8 failed under the bench soak). Locking the source root first makes the first statement a write
		// there; on the server dialects it is a locking read, which holds off the janitor and a Delete or Purge of
		// the source while it is read. An archived source is locked in its day's table by the same statement: on
		// SQLite and SQL Server it flips the archived root's touch, the one write an archived row takes.
		var cerr error
		fk, cerr = e.forkSource(ctx, tx, src, shardNum, forkFlowID, forkStepID, forkStepToken, forkStepHour, overrides, opts, newBaggage, traceParent)
		if cerr != nil {
			return errors.Trace(cerr)
		}
		if err := e.forkPlan(ctx, tx, fk); err != nil {
			return errors.Trace(err)
		}
		if err := e.forkWrite(ctx, tx, fk); err != nil {
			return errors.Trace(err)
		}
		reachedCommit = ctx.Err() == nil
		return nil
	})
	if err == nil && e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultForkCommitLost, strconv.Itoa(forkFlowID))) {
		err = e.commitLostErr(ctx, diagnostics.FaultForkCommitLost, strconv.Itoa(forkFlowID))
	}
	err = database.Deadlined(ctx, err)
	noteUncertainCommit(ctx, err, reachedCommit)
	if errors.Is(err, errForkSourceNotHere) {
		return "", errForkSourceNotHere
	}
	if err != nil {
		return "", errors.Trace(err)
	}

	root := fk.flows[0]
	newFlowKey := keys.NewFlowKey(shardNum, root.newHour, root.newID, fk.rootFlowToken)
	e.diags.Logger().InfoContext(ctx, "Flow forked", "fromRoot", root.sourceID, "forkStep", forkStepID, "to", root.newID)
	// Every flow of the fork - the new root and each subgraph flow between it and the fork step - starts running and
	// ends through completeFlow, which counts it in dwarf_flows_closed. Each is counted as started too, or the in-flight
	// panel (started - ended) drifts by one per flow.
	for range fk.flows {
		e.metricFlowStarted(ctx, fk.priority, shardNum)
	}
	e.enqueueStep(ctx, shardNum, fk.newLeafStepID)
	return newFlowKey, nil
}

// forkSource locks the source root in src, as tx's first statement, then reads on tx what the fork needs before its
// plan: the fork step, the chain of flows above it, and the root's scheduling, with the leaf's state materialized and
// overridden. It returns errForkSourceNotHere when src holds no flow the key names.
func (e *Engine) forkSource(ctx context.Context, tx *sequel.Tx, src flowTables, shardNum, forkFlowID, forkStepID int,
	forkStepToken string, forkStepHour int, overrides workflow.State, opts *workflow.FlowOptions, newBaggage []byte, traceParent *string) (*forkCopy, error) {
	// The root is locked only if it has closed and is not marked for deletion, tested on the row the lock takes: that is
	// the row as it stands once the lock is granted. A root not closed is not locked at all, so a Fork refused for it
	// crosses no lock order with Terminate. The root is named through the fork step and its token, so a key with a
	// forged token locks nothing: the lock is a write on SQLite and SQL Server, and holds off the janitor everywhere.
	rootOf := "flow_id=(SELECT f.root_flow_id FROM " + src.flows + " f JOIN " + src.steps + " s ON s.flow_id=f.flow_id" +
		" WHERE f.flow_id=? AND f.created_hour=? AND s.step_id=? AND s.step_token=? AND s.flow_created_hour=?)"
	rootArgs := []any{forkFlowID, forkStepHour, forkStepID, forkStepToken, forkStepHour}
	locked, err := lockRows(ctx, tx, src.flows, rootOf+" AND status IN ("+database.TerminalStatusesSQL+") AND unpark_after_ms=0",
		rootArgs...)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if locked == 0 {
		// Why nothing was locked is read from the row as it stands now. On MySQL a plain read here would see the
		// snapshot the transaction's first read took, before a move or a Delete that committed while the lock waited:
		// it would find the root still there and closed, and answer that the flow is scheduled for deletion where the
		// tree has in fact moved to the archive. A locking read is a current read there.
		current := ""
		if d := tx.DriverName(); d == "mysql" || d == "mariadb" {
			current = " LOCK IN SHARE MODE"
		}
		var rootStatus string
		var published int
		publication, args := publicationColumn(tx.DriverName(), src)
		err := tx.QueryRowContext(ctx, "SELECT "+publication+", status FROM "+src.flows+" WHERE "+rootOf+current, append(args, rootArgs...)...).
			Scan(&published, &rootStatus)
		if err == sql.ErrNoRows {
			return nil, errForkSourceNotHere
		}
		if err != nil {
			return nil, errors.Trace(err)
		}
		if !workflow.IsTerminalStatus(rootStatus) {
			return nil, errors.New("can only fork a closed flow (status: %s)", rootStatus, http.StatusConflict)
		}
		if published != 0 {
			e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointForkPublished)
			return nil, errForkSourceNotHere
		}
		if src != liveTables {
			// An archived root marked for deletion hides its tree: it reads as deleted, as every other reader has it,
			// whichever way the locate found the day.
			return nil, errForkSourceNotHere
		}

		// A flow scheduled for deletion is on its way out, so naming it is an error, as for Continue.
		return nil, errors.New("cannot fork a flow scheduled for deletion", http.StatusConflict)
	}
	e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointForkRootLocked)

	// Resolve the fork step, its owning flow, and that flow's token (needed to walk the surgraph chain).
	var leafFlowID, leafFlowPayloadVer int
	var forkStepState, forkStepRefs, forkStepLineage []byte
	var forkStepLineageID int
	var leafFlowToken string
	err = tx.QueryRowContext(ctx,
		"SELECT s.flow_id, s.state, s.state_refs, s.lineage_changes, s.lineage_id, f.payload_ver, f.flow_token FROM "+src.steps+" s JOIN "+src.flows+" f ON f.flow_id=s.flow_id WHERE s.step_id=? AND s.flow_id=? AND s.step_token=? AND s.flow_created_hour=?",
		forkStepID, forkFlowID, forkStepToken, forkStepHour,
	).Scan(&leafFlowID, &forkStepState, &forkStepRefs, &forkStepLineage, &forkStepLineageID, &leafFlowPayloadVer, &leafFlowToken)
	if err == sql.ErrNoRows {
		return nil, errors.New("step not found", http.StatusNotFound)
	}
	if err == nil {
		err = checkPayloadVer(leafFlowPayloadVer)
	}
	if err != nil {
		return nil, errors.Trace(err)
	}

	// Walk up to the root: each flow's chain step is the fork step in its own flow, and the caller step that spawned
	// the lower flow in each ancestor.
	chainFlowIDs, chainStepIDs, _, err := e.surgraphChainIn(ctx, tx, src, shardNum, leafFlowID, forkStepHour, leafFlowToken)
	if err != nil {
		return nil, errors.Trace(err)
	}
	fk := &forkCopy{src: src, shard: shardNum, leafStepID: forkStepID, newBaggage: newBaggage}
	for i := len(chainFlowIDs) - 1; i >= 0; i-- {
		fl := &forkFlowCopy{sourceID: chainFlowIDs[i].(int), chainStep: forkStep{id: forkStepID}}
		if i > 0 {
			fl.chainStep.id = chainStepIDs[i-1].(int)
		}
		fk.flows = append(fk.flows, fl)
	}

	// The fork takes the source root's scheduling, but for what the caller's options override, applied uniformly to
	// every flow and step it writes.
	var rootWorkflowURL string
	err = tx.QueryRowContext(ctx,
		"SELECT workflow_url, priority, fairness_key, fairness_weight, time_budget_ms FROM "+src.flows+" WHERE flow_id=?",
		fk.flows[0].sourceID,
	).Scan(&rootWorkflowURL, &fk.priority, &fk.fairnessKey, &fk.fairnessWeight, &fk.timeBudgetMs)
	if err != nil {
		return nil, errors.Trace(err)
	}
	fk.override(opts)
	if opts != nil && opts.DeleteOnCompletion {
		fk.deleteOnCompletion = 1
	}

	// The fork's leaf step is written with fully MATERIALIZED state (and no state refs): the caller's overrides merge
	// onto the real values, and the leaf is the one row the fork re-runs from. Its successors mint refs normally.
	resolvedLeafState, err := e.resolvedStepState(ctx, tx, src.steps, shardNum, leafFlowToken, forkStepState, forkStepRefs)
	if err != nil {
		return nil, errors.Trace(err)
	}
	// An override inside a branch counts as written by the branch, so it reaches the fan-in.
	fk.leafLineage, err = continuedLineage(forkStepLineageID, forkStepLineage, workflow.ChangesOf(overrides))
	if err != nil {
		return nil, errors.Trace(err)
	}
	if err := e.checkPayload("lineage of the fork step", fk.leafLineage); err != nil {
		return nil, err
	}
	fk.mergedLeafState, err = mergeWithOverrides(resolvedLeafState, overrides)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if err := e.checkPayload("state of the fork step", fk.mergedLeafState); err != nil {
		return nil, err
	}

	if *traceParent == "" {
		*traceParent = e.mintWorkflowSpan(ctx, rootWorkflowURL, "") // detached, like Continue
	}
	fk.rootFlowToken, fk.rootTraceParent = keys.RandomIdentifier(16), *traceParent
	return fk, nil
}

// forkCopy is one Fork: what it read of the source, the plan it made, and the ids its writes produced.
type forkCopy struct {
	src                          flowTables
	shard                        int
	leafStepID                   int
	mergedLeafState, leafLineage []byte
	rootFlowToken                string
	rootTraceParent              string
	flowScheduling                               // of every flow and step of the fork
	newBaggage                   []byte          // the baggage of every flow of the fork, or nil for each source flow's own
	deleteOnCompletion           int             // of the fork's root
	flows                        []*forkFlowCopy // the chain, root first
	newLeafStepID                int
}

// forkFlowCopy is one flow of the chain: the source flow, its chain step, and the fan-outs the chain step runs
// inside.
type forkFlowCopy struct {
	sourceID                                 int
	token, workflowURL, workflowName         string
	cancelReason                             string
	graphHash, traceParent                   string
	graphJSON, baggageJSON                   []byte
	payloadVer, depth, deleteOnCompletion    int
	chainStep                                forkStep
	chainState                               []byte                // the chain step's input state, resolved whole
	frames                                   []*forkFrame          // outermost first
	firstState                               []byte                // the flow's first step's state, resolved whole
	firstRefs                                map[forkRefKey]string // the first step's plain source refs, by what they name
	copied                                   map[int]int           // source rows whose copies keep every column a ref reads
	newID, newHour, newFirstID, newChainStep int
}

// forkStep is the part of a source step's row a fork plans with.
type forkStep struct {
	id, lineage, ordinal, cohortSize int
	taskName, status                 string
	branchExit, advancing            int
	successor, fanIn                 int
	refs                             []byte
}

// forkFrame is one fan-out of a fork: its spawn, every branch's last step but the chain's, and the spawn's counters for
// the branches those settle.
type forkFrame struct {
	spawn                             forkStep
	lasts                             []forkLast
	arrivals, failures, cancellations int
	replayExit                        int // an arrival copied with its transition to replay; 0 for none
	newSpawn                          int
	firstBranch                       int // the first row copied under the spawn's copy; 0 for none
}

// forkLast is a branch's last step in a frame, or the inner fan-out it ended at, whose cohort never converged.
type forkLast struct {
	step  forkStep
	inner *forkFrame
}

// frameOutcome is what a frame's other branches leave to its fan-in.
type frameOutcome uint8

const (
	frameSettled frameOutcome = iota // every branch arrived or was lost
	frameOpen                        // a branch still arrives: a fenced transition's replay
)

// forkFramePlan plans a fan-out's frame: the spawn, and the last step of every branch but chainOrdinal's (-1 for none),
// copied as they are. A branch's last step is what the fan-in, or the rebuild of a cohort that never converged
// (foldLostCohort), reads of it: a step of the cohort with no forward edge - an arrival, a step that failed, was
// cancelled or was terminated, or a completed step whose transition the source's close fenced - or a fan-out
// in it whose own cohort never converged, planned in turn. Arrivals and losses are counted on the spawn's copy, so
// the fan-in resolves as the source's would have: a fork into a cohort with a lost sibling fails at its fan-in, and
// forking that fork re-runs the sibling. A replay arrives after the fork commits. A branch still running as its flow
// closed refuses the fork. An inner cohort every branch of which arrived, its fan-in fenced, has one arrival replayed
// so its fan-in fires.
func (e *Engine) forkFramePlan(ctx context.Context, tx *sequel.Tx, fk *forkCopy, fl *forkFlowCopy, spawn forkStep, chainOrdinal int) (*forkFrame, frameOutcome, error) {
	rows, err := tx.QueryContext(ctx, "SELECT "+forkStepMeta+" FROM "+fk.src.steps+
		" WHERE flow_id=? AND lineage_id=? AND (successor_id=0 OR (cohort_size>0 AND fan_in_step_id=0))"+
		" ORDER BY fan_out_ordinal, step_id", fl.sourceID, spawn.id)
	if err != nil {
		return nil, 0, errors.Trace(err)
	}
	var lasts []forkStep
	for rows.Next() {
		s, err := scanForkStep(rows.Scan)
		if err != nil {
			rows.Close()
			return nil, 0, err
		}
		lasts = append(lasts, s)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, 0, errors.Trace(err)
	}

	fr := &forkFrame{spawn: spawn}
	refuse := errors.New("cannot fork: a branch of the fan-out at %s had not settled when its flow closed", spawn.taskName, http.StatusConflict)
	branches, open, lastArrival := 0, false, -1
	if chainOrdinal >= 0 {
		branches++ // the chain's own branch, which runs again
	}
	for i := 0; i < len(lasts); {
		j := i
		for j < len(lasts) && lasts[j].ordinal == lasts[i].ordinal {
			j++
		}
		branch := lasts[i:j]
		i = j
		if branch[0].ordinal == chainOrdinal {
			continue
		}
		branches++
		arrived, replay, lost, cancelledOnly := false, false, false, true
		for _, s := range branch {
			last := forkLast{step: s}
			switch {
			case !workflow.IsTerminalStatus(s.status):
				return nil, 0, refuse
			case s.cohortSize > 0 && s.fanIn == 0 && s.status == workflow.StatusCompleted:
				inner, outcome, err := e.forkFramePlan(ctx, tx, fk, fl, s, -1)
				if err != nil {
					return nil, 0, err
				}
				last.inner = inner
				switch {
				case outcome == frameOpen:
					replay = true
				case inner.failures > 0:
					lost = true
					cancelledOnly = cancelledOnly && inner.cancellations == inner.failures
				}
			case s.branchExit != 0:
				arrived = true
			case s.status == workflow.StatusCompleted && s.advancing != 0 && s.successor == 0 && s.fanIn == 0 && s.cohortSize == 0:
				replay = true
			case s.status == workflow.StatusCancelled:
				lost = true
			case s.status == workflow.StatusFailed || s.status == workflow.StatusTerminated:
				lost, cancelledOnly = true, false
			default:
				return nil, 0, refuse
			}
			fr.lasts = append(fr.lasts, last)
		}
		switch {
		case replay:
			open = true
		case lost:
			fr.arrivals++
			fr.failures++
			if cancelledOnly {
				fr.cancellations++
			}
		case arrived:
			fr.arrivals++
			lastArrival = len(fr.lasts) - 1
		default:
			return nil, 0, refuse
		}
	}
	fr.arrivals += max(0, spawn.cohortSize-branches) // branches that arrived at the spawn itself
	if open {
		return fr, frameOpen, nil
	}
	if chainOrdinal < 0 && fr.failures == 0 && lastArrival >= 0 {
		// Every branch arrived and the fan-in never fired: the source's close fenced it. Replaying the last arrival
		// re-records it, and its arrival resolves the cohort.
		fr.replayExit = fr.lasts[lastArrival].step.id
		fr.arrivals--
		return fr, frameOpen, nil
	}
	return fr, frameSettled, nil
}

// forkRefKey names what a plain ref reads: an anchor's field in a column.
type forkRefKey struct {
	anchor int
	col    byte
	field  string
}

const forkStepMeta = "step_id, lineage_id, fan_out_ordinal, cohort_size, task_name, status, branch_exit, advancing, successor_id, fan_in_step_id, state_refs"

func scanForkStep(scan func(...any) error) (forkStep, error) {
	var s forkStep
	err := scan(&s.id, &s.lineage, &s.ordinal, &s.cohortSize, &s.taskName, &s.status, &s.branchExit, &s.advancing,
		&s.successor, &s.fanIn, &s.refs)
	return s, errors.Trace(err)
}

// forkPlan reads each flow of the chain and the fan-outs its chain step runs inside, and decides the rows the fork
// writes: for each fan-out, its spawn and every other branch's last step (forkFramePlan).
func (e *Engine) forkPlan(ctx context.Context, tx *sequel.Tx, fk *forkCopy) error {
	src := fk.src
	for _, fl := range fk.flows {
		err := tx.QueryRowContext(ctx,
			"SELECT flow_token, workflow_url, workflow_name, graph, graph_hash, baggage, trace_parent, delete_on_completion, payload_ver, depth, cancel_reason FROM "+src.flows+" WHERE flow_id=?",
			fl.sourceID,
		).Scan(&fl.token, &fl.workflowURL, &fl.workflowName, &fl.graphJSON, &fl.graphHash, &fl.baggageJSON, &fl.traceParent,
			&fl.deleteOnCompletion, &fl.payloadVer, &fl.depth, &fl.cancelReason)
		if err == nil {
			// Each flow of the tree has its own format (a subgraph child is created in its creator's), and the fork
			// copies its rows, so it keeps the source's.
			err = checkPayloadVer(fl.payloadVer)
		}
		if err != nil {
			return errors.Trace(err)
		}
		if fk.newBaggage != nil {
			fl.baggageJSON = fk.newBaggage
		}
		var chainStateJSON []byte
		err = tx.QueryRowContext(ctx, "SELECT "+forkStepMeta+", state FROM "+src.steps+" WHERE step_id=?", fl.chainStep.id).
			Scan(&fl.chainStep.id, &fl.chainStep.lineage, &fl.chainStep.ordinal, &fl.chainStep.cohortSize,
				&fl.chainStep.taskName, &fl.chainStep.status, &fl.chainStep.branchExit, &fl.chainStep.advancing,
				&fl.chainStep.successor, &fl.chainStep.fanIn, &fl.chainStep.refs, &chainStateJSON)
		if err != nil {
			return errors.Trace(err)
		}

		// The fan-outs the chain step runs inside, outermost first: its lineage, its spawn's lineage, and so on out to
		// the flow's root branch.
		var spawns []forkStep
		for id := fl.chainStep.lineage; id != 0; {
			s, err := scanForkStep(tx.QueryRowContext(ctx, "SELECT "+forkStepMeta+" FROM "+src.steps+" WHERE step_id=?", id).Scan)
			if err != nil {
				return errors.Trace(err)
			}
			spawns = append(spawns, s)
			id = s.lineage
		}
		slices.Reverse(spawns)
		for j, s := range spawns {
			member := fl.chainStep
			if j+1 < len(spawns) {
				member = spawns[j+1]
			}
			fr, _, err := e.forkFramePlan(ctx, tx, fk, fl, s, member.ordinal)
			if err != nil {
				return err
			}
			fl.frames = append(fl.frames, fr)
		}

		// The flow's first step holds its state resolved whole, the one full copy in the flow: the outermost spawn's,
		// or, on the flow's root branch, the chain step's own. The chain step is written resolved too.
		if fl == fk.flows[len(fk.flows)-1] {
			fl.chainState = fk.mergedLeafState
		} else {
			fl.chainState, err = e.resolvedStepState(ctx, tx, src.steps, fk.shard, fl.token, chainStateJSON, fl.chainStep.refs)
			if err == nil {
				err = e.checkPayload("state of a forked caller", fl.chainState)
			}
			if err != nil {
				return errors.Trace(err)
			}
		}
		if len(fl.frames) == 0 {
			continue
		}
		first := fl.frames[0].spawn
		var firstStateJSON []byte
		if err := tx.QueryRowContext(ctx, "SELECT state FROM "+src.steps+" WHERE step_id=?", first.id).Scan(&firstStateJSON); err != nil {
			return errors.Trace(err)
		}
		fl.firstState, err = e.resolvedStepState(ctx, tx, src.steps, fk.shard, fl.token, firstStateJSON, first.refs)
		if err == nil {
			err = e.checkPayload("state of a forked fan-out", fl.firstState)
		}
		if err != nil {
			return errors.Trace(err)
		}
		refs, err := staterefs.Parse(first.refs)
		if err != nil {
			return errors.Trace(&permanentError{err})
		}
		fl.firstRefs = make(map[forkRefKey]string)
		for field, ref := range refs {
			if ref.List == nil && len(ref.Path) == 0 && ref.Span == nil {
				fl.firstRefs[forkRefKey{anchor: ref.Anchor, col: ref.Col, field: cmp.Or(ref.Field, field)}] = field
			}
		}
	}
	return nil
}

// forkStepColumns are the dwarf_steps columns a fork writes for a copied row, every one but the id.
var forkStepColumns = []string{"flow_id", "step_depth", "step_token", "task_name", "task_url", "state", "state_bytes",
	"changes", "changes_bytes", "interrupt_payload", "interrupt_payload_bytes", "state_refs", "lineage_changes", "status",
	"error", "time_budget_ms", "attempt", "redeliveries", "lineage_id", "cohort_size", "cohort_arrivals",
	"cohort_failures", "cohort_cancellations", "fan_out_ordinal", "predecessor_id", "successor_id", "branch_exit",
	"fan_in_step_id", "priority", "fairness_key", "fairness_weight", "interrupt_done", "resume_data",
	"resume_data_bytes", "subgraph_done", "subgraph_result", "subgraph_result_bytes", "subgraph_error", "parked",
	"parked_child_flow_id", "cancelling", "advancing", "advance_goto", "advance_sleep_until", "advance_on_error",
	"not_before", "lease_expires", "engine_id", "flow_created_hour", "created_at", "started_at", "updated_at"}

// forkExpr is a column's SQL expression in a copied row, over the source row s; any other value is bound.
type forkExpr string

const forkNow forkExpr = "NOW_UTC()"

// forkCopySQL is the INSERT ... SELECT copying rows of steps (aliased s) under set, each column not in set copied as
// it is; the binds are returned in order, the source rows' condition's left to the caller.
func forkCopySQL(steps string, set map[string]any) (string, []any) {
	exprs := make([]string, len(forkStepColumns))
	var args []any
	for i, c := range forkStepColumns {
		switch x := set[c].(type) {
		case nil:
			exprs[i] = "s." + c
		case forkExpr:
			exprs[i] = string(x)
		default:
			exprs[i] = "?"
			args = append(args, x)
		}
	}
	return "INSERT INTO dwarf_steps (" + strings.Join(forkStepColumns, ", ") + ") SELECT " + strings.Join(exprs, ", ") +
		" FROM " + steps + " s", args
}

// forkRowSet is what every copied row takes: the fork's flow, a fresh token, the root's scheduling, this engine and
// the flow's hour, and nothing of the source's cancellation, leases or children.
func (fk *forkCopy) forkRowSet(fl *forkFlowCopy, predecessor, lineage int) map[string]any {
	return map[string]any{
		"flow_id": fl.newID, "step_token": keys.RandomIdentifier(16), "time_budget_ms": fk.timeBudgetMs,
		"priority": fk.priority, "fairness_key": fk.fairnessKey, "fairness_weight": fk.fairnessWeight,
		"flow_created_hour": fl.newHour, "predecessor_id": predecessor, "lineage_id": lineage,
		"successor_id": 0, "fan_in_step_id": 0, "parked_child_flow_id": 0, "cancelling": 0,
	}
}

// forkInsert copies the source row from under set and returns the copy's id.
func (e *Engine) forkInsert(ctx context.Context, tx *sequel.Tx, fk *forkCopy, from int, set map[string]any) (int, error) {
	set["engine_id"] = e.engineID
	insert, args := forkCopySQL(fk.src.steps, set)
	id, err := tx.InsertReturnID(ctx, "step_id", insert+" WHERE s.step_id=?", append(args, from)...)
	return int(id), errors.Trace(err)
}

// forkWrite writes the planned fork, root first: each flow, then its steps outermost first - each frame's spawn, the
// first holding the flow's state resolved, and its other branches' last steps - then the chain step's copy.
func (e *Engine) forkWrite(ctx context.Context, tx *sequel.Tx, fk *forkCopy) error {
	var parent *forkFlowCopy
	for _, fl := range fk.flows {
		if err := e.forkWriteFlow(ctx, tx, fk, fl, parent); err != nil {
			return err
		}
		if parent != nil {
			// The caller re-parked above owns the re-run child, or the child's completion could never revive it.
			_, err := tx.ExecContext(ctx, "UPDATE dwarf_steps SET parked_child_flow_id=? WHERE step_id=?", fl.newID, parent.newChainStep)
			if err != nil {
				return errors.Trace(err)
			}
		}
		fl.copied = map[int]int{}
		prev, lineage := 0, 0
		for j, fr := range fl.frames {
			if err := e.forkWriteFrame(ctx, tx, fk, fl, fr, prev, lineage, j == 0); err != nil {
				return err
			}
			if prev != 0 {
				if _, err := tx.ExecContext(ctx, "UPDATE dwarf_steps SET successor_id=? WHERE step_id=?", fr.newSpawn, prev); err != nil {
					return errors.Trace(err)
				}
			}
			prev, lineage = fr.newSpawn, fr.newSpawn
		}
		if err := e.forkWriteChainStep(ctx, tx, fk, fl, prev, lineage); err != nil {
			return err
		}
		parent = fl
	}
	return nil
}

// forkWriteFrame writes a frame's spawn - the flow's first step, its state resolved, when first - with the counters
// its copied branches settle, then each other branch's last step as the source has it, an inner frame in turn.
func (e *Engine) forkWriteFrame(ctx context.Context, tx *sequel.Tx, fk *forkCopy, fl *forkFlowCopy, fr *forkFrame, predecessor, lineage int, first bool) error {
	set := fk.forkRowSet(fl, predecessor, lineage)
	set["cohort_arrivals"], set["cohort_failures"], set["cohort_cancellations"] = fr.arrivals, fr.failures, fr.cancellations
	set["branch_exit"], set["advancing"] = 0, 0
	if first {
		set["state"], set["state_bytes"], set["state_refs"] = fl.firstState, len(fl.firstState), emptyJSON
	} else if err := e.forkRefs(ctx, tx, fk, fl, fr.spawn, set); err != nil {
		return err
	}
	id, err := e.forkInsert(ctx, tx, fk, fr.spawn.id, set)
	if err != nil {
		return err
	}
	fr.newSpawn, fl.copied[fr.spawn.id] = id, id
	if first {
		fl.newFirstID = id
	}
	for _, last := range fr.lasts {
		if last.inner != nil {
			if err := e.forkWriteFrame(ctx, tx, fk, fl, last.inner, id, id, false); err != nil {
				return err
			}
			// The inner fan-out's copy leads to the first row copied under it, as a fan-out's successor is its first
			// branch. With none, it reads as a tail, and as its branch's last step, once its cohort converges.
			if inner := last.inner; inner.firstBranch != 0 {
				if _, err := tx.ExecContext(ctx, "UPDATE dwarf_steps SET successor_id=? WHERE step_id=?", inner.firstBranch, inner.newSpawn); err != nil {
					return errors.Trace(err)
				}
			}
			if fr.firstBranch == 0 {
				fr.firstBranch = last.inner.newSpawn
			}
			continue
		}
		set := fk.forkRowSet(fl, id, id)
		if last.step.id == fr.replayExit {
			// Its arrival is recorded again by its replay, the one this cohort still waits for.
			set["branch_exit"], set["advancing"] = 0, 1
		}
		if last.step.advancing != 0 || last.step.id == fr.replayExit {
			// After the fork commits, the orphan repair re-pends it and dispatch replays its transition.
			set["lease_expires"] = forkNow
		}
		if err := e.forkRefs(ctx, tx, fk, fl, last.step, set); err != nil {
			return err
		}
		copyID, err := e.forkInsert(ctx, tx, fk, last.step.id, set)
		if err != nil {
			return err
		}
		fl.copied[last.step.id] = copyID
		if fr.firstBranch == 0 {
			fr.firstBranch = copyID
		}
	}
	return nil
}

// forkWriteFlow inserts the fork's copy of a chain flow: running, with no outcome, under the new root.
func (e *Engine) forkWriteFlow(ctx context.Context, tx *sequel.Tx, fk *forkCopy, fl, parent *forkFlowCopy) error {
	isRoot := parent == nil
	flowToken, trace, forkedFromStep, deleteOnCompletion := keys.RandomIdentifier(16), fl.traceParent, 0, fl.deleteOnCompletion
	surgFlow, surgStep := 0, 0
	if isRoot {
		flowToken, trace, forkedFromStep, deleteOnCompletion = fk.rootFlowToken, fk.rootTraceParent, fk.leafStepID, fk.deleteOnCompletion
	} else {
		surgFlow, surgStep = parent.newID, parent.newChainStep
	}
	// The source's cancel reason comes along: a branch lost to the source's cancellation is a loss the fork copies, and
	// a fork whose only losses are such branches resolves cancelled, so it reports the reason that explains it.
	// cancel_watermark is not copied: the fork is under no cancellation, so none of its steps may pass one on. Each
	// flow keeps its depth, since the fork keeps the chain's shape.
	columns := "flow_token, workflow_url, workflow_name, graph, graph_bytes, graph_hash, baggage, baggage_bytes, status, surgraph_flow_id, surgraph_step_id, forked_from_step, trace_parent, delete_on_completion, priority, fairness_key, fairness_weight, time_budget_ms, engine_id, payload_ver, final_state, final_state_bytes, error, depth, cancel_reason"
	values := "?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?"
	args := []any{flowToken, fl.workflowURL, fl.workflowName, fl.graphJSON, len(fl.graphJSON), fl.graphHash, fl.baggageJSON,
		len(fl.baggageJSON), workflow.StatusRunning, surgFlow, surgStep, forkedFromStep, trace, deleteOnCompletion,
		fk.priority, fk.fairnessKey, fk.fairnessWeight, fk.timeBudgetMs, e.engineID, fl.payloadVer, emptyJSON, len(emptyJSON),
		"", fl.depth, fl.cancelReason}
	var self []string
	if isRoot {
		self = append(self, "root_flow_id")
	} else {
		columns, values, args = columns+", root_flow_id", values+", ?", append(args, fk.flows[0].newID)
	}
	insert, fixup := selfFlowInsertSQL(tx.DriverName(), columns, values, self...)
	id, err := tx.InsertReturnID(ctx, "flow_id", insert, args...)
	if err != nil {
		return errors.Trace(err)
	}
	fl.newID = int(id)
	if fixup != "" {
		if _, err := tx.ExecContext(ctx, fixup, selfFlowFixupArgs(id, len(self))...); err != nil {
			return errors.Trace(err)
		}
		e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointFlowSelfFixup)
	}
	// The fork is a new flow, so its creation hour is its own, from the database clock (the column's default), and
	// its steps carry it.
	err = tx.QueryRowContext(ctx, "SELECT created_hour FROM dwarf_flows WHERE flow_id=?", fl.newID).Scan(&fl.newHour)
	return errors.Trace(err)
}

// forkWriteChainStep writes the chain step's copy: the leaf reset to run again on its merged input, or a caller
// re-parked to wait for its re-run child, either one's state resolved whole. Neither keeps a prompt: an interrupt in
// the fork writes its payload onto every step of its chain that holds none, so a kept prompt would hide the fork's own.
func (e *Engine) forkWriteChainStep(ctx context.Context, tx *sequel.Tx, fk *forkCopy, fl *forkFlowCopy, predecessor, lineage int) error {
	set := fk.forkRowSet(fl, predecessor, lineage)
	for k, v := range map[string]any{
		"state": fl.chainState, "state_bytes": len(fl.chainState), "state_refs": emptyJSON, "changes": emptyJSON,
		"changes_bytes": len(emptyJSON), "error": "", "subgraph_done": 0, "subgraph_result": emptyJSON,
		"subgraph_result_bytes": len(emptyJSON), "subgraph_error": emptyJSON, "interrupt_payload": emptyJSON,
		"interrupt_payload_bytes": len(emptyJSON), "branch_exit": 0, "cohort_size": 0,
		"cohort_arrivals": 0, "cohort_failures": 0, "cohort_cancellations": 0, "advancing": 0, "not_before": forkNow,
		"lease_expires": forkNow, "updated_at": forkNow,
	} {
		set[k] = v
	}
	leaf := fl == fk.flows[len(fk.flows)-1]
	if leaf {
		set["status"], set["parked"], set["lineage_changes"] = workflow.StatusPending, parkedNone, fk.leafLineage
		set["attempt"], set["redeliveries"], set["interrupt_done"] = 0, 0, 0
		set["resume_data"], set["resume_data_bytes"] = emptyJSON, len(emptyJSON)
		set["created_at"], set["started_at"] = forkNow, forkNow
	} else {
		// Its changes are cleared: the revived run re-executes the task from the top, so keeping the source's changes
		// as prior changes would fold every post-Subgraph contribution twice.
		set["status"], set["parked"] = workflow.StatusRunning, parkedSubgraph
	}
	id, err := e.forkInsert(ctx, tx, fk, fl.chainStep.id, set)
	if err != nil {
		return err
	}
	fl.newChainStep = id
	if len(fl.frames) == 0 {
		fl.newFirstID = id
	}
	if predecessor != 0 {
		if _, err := tx.ExecContext(ctx, "UPDATE dwarf_steps SET successor_id=? WHERE step_id=?", id, predecessor); err != nil {
			return errors.Trace(err)
		}
	}
	if leaf {
		fk.newLeafStepID = id
	}
	return nil
}

// forkRefs sets a copied row's state refs: each one re-pointed into the fork (forkRef), and each field whose ref
// cannot be re-pointed resolved into the row's state, the rest left by ref.
func (e *Engine) forkRefs(ctx context.Context, tx *sequel.Tx, fk *forkCopy, fl *forkFlowCopy, s forkStep, set map[string]any) error {
	refs, err := staterefs.Parse(s.refs)
	if err != nil {
		return errors.Trace(&permanentError{err})
	}
	mapped := make(staterefs.Refs, len(refs))
	var unmapped staterefs.Refs
	for field, ref := range refs {
		if to, ok := fl.forkRef(field, ref); ok {
			mapped[field] = to
			continue
		}
		if unmapped == nil {
			unmapped = staterefs.Refs{}
		}
		unmapped[field] = ref
	}
	if len(unmapped) > 0 {
		var stateJSON []byte
		if err := tx.QueryRowContext(ctx, "SELECT state FROM "+fk.src.steps+" WHERE step_id=?", s.id).Scan(&stateJSON); err != nil {
			return errors.Trace(err)
		}
		resolved, err := e.flattenRefs(ctx, tx, fk.src.steps, fk.shard, fl.token, stateJSON, unmapped)
		if err == nil {
			err = e.checkPayload("state of a forked step", resolved)
		}
		if err != nil {
			return errors.Trace(err)
		}
		set["state"], set["state_bytes"] = resolved, len(resolved)
	}
	if len(mapped) == 0 {
		set["state_refs"] = emptyJSON
		return nil
	}
	data, err := json.Marshal(mapped)
	if err != nil {
		return errors.Trace(err)
	}
	set["state_refs"] = data
	return nil
}

// forkRef re-points a copied row's ref into the fork, duplicating and never merging: a ref to a row copied with the
// columns it reads names the copy; a plain read of what the flow's first step held, by the same anchor and field,
// reads the first step's state, which holds it resolved; any other ref cannot be re-pointed, and its row is resolved
// instead.
func (fl *forkFlowCopy) forkRef(field string, ref staterefs.Ref) (staterefs.Ref, bool) {
	if ref.List != nil {
		mapped, _, ok := ref.Remap(func(anchor int) (int, bool) {
			to, ok := fl.copied[anchor]
			return to, ok
		})
		return mapped, ok
	}
	if to, ok := fl.copied[ref.Anchor]; ok {
		ref.Anchor = to
		return ref, true
	}
	if fl.newFirstID == 0 || fl.firstRefs == nil {
		return staterefs.Ref{}, false
	}
	held, ok := fl.firstRefs[forkRefKey{anchor: ref.Anchor, col: ref.Col, field: cmp.Or(ref.Field, field)}]
	if !ok {
		return staterefs.Ref{}, false
	}
	ref.Anchor, ref.Col, ref.Field = fl.newFirstID, staterefs.ColState, ""
	if held != field {
		ref.Field = held
	}
	return ref, true
}

func mergeWithOverrides(originalJSON []byte, overrides workflow.State) ([]byte, error) {
	state, err := workflow.NewState(originalJSON)
	if err != nil {
		return nil, errors.Trace(err)
	}
	// The overrides REPLACE, reduced fields included - they edit the forked step's input, they are not a step's
	// write, and folding them would make a corrupted history unrepairable. A nil override deletes.
	if err := state.Apply(workflow.ChangesOf(overrides)); err != nil {
		return nil, errors.Trace(err)
	}
	return json.Marshal(state)
}

// allDescendantSubgraphFlows returns every subgraph flow descended from flowID (any status), recursively.
// It fetches the whole tree (root + all descendants) in one scan via the denormalized root_flow_id, then
// derives flowID's descendants in memory from the surgraph_flow_id parent links - the same set a
// level-by-level walk would find, but in one round trip regardless of tree depth. root_flow_id gives tree
// *membership*; the surgraph link still gives the parent/child *structure* the BFS walks.
func (e *Engine) allDescendantSubgraphFlows(ctx context.Context, db sequel.Executor, flowID int) ([]int, error) {
	return e.allDescendantSubgraphFlowsIn(ctx, db, liveTables, flowID)
}

// allDescendantSubgraphFlowsIn is allDescendantSubgraphFlows over the flows table of t.
func (e *Engine) allDescendantSubgraphFlowsIn(ctx context.Context, db sequel.Executor, t flowTables, flowID int) ([]int, error) {
	rows, err := db.QueryContext(ctx,
		"SELECT flow_id, surgraph_flow_id FROM "+t.flows+" WHERE root_flow_id=(SELECT root_flow_id FROM "+t.flows+" WHERE flow_id=?)",
		flowID,
	)
	if err != nil {
		return nil, errors.Trace(err)
	}
	childrenByParent := map[int][]int{}
	for rows.Next() {
		var id, parent int
		if err := rows.Scan(&id, &parent); err != nil {
			rows.Close()
			return nil, errors.Trace(err)
		}
		if parent != 0 {
			childrenByParent[parent] = append(childrenByParent[parent], id)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, errors.Trace(err)
	}

	var collected []int
	queue := []int{flowID}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, child := range childrenByParent[cur] {
			collected = append(collected, child)
			queue = append(queue, child)
		}
	}
	return collected, nil
}

// callerChildrenSQL selects every child flow of a caller step. It runs on every flow.Retry rewind, so the literal
// surgraph_step_id>0 matters: without it SQLite and SQL Server cannot use the partial index for the bound id, and
// scan dwarf_flows.
const callerChildrenSQL = "SELECT flow_id FROM dwarf_flows WHERE surgraph_step_id=? AND surgraph_step_id>0"

// childFlowsSQL selects the child flows of the flows its placeholders bind. The literal surgraph_flow_id>0 lets SQLite
// and SQL Server use the partial idx_dwarf_flows_surgraph for the bound ids, as callerChildrenSQL's does.
func childFlowsSQL(placeholders string) string {
	return "SELECT flow_id FROM dwarf_flows WHERE surgraph_flow_id IN (" + placeholders + ") AND surgraph_flow_id>0"
}

// retireSubgraphChildren takes the child flows of the caller step surgraphStepID out of their tree, for a flow.Retry
// rewind: each child becomes a root stamped for deletion, due at once, and its descendants move into its tree, so the
// janitor deletes it as it deletes any stamped tree and the readers treat it as a deleted root. It writes no step,
// so a child costs one flow row however many steps it holds, and a nested child a flow row per descendant.
//
// The whole subtree is moved in this one transaction: moved in part, its descendants would still be in the caller's
// tree, read with it and archived with it, their parent gone from it. A child is closed when its caller retries, since
// the caller runs again only once the child's close revives it.
func (e *Engine) retireSubgraphChildren(ctx context.Context, tx sequel.Executor, surgraphStepID int) error {
	children, err := selectIDs(ctx, tx, callerChildrenSQL, []any{surgraphStepID})
	if err != nil {
		return errors.Trace(err)
	}
	for _, child := range children {
		// Moved in ascending flow_id order, the child first, as every chunked pass over flow rows takes its locks.
		var descendants []int
		for level := []int{child}; len(level) > 0; {
			var next []int
			for chunk := range slices.Chunk(level, inListChunk) {
				ph, ids := inList(chunk)
				found, err := selectIDs(ctx, tx, childFlowsSQL(ph), ids)
				if err != nil {
					return errors.Trace(err)
				}
				next = append(next, found...)
			}
			descendants = append(descendants, next...)
			level = next
		}
		slices.Sort(descendants)
		_, err := tx.ExecContext(ctx, "UPDATE dwarf_flows SET surgraph_flow_id=0, surgraph_step_id=0, root_flow_id=flow_id,"+
			" unpark_after_ms=1 WHERE flow_id=?", child)
		if err != nil {
			return errors.Trace(err)
		}
		for chunk := range slices.Chunk(descendants, inListChunk) {
			ph, ids := inList(chunk)
			_, err := tx.ExecContext(ctx, "UPDATE dwarf_flows SET root_flow_id=? SEEK_FROM(dwarf_flows, 1(flow_id)) WHERE flow_id IN ("+ph+")",
				append([]any{child}, ids...)...)
			if err != nil {
				return errors.Trace(err)
			}
		}
	}
	return nil
}
