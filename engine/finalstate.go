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
	"encoding/json"
	"strconv"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/graphcache"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/internal/staterefs"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// completeFlowSequential marks a flow completed when no successor exists.
//
// Its only write to the completing step is completeFlow's lease fence. Both call sites are downstream of processStep's fenced
// completion UPDATE, which already set status='completed' (and bailed on a zero-row fence match), so the step is
// terminal before this runs. Do not add a trailing "UPDATE dwarf_steps SET status=completed" here: it re-writes
// that same value at the cost of a BEGIN/UPDATE/COMMIT on every flow completion, and its only real effect is to
// bump the step's updated_at to AFTER completeFlow's transaction, inflating the step's recorded task duration
// (History and the FlowRenderer read updated_at - started_at) by the cost of completing the flow. It would also
// be a post-execution step write with neither a status guard nor a lease_seq fence.
func (e *Engine) completeFlowSequential(ctx context.Context, shardNum int, flowID int, stepID int, leaseSeq int, flowHour int, flowToken string, workflowURL string, errorRouted bool) error {
	e.diags.Logger().DebugContext(ctx, "Flow completed", "workflow", workflowURL)
	_, err := e.completeFlow(ctx, shardNum, flowID, stepID, leaseSeq, flowHour, flowToken, errorRouted)
	return errors.Trace(err)
}

// completionCovered is completeFlow's refusal to complete a cancelling root from a step its Cancel covers: the step,
// at or under the root's cutoff, completed before the stops job marked it. Its transaction rolled back, and the
// transition delivers the cancellation to the step (rerouteCancelled) with the root's reason, read under its lock.
type completionCovered struct {
	reason string
}

func (c *completionCovered) Error() string {
	return "the completing step is covered by its root's Cancel"
}

// completedTailsSQL selects a flow's completed tail steps (successor_id=0) for its final state; anyTailsSQL is the
// fallback when it finds none. Each carries the flow's payload_ver, because the final state is computed for flows
// this replica did not check at a claim (the wedge sweep, a failStep past the deferral bound); the join
// puts the check on a read it makes anyway. Snapshot, Step and Fork check on their own reads.
//
// firstCompletedTailSQL and firstAnyTailSQL read only the first tail's lineage, which decides whether the tail rows
// are needed at all (readTerminalTails).
const (
	completedTailsSQL     = "SELECT s.state, s.changes, s.state_refs, s.lineage_id, f.payload_ver FROM dwarf_steps s JOIN dwarf_flows f ON f.flow_id=s.flow_id WHERE s.flow_id=? AND s.successor_id=0 AND s.status='" + workflow.StatusCompleted + "' ORDER BY s.step_id"
	anyTailsSQL           = "SELECT s.state, s.changes, s.state_refs, s.lineage_id, f.payload_ver FROM dwarf_steps s JOIN dwarf_flows f ON f.flow_id=s.flow_id WHERE s.flow_id=? AND s.successor_id=0 ORDER BY s.step_id"
	firstCompletedTailSQL = "SELECT s.lineage_id, f.payload_ver FROM dwarf_steps s JOIN dwarf_flows f ON f.flow_id=s.flow_id WHERE s.flow_id=? AND s.successor_id=0 AND s.status='" + workflow.StatusCompleted + "' ORDER BY s.step_id LIMIT_OFFSET(1, 0)"
	firstAnyTailSQL       = "SELECT s.lineage_id, f.payload_ver FROM dwarf_steps s JOIN dwarf_flows f ON f.flow_id=s.flow_id WHERE s.flow_id=? AND s.successor_id=0 ORDER BY s.step_id LIMIT_OFFSET(1, 0)"
)

// terminalTails is a flow's tail steps as read for its final state: the first tail's state is the merge base,
// and every tail's changes fold onto it. Rows are kept as read and decoded only by a merge that uses them: when
// the first tail is a cohort member, the final state is rebuilt from its cohort and the tails go unused.
//
// rowsSQL is set when only the first tail's lineage was read (readTerminalTails): the rows are then read only if
// the merge turns out to need them after all.
type terminalTails struct {
	found       bool
	baseState   []byte
	baseRefs    []byte
	baseLineage int
	changes     [][]byte
	rowsSQL     string
}

// scan reads one tail row.
func (t *terminalTails) scan(row interface{ Scan(dest ...any) error }) error {
	var stateJSON, changesJSON, refsJSON []byte
	var lineageID, flowPayloadVer int
	if err := row.Scan(&stateJSON, &changesJSON, &refsJSON, &lineageID, &flowPayloadVer); err != nil {
		return errors.Trace(err)
	}
	if err := checkPayloadVer(flowPayloadVer); err != nil {
		return err
	}
	if !t.found {
		t.found = true
		t.baseState, t.baseRefs, t.baseLineage = stateJSON, refsJSON, lineageID
	}
	t.changes = append(t.changes, changesJSON)
	return nil
}

// queueCompletedTails queues the read of a flow's completed tails into t. On PostgreSQL every tail row is read when
// the batch is sent, which costs one tail's state for a flow that completes normally: a validated graph converges
// every fan-out on its fan-in, so such a flow ends in a single tail.
func queueCompletedTails(b *txBatch, flowID int, t *terminalTails) {
	b.queue(func(res *sequel.BatchResults) error {
		rows, err := res.Query()
		if err != nil {
			return errors.Trace(err)
		}
		for rows.Next() {
			if err := t.scan(rows); err != nil {
				return err
			}
		}
		return errors.Trace(rows.Err())
	}, completedTailsSQL, flowID)
}

// readTerminalTails reads a flow's tails into t - its completed tails, or with all set every tail. It reads the
// first tail's lineage first: a cohort member means the final state is rebuilt from its cohort, so no tail row is
// read, which on a failed fan-out is every branch's full state and changes, under failStep's locks. Otherwise it reads the rows.
func readTerminalTails(ctx context.Context, db sequel.Executor, all bool, flowID int, t *terminalTails) error {
	firstSQL, rowsSQL := firstCompletedTailSQL, completedTailsSQL
	if all {
		firstSQL, rowsSQL = firstAnyTailSQL, anyTailsSQL
	}
	var lineageID, flowPayloadVer int
	err := db.QueryRowContext(ctx, firstSQL, flowID).Scan(&lineageID, &flowPayloadVer)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return errors.Trace(err)
	}
	if err := checkPayloadVer(flowPayloadVer); err != nil {
		return err
	}
	if lineageID != 0 {
		t.found, t.baseLineage, t.rowsSQL = true, lineageID, rowsSQL
		return nil
	}
	return readTailRows(ctx, db, rowsSQL, flowID, t)
}

// readTailRows reads every tail row by query into t.
func readTailRows(ctx context.Context, db sequel.Executor, query string, flowID int, t *terminalTails) error {
	rows, err := db.QueryContext(ctx, query, flowID)
	if err != nil {
		return errors.Trace(err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := t.scan(rows); err != nil {
			return err
		}
	}
	return errors.Trace(rows.Err())
}

// terminalTailsOf returns a flow's tails for its terminal state: its completed tails when it has any, and every
// tail otherwise.
func terminalTailsOf(ctx context.Context, db sequel.Executor, flowID int, completed *terminalTails) (*terminalTails, error) {
	if completed.found {
		return completed, nil
	}
	t := &terminalTails{}
	if err := readTerminalTails(ctx, db, true, flowID, t); err != nil {
		return nil, errors.Trace(err)
	}
	return t, nil
}

// mergeTerminalSteps computes a flow's terminal state from the execution-DAG tail: the tails' changes fold onto
// the first tail's state through the reducers, as a linear transition's do. A flow with no tails has an empty
// state.
func (e *Engine) mergeTerminalSteps(ctx context.Context, db sequel.Executor, shardNum int, flowToken string, t *terminalTails, workflowURL string, reducers map[string]workflow.Reducer) (workflow.State, error) {
	if !t.found {
		return workflow.State{}, nil
	}
	// A tail this replica cannot read is a pure function of stored data, so it is permanent: a path that stops
	// the flow whatever it holds then falls back to an empty final state rather than failing the stop.
	base, err := workflow.NewState(t.baseState)
	if err != nil {
		return workflow.State{}, errors.Trace(&permanentError{err})
	}
	baseRefs, err := staterefs.Parse(t.baseRefs)
	if err != nil {
		return workflow.State{}, errors.Trace(&permanentError{err})
	}
	changes := make([]workflow.Changes, len(t.changes))
	for i, c := range t.changes {
		if changes[i], err = changesOf(c); err != nil {
			return workflow.State{}, errors.Trace(err)
		}
	}
	// FLATTEN: final_state is a flow-boundary value (a dwarf_flows column that Continue feeds into the next
	// turn, and that outlives this flow's steps - DeleteOnCompletion may reap them). A ref that escaped the
	// flow would dangle, so the terminal merge always materializes, whatever it costs on this one row.
	// Materializing costs nothing extra here: final_state holds every field inline anyway.
	// resolveStateRefs mutates the state map in place, so it gets the live map.
	if _, err := e.resolveStateRefs(ctx, db, shardNum, flowToken, base, baseRefs, nil, workflowURL); err != nil {
		return workflow.State{}, errors.Trace(err)
	}
	// A tail's changes are its delta onto its input, folded through the reducers like any hand-off. A value a
	// reducer cannot combine is a pure function of stored data, so it is permanent.
	if err := base.ApplyAll(changes, reducers); err != nil {
		return workflow.State{}, errors.Trace(&permanentError{err})
	}
	return base, nil
}

// flowGraph returns a flow's parsed graph and workflow URL, from the graph cache when the flow has been
// dispatched on this replica and from its row otherwise. The returned graph may be shared with concurrent
// dispatches and must not be mutated. A cache hit reads nothing, so it does not prove the flow row still exists.
func (e *Engine) flowGraph(ctx context.Context, db sequel.Executor, shardNum, flowID int, flowToken string) (*workflow.Graph, string, error) {
	return e.flowGraphIn(ctx, db, liveTables, shardNum, flowID, flowToken)
}

// flowGraphIn is flowGraph reading the row, on a cache miss, from the flows table of t.
func (e *Engine) flowGraphIn(ctx context.Context, db sequel.Executor, t flowTables, shardNum, flowID int, flowToken string) (*workflow.Graph, string, error) {
	if cg, ok := e.graphs.Flow(graphcache.Key{Shard: shardNum, FlowID: flowID, Token: flowToken}); ok {
		return cg.Graph, cg.WorkflowURL, nil
	}
	var workflowURL, graphHash string
	var graphJSON []byte
	err := db.QueryRowContext(ctx,
		"SELECT graph, graph_hash, workflow_url FROM "+t.flows+" WHERE flow_id=?",
		flowID,
	).Scan(&graphJSON, &graphHash, &workflowURL)
	if err != nil {
		return nil, "", errors.Trace(err)
	}
	cg, err := e.internGraph(graphJSON, workflowURL, graphHash)
	if err != nil {
		return nil, "", errors.Trace(err)
	}
	return cg.Graph, workflowURL, nil
}

// internGraph is graphcache's Intern with its parse failure made a permanentError: the stored bytes will not parse
// on a retry either, and a flow whose graph cannot be read must still close (failFlowTx takes a permanentError as an
// empty final state; a terminated flow computes none). Every intern goes through here.
func (e *Engine) internGraph(graphJSON []byte, workflowURL, graphHash string) (*graphcache.Entry, error) {
	cg, err := e.graphs.Intern(graphJSON, workflowURL, graphHash)
	if err != nil {
		return nil, errors.Trace(&permanentError{err})
	}
	return cg, nil
}

// computeFinalState computes the merged state for a flow.
func (e *Engine) computeFinalState(ctx context.Context, db sequel.Executor, shardNum, flowID int, flowToken string) ([]byte, string, error) {
	var completed terminalTails
	if err := readTerminalTails(ctx, db, false, flowID, &completed); err != nil {
		return nil, "", errors.Trace(err)
	}
	return e.computeFinalStateFrom(ctx, db, shardNum, flowID, flowToken, &completed)
}

// computeFinalStateFrom is computeFinalState from the flow's completed tails, already read (queueCompletedTails).
func (e *Engine) computeFinalStateFrom(ctx context.Context, db sequel.Executor, shardNum, flowID int, flowToken string, completed *terminalTails) ([]byte, string, error) {
	graph, workflowURL, err := e.flowGraph(ctx, db, shardNum, flowID, flowToken)
	if err != nil {
		return nil, "", errors.Trace(err)
	}

	tails, err := terminalTailsOf(ctx, db, flowID, completed)
	if err != nil {
		return nil, "", errors.Trace(err)
	}

	// When the tails are COHORT MEMBERS (lineage_id != 0), a fan-out resolved with failures and so never reached
	// its fan-in. Rebuild the state the way the convergence would have, rather than from the tail rows - and
	// decide that from the first tail's lineage alone, before decoding, resolving or folding any tail: on a wide
	// failed fan-out that is every branch's row and the forEach array, under failStep's locks.
	//
	// Do not merge the tails here: mergeTerminalSteps bases on the FIRST tail's `state` and folds in every tail's
	// `changes`, which loses the intermediate output of every branch but one. In a multi-step branch
	// (`forEach -> Cell -> Enrich -> J`), Cell's output lives in Enrich's `state`, not in its `changes`: only the
	// first tail's state is consulted, so branch 0's Cell output rides in via the base while branches 1..N-1's is
	// dropped. The converged path (fanInRow) merges EVERY cohort member's `changes`, and so must this one, or the
	// two disagree on what a fan-out's terminal state means.
	//
	// Every step of a per-element sub-pipeline inherits the spawn's lineage, so "every cohort member" is one
	// indexed scan and it covers Cell AND Enrich, for every branch.
	//
	// The rebuild starts at the OUTERMOST cohort on the tail's lineage chain, whose spawn is on the trunk. The
	// tail may sit deep inside a nested fan-out whose inner cohort failed, and rebuilding only that inner cohort
	// would drop everything outside it - the flow's base state and every other branch at every level.
	outermost, err := e.outermostSpawn(ctx, db, shardNum, tails.baseLineage)
	if err != nil {
		return nil, "", errors.Trace(err)
	}
	var merged workflow.State
	if outermost != 0 {
		merged, err = e.mergeCohortState(ctx, db, shardNum, flowID, flowToken, outermost, graph, workflowURL)
	} else {
		// A tail outside every cohort - the ordinary completed flow, whose terminal step is downstream of every
		// fan-in - is stripped of NOTHING: every fan-in it passed already stripped its own cohort's names. Its rows
		// are still unread only when its lineage named a spawn that is gone.
		if tails.rowsSQL != "" {
			lazy := &terminalTails{}
			if err := readTailRows(ctx, db, tails.rowsSQL, flowID, lazy); err != nil {
				return nil, "", errors.Trace(err)
			}
			tails = lazy
		}
		merged, err = e.mergeTerminalSteps(ctx, db, shardNum, flowToken, tails, workflowURL, graph.Reducers())
	}
	if err != nil {
		return nil, "", errors.Trace(err)
	}

	data, err := json.Marshal(merged)
	if err != nil {
		return nil, "", errors.Trace(err)
	}
	// The final state is flattened - every ref resolved - so it holds the whole state, which can exceed what one
	// column stores though no step's row did. A permanentError, so the flow fails with an empty final state
	// (failFlowTx); a terminated flow computes none.
	if err := e.checkPayload("final state", data); err != nil {
		return nil, "", err
	}
	return data, workflowURL, nil
}

// missingSpawnLog begins the error logged when a final state's rebuild names a spawn step that is not there. A
// member's lineage names a step of its own flow, and no engine path removes some of a flow's steps and keeps the
// flow, so only a bug or a hand edit leaves one. The rebuild goes on without it rather than fail, which would fail
// every attempt to close or stop the flow.
const missingSpawnLog = "Computing final_state found a fan-out's spawn step missing"

// mergeCohortState rebuilds the state of a cohort that resolved with failures, and so never reached its fan-in.
// It runs the SAME merge fanInRow runs at a successful convergence - the spawn step's `state + changes` as
// the base, then every COMPLETED member's `changes` folded through the graph's reducers in `fan_out_ordinal,
// step_depth, step_id` order - so a fan-out's terminal state means one thing whether it converged or failed.
//
// Why the base is the SPAWN and not a tail: a branch's intermediate output lives in the NEXT step's `state`, not in
// any tail's `changes`, so merging tails alone silently drops everything but the last step of each branch (and, for
// the state half, everything but the first tail's branch). The spawn's own row is the only base that is common to
// the whole cohort, and every member's `changes` is exactly the set of per-branch outputs.
//
// Reducer ORDER matters (append/union/concat are not commutative), which is why the scan is ordered the same way
// the convergence orders it: by the branch's position in the spawn loop, not by completion order.
//
// A member contributes as it would at a convergence (cohortContributions), so an inner fan-in brings its whole
// cohort, and an inner cohort that never converged brings what its fan-in would have (simulatedFanInPart).
//
// The cohort's own per-branch bookkeeping is stripped last, exactly as fanInRow strips it, and no other cohort's:
// every inner cohort's names were already stripped from that cohort's own fold. Stripping an inner cohort's
// names HERE would hit the trunk instead, which never held them - a trunk field that shares an inner `as` name
// (`pageCount` under `forEach ... as "page"`) survives a convergence and would vanish from a failure.
func (e *Engine) mergeCohortState(ctx context.Context, db sequel.Executor, shardNum, flowID int, flowToken string, cohortSpawnID int, graph *workflow.Graph, workflowURL string) (workflow.State, error) {
	var spawnStateJSON, spawnChangesJSON, spawnRefsJSON []byte
	var spawnTask string
	err := db.QueryRowContext(ctx,
		"SELECT state, changes, state_refs, task_name FROM dwarf_steps WHERE step_id=?", cohortSpawnID,
	).Scan(&spawnStateJSON, &spawnChangesJSON, &spawnRefsJSON, &spawnTask)
	if err == sql.ErrNoRows {
		e.diags.Logger().ErrorContext(ctx, missingSpawnLog+"; the final state is empty", "shard", shardNum, "step", cohortSpawnID)
		return workflow.State{}, nil
	}
	if err != nil {
		return workflow.State{}, errors.Trace(err)
	}
	spawnState, err := workflow.NewState(spawnStateJSON)
	if err != nil {
		return workflow.State{}, errors.Trace(&permanentError{err})
	}
	spawnChanges, err := changesOf(spawnChangesJSON)
	if err != nil {
		return workflow.State{}, errors.Trace(err)
	}
	// FLATTEN: final_state is a flow-boundary value, so everything the spawn carried by reference is materialized
	// here - unlike the fan-in, which may pass a carried ref through. resolveStateRefs mutates the map in place.
	spawnRefs, err := staterefs.Parse(spawnRefsJSON)
	if err != nil {
		return workflow.State{}, errors.Trace(&permanentError{err})
	}
	if _, err := e.resolveStateRefs(ctx, db, shardNum, flowToken, spawnState, spawnRefs, nil, workflowURL); err != nil {
		return workflow.State{}, errors.Trace(err)
	}
	// The failed cohort's terminal state is built the SAME way convergence would (fanInRow): the spawn's
	// changes folded onto its state, as the base the members fold onto below.
	merged := spawnState.Clone()
	if err := merged.Apply(spawnChanges, graph.Reducers()); err != nil {
		return workflow.State{}, errors.Trace(&permanentError{err})
	}

	contributions, err := e.cohortContributions(ctx, db, shardNum, flowID, flowToken, cohortSpawnID, graph, workflowURL)
	if err != nil {
		return workflow.State{}, errors.Trace(err)
	}
	// Folded in ONE pass: a combining reducer re-encodes its accumulator, so folding per member re-encodes a
	// growing value once per member - quadratic across a wide cohort.
	if err := merged.ApplyAll(contributions, graph.Reducers()); err != nil {
		return workflow.State{}, errors.Trace(&permanentError{err})
	}
	stripForEachBookkeeping(merged, graph, spawnTask)
	return merged, nil
}

// simulatedFanInPart is what a cohort that never converged would have handed the next cohort out, had its fan-in
// fired: the same base (fanInBase), the same fold (foldCohort), the same strip of this cohort's own names, and
// the same projection the outer fold reads from a real fan-in's row (projectReduced). Only the fan-in TASK is
// missing, so nothing it would have written is.
//
// Running the fan-in's fold, strip and projection, rather than handing the members' raw contributions to the outer fold, is what
// keeps a failed nested fan-out's final_state equal to a converged one's. A member's write to its own cohort's
// `as` name projects as a delete, as it does through a real fan-in, and the strip touches this cohort's fold
// and not the trunk.
func (e *Engine) simulatedFanInPart(ctx context.Context, db sequel.Executor, shardNum, flowID int, flowToken string, spawnID int, spawnTask string, graph *workflow.Graph, workflowURL string) (workflow.Changes, error) {
	var stateJSON, changesJSON, refsJSON []byte
	err := db.QueryRowContext(ctx,
		"SELECT state, changes, state_refs FROM dwarf_steps WHERE step_id=?", spawnID,
	).Scan(&stateJSON, &changesJSON, &refsJSON)
	if err == sql.ErrNoRows {
		e.diags.Logger().ErrorContext(ctx, missingSpawnLog+"; its cohort's work is left out", "shard", shardNum, "step", spawnID)
		return workflow.Changes{}, nil
	}
	if err != nil {
		return workflow.Changes{}, errors.Trace(err)
	}
	refs, err := staterefs.Parse(refsJSON)
	if err != nil {
		return workflow.Changes{}, errors.Trace(&permanentError{err})
	}
	state, err := workflow.NewState(stateJSON)
	if err != nil {
		return workflow.Changes{}, errors.Trace(&permanentError{err})
	}
	reducers := graph.Reducers()
	changes, err := changesOf(changesJSON)
	if err != nil {
		return workflow.Changes{}, errors.Trace(err)
	}
	merged, err := e.fanInBase(ctx, db, shardNum, flowToken, state, changes, refs, reducers, workflowURL)
	if err != nil {
		return workflow.Changes{}, errors.Trace(err)
	}
	contributions, err := e.cohortContributions(ctx, db, shardNum, flowID, flowToken, spawnID, graph, workflowURL)
	if err != nil {
		return workflow.Changes{}, errors.Trace(err)
	}
	rec, err := foldCohort(merged, contributions, reducers, true)
	if err != nil {
		return workflow.Changes{}, errors.Trace(&permanentError{err})
	}
	stripForEachBookkeeping(merged, graph, spawnTask)
	part, err := projectReduced(merged, rec, reducers)
	if err != nil {
		return workflow.Changes{}, errors.Trace(&permanentError{err})
	}
	return part, nil
}

// cohortContributions returns what each member of a cohort adds to its fold, in fold order. A member
// that is an inner fan-in brings what its own cohort added (memberContribution). A member that spawned an inner
// cohort which never converged - it failed, or the flow stopped first - has no fan-in to carry that cohort's
// work, so what that fan-in would have carried follows the member's own contribution, in the place the fan-in
// step would have taken in fold order (simulatedFanInPart, at any depth).
//
// It runs only on the path that terminalizes a flow whose fan-out never converged, so reading a cohort per
// level is affordable.
func (e *Engine) cohortContributions(ctx context.Context, db sequel.Executor, shardNum, flowID int, flowToken string, cohortSpawnID int, graph *workflow.Graph, workflowURL string) ([]workflow.Changes, error) {
	type member struct {
		cohortMember
		cohortSize, arrivals, failures int
	}
	rows, err := db.QueryContext(ctx,
		"SELECT step_id, task_name, status, changes, cohort_size, cohort_arrivals, cohort_failures FROM dwarf_steps"+
			" WHERE flow_id=? AND lineage_id=? ORDER BY fan_out_ordinal, step_depth, step_id",
		flowID, cohortSpawnID,
	)
	if err != nil {
		return nil, errors.Trace(err)
	}
	var members []member
	for rows.Next() {
		var m member
		var status string
		var changesJSON []byte
		if err := rows.Scan(&m.stepID, &m.taskName, &status, &changesJSON, &m.cohortSize, &m.arrivals, &m.failures); err != nil {
			rows.Close()
			return nil, errors.Trace(err)
		}
		// Every member contributes the changes it stored, whatever its status, as a trunk step's final state keeps
		// a lost tail's. An error voids a run's writes where the run ends - a failing run stores none - so what a
		// failed, cancelled, terminated or interrupted member holds is what its runs left as facts: a retry's
		// earlier attempts, the run that interrupted, a run a Cancel covered, which genuinely ran. Do not filter
		// by status here: that voids those writes a second time, and the same work then counts on the trunk and
		// vanishes in a branch.
		m.completed = status == workflow.StatusCompleted
		var cerr error
		if m.changes, cerr = changesOf(changesJSON); cerr != nil {
			rows.Close()
			return nil, errors.Trace(cerr)
		}
		members = append(members, m)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, errors.Trace(err)
	}

	asMembers := make([]cohortMember, len(members))
	for i, m := range members {
		asMembers[i] = m.cohortMember
	}
	reducers := graph.Reducers()
	var parts map[int]workflow.Changes
	if ids := innerFanInIDs(graph, asMembers); len(ids) > 0 {
		parts, _, err = cohortParts(ctx, db, ids, reducers)
		if err != nil {
			return nil, errors.Trace(err)
		}
	}
	var contributions []workflow.Changes
	for _, m := range members {
		contribution, ok, err := memberContribution(parts[m.stepID], m.changes, reducers)
		if err != nil {
			return nil, errors.Trace(&permanentError{err})
		}
		if ok {
			contributions = append(contributions, contribution)
		}
		// A spawn's cohort exists only once the spawn completed.
		if m.completed && m.cohortSize > 0 && (m.arrivals < m.cohortSize || m.failures > 0) {
			part, err := e.simulatedFanInPart(ctx, db, shardNum, flowID, flowToken, m.stepID, m.taskName, graph, workflowURL)
			if err != nil {
				return nil, errors.Trace(err)
			}
			if part.Len() > 0 {
				contributions = append(contributions, part)
			}
		}
	}
	return contributions, nil
}

// outermostSpawn walks a step's lineage chain upward and returns the step_id of the outermost fan-out spawn whose
// cohort the step is inside (0 for a step outside any cohort). `lineage_id` names the spawn step of the cohort a
// step belongs to (0 outside any cohort), and a spawn is itself a step with its own lineage, so nested fan-outs
// form a chain. Each level costs one primary-key lookup and the chain is as deep as the graph's fan-out nesting
// (typically zero or one), on a terminal path. A spawn the chain names that is gone ends the walk at the cohort
// inside it, or at none.
func (e *Engine) outermostSpawn(ctx context.Context, db sequel.Executor, shardNum, lineageID int) (outermost int, err error) {
	seen := map[int]bool{}
	for lineageID != 0 && !seen[lineageID] {
		seen[lineageID] = true // a malformed chain must not spin
		var next int
		err := db.QueryRowContext(ctx,
			"SELECT lineage_id FROM dwarf_steps WHERE step_id=?", lineageID,
		).Scan(&next)
		if err == sql.ErrNoRows {
			e.diags.Logger().ErrorContext(ctx, missingSpawnLog+"; the state is rebuilt without its cohort", "shard", shardNum, "step", lineageID)
			return outermost, nil
		}
		if err != nil {
			return 0, errors.Trace(err)
		}
		outermost = lineageID
		lineageID = next
	}
	return outermost, nil
}

// stripForEachBookkeeping deletes the per-branch fields the engine injects into a forEach branch's state - the
// element (`<as>`) and its ordinal context (`<as>Index`, `<as>Count`) - from a materialized state map, for the
// ONE cohort spawned by spawnTask. They are a branch's private context and have no meaning once that cohort is
// behind the flow: with the Replace reducer one arbitrary branch's element would otherwise ride forward.
//
// Scoping to the spawning task is load-bearing in both directions. Do not strip every forEach in the graph: that
// (a) makes the three names of every `as` globally reserved, silently deleting a same-named field a task wrote,
// and (b) breaks nesting - at an INNER fan-in it would also delete the OUTER cohort's bookkeeping, so a step
// still inside the outer branch could no longer see which element it was working on. The names are reserved
// only WITHIN their own cohort; a workflow wanting the element past that cohort's fan-in forwards it under a different key.
//
// Applied wherever a cohort's state leaves the cohort: fanInRow (the convergence), and for a fan-out that never
// converged, mergeCohortState (its outermost cohort) and simulatedFanInPart (each inner one), so the two paths
// cannot drift on what a fan-out's state means.
//
// It returns the names it deleted, so a caller minting the stripped state can keep them from being re-emitted
// through a carried ref.
func stripForEachBookkeeping(state workflow.State, graph *workflow.Graph, spawnTask string) []string {
	if state.Len() == 0 || spawnTask == "" {
		return nil
	}
	var names []string
	for _, tr := range graph.Transitions() {
		if tr.From != spawnTask || tr.ForEach == "" || tr.As == "" {
			continue
		}
		names = append(names, tr.As, tr.As+"Index", tr.As+"Count")
	}
	state.Del(names...)
	return names
}

// completeFlow transitions a flow to completed and, for a subgraph child, revives its parked caller in the same
// transaction. stepID is the step that completed it, recorded as the step the flow stopped at, and leaseSeq the
// generation of the dispatch that completed it. errorRouted says the step took its onError edge, straight to End.
//
// A cancelling root does not complete from a step at or under its cutoff that was not error-routed: it returns a
// *completionCovered, its transaction rolled back. Such a step completed before the stops job marked it; completed, the
// root would end as though never cancelled. An error-routed step completes it: a real error that took its declared
// route to End, or the cancellation's own reroute, which would otherwise come back here and loop. Only a root needs
// this: a root-flow step above the cutoff was inserted after Cancel committed - Cancel and every root-flow insert hold
// the root's lock - so its claim read the bit and decided its coverage; and a child's steps at or under the cutoff
// have a covered caller, which takes the cancellation when the child closes.
func (e *Engine) completeFlow(ctx context.Context, shardNum int, flowID int, stepID int, leaseSeq int, flowHour int, flowToken string, errorRouted bool) (bool, error) {
	sh, err := e.db.Shard(shardNum)
	if err != nil {
		return false, errors.Trace(err)
	}
	db := sh.DB()
	var workflowURL, currentStatus string
	var finalStateJSON []byte
	var surgraphFlowID, surgraphStepID, priority, stops, cutoff int
	var cancelReason string
	var deleteOnCompletion bool
	completed, revived := false, false
	closedAs := workflow.StatusCompleted
	// diagnostics.FaultSubgraphReviveLost is consulted once per call, not per attempt of the transaction, so a single
	// fire is not spent by an attempt a lock-contention retry discards.
	reviveLostRead, reviveLost := false, false
	// Test checkpoint: a breakpoint here freezes completion just before its transaction (holding no lock, so a
	// racing Terminate can commit), letting a test drive the completeFlow-vs-Terminate race in either order.
	// Placed before the transaction, not inside, for the same SQLite-deadlock reason as
	// diagnostics.CheckpointResumeBeforeFlowWrite.
	e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointBeforeCompleteFlowWrite)
	// Medium: the final state merges the flow's tails and resolves their refs.
	dbCtx, dbCancel := e.deadlineMedium(ctx, shardNum)
	err = db.Transact(dbCtx, func(tx *sequel.Tx) error {
		completed, revived = false, false
		closedAs = workflow.StatusCompleted
		// diagnostics.FaultCompleteFlowCommit fails the flow-completion transaction after processStep has already
		// marked the terminal step completed, so the test proves the write-first ordering + recovery defer
		// keep the flow from stranding `running` with every step terminal. Non-retryable (a plain error).
		if e.diags.Seams().IsFault(diagnostics.FaultCompleteFlowCommit) {
			return errors.New("injected fault: " + diagnostics.FaultCompleteFlowCommit)
		}
		// Write-first: take the flow row's lock before computeFinalState's reads. Read-first, two concurrent
		// completions deadlock on SQLite's lock upgrade, and with the terminal step already completed nothing
		// re-dispatches it, so the flow strands running. The grab takes the lock the way lockFlowRowsSQL does: a
		// locking read on PostgreSQL and MySQL, a flip of the non-indexed `touch` elsewhere, never `updated_at`,
		// which moves only on the status transition below, so idx_dwarf_flows_status is not churned twice.
		//
		// The lock grab also reads back the surgraph linkage, the disposable flag, the priority, the stops asked of
		// the flow, its workflow URL and a root's cancel cutoff and reason - needed for the caller's revive, the atomic
		// disposable delete below, the ended counter and the close of a stopping root - and it goes out in one statement
		// batch with
		// the read of the flow's completed tails, which the final state is merged from. It stays unguarded on
		// status: the status gate is the later UPDATE, and the status read here tells a fenced step on an open flow
		// from a retry that finds the flow already closed.
		const lockedCols = "surgraph_flow_id, surgraph_step_id, delete_on_completion, status, priority, parked, workflow_url, cancel_watermark, cancel_reason"
		const lockGrab = "UPDATE dwarf_flows SET touch=1-touch"
		const lockWhere = " WHERE flow_id=?"
		batch := newTxBatch(dbCtx, tx)
		readLocked := func(res *sequel.BatchResults) error {
			// A pipelined batch scans with the PostgreSQL driver's own conversions, which do not turn a SMALLINT
			// into a bool, so the flag is scanned as the integer it is stored as.
			var disposable int
			err := res.QueryRow().Scan(&surgraphFlowID, &surgraphStepID, &disposable, &currentStatus, &priority, &stops, &workflowURL, &cutoff, &cancelReason)
			deleteOnCompletion = disposable != 0
			return errors.Trace(err)
		}
		switch tx.DriverName() {
		case "pgx":
			batch.queue(readLocked, "SELECT "+lockedCols+" FROM dwarf_flows"+lockWhere+" FOR NO KEY UPDATE", flowID)
		case "mysql", "mariadb":
			batch.queue(readLocked, "SELECT "+lockedCols+" FROM dwarf_flows"+lockWhere+" FOR UPDATE", flowID)
		case "mssql":
			batch.queue(readLocked, lockGrab+" OUTPUT INSERTED.surgraph_flow_id, INSERTED.surgraph_step_id, INSERTED.delete_on_completion, INSERTED.status, INSERTED.priority, INSERTED.parked, INSERTED.workflow_url, INSERTED.cancel_watermark, INSERTED.cancel_reason"+lockWhere, flowID)
		default:
			batch.queue(readLocked, lockGrab+lockWhere+" RETURNING "+lockedCols, flowID)
		}
		// The completing step's own fence, as the successor write's: on this dispatch's lease generation and on
		// advancing=1. processStep's completion write is not enough, because the orphan sweep can rewind the step
		// between that write and this transaction, and its replay may already be running an onError handler - a
		// stale worker completing the flow here would freeze an outcome the replay is still producing. It is
		// queued after the lock grab so the step is written under the flow-row lock, and read only for a flow
		// still open: a flow this transaction already completed (a retry after a commit that reported an error)
		// has cleared the flag, and the retry is a no-op.
		var fenced bool
		batch.queue(func(res *sequel.BatchResults) error {
			fence, err := res.Exec()
			if err != nil {
				return errors.Trace(err)
			}
			n, _ := fence.RowsAffected()
			fenced = n == 0
			return nil
		}, "UPDATE dwarf_steps SET advancing=0 WHERE step_id=? AND lease_seq=? AND advancing=1", stepID, leaseSeq)
		// The stops asked of the flow's root, by a plain read: a child's own row carries none. For a root it reads the
		// row the grab just locked, and the grab's own read decides.
		var rootStopsRead int
		var rootReason string
		batch.queue(func(res *sequel.BatchResults) error {
			err := res.QueryRow().Scan(&rootStopsRead, &rootReason)
			if err == sql.ErrNoRows {
				return nil
			}
			return errors.Trace(err)
		}, "SELECT r.parked, r.cancel_reason FROM dwarf_flows f JOIN dwarf_flows r ON r.flow_id=f.root_flow_id WHERE f.flow_id=?", flowID)
		var tails terminalTails
		queueCompletedTails(batch, flowID, &tails)
		if err := batch.flush(); err != nil {
			return err
		}
		if fenced && !workflow.IsTerminalStatus(currentStatus) {
			return errLeaseFenced
		}
		// A flow of a tree asked to terminate closes terminated, its last step having completed, as a lost flow of it
		// does (terminateLostFlowTx): no final state, the root's reason, and a child's termination delivered to its
		// caller, which its claim preempts. A root decides from the grab's own read of its row, so a mark that landed
		// before the lock is seen, and one after it waits for this close and finds the root closed; its closing
		// write clears the bits. A child decides from the plain read of its root: one completing in the instant of the
		// mark keeps its own outcome, a true one, and the root still closes terminated.
		reason := rootReason
		if surgraphFlowID == 0 {
			rootStopsRead = stops
		}
		if rootStopsRead&stopTerminate != 0 {
			parentStepID := 0
			if surgraphFlowID != 0 {
				parentStepID = surgraphStepID
			}
			loss, err := e.terminateLostFlowTx(dbCtx, tx, flowID, rootStopsRead, reason, parentStepID)
			if err != nil {
				return errors.Trace(err)
			}
			completed, closedAs, revived = loss.status != "", workflow.StatusTerminated, loss.reDispatchParent
			return nil
		}
		// A cancelling root does not complete from a step its Cancel covers, unless the step is error-routed (above).
		// Decided under the root's lock, from the bits its grab read: a Cancel either committed first and is seen, or
		// waits for this close and finds the root closed.
		if surgraphFlowID == 0 && stops&stopCancel != 0 && !errorRouted && cutoff > 0 && stepID <= cutoff && !workflow.IsTerminalStatus(currentStatus) {
			return &completionCovered{reason: cancelReason}
		}
		fs, wf, err := e.computeFinalStateFrom(dbCtx, tx, shardNum, flowID, flowToken, &tails)
		if err != nil {
			return errors.Trace(err)
		}
		finalStateJSON = fs
		workflowURL = wf
		// A DeleteOnCompletion root schedules its own deletion by stamping unpark_after_ms = deletionGrace, so
		// the janitor removes it (and its subgraph descendants, keyed on root_flow_id) after the grace window.
		// It is NOT deleted inline: the flow stays `completed` for the window so its outcome is
		// Await/Snapshot-observable (an inline delete would 404 the caller). Root-only (surgraph_flow_id=0);
		// the stamp is part of the same status transition, so unpark_after_ms > 0 always implies terminal.
		unparkAfterMs := 0
		if deleteOnCompletion && surgraphFlowID == 0 {
			unparkAfterMs = int(e.deletionGrace.Milliseconds())
		}
		res, err := tx.ExecContext(dbCtx,
			"UPDATE dwarf_flows SET status=?, final_state=?, final_state_bytes=?, unpark_after_ms=?, stopped_step_id=?, updated_at=NOW_UTC(), touch=1-touch, parked=0 WHERE flow_id=? AND status NOT IN ("+database.TerminalStatusesSQL+")",
			workflow.StatusCompleted, finalStateJSON, len(finalStateJSON), closedUnpark(stops, unparkAfterMs), stepID, flowID,
		)
		if err != nil {
			return errors.Trace(err)
		}
		if n, _ := res.RowsAffected(); n == 0 {
			// Already closed at the lock: by this transaction's own earlier commit, whose reply was lost, or by
			// terminateSubtree. Whichever closed it settled its caller in the same transaction.
			return nil
		}
		completed = true
		if surgraphFlowID == 0 {
			return nil
		}
		// The caller's revive commits with its child's completion, never after it. Its lock comes after the child's
		// flow row and step, the order terminateSubtree and Cancel's mark cross; Transact retries the deadlock
		// (TestReviveVsTerminate_Overlapping), and the mark retries its own (TestCancelMarkVsChildEnd_Overlapping).
		if !reviveLostRead {
			reviveLostRead = true
			reviveLost = e.diags.Seams().IsFault(diagnostics.FaultSubgraphReviveLost)
		}
		if reviveLost {
			return nil // the child completes without reviving its caller, the shape the wedge sweep repairs
		}
		// Test checkpoint: a breakpoint here holds the child's flow row with the caller not yet locked, so a test can
		// have the orphan sweep's termination wait on the row before the revive waits on it. On SQLite a hold here holds the
		// database's write lock, so a test holding it makes no database call until it lets go.
		e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointBeforeCallerRevive)
		revived, err = e.reviveCaller(dbCtx, tx, surgraphStepID, flowID, finalStateJSON)
		return err
	})
	err = database.Deadlined(dbCtx, err)
	dbCancel()
	if err == nil && e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultCompleteFlowCommitLost, strconv.Itoa(flowID))) {
		err = e.commitLostErr(ctx, diagnostics.FaultCompleteFlowCommitLost, strconv.Itoa(flowID))
	}
	if err != nil {
		return false, errors.Trace(err)
	}
	if !completed {
		return false, nil
	}

	e.diags.Logger().InfoContext(ctx, "Flow status transition", "flow", keys.CorrelationID(shardNum, flowHour, flowID), "to", closedAs)
	e.metricFlowClosed(ctx, workflowURL, closedAs, priority, shardNum)
	compositeID := keys.NewFlowKey(shardNum, flowHour, flowID, flowToken)

	e.signalStop(ctx, compositeID, closedAs)

	if revived {
		// A revived caller is pending and due, so its shard's next cycle finds it if the doorbell never rings.
		e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointCallerRevived)
		e.diags.Logger().DebugContext(ctx, "Resuming surgraph task after subgraph flow completion",
			"surgraphFlow", surgraphFlowID, "surgraphStep", surgraphStepID)
		e.enqueueStep(ctx, shardNum, surgraphStepID)
	}

	return true, nil
}
