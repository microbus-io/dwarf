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
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/microbus-io/dwarf/internal/cancelmarker"
	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// The stops asked of an open root, the bits of its dwarf_flows.parked: terminate the tree, cancel it, and delete it
// once it closes. A cancelling root holds its cutoff in cancel_watermark and its reason in cancel_reason.
const (
	stopTerminate = 1 << 0
	stopCancel    = 1 << 1
	stopDelete    = 1 << 2
)

// stopBackstop is how long after its walk reached a stopping tree's end the stops job walks it again, while the root
// is open: an interrupt, a backoff or a Sleep behind the walk's position waits that long for it.
const stopBackstop = 30 * time.Second

// terminatedValue marks an error as the preemption of a step under a terminating root, under cancelmarker's property.
const terminatedValue = "terminated"

// terminatedError is the error a step under a terminating root is preempted with, in place of its task's: it fails the
// step terminated, routed to no handler.
func terminatedError(reason string) error {
	msg := "flow terminated"
	if reason != "" {
		msg += ": " + reason
	}
	return errors.New("%s", msg, cancelmarker.Property, terminatedValue)
}

// isTerminatedError reports whether err is terminatedError's.
func isTerminatedError(err error) bool {
	var te *errors.TracedError
	if !errors.As(err, &te) || te == nil {
		return false
	}
	kind, _ := te.Properties[cancelmarker.Property].(string)
	return kind == terminatedValue
}

// lockRootStops takes the write lock on the root flowID's row, as lockFlowRows does, and reads the stops asked of it
// and its reason under that lock: a locking read on PostgreSQL and MySQL, the touch flip's RETURNING or OUTPUT
// elsewhere. A closing write decides from it, never from a read made before the lock: a stop's mark lands any time
// before, and the write must see it or close the root before it. found is false for a row that is gone.
func lockRootStops(ctx context.Context, tx sequel.Executor, flowID int) (stops int, reason string, found bool, err error) {
	var stmt string
	switch tx.DriverName() {
	case "pgx":
		stmt = "SELECT parked, cancel_reason FROM dwarf_flows WHERE flow_id=? FOR NO KEY UPDATE"
	case "mysql", "mariadb":
		stmt = "SELECT parked, cancel_reason FROM dwarf_flows WHERE flow_id=? FOR UPDATE"
	case "mssql":
		stmt = "UPDATE dwarf_flows SET touch=1-touch OUTPUT INSERTED.parked, INSERTED.cancel_reason WHERE flow_id=?"
	default:
		stmt = "UPDATE dwarf_flows SET touch=1-touch WHERE flow_id=? RETURNING parked, cancel_reason"
	}
	err = tx.QueryRowContext(ctx, stmt, flowID).Scan(&stops, &reason)
	if err == sql.ErrNoRows {
		return 0, "", false, nil
	}
	if err != nil {
		return 0, "", false, errors.Trace(err)
	}
	return stops, reason, true, nil
}

// rootStops reads the stops asked of the root of flowID, and its reason, with a plain read: a child's closing write
// reads them so, and keeps its own outcome when it misses a mark landing in the same instant, since its root then
// still closes terminated.
func rootStops(ctx context.Context, q sequel.Executor, flowID int) (stops int, reason string, err error) {
	err = q.QueryRowContext(ctx, "SELECT r.parked, r.cancel_reason FROM dwarf_flows f JOIN dwarf_flows r ON r.flow_id=f.root_flow_id WHERE f.flow_id=?",
		flowID).Scan(&stops, &reason)
	if err == sql.ErrNoRows {
		return 0, "", nil
	}
	return stops, reason, errors.Trace(err)
}

// cancellingNow reports whether Cancel's work on the tree of a flow of status is under way, from its root's stops and
// unpark_after_ms: the flow open, its root carrying the cancel bit without the terminate bit - a Terminate's is its
// own, and Terminating - and the stops job's work on it due. Its walk ends the work, and nothing makes it due again.
func cancellingNow(status string, rootStops, rootUnpark int) bool {
	return !workflow.IsTerminalStatus(status) && rootStops&stopCancel != 0 && rootStops&stopTerminate == 0 && rootUnpark > 0
}

// highestID reads the shard's highest id in column of table - step_id of dwarf_steps, flow_id of dwarf_flows - or 0
// for an empty table. Ids are allocated in increasing order on a shard, one writer per shard, so every id allocated
// after the read is above what it returns (TestHighestID_AnIDAllocatedAfterTheReadIsAboveIt). On PostgreSQL that holds
// only at the sequences' CACHE 1, the BIGSERIAL default: with a larger cache each session allocates from its own block.
// It takes no shared lock: on SQL Server without READ_COMMITTED_SNAPSHOT a locking MAX waits on the newest row while
// its insert is uncommitted, so it reads past locks, an uncommitted insert included - work begun before the read.
func highestID(ctx context.Context, q sequel.Executor, table, column string) (id int, err error) {
	from := table
	if q.DriverName() == "mssql" {
		from += " WITH (NOLOCK)"
	}
	var highest sql.NullInt64
	err = q.QueryRowContext(ctx, "SELECT MAX("+column+") FROM "+from).Scan(&highest)
	return int(highest.Int64), errors.Trace(err)
}

// closedUnpark is the unpark_after_ms a stopping root's closing write sets from its stops: due at once for deletion
// when it was asked to be deleted once stopped, else none. otherwise is what a root asked nothing writes.
func closedUnpark(stops, otherwise int) int {
	if stops&stopDelete != 0 {
		return 1
	}
	return otherwise
}

// stopWalkSteps is how many of a flow's steps one read of a stopping tree's walk takes.
const stopWalkSteps = 500

// stopPass is the stops job's work on one stopping tree of shard: it walks the tree's flows in flow_id order, and each
// open flow's steps in step_id order, from walk, and does what each open step needs for the stop to reach it. A step
// that dispatch would not come to on its own is made to: a sleeping or backing-off one made due, an interrupted leaf
// woken with its chain (wakeChain), and, for a Terminate, an executing one taken back from its worker; a Cancel leaves
// an executing step alone. A step pending and due is dispatch's, a parked or interrupted caller is woken by its child,
// and a closed flow is passed.
// Each write is guarded on what the walk read, so a step that moved since, or a second walker, changes nothing twice.
//
// A Cancel's walk (the cancel bit without the terminate bit) acts only on the steps the Cancel covers
// (cancelSteps), and ends by clearing the root's work (clearCancelWork). A Terminate's acts on every open step, and its
// root stays listed until it closes.
//
// Each walk has a fixed end: the shard's highest step and flow ids when it begins. A tree adding steps or children
// as fast as the walk reads them would otherwise keep it from its end. What lands past the end came after the stop was
// asked, and its claim reads the root's bits; a wait there is reached as one behind the walk's position is.
//
// The walk pages by the indexes' ids and filters after: every step and every flow it reads counts against the budget,
// a closed one included. Filtered in the query - open steps only, the next open flow - one statement could read every
// terminal row of a wide flow, or every closed child of a wide tree, before its limit, and a batch its deadline cut
// short would leave the position where it was, to read the same prefix again on every retry.
func (e *Engine) stopPass(shard int) janitor.StopPass {
	return func(ctx context.Context, root janitor.StoppingRoot, walk *janitor.StopWalk, budget int) (read int, err error) {
		terminating := root.Parked&stopTerminate != 0
		cancelling := !terminating && root.Parked&stopCancel != 0
		if !terminating && !cancelling {
			walk.Done = time.Now()
			return 0, nil
		}
		sh, err := e.db.Shard(shard)
		if err != nil {
			return 0, errors.Trace(err)
		}
		db := sh.DB()
		if walk.Flow == 0 {
			endStep, err := highestID(ctx, db, "dwarf_steps", "step_id")
			if err != nil {
				return 0, errors.Trace(err)
			}
			endFlow, err := highestID(ctx, db, "dwarf_flows", "flow_id")
			if err != nil {
				return 1, errors.Trace(err)
			}
			read += 2
			walk.Flow, walk.Step, walk.EndStep, walk.EndFlow = root.FlowID, 0, endStep, endFlow // listed, the root is open
		}
		for read < budget {
			left := budget - read
			if cancelling {
				// A page's predecessors are read after it, at most one row a step: half of what is left keeps both in it.
				// With too little left for a step and its predecessor the round ends, unless it has read nothing yet: a
				// walk always moves on.
				left /= 2
				if left == 0 {
					if read > 0 {
						return read, nil
					}
					left = 1
				}
			}
			limit := min(left, stopWalkSteps)
			steps, err := e.stoppingSteps(ctx, db, walk.Flow, walk.Step, walk.EndStep, limit)
			if err != nil {
				return read, errors.Trace(err)
			}
			read += len(steps)
			if cancelling {
				marks, err := e.cancelSteps(ctx, db, shard, root, steps)
				read += marks
				if err != nil {
					return read, errors.Trace(err)
				}
			} else if err := e.stopSteps(ctx, db, shard, steps); err != nil {
				return read, errors.Trace(err)
			}
			if len(steps) > 0 {
				walk.Step = steps[len(steps)-1].stepID
			}
			if len(steps) == limit {
				continue // the flow may hold more
			}
			// On to the tree's next open flow, a flow at a time, a closed one passed.
			for {
				var next int
				var status string
				err := db.QueryRowContext(ctx, "SELECT flow_id, status FROM dwarf_flows WHERE root_flow_id=? AND flow_id>? AND flow_id<=? ORDER BY flow_id LIMIT_OFFSET(1, 0)",
					root.FlowID, walk.Flow, walk.EndFlow).Scan(&next, &status)
				read++
				if err == sql.ErrNoRows {
					if cancelling {
						if err := e.clearCancelWork(ctx, db, root.FlowID); err != nil {
							return read, errors.Trace(err)
						}
					}
					walk.Done, walk.Flow, walk.Step = time.Now(), 0, 0
					return read, nil
				}
				if err != nil {
					return read, errors.Trace(err)
				}
				walk.Flow, walk.Step = next, 0
				if !workflow.IsTerminalStatus(status) {
					break
				}
				if read >= budget {
					walk.Step = maxStepID // the next round goes on past this closed flow
					return read, nil
				}
			}
		}
		return read, nil
	}
}

// clearCancelWork ends a Cancel's work on root: due no more, so the job lists it no more, its cancel bit and cutoff left
// where coverage reads them. It matches the root open with the cancel bit and not the terminate bit: a Terminate since
// keeps it for its own work, and a root that closed keeps the stamp its close set. Nothing makes the work due again, so
// a walk at its end clears it whenever it began: a stale walk, a janitor's from before an ownership handoff, clears work
// the current walk is also doing, and a wait begun between the two waits its time, as one begun after any walk does.
func (e *Engine) clearCancelWork(ctx context.Context, db *sequel.DB, rootID int) error {
	_, err := db.ExecContext(ctx, "UPDATE dwarf_flows SET unpark_after_ms=0 WHERE flow_id=? AND status NOT IN ("+database.TerminalStatusesSQL+")"+
		" AND (parked&"+strconv.Itoa(stopCancel)+")<>0 AND (parked&"+strconv.Itoa(stopTerminate)+")=0", rootID)
	return errors.Trace(err)
}

// maxStepID is past every step id: a walk positioned there in a flow reads none of its steps. math.MaxInt, since
// StopWalk.Step is an int on every target.
const maxStepID = math.MaxInt

// stoppingStep is one step as a stopping tree's walk read it. sleeping is a step dispatch would not reach now: due
// later, or parked asleep, which is not dispatched however long past its time until it is unparked. subgraphDone is a
// subgraph caller its child revived (subgraph_done).
type stoppingStep struct {
	stepID, flowID, hour, leaseSeq int
	status                         string
	parked, parkedChild            int
	runID                          int64
	sleeping, marked, subgraphDone bool
	predecessorID                  int
}

// stoppingSteps reads up to limit steps of flowID after the step after and at most through, in step_id order, through
// the flow index, whatever their status.
func (e *Engine) stoppingSteps(ctx context.Context, db *sequel.DB, flowID, after, through, limit int) ([]stoppingStep, error) {
	from := "dwarf_steps"
	if db.DriverName() == "mysql" || db.DriverName() == "mariadb" {
		from += " FORCE INDEX (idx_dwarf_steps_flow_id)"
	}
	rows, err := db.QueryContext(ctx, "SELECT step_id, flow_created_hour, status, parked, parked_child_flow_id, run_id, lease_seq,"+
		" CASE WHEN not_before>NOW_UTC() OR parked="+strconv.Itoa(parkedAsleep)+" THEN 1 ELSE 0 END, cancelling, subgraph_done, predecessor_id FROM "+from+
		" WHERE flow_id=? AND step_id>? AND step_id<=? ORDER BY step_id LIMIT_OFFSET(?, 0)", flowID, after, through, limit)
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer rows.Close()
	var steps []stoppingStep
	for rows.Next() {
		s := stoppingStep{flowID: flowID}
		var sleeping, marked, subgraphDone int
		if err := rows.Scan(&s.stepID, &s.hour, &s.status, &s.parked, &s.parkedChild, &s.runID, &s.leaseSeq, &sleeping, &marked, &subgraphDone, &s.predecessorID); err != nil {
			return nil, errors.Trace(err)
		}
		s.sleeping, s.marked, s.subgraphDone = sleeping != 0, marked != 0, subgraphDone != 0
		steps = append(steps, s)
	}
	return steps, errors.Trace(rows.Err())
}

// stopSteps does what each step a stopping tree's walk read needs: a sleeping step made due, an interrupted leaf woken
// with its chain, an executing step taken back. A woken leaf and a step taken back are offered to this replica's cache;
// a sleeper made due is found by its shard's next cycle.
func (e *Engine) stopSteps(ctx context.Context, db *sequel.DB, shard int, steps []stoppingStep) error {
	var sleepers []int
	var failed error
	for _, s := range steps {
		switch {
		case s.status == workflow.StatusPending && s.sleeping:
			sleepers = append(sleepers, s.stepID)
		case s.status == workflow.StatusInterrupted && s.parkedChild == 0:
			woken, err := e.wakeStoppingLeaf(ctx, db, shard, s, false)
			if err != nil {
				failed = errors.Join(failed, err)
			} else if woken {
				e.enqueueStep(ctx, shard, s.stepID)
			}
		case s.status == workflow.StatusRunning && s.parked == parkedNone:
			// Lease recovery's fence (takeBack): the run and the generation read, and a new generation, so the worker's
			// writes after it are fenced and a park it lands first wins. Its task runs on to its end or its budget.
			res, err := db.ExecContext(ctx,
				"UPDATE dwarf_steps SET status=?, lease_seq=lease_seq+1, not_before=NOW_UTC(), lease_expires=NOW_UTC(), updated_at=NOW_UTC()"+
					" WHERE step_id=? AND run_id=? AND lease_seq=? AND status='"+workflow.StatusRunning+"' AND parked=0",
				workflow.StatusPending, s.stepID, s.runID, s.leaseSeq)
			if err != nil {
				failed = errors.Join(failed, errors.Trace(err))
			} else if n, _ := res.RowsAffected(); n > 0 {
				e.enqueueStep(ctx, shard, s.stepID)
			}
		}
	}
	if err := e.makeDue(ctx, db, sleepers); err != nil {
		failed = errors.Join(failed, err)
	}
	return failed
}

// makeDue makes the pending steps of stepIDs due now, those still asleep, and unparks them: a sleeper parked for a long
// wait would otherwise stay out of dispatch until the wake job came to it, a lead before its old due time. A parked
// sleeper already past its time is asleep too - the wake job may be behind or stopped - so the stop reaches it.
func (e *Engine) makeDue(ctx context.Context, db *sequel.DB, stepIDs []int) error {
	var failed error
	for chunk := range slices.Chunk(stepIDs, database.MaxListIDs) {
		ph, args := database.IDList(chunk)
		if _, err := db.ExecContext(ctx, "UPDATE dwarf_steps SET not_before=NOW_UTC(), parked="+strconv.Itoa(parkedNone)+" SEEK_FROM(dwarf_steps, 1(step_id))"+
			" WHERE step_id IN ("+ph+") AND status='"+workflow.StatusPending+"' AND (not_before>NOW_UTC() OR parked="+strconv.Itoa(parkedAsleep)+")", args...); err != nil {
			failed = errors.Join(failed, errors.Trace(err))
		}
	}
	return failed
}

// wakeStoppingLeaf wakes an interrupted leaf of a stopping tree and its chain (wakeChain), in a transaction of its own,
// so its claim preempts it. A chain woken from its leaf up re-parks a caller only once its child holds no interrupted
// step, so every leaf of a terminating tree is woken and its chains all come down, each caller after its child. It
// reports whether it woke the leaf: one a Resume or another walker woke first matches nothing.
//
// A terminating tree's wake keeps every flow's record and every caller's prompt (keepStopped): a terminated flow names
// the interrupt it waited at. A cancelling tree's wakes only the leaves its Cancel covers, as Resume's does - a
// recovered flow runs on, and its own next interrupt must be recorded - and only while the root is not terminating,
// whose wake that is.
func (e *Engine) wakeStoppingLeaf(ctx context.Context, db *sequel.DB, shard int, s stoppingStep, cancel bool) (woken bool, err error) {
	flowIDs, stepIDs, _, err := e.surgraphChainIn(ctx, db, liveTables, shard, s.flowID, s.hour, "")
	if err != nil {
		return false, errors.Trace(err)
	}
	var chain interruptChain
	for _, id := range flowIDs {
		chain.flows = append(chain.flows, id.(int))
	}
	for _, id := range stepIDs {
		chain.callers = append(chain.callers, id.(int))
	}
	rootWhere, keepStopped := "status NOT IN ("+database.TerminalStatusesSQL+")", true
	if cancel {
		rootWhere, keepStopped = rootWhere+" AND (parked&"+strconv.Itoa(stopTerminate)+")=0", false
	}
	err = db.Transact(ctx, func(tx *sequel.Tx) error {
		return e.wakeChain(ctx, tx, chain, s.stepID, s.leaseSeq, emptyJSON, rootWhere, keepStopped)
	})
	if errors.Is(err, errResumeLost) {
		return false, nil
	}
	return err == nil, errors.Trace(err)
}

// cancelSteps wakes the waits a cancelling tree's walk read that its Cancel covers, and does nothing else: a covered
// sleeping step made due, a covered interrupted leaf woken with its chain, each then preempted at its claim. A step
// executing is never touched - Cancel is graceful, so its task runs to its end, and the step after it is covered at
// its claim - and a parked caller is covered by its claim when its child revives it. An uncovered step is left alone:
// a handler that caught the cancellation keeps its own sleep, and its own interrupt waits for its human. A woken leaf
// is offered to this replica's cache; a sleeper made due is found by its shard's next cycle.
//
// A subgraph caller its child revived is left to wait too, covered or not: its claim runs its task again, held (the
// one covered step that is not preempted), and a revived caller waits only on a Redeliver's backoff or on a
// take-back's rerun time (rerunAfterSQL), behind a host call that may still be running. Made due, the two runs would overlap. The
// terminate path makes it due, since its claim preempts it before any host call (makeDue).
//
// The predecessors whose marks decide the steps' coverage are read once a page, each once: the successors of a step
// running at the Cancel - a fan-out's branches asleep, say - all inherit from it. It returns how many rows those reads
// read.
func (e *Engine) cancelSteps(ctx context.Context, db *sequel.DB, shard int, root janitor.StoppingRoot, steps []stoppingStep) (reads int, err error) {
	var waiting []stoppingStep
	var predecessors []int
	asked := map[int]bool{}
	for _, s := range steps {
		sleeping := s.status == workflow.StatusPending && s.sleeping && !s.subgraphDone
		leaf := s.status == workflow.StatusInterrupted && s.parkedChild == 0
		if !sleeping && !leaf {
			continue
		}
		waiting = append(waiting, s)
		if !s.marked && s.stepID > root.Cutoff && s.predecessorID > 0 && s.predecessorID <= root.Cutoff && !asked[s.predecessorID] {
			asked[s.predecessorID] = true
			predecessors = append(predecessors, s.predecessorID)
		}
	}
	marked, reads, err := stepsMarked(ctx, db, predecessors)
	if err != nil {
		return reads, errors.Trace(err)
	}
	var sleepers []int
	var failed error
	for _, s := range waiting {
		covered := s.marked
		if !covered {
			covered, _ = coveredByCutoff(root.Cutoff, s.stepID, s.predecessorID, func() (bool, error) { return marked[s.predecessorID], nil })
		}
		switch {
		case !covered:
		case s.status == workflow.StatusPending:
			sleepers = append(sleepers, s.stepID)
		default:
			woken, err := e.wakeStoppingLeaf(ctx, db, shard, s, true)
			if err != nil {
				failed = errors.Join(failed, err)
			} else if woken {
				e.enqueueStep(ctx, shard, s.stepID)
			}
		}
	}
	if err := e.makeDue(ctx, db, sleepers); err != nil {
		failed = errors.Join(failed, err)
	}
	return reads, failed
}
