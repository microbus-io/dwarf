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
// woken with its chain (wakeChain), an executing one taken back from its worker. A step pending and due is dispatch's,
// a parked or interrupted caller is woken by its child, and a closed flow is passed. Each write is guarded on what the
// walk read, so a step that moved since, or a second walker, changes nothing twice.
//
// The walk pages by the indexes' ids and filters after: every step and every flow it reads counts against the budget,
// a closed one included. Filtered in the query - open steps only, the next open flow - one statement could read every
// terminal row of a wide flow, or every closed child of a wide tree, before its limit, and a batch its deadline cut
// short would leave the position where it was, to read the same prefix again on every retry.
func (e *Engine) stopPass(shard int) janitor.StopPass {
	return func(ctx context.Context, root janitor.StoppingRoot, walk *janitor.StopWalk, budget int) (read int, err error) {
		if root.Parked&stopTerminate == 0 {
			walk.Done = time.Now()
			return 0, nil
		}
		sh, err := e.db.Shard(shard)
		if err != nil {
			return 0, errors.Trace(err)
		}
		db := sh.DB()
		if walk.Flow == 0 {
			walk.Flow, walk.Step = root.FlowID, 0 // listed, the root is open
		}
		for read < budget {
			limit := min(budget-read, stopWalkSteps)
			steps, err := e.stoppingSteps(ctx, db, walk.Flow, walk.Step, limit)
			if err != nil {
				return read, errors.Trace(err)
			}
			read += len(steps)
			if err := e.stopSteps(ctx, db, shard, steps); err != nil {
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
				err := db.QueryRowContext(ctx, "SELECT flow_id, status FROM dwarf_flows WHERE root_flow_id=? AND flow_id>? ORDER BY flow_id LIMIT_OFFSET(1, 0)",
					root.FlowID, walk.Flow).Scan(&next, &status)
				read++
				if err == sql.ErrNoRows {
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

// maxStepID is past every step id: a walk positioned there in a flow reads none of its steps. math.MaxInt, since
// StopWalk.Step is an int on every target.
const maxStepID = math.MaxInt

// stoppingStep is one step as a stopping tree's walk read it.
type stoppingStep struct {
	stepID, flowID, hour, leaseSeq int
	status                         string
	parked, parkedChild            int
	runID                          int64
	sleeping                       bool
}

// stoppingSteps reads up to limit steps of flowID after the step after, in step_id order, through the flow index,
// whatever their status.
func (e *Engine) stoppingSteps(ctx context.Context, db *sequel.DB, flowID, after, limit int) ([]stoppingStep, error) {
	from := "dwarf_steps"
	if db.DriverName() == "mysql" || db.DriverName() == "mariadb" {
		from += " FORCE INDEX (idx_dwarf_steps_flow_id)"
	}
	rows, err := db.QueryContext(ctx, "SELECT step_id, flow_created_hour, status, parked, parked_child_flow_id, run_id, lease_seq,"+
		" CASE WHEN not_before>NOW_UTC() THEN 1 ELSE 0 END FROM "+from+
		" WHERE flow_id=? AND step_id>? ORDER BY step_id LIMIT_OFFSET(?, 0)", flowID, after, limit)
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer rows.Close()
	var steps []stoppingStep
	for rows.Next() {
		s := stoppingStep{flowID: flowID}
		var sleeping int
		if err := rows.Scan(&s.stepID, &s.hour, &s.status, &s.parked, &s.parkedChild, &s.runID, &s.leaseSeq, &sleeping); err != nil {
			return nil, errors.Trace(err)
		}
		s.sleeping = sleeping != 0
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
			woken, err := e.wakeStoppingLeaf(ctx, db, shard, s)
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
	for chunk := range slices.Chunk(sleepers, database.MaxListIDs) {
		ph, args := database.IDList(chunk)
		if _, err := db.ExecContext(ctx, "UPDATE dwarf_steps SET not_before=NOW_UTC() SEEK_FROM(dwarf_steps, 1(step_id))"+
			" WHERE step_id IN ("+ph+") AND status='"+workflow.StatusPending+"' AND not_before>NOW_UTC()", args...); err != nil {
			failed = errors.Join(failed, errors.Trace(err))
		}
	}
	return failed
}

// wakeStoppingLeaf wakes an interrupted leaf of a stopping tree and its chain (wakeChain), in a transaction of its own,
// so its claim preempts it. A chain woken from its leaf up re-parks a caller only once its child holds no interrupted
// step, so every leaf of a terminating tree is woken and its chains all come down, each caller after its child. It
// reports whether it woke the leaf: one a Resume or another walker woke first matches nothing.
func (e *Engine) wakeStoppingLeaf(ctx context.Context, db *sequel.DB, shard int, s stoppingStep) (woken bool, err error) {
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
	err = db.Transact(ctx, func(tx *sequel.Tx) error {
		return e.wakeChain(ctx, tx, chain, s.stepID, s.leaseSeq, emptyJSON, "status NOT IN ("+database.TerminalStatusesSQL+")", true)
	})
	if errors.Is(err, errResumeLost) {
		return false, nil
	}
	return err == nil, errors.Trace(err)
}
