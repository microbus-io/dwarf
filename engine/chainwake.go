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
	"time"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// interruptChain is an interrupted leaf's surgraph chain, from the leaf up: flows[0] is the leaf's flow and the root
// is last; callers[i] is the step of flows[i+1] that called flows[i], so there is one caller fewer than flows.
type interruptChain struct {
	flows   []int
	callers []int
}

// chainOf is the chain of an interrupted leaf from the walk up from its flow (surgraphChain).
func chainOf(flowIDs, callerIDs []any) (chain interruptChain) {
	for _, id := range flowIDs {
		chain.flows = append(chain.flows, id.(int))
	}
	for _, id := range callerIDs {
		chain.callers = append(chain.callers, id.(int))
	}
	return chain
}

// nextInterruptedSQL reads a flow's earliest interrupted step, Snapshot's order, through idx_dwarf_steps_interrupted:
// the stops job's walk wakes every interrupted leaf of a wide flow, one wake at a time, and read through the flow
// index each lookup would read every step of the flow. The status is a literal, as a partial index needs.
const nextInterruptedSQL = "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND status='" + workflow.StatusInterrupted + "' ORDER BY updated_at, step_id LIMIT_OFFSET(1, 0)"

// nextInterruptedMySQL is nextInterruptedSQL on MySQL and MariaDB, which have no partial index: their
// idx_dwarf_steps_interrupted is (interrupted_flow_id, interrupted_at), a flow's interrupted steps under its id, in the
// order updated_at gives them. Every read of interrupted steps there names the index: nearly every step is under
// interrupted_flow_id's 0, so the statistics can price a read by it at the table, and the server then reads the table.
const nextInterruptedMySQL = "SELECT step_id FROM dwarf_steps FORCE INDEX (idx_dwarf_steps_interrupted) WHERE interrupted_flow_id=? ORDER BY interrupted_at, step_id LIMIT_OFFSET(1, 0)"

// nextInterruptedFor is the read of a flow's earliest interrupted step on driver.
func nextInterruptedFor(driver string) string {
	if driver == "mysql" || driver == "mariadb" {
		return nextInterruptedMySQL
	}
	return nextInterruptedSQL
}

// noInterrupt is interrupted_at's value on a step that is not interrupted: the column's default. Every write that
// takes a step out of interrupted writes it and interrupted_flow_id's 0 (noInterruptSQL), and the interrupt writes
// the step's flow_id and NOW_UTC() beside updated_at.
var noInterrupt = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)

// noInterruptSQL returns the assignments of a step that is not interrupted on driver, holding one placeholder, and
// the argument to bind to it.
func noInterruptSQL(driver string) (set string, arg string) {
	expr, arg := database.SQLTime(driver, noInterrupt)
	return "interrupted_flow_id=0, interrupted_at=" + expr, arg
}

// wakeChain wakes an interrupted leaf and, from it up, the callers its interrupt flipped interrupted, in tx: the leaf
// to pending with resumeData, fenced on leafLeaseSeq, the generation the query that selected it read. rootWhere is the
// condition the root's row must meet under its lock (a status guard). A leaf no longer interrupted under that
// generation, or a root that fails rootWhere, ends the wake with errResumeLost, and the caller rolls back.
//
// A caller is re-parked on its child - running, parkedSubgraph - only once the child holds no interrupted step, and a
// flow is flipped running only once it holds none: an interrupt still waiting below a shared caller keeps that caller,
// and every flow above it, interrupted, which a Resume of it requires of the root. Re-parking every caller of the chain
// instead leaves the root running with a leaf still waiting on its human, and every later Resume a 409.
//
// The steps are written before the flows, the order an interrupt takes the same rows in: every step of the chain is
// locked by the first statement, then the root's row. A concurrent interrupt or wake through a shared caller waits at
// that caller, so each flow's interrupted steps are read with nothing on the chain changing under the read.
//
// A caller left interrupted keeps a prompt that still waits: its interrupt_payload is set to the payload of
// the step its child flow now records it stopped at, bottom-up, so Snapshot of the root reports the interrupt still
// waiting, never the one this wake answered.
//
// keepStopped is a terminating tree's wake, which no Resume follows: every flow keeps the step it records it stopped
// at, and every caller its prompt, so a flow the drain closes still names the interrupt it waited at
// (FlowSummary.StoppedTaskName), and Snapshot shows the prompt until the close.
func (e *Engine) wakeChain(ctx context.Context, tx *sequel.Tx, chain interruptChain, leafStepID, leafLeaseSeq int, resumeData []byte, rootWhere string, keepStopped bool) error {
	root := chain.flows[len(chain.flows)-1]
	stepIDs := make([]any, 0, len(chain.callers)+1)
	stepIDs = append(stepIDs, leafStepID)
	for _, c := range chain.callers {
		stepIDs = append(stepIDs, c)
	}
	// One statement over the whole chain, at most maxDepth+1 steps, ids ascending, as handleInterrupt's: it locks
	// every step of the chain before the root's row, whether or not it clears the prompts.
	ph, ids := inList(lockOrder(stepIDs))
	clear, clearArgs := "interrupt_payload=?, interrupt_payload_bytes=?", []any{emptyJSON, len(emptyJSON)}
	if keepStopped {
		clear, clearArgs = "interrupt_payload_bytes=interrupt_payload_bytes", nil
	}
	tx.ExecContext(ctx, "UPDATE dwarf_steps SET "+clear+" SEEK_FROM(dwarf_steps, 1(step_id)) WHERE step_id IN ("+ph+")",
		append(clearArgs, ids...)...)

	// The leaf flip is the wake's claim on the interrupt it selected. The status alone does not name the interrupt: a
	// flow.Retry re-runs the same row and can interrupt it again, and an unfenced flip would hand this wake's data to
	// that later prompt. Nor does the selection prove the step a leaf: Resume reads the tree's flows and its
	// interrupted steps in two queries, so a child read running and interrupting before the second leaves its caller
	// selected as a leaf. Only a leaf owns no park (parked_child_flow_id=0, which the interrupt leaves as the spawn
	// wrote it on every caller); a caller flipped pending would run while its child still waits.
	unset, noInterruptArg := noInterruptSQL(tx.DriverName())
	res, err := tx.ExecContext(ctx, "UPDATE dwarf_steps SET status=?, resume_data=?, resume_data_bytes=?, redeliveries=0, not_before=NOW_UTC(), lease_expires=NOW_UTC(), updated_at=NOW_UTC(), "+unset+
		" WHERE step_id=? AND status='"+workflow.StatusInterrupted+"' AND lease_seq=? AND parked_child_flow_id=0",
		workflow.StatusPending, resumeData, len(resumeData), noInterruptArg, leafStepID, leafLeaseSeq)
	if err != nil {
		return errors.Trace(err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return errResumeLost
	}
	// The root's row is the serialization point with whatever closes the tree: a zero-row match means it no longer
	// meets rootWhere, and the wake must not report success for writes that took no effect.
	n, err := lockFlowRows(ctx, tx, "flow_id=? AND "+rootWhere, root)
	if err != nil {
		return errors.Trace(err)
	}
	if n == 0 {
		return errResumeLost
	}

	nextInterrupted := nextInterruptedFor(tx.DriverName())
	for i, flowID := range chain.flows {
		// The flow's earliest interrupted step, Snapshot's order: none flips the flow running, one is what the flow now
		// records it stopped at, and ends the walk.
		var next int
		err := tx.QueryRowContext(ctx, nextInterrupted, flowID).Scan(&next)
		if err != nil && err != sql.ErrNoRows {
			return errors.Trace(err)
		}
		if next != 0 {
			if keepStopped {
				return nil
			}
			if _, err := tx.ExecContext(ctx, "UPDATE dwarf_flows SET stopped_step_id=?, touch=1-touch WHERE flow_id=? AND status='"+workflow.StatusInterrupted+"'",
				next, flowID); err != nil {
				return errors.Trace(err)
			}
			return errors.Trace(e.repointPrompts(ctx, tx, chain, i))
		}
		stopped := ", stopped_step_id=0"
		if keepStopped {
			stopped = ""
		}
		if _, err := tx.ExecContext(ctx, "UPDATE dwarf_flows SET status=?"+stopped+", updated_at=NOW_UTC(), touch=1-touch WHERE flow_id=? AND status='"+workflow.StatusInterrupted+"'",
			workflow.StatusRunning, flowID); err != nil {
			return errors.Trace(err)
		}
		if i == len(chain.callers) {
			return nil // the root
		}
		// Re-parked on the child that owns its park: the interrupt left parked_child_flow_id as the spawn wrote it.
		if _, err := tx.ExecContext(ctx, "UPDATE dwarf_steps SET status=?, parked=?, updated_at=NOW_UTC(), "+unset+" WHERE step_id=? AND status='"+workflow.StatusInterrupted+"'"+parkOwnerGuard,
			workflow.StatusRunning, parkedSubgraph, noInterruptArg, chain.callers[i], flowID); err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

// repointPrompts gives each caller of chain from callers[from] up the payload of the step its child flow records it
// stopped at, bottom-up, so each reads the payload its child's next prompt has by the time the caller above reads it.
// A caller and its child flow's recorded step are never in one table read, so MySQL's refusal of a subquery on an
// UPDATE's own table does not arise: the payload is read, then bound.
func (e *Engine) repointPrompts(ctx context.Context, tx *sequel.Tx, chain interruptChain, from int) error {
	for i := from; i < len(chain.callers); i++ {
		var payload []byte
		err := tx.QueryRowContext(ctx,
			"SELECT s.interrupt_payload FROM dwarf_flows f JOIN dwarf_steps s ON s.step_id=f.stopped_step_id WHERE f.flow_id=?",
			chain.flows[i]).Scan(&payload)
		if err == sql.ErrNoRows {
			payload = emptyJSON
		} else if err != nil {
			return errors.Trace(err)
		}
		if _, err := tx.ExecContext(ctx, "UPDATE dwarf_steps SET interrupt_payload=?, interrupt_payload_bytes=? WHERE step_id=?",
			payload, len(payload), chain.callers[i]); err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}
