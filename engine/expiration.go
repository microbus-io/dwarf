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
	"net/http"
	"strconv"
	"time"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// SetFlowExpiration sets how long a flow may stay open, that is running or interrupted, before the engine terminates
// it. The default is 0, which never does. It is a safeguard against forgotten flows, not a deadline for a single one.
//
// A flow that is still open at the age of d, counted from its creation, is terminated with its subgraphs, as Terminate
// does. Its TerminateReason says that it expired, unless a caller had already terminated it with another reason. A flow
// made by Continue or Fork counts from its own creation, and a subgraph has no age of its own: it ends with the flow
// that called it.
//
// The engine checks every hour, or every half of d if that is shorter, but at least a minute apart. A flow can
// therefore stay open that much longer than d.
//
// An expired flow is deleted rather than archived. For up to a few minutes after it closes, Snapshot and Await still
// return its terminated outcome, and then a 404.
//
// Replicas that run a shard's tasks apply its expiration, so use the same value on every replica that shares the
// database. It returns a 400 if d is negative, and a positive d under a millisecond counts as one. Call it before
// Startup. While Startup runs, once the engine has started, or after Shutdown, it returns a 409.
func (e *Engine) SetFlowExpiration(d time.Duration) error {
	if err := e.lockConfig("flow expiration"); err != nil {
		return err
	}
	defer e.configMu.Unlock()
	if d < 0 {
		return errors.New("flow expiration must not be negative", http.StatusBadRequest)
	}
	e.flowExpiration = d
	return nil
}

// expirationReason is the TerminateReason of a flow the expiration pass ended.
func expirationReason(d time.Duration) string {
	return "expired: still running or interrupted after the flow expiration (" + d.String() + ")"
}

// expirePass asks, on a shard this replica dispatches, the roots that have not closed and were created longer than
// the flow expiration ago to terminate, walking the flows after the flow_id after (expireRoot): each is marked to be
// deleted once it closes, so fast and sweep deletion delete the tree rather than archive it. It returns the flow_id the
// next pass goes on after - 0 once the walk has swept the shard - and whether it made progress: marked a root, or
// stopped at its budget.
// The janitor's expiration job runs it, under a turn on the shard, and keeps the position.
//
// It reads no index of its own: flow_id is assigned in creation order, and every flow
// row's created_at is the column default (Fork's flows and Continue's included), so the oldest flows by id are
// the oldest by creation, and the walk stops at the first row that has not expired - one row when none has. Ids
// are assigned, and created_at stamped, at different moments of a flow's insert - as long as a Fork's transaction
// takes, on PostgreSQL, whose NOW() is the transaction's start - which a lifetime of hours or days does not see. An index on (status, created_at)
// would cost an entry, and its WAL, on every flow insert and status change.
//
// A pass reads no page and starts no termination once it has run expireBudget, after its first page and its first
// termination, so a backlog - expiration turned on over months of abandoned flows, or a long run of closed flows
// waiting for archiving - drains over several passes, each on a turn of its own, rather than holding one turn
// unbounded. Each pass goes on from where the last stopped: from the oldest, a prefix larger than one budget would cost
// every pass its whole budget and never reach an expired root behind it. A walk that reaches a flow that has not
// expired, or the newest flow, has swept the shard, and the next pass starts again from the oldest. Two dispatchers of
// a shard may meet on a root; the later finds it marked and does nothing. A root still draining from an earlier
// pass's mark is not counted again. A root whose mark fails is logged and passed over, and retried by the next
// sweep.
func (e *Engine) expirePass(ctx context.Context, shard, after int) (next int, progress bool) {
	start := time.Now()
	reason := expirationReason(e.flowExpiration)
	ended, attempts, pages := 0, 0, 0
	defer func() { e.metricFlowsExpired(ctx, shard, ended) }()
	sh, err := e.db.Shard(shard)
	if err != nil {
		e.logExpireError(ctx, "Expiring flows; the next pass retries", "shard", shard, "error", err)
		return after, false
	}
	db := sh.DB()
	overBudget := func() bool {
		if time.Since(start) < e.expireBudget {
			return false
		}
		e.diags.Logger().InfoContext(ctx, "Expiring flows: the pass reached its time budget; the next pass goes on",
			"shard", shard, "expired", ended, "budget", e.expireBudget)
		return true
	}
	for {
		// Checked per page as well as per root: a page holding no open root - closed flows waiting for archiving, a
		// large tree's subgraph children - would otherwise walk on past the budget, and past a stop.
		if ctx.Err() != nil {
			e.logExpireError(ctx, "Expiring flows ran past the pass's deadline; the next pass goes on", "shard", shard)
			return after, false
		}
		if pages > 0 && overBudget() {
			return after, true
		}
		roots, last, swept, err := e.expiredPage(ctx, db, after)
		if err != nil {
			e.logExpireError(ctx, "Expiring flows; the next pass retries", "shard", shard, "error", err)
			return after, ended > 0
		}
		pages++
		for _, r := range roots {
			// A stop before a root leaves the position just short of it, never past the rest of the page.
			if ctx.Err() != nil {
				e.logExpireError(ctx, "Expiring flows ran past the pass's deadline; the next pass goes on", "shard", shard)
				return r.flowID - 1, false
			}
			if attempts > 0 && overBudget() {
				return r.flowID - 1, true
			}
			attempts++
			after = r.flowID
			done, err := e.expireRoot(ctx, db, r.flowID, reason)
			if err != nil {
				if ctx.Err() == nil {
					e.metricExpireFailed(ctx, shard)
				}
				e.logExpireError(ctx, "Expiring flows: terminating an expired flow; the next sweep retries", "shard", shard,
					"flow", keys.CorrelationID(shard, r.hour, r.flowID), "error", err)
				continue
			}
			if done {
				ended++
			}
		}
		if swept {
			return 0, ended > 0
		}
		after = last
	}
}

// expireRoot asks the root flowID to terminate and to be deleted once it closes, as Terminate marks a root with the
// delete-once-stopped bit beside: the tree drains through dispatch, and its closing write makes it due for deletion
// rather than archiving. A root a caller already terminated takes the delete bit too, so it is deleted when it
// closes; its reason is the caller's. It reports whether this mark set a bit - a root marked by an earlier pass and
// still draining is not counted again.
func (e *Engine) expireRoot(ctx context.Context, db *sequel.DB, flowID int, reason string) (marked bool, err error) {
	if e.diags.Seams().IsFault(diagnostics.FaultExpireTerminate) {
		return false, errors.New("injected fault: " + diagnostics.FaultExpireTerminate)
	}
	const both = stopTerminate | stopDelete
	var n int64
	err = db.Transact(ctx, func(tx *sequel.Tx) error {
		// cancel_reason and parked are assigned in that order: MySQL evaluates SET assignments left to right, and the
		// reason reads the bits as they were.
		res, err := tx.ExecContext(ctx,
			"UPDATE dwarf_flows SET cancel_reason=CASE WHEN (parked&"+strconv.Itoa(stopTerminate)+")=0 THEN ? ELSE cancel_reason END,"+
				" unpark_after_ms=1, touch=1-touch, parked=parked|"+strconv.Itoa(both)+
				" WHERE flow_id=? AND surgraph_flow_id=0 AND status NOT IN ("+database.TerminalStatusesSQL+") AND (parked&"+strconv.Itoa(both)+")<>"+strconv.Itoa(both),
			reason, flowID)
		if err != nil {
			return errors.Trace(err)
		}
		n, _ = res.RowsAffected()
		return nil
	})
	return n > 0, errors.Trace(err)
}

// expiredRoot is a root the expiration pass terminates.
type expiredRoot struct {
	flowID, hour int
	token        string
}

// expiredPage reads the page of flow rows after flowID after, in flow_id order, up to the first that has not expired,
// and returns the open roots among them, the last id it read (0 for none), and whether the walk has swept the shard:
// it reached a row that has not expired, or read fewer rows than a page, the newest flow included. Closed flows
// waiting for archiving, subgraph children - ended with their roots - and roots an earlier pass marked, still
// draining, are passed over: their mark would match nothing, for a transaction of its own each, every sweep.
func (e *Engine) expiredPage(ctx context.Context, db *sequel.DB, after int) (roots []expiredRoot, last int, swept bool, err error) {
	// ORDER BY flow_id is REQUIRED: LIMIT_OFFSET is OFFSET/FETCH on SQL Server, which needs one. The age is compared
	// on the database clock, never bound as a Go time.
	rows, err := db.QueryContext(ctx, "SELECT flow_id, flow_token, created_hour, status, surgraph_flow_id, parked,"+
		" CASE WHEN created_at<=DATE_ADD_MILLIS(NOW_UTC(), ?) THEN 1 ELSE 0 END"+
		" FROM dwarf_flows WHERE flow_id>? ORDER BY flow_id LIMIT_OFFSET(?, 0)",
		-max(e.flowExpiration.Milliseconds(), 1), after, e.expirePage)
	if err != nil {
		return nil, 0, false, errors.Trace(err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var r expiredRoot
		var status string
		var surgraphFlowID, stops, expired int
		if err := rows.Scan(&r.flowID, &r.token, &r.hour, &status, &surgraphFlowID, &stops, &expired); err != nil {
			return nil, 0, false, errors.Trace(err)
		}
		if expired == 0 {
			return roots, last, true, nil
		}
		n++
		last = r.flowID
		const both = stopTerminate | stopDelete
		if surgraphFlowID == 0 && (status == workflow.StatusRunning || status == workflow.StatusInterrupted) && stops&both != both {
			roots = append(roots, r)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, false, errors.Trace(err)
	}
	return roots, last, n < e.expirePage, nil
}

// logExpireError logs a failure of the expiration pass and reports it as its janitor job's - unless the pass's ctx was
// cancelled: a stop is no failure. A pass its shard deadline ended is one.
func (e *Engine) logExpireError(ctx context.Context, msg string, args ...any) {
	if ctx.Err() != nil && !database.IsShardDeadline(context.Cause(ctx)) {
		return
	}
	e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointJanitorFailed)
	e.diags.Logger().ErrorContext(ctx, msg, args...)
}
