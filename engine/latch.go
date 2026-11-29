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
	"maps"
	"slices"
	"time"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/internal/latch"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
)

const (
	// latchResolveChunk caps how many flow ids ride in one IN list: a length database.IDList pads to, well under
	// its MaxListIDs, so one slow shard's statement does not carry every awaiter on the replica.
	latchResolveChunk = 500
	// flowUnresolved releases a caller parked on a key that names no row. It is NOT a flow status and never
	// reaches one: the woken caller reads the flow and reports the not-found it finds. It only has to be a
	// value no real status collides with, since a release is what carries meaning here, not its content.
	flowUnresolved = "unresolved"
)

// latchBoard is the board a caller waiting on flowKey parks on: the one for the shard the key names, or nil
// when it names no open shard. Each shard has its own board and detector so that a stalled shard holds only
// its own awaiters, never the others' (TestLatch_StalledShardHoldsOnlyItsOwnAwaiters).
func (e *Engine) latchBoard(flowKey string) *latch.Board {
	shard, _, _, _, err := keys.ParseFlowKey(flowKey)
	if err != nil {
		return nil
	}
	if a := e.actorsOn(shard); a != nil {
		return a.latch
	}
	return nil
}

// latchLoop drives one shard's Await latch detector. One pass asks the shard which parked flows have
// settled; with nobody awaiting it asks nothing, so an engine whose host never calls Await pays only the
// ticker.
//
// The sweep is what makes a CROSS-REPLICA stop observable: this replica's own stops reach a waiter through
// signalStop the instant they commit, but a flow finished by a peer is visible only in the shared
// database. Its cost scales with concurrent AWAITERS, not with step throughput - which is what lets the
// cadence stay tight without tracking how fast the engine is running.
//
// It ends on ctx, which drainRuntime cancels, abandoning a sweep in flight: a sweep only reads, and a chunk it
// could not finish settles nothing.
func (e *Engine) latchLoop(ctx context.Context, shard int, board *latch.Board) {
	ticker := time.NewTicker(e.latchSweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		// The pass has already dealt with whatever failed - a chunk that could not answer is simply asked
		// again next tick - so the error is a log line, never a reason to stop sweeping.
		if r := board.Sweep(ctx); r.Err != nil && ctx.Err() == nil {
			e.diags.Logger().ErrorContext(ctx, "Await latch sweep", "shard", shard, "keys", r.Latched, "error", r.Err)
		}
	}
}

// resolveStoppedFlows is one shard's latch board resolver: given the flow keys callers are parked on there,
// it reports the ones that have SETTLED. A key it omits stays parked, so a chunk that failed to answer and a
// flow that is still running are both simply left for the next pass.
//
// Settled covers two outcomes, and reporting both is what lets a caller park without reading first:
//
//   - The flow reached a stopped status; the key resolves to it.
//   - The key resolves to NO row (deleted, or a wrong/forged id or token). It is reported as
//     flowUnresolved, and the woken caller's own read turns that into the not-found it deserves. Without
//     this, a key that names nothing would hold its caller until the caller's deadline, since a row that
//     does not exist can never change status.
//
// Four shapes matter here:
//
//   - ONE LOOKUP PER PASS, not per key (chunked at latchResolveChunk), so the queries a pass costs do not
//     grow with the awaiters.
//   - A RECENT-STOP PRE-SCAN settles keys without naming them, shrinking the IN list to what it could not
//     answer. Optimization only - it never resolves a key as absent.
//   - The status filter is applied IN GO, not in the WHERE clause. Binding a status defeats the filtered
//     index on the other dialects, and the rows are already in hand.
//   - A FAILED CHUNK IS NOT A FAILED PASS. Whatever the other chunks resolved is returned alongside the
//     error. This is also why "no row came back" may be read as absence only for a chunk that FULLY
//     succeeded - on a failed chunk every row is missing, and calling those keys unresolved would 404
//     existing flows on a blip.
func (e *Engine) resolveStoppedFlows(ctx context.Context, shard int, flowKeys []string) (map[string]string, error) {
	// Nothing is indexed but the key itself: it already carries its flow id and its token
	// (keys.ParseFlowKey), and the token is what makes a row the caller's - two keys can name one flow_id
	// when a caller holds a stale or forged token, and resolving on flow_id alone would answer a caller that
	// does not hold the capability.
	settled := map[string]string{}
	wanted := map[string]bool{}
	for _, flowKey := range flowKeys {
		keyShard, _, _, _, err := keys.ParseFlowKey(flowKey)
		if err != nil || keyShard != shard {
			// Names no row on this shard, so no query can settle it and no waiting can improve it.
			settled[flowKey] = flowUnresolved
			continue
		}
		wanted[flowKey] = true
	}
	if len(wanted) == 0 {
		return settled, nil
	}
	sh, err := e.db.Shard(shard)
	if err != nil {
		return settled, errors.Trace(err)
	}
	db := sh.DB()
	var failures []error
	fail := func(err error) {
		failures = append(failures, errors.New("shard %d: %w", shard, err))
	}

	// This pass takes a turn on the shard it is about to read, so a background sweep queues for its
	// connections like any other caller instead of taking them from work already under way.
	ctx, doneTurn := e.dbTurn(ctx, shard)
	defer doneTurn()
	// The pass's lookups grow with the keys parked on the shard, across flows. The pre-scan below has a short
	// deadline of its own inside this one: it is optional, and one that stalls must leave the lookups their time.
	ctx, endPass := sh.DeadlineLong(ctx)
	defer endPass()

	// A key parked on a running flow cannot have moved, so most of the lookup's binds below re-ask about
	// rows that did not change. This scan settles the only ones that CAN have - the flows stopped inside
	// the window - while NAMING none of them, and drops each from the lookup. It only ever REMOVES work:
	// it never resolves a key as absent, so a row it misses simply stays in the lookup.
	//
	// TWO SWEEPS IS THE WHOLE REQUIREMENT, and widening it is pure cost: a key stays on the board until
	// some pass settles it, so the window only has to span the gap between CONSECUTIVE scans of this
	// shard - one interval of coverage, one of slack for a pass that ran late. Rows scanned grow
	// linearly with it (stop rate x window) on a scan that already costs by throughput rather than by
	// awaiters, so a wider window buys nothing the next pass would not have caught. There is no clock
	// term to pad against either: updated_at is written with NOW_UTC() and compared against NOW_UTC() on
	// the same shard, so the two cancel exactly.
	//
	// The statuses are inlined - binding one is the filtered-index landmine - and are exactly the set
	// isStoppedStatus admits. The window is bound, so the statement text is fixed. The root's stops ride an
	// interrupted row (awaitStopped), joined as the lists join the root: a root looks none up, nor does a row of any
	// other status, whose stop its root's bits do not change. Joined for every row, a terminal child's read would
	// wait behind its root's lock on SQL Server without READ_COMMITTED_SNAPSHOT. The row's own bits stand in, which
	// only a root holds.
	scanCtx, endScan := sh.DeadlineShort(ctx)
	recent, err := db.QueryContext(scanCtx,
		"SELECT f.flow_id, f.flow_token, f.created_hour, f.status, COALESCE(r.parked, f.parked), COALESCE(r.unpark_after_ms, f.unpark_after_ms) FROM dwarf_flows f"+
			" LEFT JOIN dwarf_flows r ON f.status='"+workflow.StatusInterrupted+"' AND r.flow_id=NULLIF(f.root_flow_id, f.flow_id) WHERE f.status IN ('"+
			workflow.StatusCompleted+"','"+workflow.StatusFailed+"','"+
			workflow.StatusTerminated+"','"+workflow.StatusCancelled+"','"+workflow.StatusInterrupted+
			"') AND f.updated_at>=DATE_ADD_MILLIS(NOW_UTC(), ?)",
		-2*e.latchSweepInterval.Milliseconds())
	if err != nil {
		fail(database.Deadlined(scanCtx, err)) // recorded, not fatal - the lookup still covers every key this shard holds
	} else {
		for recent.Next() {
			var flowID, flowHour, rootStops, rootUnpark int
			var flowToken, status string
			if err := recent.Scan(&flowID, &flowToken, &flowHour, &status, &rootStops, &rootUnpark); err != nil {
				fail(database.Deadlined(scanCtx, err))
				break
			}
			// The row spells its own key, so a parked caller is found by lookup and the token check
			// falls out of it: a forged key matches nothing here and is left to the IN lookup, which
			// owns the absent-or-mismatched verdict.
			flowKey := keys.NewFlowKey(shard, flowHour, flowID, flowToken)
			if !wanted[flowKey] || !awaitStopped(status, rootStops, rootUnpark) {
				continue // nobody is parked on it, which is most of what a busy shard stops; or it has not stopped
			}
			delete(wanted, flowKey)
			settled[flowKey] = status
		}
		if err := recent.Err(); err != nil {
			fail(database.Deadlined(scanCtx, err))
		}
		recent.Close()
	}
	endScan()

	// Sorted for stable chunk boundaries across passes, for the same reason the board sorts.
	parked := slices.Sorted(maps.Keys(wanted))
	for chunk := range slices.Chunk(parked, latchResolveChunk) {
		// Keyed the way the scan above keys its rows - by the key the row itself spells - so the token
		// check is the lookup: a key absent from this map is a row that does not exist OR one whose
		// token is not the caller's, which are the same verdict. A present key holds its status when the row
		// has stopped as Await means it, and "" when it has not.
		found := make(map[string]string, len(chunk))
		// Two keys naming one flow repeat its id, which IN treats as the set test it is - the same
		// reason the padding may repeat one.
		ids := make([]int, len(chunk))
		for i, flowKey := range chunk {
			_, _, ids[i], _, _ = keys.ParseFlowKey(flowKey) // parsed once already, so it cannot fail here
		}
		// Padded to one of a few lengths: the statement runs several times a second for as long as anyone awaits.
		ph, binds := database.IDList(ids)
		// Deliberately UNFILTERED on status - the filter is applied in Go, see above. The root is joined for an
		// interrupted row alone, as in the scan.
		rows, err := db.QueryContext(ctx,
			"SELECT f.flow_id, f.flow_token, f.created_hour, f.status, COALESCE(r.parked, f.parked), COALESCE(r.unpark_after_ms, f.unpark_after_ms) FROM dwarf_flows f"+
				" LEFT JOIN dwarf_flows r ON f.status='"+workflow.StatusInterrupted+"' AND r.flow_id=NULLIF(f.root_flow_id, f.flow_id) WHERE f.flow_id IN ("+ph+")", binds...)
		if err != nil {
			fail(database.Deadlined(ctx, err))
			continue
		}
		complete := true
		for rows.Next() {
			var flowID, flowHour, rootStops, rootUnpark int
			var flowToken, status string
			if err := rows.Scan(&flowID, &flowToken, &flowHour, &status, &rootStops, &rootUnpark); err != nil {
				fail(database.Deadlined(ctx, err))
				complete = false
				break
			}
			flowKey := keys.NewFlowKey(shard, flowHour, flowID, flowToken)
			found[flowKey] = ""
			if awaitStopped(status, rootStops, rootUnpark) {
				found[flowKey] = status
			}
		}
		if err := rows.Err(); err != nil {
			fail(database.Deadlined(ctx, err))
			complete = false
		}
		rows.Close()
		if !complete {
			continue // a partial result set says nothing about which rows are absent
		}
		for _, flowKey := range chunk {
			status, ok := found[flowKey]
			switch {
			case !ok:
				settled[flowKey] = flowUnresolved
			case status != "":
				settled[flowKey] = status
			}
		}
	}
	return settled, errors.Join(failures...)
}

// awaitStopped reports whether a flow of status, its root's stops and unpark_after_ms given, has stopped as Await
// means it (FlowOutcome.Stopped): a stop, but an interrupted flow of a tree being terminated, which is on its way to
// terminated, or of one Cancel's work is under way on (cancellingNow), whose prompt may be about to be withdrawn.
// Settled as a stop, its key would wake its callers at every sweep, each only to park again.
func awaitStopped(status string, rootStops, rootUnpark int) bool {
	return isStoppedStatus(status) && !(status == workflow.StatusInterrupted &&
		(rootStops&stopTerminate != 0 || cancellingNow(status, rootStops, rootUnpark)))
}

// isStoppedStatus reports whether a flow has reached a status Await returns on. `interrupted` counts: it
// parks the flow for a human, and a caller blocked on the outcome must be told rather than left waiting
// on a flow that will not move until someone resumes it.
func isStoppedStatus(status string) bool {
	return status != "" &&
		status != workflow.StatusCreated &&
		status != workflow.StatusPending &&
		status != workflow.StatusRunning
}
