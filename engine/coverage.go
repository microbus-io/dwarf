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
	"slices"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// coveredByCutoff reports whether a cancellation whose cutoff is cutoff covers a step stepID, whose predecessor is
// predecessorID, when the step carries no mark of its own: it existed when Cancel ran (at or under the cutoff), or it
// inherits - it is above the cutoff, its predecessor is at or under it, and the predecessor was not covered when it
// completed, so the transition that inserted the step began outside the cancellation. A handler of a covered step is
// exempt, its source covered, and so is every step after it: one hop only. predecessorMarked reads the predecessor's
// mark, and is called only for a step that can inherit, so a step pays the read only in a cancelled tree, and only
// above its cutoff.
//
// A step stays as this decides it: the cutoff is fixed, nothing marks a step while it runs, and a predecessor's mark is
// final before its successors exist - the run that ends it writes it with its outcome, before its transition.
func coveredByCutoff(cutoff, stepID, predecessorID int, predecessorMarked func() (bool, error)) (covered bool, err error) {
	if cutoff <= 0 {
		return false, nil
	}
	if stepID <= cutoff {
		return true, nil
	}
	if predecessorID <= 0 || predecessorID > cutoff {
		return false, nil
	}
	marked, err := predecessorMarked()
	if err != nil {
		return false, errors.Trace(err)
	}
	return !marked, nil
}

// stepMarked reads whether step stepID is marked covered (its cancelling). A step gone reads as unmarked.
func stepMarked(ctx context.Context, q sequel.Executor, stepID int) (marked bool, err error) {
	var cancelling int
	err = q.QueryRowContext(ctx, "SELECT cancelling FROM dwarf_steps WHERE step_id=?", stepID).Scan(&cancelling)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return cancelling != 0, errors.Trace(err)
}

// stepsMarked reads which of the steps stepIDs are marked covered, in statements of database.MaxListIDs ids, and how
// many rows it read. A step gone reads as unmarked.
func stepsMarked(ctx context.Context, q sequel.Executor, stepIDs []int) (marked map[int]bool, read int, err error) {
	marked = make(map[int]bool, len(stepIDs))
	for chunk := range slices.Chunk(stepIDs, database.MaxListIDs) {
		ph, args := database.IDList(chunk)
		rows, err := q.QueryContext(ctx, "SELECT step_id, cancelling FROM dwarf_steps WHERE step_id IN ("+ph+")", args...)
		if err != nil {
			return nil, read, errors.Trace(err)
		}
		for rows.Next() {
			var id, cancelling int
			if err := rows.Scan(&id, &cancelling); err != nil {
				rows.Close()
				return nil, read, errors.Trace(err)
			}
			marked[id] = cancelling != 0
			read++
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, read, errors.Trace(err)
		}
	}
	return marked, read, nil
}

// claimCoverage decides whether a Cancel covers the claimed step, from what the claim read: the step's own mark, or the
// cutoff of a root carrying the cancel bit. It records whether the claim read the bit (d.sawCancel), and so the
// root's reason with it, since the bit and the reason are written by one statement. A predecessor's mark is read on a
// turn of its own, as the flow row's read is.
func (e *Engine) claimCoverage(ctx context.Context, d *dispatch) error {
	d.sawCancel = d.row.rootStops&stopCancel != 0
	d.covered = d.row.stepCancelling
	// A replay does what the run it replays would have done, so its verdict is the one that run recorded on the row:
	// a run claimed before the Cancel replays its transition, and its successors inherit at their claims; a covered
	// run's replay finishes its cancellation. Decided again here, the replay's own claim, which sees the bit, would
	// reroute a step whose run completed before the Cancel reached it.
	if d.covered || !d.sawCancel || d.row.replaying {
		return nil
	}
	covered, err := coveredByCutoff(d.row.rootCutoff, d.stepID, d.row.predecessorID, func() (bool, error) {
		pass := database.WaitTurn(ctx)
		defer pass.Return()
		dbCtx, dbCancel := d.sh.DeadlineShort(ctx)
		defer dbCancel()
		marked, err := stepMarked(dbCtx, d.db, d.row.predecessorID)
		return marked, database.Deadlined(dbCtx, err)
	})
	if err != nil {
		return errors.Trace(err)
	}
	d.covered = covered
	return nil
}
