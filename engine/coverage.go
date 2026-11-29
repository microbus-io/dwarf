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
// A step stays as this decides it: the cutoff is fixed, the stops job marks only what this covers, and a predecessor's
// mark is final before its successors exist.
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

// claimCoverage decides whether a Cancel covers the claimed step, from what the claim read: the step's own mark, or the
// cutoff of a root carrying the cancel bit. It records whether the claim read the bit (d.sawCancel), and so the
// root's reason with it, since the bit and the reason are written by one statement. A predecessor's mark is read on a
// turn of its own, as the flow row's read is.
func (e *Engine) claimCoverage(ctx context.Context, d *dispatch) error {
	d.sawCancel = d.row.rootStops&stopCancel != 0
	d.covered = d.row.stepCancelling
	if d.covered || !d.sawCancel {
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
