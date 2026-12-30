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
	"net/http"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// An answer that comes before its prompt is stored in dwarf_early_resumes, by flow and name, and the interrupt that asks
// under the name takes it. A Resume and that interrupt meet under the lock of the asking flow's row: whichever takes it
// second sees what the first committed.

// promptState is what a Resume finds under a name of a flow.
type promptState int

const (
	promptNone     promptState = iota // no step asked under it, or one that called flow.Retry has yet to ask again
	promptWaits                       // a step waits
	promptAnswered                    // a step was answered, or has ended
)

// foundPrompt is what a Resume finds under a name, with the waiting step and the lease_seq of its asking.
type foundPrompt struct {
	state    promptState
	stepID   int
	leaseSeq int
}

// errPromptAnswered is the 409 of a second answer.
func errPromptAnswered(name string) error {
	return errors.New("interrupt '%s' has been answered, or its step has ended", name, http.StatusConflict)
}

// errPromptRaised is an in-transaction sentinel: the prompt was raised before the flow row's lock, so its answer is not
// stored.
var errPromptRaised = errors.New("prompt raised before its answer was stored")

// namedPromptSQL finds the steps of a flow that interrupted under a name, waiting or answered: one, as a name is one
// step's (interruptNameTakenSQL). The literal filter beside the bound name lets it use the partial index.
const namedPromptSQL = "SELECT step_id, lease_seq, status, parked_child_flow_id, interrupt_done FROM dwarf_steps WHERE flow_id=? AND interrupt_name=? AND interrupt_name<>''"

// findPrompt reads what a flow holds under name. A step that waits is interrupted and owns no park: one that asked,
// retried and then called a subgraph keeps its name while its child asks. flow.Retry sets interrupt_done back to 0, which
// tells a step that may ask again under its name from one that was answered.
func findPrompt(ctx context.Context, db sequel.Executor, flowID int, name string) (found foundPrompt, err error) {
	rows, err := db.QueryContext(ctx, namedPromptSQL, flowID, name)
	if err != nil {
		return found, errors.Trace(err)
	}
	defer rows.Close()
	for rows.Next() {
		var stepID, leaseSeq, child int
		var status string
		var done bool
		if err := rows.Scan(&stepID, &leaseSeq, &status, &child, &done); err != nil {
			return found, errors.Trace(err)
		}
		switch {
		case status == workflow.StatusInterrupted && child == 0:
			found = foundPrompt{promptWaits, stepID, leaseSeq}
		case found.state != promptWaits && (done || workflow.IsTerminalStatus(status)):
			found.state = promptAnswered
		}
	}
	return found, errors.Trace(rows.Err())
}

// storeEarlyResume stores an answer for a prompt that a flow has yet to raise. stored is false if the prompt was raised
// since the caller looked: a step is never woken here, since a wake locks the steps before the flow's row, which this
// transaction holds. It returns a 409 if the flow has closed, if the prompt was answered, or if an answer is stored under
// the name already.
func (e *Engine) storeEarlyResume(ctx context.Context, db *sequel.DB, flowID int, name string, resumeData []byte) (stored bool, err error) {
	err = db.Transact(ctx, func(tx *sequel.Tx) error {
		n, err := lockFlowRows(ctx, tx, "flow_id=? AND status NOT IN ("+database.TerminalStatusesSQL+")", flowID)
		if err != nil {
			return errors.Trace(err)
		}
		if n == 0 {
			return errors.New("flow has closed", http.StatusConflict)
		}
		// Read after the lock, and first after it: at REPEATABLE READ, MySQL and MariaDB serve the transaction's plain
		// reads from the snapshot this one takes.
		prompt, err := findPrompt(ctx, tx, flowID, name)
		if err != nil {
			return errors.Trace(err)
		}
		switch prompt.state {
		case promptWaits:
			return errPromptRaised
		case promptAnswered:
			return errPromptAnswered(name)
		}
		var held int
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM dwarf_early_resumes WHERE flow_id=? AND interrupt_name=?", flowID, name).Scan(&held); err != nil {
			return errors.Trace(err)
		}
		if held != 0 {
			return errors.New("interrupt '%s' has an answer already", name, http.StatusConflict)
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO dwarf_early_resumes (flow_id, interrupt_name, resume_data, resume_data_bytes) VALUES (?, ?, ?, ?)",
			flowID, name, resumeData, len(resumeData))
		return errors.Trace(err)
	})
	if errors.Is(err, errPromptRaised) {
		return false, nil
	}
	return err == nil, errors.Trace(err)
}

// takeEarlyResume removes and returns the answer stored for name in a flow, in the transaction of the interrupt that asks
// under it, which holds the flow row's lock.
func takeEarlyResume(ctx context.Context, tx *sequel.Tx, flowID int, name string) (resumeData []byte, found bool, err error) {
	var id int
	err = tx.QueryRowContext(ctx, "SELECT early_resume_id, resume_data FROM dwarf_early_resumes WHERE flow_id=? AND interrupt_name=?", flowID, name).Scan(&id, &resumeData)
	if err == sql.ErrNoRows {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, errors.Trace(err)
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM dwarf_early_resumes WHERE early_resume_id=?", id); err != nil {
		return nil, false, errors.Trace(err)
	}
	return resumeData, true, nil
}
