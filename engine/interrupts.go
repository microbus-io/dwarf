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
	"slices"
	"strings"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// waitingPromptsSQL reads, on driver, the flow and id of every step of a tree that waits on a prompt: an
// interrupted step that owns no park. A caller whose child waits is interrupted too, and its interrupt_name does not
// tell it apart, since a step that asked, retried and then called a subgraph keeps its name. The flow rows are read by
// root_flow_id and their interrupted steps through idx_dwarf_steps_interrupted, on MySQL and MariaDB by
// interrupted_flow_id with the index named (nextInterruptedMySQL). It takes no position, order or limit: no index
// holds a tree's prompts in step order, so they would save no read, and a range or an order on step_id draws a planner
// to idx_dwarf_steps_flow_id or the primary key, which read the steps that do not wait too (SQLite took the first).
func waitingPromptsSQL(driver string) string {
	const where = " f.root_flow_id=? AND s.parked_child_flow_id=0"
	if driver == "mysql" || driver == "mariadb" {
		return "SELECT STRAIGHT_JOIN s.flow_id, s.step_id FROM dwarf_flows f" +
			" JOIN dwarf_steps s FORCE INDEX (idx_dwarf_steps_interrupted) ON s.interrupted_flow_id=f.flow_id WHERE" + where
	}
	return "SELECT s.flow_id, s.step_id FROM dwarf_steps s JOIN dwarf_flows f ON f.flow_id=s.flow_id" +
		" WHERE s.status='" + workflow.StatusInterrupted + "' AND" + where
}

// interrupts lists the prompts that wait in a flow and its subflows, by step id. It reads the ids of all of them, then
// the rows of the page alone, since each holds a payload. A prompt answered between the two reads is left out and the
// next one takes its place, so a page shorter than its limit is always the last.
func (e *Engine) interrupts(ctx context.Context, flowKey string, query workflow.InterruptQuery) (_ []workflow.Interrupt, err error) {
	limit, err := listLimit(query.Limit)
	if err != nil {
		return nil, errors.Trace(err)
	}
	shardNum, flowHour, flowID, flowToken, err := keys.ParseFlowKey(flowKey)
	if err != nil {
		return nil, errors.Trace(err)
	}
	after := 0
	if query.After != "" {
		afterShard, _, _, afterStep, _, err := keys.ParseStepKey(query.After)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if afterShard != shardNum {
			return nil, errors.New("After is not a step of the flow", http.StatusBadRequest)
		}
		after = afterStep
	}
	sh, err := e.db.Shard(shardNum)
	if err != nil {
		return nil, errors.Trace(err)
	}
	db := sh.DB()

	// One turn for the whole operation, as snapshot's.
	ctx, doneTurn := e.opTurn(ctx, shardNum, "interrupts")
	defer doneTurn()
	ctx, endDeadline := e.opDeadline(ctx, shardNum, (*database.Shard).DeadlineMedium)
	defer endDeadline(&err)

	// The root's terminate bit rides the read of an open flow, joined as snapshot joins it.
	var status string
	var rootID, rootStops int
	found, err := e.queryLiveOrArchive(ctx, db, shardNum, flowID, flowHour, closeNone, func(t flowTables) (bool, error) {
		err := db.QueryRowContext(ctx,
			"SELECT f.status, f.root_flow_id, COALESCE(r.parked, f.parked) FROM "+t.flows+" f"+
				" LEFT JOIN "+t.flows+" r ON f.status NOT IN ("+database.TerminalStatusesSQL+") AND r.flow_id=NULLIF(f.root_flow_id, f.flow_id)"+
				" WHERE f.flow_id=? AND f.flow_token=? AND f.created_hour=?",
			flowID, flowToken, flowHour,
		).Scan(&status, &rootID, &rootStops)
		if err == sql.ErrNoRows {
			return false, nil
		}
		return err == nil, errors.Trace(err)
	})
	if err != nil {
		return nil, errors.Trace(err)
	}
	if !found {
		return nil, errors.New("flow not found", http.StatusNotFound)
	}
	// Only a flow that is interrupted holds a prompt, in itself or beneath it. A terminating tree takes no Resume.
	if status != workflow.StatusInterrupted || rootStops&stopTerminate != 0 {
		return []workflow.Interrupt{}, nil
	}

	var within map[int]bool // the flows listed; nil for the whole tree
	if flowID != rootID {
		descendants, err := e.allDescendantSubgraphFlows(ctx, db, flowID)
		if err != nil {
			return nil, errors.Trace(err)
		}
		within = map[int]bool{flowID: true}
		for _, id := range descendants {
			within[id] = true
		}
	}
	stepIDs, err := waitingPrompts(ctx, db, rootID, after, within)
	if err != nil {
		return nil, errors.Trace(err)
	}
	e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointInterruptsSelected)
	prompts := []workflow.Interrupt{}
	for len(stepIDs) > 0 && len(prompts) < limit {
		n := min(len(stepIDs), limit-len(prompts), inListChunk)
		page, err := readPrompts(ctx, db, shardNum, stepIDs[:n])
		if err != nil {
			return nil, errors.Trace(err)
		}
		prompts, stepIDs = append(prompts, page...), stepIDs[n:]
	}
	return prompts, nil
}

// waitingPrompts returns the ids of a tree's steps that wait on a prompt, past after, ascending: those of the flows in
// within, or of every flow if it is nil.
func waitingPrompts(ctx context.Context, db *sequel.DB, rootID, after int, within map[int]bool) ([]int, error) {
	rows, err := db.QueryContext(ctx, waitingPromptsSQL(db.DriverName()), rootID)
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer rows.Close()
	var stepIDs []int
	for rows.Next() {
		var flowID, stepID int
		if err := rows.Scan(&flowID, &stepID); err != nil {
			return nil, errors.Trace(err)
		}
		if stepID > after && (within == nil || within[flowID]) {
			stepIDs = append(stepIDs, stepID)
		}
	}
	slices.Sort(stepIDs)
	return stepIDs, errors.Trace(rows.Err())
}

// readPrompts reads the prompts of at most inListChunk steps, by step id, leaving out one that no longer waits.
func readPrompts(ctx context.Context, db *sequel.DB, shardNum int, stepIDs []int) ([]workflow.Interrupt, error) {
	ph, ids := inList(stepIDs)
	rows, err := db.QueryContext(ctx,
		"SELECT s.step_id, s.step_token, s.flow_created_hour, s.task_name, s.interrupt_name, s.interrupt_payload, s.interrupted_at, f.flow_id, f.flow_token, f.payload_ver"+
			" FROM dwarf_steps s JOIN dwarf_flows f ON f.flow_id=s.flow_id"+
			" WHERE s.step_id IN ("+ph+") AND s.status='"+workflow.StatusInterrupted+"' AND s.parked_child_flow_id=0 ORDER BY s.step_id", ids...)
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer rows.Close()
	var prompts []workflow.Interrupt
	for rows.Next() {
		var in workflow.Interrupt
		var stepID, hour, flowID, ver int
		var stepToken, flowToken string
		var payload []byte
		if err := rows.Scan(&stepID, &stepToken, &hour, &in.TaskName, &in.Name, &payload, &in.InterruptedAt, &flowID, &flowToken, &ver); err != nil {
			return nil, errors.Trace(err)
		}
		if err := checkPayloadVer(ver); err != nil {
			return nil, errors.Trace(err)
		}
		if in.Payload, err = workflow.NewState(payload); err != nil {
			return nil, errors.Trace(err)
		}
		in.FlowKey = keys.NewFlowKey(shardNum, hour, flowID, strings.TrimSpace(flowToken))
		in.StepKey = keys.NewStepKey(shardNum, hour, flowID, stepID, stepToken)
		prompts = append(prompts, in)
	}
	return prompts, errors.Trace(rows.Err())
}
