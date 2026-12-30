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
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
	"github.com/microbus-io/testarossa"
)

// TestWakeChain_ACallerIsNeverWokenAsALeaf pins the leaf flip's guard: a caller its interrupt flipped interrupted owns
// its park, so a stale selection that offers it as the leaf - Resume reads the tree's flows and its interrupted steps
// in two queries, and a child can interrupt between them - matches nothing and rolls back, rather than making the
// caller dispatchable while its child still waits. A Resume that selects afresh then wakes the real leaf.
func TestWakeChain_ACallerIsNeverWokenAsALeaf(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(stopMux())
	assert.MustNoError(e.Startup(ctx))
	rootKey, err := e.Create(ctx, "stop/parent", nil, nil)
	assert.MustNoError(err)
	enginetest.AwaitFlowStatus(t, e, rootKey, workflow.StatusInterrupted, time.Minute)
	_, _, rootID, _, err := keys.ParseFlowKey(rootKey)
	assert.MustNoError(err)
	db := firstShard(e).DB()
	var caller, leaseSeq, child int
	assert.MustNoError(db.QueryRowContext(ctx, "SELECT step_id, lease_seq, parked_child_flow_id FROM dwarf_steps WHERE flow_id=? AND status='interrupted'", rootID).
		Scan(&caller, &leaseSeq, &child))
	assert.Must(assert.True(child != 0, "the caller owns its park"))

	err = db.Transact(ctx, func(tx *sequel.Tx) error {
		return e.wakeChain(ctx, tx, interruptChain{flows: []int{rootID}}, caller, leaseSeq, emptyJSON, "status='"+workflow.StatusInterrupted+"'", false)
	})
	assert.True(errors.Is(err, errResumeLost), "the stale selection rolls back")
	assert.Equal(1, enginetest.CountRows(t, e, 1, "SELECT COUNT(*) FROM dwarf_steps WHERE step_id=? AND status='interrupted'", caller), "the caller still waits on its child")

	assert.NoError(enginetest.ResumeOnly(ctx, e, rootKey, map[string]any{"a": "yes"}))
	enginetest.AwaitFlowStatus(t, e, rootKey, workflow.StatusCompleted, time.Minute)
}

// TestWakeChain_TheNextInterruptIsReadThroughItsIndex pins the plan of a flow's next interrupted step
// (nextInterruptedSQL) to the partial idx_dwarf_steps_interrupted: the stops job's walk wakes every interrupted leaf of a
// wide flow one at a time, so read through the flow index each wake would read the whole flow, and the walk the square
// of its width. MySQL and MariaDB have no partial index and keep that read.
func TestWakeChain_TheNextInterruptIsReadThroughItsIndex(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(hosts.NewMux())
	assert.MustNoError(e.Startup(t.Context()))
	db := firstShard(e).DB()
	var explain, priceOut string
	switch db.DriverName() {
	case "pgx":
		explain, priceOut = "EXPLAIN ", "SET LOCAL enable_seqscan = off"
	case "sqlite":
		explain = "EXPLAIN QUERY PLAN "
	default:
		t.Skip("the plan shapes pinned here are PostgreSQL's and SQLite's")
	}
	plan := explainPlan(t, db, explain, priceOut, nextInterruptedSQL, 7)
	assert.Contains(plan, "idx_dwarf_steps_interrupted", plan)
}

// TestInterrupt_ATakenNameIsReadThroughItsIndex pins the plan of an interrupt's search for another step of its flow
// under its name (interruptNameTakenSQL), and of Resume's for its prompt (namedPromptSQL), to idx_dwarf_steps_interrupt_name. The first runs under the flow row's lock, so read
// through the flow index, the branches of a wide forEach that each ask under a chosen name would read the square of its
// width there.
func TestInterrupt_ATakenNameIsReadThroughItsIndex(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(hosts.NewMux())
	assert.MustNoError(e.Startup(t.Context()))
	db := firstShard(e).DB()
	var explain, priceOut string
	switch db.DriverName() {
	case "pgx":
		explain, priceOut = "EXPLAIN ", "SET LOCAL enable_seqscan = off"
	case "sqlite":
		explain = "EXPLAIN QUERY PLAN "
	default:
		t.Skip("the plan shapes pinned here are PostgreSQL's and SQLite's")
	}
	plan := explainPlan(t, db, explain, priceOut, interruptNameTakenSQL, 7, "approval", 8)
	assert.Contains(plan, "idx_dwarf_steps_interrupt_name", plan)
	plan = explainPlan(t, db, explain, priceOut, namedPromptSQL, 7, "approval")
	assert.Contains(plan, "idx_dwarf_steps_interrupt_name", plan)
}
