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
	"strconv"
	"strings"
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
	assert.Must(assert.NoError(e.Startup(ctx)))
	rootKey, err := e.Create(ctx, "stop/parent", nil, nil)
	assert.Must(assert.NoError(err))
	enginetest.AwaitFlowStatus(t, e, rootKey, workflow.StatusInterrupted, time.Minute)
	_, _, rootID, _, err := keys.ParseFlowKey(rootKey)
	assert.Must(assert.NoError(err))
	db := firstShard(e).DB()
	var caller, leaseSeq, child int
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT step_id, lease_seq, parked_child_flow_id FROM dwarf_steps WHERE flow_id=? AND status='interrupted'", rootID).
		Scan(&caller, &leaseSeq, &child)))
	assert.Must(assert.True(child != 0, "the caller owns its park"))

	err = db.Transact(ctx, func(tx *sequel.Tx) error {
		return e.wakeChain(ctx, tx, interruptChain{flows: []int{rootID}}, caller, leaseSeq, emptyJSON, "status='"+workflow.StatusInterrupted+"'", false)
	})
	assert.True(errors.Is(err, errResumeLost), "the stale selection rolls back")
	assert.Equal(1, enginetest.CountRows(t, e, 1, "SELECT COUNT(*) FROM dwarf_steps WHERE step_id=? AND status='interrupted'", caller), "the caller still waits on its child")

	assert.NoError(e.Resume(ctx, rootKey, map[string]any{"a": "yes"}))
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
	assert.Must(assert.NoError(e.Startup(t.Context())))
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

// TestWakeChain_TheNextInterruptReadsNoStepBeforeIt pins the rows MySQL and MariaDB read for a flow's next interrupted
// step (nextInterruptedMySQL), counted by the server's handler calls on one connection: as many at 8,000 steps as at
// 1,000. The flow is a terminating tree's wide flow halfway through the stops job's walk: the callers the walk
// re-parked first, then those still interrupted. A read that passes the re-parked ones - through the flow index, or
// through every interrupted step of the shard - reads more on every wake, and the walk the square of the flow's width.
func TestWakeChain_TheNextInterruptReadsNoStepBeforeIt(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(hosts.NewMux())
	assert.Must(assert.NoError(e.Startup(ctx)))
	db := firstShard(e).DB()
	if d := db.DriverName(); d != "mysql" && d != "mariadb" {
		t.Skip("handler calls are MySQL's and MariaDB's; TestWakeChain_TheNextInterruptIsReadThroughItsIndex pins the others' plan")
	}
	digits := "(SELECT 0 AS n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4" +
		" UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9)"
	conn, err := db.Conn(ctx)
	assert.Must(assert.NoError(err))
	defer conn.Close()
	handlerReads := func() int {
		rows, err := conn.QueryContext(ctx, "SHOW SESSION STATUS LIKE 'Handler_read%'")
		assert.Must(assert.NoError(err))
		defer rows.Close()
		total := 0
		for rows.Next() {
			var name, value string
			assert.Must(assert.NoError(rows.Scan(&name, &value)))
			n, _ := strconv.Atoi(value)
			total += n
		}
		assert.Must(assert.NoError(rows.Err()))
		return total
	}
	reads := map[int]int{}
	for _, width := range []int{1000, 8000} {
		// A flow of width steps, no flow row needed: the first half running, the second interrupted.
		flowID := 900_000_000 + width
		_, err := db.ExecContext(ctx, "INSERT INTO dwarf_steps (flow_id, step_depth, step_token, task_name, task_url, status, time_budget_ms, flow_created_hour, interrupted_at)"+
			" SELECT ?, 1, 'seed', 'A', 'a', CASE WHEN n>=? THEN '"+workflow.StatusInterrupted+"' ELSE '"+workflow.StatusRunning+"' END, 1000, 0,"+
			" CASE WHEN n>=? THEN NOW_UTC() ELSE '9999-12-31 23:59:59' END"+
			" FROM (SELECT a.n + 10*b.n + 100*c.n + 1000*d.n AS n FROM "+strings.Join([]string{digits + " a", digits + " b", digits + " c", digits + " d"}, " CROSS JOIN ")+") nums"+
			" WHERE n<? ORDER BY n", flowID, width/2, width/2, width)
		assert.Must(assert.NoError(err))
		var want int
		assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT MIN(step_id) FROM dwarf_steps WHERE flow_id=? AND status='"+workflow.StatusInterrupted+"'", flowID).Scan(&want)))
		_, err = db.ExecContext(ctx, "ANALYZE TABLE dwarf_steps")
		assert.Must(assert.NoError(err))

		before := handlerReads()
		var next int
		assert.Must(assert.NoError(conn.QueryRowContext(ctx, nextInterruptedFor(db.DriverName()), flowID).Scan(&next)))
		reads[width] = handlerReads() - before
		assert.Equal(want, next, "the flow's interrupted step, at %d steps", width)
	}
	t.Logf("handler reads by width: %v", reads)
	assert.True(reads[8000] <= reads[1000]+2, "handler reads grew with the flow: %v", reads)
	assert.True(reads[1000] < 50, "handler reads past the interrupted step: %v", reads)
}
