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
	"sync"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestSuccessorBatch_WideFanOutKeepsBranchOrder pins the multi-row successor insert across chunk boundaries. A
// width of 150 is inserted as chunks of 64, 64, 16, 4 and 2; on MySQL and MariaDB the width is mysqlBatchMax+150,
// chunks of 1,000, 128, 16, 4 and 2; on PostgreSQL, which inserts by arrays, it is successorArrayMax+150, two array
// statements. Every branch must carry the ordinal of its own element, an
// order-sensitive reducer must fold in input-array order, and the spawn's successor link must be element 0's branch:
// the one id read back, matched by token where the INSERT returns its rows and MySQL's LastInsertId elsewhere.
func TestSuccessorBatch_WideFanOutKeepsBranchOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	mux := hosts.NewMux()
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	width := 150
	if sh, err := e.db.Shard(1); err == nil {
		switch sh.DB().DriverName() {
		case "pgx":
			width = successorArrayMax + 150
		case "mysql", "mariadb":
			width = mysqlBatchMax + 150
		}
	}
	g := workflow.NewGraph("Wide")
	g.SetURL("Seed", "wide/seed")
	g.SetURL("Work", "wide/work")
	g.SetURL("Join", "wide/join")
	g.SetFanIn("Join")
	g.SetReducer("seen", workflow.ReducerAppend)
	g.AddTransitionForEach("Seed", "Work", "items", "n")
	g.AddTransitionChain("Work", "Join", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("wide/wf", g)

	mux.HandleTask("wide/seed", func(ctx context.Context, f *workflow.Flow) error {
		return nil
	})
	mux.HandleTask("wide/work", func(ctx context.Context, f *workflow.Flow) error {
		f.Set("seen", []int{f.GetInt("n")})
		return nil
	})
	mux.HandleTask("wide/join", func(ctx context.Context, f *workflow.Flow) error {
		return nil
	})

	items := make([]int, width)
	for i := range items {
		items[i] = i
	}
	_, outcome, err := e.Run(ctx, "wide/wf", map[string]any{"items": items}, nil)
	assert.NoError(err)
	assert.Equal(workflow.StatusCompleted, outcome.Status)
	seen, _ := stateVal(outcome.State, "seen").([]any)
	if assert.Equal(width, len(seen)) {
		for i, v := range seen {
			assert.Equal(float64(i), v, "the append reducer folds in input-array order")
		}
	}

	// Every branch row carries its own element's ordinal, and they all hang off the one spawn.
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	seed := stepIDsByTask(t, e, "Seed")[0]
	rows, err := db.QueryContext(ctx,
		"SELECT state, fan_out_ordinal, predecessor_id, lineage_id FROM dwarf_steps WHERE task_name='Work'")
	assert.NoError(err)
	defer rows.Close()
	count := 0
	for rows.Next() {
		var stateJSON []byte
		var ordinal, predecessor, lineage int
		assert.NoError(rows.Scan(&stateJSON, &ordinal, &predecessor, &lineage))
		state, _ := workflow.NewState(stateJSON)
		assert.Equal(state.GetInt("nIndex"), ordinal, "a branch's ordinal is its element's index")
		assert.Equal(state.GetInt("nIndex"), state.GetInt("n"))
		assert.Equal(seed, predecessor)
		assert.Equal(seed, lineage)
		count++
	}
	assert.NoError(rows.Err())
	assert.Equal(width, count)

	// The spawn's successor link is the branch of element 0.
	var successorID, firstBranch int
	assert.NoError(db.QueryRowContext(ctx, "SELECT successor_id FROM dwarf_steps WHERE step_id=?", seed).Scan(&successorID))
	assert.NoError(db.QueryRowContext(ctx,
		"SELECT step_id FROM dwarf_steps WHERE task_name='Work' AND fan_out_ordinal=0").Scan(&firstBranch))
	assert.Equal(firstBranch, successorID)
}

// TestSuccessorBatch_LoneSuccessorLinks pins the single-successor transition, whose own-row write names the new
// step in SQL on PostgreSQL rather than by a bind. Linear flows run concurrently, so inserts from
// different sessions interleave: an id that is not the session's own would link a step to another flow's row.
// Every link must agree with its successor's predecessor_id and stay within the flow, and every flow must point
// at its own last step.
func TestSuccessorBatch_LoneSuccessorLinks(t *testing.T) {
	ctx := context.Background()
	assert := testarossa.For(t)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	mux := hosts.NewMux()
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	const steps, flows = 6, 8
	g := workflow.NewGraph("Chain")
	for i := range steps {
		task := "S" + strconv.Itoa(i)
		g.SetURL(task, "lone/s")
		if i+1 < steps {
			g.AddTransition(task, "S"+strconv.Itoa(i+1))
		} else {
			g.AddTransition(task, workflow.End)
		}
	}
	assert.NoError(g.Validate())
	mux.HandleGraph("lone/wf", g)
	mux.HandleTask("lone/s", func(ctx context.Context, f *workflow.Flow) error {
		f.Set("hops", f.GetInt("hops")+1)
		return nil
	})

	var wg sync.WaitGroup
	for range flows {
		wg.Go(func() {
			_, outcome, err := e.Run(ctx, "lone/wf", nil, nil)
			if assert.NoError(err) {
				assert.Equal(workflow.StatusCompleted, outcome.Status)
				assert.Equal(steps, outcome.State.GetInt("hops"))
			}
		})
	}
	wg.Wait()

	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	rows, err := db.QueryContext(ctx,
		"SELECT s.step_id, s.flow_id, s.task_name, s.successor_id, n.flow_id, n.predecessor_id, n.task_name"+
			" FROM dwarf_steps s LEFT JOIN dwarf_steps n ON n.step_id=s.successor_id")
	assert.NoError(err)
	defer rows.Close()
	links := 0
	for rows.Next() {
		var stepID, flowID, successorID int
		var taskName string
		var nextFlowID, nextPredecessor *int
		var nextTask *string
		assert.NoError(rows.Scan(&stepID, &flowID, &taskName, &successorID, &nextFlowID, &nextPredecessor, &nextTask))
		if taskName == "S"+strconv.Itoa(steps-1) {
			assert.Zero(successorID, "the last step has no successor")
			continue
		}
		if assert.NotNil(nextFlowID, "step %d links to a step that exists", stepID) {
			assert.Equal(flowID, *nextFlowID, "step %d links within its flow", stepID)
			assert.Equal(stepID, *nextPredecessor, "step %d's successor names it as predecessor", stepID)
			n, _ := strconv.Atoi(taskName[1:])
			assert.Equal("S"+strconv.Itoa(n+1), *nextTask)
		}
		links++
	}
	assert.NoError(rows.Err())
	assert.Equal(flows*(steps-1), links)

	var strays int
	assert.NoError(db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM dwarf_flows f LEFT JOIN dwarf_steps s ON s.step_id=f.stopped_step_id"+
			" WHERE s.flow_id IS NULL OR s.flow_id<>f.flow_id OR s.task_name<>?", "S"+strconv.Itoa(steps-1)).Scan(&strays))
	assert.Zero(strays, "every flow stopped at its own last step")
}

// TestSuccessorBatch_FullByRowsOrBytes pins when pending successor rows are sent: at the driver's chunk of rows
// (successorArrayMax for rows sent by arrays), or before a row that would take their payloads past maxBytes - but
// never before a row that has nothing to join.
func TestSuccessorBatch_FullByRowsOrBytes(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	row := func(n int) successorRow {
		return successorRow{stateJSON: make([]byte, n)}
	}
	s := successorBatch{maxBytes: 1000, maxChunk: successorBatchMax}
	assert.False(s.full(row(5000)), "a row alone is never held back, whatever its size")

	s.rows, s.bytes = []successorRow{row(400), row(400)}, 800
	assert.False(s.full(row(200)), "exactly at the bound still fits")
	assert.True(s.full(row(201)), "past the bound sends what is pending first")

	s.rows, s.bytes = make([]successorRow, successorBatchMax), 0
	assert.True(s.full(row(1)), "successorBatchMax rows are sent however small")
	s.rows = s.rows[:successorBatchMax-1]
	assert.False(s.full(row(1)))

	for driver, chunk := range map[string]int{"mysql": mysqlBatchMax, "mariadb": mysqlBatchMax, "mssql": successorBatchMax, "sqlite": successorBatchMax} {
		assert.Equal(chunk, successorBatchRows(driver), driver)
	}
	assert.True(mysqlBatchMax*21 <= 65535, "a MySQL chunk stays under its 65,535-placeholder ceiling")
	assert.True(successorBatchMax*21 <= 2100, "a chunk stays under SQL Server's 2,100-parameter ceiling")
	mysql := successorBatch{maxBytes: 1000, maxChunk: mysqlBatchMax}
	mysql.rows = make([]successorRow, mysqlBatchMax-1)
	assert.False(mysql.full(row(1)), "MySQL holds more than successorBatchMax rows")
	mysql.rows = make([]successorRow, mysqlBatchMax)
	assert.True(mysql.full(row(1)), "mysqlBatchMax rows are sent however small")

	arrays := successorBatch{maxBytes: 1000, maxChunk: successorBatchMax, arrays: true}
	arrays.rows = make([]successorRow, successorBatchMax)
	assert.False(arrays.full(row(1)), "rows sent by arrays are not held to the multi-row INSERT's count")
	arrays.rows = make([]successorRow, successorArrayMax)
	assert.True(arrays.full(row(1)), "successorArrayMax rows are sent however small")
}

// TestSuccessorBatch_ChunkRows pins how many INSERTs a transition's successors take: full chunks, then one statement
// per set bit of what is left, so a narrow fan-out is as few statements on MySQL's 1,000-row chunk as on 64 rows, and
// the statement texts stay a fixed handful.
func TestSuccessorBatch_ChunkRows(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	chunks := func(rows, maxChunk int) []int {
		var sizes []int
		for rows > 0 {
			n := chunkRows(rows, maxChunk)
			sizes = append(sizes, n)
			rows -= n
		}
		return sizes
	}
	for _, maxChunk := range []int{successorBatchMax, mysqlBatchMax} {
		assert.Equal([]int{1}, chunks(1, maxChunk))
		assert.Equal([]int{2}, chunks(2, maxChunk), "a fan-out of two is one INSERT")
		assert.Equal([]int{2, 1}, chunks(3, maxChunk))
		assert.Equal([]int{64}, chunks(64, maxChunk), "a fan-out of 64 is one INSERT")
	}
	assert.Equal([]int{64, 64, 16, 4, 2}, chunks(150, successorBatchMax))
	assert.Equal([]int{128, 16, 4, 2}, chunks(150, mysqlBatchMax))
	assert.Equal([]int{512, 256, 128, 64, 32, 4, 2, 1}, chunks(999, mysqlBatchMax))
	assert.Equal([]int{1000}, chunks(1000, mysqlBatchMax))
	assert.Equal([]int{1000, 128, 16, 4, 2}, chunks(1150, mysqlBatchMax))
	assert.Len(chunks(1_000_000, mysqlBatchMax), 1000, "a spawn at the fan-out limit is 1,000 INSERTs")

	// The chunk sizes are the maximum and the powers of two below it: 64 down to 1, and 1,000 then 512 down to 1.
	for maxChunk, sizes := range map[int]int{successorBatchMax: 7, mysqlBatchMax: 11} {
		seen := map[int]bool{}
		for rows := 1; rows <= 3*maxChunk; rows++ {
			for _, n := range chunks(rows, maxChunk) {
				seen[n] = true
			}
		}
		assert.Len(seen, sizes, "chunk sizes up to %d", maxChunk)
	}
}

// TestSuccessorBatch_MySQLBatchesFitTheSmallestPacket pins the bound that keeps a multi-row successor INSERT within
// MariaDB's default max_allowed_packet. Verified by hand on MariaDB at its 16 MiB default with interpolateParams=true,
// which the test DSNs do not set: 64 rows of 512 KB batched to the payload limit dropped the connection, and the same
// rows bounded here inserted.
func TestSuccessorBatch_MySQLBatchesFitTheSmallestPacket(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	for _, driver := range []string{"mysql", "mariadb"} {
		assert.Equal(mysqlBatchBytes, successorBatchBytes(driver, maxPayloadBytes), driver)
		assert.Equal(1000, successorBatchBytes(driver, 1000), "%s keeps a lower payload limit", driver)
	}
	for _, driver := range []string{"pgx", "mssql", "sqlite"} {
		assert.Equal(maxPayloadBytes, successorBatchBytes(driver, maxPayloadBytes), driver)
	}
	assert.True(2*mysqlBatchBytes < 16<<20, "a batch escaped to twice its size stays under MariaDB's 16 MiB default")
}

// TestSuccessorBatch_ByteBoundedFanOutKeepsBranchOrder runs a fan-out whose branch states are each over half the
// payload bound, so every branch goes in a batch of its own, and pins that the ids still match their rows across
// the flushes and the fan-in still folds in input-array order.
func TestSuccessorBatch_ByteBoundedFanOutKeepsBranchOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	mux := hosts.NewMux()
	e.SetHost(mux)
	e.maxPayloadBytes = 110
	assert.Must(assert.NoError(e.Startup(t.Context())))

	const width = 9
	g := workflow.NewGraph("ByteBounded")
	g.SetURL("Seed", "bytebounded/seed")
	g.SetURL("Work", "bytebounded/work")
	g.SetURL("Join", "bytebounded/join")
	g.SetFanIn("Join")
	g.SetReducer("seen", workflow.ReducerAppend)
	g.AddTransitionForEach("Seed", "Work", "items", "n")
	g.AddTransitionChain("Work", "Join", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("bytebounded/wf", g)
	mux.HandleTask("bytebounded/seed", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("bytebounded/work", func(ctx context.Context, f *workflow.Flow) error {
		f.Set("seen", []int{f.GetInt("n")})
		return nil
	})
	mux.HandleTask("bytebounded/join", func(ctx context.Context, f *workflow.Flow) error { return nil })

	items := make([]int, width)
	for i := range items {
		items[i] = i
	}
	_, outcome, err := e.Run(ctx, "bytebounded/wf", map[string]any{"items": items}, nil)
	assert.NoError(err)
	if !assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error) {
		return
	}
	seen, _ := stateVal(outcome.State, "seen").([]any)
	if assert.Equal(width, len(seen)) {
		for i, v := range seen {
			assert.Equal(float64(i), v, "the append reducer folds in input-array order")
		}
	}

	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	rows, err := db.QueryContext(ctx, "SELECT state, state_refs, fan_out_ordinal FROM dwarf_steps WHERE task_name='Work'")
	assert.NoError(err)
	defer rows.Close()
	count := 0
	for rows.Next() {
		var stateJSON, refsJSON []byte
		var ordinal int
		assert.NoError(rows.Scan(&stateJSON, &refsJSON, &ordinal))
		assert.True(2*(len(stateJSON)+len(refsJSON)) > e.maxPayloadBytes, "each branch must fill its own batch")
		state, _ := workflow.NewState(stateJSON)
		assert.Equal(state.GetInt("nIndex"), ordinal, "a branch's ordinal is its element's index")
		assert.Equal(state.GetInt("nIndex"), state.GetInt("n"))
		count++
	}
	assert.NoError(rows.Err())
	assert.Equal(width, count)
}

// TestSuccessorBatch_SleepingFanOutDefersEveryBranch pins a transition's Sleep across a multi-row insert: every
// branch of a fan-out whose source slept is written not due until the sleep has passed, by the same expression the
// single-row INSERT uses - on PostgreSQL inside the array insert. A wrong offset, or a sleep bound to the wrong
// column, shows as a branch due early or late.
func TestSuccessorBatch_SleepingFanOutDefersEveryBranch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	mux := hosts.NewMux()
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	const sleep = 700 * time.Millisecond
	g := workflow.NewGraph("SleepWide")
	g.SetURL("Seed", "sleepwide/seed")
	g.SetURL("Work", "sleepwide/work")
	g.SetURL("Join", "sleepwide/join")
	g.SetFanIn("Join")
	g.AddTransitionForEach("Seed", "Work", "items", "n")
	g.AddTransitionChain("Work", "Join", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("sleepwide/wf", g)
	mux.HandleTask("sleepwide/seed", func(ctx context.Context, f *workflow.Flow) error {
		f.Sleep(sleep)
		return nil
	})
	mux.HandleTask("sleepwide/work", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("sleepwide/join", func(ctx context.Context, f *workflow.Flow) error { return nil })

	_, outcome, err := e.Run(ctx, "sleepwide/wf", map[string]any{"items": []int{1, 2, 3, 4, 5}}, nil)
	assert.NoError(err)
	assert.Equal(workflow.StatusCompleted, outcome.Status)

	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	rows, err := sh.DB().QueryContext(ctx, "SELECT DATE_DIFF_MILLIS(not_before, created_at) FROM dwarf_steps WHERE task_name='Work'")
	assert.Must(assert.NoError(err))
	defer rows.Close()
	count := 0
	for rows.Next() {
		var deferredMs float64
		assert.NoError(rows.Scan(&deferredMs))
		// The two stamps come from one statement's clock (PostgreSQL's is the transaction's): the gap is the sleep,
		// give or take the millisecond the columns hold.
		assert.True(deferredMs >= float64(sleep.Milliseconds()-1) && deferredMs <= float64(sleep.Milliseconds()+50),
			"a branch is due %v ms after it was written, not the source's %v", deferredMs, sleep)
		count++
	}
	assert.NoError(rows.Err())
	assert.Equal(5, count)
}
