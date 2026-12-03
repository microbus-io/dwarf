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
	"strconv"
	"strings"
	"testing"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestInterruptedReads_ReadOnlyTheInterruptedSteps pins the index entries MySQL and MariaDB visit to find a tree's
// interrupted steps, as many for a tree of 8,000 steps as for one of 1,000: the chain wake's next interrupted step
// (nextInterruptedFor) - and its read of a flow that holds none any more, as the last wake of a flow makes -
// Snapshot's prompt (snapshotPromptSQL) and Resume's selection (interruptedLeavesSQL), which joins the tree's eight
// flows to their steps. Each flow holds one interrupted step after all its others, as a terminating tree's flows do
// once the stops job's walk has re-parked most of its callers, and the shard holds 5,000 other waiting steps. The
// reads are counted as the server's handler calls on one connection with index condition pushdown off: on, InnoDB
// tests a condition on the index entries it visits and skips the failing ones uncounted, so a read that looks a
// flow's steps up by flow_id and tests each counts as cheap.
func TestInterruptedReads_ReadOnlyTheInterruptedSteps(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(hosts.NewMux())
	assert.Must(assert.NoError(e.Startup(ctx)))
	db := firstShard(e).DB()
	driver := db.DriverName()
	if driver != "mysql" && driver != "mariadb" {
		t.Skip("handler calls are MySQL's and MariaDB's; TestWakeChain_TheNextInterruptIsReadThroughItsIndex pins the others' plan")
	}
	digits := "(SELECT 0 AS n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4" +
		" UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9)"
	numbers := "(SELECT a.n + 10*b.n + 100*c.n + 1000*d.n AS n FROM " +
		strings.Join([]string{digits + " a", digits + " b", digits + " c", digits + " d"}, " CROSS JOIN ") + ") nums"
	steps := "INSERT INTO dwarf_steps (flow_id, step_depth, step_token, task_name, task_url, status, time_budget_ms, flow_created_hour, interrupted_flow_id, interrupted_at)"

	// The shard's other waits: 5,000 flows of one interrupted step each, no flow row needed.
	_, err := db.ExecContext(ctx, steps+" SELECT 800000000+n, 1, 'other', 'A', 'a', '"+workflow.StatusInterrupted+"', 1000, 0, 800000000+n, NOW_UTC()"+
		" FROM "+numbers+" WHERE n<5000")
	assert.Must(assert.NoError(err))

	conn, err := db.Conn(ctx)
	assert.Must(assert.NoError(err))
	defer conn.Close()
	_, err = conn.ExecContext(ctx, "SET SESSION optimizer_switch='index_condition_pushdown=off'")
	assert.Must(assert.NoError(err))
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
	// read runs stmt on the connection and returns each row's first column, as an id where it is one, and the handler
	// calls it took.
	read := func(stmt string, arg int) (firsts []int, calls int) {
		before := handlerReads()
		rows, err := conn.QueryContext(ctx, stmt, arg)
		assert.Must(assert.NoError(err))
		cols, err := rows.Columns()
		assert.Must(assert.NoError(err))
		for rows.Next() {
			dest := make([]any, len(cols))
			for i := range dest {
				dest[i] = new(sql.RawBytes)
			}
			assert.Must(assert.NoError(rows.Scan(dest...)))
			first, _ := strconv.Atoi(string(*dest[0].(*sql.RawBytes)))
			firsts = append(firsts, first)
		}
		assert.Must(assert.NoError(rows.Err()))
		rows.Close()
		return firsts, handlerReads() - before
	}

	reads := map[string]map[int]int{}
	note := func(name string, width, calls int) {
		if reads[name] == nil {
			reads[name] = map[int]int{}
		}
		reads[name][width] = calls
	}
	const flows = 8
	for _, width := range []int{1000, 8000} {
		// The tree: a root and its children, interrupted, width steps between them, each flow's last interrupted.
		var tree []int
		for i := range flows {
			root := 0
			if i > 0 {
				root = tree[0]
			}
			res, err := db.ExecContext(ctx, "INSERT INTO dwarf_flows (flow_token, workflow_url, workflow_name, graph, graph_hash, status, root_flow_id, time_budget_ms)"+
				" VALUES ('rtok', 'u', 'W', ?, '', '"+workflow.StatusInterrupted+"', ?, 1000)", []byte("{}"), root)
			assert.Must(assert.NoError(err))
			id64, err := res.LastInsertId()
			assert.Must(assert.NoError(err))
			id := int(id64)
			if i == 0 {
				_, err = db.ExecContext(ctx, "UPDATE dwarf_flows SET root_flow_id=? WHERE flow_id=?", id, id)
				assert.Must(assert.NoError(err))
			}
			tree = append(tree, id)
			last := width/flows - 1
			_, err = db.ExecContext(ctx, steps+" SELECT ?, 1, 'tree', 'A', 'a',"+
				" CASE WHEN n=? THEN '"+workflow.StatusInterrupted+"' ELSE '"+workflow.StatusCompleted+"' END, 1000, 0,"+
				" CASE WHEN n=? THEN ? ELSE 0 END, CASE WHEN n=? THEN NOW_UTC() ELSE '9999-12-31 23:59:59' END"+
				" FROM "+numbers+" WHERE n<=? ORDER BY n", id, last, last, id, last, last)
			assert.Must(assert.NoError(err))
		}
		// A flow of width steps whose last interrupted step has been woken.
		cleared := 700000000 + width
		_, err = db.ExecContext(ctx, steps+" SELECT ?, 1, 'clear', 'A', 'a', '"+workflow.StatusRunning+"', 1000, 0, 0,"+
			" '9999-12-31 23:59:59' FROM "+numbers+" WHERE n<?", cleared, width)
		assert.Must(assert.NoError(err))
		var rootLeaf int
		assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND status='"+workflow.StatusInterrupted+"'", tree[0]).Scan(&rootLeaf)))
		for _, table := range []string{"dwarf_steps", "dwarf_flows"} {
			_, err = db.ExecContext(ctx, "ANALYZE TABLE "+table)
			assert.Must(assert.NoError(err))
		}

		firsts, calls := read(nextInterruptedFor(driver), tree[0])
		assert.Equal([]int{rootLeaf}, firsts, "the wake's next interrupted step at %d steps", width)
		note("the wake's next interrupted step", width, calls)

		firsts, calls = read(nextInterruptedFor(driver), cleared)
		assert.Len(firsts, 0, "the wake's read of a flow with none left at %d steps", width)
		note("the wake's read of a flow with none left", width, calls)

		firsts, calls = read(snapshotPromptSQL(driver), tree[0])
		assert.Len(firsts, 1, "Snapshot's prompt at %d steps", width)
		note("Snapshot's prompt", width, calls)

		firsts, calls = read(interruptedLeavesSQL(driver), tree[0])
		assert.Equal(tree, firsts, "Resume's selection at %d steps: one interrupted step a flow", width)
		note("Resume's selection", width, calls)
	}
	for name, calls := range reads {
		t.Logf("%s: handler calls by width %v", name, calls)
		assert.True(calls[8000] <= 2*calls[1000], "%s grew with the tree: %v", name, calls)
		assert.True(calls[1000] < 8*flows, "%s read past the interrupted steps: %v", name, calls)
	}
}

// TestInterruptedReads_TheTreesStepsWhateverTheShardHolds pins the access path of the reads of a tree's interrupted
// steps on MySQL and MariaDB under two spreads of the shard's other steps that mislead their statistics: few steps
// interrupted among 50,000 that are not, and 40,000 steps interrupted in one unrelated flow beside 60,000 completed,
// the statistics sampling one page in each, as those of a table of any real size sample a few dozen. Nearly every step is
// under interrupted_flow_id's 0, so the statistics price a read by it at a large share of the table, and left to them
// both servers read the whole table for Resume's selection under either. The sample is random, so the reads are made
// under eight samples, an ANALYZE each: the plan the statement states holds under every one, where a plan left to
// the estimates reads the table under some. Each read - the chain wake's, Snapshot's prompt and Resume's selection of
// an eight-flow tree, one interrupted step a flow - reads the tree's steps, against a bound far under the table.
// Counted as TestInterruptedReads_ReadOnlyTheInterruptedSteps counts, with index condition pushdown off.
func TestInterruptedReads_TheTreesStepsWhateverTheShardHolds(t *testing.T) {
	t.Parallel()
	digits := "(SELECT 0 AS n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4" +
		" UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9)"
	numbers := "(SELECT a.n + 10*b.n + 100*c.n + 1000*d.n + 10000*e.n AS n FROM " +
		strings.Join([]string{digits + " a", digits + " b", digits + " c", digits + " d", digits + " e"}, " CROSS JOIN ") + ") nums"
	steps := "INSERT INTO dwarf_steps (flow_id, step_depth, step_token, task_name, task_url, status, time_budget_ms, flow_created_hour, interrupted_flow_id, interrupted_at)"
	spreads := map[string][]string{
		"few_interrupted": {
			steps + " SELECT 800000000+n%500, 1, 'other', 'A', 'a', '" + workflow.StatusCompleted + "', 1000, 0, 0, '9999-12-31 23:59:59'" +
				" FROM " + numbers + " WHERE n<50000",
			"ALTER TABLE dwarf_steps STATS_SAMPLE_PAGES=1",
		},
		"many_interrupted_elsewhere": {
			steps + " SELECT 800000000+n%500, 1, 'other', 'A', 'a', '" + workflow.StatusCompleted + "', 1000, 0, 0, '9999-12-31 23:59:59'" +
				" FROM " + numbers + " WHERE n<60000",
			steps + " SELECT 900000000, 1, 'other', 'A', 'a', '" + workflow.StatusInterrupted + "', 1000, 0, 900000000, NOW_UTC()" +
				" FROM " + numbers + " WHERE n<40000",
			"ALTER TABLE dwarf_steps STATS_SAMPLE_PAGES=1",
		},
	}
	for name, seed := range spreads {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			ctx := t.Context()
			e := NewEngineUnderTest(t.Name())
			defer e.Shutdown(context.Background())
			e.SetHost(hosts.NewMux())
			assert.Must(assert.NoError(e.Startup(ctx)))
			db := firstShard(e).DB()
			driver := db.DriverName()
			if driver != "mysql" && driver != "mariadb" {
				t.Skip("handler calls are MySQL's and MariaDB's")
			}
			for _, stmt := range seed {
				_, err := db.ExecContext(ctx, stmt)
				assert.Must(assert.NoError(err))
			}
			// The tree: a root and seven children, each with one interrupted step.
			var tree []int
			for i := range 8 {
				root := 0
				if i > 0 {
					root = tree[0]
				}
				res, err := db.ExecContext(ctx, "INSERT INTO dwarf_flows (flow_token, workflow_url, workflow_name, graph, graph_hash, status, root_flow_id, time_budget_ms)"+
					" VALUES ('rtok', 'u', 'W', ?, '', '"+workflow.StatusInterrupted+"', ?, 1000)", []byte("{}"), root)
				assert.Must(assert.NoError(err))
				id64, err := res.LastInsertId()
				assert.Must(assert.NoError(err))
				id := int(id64)
				if i == 0 {
					_, err = db.ExecContext(ctx, "UPDATE dwarf_flows SET root_flow_id=? WHERE flow_id=?", id, id)
					assert.Must(assert.NoError(err))
				}
				tree = append(tree, id)
				_, err = db.ExecContext(ctx, steps+" VALUES (?, 1, 'tree', 'A', 'a', '"+workflow.StatusInterrupted+"', 1000, 0, ?, NOW_UTC())", id, id)
				assert.Must(assert.NoError(err))
			}
			conn, err := db.Conn(ctx)
			assert.Must(assert.NoError(err))
			defer conn.Close()
			_, err = conn.ExecContext(ctx, "SET SESSION optimizer_switch='index_condition_pushdown=off'")
			assert.Must(assert.NoError(err))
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
			// read runs stmt on the connection and returns its row count and the handler calls it took.
			read := func(stmt string) (n int, calls int) {
				before := handlerReads()
				rows, err := conn.QueryContext(ctx, stmt, tree[0])
				assert.Must(assert.NoError(err))
				for rows.Next() {
					n++
				}
				assert.Must(assert.NoError(rows.Err()))
				rows.Close()
				return n, handlerReads() - before
			}
			most := map[string]int{}
			for range 8 {
				for _, table := range []string{"dwarf_steps", "dwarf_flows"} {
					_, err := db.ExecContext(ctx, "ANALYZE TABLE "+table)
					assert.Must(assert.NoError(err))
				}
				for _, r := range []struct {
					name string
					stmt string
					rows int
				}{
					{"the wake's next interrupted step", nextInterruptedFor(driver), 1},
					{"Snapshot's prompt", snapshotPromptSQL(driver), 1},
					{"Resume's selection", interruptedLeavesSQL(driver), len(tree)},
				} {
					n, calls := read(r.stmt)
					most[r.name] = max(most[r.name], calls)
					assert.Equal(r.rows, n, "%s: one interrupted step a flow", r.name)
				}
			}
			for name, calls := range most {
				t.Logf("%s: at most %d handler calls", name, calls)
				assert.True(calls < 1000, "%s read past the tree's interrupted steps: %d handler calls", name, calls)
			}
		})
	}
}
