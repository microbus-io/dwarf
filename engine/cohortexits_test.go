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
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/staterefs"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestCohortExits_Measure times a resolving fan-in's read of its cohort and its fold, on one converged cohort, with
// the exit index and then without it. DWARF_TESTING_COHORT_EXITS names the shape as <branches>x<steps>: each branch
// a chain of that many steps, the last writing result under append. With DWARF_TESTING_COHORT_LOOP=1 each branch is
// instead one task that loops that many times, appending a 200-byte message to msgs under append, so a branch hands
// its fan-in a list held by one anchor per iteration. The state cache is kept to a byte, so every fold reads its anchors. A
// measurement, not a pin: it runs only when the shape is named.
func TestCohortExits_Measure(t *testing.T) {
	shape := os.Getenv("DWARF_TESTING_COHORT_EXITS")
	w, d, _ := strings.Cut(shape, "x")
	width, _ := strconv.Atoi(w)
	depth, _ := strconv.Atoi(d)
	if width <= 0 || depth <= 0 {
		t.Skip("set DWARF_TESTING_COHORT_EXITS to <branches>x<steps> to measure")
	}
	loop := os.Getenv("DWARF_TESTING_COHORT_LOOP") == "1"
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	g := workflow.NewGraph("CohortExits")
	g.SetURL("Seed", "exits/seed")
	g.SetURL("Join", "exits/join")
	g.SetFanIn("Join")
	var lastBranch, joinAt atomic.Int64
	if loop {
		g.SetURL("Loop", "exits/loop")
		g.SetReducer("msgs", workflow.ReducerAppend)
		g.AddTransitionForEach("Seed", "Loop", "items", "item")
		g.AddTransitionGoto("Loop", "Loop")
		g.AddTransitionChain("Loop", "Join", workflow.End)
		mux.HandleTask("exits/loop", func(ctx context.Context, f *workflow.Flow) error {
			var msgs []string
			f.Get("msgs", &msgs)
			msgs = append(msgs, fmt.Sprintf("%d-%d-%s", f.GetInt("item"), len(msgs), strings.Repeat("x", 200)))
			if err := f.Set("msgs", msgs); err != nil {
				return err
			}
			if len(msgs) < depth {
				f.Goto("Loop")
				return nil
			}
			lastBranch.Store(time.Now().UnixNano())
			return nil
		})
	} else {
		g.SetReducer("result", workflow.ReducerAppend)
		chain := []string{}
		for i := 1; i <= depth; i++ {
			name := fmt.Sprintf("S%d", i)
			g.SetURL(name, "exits/"+name)
			chain = append(chain, name)
			last := i == depth
			mux.HandleTask("exits/"+name, func(ctx context.Context, f *workflow.Flow) error {
				if last {
					lastBranch.Store(time.Now().UnixNano())
					return f.Set("result", f.GetInt("item"))
				}
				return nil
			})
		}
		g.AddTransitionForEach("Seed", "S1", "items", "item")
		g.AddTransitionChain(append(chain, "Join", workflow.End)...)
	}
	mux.HandleGraph("exits/g", g)
	mux.HandleTask("exits/seed", func(ctx context.Context, f *workflow.Flow) error {
		items := make([]int, width)
		for i := range items {
			items[i] = i
		}
		return f.Set("items", items)
	})
	mux.HandleTask("exits/join", func(ctx context.Context, f *workflow.Flow) error {
		joinAt.CompareAndSwap(0, time.Now().UnixNano())
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.SetStateCacheSize(1)))
	assert.Must(assert.NoError(e.Startup(t.Context())))

	start := time.Now()
	awaitCtx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	_, out, err := e.Run(awaitCtx, "exits/g", nil, nil)
	assert.Must(assert.NoError(err))
	assert.Must(assert.Equal(workflow.StatusCompleted, out.Status))
	total := time.Since(start)
	joinWait := time.Duration(joinAt.Load() - lastBranch.Load())

	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	driver := db.DriverName()
	var flowID, spawnID int
	var flowToken, workflowURL string
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT flow_id, step_id FROM dwarf_steps WHERE task_name='Seed'").Scan(&flowID, &spawnID)))
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT flow_token, workflow_url FROM dwarf_flows WHERE flow_id=?", flowID).Scan(&flowToken, &workflowURL)))
	var steps int
	assert.Must(assert.NoError(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=?", flowID).Scan(&steps)))
	t.Logf("shape=%dx%d loop=%v driver=%s steps=%d total=%v join-after-last-branch=%v",
		width, depth, loop, driver, steps, total.Round(time.Millisecond), joinWait.Round(time.Millisecond))

	analyze := map[string]string{"pgx": "ANALYZE dwarf_steps", "sqlite": "ANALYZE", "mysql": "ANALYZE TABLE dwarf_steps", "mariadb": "ANALYZE TABLE dwarf_steps", "mssql": "UPDATE STATISTICS dwarf_steps"}
	exitSQL := "SELECT " + exitCols + " FROM dwarf_steps WHERE flow_id=? AND lineage_id=? AND branch_exit=1 ORDER BY fan_out_ordinal, step_id"

	measure := func(label string) {
		if _, err := db.ExecContext(ctx, analyze[driver]); err != nil {
			t.Logf("analyze: %v", err)
		}
		switch driver {
		case "pgx":
			plan := []string{}
			rows, err := db.QueryContext(ctx, "EXPLAIN (ANALYZE, BUFFERS) "+exitSQL, flowID, spawnID)
			assert.Must(assert.NoError(err))
			for rows.Next() {
				var line string
				assert.Must(assert.NoError(rows.Scan(&line)))
				plan = append(plan, line)
			}
			rows.Close()
			t.Logf("%s plan:\n%s", label, strings.Join(plan, "\n"))
		case "sqlite":
			plan := []string{}
			rows, err := db.QueryContext(ctx, "EXPLAIN QUERY PLAN "+exitSQL, flowID, spawnID)
			assert.Must(assert.NoError(err))
			for rows.Next() {
				var id, parent, unused int
				var detail string
				assert.Must(assert.NoError(rows.Scan(&id, &parent, &unused, &detail)))
				plan = append(plan, detail)
			}
			rows.Close()
			t.Logf("%s plan: %s", label, strings.Join(plan, "; "))
		}
		const rounds = 15
		var reads, folds []time.Duration
		exits, anchors := 0, 0
		for range rounds {
			tx, err := db.BeginTx(ctx, nil)
			assert.Must(assert.NoError(err))
			b := newTxBatch(ctx, tx)
			var c cohortRead
			queueCohortRead(b, flowID, spawnID, &c)
			t0 := time.Now()
			assert.Must(assert.NoError(b.flush()))
			reads = append(reads, time.Since(t0))
			exits = len(c.exits)
			distinct := map[int]bool{}
			for _, x := range c.exits {
				refs, err := staterefs.Parse(x.refsJSON)
				assert.Must(assert.NoError(err))
				if ref, ok := refs["msgs"]; ok {
					for _, entry := range ref.List {
						distinct[entry.Anchor] = true
					}
					if ref.List == nil {
						distinct[ref.Anchor] = true
					}
				}
			}
			anchors = len(distinct)
			t1 := time.Now()
			_, _, _, _, err = e.fanInRow(ctx, tx, 1, flowToken, 0, spawnID, &c, "Join", g, workflowURL, 0)
			folds = append(folds, time.Since(t1))
			assert.Must(assert.NoError(err))
			assert.NoError(tx.Rollback())
		}
		slices.Sort(reads)
		slices.Sort(folds)
		t.Logf("%s: exits=%d anchors=%d read min=%v median=%v fold min=%v median=%v", label, exits, anchors,
			reads[0].Round(10*time.Microsecond), reads[rounds/2].Round(10*time.Microsecond),
			folds[0].Round(10*time.Microsecond), folds[rounds/2].Round(10*time.Microsecond))
	}

	measure("as built")
	drop := "DROP INDEX idx_dwarf_steps_exits"
	if driver == "mysql" || driver == "mariadb" || driver == "mssql" {
		drop += " ON dwarf_steps"
	}
	if _, err := db.ExecContext(ctx, drop); err != nil {
		t.Logf("no exit index to drop: %v", err)
		return
	}
	measure("without the exit index")
}
