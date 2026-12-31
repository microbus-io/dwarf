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
	"log/slog"
	"math"
	"os"
	"slices"
	"strconv"
	"time"

	"github.com/microbus-io/dwarf/internal/accessors"
	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/seamster"
)

// This file is the engine's test-support surface. NewEngineUnderTest wires an engine for isolated testing,
// and init registers the internal/accessors that reach the internals a black-box test (one
// in another package, e.g. fixtures) legitimately needs - the shard set for row inspection, the
// instrumentation seams for deterministic race control, and the live tables in every status and an archiving
// pass with no grace, for a test that lists or purges what it just closed. The seam names live in
// internal/diagnostics, so none of this is on the engine's exported surface. A test that needs to drive an unexported method or forge
// internal columns directly (failStep, the refiller, pool sizing, ...) stays a white-box test in package
// engine, where it reaches those directly.

// NewEngineUnderTest creates an engine for a test, with databases of its own. They are dropped when the last engine
// that uses them shuts down. Configure it, start it and shut it down as you would any other engine. It needs a host,
// but no shard:
//
//	eng := engine.NewEngineUnderTest(t.Name())
//	defer eng.Shutdown(ctx)
//	eng.SetHost(host)
//	err := eng.Startup(ctx)
//
// testName says which engines share their databases. In one process, engines with the same name act as replicas of one
// deployment, and engines with different names are independent. A test that needs several independent engines gives
// each a name of its own, such as t.Name()+"#2". The name need not be that of a test.
//
// The databases are SQLite databases in memory. To run your tests against another database server, set the
// SEQUEL_TESTING_DSN environment variable to its connection string, or register shards with one. If a test has several
// shards, put a "%d" in the name of the database, which stands for the index of the shard. An engine opens at most 4
// connections to each shard, so do not measure throughput with it.
//
// The engine logs errors to stderr. Set the DWARF_TESTING_LOG_LEVEL environment variable to "info" or "debug" to see
// more, or to "off" to see nothing, or call SetLogger, which replaces the logger. In a benchmark, turn logging off.
//
// Unlike other engines, this one does no background work: it does not archive, delete or expire flows, recover the
// tasks of a crashed replica, or wake steps that wait for long. Expect the following in a test:
//
//   - A Sleep or a Retry backoff of more than a minute never ends.
//   - A Cancel or Terminate of a flow that is interrupted is recorded, but the flow never closes, and an Await of it
//     runs out of time. The same holds if the flow sleeps or backs off for more than a minute, or if any of its
//     branches waits like that. After a shorter wait, the flow closes when the wait ends.
//   - ListClosed never shows a closed flow, and Purge never removes one. Use ListRecentlyClosed, Await or Snapshot.
//   - A deleted flow, and one with DeleteOnCompletion, can still be read with Await and Snapshot.
func NewEngineUnderTest(testName string) *Engine {
	e := NewEngine()
	level := slog.LevelError
	silent := false
	if s := os.Getenv("DWARF_TESTING_LOG_LEVEL"); s != "" {
		switch s {
		case "silent", "off":
			silent = true
		default:
			_ = level.UnmarshalText([]byte(s))
		}
	}
	if silent {
		_ = e.SetLogger(slog.New(slog.DiscardHandler))
	} else {
		_ = e.SetLogger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
	}
	// database.TestID hashes the name to a short, bounded id (the SQL identifier limit) and salts it with a
	// per-PROCESS nonce, so concurrent `go test` runs of one package do not derive the same database name and
	// drop it out from under each other. A non-empty testHashedID becomes Config.TestID at Open, which
	// switches the ShardSet's open path onto the isolated-test path; it is set on a fresh engine, so it is in
	// place long before any shard opens.
	e.testHashedID = database.TestID(testName)
	// A pass in a day's last moments archives as at any other time: the quiet margin is pinned by its own test, and
	// left on it would hold back every archiving test that runs then.
	e.noReapQuiet = true
	// The janitors run their jobs only when a test drives them (drainJanitors, accessors.DrainJanitors): polling every
	// second from Startup, they would race every test that holds a due tree in the live tables for a moment - a Delete
	// then a Fork expecting 409, a root backdated past the grace. A test of the background running sets it false.
	e.janitorManual = true
	for _, v := range []struct {
		name string
		set  func(int) error
	}{{"DWARF_TESTING_STAGE_ROWS", e.setStageRows}, {"DWARF_TESTING_STAGE_BYTES", e.setStageBytes}} {
		if s := os.Getenv(v.name); s != "" {
			n, err := strconv.Atoi(s)
			if err == nil {
				err = v.set(n)
			}
			if err != nil {
				panic(v.name + " must be a whole number of at least 0, not " + strconv.Quote(s))
			}
		}
	}
	return e
}

func init() {
	accessors.DB = func(eng any) *database.ShardSet { return &eng.(*Engine).db }
	accessors.Seams = func(eng any) *seamster.Seamster { return eng.(*Engine).diags.Seams() }
	accessors.SetRefillInterval = func(eng any, d time.Duration) error { return eng.(*Engine).setRefillInterval(d) }
	accessors.SetArchiveDay = func(eng any, d time.Duration) error { return eng.(*Engine).setArchiveDay(d) }
	accessors.SetArchiveGrace = func(eng any, d time.Duration) error { return eng.(*Engine).setArchiveGrace(d) }
	accessors.SetStageRows = func(eng any, n int) error { return eng.(*Engine).setStageRows(n) }
	accessors.SetMaxFanOutWidth = func(eng any, n int) error { return eng.(*Engine).setMaxFanOutWidth(n) }
	accessors.SetStageBytes = func(eng any, n int) error { return eng.(*Engine).setStageBytes(n) }
	accessors.ListLive = func(eng any, ctx context.Context, query workflow.Query) (summaries []workflow.FlowSummary, err error) {
		e := eng.(*Engine)
		ctx, release, err := e.admitIngress(ctx, "")
		if err != nil {
			return nil, err
		}
		defer release(&err)
		summaries, err = e.listLive(ctx, query, slices.Concat(openStatuses, database.TerminalStatuses), "list_open")
		return summaries, err
	}
	accessors.DrainJanitors = func(eng any, ctx context.Context) { eng.(*Engine).drainJanitors(ctx) }
	accessors.DrainJanitorKinds = func(eng any, ctx context.Context, kinds ...string) {
		eng.(*Engine).drainJanitorKinds(ctx, kinds...)
	}
	accessors.FlowsClosed = func(eng any) int64 { return eng.(*Engine).flowsClosedCount.Load() }
	accessors.ArchiveDays = func(eng any, ctx context.Context, shard int) ([]int, error) {
		a := eng.(*Engine).archiveOn(shard)
		if a == nil {
			return nil, nil
		}
		if err := a.Refresh(ctx); err != nil {
			return nil, err
		}
		return a.DaysIn(math.MinInt, math.MaxInt), nil
	}
	accessors.ShardBudget = func(rttMs float64, serverMax int) int { return shardBudget(ShardSpec{}, rttMs, serverMax, "pgx") }
}
