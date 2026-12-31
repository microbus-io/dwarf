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

// Package database owns the engine's sharded SQL connections. A [ShardSet] opens and migrates every shard, finds a
// shard by its index, runs an operation on all shards at once, and closes them. A [Shard] orders access to its
// connections by turns, and bounds each call by a deadline. How many connections a shard gets is the caller's decision,
// passed in [Config] and then to [ShardSet.SetShardPool].
//
//	var set database.ShardSet
//	err := set.Open(ctx, database.Config{Shards: shards, TurnsPerConn: 2, Diags: diags})
//	set.SetShardPool(1, idle, open) // the turns let every caller through unordered until a shard is sized
//	...
//	set.CloseTurns() // releases the callers waiting for a turn
//	set.Close()      // once the work on the shards has finished
//
// Importing the package registers the virtual function SEEK_FROM(table, index(column)) with sequel, for the whole
// process. An UPDATE or DELETE whose WHERE clause is not one primary-key equality carries it before the WHERE, so that
// SQL Server reaches the rows by a seek on that index rather than by a scan, which waits on rows that other
// transactions hold. An index of 1 is the primary key. The table must be the statement's own target, and the WHERE
// clause must restrict the column by = or IN. On the other databases it expands to nothing, but a malformed call fails
// on all of them.
//
//	UPDATE dwarf_steps SET status=? SEEK_FROM(dwarf_steps, 1(step_id)) WHERE step_id IN (...)
//	DELETE FROM dwarf_flows SEEK_FROM(dwarf_flows, idx_dwarf_flows_root(root_flow_id)) WHERE root_flow_id IN (...)
package database

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"

	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/migrations"
	"github.com/microbus-io/dwarf/internal/turnstile"
)

// sequenceName namespaces this engine's migrations in sequel_migrations; do not change once deployed.
const sequenceName = "github.com/microbus-io/dwarf"

// ShardConfig is the configuration that one shard opens with: its data source name and the size of its connection pool,
// which stays in effect until [ShardSet.SetShardPool] changes it.
type ShardConfig struct {
	// DSN is the data source name of the shard's database, whose form tells sequel the driver. It is not a template, so
	// a percent-encoded credential or a "%d" in it stays as it is. An empty DSN fails Open. Some connection options are
	// set for you: loc is UTC on MySQL and MariaDB whatever the DSN says, and unless the DSN chooses otherwise, the
	// session's time zone is UTC on PostgreSQL and busy_timeout is 2 seconds on SQLite.
	//
	// In test mode (Config.TestID set) DSN is a template instead: a "%d" is replaced with the shard index, so that each
	// shard gets a database of its own. If DSN is empty there, the SEQUEL_TESTING_DSN environment variable is used, and
	// without that, a SQLite database in memory.
	DSN string
	// MaxIdleConns is how many idle connections the pool keeps. At 0 or less it keeps none.
	MaxIdleConns int
	// MaxOpenConns is how many connections the pool opens at most. Set it to at least 1: database/sql takes 0 or less
	// as no limit.
	MaxOpenConns int
}

// Config is the configuration that [ShardSet.Open] opens a set with.
type Config struct {
	// Shards maps each shard index to its configuration. An index must be at least 1, and the indices need not be
	// contiguous. A nil or empty map stands for a single shard 1 with an empty DSN, 2 idle and 8 open connections,
	// which opens only in test mode.
	Shards map[int]ShardConfig
	// TestID turns on test mode when it is not empty: each shard opens an isolated database made for the test, which is
	// dropped when the last set using it closes. In one process, sets with the same TestID and DSNs share their
	// databases. The TestID function derives one from a test's name.
	TestID string
	// TestConnCap caps the pool of every shard at this many connections in test mode, so that tests running in parallel
	// stay under their server's connection limit. Open reserves the connections of all its shards at once from a budget
	// that the process shares per driver, and Close gives them back. While the budget is used up, Open waits for other
	// sets to close, even past the end of its ctx. 0 means no cap and no reservation, and TestConnCap is ignored
	// outside test mode.
	TestConnCap int
	// TurnsPerConn is how many turns a shard admits at once for each connection of its pool. SetShardPool applies it.
	// Until then, or if TurnsPerConn is 0, the shard's turns let every caller through unordered.
	TurnsPerConn int

	// Diags is what the shards' databases report through: its logger, which gets only records above debug level, and
	// its tracer and meter providers. If nil, they report nowhere.
	Diags *diagnostics.Diags
}

// ShardSet is the engine's set of open, migrated database shards. The zero value is an empty set, ready to Open. The
// shards do not change between Open and Close, so you can size per-shard state from Indices or NumShards. An index is
// at least 1, and the indices need not be contiguous.
//
// A ShardSet is safe for concurrent use, except that Open must not run at the same time as another Open or a Close.
type ShardSet struct {
	mu      sync.RWMutex
	shards  map[int]*Shard
	indices []int // sorted ascending
	// turns holds each shard's turnstile, made by its first SetShardPool. A fresh set per Open: counts left over
	// from a previous run would bound this one against pools it no longer has.
	turns        *turnstile.Set
	turnsPerConn int
	// testConnCap (>0 only in test mode) caps every pool push (SetShardPool) so the engine's derived pool sizing
	// can never grow a pool past what was reserved from the global budget at Open; releaseBudget frees that
	// reservation, called exactly once at Close (or Open's failure path). See testbudget.go.
	testConnCap   int
	releaseBudget func()
}

// Open opens every shard of cfg and brings its schema up to date, then measures its server: the round-trip time, the
// connection limit and the clock ([Shard.RTT], [Shard.MaxConnections], [Shard.Opened]). If a shard fails to open, Open
// closes the shards it has opened and returns the error, which leaves the set empty for another try. The migrations
// that completed stay. A measurement that fails does not fail Open: it reads as 0.
//
// An index under 1, or two shards with the same DSN, is a 400. The DSNs are compared as text, so two spellings of one
// database are not caught: it would open as two shards, which corrupts both. On PostgreSQL, Open fails if the role that
// it connects as does not own the engine's tables.
//
// Only ctx bounds the migrations, so on a context without a deadline a server that hangs holds Open for good. After a
// successful Open, Close the set before you open it again, or the connections of the first Open leak.
func (s *ShardSet) Open(ctx context.Context, cfg Config) error {
	shards := cfg.Shards
	if len(shards) == 0 {
		shards = map[int]ShardConfig{1: {MaxIdleConns: 2, MaxOpenConns: 8}}
	}
	indices := make([]int, 0, len(shards))
	for idx := range shards {
		if idx < 1 {
			return errors.New("shard index must be at least 1", http.StatusBadRequest)
		}
		indices = append(indices, idx)
	}
	slices.Sort(indices)
	dbs := make(map[int]*sequel.DB, len(indices))

	// Reserve the whole engine's connection budget up front (test mode only), before any pool opens a
	// connection during migration. The driver is read from a throwaway lazy handle - sequel.Open opens no
	// connection, so this costs nothing and needs no server round trip. One atomic acquire of the full
	// cap*shards weight; see testbudget.go for why it is not per-connection or per-shard.
	releaseBudget := func() {}
	if cfg.TestID != "" && cfg.TestConnCap > 0 {
		probe, err := sequel.Open("", resolveShardDSN(cfg, indices[0], shards[indices[0]].DSN))
		if err != nil {
			return errors.Trace(err)
		}
		driver := probe.DriverName()
		probe.Close()
		releaseBudget = acquireTestBudget(driver, int64(cfg.TestConnCap)*int64(len(indices)))
	}
	closeAll := func() {
		for _, db := range dbs {
			db.Close()
		}
		releaseBudget()
	}
	seen := make(map[string]int, len(indices))
	for _, idx := range indices {
		dsn := resolveShardDSN(cfg, idx, shards[idx].DSN)
		// Two shards resolving to the same database would collapse onto one another - distinct flows would
		// share flow_id sequences and every cross-shard invariant breaks. Only equal text is caught: two spellings of
		// one database pass.
		if prev, ok := seen[dsn]; ok {
			closeAll()
			return errors.New("shards %d and %d resolve to the same DSN", prev, idx, http.StatusBadRequest)
		}
		seen[dsn] = idx
		db, err := openShard(ctx, cfg, dsn, shards[idx])
		if err != nil {
			closeAll()
			return errors.Trace(err)
		}
		dbs[idx] = db
	}
	turns := turnstile.NewSet()
	opened := make(map[int]*Shard, len(dbs))
	for _, idx := range indices {
		// Measured now, before anything takes a turn on the shard, so the probes need none.
		db := dbs[idx]
		sh := &Shard{index: idx, db: db, turns: turns, rtt: probeRTT(ctx, db), serverMax: readMaxConnections(ctx, db)}
		var roundTrip time.Duration
		sh.openedOnServer, sh.openedLocal, roundTrip = readClock(ctx, db)
		// The engine keeps time on the server's clock, so an offset moves nothing it stores or compares; it skews how
		// the times the engine reports read against this host's. Measured once, here: a drift since is not seen.
		if offset := sh.openedOnServer.Sub(sh.openedLocal); !sh.openedOnServer.IsZero() && offset.Abs() > clockOffsetLogged+roundTrip/2 {
			cfg.Diags.Logger().InfoContext(ctx, "Shard's database clock is offset from this process's clock",
				"shard", idx, "offset", offset.Round(time.Millisecond).String(), "uncertainty", (roundTrip/2 + time.Millisecond).Round(time.Millisecond).String())
		}
		opened[idx] = sh
	}
	s.mu.Lock()
	s.shards = opened
	s.indices = indices
	s.turns = turns
	s.turnsPerConn = cfg.TurnsPerConn
	if cfg.TestID != "" {
		s.testConnCap = cfg.TestConnCap
	}
	s.releaseBudget = releaseBudget
	s.mu.Unlock()
	return nil
}

// resolveShardDSN resolves one shard's DSN.
//
// In PRODUCTION the operator's DSN is used exactly as given - no formatting, no substitution. A DSN is a
// credential-bearing string and percent-encoding in it is routine (`p%40ss` for a password `p@ss`). Do not
// run it through fmt.Sprintf: it interprets EVERY `%` as a verb, not just `%d`, so `%40s` parses as "width
// 40, verb s", swallows the shard index there, and leaves the real `%d` with no argument
// (`%!d(MISSING)`) - and the driver fails with an opaque parse error naming neither the shard nor the
// cause. Shards are declared one by one with their own DSN, so production needs no template.
//
// In TEST MODE the DSN is a template by design - one base is shared across shards and `%d` is what makes
// each shard's database distinct (the per-shard isolation the fixtures rely on).
// The substitution is a literal ReplaceAll, so it still cannot interpret any other `%` sequence.
func resolveShardDSN(cfg Config, shardIndex int, dsn string) string {
	if cfg.TestID == "" {
		return dsn
	}
	if dsn == "" {
		dsn = os.Getenv("SEQUEL_TESTING_DSN")
		if dsn == "" {
			dsn = "file:dwarf_%d?mode=memory&cache=shared"
		}
	}
	return strings.ReplaceAll(dsn, "%d", strconv.Itoa(shardIndex))
}

// scanUTC returns a DSN's driver, and the DSN with MySQL's and MariaDB's loc set to UTC, whatever it was. Every time
// column holds a UTC wall clock with no zone, which their driver places in loc: another one shifts every time read, and
// moves a wall clock that loc skips for daylight saving. The other drivers read such a column as UTC.
func scanUTC(dsn string) (driverName string, utcDSN string, err error) {
	db, err := sequel.Open("", dsn) // connects to nothing
	if err != nil {
		return "", "", errors.Trace(err)
	}
	driverName = db.DriverName()
	db.Close()
	if driverName != "mysql" && driverName != "mariadb" {
		return driverName, dsn, nil
	}
	for _, scheme := range []string{"mysql://", "mariadb://"} {
		if len(dsn) >= len(scheme) && strings.EqualFold(dsn[:len(scheme)], scheme) {
			dsn = dsn[len(scheme):]
			break
		}
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return "", "", errors.Trace(err)
	}
	cfg.Loc = time.UTC
	return driverName, cfg.FormatDSN(), nil
}

// openShard opens and migrates one shard from its resolved DSN, in test mode first wrapping it via
// sequel.CreateTestingDatabase into an isolated, auto-dropped database.
func openShard(ctx context.Context, cfg Config, dsn string, sc ShardConfig) (*sequel.DB, error) {
	driverName, dsn, err := scanUTC(dsn)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if cfg.TestID != "" {
		dsn, err = sequel.CreateTestingDatabase(driverName, dsn, cfg.TestID)
		if err != nil {
			return nil, errors.Trace(err)
		}
	}
	db, err := openAndMigrate(ctx, cfg, driverName, dsn, sc)
	if err != nil {
		return nil, errors.Trace(err)
	}
	return db, nil
}

// openAndMigrate opens a single connection, applies pool sizes and telemetry, runs schema migrations, and checks that
// the connection's role owns the tables.
func openAndMigrate(ctx context.Context, cfg Config, driverName, dsn string, sc ShardConfig) (*sequel.DB, error) {
	db, err := sequel.Open(driverName, dsn)
	if err != nil {
		return nil, errors.Trace(err)
	}
	idle, open := sc.MaxIdleConns, sc.MaxOpenConns
	if cfg.TestID != "" && cfg.TestConnCap > 0 {
		// Clamp the initial pool too, not just the engine's later SetShardPool pushes, so a shard's
		// migration and bootstrap never open more than the reserved budget.
		idle = min(idle, cfg.TestConnCap)
		open = min(open, cfg.TestConnCap)
	}
	db.SetMaxIdleConns(idle)
	db.SetMaxOpenConns(open)
	// Drain idle connections and recycle aged ones - but not on SQLite, whose in-memory test databases are
	// dropped the moment their last connection closes (a closed idle/expired conn would lose the data).
	if db.DriverName() != "sqlite" {
		db.SetConnMaxIdleTime(2 * time.Minute)
		db.SetConnMaxLifetime(1 * time.Hour)
	}
	applyTelemetry(cfg, db)
	// On Open's context alone, the host's Startup's: a deadline of the engine's here fails every Startup once a
	// migration outgrows it.
	err = db.Migrate(ctx, sequenceName, migrations.Live())
	if err == nil {
		err = checkOwner(ctx, db)
	}
	if err != nil {
		db.Close()
		return nil, errors.Trace(err)
	}
	return db, nil
}

// checkOwner fails unless the connection's role owns the live flow and step tables, on PostgreSQL, where a table
// belongs to the role that made it: a replica connecting as another role makes archive day tables its peers cannot
// drop, and runs later migrations that cannot alter the tables. It is not retried; nothing short of a different
// role clears it.
func checkOwner(ctx context.Context, db *sequel.DB) error {
	ctx, cancel := openDeadline(ctx)
	defer cancel()
	if db.DriverName() != "pgx" {
		return nil
	}
	for _, table := range []string{"dwarf_flows", "dwarf_steps"} {
		var owner, user string
		err := db.QueryRowContext(ctx,
			"SELECT pg_get_userbyid(relowner), current_user FROM pg_class WHERE oid=?::regclass", table).Scan(&owner, &user)
		if err != nil {
			return errors.Trace(err)
		}
		if owner != user {
			return errors.New("table %s is owned by role %q, but this replica connects as %q; every replica of a shard must"+
				" connect as the role that owns its tables", table, owner, user)
		}
	}
	return nil
}

// applyTelemetry points a shard's sequel DB at the configured logger, tracer provider and meter provider. The logger
// passes nothing at debug level: sequel logs every statement there, and a step runs several, which would bury
// everything else at that level. Its migrations, logged at info, pass.
func applyTelemetry(cfg Config, db *sequel.DB) {
	db.SetLogger(slog.New(aboveDebug{cfg.Diags.Logger().Handler()}))
	db.SetTracerProvider(cfg.Diags.TracerProvider())
	db.SetMeterProvider(cfg.Diags.MeterProvider())
}

// Shard returns the shard of the given index. If the set has no such shard, or is not open, the error is the 404
// "flow not found" of a flow key that matches no flow, so it can go to the caller who passed the key.
func (s *ShardSet) Shard(n int) (*Shard, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sh, ok := s.shards[n]
	if !ok {
		return nil, errors.New("flow not found", http.StatusNotFound)
	}
	return sh, nil
}

// Has reports whether the set has an open shard of the given index.
func (s *ShardSet) Has(n int) bool {
	s.mu.RLock()
	_, ok := s.shards[n]
	s.mu.RUnlock()
	return ok
}

// NumShards returns the number of open shards, 0 before Open and after Close.
func (s *ShardSet) NumShards() int {
	s.mu.RLock()
	n := len(s.shards)
	s.mu.RUnlock()
	return n
}

// Indices returns the indices of the open shards in ascending order, in a slice that is the caller's to keep.
func (s *ShardSet) Indices() []int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.indices)
}

// OnEach calls op once for every shard, on all shards at the same time, and returns when every call has returned. op
// must therefore be safe to run concurrently with itself, takes its own turn on the shard, and sets its own deadline. A
// set that is not open has no shards, so OnEach returns nil without calling op.
//
// A failure on one shard neither stops nor cancels the others, whose work stays done. If any call fails, OnEach returns
// one error, that of the lowest failing shard index, with the index in its "shard" property.
func (s *ShardSet) OnEach(ctx context.Context, op func(ctx context.Context, db *sequel.DB, shard int) error) error {
	// The "shard" property is a named pair: this errors package reads an unnamed int as an HTTP status code.
	indices := s.Indices()
	if len(indices) == 1 {
		sh, err := s.Shard(indices[0])
		if err != nil {
			return errors.Trace(err, "shard", indices[0])
		}
		return errors.Trace(op(ctx, sh.DB(), indices[0]), "shard", indices[0])
	}
	errs := make([]error, len(indices))
	var wg sync.WaitGroup
	for i, idx := range indices {
		wg.Go(func() {
			sh, err := s.Shard(idx)
			if err != nil {
				errs[i] = err
				return
			}
			errs[i] = op(ctx, sh.DB(), idx)
		})
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			return errors.Trace(err, "shard", indices[i])
		}
	}
	return nil
}

// SetShardPool sets how many connections shard n keeps idle and opens at most, and lets Config.TurnsPerConn turns per
// open connection through at once. In test mode Config.TestConnCap caps the pool, but the turns still follow the open
// that you pass. Change a pool only through this method, never on the shard's own database, which would leave the turns
// and the cap behind. Pass an open of at least 1: database/sql takes 0 or less as no limit, and the turns then stay as
// they were. If the set has no shard n, SetShardPool does nothing.
func (s *ShardSet) SetShardPool(n, idle, open int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sh, ok := s.shards[n]
	if !ok {
		return
	}
	// The turns are sized from the pool asked for, before the test-mode cap.
	turns := s.turnsPerConn * open
	if s.testConnCap > 0 {
		idle = min(idle, s.testConnCap)
		open = min(open, s.testConnCap)
	}
	sh.db.SetMaxOpenConns(open)
	sh.db.SetMaxIdleConns(idle)
	if turns > 0 {
		s.turns.Resize(n, turns)
	}
}

// Gate returns a [Gate] on the turns of the set's shards. Call it after Open, and again after the set is opened anew: a
// gate made before Open orders nothing, and never reports that the turns have closed.
func (s *ShardSet) Gate() *Gate {
	s.mu.RLock()
	defer s.mu.RUnlock()
	turns := s.turns
	if turns == nil {
		turns = turnstile.NewSet()
	}
	return &Gate{gate: turns.Gate(bandCommon)}
}

// Turns returns, by shard index, how many turns are free and how many callers wait for one, for metrics. A shard that
// SetShardPool has not sized yet is not in the maps. The number of free turns is negative while more are held than the
// shard admits, after its pool shrank.
func (s *ShardSet) Turns() (available, waiting map[int]int) {
	s.mu.RLock()
	turns := s.turns
	s.mu.RUnlock()
	if turns == nil {
		return nil, nil
	}
	return turns.Snapshot()
}

// CloseTurns releases every caller waiting for a turn, and lets every later caller through unordered. A [Gate] reports
// ok as false from then on, which tells its callers to take no new work. The shards stay open so that work under way
// can finish: call CloseTurns first when you stop, and Close when that work is done. The turns open again only with the
// next Open. Calling it twice, or before Open, is harmless.
func (s *ShardSet) CloseTurns() {
	s.mu.RLock()
	turns := s.turns
	s.mu.RUnlock()
	if turns != nil {
		turns.Close()
	}
}

// Close closes the shards' turns and connections and empties the set, which can then be opened again. Finish the work
// on the shards first: a call on a [Shard] kept past Close fails. In test mode, closing the last set on a test database
// drops it. Calling Close twice, or on a set that is not open, is harmless.
func (s *ShardSet) Close() {
	s.CloseTurns()
	s.mu.Lock()
	for _, sh := range s.shards {
		sh.db.Close()
	}
	s.shards = nil
	s.indices = nil
	s.testConnCap = 0
	release := s.releaseBudget
	s.releaseBudget = nil
	s.mu.Unlock()
	// Release the global test budget outside the lock (it may wake a blocked Open on another goroutine).
	if release != nil {
		release()
	}
}

// aboveDebug passes on what its handler would, except debug records.
type aboveDebug struct {
	slog.Handler
}

// Enabled is the handler's answer for a level above debug, and false at debug and below.
func (h aboveDebug) Enabled(ctx context.Context, level slog.Level) bool {
	return level > slog.LevelDebug && h.Handler.Enabled(ctx, level)
}

// WithAttrs keeps the limit on the derived handler.
func (h aboveDebug) WithAttrs(attrs []slog.Attr) slog.Handler {
	return aboveDebug{h.Handler.WithAttrs(attrs)}
}

// WithGroup keeps the limit on the derived handler.
func (h aboveDebug) WithGroup(name string) slog.Handler {
	return aboveDebug{h.Handler.WithGroup(name)}
}
