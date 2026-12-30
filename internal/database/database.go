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

// Package database owns the engine's sharded SQL connections: it opens and migrates every shard, routes by
// 1-based shard index, orders access to each shard's connections by turns, bounds each call by its class's deadline,
// fans an operation out over all shards, and closes them. It is DB-lifecycle-complete (open → migrate → size → fan-out → close) and speaks only in
// resolved connection-pool sizes - the sizing *policy* (how many connections a worker count implies) stays with the
// caller, which hands ShardSet the computed integers via Config and SetShardPool.
//
// Importing it registers sequel's virtual function SEEK_FROM(table, index(column)), with which an UPDATE or DELETE
// reaches its rows by a seek on SQL Server (seekFrom).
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

// ShardConfig is one shard's open-time configuration: its DSN and its resolved pool sizes. The
// connection-sizing formula is the caller's concern; this package applies the two integers verbatim.
type ShardConfig struct {
	// DSN is the sequel data source name, used EXACTLY as given: it is never formatted or substituted, so
	// a percent-encoded credential survives it intact. In test mode (Config.TestID set) it is a template -
	// an empty DSN falls back to SEQUEL_TESTING_DSN and then the SQLite in-memory default, and a "%d" is
	// replaced with the shard index, which is what makes each shard's test database distinct.
	DSN          string
	MaxIdleConns int
	MaxOpenConns int
}

// Config is the full open-time configuration of a ShardSet.
type Config struct {
	// Shards maps each shard index to its configuration. Indices must be >= 1 but need not be
	// contiguous (index 0 is the "no shard / all shards" sentinel). A nil/empty map defaults to a
	// single shard 1 with an empty DSN and a minimal pool.
	Shards map[int]ShardConfig
	// TestID, when non-empty, wraps each shard via sequel.CreateTestingDatabase into an isolated, auto-dropped
	// database keyed on (driver, base DSN, TestID) - the resolved per-shard DSNs already distinguish the shards.
	TestID string
	// TestConnCap, when > 0 (and TestID != ""), caps every shard's pool at this many connections and
	// reserves TestConnCap*numShards from a per-driver global budget for the Open->Close lifetime, so many
	// parallel test engines against one server stay under its max_connections (see testbudget.go). Ignored
	// entirely in production (TestID == "").
	TestConnCap int
	// TurnsPerConn is how many turns a shard admits at once per connection of its pool, applied by SetShardPool.
	// Until SetShardPool sizes a shard, its turns let every caller through unordered.
	TurnsPerConn int

	// Diags is what the shards' sequel layer reports through: its logger, limited to what is above debug level,
	// and the tracer and meter providers it instruments itself with. Nil reports nowhere.
	Diags *diagnostics.Diags
}

// ShardSet is the engine's set of open, migrated database shards. The zero value is a usable, empty set. The
// shard indices are fixed for the set's life (established at Open), so a caller may size per-shard state from
// Indices()/NumShards() and key it by the shard arg without racing a concurrent change. Indices are sparse:
// they must be unique and >= 1 but need not be contiguous.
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

// Open opens and migrates every shard, applying cfg's pool sizes and telemetry, and measures each shard's server: its
// round-trip time and its connection limit (Shard.RTT, Shard.MaxConnections). On any shard failure it closes
// the shards already opened this attempt (so a partial failure leaks no connections and leaves the set empty
// for a clean retry) and returns the error. Not safe to call concurrently with itself; call once at startup.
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
		// share flow_id sequences and every cross-shard invariant breaks. Loud error, never silent.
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

// Shard returns the shard of the given index. An unknown index returns a uniform not-found error: a flow key
// referencing an unregistered shard must be indistinguishable from a bad key.
func (s *ShardSet) Shard(n int) (*Shard, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sh, ok := s.shards[n]
	if !ok {
		return nil, errors.New("flow not found", http.StatusNotFound)
	}
	return sh, nil
}

// Has reports whether the given shard index is registered.
func (s *ShardSet) Has(n int) bool {
	s.mu.RLock()
	_, ok := s.shards[n]
	s.mu.RUnlock()
	return ok
}

// NumShards returns the number of open shards.
func (s *ShardSet) NumShards() int {
	s.mu.RLock()
	n := len(s.shards)
	s.mu.RUnlock()
	return n
}

// Indices returns the open shard indices in ascending order.
func (s *ShardSet) Indices() []int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.indices)
}

// OnEach fans op out over every shard concurrently using an errgroup-style wait. Every shard is always
// attempted; if several fail, the error of the LOWEST shard index is the one returned (deterministic, not
// whichever failed first - the ops run concurrently, so "first" would be a race).
//
// The returned error carries a "shard" property naming the failing shard. Without it an operator sees the
// a background sweep or the refiller fail with a bare driver error and no clue WHICH database is unhealthy - and this
// package's whole contract is that a persistent outage degrades loudly. The property is a NAMED pair
// deliberately: an unnamed int in this errors package is read as an HTTP status code, so passing the index
// bare would silently set the error's status.
func (s *ShardSet) OnEach(ctx context.Context, op func(ctx context.Context, db *sequel.DB, shard int) error) error {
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

// SetShardPool applies idle and open pool sizes to one shard, clamped to the test-mode cap so the engine's
// derived sizing can never grow a pool past the reserved budget, and sizes the shard's turns to TurnsPerConn
// per connection of open. Every change to a pool goes through here, so the turns always follow the pool. An
// unknown index is a no-op.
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

// Gate returns a gate that takes a job's first turn on a shard (Gate).
func (s *ShardSet) Gate() *Gate {
	s.mu.RLock()
	defer s.mu.RUnlock()
	turns := s.turns
	if turns == nil {
		turns = turnstile.NewSet()
	}
	return &Gate{gate: turns.Gate(bandCommon)}
}

// Turns reports, for each shard, the turns free and the callers waiting for one, for metrics.
func (s *ShardSet) Turns() (available, waiting map[int]int) {
	s.mu.RLock()
	turns := s.turns
	s.mu.RUnlock()
	if turns == nil {
		return nil, nil
	}
	return turns.Snapshot()
}

// CloseTurns releases every caller waiting for a turn and lets every later caller through unordered; a Gate
// reports !ok from then on. The shards stay open: it is the first half of a drain, so work under way finishes.
func (s *ShardSet) CloseTurns() {
	s.mu.RLock()
	turns := s.turns
	s.mu.RUnlock()
	if turns != nil {
		turns.Close()
	}
}

// Close closes the shards' turns and connections and empties the set.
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
