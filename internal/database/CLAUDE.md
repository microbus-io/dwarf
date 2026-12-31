# Dwarf `internal/database` — sharded SQL connections, dialects, and topology

> Load when: changing shard open/close/routing, a shard's turns or residue class, the SQL-dialect guidance, the
> connection lifecycle, or the test-mode DSN resolution.
> Coupled with: `engine/CLAUDE.md` §"Connection pool sizing" (the engine computes the two pool sizes this package
> applies) and §"Database Sharding" (the engine-side *semantics* — flow-key shard encoding, subgraph shard
> affinity, the lists' cross-shard merge); `internal/migrations/CLAUDE.md` (the schema this package migrates);
> `fixtures/CLAUDE.md` (the test-harness rationale behind the DSN resolution `Open` performs);
> `internal/turnstile/CLAUDE.md` (the ordering a shard's turns follow) and `engine/CLAUDE.md` §"Turn-taking on the
> database" (the bands and where the engine takes turns).

`ShardSet` owns the shards, a `map[int]*Shard`: it opens+migrates every shard, routes by index (`Shard`), fans an
op out over all shards (`OnEach`), applies pool sizes, and closes. Each shard arrives as a `ShardConfig` (DSN +
resolved per-shard pool sizes) — the sizing *formula* is engine policy (see the engine doc §"Connection pool
sizing"), not this package's concern; the engine pushes each shard's size through `SetShardPool`.

## A `Shard` is the handle every actor on a shard is given

A `Shard` holds what everything working on one shard needs: its index, its `*sequel.DB`, its turns, and this
replica's residue class among the shard's dispatchers. Actors take the `Shard` rather than each piece wired
separately.

- **Every database call takes a turn, and the caller takes it** (`Shard.WaitTurn`, or `ContextWithPriority` once
  per job and the package's `WaitTurn(ctx)` at each call). Admission is this package's responsibility because all
  database access goes through it, but the turn is NOT bundled with the DB: a `WaitTurn` that returned the DB would
  make every helper that needs the DB take a turn, and a helper called under its caller's turn would then take a
  second one - hold-and-wait on the turnstile, which deadlocks once every turn is held by a caller waiting for
  another. So the DB and the turn are handed out separately, and the turn is taken at the outermost call
  (`engine/CLAUDE.md`, "Turn-taking on the database").
- **Two bands, and only two: `WaitTurn` (common) and `WaitPriorityTurn` (priority).** Bands are strict - a band
  is exhausted before the next is looked at - so the priority band holds only callers bounded by construction,
  which cannot starve the band below: the piston (a derived period, at most one turn per loop at a time) and the
  peer Sonar (a fixed cadence). Everything else shares the common band and is separated by age alone, which is
  starvation-free. **Do not add a band** for any caller that can arrive faster than it is served: it starves the
  band below it (a single-permit pool that gave completions precedence collapsed short-task throughput 3x). Nor
  one for EXITING (completing) work: exits arrive as fast as steps finish, and precedence for them serialises
  dispatch behind them - the host call's duration is taken off an exit's claim instead (`Away`).
  `ContextWithPriority` stamps for priority turns without taking one, for the piston's one stamp per scan, which takes two.
- **The turnstile is not exposed.** `Pass`, `Gate`, `WaitTurn`, `Away` and `HasClaim` wrap it, so callers depend
  on this package's turns, not on how they are implemented.
- **The turns follow the pool.** `SetShardPool` sizes a shard's turns at `Config.TurnsPerConn` per connection of
  the pool asked for, before the test-mode cap, and every pool change goes through it - so no path can change a
  pool and leave its turns behind. A shard's turnstile is made by its first `SetShardPool`; until then its turns
  let every caller through unordered. The turnstiles are a fresh set per `Open`.
- **`CloseTurns` is the first half of a drain**, apart from `Close`: it releases every caller waiting for a turn
  and makes the `Gate` report a stop, while the connections stay open so work under way finishes.
- **The residue class is one value with an expiry** (`SetResidency`): its writer vouches for its reading only for
  so long, and past `until` `Residency` reports none - take every row - since a stale class leaves rows nobody
  takes, while taking every row only overlaps the peers. **Every reading that restricts nothing is reported as the
  same `(0, 0, false)`** - none, expired, a single dispatcher, an ordinal out of range - so a reader that starts over
  when its class changes sees no change between them. Reported raw, a lone replica's dispatcher count, which moves
  from 0 to 1 once its piston has proven it serves, read as a new class and started the janitor's fast walks over,
  taking roots behind their positions that are a sweep's (`TestShard_ResidencyFailsOpen`).
- **The server is measured as each shard opens** (`RTT`, the least of a few `SELECT 1`s with the first discarded;
  `MaxConnections`, 0 on SQLite or a failed read; `Opened`, its clock at the open beside this process's, read as
  epoch milliseconds - each driver hands a time value back in its own type, SQLite's as text - and zero on a failed
  read), before anything takes a turn on it, and held for the
  run. An offset between the two clocks past a second, beyond half the read's round trip, is logged at info: the engine
  keeps time on the server's clock, so it moves nothing stored, but the times the engine reports read skewed against
  the host's. Read once, so a drift since the open goes unseen: a latency change or a resized server is measured again at the next `Open`. The sizing policy built on them
  - the budget, its clamp, the worker ceiling - is the engine's.
- `NewShard` makes a `Shard` outside a `ShardSet`, for another package's tests.

## A database call's deadline (`deadline.go`)

`Shard.DeadlineShort(ctx)`, `Shard.DeadlineMedium(ctx)` and `Shard.DeadlineLong(ctx)` bound one call - a statement until
its rows close, a transaction until `Transact` returns - by its kind's timeout, and count the calls that ran past it
(`Deadlines`, read by the engine as `dwarf_db_deadlines_exceeded`). The kind is what the call's whole work grows with -
a transaction or a traversal, not its first statement: **short** (30 s) for a fixed amount of database work, reads and
writes alike, a bounded chain's walk among it; **medium** (5 min) for work that grows with one flow - a fan-out's
width, a list's length - though it names that flow by its key; **long** (10 min) for work that spans flows. The values are this
package's constants (`ShortTimeout`, `MediumTimeout`, `LongTimeout`); `SetTimeoutShort`/`Medium`/`Long` change a
shard's, for a test, and `Timeouts` reads them. The names say the duration, the one thing the kinds do differently;
names for the work ("keyed", "scan") read as the access pattern, and a call that names one flow by its key was
misclassed by them as fixed work.

- **Medium is its own kind because its calls hold workers.** Every medium call on the dispatch path runs on the worker
  crew, so during a hung shard its deadline is how long the hang holds a worker; the long calls run on their own
  goroutines. 5 min is not measured: it must outlast the widest flow's spawn, fan-in and final-state merge the engine
  supports, or such a flow is handed back forever, and it is to be set from that measurement.

- **The cost is the context's cancellability, not its timer.** `database/sql` reads no deadline; it and pgx check
  only whether a context can be cancelled. On one that can, every query registers a pgx watch
  (`context.AfterFunc`) and gets a `database/sql` `WithCancel` and `awaitDone` goroutine, which a non-cancellable
  context skips. A deadline therefore costs those registrations on every call it bounds, about 50 objects and
  3.7 KB a linear step on PostgreSQL across its five bounded calls. **Do not replace the timer with a timer wheel
  to make it cheaper**: the wheel's contexts are cancellable too, so it saves only the timer, the smallest part, and a
  one-lock wheel measured slower than the runtime's per-P timers from 4 cores up.
- **Never derive a deadline from a cancellable context many callers share.** Every registration takes the shared
  parent's lock, and that serialized the whole crew (`engine/CLAUDE.md`, "Worker context", has the measurement).
  A deadline from the crew's non-cancellable context, or from one context per caller, registers on nothing shared.
- **A call that keeps running past its deadline is split, not given longer.** A timeout that grows after each
  expiry (20 min, 40 min) only postpones the next; the fix is a scan bounded by a batch, as the janitor's are.
- **Counted at the cancel, by the cause - once, under the timer that fired.** The context is cancelled with an
  unexported cause, one per kind (`causes`), and the returned cancel counts the call when its own cause ended it and
  its parent was not already ended by that cause. A deadline nested in another of this package's - the janitor's
  batch around a recovery pass's registry read, an operation around its transaction - inherits the outer one's
  cause when the outer fires first, so a shared cause counted both. A caller's own sooner deadline ends the context
  with the caller's cause, so it is not counted; a call that returned just as the deadline passed is, which only
  overcounts a call that nearly ran out. Pinned by `TestDeadline_OnlyADeadlinePassingIsCounted` and
  `TestDeadline_ANestedDeadlineIsCountedOnce`.
- **`IsDeadline` matches any deadline passing**, this package's or the caller's (`context.DeadlineExceeded` in the
  chain): either way the call was cut short, not refused, and a caller classifying the error treats both alike.
  **`IsShardDeadline` matches only this package's**, as `Deadlined` marks it (the cause, which unwraps to
  `context.DeadlineExceeded`): a caller that answers its own caller differently for the two - the engine's
  admission, a 503 for the database and the caller's own error for the caller's timeout - tests that one. The cause
  rides on the error of the call that failed, so it says which call the deadline cut short, where a record of the
  deadline firing anywhere in an operation would also claim an error the operation went on to return of its own.
- **A shard's calls as it opens - its measurements and its owner check - take the short timeout as a plain context
  deadline** (`openDeadline`): no `Shard` exists yet to count them. **The schema migration that runs first takes no
  deadline of a kind**, only `Open`'s context, the host's `Startup`'s: its cost grows with the data it changes - an
  index built on a large table, a column rewritten - and **do not bound it with one**: a migration that cannot finish
  in the time fails every `Startup` of every replica, and retried from its start it never does. The host's context
  bounds a hang.
- **Every statement of a transaction runs on the deadline's context, not the caller's.** `database/sql` rolls a
  transaction back when its context ends, but only once the statement in flight returns, and a statement on a
  context with no deadline never does.
- **Every call's error goes through `Deadlined`,** because a deadline does not always surface as one. A deadline that
  passes after a transaction's last statement lets `database/sql` roll it back first, and `Commit` then reports
  `sql.ErrTxDone`; SQL Server's driver can report a `StreamError` when the cancel's acknowledgement never comes, which
  does not unwrap to the deadline. Unmarked, either reads as some other failure, and a lost connection's path ends in
  the failure classifier. A `sql.ErrNoRows` is left as it is: it is the database's answer, and callers compare it with
  `==`. **So is an error carrying a status other than 500**: the caller's own code chose it - a 409 a transaction's
  callback returned, a permanent 413 - and a deadline passing as the transaction rolled back does not make it the
  database's failure. Marked, Fork's 409 for an open source became a retryable 503. A driver's and a context's errors
  carry no status (500), so every failure the database call produced is still marked. Pinned by `TestDeadline_DeadlinedMarksWhatThePassedDeadlineEnded`.
- **On MySQL, MariaDB and SQL Server the deadline does not bound everything.** go-sql-driver stops watching the context
  once `BeginTx` returns and finishes the transaction without one, so a server that stops answering at `COMMIT` or
  `ROLLBACK` holds the caller and its turn until the connection fails. go-mssqldb, with its default connection timeout
  of 0, can block writing to the socket after the deadline passes - a statement, a `COMMIT` or a `ROLLBACK`. pgx
  finishes on the transaction's context (its stdlib `wrapTx`), so on PostgreSQL the deadline covers the whole
  transaction. Nothing backstops the other two yet: a socket deadline from their DSN parameters would.

## Choosing a SQL engine

The engine speaks four SQL dialects via `sequel`: SQLite, MySQL/MariaDB, PostgreSQL, SQL Server. They behave very
differently under concurrent INSERT/UPDATE load. Pick by deployment shape.

**PostgreSQL - recommended for production.** MVCC means concurrent INSERTs do not lock each other on secondary
indexes; no gap locks at default `READ COMMITTED`; the fan-out/fan-in pattern runs deadlock-free at any worker
concurrency. Use PostgreSQL 16 or later, which the engine is tested on. For throughput, give each server a
`max_connections` of at least twice the connection budget of the shards it hosts (the engine clamps a derived
budget to half the limit) and `shared_buffers` to ~25% of host RAM.

*Aurora / managed variants:* Aurora PostgreSQL runs the **stock PG planner/executor** (Aurora replaces only the
storage layer), so it behaves as the matching PG major version - verify with `EXPLAIN`. Aurora **Limitless**
(distributed) is unverified and a *poor fit* anyway - dwarf already shards at the application layer (`ShardSet`),
so a dwarf shard on Limitless is double-sharded, and its distributed planner is unknown territory. **Do not
assume; `EXPLAIN` on the actual target.**

**MySQL / MariaDB - supported, at `READ-COMMITTED`.** The deployment guide recommends
`transaction-isolation = READ-COMMITTED`, and CI runs both servers at it (set globally before the suite). At the
default `REPEATABLE READ`, InnoDB takes next-key (row + gap) locks on every secondary-index touch: a statement over a
wide flow's steps that does not go through the flow index locks every flow on the shard (why `Terminate` names
`idx_dwarf_steps_flow_id`), and the gap after the shard's newest flow holds a new flow's first step until `Terminate`
commits (`engine/CLAUDE.md`). Every engine transaction reruns
on lock contention through `sequel` (`IsLockContentionError`: 1213, a deadlock, and 1205, a lock-wait timeout), so a
short `innodb_lock_wait_timeout` turns a long wait into a rerun; only the default has run against the engine. The
engine needs no particular `innodb_autoinc_lock_mode`: of a multi-row successor INSERT it reads only the first row's
id, the `LastInsertId` MySQL reports, and never derives the others from it (`engine/successors.go`). Per-shard databases: every shard's DB must exist before startup (the engine
migrates schema but does not `CREATE DATABASE`). MySQL 8.0+ or MariaDB 10.6+, for the `SKIP LOCKED` archiving uses.

**MariaDB has two driver names, and every MySQL branch must answer to both.** sequel reports `mariadb` for a database
opened with the `mariadb` driver name or a `mariadb://` URL, and `mysql` for a MariaDB opened from a DSN in the MySQL
driver's own format. So every dialect switch that names `"mysql"` names `"mariadb"` beside it, and every MySQL
migration section is `-- DRIVER: mysql mariadb`; a section marked `mysql` alone does not run on a `mariadb` database,
which then has no tables. A switch whose `default` arm is the MySQL form needs nothing. Test the `mariadb` name with a
`mariadb://` testing DSN: a MySQL-format DSN to the same server exercises only `mysql`.

**A MySQL or MariaDB shard is opened with `loc=UTC`, whatever its DSN says** (`scanUTC`). Every time column holds a UTC
wall clock with no zone, and the driver places a scanned one in `loc`. Another `loc` shifts every time read by its
offset, and converting back does not undo it: the driver's `time.Date` moves a wall clock that `loc` skips for daylight
saving, such as 02:30 on 2026-03-08 in New York, by an hour. So a scanned time is right as it is; do not adjust one.

**SQL Server.** Enable `READ_COMMITTED_SNAPSHOT ON` per shard database for Postgres-like non-blocking reads and
near-zero deadlock risk. No other tuning mandatory. It does not cover a write's read of its own table, which the
engine makes seek instead (below).

**SQLite - one replica at a modest flow rate.** Single-writer means deadlocks are structurally impossible (writes
serialize) but throughput tops out at one transaction at a time. Supported in production for one replica on a file
with write-ahead logging; used in memory by `NewEngineUnderTest` with an empty DSN. `sequel` injects a `busy_timeout`
(2,000 ms unless the DSN sets one), which keeps workers from failing at once on `SQLITE_BUSY` during fan-out.
Outside test mode **the engine does not rewrite a SQLite DSN**: journal mode, synchronous, cache sharing and the rest
are the caller's choice, and the test suite's in-memory DSNs depend on theirs.

## Sharding guidance & topology

Registering multiple shards with `SetShard(ShardSpec{Index, DSN, ...})` partitions flows across databases (or schemas).
Size the shard count from measured per-shard throughput: one 32 vCPU PostgreSQL shard ran 18,900 to 24,300
steps/s saturated, by instance, with steps carrying little state, and shards add throughput close to linearly (four ran 3.81x one); once steps carry state,
throughput follows the payload bytes each step writes. The rates by payload size are on
[Cloud Benchmarks](https://docs.dwarf.run/performance/benchmark-cloud/); no other dialect is measured at that scale.

The shard set is fixed for the engine's life (`SetShard` is construction-time only); changing it takes
two rolling restarts of every replica, through a cordoned shard, and no maintenance window - see `engine/CLAUDE.md`
§"Database Sharding" for why (flow keys encode the shard).

**Shard-per-server is the recommended production topology.** Put each shard on its **own database server** - each
`SetShard` names a different server (arbitrary hostnames, e.g. cloud-managed instances, need no naming pattern):

```
# PROD (distributed): one server per shard
SetShard(ShardSpec{Index: 1, DSN: "postgres://user:pass@db-a.internal:5432/dwarf?sslmode=disable"})
SetShard(ShardSpec{Index: 2, DSN: "postgres://user:pass@db-b.internal:5432/dwarf?sslmode=disable"})

# test/dev (co-located): shards as databases on one server - each named exactly
SetShard(ShardSpec{Index: 1, DSN: "postgres://user:pass@127.0.0.1:5432/dwarf_1?sslmode=disable"})
SetShard(ShardSpec{Index: 2, DSN: "postgres://user:pass@127.0.0.1:5432/dwarf_2?sslmode=disable"})
```

The connection budget is a **per-server** property. With distributed shards each server hosts one shard, so it
sees only that shard's budget, divided among the replicas that dispatch it - **shard count never multiplies a
server's load**. With co-located shards (all shards as databases on one server) the server sees every shard's
budget at once, and each shard clamps its derived budget to half of the SAME `max_connections` without knowing
about the others, so the `× shards` multiplier can overrun the server's limit - which is why co-located is for
test/dev/single-instance only, with `ShardSpec.MaxConnections` declared to split the server between them. Both forms are
transparent to the engine and sequel: each shard gets its own independent pool, so the topology is purely a
deployment choice (zero code change). The engine migrates schema but does
**not** `CREATE DATABASE` or provision servers - those must exist.

## Connection lifecycle (idle drain & lifetime recycle)

`Open` also gives each server-driver pool a **2-minute `ConnMaxIdleTime`** (idle connections drain after a quiet
spell, releasing server connections post-burst; reuse resets each connection's idle clock, so a steadily-loaded shard
keeps its core warm) and a **1-hour `ConnMaxLifetime`** (every connection recycles at that age - sheds stale
connections, lets LB/DNS/failover rebalance; ~one reconnect/connection/hour). These are constants, not knobs, set via
the `*sql.DB` methods promoted through `sequel.DB`. They are **skipped for SQLite**, whose in-memory test databases are
dropped the instant their last connection closes. They are a production win (long-lived replicas); they never fire
during the fast test suite.

## Every replica of a shard connects as the role that owns its tables (`checkOwner`)

On PostgreSQL a table belongs to the role that made it, so `openAndMigrate` checks, right after the migrations, that
the connection's role owns `dwarf_flows` and `dwarf_steps` exactly, and fails the shard's open otherwise, naming the
owner. It is a shard-level invariant, not an archive one: a later migration that alters a table needs the owner, and
the archive's day tables (`internal/archiver/CLAUDE.md`), made at runtime by whichever replica gets there, could not be
dropped by peers connecting as another role - nothing would show it until retention failed on them. The archive is its
main reason. It is not retried: nothing but a different role clears it. MySQL and SQL Server are not checked, but
there the one role matters too: their catalogs show a user only the tables it holds a privilege on, which is how the
archive lists its days. Pinned by `TestCheckOwner_ANonOwnerFails` (PostgreSQL).

## Time bounds are bound as text (`SQLTime`)

Every statement that compares a time column with a Go time binds `SQLTime`'s text, never a `time.Time`: rounded UP to
the millisecond the columns hold (`internal/migrations/CLAUDE.md`, "Timestamps come from the database clock"), in
UTC, cast to the dialect's column type, and clamped to the year 9999. The engine's lists and the janitor's scans both
use it; a second copy would split the rounding that keeps an inclusive and an exclusive bound exact. Pinned by
`sqltime_test.go`, on every dialect and in a PostgreSQL session whose zone is not UTC.

## On SQL Server a write by ids reaches its rows by a seek (`SEEK_FROM`, `sqlseek.go`)

Every `UPDATE` or `DELETE` whose `WHERE` clause is not one primary-key equality carries the virtual function
`SEEK_FROM(table, index(column))` where SQL Server takes a `FROM` clause: after `SET` (and `OUTPUT`), before `WHERE`,
and after `DELETE FROM table`. On SQL Server it becomes `FROM table WITH (FORCESEEK(index(column)))`; everywhere
else it is nothing. The package registers it with sequel when it is imported. This covers the live tables, a day's
archive tables and the directory, in the engine, the janitor and the archiver alike. A single primary-key equality
needs nothing: SQL Server always seeks it.

- **Why.** On a small table SQL Server plans a clustered-index scan for `flow_id IN (...)`, `step_id IN (?, ?)` or
  `flow_id=?` on `dwarf_steps`. A scanning `UPDATE` or `DELETE` takes an update lock on every row it passes, rows it
  does not change included, and waits on each one another transaction holds. `READ_COMMITTED_SNAPSHOT` does not help:
  it versions reads, never a modification's read of its own table. So a write waits on unrelated flows' in-flight
  rows, and two transactions that each hold rows and scan past the other's deadlock. A transaction that dies in its
  first statement loses every retry too, since SQL Server kills the one cheapest to roll back. Without the seeks the
  janitor's moves failed `TestDispatcherDrop_TheJanitorsKeepEveryFlow`'s shutdown arm on these deadlocks.
- **The hint goes on the table in the `FROM` clause, unaliased.** SQL Server refuses `FORCESEEK` on the target
  itself (`UPDATE dwarf_steps WITH (...)`, error 10724), but takes it on the same table in a `FROM` clause, which
  binds to the target. Do not give it another name there: a column the statement qualifies by the table's name
  (`dwarf_steps.flow_id`) then fails to bind - under the alias `t`, error 4104.
- **The table is named twice, as the target and in `SEEK_FROM`, and the two must match.** On SQL Server another
  table in the `FROM` clause joins the statement as a second source rather than failing to parse. When tried, the
  mismatch failed with error 8622, but nothing guarantees that it fails.
- **Name the index; a bare `FORCESEEK` may seek another one whose range covers other rows.** The janitor's due
  conditions match the status index, whose range spans every closed root, and `day<?` matches the directory's day
  index. A day's archive tables name their indexes for the table (`idx_<table>_root`, `idx_<table>_flow_id`).
- **A malformed call fails on every driver; a wrong name fails only on SQL Server.** `seekFrom` checks the
  arguments' shape wherever it runs, so the SQLite suite catches a malformed call. A `WHERE` clause that does not
  restrict the named index's column fails every execution with error 8622, so the SQL Server suite catches that.
- **sequel's virtual functions are process-wide.** A host that registers its own `SEEK_FROM` replaces this one.

Pinned by `TestSeekFrom_ExpandsToAHintedFromOnSQLServerOnly` (the expansion),
`TestSeek_AWriteReachesOnlyItsOwnFlowsRows` (engine: the cohort bump, Terminate's step pass and the flow-row lock
by a list, with another flow's rows held) and `TestMove_PassesARootHeldOutsideTheBatch` (janitor). The last two
fail on SQL Server without the seeks.

## Sharding mechanics

**Shard indices are sparse.** Valid indices are unique integers `>= 1`, not necessarily contiguous (`Index: 1`
+ `Index: 99` is fine - arbitrary DSNs need no naming pattern, and a drained shard's index could one day retire
without renumbering); `0` is a sentinel meaning "no shard / all shards" (used by `Query.Shard`). The index is the
leading number in flow keys (`{shard}-{hour}-{flowID}-{token}`) and what `Query.Shard`/`ShardInfo` report. Internally `shards`
is a `map[int]*Shard` plus a sorted `indices` slice (deterministic `OnEach`/`Indices()` order); `Shard(n)` is a
map lookup whose miss returns a uniform not-found (an unregistered shard in a well-formed key must be
indistinguishable from a bad key). `Open` rejects two shards resolving to the same DSN - a silent collapse onto one
database would share flow_id sequences across "shards" and corrupt routing. The engine-side *encoding* of the shard
into flow keys is in `engine/CLAUDE.md`.

**Cross-shard fan-out is always parallel, never sequential.** `OnEach` builds a per-shard job set and runs them in
parallel. A sequential per-shard loop would grow total latency linearly with the shard count (at 8 shards a 10ms-per-shard
query becomes 80ms wall-clock); the parallel shape stays at single-shard latency regardless of shard count. (The
single-shard case skips the goroutines.)

**The error names its shard.** `OnEach` annotates whatever it returns with a `"shard"` property
(`errors.Trace(err, "shard", idx)`), because a bare driver error tells an operator that a background sweep or the refiller
failed but not WHICH database is unhealthy - and this package's contract is that a persistent outage degrades
*loudly*. It must stay a **named** pair: an unnamed `int` in this `errors` package is interpreted as an HTTP status
code, so passing the index bare would silently stamp the error's status instead. When several shards fail
concurrently, the **lowest failing index** is the one reported - deterministic, unlike "whichever failed first,"
which is a race between the parallel ops. Pinned by `TestOnEach_ErrorNamesTheFailingShard`.

**Not shard-fault-tolerant by design.** `OnEach` fails the whole call on any shard's error. A partial-tolerance
attempt was rejected: real outages mostly manifest as hangs, not errors; classifying "shard down" vs transient/data
errors is driver-specific and brittle; and a helper that *claims* partial tolerance only in a narrow subset of failure
modes lies to operators about resilience. `OnEach` is invoked once per shard with the resolved DB and the shard
index; any non-nil return fails the whole call. Each caller retries on its next natural cycle (`recoverExpiredLeases`
and the archive's catalog refresh on their next tick, the latch detector on its next sweep), so a transient hiccup heals within one cycle
and a persistent outage degrades loudly. (The pistons do not use `OnEach`: each runs against its own shard.)

**DSN format & test-mode resolution.** Each shard carries its own DSN (`Config.Shards`, index -> `ShardConfig`).

**In production the DSN is never a template.** `Open` changes one thing in it, `loc` on MySQL and MariaDB (below). Do
not run it through `fmt.Sprintf` to substitute a `%d`: that interprets *every* `%` as a verb, so a percent-encoded
credential (a password `p@ss` written `p%40ss` - entirely routine) is silently corrupted (`%40s` parses as "width 40,
verb s", swallowing the shard index, leaving a real `%d` as `%!d(MISSING)`), and the driver then fails with an opaque
parse error naming neither the shard nor the cause. Shards are declared one at a time with their own DSN, so no
template is needed.

**In test mode the DSN IS a template**, and that is where `%d` lives: one base is shared across shards and the index
substitution is what makes each shard's database distinct (`strings.ReplaceAll`, so no other `%` sequence is touched).
`Open` resolves per shard: an explicit DSN wins; else `SEQUEL_TESTING_DSN`; else the SQLite in-memory default
`file:dwarf_%d?mode=memory&cache=shared`. It then wraps the result via `sequel.CreateTestingDatabase` into an
isolated, auto-dropped database keyed on `(driver, baseDSN, TestID)`. Two shards resolving to the same DSN are
rejected at `Open` (the collapse guard). The test-harness rationale (per-test isolation, why the `%d` default, the
multi-replica shared-key case) lives in `fixtures/CLAUDE.md`. Pinned by `internal/database/database_test.go`.

### The test-database key is salted per PROCESS (`testid.go`)

`Config.TestID` is what sequel keys an isolated test database on. If two `go test` runs of the same package land on the
same database name, the second one's `CreateTestingDatabase` drops and recreates
a database the first is still using. Reproduced against Postgres: `failed to create database
testing_01_dwarftest_1_...: duplicate key value violates unique constraint "pg_database_datname_index"`,
and a soak fixture failing on rows deleted underneath it. Neither failure names the real cause, which is
what makes it worth preventing rather than diagnosing.

`TestID` salts the hash with a per-process nonce, so concurrent runs cannot collide. sequel puts a token of the process
and a hash of the target into the name as well, so the nonce is the second guard. The id is 16 hex digits, so that the
name derived from it stays inside the identifier limits of PostgreSQL (63) and MySQL (64). Two properties of the
nonce's scope are load-bearing:

- **Per process, not per call.** Several engines in ONE test must resolve to the SAME databases - that is
  how a multi-replica fixture gives its peer engines shared state - and a test wanting separate ones says so
  by passing a distinct name to `NewEngineUnderTest`.
- **It does NOT distinguish `-count=N` iterations, and nothing needs it to.** They run in one process, so
  the nonce is the same for all of them; they are also sequential (a count round's parent blocks on its
  parallel children before the next starts), and sequel reference-counts the handles on a testing database
  and evicts its cached DSN when the last one closes, so each iteration re-mints the database it dropped.
  Verified: `-count=2` over `engine` + `fixtures` against a real Postgres is clean.

Every caller goes through this one function, so the hashing and the salt cannot drift between them.
