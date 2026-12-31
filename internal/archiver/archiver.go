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

// Package archiver keeps one shard's archive tables: a pair per day, dwarf_flows_archive_<n> and
// dwarf_steps_archive_<n>, where n counts days since 2000-01-01 UTC on the database clock.
//
// Each day's tables are made by running the archive migrations for that day. The tables of today and of the days after
// it are made ahead: two days, or as many as cover 30 seconds when a day is shorter than 15 seconds. A migration added
// later reaches the existing days through MigrateDays.
//
// One Archive serves one shard. At startup, once the shard's schema is migrated and before anything reads a day:
//
//	a := archiver.New(db, archiver.DefaultDayLength, migrations.Archive())
//	err := a.EnsureToday(ctx)
//	if err == nil {
//		err = a.MigrateDays(ctx, retentionDays)
//	}
//
// After that, call Maintain periodically to make the days ahead and drop the expired ones, or Refresh on a replica that
// leaves this to its peers. LocateFlow finds the day that an archived flow is in, and DropBefore is an operator's
// purge.
//
// The Archive assumes that every replica of the shard connects as the role that owns Dwarf's tables, and that they all
// use the same day length.
//
// Every method is safe to call concurrently, from any number of goroutines and replicas.
package archiver

import (
	"context"
	"io/fs"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/microbus-io/dwarf/internal/migrations"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// DefaultDayLength is the length of a day in production. Tests and benchmarks use shorter ones.
const DefaultDayLength = 24 * time.Hour

// epochUnix is 2000-01-01T00:00:00Z, the origin of the day count, in seconds since the Unix epoch.
const epochUnix = 946684800

// DayOf returns the day that t falls in, for days of dayLength: 0 is the day that begins on 2000-01-01 UTC, and earlier
// days are negative. The length counts in whole seconds, and as one second when it is shorter.
func DayOf(t time.Time, dayLength time.Duration) int {
	return floorDiv(t.Unix()-epochUnix, dayLengthSeconds(dayLength))
}

// aheadSpan is the least time the days made ahead of today cover.
const aheadSpan = 30 * time.Second

// daysAhead returns how many days after today are made ahead of it, for days of dayLength: two, or as many as cover
// 30 seconds when days are shorter than 15 seconds.
func daysAhead(dayLength time.Duration) int {
	secs := dayLengthSeconds(dayLength)
	span := int64(aheadSpan / time.Second)
	return int(max((span+secs-1)/secs, 2))
}

func dayLengthSeconds(dayLength time.Duration) int64 {
	return max(int64(dayLength/time.Second), 1)
}

func floorDiv(a, b int64) int {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return int(q)
}

// Archive keeps one shard's archive tables. Make it with New. There is nothing to close.
type Archive struct {
	db        *sequel.DB
	dayLength time.Duration
	fsys      fs.FS
	// clock overrides the database clock in tests; nil reads the database's.
	clock func(ctx context.Context) (int64, error)
	// mu guards ensured, the day whose tables, and those of the days ahead of it, this Archive last saw whole;
	// known, the days with both tables at the latest-begun catalog read to finish, less the days this Archive dropped
	// since; begun, which numbers the catalog reads and this Archive's drops in the order they began; and knownAt,
	// the number of the read or drop known reflects. A read that began before knownAt's is not kept: it can predate a
	// day made or dropped since.
	mu      sync.Mutex
	ensured int
	known   []int
	begun   int64
	knownAt int64
	// catalogs counts the catalog reads, and catalogRead, when set, runs after each one's query, for the tests.
	catalogs    atomic.Int64
	catalogRead func()
	// forgetSelected, when set, runs in forgetDaysBefore between the select of a batch and its delete: a test seam.
	forgetSelected func()
}

// New returns the Archive of the shard that db is open on, for days of dayLength, counted in whole seconds and at least
// one. fsys holds the archive migrations: migrations.Archive() outside tests. New does not touch the database, and the
// Archive never closes db.
//
// A database must only ever see one day length, since the days are numbered by it: with a shorter one, the retention
// would drop the days of the longer one as long expired.
func New(db *sequel.DB, dayLength time.Duration, fsys fs.FS) *Archive {
	return &Archive{db: db, dayLength: dayLength, fsys: fsys}
}

// Today returns the current day on the database clock.
func (a *Archive) Today(ctx context.Context) (day int, err error) {
	secs, err := a.now(ctx)
	if err != nil {
		return 0, errors.Trace(err)
	}
	return floorDiv(secs-epochUnix, dayLengthSeconds(a.dayLength)), nil
}

// TodayLeft returns the current day on the database clock and how long it has left, in whole seconds. The time left can
// be up to a second too short, and is never too long.
func (a *Archive) TodayLeft(ctx context.Context) (day int, left time.Duration, err error) {
	secs, err := a.now(ctx)
	if err != nil {
		return 0, 0, errors.Trace(err)
	}
	length := dayLengthSeconds(a.dayLength)
	day = floorDiv(secs-epochUnix, length)
	// The clock reads whole seconds, so up to one has passed already: rounded down, the day is never taken to last
	// past its end.
	leftSecs := int64(day+1)*length - (secs - epochUnix) - 1
	return day, time.Duration(max(leftSecs, 0)) * time.Second, nil
}

// now returns the database clock in whole seconds since the Unix epoch.
func (a *Archive) now(ctx context.Context) (int64, error) {
	if a.clock != nil {
		return a.clock(ctx)
	}
	var stmt string
	switch a.db.DriverName() {
	case "pgx":
		stmt = "SELECT CAST(FLOOR(EXTRACT(EPOCH FROM NOW())) AS BIGINT)"
	case "mysql", "mariadb":
		stmt = "SELECT UNIX_TIMESTAMP()"
	case "mssql":
		stmt = "SELECT DATEDIFF_BIG(SECOND, '1970-01-01', SYSUTCDATETIME())"
	default:
		stmt = "SELECT CAST(STRFTIME('%s', 'now') AS INTEGER)"
	}
	var secs int64
	err := a.db.QueryRowContext(ctx, stmt).Scan(&secs)
	return secs, errors.Trace(err)
}

// ensure makes sure both of a day's tables exist and carry every archive migration. It is for days that were never
// dropped: on a dropped day it makes nothing, or fails on a later archive migration.
func (a *Archive) ensure(ctx context.Context, day int) error {
	if ctx.Err() != nil {
		return errors.Trace(ctx.Err())
	}
	dayFS, err := migrations.ArchiveDay(a.fsys, day)
	if err != nil {
		return errors.Trace(err)
	}
	// Bounded by its caller's context alone: Startup's at Startup, archive retention's batch after it.
	err = a.db.Migrate(ctx, migrations.SequenceName(day), dayFS)
	if err != nil {
		return errors.Trace(err)
	}
	// The records can outlive the tables - a day dropped, a restore without the archive - and then the migration
	// makes nothing. Fail naming the day rather than report a day that is not there.
	_, whole, err := a.catalog(ctx)
	if err != nil {
		return errors.Trace(err)
	}
	if !slices.Contains(whole, day) {
		return errors.New("the archive tables of day %d are missing although its migrations are recorded"+
			" (dropped, or restored without them); delete the day's rows from sequel_migrations to make it again", day)
	}
	return nil
}

// EnsureToday makes sure that the tables of today and of the days ahead of it exist: two days, or as many as cover 30
// seconds when a day is shorter than 15 seconds. Once it has seen them all, it reads only the clock until the day
// changes.
//
// It tries three times, about a second in all beside the attempts themselves, and then returns the last error. An error
// that names a day whose tables are missing although its migrations are recorded does not clear by itself: the tables
// were dropped, or a restore left them out. Delete the day's rows from sequel_migrations to have them made again.
func (a *Archive) EnsureToday(ctx context.Context) error {
	backoff := 200 * time.Millisecond
	for attempt := 1; ; attempt++ {
		today, err := a.Today(ctx)
		if err == nil {
			_, err = a.ensureCurrent(ctx, today)
		}
		if err == nil {
			return nil
		}
		if attempt == 3 {
			return errors.Trace(err)
		}
		select {
		case <-ctx.Done():
			return errors.Trace(err)
		case <-time.After(backoff):
		}
		backoff *= 4
	}
}

// ensureCurrent makes sure the tables of today, as the caller read it, and of the days ahead of it exist - each only
// once the day before is whole, so days are always made in order. Days seen whole stay whole - nothing drops today or a
// day after it - so once they are, it does nothing until the day changes. It reports whether it saw them whole now:
// false when it had before.
func (a *Archive) ensureCurrent(ctx context.Context, today int) (newDay bool, err error) {
	a.mu.Lock()
	done := a.ensured == today
	a.mu.Unlock()
	if done {
		return false, nil
	}
	last := today + daysAhead(a.dayLength)
	for day := today; day <= last; day++ {
		if err := a.ensure(ctx, day); err != nil {
			return false, errors.Trace(err)
		}
	}
	a.mu.Lock()
	a.ensured = today
	a.mu.Unlock()
	return true, nil
}

// MigrateDays runs the archive migrations that are still pending on each existing day before today, back to retention
// days ago, so that a migration added later reaches those days before anything reads them. Run it after EnsureToday,
// which migrates today and the days ahead. A retention of 0 or less migrates nothing.
//
// Days older than the retention are left for the next Maintain to drop. They can lack a migration, so do not read them.
//
// The first day that fails to migrate ends the call with an error, unless one of its two tables is missing by then,
// since such a day is being dropped. MigrateDays also fails if the database holds a day later than the last one that is
// made ahead: those tables were made with a shorter day length.
func (a *Archive) MigrateDays(ctx context.Context, retention int) error {
	if retention <= 0 {
		return nil
	}
	// The days are listed before today is read, so a day a peer made just after midnight, when this read of today
	// would still have been the day before, cannot read as past the last day ahead.
	days, _, err := a.catalog(ctx)
	if err != nil {
		return errors.Trace(err)
	}
	today, err := a.Today(ctx)
	if err != nil {
		return errors.Trace(err)
	}
	if last := today + daysAhead(a.dayLength); len(days) > 0 && days[len(days)-1] > last {
		return errors.New("archive day %d is past the last day made ahead (%d): the database holds days of another length",
			days[len(days)-1], last)
	}
	for _, day := range days {
		// Written as a bound on day so that a retention near the largest int cannot overflow. Today and the days ahead
		// are EnsureToday's.
		if day < today-retention || day >= today {
			continue
		}
		if ctx.Err() != nil {
			return errors.Trace(ctx.Err())
		}
		err = a.migrateExisting(ctx, day)
		if err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

// migrateExisting migrates a day the catalog listed, before today. A failure on a day missing either table is a drop
// in progress - a peer's landing between the listing and the migration, or one that stopped between its two tables -
// and not an error: a past day is written only by a staged archive attempt, which the drop ends, and the next drop
// finishes it.
func (a *Archive) migrateExisting(ctx context.Context, day int) error {
	dayFS, err := migrations.ArchiveDay(a.fsys, day)
	if err != nil {
		return errors.Trace(err)
	}
	err = a.db.Migrate(ctx, migrations.SequenceName(day), dayFS)
	if err == nil {
		return nil
	}
	_, whole, listErr := a.catalog(ctx)
	if listErr == nil && !slices.Contains(whole, day) {
		return nil
	}
	return errors.New("migrating the archive tables of day %d: %w", day, err)
}

// Maintain does one pass of the periodic upkeep: it makes sure that the tables of today and of the days ahead of it
// exist, drops every day that ended at least retention days ago, and deletes the rows of those days from the directory
// (DirectoryTable). A retention of 0 or less drops every day before today, and keeps today's tables and those ahead.
//
// newDay reports whether this pass is the first of this Archive to see all of the current day's tables and those ahead,
// so it is true about once a day. dropped is how many days the pass dropped. A peer that runs a pass at the same time
// can count the same day.
//
// The days are dropped oldest first, and the first that cannot be dropped ends the drops: it stays with every day after
// it, so the days kept have no gap. A failure to make a day does not hold back the drops. The errors are returned
// joined, beside what was done, and the next pass retries. A drop waits for the statements that are reading the day: for
// up to 2 seconds on PostgreSQL, and until ctx ends on MySQL, MariaDB and SQL Server.
func (a *Archive) Maintain(ctx context.Context, retention int) (newDay bool, dropped int, err error) {
	// Negative would reach today, which is being written.
	retention = max(retention, 0)
	today, err := a.Today(ctx)
	if err != nil {
		return false, 0, errors.Trace(err)
	}
	// The days ahead are made before the expired days go, from the same reading of today. A failure to make them does
	// not hold back the drops: the likeliest cause is a full database, which they free.
	newDay, err = a.ensureCurrent(ctx, today)
	// A day ends at the start of the next, so day d has been over for retention days once d+1+retention <= today.
	// Written as a bound on d so that a retention near the largest int cannot overflow.
	dropped, dropErr := a.dropDaysBefore(ctx, today-retention)
	return newDay, dropped, errors.Join(err, dropErr)
}

// DropBefore drops the tables of every day before day, whatever the retention, with those days' rows in the directory
// (DirectoryTable), and returns how many days it dropped. It returns a 400 for a day after today, whose tables are
// being written or will be. A dropped day is never made again.
//
// The days are dropped oldest first. The first that cannot be dropped, such as one whose tables are being read for more
// than 2 seconds on PostgreSQL, ends the call: it stays with every day after it, so the days kept have no gap, and the
// error is returned beside the count of those that were dropped. Call DropBefore again to retry: Maintain drops the
// days only once their retention has passed.
func (a *Archive) DropBefore(ctx context.Context, day int) (dropped int, err error) {
	today, err := a.Today(ctx)
	if err != nil {
		return 0, errors.Trace(err)
	}
	if day > today {
		return 0, errors.New("day %d is after today, %d", day, today, http.StatusBadRequest)
	}
	return a.dropDaysBefore(ctx, day)
}

// dropDaysBefore drops every day before the given one that has tables, oldest first, with the directory's rows of the days
// gone, and returns how many days it dropped. It stops at the first day that it cannot drop. Do not go on to the days
// after it: a locate, and a staged copy that waits to publish, take a day that is gone to mean that every day before it
// is gone too.
func (a *Archive) dropDaysBefore(ctx context.Context, before int) (dropped int, err error) {
	days, _, err := a.catalog(ctx)
	if err != nil {
		return 0, errors.Trace(err)
	}
	for _, day := range days {
		if day >= before {
			break
		}
		err = ctx.Err()
		if err == nil {
			err = a.dropDay(ctx, day)
		}
		if err != nil {
			err = errors.New("dropping the archive tables of day %d: %w", day, err)
			before = day // it keeps its rows in the directory, as do the days after it
			break
		}
		a.forget(day)
		dropped++
	}
	return dropped, errors.Join(err, a.forgetDaysBefore(ctx, before))
}

// dropDay drops a day's two tables, the flows table first. Its migration records stay: they are sequel's, and a day
// dropped is never made again. The order is load-bearing: a drop that stops between the two leaves no flows table, so a
// staged archive's publication into the day fails rather than inserting a root whose steps are gone.
func (a *Archive) dropDay(ctx context.Context, day int) error {
	flows, steps := migrations.FlowsTable(day), migrations.StepsTable(day)
	var err error
	if a.db.DriverName() == "pgx" {
		err = a.db.Transact(ctx, func(tx *sequel.Tx) error {
			// A drop waits for every statement reading the table, and every statement after it queues behind the
			// wait. Bounded, a pass that cannot get the lock fails and the next one retries. MySQL and SQL Server
			// have no per-transaction bound, so there the drop waits for its lock.
			tx.ExecContext(ctx, "SET LOCAL lock_timeout = '2s'")
			tx.ExecContext(ctx, "DROP TABLE IF EXISTS "+flows)
			tx.ExecContext(ctx, "DROP TABLE IF EXISTS "+steps)
			return nil
		})
	} else {
		_, err = a.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+flows)
		if err == nil {
			_, err = a.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+steps)
		}
	}
	return errors.Trace(err)
}

// Whole reports whether both of day's tables exist, as of this Archive's last read of the catalog: by EnsureToday,
// MigrateDays, Maintain, DropBefore or Refresh. It does not query the database, so it does not see a day that a peer
// has made or dropped since.
func (a *Archive) Whole(day int) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, ok := slices.BinarySearch(a.known, day)
	return ok
}

// DaysIn returns the days from through to, inclusive and ascending, that have both tables, as of this Archive's last
// read of the catalog: by EnsureToday, MigrateDays, Maintain, DropBefore or Refresh. It does not query the database. A
// day that a peer has dropped since is still listed, and reading its tables fails with an error that
// sequel.IsUndefinedTableError recognizes. Days past the retention are listed until they are dropped.
func (a *Archive) DaysIn(from, to int) []int {
	a.mu.Lock()
	defer a.mu.Unlock()
	var days []int
	for _, d := range a.known {
		if d >= from && d <= to {
			days = append(days, d)
		}
	}
	return days
}

// DayLength returns the length of a day, as it was given to New.
func (a *Archive) DayLength() time.Duration {
	return a.dayLength
}

// DayEnds returns the instant at which day ends and the next one begins, in UTC.
func (a *Archive) DayEnds(day int) time.Time {
	return time.Unix(epochUnix+int64(day+1)*dayLengthSeconds(a.dayLength), 0).UTC()
}

// Refresh reads from the database's catalog which days exist, for LocateFlow, Whole and DaysIn. Maintain does so too,
// so call Refresh periodically only on a replica that does not run Maintain on the shard.
func (a *Archive) Refresh(ctx context.Context) error {
	_, _, err := a.catalog(ctx)
	return errors.Trace(err)
}

// catalog reads the database's catalog of tables for the archive's days, ascending: every day with a table, and those
// of them with both - the others are half made or half dropped.
func (a *Archive) catalog(ctx context.Context) (days []int, whole []int, err error) {
	a.catalogs.Add(1)
	a.mu.Lock()
	a.begun++
	read := a.begun
	a.mu.Unlock()
	// The pattern narrows what the catalog returns; DayOfTable decides. Its underscores match any character, harmlessly.
	var stmt string
	switch a.db.DriverName() {
	case "pgx":
		stmt = "SELECT tablename FROM pg_tables WHERE schemaname=current_schema() AND tablename LIKE 'dwarf_%_archive_%'"
	case "mysql", "mariadb":
		stmt = "SELECT table_name FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name LIKE 'dwarf_%_archive_%'"
	case "mssql":
		// The default schema only, which the drops and the OBJECT_ID guards resolve to.
		stmt = "SELECT name FROM sys.tables WHERE schema_id=SCHEMA_ID() AND name LIKE 'dwarf_%_archive_%'"
	default:
		stmt = "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'dwarf_%_archive_%'"
	}
	rows, err := a.db.QueryContext(ctx, stmt)
	if err != nil {
		return nil, nil, errors.Trace(err)
	}
	defer rows.Close()
	tables := map[int]int{}
	for rows.Next() {
		var name string
		err = rows.Scan(&name)
		if err != nil {
			return nil, nil, errors.Trace(err)
		}
		day, ok := migrations.DayOfTable(name)
		if ok && (name == migrations.FlowsTable(day) || name == migrations.StepsTable(day)) {
			tables[day]++
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, errors.Trace(err)
	}
	for day, n := range tables {
		days = append(days, day)
		if n == 2 {
			whole = append(whole, day)
		}
	}
	slices.Sort(days)
	slices.Sort(whole)
	if a.catalogRead != nil {
		a.catalogRead()
	}
	a.mu.Lock()
	if read > a.knownAt {
		a.known = whole
		a.knownAt = read
	}
	a.mu.Unlock()
	return days, whole, nil
}
