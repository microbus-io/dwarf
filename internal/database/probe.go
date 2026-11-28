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

package database

import (
	"context"
	"math"
	"time"

	"github.com/microbus-io/sequel"
)

// probeRTT measures the round-trip time to a shard with a few `SELECT 1`s, returning the MINIMUM of the samples: the
// minimum approximates pure network RTT, where a mean is polluted by scheduler jitter and warmup. The first sample is
// discarded - it pays connection establishment. Measured once when the shard opens, on connections the pool is
// opening anyway (~10ms), never adapted: a latency change is measured again on the next Open, the same posture as the
// shard set itself. A failed probe returns 0, for the caller to fall back on rather than mis-size on a transient
// error.
func probeRTT(ctx context.Context, db *sequel.DB) time.Duration {
	ctx, cancel := openDeadline(ctx)
	defer cancel()
	const samples = 6
	best := time.Duration(math.MaxInt64)
	for i := range samples {
		start := time.Now()
		var one int
		err := db.QueryRowContext(ctx, "SELECT 1").Scan(&one)
		elapsed := time.Since(start)
		if err != nil {
			return 0
		}
		if i == 0 {
			continue // discard: pays connection establishment
		}
		best = min(best, elapsed)
	}
	if best == time.Duration(math.MaxInt64) {
		return 0
	}
	return best
}

// clockOffsetLogged is how far the server's clock may read from this process's, beyond the read's own uncertainty,
// before the open logs it.
const clockOffsetLogged = time.Second

// readClock returns the server's clock now, to the millisecond, as UTC, and this process's clock at the middle of the
// read's round trip, within half of which the server read its clock; zero and the time of the failure when the read
// fails. The server's clock is read as milliseconds since the Unix epoch, which every dialect spells its own way,
// rather than as a time value, which each driver hands back in its own type and location - SQLite's as text. MySQL's
// is counted from UTC_TIMESTAMP, never UNIX_TIMESTAMP(NOW()), which reads the session's zone and is an hour off
// across a daylight-saving fold. Every spelling rounds down, so the server's reading is never later than its clock.
func readClock(ctx context.Context, db *sequel.DB) (onServer, local time.Time, roundTrip time.Duration) {
	ctx, cancel := openDeadline(ctx)
	defer cancel()
	var stmt string
	switch db.DriverName() {
	case "pgx":
		stmt = "SELECT CAST(FLOOR(EXTRACT(EPOCH FROM NOW()) * 1000) AS BIGINT)"
	case "mysql", "mariadb":
		stmt = "SELECT CAST(TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP(3)) DIV 1000 AS SIGNED)"
	case "mssql":
		stmt = "SELECT DATEDIFF_BIG(MILLISECOND, '1970-01-01', SYSUTCDATETIME())"
	default:
		// Use the same millisecond digits as SQLite's NOW_UTC. Converting a Julian day through a float can lose one.
		stmt = "SELECT CAST(STRFTIME('%s', 'now') AS INTEGER) * 1000 + CAST(SUBSTR(STRFTIME('%f', 'now'), 4) AS INTEGER)"
	}
	var ms int64
	start := time.Now()
	err := db.QueryRowContext(ctx, stmt).Scan(&ms)
	roundTrip = time.Since(start)
	local = start.Add(roundTrip / 2)
	if err != nil {
		return time.Time{}, local, roundTrip
	}
	return time.UnixMilli(ms).UTC(), local, roundTrip
}

// readMaxConnections returns the server's connection limit for one shard, or 0 when it cannot say - SQLite has none,
// and a failed read is treated the same. SQL Server reports 32767 unless "user connections" is configured, and Azure
// SQL always does. Read once when the shard opens: Postgres and SQL Server change the limit only on a server restart,
// and a managed service's resize restarts or fails the server over.
func readMaxConnections(ctx context.Context, db *sequel.DB) int {
	ctx, cancel := openDeadline(ctx)
	defer cancel()
	var q string
	switch db.DriverName() {
	case "pgx":
		q = "SELECT CAST(setting AS INTEGER) FROM pg_settings WHERE name='max_connections'"
	case "mysql", "mariadb":
		q = "SELECT @@max_connections"
	case "mssql":
		q = "SELECT @@MAX_CONNECTIONS"
	default:
		return 0
	}
	var n int
	if err := db.QueryRowContext(ctx, q).Scan(&n); err != nil {
		return 0
	}
	return max(0, n)
}

// openDeadline bounds one of a shard's calls as it opens - its measurements, its owner check - by the short timeout. No
// Shard exists yet to count one that runs past it (Shard.Deadlines).
func openDeadline(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, ShortTimeout)
}
