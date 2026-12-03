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
	"strings"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// readsLockWaits reports whether lockWaits reads the lock waits on the driver.
func readsLockWaits(driver string) bool {
	return driver == "pgx" || driver == "mysql" || driver == "mariadb"
}

// lockWaits counts the transactions of q's database waiting on a lock as they stand when it is called. On PostgreSQL
// it reads pg_stat_activity, its snapshot cleared first, since a transaction keeps the view it read first. On MySQL
// and MariaDB it reads SHOW ENGINE INNODB STATUS: each transaction waiting for a lock in a table of the database. Do
// not read information_schema.INNODB_TRX there: InnoDB refreshes it only after 100ms in which no session on the
// server read it, so a poll every 10ms - or another test's - keeps the reading taken before the wait began, and the
// wait never shows (measured on MySQL 8.4 and MariaDB 10.11: never within 2s polled every 10ms, every time polled
// every 150ms). Zero on a driver readsLockWaits refuses.
func lockWaits(ctx context.Context, q sequel.Executor) (n int, err error) {
	switch q.DriverName() {
	case "pgx":
		if _, err := q.ExecContext(ctx, "SELECT pg_stat_clear_snapshot()"); err != nil {
			return 0, errors.Trace(err)
		}
		err = q.QueryRowContext(ctx, "SELECT COUNT(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'").Scan(&n)
		return n, errors.Trace(err)
	case "mysql", "mariadb":
		var db, typ, name, status string
		if err := q.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&db); err != nil {
			return 0, errors.Trace(err)
		}
		if err := q.QueryRowContext(ctx, "SHOW ENGINE INNODB STATUS").Scan(&typ, &name, &status); err != nil {
			return 0, errors.Trace(err)
		}
		// The list of transactions opens each with this line; a waiting one reports the lock it waits for on the line
		// after this marker, which names its table as database.table, quoted as the waiting session quotes an
		// identifier: in backticks, in double quotes under ANSI_QUOTES, or bare with sql_quote_show_create off.
		for _, trx := range strings.Split(status, "\n---TRANSACTION ")[1:] {
			_, wait, waiting := strings.Cut(trx, " TO BE GRANTED:\n")
			if !waiting {
				continue
			}
			lock, _, _ := strings.Cut(wait, "\n")
			for _, quote := range []string{"`", `"`, ""} {
				if strings.Contains(lock, " "+quote+db+quote+".") {
					n++
					break
				}
			}
		}
		return n, nil
	}
	return 0, nil
}

// awaitLockWaiter waits until a session of db's database waits on a lock with a statement LIKE like, read from
// PostgreSQL's pg_stat_activity: a positive reading, which only a session that reached the lock gives. Match the
// statement expected to wait, so another session's wait cannot stand in for it. On the other dialects it sleeps for
// elsewhere instead, and a session that has not reached the lock by then is not tested waiting on it. Do not wait for
// a waiter to STOP waiting: one reads as not waiting for a moment when its deadlock check runs, deadlock_timeout into
// the wait, and a holder released on that reading lets the waiter go on as if it never waited.
func awaitLockWaiter(t *testing.T, db *sequel.DB, like string, elsewhere time.Duration, msg string) {
	t.Helper()
	if db.DriverName() != "pgx" {
		time.Sleep(elsewhere)
		return
	}
	waiting := enginetest.WaitUntil(t, 10*time.Second, func() bool {
		var n int
		err := db.QueryRowContext(t.Context(),
			"SELECT COUNT(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND query LIKE ?", like,
		).Scan(&n)
		if err != nil {
			t.Fatal(err)
		}
		return n > 0
	})
	if !waiting {
		t.Fatal(msg)
	}
}
