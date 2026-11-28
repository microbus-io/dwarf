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
	"testing"
	"time"

	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/sequel"
)

// awaitLockWaiter waits until a session of db's database waits on a lock with a statement LIKE like, read from
// PostgreSQL's pg_stat_activity: a positive reading, which only a session that reached the lock gives. Match the
// statement expected to wait, so another session's wait cannot stand in for it. The other dialects have no view of a
// lock wait a test can read, so there it sleeps for elsewhere instead, and a session that has not reached the lock by
// then is not tested waiting on it. Do not wait for a waiter to STOP waiting: one reads as not waiting for a moment
// when its deadlock check runs, deadlock_timeout into the wait, and a holder released on that reading lets the
// waiter go on as if it never waited.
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
