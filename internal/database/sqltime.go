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

import "time"

// maxSQLTime is the latest instant every dialect's time column holds.
var maxSQLTime = time.Date(9999, 12, 31, 23, 59, 59, 999000000, time.UTC)

// MaxSQLTime returns the latest time that a time column holds on every database: the last millisecond of the year 9999,
// in UTC.
func MaxSQLTime() time.Time {
	return maxSQLTime
}

// SQLTime returns the SQL expression for t as a value of a time column, and the argument to bind to its one
// placeholder. Use it wherever a statement compares a time column with a Go time, and never bind the [time.Time]
// itself, which compares wrongly on some databases:
//
//	expr, arg := database.SQLTime(db.DriverName(), from)
//	rows, err := db.QueryContext(ctx, "SELECT flow_id FROM dwarf_flows WHERE updated_at>="+expr, arg)
//
// Time columns hold whole milliseconds, so t is rounded up to one. That is exact for the bounds >= and <. With <= and
// >, pass only a whole millisecond, such as a time read from a column: for a finer t, <= would also match the value
// just after it, and > would miss that value. A t past [MaxSQLTime] is taken as MaxSQLTime.
//
// driverName is what sequel's DB.DriverName returns.
func SQLTime(driverName string, t time.Time) (expr string, arg string) {
	// Why text, in UTC and cast to the column's type, and not the time.Time: SQLite would compare the driver's RFC 3339
	// text (a T where the column has a space) against the stored text, PostgreSQL would shift a zoned bind by the
	// session's offset against the zone-less column, and SQL Server's driver may send a datetimeoffset. On SQLite the
	// text must also be spelled as NOW_UTC() writes it, to the millisecond: a longer spelling of the same instant sorts
	// after the stored one.
	//
	// A bound past the year 9999 is written as its last instant: a five-digit year sorts before every stored time as
	// text on SQLite, is NULL to MySQL's CAST and an error to SQL Server's, so a far-future sentinel would mean
	// nothing, or fail, depending on the dialect.
	if t.After(maxSQLTime) {
		t = maxSQLTime
	}
	if r := t.Truncate(time.Millisecond); !r.Equal(t) {
		t = r.Add(time.Millisecond)
	}
	const layout = "2006-01-02 15:04:05.000"
	text := t.UTC().Format(layout)
	switch driverName {
	case "pgx":
		return "CAST(? AS TIMESTAMP(3))", text
	case "mysql", "mariadb":
		return "CAST(? AS DATETIME(3))", text
	case "mssql":
		return "CAST(? AS DATETIME2(3))", text
	default:
		return "?", text
	}
}
