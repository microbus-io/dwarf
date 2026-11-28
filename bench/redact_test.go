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

package main

import (
	"testing"

	"github.com/microbus-io/testarossa"
)

func TestRedactDSN_EveryShapeSequelOpens(t *testing.T) {
	assert := testarossa.For(t)

	for _, tc := range []struct{ dsn, want string }{
		// The MySQL driver's own format, with no scheme
		{"root:pw@tcp(127.0.0.1:3306)/dwarf", "root:REDACTED@tcp(127.0.0.1:3306)/dwarf"},
		{"root:pw@tcp(127.0.0.1:3306)/dwarf?charset=utf8mb4&parseTime=true", "root:REDACTED@tcp(127.0.0.1:3306)/dwarf?charset=utf8mb4&parseTime=true"},
		{"root:p@ss:w/rd@tcp(db:3306)/dwarf", "root:REDACTED@tcp(db:3306)/dwarf"},
		{"root:p=w@tcp(db:3306)/dwarf", "root:REDACTED@tcp(db:3306)/dwarf"},
		{"root:pw@unix(/tmp/mysql.sock)/dwarf", "root:REDACTED@unix(/tmp/mysql.sock)/dwarf"},
		{"file:pw@tcp(db:3306)/dwarf", "file:REDACTED@tcp(db:3306)/dwarf"},
		{"root@tcp(db:3306)/dwarf", "root@tcp(db:3306)/dwarf"},
		// The same behind mysql:// or mariadb://, in any case
		{"mysql://root:pw@tcp(db:3306)/dwarf", "mysql://root:REDACTED@tcp(db:3306)/dwarf"},
		{"mariadb://root:pw@tcp(db:3306)/dwarf", "mariadb://root:REDACTED@tcp(db:3306)/dwarf"},
		{"MariaDB://root:pw@tcp(db:3306)/dwarf", "MariaDB://root:REDACTED@tcp(db:3306)/dwarf"},
		{"mysql://root:pw@db:3306/dwarf", "mysql://REDACTED"},
		// PostgreSQL and CockroachDB URLs
		{"postgres://u:pw@db:5432/dwarf?sslmode=disable", "postgres://u:REDACTED@db:5432/dwarf?sslmode=disable"},
		{"postgresql://u:pw@db:5432/dwarf", "postgresql://u:REDACTED@db:5432/dwarf"},
		{"postgres://u:p%40ss@db:5432/dwarf", "postgres://u:REDACTED@db:5432/dwarf"},
		{"postgres://u@db:5432/dwarf?password=pw&sslmode=disable", "postgres://u@db:5432/dwarf?password=REDACTED&sslmode=disable"},
		{"postgres://u@db/dwarf?sslpassword=pw", "postgres://u@db/dwarf?sslpassword=REDACTED"},
		{"postgres://u@db:5432/dwarf", "postgres://u@db:5432/dwarf"},
		{"cockroachdb://u:pw@db:26257/dwarf", "cockroachdb://u:REDACTED@db:26257/dwarf"},
		{"postgres://u:pw@db:port/dwarf", "postgres://REDACTED"},
		// PostgreSQL keyword DSNs, bare and behind pgx+dsn:// or cockroachdb+dsn://
		{"host=db user=u password=pw dbname=dwarf", "host=db user=u password=REDACTED dbname=dwarf"},
		{"host=db password = pw dbname=dwarf", "host=db password = REDACTED dbname=dwarf"},
		{`host=db password='p w\'s' dbname=dwarf`, "host=db password='REDACTED' dbname=dwarf"},
		{`password=p\ w host=db`, "password=REDACTED host=db"},
		{"host=db sslpassword=pw", "host=db sslpassword=REDACTED"},
		{"host=/tmp user=u@corp password=pw", "host=/tmp user=u@corp password=REDACTED"},
		{"host=db password='unterminated", "host=db password='REDACTED'"},
		{"pgx+dsn://host=db password=pw", "pgx+dsn://host=db password=REDACTED"},
		{"cockroachdb+dsn://host=db password=pw", "cockroachdb+dsn://host=db password=REDACTED"},
		// SQL Server URLs, the password in the user info or the query
		{"sqlserver://sa:pw@db:1433?database=dwarf", "sqlserver://sa:REDACTED@db:1433?database=dwarf"},
		{"sqlserver://db:1433?user+id=sa&password=pw&database=dwarf", "sqlserver://db:1433?user+id=sa&password=REDACTED&database=dwarf"},
		{"sqlserver://db:1433?user%20id=sa&PWD=pw", "sqlserver://db:1433?user%20id=sa&PWD=REDACTED"},
		// SQLite, which names no password
		{"file:path/to/database.sqlite", "file:path/to/database.sqlite"},
		{"file:/tmp/bench/bench.sqlite?_pragma=busy_timeout(5000)", "file:/tmp/bench/bench.sqlite?_pragma=busy_timeout(5000)"},
		{":memory:", ":memory:"},
		{"bench.db", "bench.db"},
	} {
		assert.Equal(tc.want, redactDSN(tc.dsn), "%s", tc.dsn)
	}
}
