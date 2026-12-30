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
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/microbus-io/testarossa"
)

// TestScanUTC_SetsMySQLsLocation pins that a MySQL or MariaDB DSN is opened with loc=UTC, whatever it names, with the rest
// of it kept, and that another driver's DSN is opened as given.
func TestScanUTC_SetsMySQLsLocation(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	for dsn, driver := range map[string]string{
		"u:p%40@tcp(127.0.0.1:3306)/d?loc=America%2FNew_York&tls=skip-verify": "mysql",
		"MySQL://u:p%40@tcp(127.0.0.1:3306)/d?loc=Local&tls=skip-verify":      "mysql",
		"mariadb://u:p%40@tcp(127.0.0.1:3306)/d?tls=skip-verify":              "mariadb",
	} {
		gotDriver, got, err := scanUTC(dsn)
		assert.MustNoError(err)
		assert.Equal(driver, gotDriver, dsn)
		cfg, err := mysql.ParseDSN(got)
		assert.MustNoError(err)
		assert.Equal(time.UTC, cfg.Loc, dsn)
		assert.Equal("p%40", cfg.Passwd, dsn)
		assert.Equal("skip-verify", cfg.TLSConfig, dsn)
	}
	for dsn, driver := range map[string]string{
		"postgres://u:p%40@127.0.0.1:5432/d?sslmode=disable": "pgx",
		"file:scanutc?mode=memory&cache=shared":              "sqlite",
	} {
		gotDriver, got, err := scanUTC(dsn)
		assert.MustNoError(err)
		assert.Equal(driver, gotDriver, dsn)
		assert.Equal(dsn, got)
	}
}
