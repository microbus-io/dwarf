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
	"crypto/sha256"
	"encoding/hex"
	"math/rand/v2"
	"strconv"
)

// testRunNonce makes one process's testing databases distinct from every other process's. Without that, two `go test`
// runs of the SAME package in the same hour land on the same database names, and the second run's
// CreateTestingDatabase drops and recreates a database the first is still using: both then fail in ways that read as
// engine bugs (`failed to create database testing_01_dwarftest_1_...: duplicate key value violates unique constraint
// "pg_database_datname_index"`, or rows deleted underneath a test). sequel also puts a token of the process into the
// name it derives, so the nonce is a second guard.
//
// PER PROCESS, not per call or per test: several engines in ONE test must resolve to the SAME databases -
// that is how a multi-replica fixture gives its peer engines shared state - and a test that wants separate
// ones already says so by passing a distinct name. It follows that this does NOT distinguish the
// iterations of `go test -count=N`, which run in one process; nothing needs it to. Sequel reference-counts
// the handles on a testing database and evicts its cached DSN when the last one closes, so each iteration
// re-mints the database it dropped, and the iterations are sequential anyway (the parent of a count round
// blocks on its parallel children before the next round starts).
//
// Base 36 to stay short and inside the identifier-charset scrub sequel applies to the database name.
var testRunNonce = strconv.FormatUint(rand.Uint64(), 36)

// TestID returns the [Config.TestID] for a test of the given name: 16 hex digits, whatever the length of the name. In
// one process the same name always yields the same id, so the engines of one test can share their databases, and a test
// that wants separate ones passes different names. Another process gets a different id for the name, so two runs of a
// package at the same time do not use each other's databases.
func TestID(name string) string {
	sum := sha256.Sum256([]byte(name + "|" + testRunNonce))
	return hex.EncodeToString(sum[:])[:16]
}
