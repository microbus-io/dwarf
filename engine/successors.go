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
	"math/bits"
	"strings"

	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// effectiveSuccessorSQL resolves the forward edge of a step aliased as s. Only a branch exit
// looks up its spawn. A zero fan-in ID means the exit is still a tail.
func effectiveSuccessorSQL(steps string) string {
	return "CASE WHEN s.branch_exit=1 THEN COALESCE((SELECT spawn.fan_in_step_id FROM " + steps +
		" spawn WHERE spawn.step_id=s.lineage_id AND spawn.flow_id=s.flow_id), 0) ELSE s.successor_id END"
}

// successorBatchMax is the largest number of successor rows one INSERT carries on SQL Server and SQLite. At 21 binds
// per row, 64 rows stay under SQL Server's 2,100-parameter ceiling, the tightest of the dialects.
const successorBatchMax = 64

// mysqlBatchMax is successorBatchMax on MySQL and MariaDB, whose ceiling is 65,535 placeholders a statement: 1,000
// rows bind 21,000. Each statement is a round trip, two without interpolateParams, and a spawn at the fan-out limit
// sends all of its statements in one call under the medium deadline: 1,000 of them while its branches' states are
// small enough that mysqlBatchBytes does not flush a chunk sooner, where 64 rows a statement sends 15,625.
const mysqlBatchMax = 1000

// successorBatchRows is the most rows one multi-row successor INSERT carries on driver.
func successorBatchRows(driver string) int {
	if driver == "mysql" || driver == "mariadb" {
		return mysqlBatchMax
	}
	return successorBatchMax
}

// chunkRows is how many of the rest rows left the next successor INSERT carries, at most maxChunk: maxChunk while that
// many are left, then the largest power of two that fits, so the rest goes in one statement per set bit of its count
// and a transition produces a fixed handful of statement texts rather than one per fan-out width. Do not count down
// from maxChunk by halving instead: from 1,000 that reaches 62, 31, 15, 7, 3 and 1, so a fan-out of two would take two
// statements and one of 64 three, each a round trip while the transition holds its flow's row. Pinned by
// TestSuccessorBatch_ChunkRows.
func chunkRows(rest, maxChunk int) int {
	if rest >= maxChunk {
		return maxChunk
	}
	return 1 << (bits.Len(uint(rest)) - 1)
}

// mysqlBatchBytes bounds the payload bytes of one successor INSERT on MySQL and MariaDB, below what full holds
// every dialect to. Both refuse a statement over max_allowed_packet by dropping the connection, and with
// interpolateParams, which the deployment guide asks for, the payloads travel inside the statement escaped: a JSON
// quote takes two bytes. A quarter of MariaDB's 16 MiB default keeps a batch under it however its rows escape, so
// rows that fit the server one at a time fit it batched. A row past the bound still goes alone.
const mysqlBatchBytes = 4 << 20

// successorBatchBytes is the payload bytes past which a successor batch is sent on driver: maxPayload, and at most
// mysqlBatchBytes on MySQL and MariaDB.
func successorBatchBytes(driver string, maxPayload int) int {
	if driver == "mysql" || driver == "mariadb" {
		return min(maxPayload, mysqlBatchBytes)
	}
	return maxPayload
}

// successorArrayMax is the largest number of successor rows one PostgreSQL INSERT carries, as arrays
// (successorArraySQL). The statement's text and its binds are the same whatever the count, so it needs no
// power-of-two chunks; it is bounded for the transition's memory and the statement's size, with maxBytes.
const successorArrayMax = 4096

// successorRowSQL is one successor row's VALUES, in successorCols order: its twenty-one step columns. A successor is
// inserted unmarked: whether a Cancel covers it is decided at its claim (claimCoverage), from its root's cutoff and
// its predecessor's mark.
const successorRowSQL = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, DATE_ADD_MILLIS(NOW_UTC(), ?), ?, ?, ?, ?, ?)"

// successorCols is a successor row's column list, shared by the single-row and multi-row INSERTs.
const successorCols = "flow_id, step_depth, step_token, task_name, task_url, state, state_bytes, state_refs, lineage_changes, status, parked, time_budget_ms, lineage_id, fan_out_ordinal, predecessor_id, not_before, priority, fairness_key, fairness_weight, engine_id, flow_created_hour"

// successorInsertSQL inserts one successor row (successorRowSQL).
const successorInsertSQL = "INSERT INTO dwarf_steps (" + successorCols + ") VALUES " + successorRowSQL

/*
successorArraySQL inserts any number of successor rows on PostgreSQL in one statement, with the columns that differ
between rows passed as arrays and expanded by unnest. A multi-row VALUES list costs the server a parse, a plan and a
bind per row; here the statement is one plan whatever the count. Its arguments are the shared columns in the order
they appear, then the eight arrays (arrayArgs).

The same rows as successorRowSQL, column for column. Every scalar is cast: unnest's output and the select list do not
take a parameter's type from the column it lands in. The payloads travel as BYTEA arrays of the rows' own slices and
are decoded in the statement, so the transition holds no second copy of them beside the driver's buffer.
*/
const successorArraySQL = "INSERT INTO dwarf_steps (" + successorCols + ")" +
	" SELECT CAST(? AS BIGINT), CAST(? AS INT), u.step_token, u.task_name, u.task_url," +
	" convert_from(u.state, 'UTF8'), u.state_bytes, convert_from(u.state_refs, 'UTF8')," +
	" convert_from(u.lineage_changes, 'UTF8'), CAST(? AS VARCHAR), CAST(? AS SMALLINT), CAST(? AS INT)," +
	" CAST(? AS BIGINT), u.fan_out_ordinal, CAST(? AS BIGINT), DATE_ADD_MILLIS(NOW_UTC(), CAST(? AS BIGINT)), CAST(? AS INT)," +
	" CAST(? AS VARCHAR), CAST(? AS INT), CAST(? AS BIGINT), CAST(? AS INT)" +
	" FROM unnest(CAST(? AS TEXT[]), CAST(? AS TEXT[]), CAST(? AS TEXT[]), CAST(? AS BYTEA[]), CAST(? AS INT[])," +
	" CAST(? AS BYTEA[]), CAST(? AS BYTEA[]), CAST(? AS INT[]))" +
	" AS u(step_token, task_name, task_url, state, state_bytes, state_refs, lineage_changes, fan_out_ordinal)" +
	" RETURNING step_id, step_token"

// successorRow is what differs between the successors one transition inserts.
type successorRow struct {
	taskName    string
	taskURL     string
	stateJSON   []byte
	refsJSON    []byte
	lineageJSON []byte // the fields the step's lineage wrote before it (lineage_changes); nil stores none
	ordinal     int
}

/*
successorBatch holds the successors of one transition, which share everything but the per-row fields, and queues
their INSERTs onto the transition's statement batch.

Several rows go in multi-row INSERTs, so a fan-out of N costs about N/64 statements plus one per set bit of the
remainder (chunkRows), rather than N - N/1,000 on MySQL and MariaDB, and N/4,096 on PostgreSQL, by arrays
(successorArraySQL). A
transition reads one id back: its first successor's, for its successor link and the doorbell. Where the driver
returns inserted rows (RETURNING on PostgreSQL and SQLite, OUTPUT on SQL Server) it is matched back by step_token,
because neither RETURNING nor OUTPUT promises the rows' order. MySQL has no RETURNING, and reports a multi-row INSERT's
first row as LastInsertId; the other rows' ids are not derived from it, as they need not be contiguous under the
default innodb_autoinc_lock_mode=2.

Within a chunk, step ids follow VALUES order on every supported dialect in practice, but none promises it. So
nothing that must be deterministic may order siblings by step_id: the fan-in merge and the failed-cohort merge order
them by fan_out_ordinal.
*/
type successorBatch struct {
	flowID         int
	flowHour       int // the flow's creation hour, which every step of it carries
	stepDepth      int
	timeBudgetMs   int
	lineageID      int
	predecessorID  int
	sleepMs        int64
	parked         int // parkedAsleep for a sleep longer than the park lead (parkFor), else parkedNone
	priority       int
	fairnessKey    string
	fairnessWeight int
	engineID       int64
	maxBytes       int  // the payload bytes past which the pending rows are flushed (add)
	maxChunk       int  // the most rows one multi-row INSERT carries (successorBatchRows)
	arrays         bool // insert several rows by arrays (successorArraySQL), on PostgreSQL
	rows           []successorRow
	bytes          int // the payload bytes of rows
}

// maxRows is how many rows are pending before they are sent.
func (s *successorBatch) maxRows() int {
	if s.arrays {
		return successorArrayMax
	}
	return s.maxChunk
}

// size is the bytes of the row's payload columns.
func (r successorRow) size() int {
	return len(r.stateJSON) + len(r.refsJSON) + len(r.lineageJSON)
}

// full reports whether the pending rows must be sent before r joins them: they are maxRows, or r would take their
// payloads past maxBytes. A row alone is never held back, whatever its size.
//
// Do not bound a batch by its row count alone. A fan-out whose source holds a large folded field writes it inline
// into every branch, so 64 branches of a 100 MB state make one 6.4 GB INSERT: PostgreSQL refuses a protocol message
// over 1 GB, after the task has run, and the transition holds every row of it in memory meanwhile.
func (s *successorBatch) full(r successorRow) bool {
	return len(s.rows) == s.maxRows() || len(s.rows) > 0 && s.bytes+r.size() > s.maxBytes
}

// add adds r to the pending rows, first queueing and flushing those already pending if they are full.
func (s *successorBatch) add(b *txBatch, first *int, r successorRow) error {
	if s.full(r) {
		s.queue(b, first)
		if err := b.flush(); err != nil {
			return err
		}
	}
	s.rows = append(s.rows, r)
	s.bytes += r.size()
	return nil
}

// returnsInsertedRows reports whether the driver can return the rows an INSERT created.
func returnsInsertedRows(driver string) bool {
	switch driver {
	case "pgx", "sqlite", "mssql":
		return true
	}
	return false
}

// queue queues the INSERTs of the pending rows onto b, whose readers set *first, if it is still 0, to the id of the
// first row inserted, and empties the pending rows. A chunk of one row goes in by a single-row INSERT.
func (s *successorBatch) queue(b *txBatch, first *int) {
	defer func() { s.rows, s.bytes = s.rows[:0], 0 }()
	setFirst := func(id int64) {
		if *first == 0 {
			*first = int(id)
		}
	}
	driver := b.tx.DriverName()
	for rest := s.rows; len(rest) > 0; {
		if s.arrays && len(rest) > 1 {
			n := min(len(rest), successorArrayMax)
			tokens := make([]string, n)
			for i := range tokens {
				tokens[i] = keys.RandomIdentifier(16)
			}
			queueFirstByToken(b, setFirst, tokens, successorArraySQL, s.arrayArgs(rest[:n], tokens)...)
			rest = rest[n:]
			continue
		}
		n := chunkRows(len(rest), s.maxChunk)
		if n == 1 {
			queueInsertID(b, "step_id", setFirst, successorInsertSQL, s.rowArgs(rest[0], keys.RandomIdentifier(16))...)
			rest = rest[1:]
			continue
		}
		tokens := make([]string, n)
		args := make([]any, 0, n*21)
		for i, r := range rest[:n] {
			tokens[i] = keys.RandomIdentifier(16)
			args = append(args, s.rowArgs(r, tokens[i])...)
		}
		values := strings.Repeat(successorRowSQL+",", n-1) + successorRowSQL
		switch {
		case driver == "mssql":
			queueFirstByToken(b, setFirst, tokens,
				"INSERT INTO dwarf_steps ("+successorCols+") OUTPUT INSERTED.step_id, INSERTED.step_token VALUES "+values, args...)
		case returnsInsertedRows(driver):
			queueFirstByToken(b, setFirst, tokens,
				"INSERT INTO dwarf_steps ("+successorCols+") VALUES "+values+" RETURNING step_id, step_token", args...)
		default:
			// MySQL: LastInsertId is the multi-row INSERT's first row.
			queueInsertID(b, "step_id", setFirst, "INSERT INTO dwarf_steps ("+successorCols+") VALUES "+values, args...)
		}
		rest = rest[n:]
	}
}

// queueFirstByToken queues an INSERT of several rows that returns each row's (step_id, step_token), and passes set
// the id of the row of tokens[0] - neither RETURNING nor OUTPUT promises the rows' order.
func queueFirstByToken(b *txBatch, set func(int64), tokens []string, stmt string, args ...any) {
	b.queue(func(res *sequel.BatchResults) error {
		rows, err := res.Query()
		if err != nil {
			return errors.Trace(err)
		}
		var first int64
		n := 0
		for rows.Next() {
			var id int64
			var token string
			if err := rows.Scan(&id, &token); err != nil {
				return errors.Trace(err)
			}
			if token == tokens[0] {
				first = id
			}
			n++
		}
		if err := rows.Err(); err != nil {
			return errors.Trace(err)
		}
		if n != len(tokens) || first == 0 {
			return errors.New("successor insert returned %d of %d rows", n, len(tokens))
		}
		set(first)
		return nil
	}, stmt, args...)
}

// arrayArgs are successorArraySQL's arguments for rows, whose tokens are tokens.
func (s *successorBatch) arrayArgs(rows []successorRow, tokens []string) []any {
	n := len(rows)
	taskNames, taskURLs := make([]string, n), make([]string, n)
	states, refs, lineages := make([][]byte, n), make([][]byte, n), make([][]byte, n)
	stateBytes, ordinals := make([]int32, n), make([]int32, n)
	for i, r := range rows {
		taskNames[i], taskURLs[i] = r.taskName, r.taskURL
		states[i], refs[i], lineages[i] = r.stateJSON, r.refsJSON, orEmptyList(r.lineageJSON)
		stateBytes[i], ordinals[i] = int32(len(r.stateJSON)), int32(r.ordinal)
	}
	return []any{
		s.flowID, s.stepDepth, workflow.StatusPending, s.parked, s.timeBudgetMs, s.lineageID, s.predecessorID, s.sleepMs,
		s.priority, s.fairnessKey, s.fairnessWeight, s.engineID, s.flowHour,
		tokens, taskNames, taskURLs, states, stateBytes, refs, lineages, ordinals,
	}
}

// rowArgs are successorRowSQL's arguments for r.
func (s *successorBatch) rowArgs(r successorRow, token string) []any {
	return []any{
		s.flowID, s.stepDepth, token, r.taskName, r.taskURL, r.stateJSON, len(r.stateJSON), r.refsJSON, orEmptyList(r.lineageJSON), workflow.StatusPending, s.parked, s.timeBudgetMs, s.lineageID, r.ordinal, s.predecessorID, s.sleepMs, s.priority, s.fairnessKey, s.fairnessWeight, s.engineID, s.flowHour,
	}
}

// orEmptyList is b, or an empty JSON array if b is empty.
func orEmptyList(b []byte) []byte {
	if len(b) == 0 {
		return emptyListJSON
	}
	return b
}
