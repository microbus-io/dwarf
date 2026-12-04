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
	"database/sql"
	"slices"
	"strconv"
	"time"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// parkLead is the shortest wait a step is parked for, and how long before it is due the wake job unparks it.
const parkLead = time.Minute

// parkFor is the parked value a step waiting delayMs is written with: parkedAsleep for a wait longer than the park lead,
// parkedNone for a shorter one, which stays in the fetch's range for its whole wait.
func parkFor(delayMs int64) int {
	if delayMs > parkLead.Milliseconds() {
		return parkedAsleep
	}
	return parkedNone
}

// sleepersSQL is the condition, on a step row, that it is a parked sleeper. The status and the park are inlined, never
// bound: idx_dwarf_steps_sleepers is partial on both, and SQL Server and SQLite use a filtered index only for a query
// that states its literals.
var sleepersSQL = "status='" + workflow.StatusPending + "' AND parked=" + strconv.Itoa(parkedAsleep)

// dueWithinSQL is the conjunct that a step is due within a lead, bound as milliseconds.
const dueWithinSQL = " AND not_before<=DATE_ADD_MILLIS(NOW_UTC(), ?)"

// wakeBatchSQL reads the ids of up to a bound limit of the parked sleepers due within a bound lead, restricted by
// where, the earliest due first, off idx_dwarf_steps_sleepers. Its binds: the lead, where's, the limit.
func wakeBatchSQL(where string) string {
	return "SELECT step_id FROM dwarf_steps WHERE " + sleepersSQL + dueWithinSQL + where + " ORDER BY not_before LIMIT_OFFSET(?, 0)"
}

// unparkSQL unparks the ids of a bound list (placeholders ph) that are still parked sleepers due within a bound lead.
// Its binds: the ids, the lead.
//
// It states no status, and must not: parked asleep implies pending, and a statement that states the status can be
// planned onto a partial index that holds sleepers, which then reads every due sleeper for each list of ids
// (TestSleepPark_TheUnparkCannotUseAPartialIndex).
func unparkSQL(ph string) string {
	return "UPDATE dwarf_steps SET parked=" + strconv.Itoa(parkedNone) + " SEEK_FROM(dwarf_steps, 1(step_id))" +
		" WHERE step_id IN (" + ph + ") AND parked=" + strconv.Itoa(parkedAsleep) + dueWithinSQL
}

// wakeLagSQL reads how long ago the shard's earliest parked sleeper came due, NULL when none is parked: the first entry
// of idx_dwarf_steps_sleepers.
var wakeLagSQL = "SELECT DATE_DIFF_MILLIS(NOW_UTC(), MIN(not_before)) FROM dwarf_steps WHERE " + sleepersSQL

// wakePass is the wake job's pass on shard (janitor.WakePass): it reads a batch of up to limit of the shard's parked
// sleepers due within lead (wakeBatchSQL) and unparks them by id (unparkSQL). The unpark rechecks on each row that it is
// parked and due, the due time included: a row can move between the read and the write
// (TestSleepPark_AStaleWakeLeavesANewParkAlone). It runs on the batch's context, whose deadline is the batch's.
func (e *Engine) wakePass(shard int, lead time.Duration) janitor.WakePass {
	return func(ctx context.Context, where string, whereArgs []any, limit int) (woken int, err error) {
		sh, err := e.db.Shard(shard)
		if err != nil {
			return 0, errors.Trace(err)
		}
		db := sh.DB()
		args := append(append([]any{lead.Milliseconds()}, whereArgs...), limit)
		ids, err := selectIDs(ctx, db, wakeBatchSQL(where), args)
		if err != nil {
			return 0, errors.Trace(database.Deadlined(ctx, err))
		}
		for chunk := range slices.Chunk(ids, database.MaxListIDs) {
			ph, args := database.IDList(chunk)
			res, err := db.ExecContext(ctx, unparkSQL(ph), append(args, lead.Milliseconds())...)
			if err != nil {
				return woken, errors.Trace(database.Deadlined(ctx, err))
			}
			n, _ := res.RowsAffected()
			woken += int(n)
		}
		return woken, nil
	}
}

// readWakeLag reads how long the shard's earliest parked sleeper has been past its wake - a lead before it is due -,
// zero when none has, under a turn and a short deadline of its own: one probe, a fixed amount of work. A lag past the
// lead is a sleeper due and still parked, which nothing dispatches.
func (e *Engine) readWakeLag(ctx context.Context, db *sequel.DB, shard int) (lag time.Duration, err error) {
	ctx, doneTurn := e.dbTurn(ctx, shard)
	defer doneTurn()
	ctx, endDeadline := e.deadlineShort(ctx, shard)
	defer endDeadline()
	var dueMs sql.NullFloat64
	err = db.QueryRowContext(ctx, wakeLagSQL).Scan(&dueMs)
	if err != nil {
		return 0, errors.Trace(database.Deadlined(ctx, err))
	}
	if !dueMs.Valid {
		return 0, nil // no sleeper is parked
	}
	return max(time.Duration(dueMs.Float64)*time.Millisecond+parkLead, 0), nil
}
