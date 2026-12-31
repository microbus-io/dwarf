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

package janitor

import (
	"context"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/seamster"
	"github.com/microbus-io/sequel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// JobFastDeletion is the kind of the engine's fast deletion jobs. The k-th is added under ShareName(JobFastDeletion,
// k).
const JobFastDeletion = "fast_deletion"

// ReasonDeleted is the reason attribute of dwarf_flows_reaped for trees that were stamped for deletion and never
// archived.
const ReasonDeleted = "deleted"

// FastDeletion is the job that deletes the live trees that are stamped for deletion as their stamps come due, a batch a
// round, in the order of their root's flow_id. A stamp comes from a Delete, a DeleteOnCompletion, an expiration, a
// Retry that retires a subgraph flow, LiveRetention, LargeArchiving when it has published a tree, or a retention of 0.
//
// The job never goes back for a root that it has passed, unless it starts over, as it does on a Resume and when the set
// of replicas that dispatch the shard changes. It passes the trees that are too large for a batch, those that it fails
// on or finds held by another transaction, and those of a peer when two replicas dispatch the shard. A stamp that comes
// due on a flow_id below its position is behind it as well. Pair it with a SweepDeletion, which deletes all of these
// later.
type FastDeletion struct {
	share      share
	batchRoots int
	batchRows  int
	batchBytes int

	// j is the janitor the job is added to; the counter is created on its meter, and records under shardAttr.
	j         *Janitor
	shardAttr attribute.KeyValue
	reaped    metric.Int64Counter

	// after is the position: the flow id of the last root a round was done with. count, ordinal and partitioned are
	// the residue class the position was walked in; a round in another starts over.
	after       int
	count       int
	ordinal     int
	partitioned bool
	// boundary is the position as the last round left it, with its residue class, for sweep deletion, which reads it
	// from its own goroutine; nil before a round and after a reset.
	boundary atomic.Pointer[boundary]
}

// NewFastDeletion returns a fast deletion job that takes every stamped root, in the default batch. Change that before
// adding the job to a janitor.
func NewFastDeletion() *FastDeletion {
	return &FastDeletion{
		share:      share{1, 1},
		batchRoots: defaultBatchRoots,
		batchRows:  defaultBatchRows,
		batchBytes: defaultBatchBytes,
	}
}

// SetShare makes this job number k, counting from 1, of a number of fast deletion jobs on the shard, given as of. The
// jobs of a shard divide its roots between them, so add one for each k from 1 to of. By default a job takes every root,
// as with 1 of 1. The sweep that follows this job takes the same share.
func (f *FastDeletion) SetShare(k, of int) {
	f.share = share{k, of}
}

// SetBatch sets how many due roots a round considers (500 by default, at most database.MaxListIDs), and the most that
// one transaction deletes: about how many rows, flows and steps alike (4,000), and about how many bytes of payload (16
// MiB, where 0 sets no limit). A tree over the rows or the bytes is left to the SweepDeletion that follows this job,
// which deletes it in chunks.
func (f *FastDeletion) SetBatch(roots, rows, bytes int) {
	f.batchRoots, f.batchRows, f.batchBytes = min(roots, database.MaxListIDs), rows, bytes
}

// attach creates the job's counter on j's meter.
func (f *FastDeletion) attach(j *Janitor, _ string) {
	f.j = j
	f.shardAttr = attribute.String("shard", strconv.Itoa(j.shard.Index()))
	var err error
	f.reaped, err = j.diags.Meter().Int64Counter("dwarf_flows_reaped", metric.WithDescription(reapedDescription))
	if err != nil {
		j.diags.Logger().Error("Creating the fast deletion job's instruments", "shard", j.shard.Index(), "error", err)
	}
}

// detach has nothing to release.
func (f *FastDeletion) detach() {}

// idleWait is how long the job waits after a round without progress.
func (f *FastDeletion) idleWait() time.Duration {
	return fastIdle
}

// stampedDueSQL is the condition, on a live flows row, that it is a root stamped for deletion whose stamp is due. Only
// roots carry a stamp, and the surgraph_flow_id=0 guard makes that explicit. A batch rechecks it under the root's lock.
//
// unpark_after_ms>0 is a deletion stamp only with no stop bit set: on a root asked to stop it is when the janitor's
// work on the open root is due, and its tree is not to be deleted until the write that closes it clears the bits. The
// parked=0 is inlined, never bound, so it seeks the stamped index's leading column.
const stampedDueSQL = "unpark_after_ms>0 AND parked=0 AND surgraph_flow_id=0 AND DATE_ADD_MILLIS(updated_at, unpark_after_ms)<=NOW_UTC()"

// round runs one batch.
func (f *FastDeletion) round(ctx context.Context, batch batchFunc) (progress bool) {
	_ = batch(ctx, func(ctx context.Context, h handle) error { // one that did not run made no progress
		progress = f.batch(ctx, h)
		f.boundary.Store(&boundary{dueRoot{flowID: f.after}, f.count, f.ordinal, f.partitioned, f.share})
		return nil
	})
	return progress
}

// position returns where fast deletion stood at the end of its last round - the flow id in after.flowID - and the
// residue class it walked in; ok is false before a round and after a reset.
func (f *FastDeletion) position() (b boundary, ok bool) {
	if p := f.boundary.Load(); p != nil {
		return *p, true
	}
	return boundary{}, false
}

// batch scans, sizes and deletes one batch of stamped trees on h, and reports whether it made progress: deleted a
// tree, or passed one too large for a batch.
func (f *FastDeletion) batch(ctx context.Context, h handle) bool {
	seams := f.j.diags.Seams()
	where, whereArgs := f.restriction()
	found, err := scanStamped(ctx, h, seams, where, whereArgs, max(f.batchRoots, 1))
	candidates := rootIDs(found)
	if err != nil {
		f.logError(ctx, "Janitor: selecting stamped trees", "error", err)
		return false
	}
	if len(candidates) == 0 {
		return false
	}
	batchLimit := capOf(f.batchRows, f.batchBytes)
	cut, first, err := cutTrees(ctx, h, seams, "", candidates, batchLimit, batchLimit.rows+1)
	passed := err == nil && len(cut) == 1 && batchLimit.over(first)
	var removed removal
	if err == nil && !passed {
		removed, err = move(ctx, h, seams, cut, stampedDueSQL, nil, nil)
	}
	if err == nil && removed.unarchived > 0 {
		// Counted before the stop check: a batch that committed as the job was stopped still counts.
		f.reaped.Add(ctx, int64(removed.unarchived),
			metric.WithAttributes(f.shardAttr, attribute.String("reason", ReasonDeleted)))
	}
	if stopped(ctx) {
		return false // stopped: no failure, and the position stays
	}
	f.after = candidates[len(candidates)-1] // a cut that could not be read passes every candidate
	if len(cut) > 0 {
		f.after = cut[len(cut)-1]
	}
	if err != nil {
		f.logError(ctx, "Janitor: removing stamped trees", "error", err)
		return false
	}
	return removed.flows > 0 || passed
}

// restriction is a round's restriction of its scan: the job's share, and this replica's residue class of it, as the
// shard reports it, with every root of the share overdue by the steal grace; and the range after the position. A
// residue class other than the one the position was walked in starts the walk over from the beginning.
func (f *FastDeletion) restriction() (where string, args []any) {
	count, ordinal, partitioned := f.j.shard.Residency()
	if count != f.count || ordinal != f.ordinal || partitioned != f.partitioned {
		f.count, f.ordinal, f.partitioned, f.after = count, ordinal, partitioned, 0
	}
	where, args = stampedResidency(count, ordinal, partitioned, f.share, stealGrace)
	if f.after != 0 {
		where += " AND flow_id>?"
		args = append(args, f.after)
	}
	return where, args
}

// logError logs a failed statement - unless ctx ended, which means the job was stopped on purpose.
func (f *FastDeletion) logError(ctx context.Context, msg string, args ...any) {
	if stopped(ctx) {
		return
	}
	f.j.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointJanitorFailed)
	f.j.diags.Logger().ErrorContext(ctx, msg, append([]any{"shard", f.j.shard.Index()}, args...)...)
}

// reset forgets where the job stood.
func (f *FastDeletion) reset() {
	f.after, f.count, f.ordinal, f.partitioned = 0, 0, 0, false
	f.boundary.Store(nil)
}

// stampedResidency restricts a stamped scan to the job's share s and this replica's residue class, as closedResidency
// does, a root of s overdue by the steal grace past its stamp's due time taken by any class.
func stampedResidency(count, ordinal int, ok bool, s share, steal time.Duration) (clause string, args []any) {
	clause, args = s.sql(count, ordinal, ok)
	if !restricts(count, ordinal, ok) {
		return clause, args
	}
	return clause + " AND (flow_id % ? = ? OR DATE_ADD_MILLIS(updated_at, unpark_after_ms)<=DATE_ADD_MILLIS(NOW_UTC(), ?))",
		append(args, count, ordinal, -steal.Milliseconds())
}

// scanStamped selects up to limit stamped roots due for deletion, restricted by where, in flow_id order.
//
// ORDER BY flow_id is required: LIMIT_OFFSET compiles to OFFSET/FETCH on SQL Server, which rejects it without one. It
// walks idx_dwarf_flows_unpark, keyed on (parked, flow_id) over the stamped roots only: the parked=0 range, in flow_id
// order. Without that index every dialect walks the primary key past every unstamped root ahead of the first stamped
// one - an archive outage's whole held backlog, on every round (PostgreSQL: 1.29 s at 1.2M held roots, 0.35 ms with
// it). MySQL and MariaDB have no partial index, so their index is the full (unpark_after_ms, parked) one and the scan
// is told to use it: it then reads every stamped root and sorts them, bounded by what is stamped rather than by what is
// held; left to itself MariaDB walked the primary key.
func scanStamped(ctx context.Context, q sequel.Executor, seams *seamster.Seamster, where string, whereArgs []any, limit int) (roots []dueRoot, err error) {
	stmt, args := stampedScanSQL(q.DriverName(), where, whereArgs, limit)
	rows, err := q.QueryContext(ctx, stmt, args...)
	if err == nil && seams.IsFault(diagnostics.FaultReapSelectErr) {
		rows.Close()
		err = errors.New("injected fault: " + diagnostics.FaultReapSelectErr)
	}
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer rows.Close()
	for rows.Next() {
		var r dueRoot
		if err := rows.Scan(&r.flowID, &r.updatedAt, &r.createdHour); err != nil {
			return nil, errors.Trace(err)
		}
		roots = append(roots, r)
	}
	return roots, errors.Trace(rows.Err())
}

// stampedScanSQL is scanStamped's statement.
func stampedScanSQL(driver, where string, whereArgs []any, limit int) (string, []any) {
	from := "dwarf_flows"
	if driver == "mysql" || driver == "mariadb" {
		from += " FORCE INDEX (idx_dwarf_flows_unpark)"
	}
	return "SELECT flow_id, updated_at, created_hour FROM " + from + " WHERE " +
			stampedDueSQL + where + " ORDER BY flow_id LIMIT_OFFSET(?, 0)",
		append(slices.Clone(whereArgs), limit)
}
