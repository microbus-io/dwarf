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
	"sync"
	"sync/atomic"
	"time"

	"github.com/microbus-io/dwarf/internal/archiver"
	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/seamster"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// JobFastArchiving is the kind of the engine's fast archiving jobs. The k-th is added under ShareName(JobFastArchiving,
// k).
const JobFastArchiving = "fast_archiving"

// ReasonNoRetention is the reason attribute of dwarf_flows_reaped for closed trees deleted without archiving, because
// the retention is 0.
const ReasonNoRetention = "no_retention"

// The default settings, the engine's.
const (
	defaultGrace      = time.Minute
	defaultBatchRoots = 500
	defaultBatchRows  = 4000
	defaultBatchBytes = 16 << 20
)

// probeInterval is how often, at most, a busy fast archiving job reads the shard's oldest due closed root, for the
// archive lag and the end of a failure episode. An idle one reads it at every round, which its idle wait paces.
const probeInterval = time.Second

// noSeams is consulted where a fault must not fire: a probe's scan, which an armed scan fault meant for a round's
// would otherwise consume.
var noSeams = seamster.New(false)

// FastArchiving is the job that archives closed trees as they come due, a batch a round, in the order in which they
// closed. At a retention of 0 it deletes them instead.
//
// The job never goes back for a root that it has passed, unless it starts over, as it does on a Resume and when the set
// of replicas that dispatch the shard changes. It passes the roots that it fails on or finds held by another
// transaction, and those of a peer when two replicas dispatch the shard, so pair it with a SweepArchiving, which takes
// them later. It also passes the trees that other jobs finish: one whose archive attempt has started, one over the
// staging threshold (SetStaging), whose attempt it starts for LargeArchiving to copy, and at a retention of 0 one too
// large for a batch, which it stamps for the deletion jobs.
//
// While its janitor is active, the job reports dwarf_archive_lag_seconds and dwarf_archive_failing_seconds for its
// share.
type FastArchiving struct {
	archive       *archiver.Archive
	retentionDays int
	share         share
	grace         time.Duration
	batchRoots    int
	batchRows     int
	batchBytes    int
	stageRows     int
	stageBytes    int
	noQuietMargin bool

	// j is the janitor the job is added to; the instruments are created on its meter, and record under shardAttr.
	j         *Janitor
	shardAttr attribute.KeyValue
	archived  metric.Int64Counter
	reaped    metric.Int64Counter
	gauges    metric.Registration

	// after is the position: the last root a round was done with. count, ordinal and partitioned are the residue
	// class the position was walked in; a round in another starts over from the beginning, since the roots of a
	// replica that left, which were not this one's, are behind it. probedAt is when the last probe ran.
	after       dueRoot
	count       int
	ordinal     int
	partitioned bool
	probedAt    time.Time

	mu sync.Mutex
	// boundary is the position as the last round left it, with the residue class it was taken in, for sweep archiving,
	// which reads it from its own goroutine; nil before a round and after a reset.
	boundary atomic.Pointer[boundary]
	// lagSince is when the shard's oldest due closed root at the last probe passed the grace, on this process's clock,
	// zero for none; lagOK is false before the first probe.
	lagSince time.Time
	lagOK    bool
	// failSince is when archiving began failing, zero while it is not; failLast is when it last failed.
	failSince, failLast time.Time
}

// NewFastArchiving returns a fast archiving job into archive, which keeps retentionDays of days. At 0 or less, closed
// trees are deleted without archiving. If archive is nil and the retention is positive, the job does nothing and closed
// trees stay live.
//
// By default the job takes every root, a minute after its close, in the default batch, and stages no tree. Change that
// before adding the job to a janitor.
func NewFastArchiving(archive *archiver.Archive, retentionDays int) *FastArchiving {
	return &FastArchiving{
		archive:       archive,
		retentionDays: retentionDays,
		share:         share{1, 1},
		grace:         defaultGrace,
		batchRoots:    defaultBatchRoots,
		batchRows:     defaultBatchRows,
		batchBytes:    defaultBatchBytes,
	}
}

// SetShare makes this job number k, counting from 1, of a number of fast archiving jobs on the shard, given as of. The
// jobs of a shard divide its roots between them, so add one for each k from 1 to of. By default a job takes every root,
// as with 1 of 1. The sweep that follows this job takes the same share.
func (f *FastArchiving) SetShare(k, of int) {
	f.share = share{k, of}
}

// SetGrace sets the archive grace: how long after its close a tree is due to be archived, or deleted at a retention of
// 0. The default is a minute.
func (f *FastArchiving) SetGrace(d time.Duration) {
	f.grace = d
}

// SetBatch sets how many due roots a round considers (500 by default, at most database.MaxListIDs), and the most that
// one transaction moves: about how many rows, flows and steps alike (4,000), and about how many bytes of payload (16
// MiB, where 0 sets no limit). A tree over the rows or the bytes is moved whole, in a transaction of its own, unless it
// is staged (SetStaging) or the retention is 0.
func (f *FastArchiving) SetBatch(roots, rows, bytes int) {
	f.batchRoots, f.batchRows, f.batchBytes = min(roots, database.MaxListIDs), rows, bytes
}

// SetStaging sets the size above which a tree is archived in stages by LargeArchiving, rather than moved in one
// transaction: in rows, flows and steps alike, or in bytes of payload, whichever it passes first. With 0 rows, the
// default, no tree is staged, whatever bytes says. With 0 bytes, only the rows count. Set it only on a shard that also
// has LargeArchiving jobs. It has no effect at a retention of 0.
func (f *FastArchiving) SetStaging(rows, bytes int) {
	f.stageRows, f.stageBytes = rows, bytes
}

// SetQuietMargin sets whether archiving pauses shortly before the archive's day ends, so that a move rarely runs past
// midnight. It is on by default. The margin is a minute, an eighth of a day that is shorter than 8 minutes, and nothing
// for a day under 16 seconds. Turning it off is for tests.
func (f *FastArchiving) SetQuietMargin(on bool) {
	f.noQuietMargin = !on
}

// attach creates the job's instruments on j's meter, and registers its gauges.
func (f *FastArchiving) attach(j *Janitor, name string) {
	f.j = j
	f.shardAttr = attribute.String("shard", strconv.Itoa(j.shard.Index()))
	meter := j.diags.Meter()
	errs := make([]error, 5)
	f.archived, errs[0] = meter.Int64Counter("dwarf_flows_archived", metric.WithDescription(archivedDescription))
	f.reaped, errs[1] = meter.Int64Counter("dwarf_flows_reaped", metric.WithDescription(reapedDescription))
	lag, err := meter.Float64ObservableGauge("dwarf_archive_lag_seconds", metric.WithUnit("s"),
		metric.WithDescription("Per shard and fast archiving job: how long archiving is behind - how long past the archive grace the oldest closed root of the job's share not yet archived has waited, every replica's and one being archived in stages included - read about once a second while this replica dispatches the shard, and aging between readings. A shard's jobs share out its roots: aggregate with max."))
	errs[2] = err
	failing, err := meter.Float64ObservableGauge("dwarf_archive_failing_seconds", metric.WithUnit("s"),
		metric.WithDescription(failingDescription))
	errs[3] = err
	jobShard := metric.WithAttributes(f.shardAttr, attribute.String("job", name))
	f.gauges, errs[4] = meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		if !j.isActive() {
			return nil
		}
		if l, ok := f.lagReading(); ok {
			o.ObserveFloat64(lag, l.Seconds(), jobShard)
		}
		o.ObserveFloat64(failing, f.failingFor(time.Now()).Seconds(), jobShard)
		return nil
	}, lag, failing)
	if err := errors.Join(errs...); err != nil {
		j.diags.Logger().Error("Creating the fast archiving job's instruments", "shard", j.shard.Index(), "error", err)
	}
}

// detach unregisters the job's gauges.
func (f *FastArchiving) detach() {
	if f.gauges != nil {
		_ = f.gauges.Unregister()
		f.gauges = nil
	}
}

// idleWait is how long the job waits after a round without progress.
func (f *FastArchiving) idleWait() time.Duration {
	return fastIdle
}

// round runs one batch.
func (f *FastArchiving) round(ctx context.Context, batch batchFunc) (progress bool) {
	if f.retentionDays > 0 && f.archive == nil {
		return false // closed roots stay live: there is nowhere to archive them
	}
	_ = batch(ctx, func(ctx context.Context, h handle) error { // one that did not run made no progress
		progress = f.batch(ctx, h)
		f.boundary.Store(&boundary{f.after, f.count, f.ordinal, f.partitioned, f.share})
		return nil
	})
	return progress
}

// batch scans, sizes and removes one batch of closed trees on h, and reports whether it made progress: removed a tree,
// or passed roots that are not this job's.
func (f *FastArchiving) batch(ctx context.Context, h handle) bool {
	seams := f.j.diags.Seams()
	archiving := f.retentionDays > 0
	var d *filingDay
	refreshed := true
	if archiving {
		d = &filingDay{}
		if err := refreshDay(ctx, f.archive, f.noQuietMargin, d); err != nil {
			f.failed(ctx, "reading today's archive day", err)
			refreshed = false
			if d.archive == nil {
				return false
			}
		}
	}
	// A failure episode ends only in a round that could archive: one whose day was read and is open. A closed day
	// fails every round, so ending its episode in between would report it as starting anew each time.
	canEnd := refreshed && (d == nil || d.startable())
	where, whereArgs := f.restriction(h.DriverName())
	probed := false
	if time.Since(f.probedAt) >= probeInterval {
		f.probe(ctx, h, canEnd)
		probed = true
	}
	candidates, _, err := scanClosed(ctx, h, seams, f.grace, where, whereArgs, max(f.batchRoots, 1))
	if err != nil {
		f.logError(ctx, "Janitor: selecting closed trees", "error", err)
		if archiving {
			f.failed(ctx, "selecting closed trees", err)
		}
		return false
	}
	if len(candidates) == 0 {
		if !probed {
			f.probe(ctx, h, canEnd)
		}
		return false
	}
	if d != nil && !d.startable() {
		return false
	}

	start := time.Now()
	cut, via, err := cutClosed(ctx, h, seams, candidates, archiving, f.batchRows, f.batchBytes, f.stageRows, f.stageBytes)
	last := len(candidates) - 1 // a cut that could not be read passes every candidate
	if len(cut) > 0 {
		last = slices.IndexFunc(candidates, func(c dueRoot) bool { return c.flowID == cut[len(cut)-1] })
	}
	var removed removal
	if err == nil {
		removed, _, err = removeClosed(ctx, h, seams, cut, via, f.grace, d)
	}
	// Counted before the stop check: a batch that committed as the job was stopped still counts.
	switch {
	case err != nil:
	case archiving && removed.flows > 0:
		f.archived.Add(ctx, int64(removed.flows), metric.WithAttributes(f.shardAttr))
	case !archiving && removed.unarchived > 0:
		f.reaped.Add(ctx, int64(removed.unarchived),
			metric.WithAttributes(f.shardAttr, attribute.String("reason", ReasonNoRetention)))
	}
	if stopped(ctx) {
		return false // stopped: no failure, and the position stays
	}
	f.after = candidates[last]
	switch {
	case err != nil && archiving:
		f.failed(ctx, "archiving closed trees", err)
		return false
	case err != nil:
		f.logError(ctx, "Janitor: removing closed trees", "error", err)
		return false
	case archiving && removed.flows > 0:
		f.clearUnlessFailedSince(start)
	}
	return removed.flows > 0 || via != routeMove
}

// probe reads the oldest due closed root of the job's share - every replica's, behind the position or ahead of it, with
// an archive attempt or without - for the archive lag. During a failure episode, and when canEnd, it also reads the
// oldest without an attempt, and ends the episode once there is none, or that one came due more than endMargin after
// the last failure: everything of its share due then has left the live tables. A tree being archived in stages is not
// a failure, so it does not hold an episode open. Ages are compared on the database's clock and the failure's on this
// process's, so neither clock's offset matters. The share is the one of the residue class the round's restriction read.
func (f *FastArchiving) probe(ctx context.Context, h handle, canEnd bool) {
	f.probedAt = time.Now()
	inShare, shareArgs := f.share.sql(f.count, f.ordinal, f.partitioned)
	due, oldest, err := scanClosed(ctx, h, noSeams, f.grace, inShare, shareArgs, 1)
	if err != nil {
		f.logError(ctx, "Janitor: reading the oldest closed root", "error", err)
		return
	}
	f.mu.Lock()
	f.lagSince, f.lagOK = time.Time{}, true
	if len(due) > 0 {
		f.lagSince = f.probedAt.Add(-max(oldest-f.grace, 0))
	}
	failLast := f.failLast
	f.mu.Unlock()
	if failLast.IsZero() || !canEnd || f.retentionDays <= 0 {
		return
	}
	none, noneArg := NoAttemptSQL(h.DriverName())
	unattempted, oldestUnattempted, err := scanClosed(ctx, h, noSeams, f.grace, inShare+" AND archive_attempt_at<="+none,
		append(slices.Clone(shareArgs), noneArg), 1)
	if err != nil {
		f.logError(ctx, "Janitor: reading the oldest closed root", "error", err)
		return
	}
	// A root due at the last failure had waited the grace by then, and has waited since.
	if len(unattempted) == 0 || oldestUnattempted+endMargin < time.Since(failLast)+f.grace {
		f.clearUnlessFailedSince(failLast.Add(time.Nanosecond))
	}
}

// endMargin is how long after the last failure the oldest unattempted root must have come due for a probe to end the
// episode. The two sides are read at different instants - the root's age on the database's clock, in milliseconds, when
// the probe's statement runs; the time since the failure on this process's after it returns - so with no margin a root
// that failed just after it came due can read as having come due after its own failure, and the episode ends while it
// is still live. A root due within the margin is the job's to archive next, and that move ends the episode.
const endMargin = time.Second

// restriction is a round's restriction of its scan: the job's share, and this replica's residue class of it, as the
// shard reports it, with every root of the share overdue by the steal grace; and the range after the position. A
// residue class other than the one the position was walked in starts the walk over from the beginning.
func (f *FastArchiving) restriction(driver string) (where string, args []any) {
	count, ordinal, partitioned := f.j.shard.Residency()
	if count != f.count || ordinal != f.ordinal || partitioned != f.partitioned {
		f.count, f.ordinal, f.partitioned, f.after = count, ordinal, partitioned, dueRoot{}
	}
	where, args = closedResidency(count, ordinal, partitioned, f.share, f.grace, stealGrace)
	if f.after.flowID != 0 {
		// After the position in close order, by an explicit timestamp seek rather than an OR across its leading column.
		ts, arg := database.SQLTime(driver, f.after.updatedAt)
		where += " AND updated_at>=" + ts + " AND NOT (updated_at=" + ts + " AND flow_id<=?)"
		args = append(args, arg, arg, f.after.flowID)
	}
	return where, args
}

// failed records an archive failure, unless ctx ended: a stop is no failure. Only the first failure of an episode is
// logged.
func (f *FastArchiving) failed(ctx context.Context, what string, err error) {
	if stopped(ctx) {
		return
	}
	f.j.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointJanitorFailed)
	now := time.Now()
	f.mu.Lock()
	first := f.failSince.IsZero()
	if first {
		f.failSince = now
	}
	f.failLast = now
	f.mu.Unlock()
	if first {
		f.j.diags.Logger().ErrorContext(ctx, "Janitor: "+what+" failed; retained trees stay in the live tables",
			"shard", f.j.shard.Index(), "error", err)
	}
}

// clearUnlessFailedSince ends the failure episode, unless a failure was recorded at or after start: the work that
// began at start - a move that archived something, or a probe that found nothing due at the last failure - failed
// nothing.
func (f *FastArchiving) clearUnlessFailedSince(start time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.failSince.IsZero() && f.failLast.Before(start) {
		f.failSince, f.failLast = time.Time{}, time.Time{}
	}
}

// logError logs a failed statement - unless ctx ended, which means the job was stopped on purpose.
func (f *FastArchiving) logError(ctx context.Context, msg string, args ...any) {
	if stopped(ctx) {
		return
	}
	f.j.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointJanitorFailed)
	f.j.diags.Logger().ErrorContext(ctx, msg, append([]any{"shard", f.j.shard.Index()}, args...)...)
}

// reset forgets where the job stood, and what it observed: the janitor resumes as one that knows nothing.
func (f *FastArchiving) reset() {
	f.after, f.count, f.ordinal, f.partitioned, f.probedAt = dueRoot{}, 0, 0, false, time.Time{}
	f.boundary.Store(nil)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lagSince, f.lagOK = time.Time{}, false
	f.failSince, f.failLast = time.Time{}, time.Time{}
}

// boundary is where a fast job stood at the end of a round - its position, the last root it was done with - and the
// residue class and share its scan was restricted to. The roots of its share at or behind it are its sweep's: in close
// order for fast archiving, in flow_id order (after.flowID alone) for fast deletion. A fast job's share is fixed.
type boundary struct {
	after          dueRoot
	count, ordinal int
	partitioned    bool
	share          share
}

// sameClass reports whether b was taken in the residue class of o.
func (b boundary) sameClass(o boundary) bool {
	return b.count == o.count && b.ordinal == o.ordinal && b.partitioned == o.partitioned
}

// position returns where fast archiving stood at the end of its last round; ok is false before a round and after a
// reset.
func (f *FastArchiving) position() (b boundary, ok bool) {
	if p := f.boundary.Load(); p != nil {
		return *p, true
	}
	return boundary{}, false
}

// lagReading returns the lag now - how long archiving is behind - and false before the first probe. It goes on aging
// after the probe that found the oldest due root, so the reading says how long that root has waited, not how long it
// had when last looked at; 0 when the last probe found none due.
func (f *FastArchiving) lagReading() (time.Duration, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.lagOK || f.lagSince.IsZero() {
		return 0, f.lagOK
	}
	return max(time.Since(f.lagSince), 0), true
}

// failingFor returns how long archiving has been failing at now, or 0.
func (f *FastArchiving) failingFor(now time.Time) time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failSince.IsZero() {
		return 0
	}
	return max(now.Sub(f.failSince), 0)
}
