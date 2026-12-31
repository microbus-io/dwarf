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
	"time"

	"github.com/microbus-io/dwarf/internal/archiver"
	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/errors"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// JobSweepArchiving is the kind of the engine's sweep archiving jobs. The one that follows the fast archiving job
// ShareName(JobFastArchiving, k) is added under ShareName(JobSweepArchiving, k).
const JobSweepArchiving = "sweep_archiving"

// SweepArchiving is the job that archives the closed trees that a FastArchiving job left behind: one that it failed on
// or found held by another transaction, one whose close committed late, or one that a slow peer should have taken.
//
// Each sweep takes the trees of the fast job's share that closed no later than where the fast job stood as the sweep
// began, and that are overdue (SetOverdue). It treats them as the fast job does: it moves them, starts the archive
// attempt of a tree over the staging threshold, and at a retention of 0 deletes them, or stamps for deletion one that
// is too large for a batch. A tree whose attempt has started is left to LargeArchiving. When a batch fails, its trees
// are tried again one at a time. A tree that fails alone is passed, and the next sweep tries it again. Only the first 8
// such trees of a sweep are logged.
//
// While its janitor is active, the job reports dwarf_archive_failing_seconds, and the number of trees that failed alone
// as dwarf_archive_held_roots.
type SweepArchiving struct {
	fast          *FastArchiving
	archive       *archiver.Archive
	retentionDays int
	grace         time.Duration
	overdue       time.Duration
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

	// w is the sweeps' account; end is fast archiving's boundary when the sweep under way began - its position and
	// residue class - and after the sweep's own position.
	w     sweep
	end   boundary
	after dueRoot

	mu sync.Mutex
	// failSince is when the job began failing to archive, zero while it is not; sweepFailed is whether the current
	// sweep failed: a sweep that completes without failing ends the episode.
	failSince   time.Time
	sweepFailed bool
}

// NewSweepArchiving returns a sweep archiving job that follows fast, a job on the same janitor, into archive, which
// keeps retentionDays of days. At 0 or less, closed trees are deleted without archiving. If archive is nil and the
// retention is positive, the job does nothing.
//
// The sweep takes only its share from fast. Give it the same archive, retention, grace, batch and staging, before
// adding it to a janitor. By default it has the defaults of NewFastArchiving, and a window of DefaultSweepOverdue. A
// sweep takes nothing until fast has run a round, nor once fast is removed: if you replace fast, add a new sweep that
// follows the new job.
func NewSweepArchiving(fast *FastArchiving, archive *archiver.Archive, retentionDays int) *SweepArchiving {
	return &SweepArchiving{
		fast:          fast,
		archive:       archive,
		retentionDays: retentionDays,
		grace:         defaultGrace,
		overdue:       DefaultSweepOverdue,
		batchRoots:    defaultBatchRoots,
		batchRows:     defaultBatchRows,
		batchBytes:    defaultBatchBytes,
		w:             sweep{size: 1},
	}
}

// SetGrace sets the archive grace: how long after its close a tree is due to be archived, or deleted at a retention of
// 0. The default is a minute.
func (s *SweepArchiving) SetGrace(d time.Duration) {
	s.grace = d
}

// SetOverdue sets how long past the archive grace a tree waits before the sweep takes it. The default is
// DefaultSweepOverdue.
func (s *SweepArchiving) SetOverdue(d time.Duration) {
	s.overdue = d
}

// SetBatch sets the most that one transaction moves: how many trees (500 by default, at most database.MaxListIDs),
// about how many rows, flows and steps alike (4,000), and about how many bytes of payload (16 MiB, where 0 sets no
// limit). A tree over the rows or the bytes is moved whole, in a transaction of its own, unless it is staged
// (SetStaging) or the retention is 0.
func (s *SweepArchiving) SetBatch(roots, rows, bytes int) {
	s.batchRoots, s.batchRows, s.batchBytes = min(roots, database.MaxListIDs), rows, bytes
}

// SetStaging sets the size above which a tree is archived in stages by LargeArchiving, rather than moved in one
// transaction: in rows, flows and steps alike, or in bytes of payload, whichever it passes first. With 0 rows, the
// default, no tree is staged, whatever bytes says. With 0 bytes, only the rows count. Set it only on a shard that also
// has LargeArchiving jobs. It has no effect at a retention of 0.
func (s *SweepArchiving) SetStaging(rows, bytes int) {
	s.stageRows, s.stageBytes = rows, bytes
}

// SetQuietMargin sets whether archiving pauses shortly before the archive's day ends, so that a move rarely runs past
// midnight. It is on by default. The margin is a minute, an eighth of a day that is shorter than 8 minutes, and nothing
// for a day under 16 seconds. Turning it off is for tests.
func (s *SweepArchiving) SetQuietMargin(on bool) {
	s.noQuietMargin = !on
}

// attach creates the job's instruments on j's meter, and registers its gauges.
func (s *SweepArchiving) attach(j *Janitor, name string) {
	s.j = j
	s.shardAttr = attribute.String("shard", strconv.Itoa(j.shard.Index()))
	meter := j.diags.Meter()
	errs := make([]error, 5)
	s.archived, errs[0] = meter.Int64Counter("dwarf_flows_archived", metric.WithDescription(archivedDescription))
	s.reaped, errs[1] = meter.Int64Counter("dwarf_flows_reaped", metric.WithDescription(reapedDescription))
	gauges, err := newSweepGauge(meter)
	errs[2] = err
	failing, err := meter.Float64ObservableGauge("dwarf_archive_failing_seconds", metric.WithUnit("s"),
		metric.WithDescription(failingDescription))
	errs[3] = err
	kind := metric.WithAttributes(s.shardAttr, attribute.String("kind", kindClosed), attribute.String("job", name))
	jobShard := metric.WithAttributes(s.shardAttr, attribute.String("job", name))
	s.gauges, errs[4] = meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		if !j.isActive() {
			return nil
		}
		now := time.Now()
		gauges.observe(o, &s.w, kind)
		o.ObserveFloat64(failing, s.failingFor(now).Seconds(), jobShard)
		return nil
	}, gauges.held, failing)
	if err := errors.Join(errs...); err != nil {
		j.diags.Logger().Error("Creating the sweep archiving job's instruments", "shard", j.shard.Index(), "error", err)
	}
}

// detach unregisters the job's gauges.
func (s *SweepArchiving) detach() {
	if s.gauges != nil {
		_ = s.gauges.Unregister()
		s.gauges = nil
	}
}

// idleWait is how long the job waits after a round without progress.
func (s *SweepArchiving) idleWait() time.Duration {
	return repairIdle
}

// reset forgets where the job stood and what it observed: a replica that sweeps the shard again saw nothing of what
// happened meanwhile.
func (s *SweepArchiving) reset() {
	s.w.forget()
	s.end, s.after = boundary{}, dueRoot{}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failSince, s.sweepFailed = time.Time{}, false
}

// failingFor is how long the job has been failing to archive at now, 0 while it is not.
func (s *SweepArchiving) failingFor(now time.Time) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failSince.IsZero() {
		return 0
	}
	return max(now.Sub(s.failSince), 0)
}

// round runs the sweep's batches (sweepRound).
func (s *SweepArchiving) round(ctx context.Context, batch batchFunc) bool {
	if s.retentionDays > 0 && s.archive == nil {
		return false // closed roots stay live: there is nowhere to archive them
	}
	return sweepRound(ctx, batch, s.batch)
}

// batch takes one batch of the sweep on h, beginning a sweep when none is under way.
func (s *SweepArchiving) batch(ctx context.Context, h handle) outcome {
	end, ok := s.fast.position()
	if !ok {
		return idle // fast archiving has not run a round: there is no boundary yet
	}
	if s.w.sweeping && !end.sameClass(s.end) {
		s.w.drop() // fast archiving started over in another residue class, and so does the sweep; it ends no episode
	}
	if !s.w.sweeping {
		s.w.begin()
		s.end, s.after = end, dueRoot{}
	}
	seams := s.j.diags.Seams()
	archiving := s.retentionDays > 0
	var d *filingDay
	refreshed := true
	if archiving {
		d = &filingDay{}
		if err := refreshDay(ctx, s.archive, s.noQuietMargin, d); err != nil {
			s.failure(ctx, "reading today's archive day", err)
			refreshed = false
			if d.archive == nil {
				return idle
			}
		}
	}
	// A sweep completes when nothing is left behind its end: at once when fast archiving has passed nothing. One that
	// failed nothing ends a failure episode - but only where it could archive: a closed day fails every round, and
	// ending its episode in between would report it as starting anew each time.
	complete := func() outcome {
		s.w.complete()
		s.mu.Lock()
		defer s.mu.Unlock()
		if !s.sweepFailed && refreshed && (d == nil || d.startable()) {
			s.failSince = time.Time{}
		}
		s.sweepFailed = false
		return idle
	}
	if s.end.after.flowID == 0 {
		return complete()
	}
	where, args := s.restriction(h.DriverName(), archiving)
	candidates, _, err := scanClosed(ctx, h, seams, s.grace+s.overdue, where, args, s.w.limit(s.batchRoots))
	if err != nil {
		s.logError(ctx, "Janitor: selecting closed trees to sweep", "error", err)
		if archiving {
			s.failure(ctx, "selecting closed trees to sweep", err)
		}
		return idle
	}
	if len(candidates) == 0 {
		return complete()
	}
	if d != nil && !d.startable() {
		return idle
	}

	cut, via, err := cutClosed(ctx, h, seams, candidates, archiving, s.batchRows, s.batchBytes, s.stageRows, s.stageBytes)
	last := len(candidates) - 1 // a cut that could not be read passes every candidate
	if len(cut) > 0 {
		last = slices.IndexFunc(candidates, func(c dueRoot) bool { return c.flowID == cut[len(cut)-1] })
	}
	var removed removal
	did := false // a tree moved, deleted, stamped or given its attempt
	if err == nil {
		removed, did, err = removeClosed(ctx, h, seams, cut, via, s.grace, d)
	}
	// Counted before the stop check: a batch that committed as the job was stopped still counts.
	switch {
	case err != nil:
	case archiving && removed.flows > 0:
		s.archived.Add(ctx, int64(removed.flows), metric.WithAttributes(s.shardAttr))
	case !archiving && removed.unarchived > 0:
		s.reaped.Add(ctx, int64(removed.unarchived),
			metric.WithAttributes(s.shardAttr, attribute.String("reason", ReasonNoRetention)))
	}
	if stopped(ctx) {
		return idle // stopped: no failure, and the position stays
	}
	if err != nil {
		if archiving {
			s.failure(ctx, "sweeping closed trees", err)
		}
		if len(cut) != 1 && len(candidates) > 1 {
			s.w.size = 1 // taken again a root at a time, from the same position
			return faltered
		}
		// A root that fails alone is held: counted, logged and passed.
		s.w.hold(ctx, s.j, candidates[last], err)
		s.after = candidates[last]
		return faltered
	}
	s.after = candidates[last]
	s.w.grow(s.batchRoots)
	if !did {
		return passed
	}
	return moved
}

// restriction is a sweep batch's restriction of its scan: the share and residue class of its end, with every root of
// the share overdue by the steal grace past the sweep's window; the range after the sweep's position; the range at or
// behind its end; and, when archiving, no root with an archive attempt - large-tree archiving's, which every sweep would
// otherwise pass again, a batch at a time, for as long as its copy runs.
func (s *SweepArchiving) restriction(driver string, archiving bool) (where string, args []any) {
	where, args = closedResidency(s.end.count, s.end.ordinal, s.end.partitioned, s.end.share, s.grace+s.overdue, stealGrace)
	if archiving {
		none, noneArg := NoAttemptSQL(driver)
		where += " AND archive_attempt_at<=" + none
		args = append(args, noneArg)
	}
	if s.after.flowID != 0 {
		ts, arg := database.SQLTime(driver, s.after.updatedAt)
		where += " AND updated_at>=" + ts + " AND NOT (updated_at=" + ts + " AND flow_id<=?)"
		args = append(args, arg, arg, s.after.flowID)
	}
	ts, arg := database.SQLTime(driver, s.end.after.updatedAt)
	where += " AND updated_at<=" + ts + " AND NOT (updated_at=" + ts + " AND flow_id>?)"
	args = append(args, arg, arg, s.end.after.flowID)
	return where, args
}

// failure records an archive failure, unless ctx ended: a stop is no failure. Only the first failure of an episode is
// logged.
func (s *SweepArchiving) failure(ctx context.Context, what string, err error) {
	if stopped(ctx) {
		return
	}
	s.j.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointJanitorFailed)
	s.mu.Lock()
	first := s.failSince.IsZero()
	if first {
		s.failSince = time.Now()
	}
	s.sweepFailed = true
	s.mu.Unlock()
	if first {
		s.j.diags.Logger().ErrorContext(ctx, "Janitor: "+what+" failed; retained trees stay in the live tables",
			"shard", s.j.shard.Index(), "error", err)
	}
}

// logError logs a failed statement - unless ctx ended, which means the job was stopped on purpose.
func (s *SweepArchiving) logError(ctx context.Context, msg string, args ...any) {
	if stopped(ctx) {
		return
	}
	s.j.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointJanitorFailed)
	s.j.diags.Logger().ErrorContext(ctx, msg, append([]any{"shard", s.j.shard.Index()}, args...)...)
}
