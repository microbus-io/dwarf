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
	"maps"
	"slices"
	"time"

	"github.com/microbus-io/dwarf/internal/archiver"
	"github.com/microbus-io/dwarf/internal/janitor"
)

// startJanitors starts every shard's janitor for the run, on ctx: active on a shard this replica dispatches, paused on
// the others. applyRole resumes and pauses them as the roles change; each job reads its residue class from its shard,
// where the shard's Sonar publishes it.
func (e *Engine) startJanitors(ctx context.Context) {
	for shard, a := range e.allActors() {
		a.janitor.Start(ctx)
		if e.dispatchesOn(shard) {
			a.janitor.Resume()
		}
	}
}

// janitorSettings are what the engine builds a janitor's jobs with, taken from its fields.
type janitorSettings struct {
	grace, overdue, backstop          time.Duration
	batchRoots, batchRows, batchBytes int
	stageRows, stageBytes             int
	noQuietMargin                     bool
	expiration                        time.Duration
}

// janitorSettingsNow returns the settings the engine's fields give.
func (e *Engine) janitorSettingsNow() janitorSettings {
	return janitorSettings{
		grace: e.archiveGrace, overdue: e.sweepOverdue, backstop: e.stopBackstop,
		batchRoots: e.reapBatch, batchRows: e.reapBatchRows, batchBytes: e.reapBatchBytes,
		stageRows: e.reapStageRows, stageBytes: e.reapStageBytes,
		noQuietMargin: e.noReapQuiet,
		expiration:    e.flowExpiration,
	}
}

// The fast jobs of each kind a shard's janitor runs, each taking its share of the shard's roots with a sweep of its
// own behind it, and its large-tree archiving jobs, each copying the started archives of its share (fastJobs). A shard
// has at most two dispatchers, so the jobs, not the replicas, are what sustain its archiving, and one replica alone
// must keep up.
const (
	fastArchivingJobs  = 2
	largeArchivingJobs = 2
	fastDeletionJobs   = 2
)

// fastJobs is how many jobs of a kind whose number is n a shard's janitor runs on a database of driver: n, and one on
// SQLite, whose single writer a second job would only queue behind.
func fastJobs(n int, driver string) int {
	if driver == "sqlite" {
		return 1
	}
	return n
}

// addJanitorJobs adds a shard's janitor its jobs - archive retention; the fast archiving jobs, each with sweep
// archiving behind it, and large-tree archiving into the shard's archive; the fast deletion jobs, each with sweep
// deletion behind it; live retention; the archive deletion sweep; the stops job, the work on the roots asked to stop;
// the wake job, which unparks the sleepers parked for a long wait; the early-resumes job, which deletes the answers no
// interrupt took; expiration, when the flow expiration is on - built
// with s, replacing the ones it has, which start over. Archive retention comes first: a drain runs the jobs in that
// order, and fast archiving archives only into days archive retention has made.
func (e *Engine) addJanitorJobs(j *janitor.Janitor, shard int, archive *archiver.Archive, s janitorSettings) {
	var driver string
	if sh, err := e.db.Shard(shard); err == nil {
		driver = sh.DB().DriverName()
	}
	j.AddJob(janitor.JobArchiveRetention, janitor.NewArchiveRetention(archive, e.retentionDays))
	stageRows := s.stageRows
	if (driver == "mssql" || driver == "mysql" || driver == "mariadb") && stageRows > s.batchRows {
		// A tree larger than a batch, moved in one transaction, can lock a whole live table, which every dispatch then
		// waits for: on SQL Server its statements take more row locks than SQL Server keeps before escalating; on MySQL
		// and MariaDB, when the tree is a large share of the table, they scan all of it at REPEATABLE READ and lock
		// every row and gap. Staged, every statement stays within a batch and reads by bounded lists.
		stageRows = s.batchRows
	}
	of := fastJobs(fastArchivingJobs, driver)
	for k := 1; k <= of; k++ {
		fa := janitor.NewFastArchiving(archive, e.retentionDays)
		fa.SetShare(k, of)
		fa.SetGrace(s.grace)
		fa.SetBatch(s.batchRoots, s.batchRows, s.batchBytes)
		fa.SetStaging(stageRows, s.stageBytes)
		fa.SetQuietMargin(!s.noQuietMargin)
		j.AddJob(janitor.ShareName(janitor.JobFastArchiving, k), fa)
		sa := janitor.NewSweepArchiving(fa, archive, e.retentionDays)
		sa.SetGrace(s.grace)
		sa.SetOverdue(s.overdue)
		sa.SetBatch(s.batchRoots, s.batchRows, s.batchBytes)
		sa.SetStaging(stageRows, s.stageBytes)
		sa.SetQuietMargin(!s.noQuietMargin)
		j.AddJob(janitor.ShareName(janitor.JobSweepArchiving, k), sa)
	}
	of = fastJobs(largeArchivingJobs, driver)
	for k := 1; k <= of; k++ {
		la := janitor.NewLargeArchiving(archive, e.retentionDays)
		la.SetShare(k, of)
		la.SetBatch(s.batchRows, s.batchBytes)
		la.SetQuietMargin(!s.noQuietMargin)
		j.AddJob(janitor.ShareName(janitor.JobLargeArchiving, k), la)
	}
	of = fastJobs(fastDeletionJobs, driver)
	for k := 1; k <= of; k++ {
		fd := janitor.NewFastDeletion()
		fd.SetShare(k, of)
		fd.SetBatch(s.batchRoots, s.batchRows, s.batchBytes)
		j.AddJob(janitor.ShareName(janitor.JobFastDeletion, k), fd)
		sd := janitor.NewSweepDeletion(fd)
		sd.SetOverdue(s.overdue)
		sd.SetBatch(s.batchRoots, s.batchRows, s.batchBytes)
		j.AddJob(janitor.ShareName(janitor.JobSweepDeletion, k), sd)
	}
	lr := janitor.NewLiveRetention(archive, e.retentionDays)
	lr.SetGrace(s.grace)
	lr.SetBatch(s.batchRoots)
	j.AddJob(janitor.JobLiveRetention, lr)
	dm := janitor.NewDeleteMarked(archive, e.retentionDays)
	dm.SetBatch(s.batchRoots, s.batchRows, s.batchBytes)
	j.AddJob(janitor.JobArchiveDeletionSweep, dm)
	j.AddJob(janitor.JobStops, janitor.NewStops(e.stopPass(shard), s.backstop, s.batchRows))
	j.AddJob(janitor.JobWake, janitor.NewWake(e.wakePass(shard, parkLead), parkLead, s.batchRows))
	j.AddJob(janitor.JobEarlyResumes, janitor.NewEarlyResumes())
	if s.expiration <= 0 {
		j.RemoveJob(janitor.JobExpiration)
		return
	}
	j.AddJob(janitor.JobExpiration, janitor.NewExpiration(s.expiration, func(ctx context.Context, after int) (int, bool) {
		return e.expirePass(ctx, shard, after)
	}))
}

// stopJanitors stops every shard's janitor and returns once they all have. A stopped janitor releases what its jobs
// registered, its gauges among them, whether or not it was started.
func (e *Engine) stopJanitors() {
	for _, a := range e.allActors() {
		a.janitor.Stop()
	}
}

// janitorOn is the janitor of shard, or nil when it has none.
func (e *Engine) janitorOn(shard int) *janitor.Janitor {
	if a := e.actorsOn(shard); a != nil {
		return a.janitor
	}
	return nil
}

// drainJanitors runs every active janitor's jobs until they make no progress (janitor.Drain), shard by shard: what a
// test drives to have the jobs do what is due.
func (e *Engine) drainJanitors(ctx context.Context) {
	e.drainEach(func(j *janitor.Janitor) { j.Drain(ctx) })
}

// drainJanitorKinds is drainJanitors over the jobs of kinds alone (janitor.DrainKinds), for a test that pins what those
// jobs do with no other job running. No kinds does nothing, the rebuild included: a rebuild starts every job over.
func (e *Engine) drainJanitorKinds(ctx context.Context, kinds ...string) {
	if len(kinds) == 0 {
		return
	}
	e.drainEach(func(j *janitor.Janitor) { j.DrainKinds(ctx, kinds...) })
}

// drainEach runs drain on every shard's janitor in shard order, its jobs rebuilt first when the engine's settings
// differ from the ones they were built with: a test changes the engine's fields on a running engine, and a drain is
// where the jobs take them up.
func (e *Engine) drainEach(drain func(j *janitor.Janitor)) {
	e.janitorMu.Lock()
	built := e.janitorJobsBuilt
	e.janitorMu.Unlock()
	actors := e.allActors()
	want := e.janitorSettingsNow()
	for _, shard := range slices.Sorted(maps.Keys(actors)) {
		a := actors[shard]
		if want != built {
			e.addJanitorJobs(a.janitor, shard, a.archive, want)
		}
		drain(a.janitor)
	}
	e.janitorMu.Lock()
	e.janitorJobsBuilt = want
	e.janitorMu.Unlock()
}
