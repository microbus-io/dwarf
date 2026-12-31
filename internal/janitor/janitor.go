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

/*
Package janitor runs one shard's background jobs on the live and archive tables, each on a goroutine of its own.

The jobs that archive and delete closed trees, a tree being a root flow with all its subgraph flows:
  - Fast archiving (NewFastArchiving) moves closed trees into the archive as they come due, or deletes them at a
    retention of 0.
  - Large-tree archiving (NewLargeArchiving) copies a tree that is too large for one transaction into the archive in
    stages, and then publishes it.
  - Fast deletion (NewFastDeletion) deletes the trees that are stamped for deletion as their stamps come due.
  - Sweep archiving and sweep deletion (NewSweepArchiving, NewSweepDeletion) each follow one fast job and take the trees
    that it left behind.
  - Live retention (NewLiveRetention) stamps for deletion the closed trees that could not be archived before their
    retention passed.
  - The archive deletion sweep (NewDeleteMarked) deletes the archived trees that a Delete or a Purge marked.
  - Archive retention (NewArchiveRetention) makes the archive's tables for the days ahead and drops the days past the
    retention.

The other jobs, of which all but early resumes run a pass that the engine gives them:
  - Expiration (NewExpiration) ends the flows that are still open past the flow expiration.
  - Stops (NewStops) walks the trees of the roots that were asked to stop.
  - Wake (NewWake) returns long sleepers to dispatch shortly before they are due.
  - Recovery (NewRecovery) runs one of the engine's repairs at an interval.
  - Early resumes (NewEarlyResumes) deletes the answers that no interrupt took, once their flow has closed.

A Janitor serves one shard on one replica, for as long as the replica runs. It works only while it is active, which is
while the replica dispatches the shard. A paused one holds no goroutine and no connection:

	j := janitor.New(shard, diags)
	for k := 1; k <= 2; k++ {
		fa := janitor.NewFastArchiving(archive, retentionDays)
		fa.SetShare(k, 2)
		fa.SetGrace(grace)
		j.AddJob(janitor.ShareName(janitor.JobFastArchiving, k), fa)
		sa := janitor.NewSweepArchiving(fa, archive, retentionDays)
		sa.SetGrace(grace)
		j.AddJob(janitor.ShareName(janitor.JobSweepArchiving, k), sa)
	}
	fd := janitor.NewFastDeletion()
	j.AddJob(janitor.ShareName(janitor.JobFastDeletion, 1), fd)
	j.AddJob(janitor.ShareName(janitor.JobSweepDeletion, 1), janitor.NewSweepDeletion(fd))
	j.Start(ctx)
	j.Resume() // this replica dispatches the shard
	j.Pause()  // it stopped dispatching the shard
	j.Stop()

Several fast jobs of one kind can divide the shard's roots between them (SetShare), each with a sweep of its own. A
sweep takes its share from its fast job. The other settings, such as the grace and the batch, are set on each job
separately, so give both the same.

Set a job's settings before you add it. To change them later, add a new job under the same name: it replaces the old one
and starts over. When you replace a fast job, replace the sweep that follows it too.

Each job works in rounds. A round that makes progress is followed at once by the next, and one that does not by the
job's idle wait: a second for the fast jobs, stops and wake, 30 seconds for the sweeps, live retention and large-tree
archiving, and an interval of its own for each of the others. A round works in batches. Each batch first waits for a
turn on the shard's connections, and then has 10 minutes for its statements. A batch that runs out of them has failed.

A test that drives the jobs itself calls SetManual, so that no goroutine starts, and runs the jobs with Drain or
DrainKinds.

The methods of a Janitor may be called from any goroutine, except SetManual and SetIdle, which come before Start. Two
rounds of one job never overlap, even when a Drain runs beside the job's goroutine. The setters of a job are not safe to
call once the job is added.
*/
package janitor

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/errors"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Janitor runs one shard's jobs while it is active. Make it with New, and call Stop to release it, even if it was never
// started.
type Janitor struct {
	shard        *database.Shard
	diags        *diagnostics.Diags
	batchSeconds metric.Float64Histogram
	manual       bool
	idle         time.Duration // replaces every job's idle wait when not 0

	// edit serializes AddJob, RemoveJob and Stop, so a replacement by name is one step: two AddJobs of one name never
	// both remove the old job before either adds theirs. It is held across a job's attach and detach, which wait for
	// the meter's lock, so it is never taken under life or by a gauge's callback.
	edit sync.Mutex

	// life guards the lifecycle and the jobs: the run's context, the active period's context while active, and the
	// jobs in the order they were added.
	life       sync.Mutex
	run        context.Context
	active     context.Context
	stopActive context.CancelFunc
	stopped    bool
	jobs       []*runningJob
}

// runningJob is a job added to a janitor, by its name.
type runningJob struct {
	name string
	job  Job
	// mu is held across a round and a reset, so a Drain, the job's goroutine and a Resume never overlap one.
	mu sync.Mutex
	// removed ends when the job is removed: it cancels a round in flight, a Drain's included, and no round starts after.
	removed context.Context
	remove  context.CancelFunc
	// progress is the time of the last round that made progress, or of the last Resume; nil before then. The time
	// itself and not its UnixNano, so the age JobAges takes from it is monotonic: a wall-clock step would otherwise
	// add itself to every job's age, or clamp a blocked job's to zero.
	progress atomic.Pointer[time.Time]
	// cancel ends the job's goroutine, and done waits for it.
	cancel context.CancelFunc
	done   sync.WaitGroup
}

// New returns a paused Janitor of shard with no jobs. It and its jobs report through d: its logger, its test seams and
// its meter. The janitor itself records dwarf_janitor_batch_seconds, the time that each batch took. An instrument that
// cannot be created is logged and records nothing.
func New(shard *database.Shard, d *diagnostics.Diags) *Janitor {
	j := &Janitor{shard: shard, diags: d}
	var err error
	j.batchSeconds, err = d.Meter().Float64Histogram("dwarf_janitor_batch_seconds",
		metric.WithUnit("s"),
		metric.WithDescription("Time one batch of a janitor's job took, by shard, job and part: turn is the wait for a turn on the shard's connections, which the batch shares with dispatch; work is its statements, each taking a connection from the pool as dispatch's do. A job falling behind with most of its time in turn is held back by the shard's load; with most in work, by its statements and the pool."),
		metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 15, 60))
	if err != nil {
		d.Logger().Error("Creating the janitor's instruments", "shard", shard.Index(), "error", err)
	}
	return j
}

// SetManual sets whether the janitor starts no goroutines and runs its jobs only in Drain and DrainKinds. It is for
// tests. Call it before Start.
func (j *Janitor) SetManual(manual bool) {
	j.manual = manual
}

// SetIdle replaces how long every job waits after a round without progress. 0 or less restores each job's own wait. A
// recovery job still starts a pass no sooner than its interval after the last one, and an expiration job a new sweep no
// sooner than its own wait. SetIdle is for tests. Call it before Start.
func (j *Janitor) SetIdle(d time.Duration) {
	j.idle = d
}

// AddJob adds job under name, and runs it at once if the janitor is active. The name labels what the job reports.
//
// A job that is already under name is removed first, as by RemoveJob, so AddJob waits for its round in flight to end.
// The new job starts over. Add a job once, to one janitor. On a stopped janitor, AddJob adds nothing.
func (j *Janitor) AddJob(name string, job Job) {
	j.edit.Lock()
	defer j.edit.Unlock()
	j.removeJob(name)
	// Attached and detached outside life: registering or unregistering a gauge waits for the meter's lock, which a
	// collection holds while it calls the gauge's callback, which takes life to ask whether the janitor is active.
	job.attach(j, name)
	j.life.Lock()
	if j.stopped {
		j.life.Unlock()
		job.detach()
		return
	}
	rn := &runningJob{name: name, job: job}
	rn.removed, rn.remove = context.WithCancel(context.Background())
	if j.active != nil {
		now := time.Now()
		rn.progress.Store(&now)
	}
	j.jobs = append(j.jobs, rn)
	if j.active != nil && !j.manual {
		j.goLocked(rn)
	}
	j.life.Unlock()
}

// RemoveJob cancels the job under name, removes it, and returns once no round of it runs, in a Drain or otherwise. The
// statement of a batch in flight is cancelled and its transaction rolled back. If no job has that name, RemoveJob does
// nothing.
func (j *Janitor) RemoveJob(name string) {
	j.edit.Lock()
	defer j.edit.Unlock()
	j.removeJob(name)
}

// removeJob is RemoveJob, under edit.
func (j *Janitor) removeJob(name string) {
	j.life.Lock()
	i := slices.IndexFunc(j.jobs, func(rn *runningJob) bool { return rn.name == name })
	if i < 0 {
		j.life.Unlock()
		return
	}
	rn := j.jobs[i]
	j.jobs = slices.Delete(j.jobs, i, i+1)
	j.life.Unlock()
	j.retire(rn)
}

// retire ends rn, removed from the jobs: it cancels any round of it - its goroutine's, or a Drain's, which runs on
// the active period's context and a copy of the jobs - waits for its goroutine and for a round in flight, and
// releases what it registered.
func (j *Janitor) retire(rn *runningJob) {
	rn.remove()
	j.life.Lock()
	if rn.cancel != nil {
		rn.cancel()
	}
	j.life.Unlock()
	rn.done.Wait()
	rn.mu.Lock() // a Drain's round in flight holds it until it returns
	rn.job.detach()
	rn.mu.Unlock()
}

// Start begins the janitor's run, still paused. Call it once. When ctx ends, the jobs stop as they do on Pause, but
// only Stop releases what they registered, so call Stop as well.
func (j *Janitor) Start(ctx context.Context) {
	j.life.Lock()
	defer j.life.Unlock()
	j.run = ctx
}

// Resume makes the janitor active. Its jobs start over, with their positions and what they observed forgotten, each on
// a goroutine of its own unless the janitor is manual (SetManual). Resume does nothing while the janitor is active,
// before Start and after Stop.
//
// After a Pause, Resume first waits for the jobs that the Pause cancelled to end. That is normally brief, but can take
// up to 15 seconds if archive retention was making a day's tables.
func (j *Janitor) Resume() {
	j.life.Lock()
	defer j.life.Unlock()
	if j.run == nil || j.stopped || j.active != nil {
		return
	}
	now := time.Now()
	for _, rn := range j.jobs {
		// The last active period's goroutine is cancelled already; it must be gone before the job starts over.
		rn.done.Wait()
		rn.mu.Lock()
		rn.job.reset()
		rn.progress.Store(&now)
		rn.mu.Unlock()
	}
	j.active, j.stopActive = context.WithCancel(j.run)
	if j.manual {
		return
	}
	for _, rn := range j.jobs {
		j.goLocked(rn)
	}
}

// goLocked starts rn's goroutine in the active period. Called under life.
func (j *Janitor) goLocked(rn *runningJob) {
	ctx, cancel := context.WithCancel(j.active)
	rn.cancel = cancel
	rn.done.Go(func() {
		j.loop(ctx, rn)
	})
}

// Pause makes the janitor inactive and cancels its jobs, without waiting for them. The statement of a batch in flight
// is cancelled and its transaction rolled back. Pause does nothing while the janitor is paused.
func (j *Janitor) Pause() {
	j.life.Lock()
	defer j.life.Unlock()
	if j.active == nil {
		return
	}
	j.stopActive()
	j.active, j.stopActive = nil, nil
}

// Stop ends the run for good: it cancels the jobs as Pause does, waits for them to end, and releases what they
// registered on the meter. A stopped janitor never resumes. Calling Stop again does nothing, and it may be called
// without a Start.
//
// Stop can take up to 15 seconds if archive retention was making a day's tables.
func (j *Janitor) Stop() {
	j.edit.Lock()
	defer j.edit.Unlock()
	j.life.Lock()
	j.stopped = true
	if j.stopActive != nil {
		j.stopActive()
	}
	j.active, j.stopActive = nil, nil
	jobs := slices.Clone(j.jobs)
	j.life.Unlock()
	for _, rn := range jobs {
		j.retire(rn)
	}
}

// isActive reports whether the janitor is active.
func (j *Janitor) isActive() bool {
	return j.activeContext() != nil
}

// activeContext returns the active period's context, or nil while paused.
func (j *Janitor) activeContext() context.Context {
	j.life.Lock()
	defer j.life.Unlock()
	return j.active
}

// Drain runs the jobs until none has more to do for now: each job in turn, in the order they were added, until a round
// of it makes no progress, and then all of them again until a pass over every job makes none. A job whose trees are
// held by another transaction or keep failing does not keep Drain going.
//
// Drain returns early when ctx ends or the janitor pauses, and at once when the janitor is not active. It does not run
// a job that is added meanwhile.
func (j *Janitor) Drain(ctx context.Context) {
	j.drain(ctx, func(string) bool { return true })
}

// DrainKinds runs only the jobs of the given kinds, as Drain runs all of them. A kind is a job's name without its
// share, such as JobFastArchiving, and stands for every share of it (ShareName). With no kinds, DrainKinds does
// nothing.
func (j *Janitor) DrainKinds(ctx context.Context, kinds ...string) {
	j.drain(ctx, func(name string) bool {
		return slices.ContainsFunc(kinds, func(kind string) bool { return ofKind(name, kind) })
	})
}

// drain is Drain over the jobs whose names match.
func (j *Janitor) drain(ctx context.Context, match func(name string) bool) {
	j.life.Lock()
	active := j.active
	var jobs []*runningJob
	for _, rn := range j.jobs {
		if match(rn.name) {
			jobs = append(jobs, rn)
		}
	}
	j.life.Unlock()
	if active == nil || len(jobs) == 0 {
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(active, cancel)()
	for ctx.Err() == nil {
		progress := false
		for _, rn := range jobs {
			for ctx.Err() == nil && j.round(ctx, rn) {
				progress = true
			}
		}
		if !progress {
			return
		}
	}
}

// JobAges returns, by job name, how long before now each job last made progress. It counts from the last Resume, or
// from when the job was added to an active janitor, if the job has made none since. A job that has not been active yet
// is left out. The ages go on growing while the janitor is paused, so read them only while it is active.
func (j *Janitor) JobAges(now time.Time) map[string]time.Duration {
	j.life.Lock()
	jobs := slices.Clone(j.jobs)
	j.life.Unlock()
	ages := make(map[string]time.Duration, len(jobs))
	for _, rn := range jobs {
		if at := rn.progress.Load(); at != nil {
			ages[rn.name] = max(now.Sub(*at), 0)
		}
	}
	return ages
}

// loop is one job's goroutine: rounds, back to back while they make progress, its idle wait after one that does not.
func (j *Janitor) loop(ctx context.Context, rn *runningJob) {
	// The active period ended: a paused janitor holds nothing a job learned.
	defer func() {
		rn.mu.Lock()
		rn.job.reset()
		rn.mu.Unlock()
	}()
	idle := rn.job.idleWait()
	if j.idle > 0 {
		idle = j.idle
	}
	wait := time.NewTimer(0)
	defer wait.Stop()
	<-wait.C
	for ctx.Err() == nil {
		if j.round(ctx, rn) {
			continue
		}
		wait.Reset(idle)
		select {
		case <-ctx.Done():
			return
		case <-wait.C:
		}
	}
}

// round runs one round of rn, and records the time if it made progress. A removed job runs none, and its removal
// cancels the round in flight.
func (j *Janitor) round(ctx context.Context, rn *runningJob) bool {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	if rn.removed.Err() != nil {
		return false
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(rn.removed, cancel)()
	if !rn.job.round(ctx, j.batch(rn.name)) {
		return false
	}
	now := time.Now()
	rn.progress.Store(&now)
	return true
}

// stopped reports whether ctx ended because the job is stopping - a pause, a stop, its removal - rather than because the
// batch's deadline passed. Inside a batch, ctx is the batch's deadline context, and a deadline is the batch failing:
// it takes the failure path, its roots split and taken again one at a time, its failure episode begun, as any failed
// batch does. Read as a stop, a batch too large for its deadline kept its position and size, and failed the same way
// on every pass with nothing to show for it.
func stopped(ctx context.Context) bool {
	return ctx.Err() != nil && !database.IsShardDeadline(context.Cause(ctx))
}

// batch returns the batchFunc of the job named name.
func (j *Janitor) batch(name string) batchFunc {
	return func(ctx context.Context, fn func(ctx context.Context, h handle) error) error {
		if database.HasClaim(ctx) {
			err := errors.New("a batch's context carries a turn claim already")
			j.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointJanitorFailed)
			j.diags.Logger().ErrorContext(ctx, "Janitor: a batch did not run", "shard", j.shard.Index(), "job", name, "error", err)
			return err
		}
		start := time.Now()
		ctx, pass := j.shard.WaitTurn(ctx)
		defer pass.Return()
		turned := time.Now()
		j.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointJanitorBatchTurn)
		if j.diags.Seams().Enabled() {
			j.diags.Seams().Checkpoint(ctx, diagnostics.Join(diagnostics.CheckpointJanitorBatchTurn, name))
		}
		// One deadline for the batch's whole work, taken after the turn so its wait is not counted: every job finds its
		// work by a scan of the shard - its closed or stamped roots, its running steps, its open flows - so a batch is
		// work that spans flows, however small its writes.
		dbCtx, cancel := j.shard.DeadlineLong(ctx)
		err := database.Deadlined(dbCtx, fn(dbCtx, j.shard.DB()))
		cancel()
		j.recordBatch(ctx, name, turned.Sub(start), time.Since(turned))
		return err
	}
}

// The parts of a batch's time, the part attribute of dwarf_janitor_batch_seconds.
const (
	partTurn = "turn" // waiting for a turn on the shard's connections
	partWork = "work" // the batch's statements
)

// recordBatch records one batch's time in its parts.
func (j *Janitor) recordBatch(ctx context.Context, job string, turn, work time.Duration) {
	shard := attribute.String("shard", strconv.Itoa(j.shard.Index()))
	name := attribute.String("job", job)
	j.batchSeconds.Record(ctx, turn.Seconds(), metric.WithAttributes(shard, name, attribute.String("part", partTurn)))
	j.batchSeconds.Record(ctx, work.Seconds(), metric.WithAttributes(shard, name, attribute.String("part", partWork)))
}
