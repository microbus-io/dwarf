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
Package janitor runs one shard's background jobs on the live and archive tables, each job on a goroutine of its own.
Its jobs are fast archiving (NewFastArchiving) - closed trees moved into the archive, or deleted at a retention of 0,
as they come due - large-tree archiving (NewLargeArchiving) - trees too large for one transaction copied into the
archive in stages, then published - and fast deletion (NewFastDeletion) - the trees stamped for deletion deleted as
they come due. Several fast jobs of one kind share out the shard's roots (SetShare), each with a sweep of its own
behind it (NewSweepArchiving, NewSweepDeletion). Live retention (NewLiveRetention) stamps for deletion the closed
trees archiving never moved once their retention has passed, the archive deletion sweep (NewDeleteMarked) deletes the
archived trees a Delete or a Purge marked, and archive retention (NewArchiveRetention) makes the days ahead and drops
the days past the retention. A recovery job (NewRecovery) runs a repair the engine passes it on the shard every
interval, and three more jobs run a pass the engine gives them: expiration (NewExpiration) ends the flows still open
past the flow expiration, stops (NewStops) walks the trees of the roots asked to stop, and wake (NewWake) unparks the
parked sleepers a lead before they are due. The early-resumes job (NewEarlyResumes) deletes the answers that no
interrupt took, once their flow has closed.

A Janitor serves one shard on one replica for the replica's run. It works only while it is active - while the replica
dispatches the shard - and a paused one holds no goroutine and no connection:

	j := janitor.New(shard, diags)
	for k := 1; k <= 2; k++ {
		fa := janitor.NewFastArchiving(archive, retentionDays)
		fa.SetShare(k, 2)
		fa.SetGrace(grace)
		j.AddJob(janitor.ShareName(janitor.JobFastArchiving, k), fa)
		j.AddJob(janitor.ShareName(janitor.JobSweepArchiving, k), janitor.NewSweepArchiving(fa, archive, retentionDays))
	}
	j.AddJob(janitor.ShareName(janitor.JobFastDeletion, 1), janitor.NewFastDeletion())
	j.Start(ctx)
	j.Resume() // this replica dispatches the shard
	j.Pause()  // it stopped dispatching the shard
	...
	j.Stop()

A job's settings are its own, set before it is added. To change them, add a new job under the same name: it
replaces the old one, which starts over.

Each job is a loop of rounds: one that makes progress is followed at once by the next, one that does not by the job's
idle wait. A round works in batches, each under a turn on the shard taken fresh for it, its statements on the shard's
DB.

For a test that drives the jobs itself, SetManual starts no goroutine, and Drain runs the jobs' rounds until they
stop making progress; DrainKinds runs only the jobs of the kinds it is given, every share of one included.

Concurrency: every method may be called from any goroutine, a Drain beside the job goroutines included: one job's
rounds never overlap.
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

// Janitor runs one shard's jobs while it is active.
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

// New returns a paused Janitor of shard, with no job, reporting through d: its logger, its seams, and its meter, on
// which it creates dwarf_janitor_batch_seconds and its jobs create theirs. An instrument that cannot be created is
// logged and records nothing.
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

// SetManual sets whether the janitor runs its jobs only in Drain, starting no goroutine. For tests; call it before
// Start.
func (j *Janitor) SetManual(manual bool) {
	j.manual = manual
}

// SetIdle replaces every job's wait after a round without progress; 0 restores each job's own. For tests; call it
// before Start.
func (j *Janitor) SetIdle(d time.Duration) {
	j.idle = d
}

// AddJob adds job under name, running it at once if the janitor is active. A job already under name is removed first,
// so adding a job is how its settings are changed: the new one starts over. A job is added to one janitor only, and
// nothing is added to a stopped janitor.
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

// RemoveJob removes the job under name, cancelling it - a batch in flight is abandoned, its statement cancelled and
// its transaction rolled back, a Drain's included - and returns once no round of it runs. A name with no job is a
// no-op.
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

// Start begins the janitor's run on ctx, paused; Stop, or ctx's end, ends it. Call it once.
func (j *Janitor) Start(ctx context.Context) {
	j.life.Lock()
	defer j.life.Unlock()
	j.run = ctx
}

// Resume makes the janitor active: its jobs start over - every position forgotten, since a replica that dispatches
// the shard again saw nothing of what happened meanwhile - each on a goroutine of its own unless it is Manual. A no-op
// while active, before Start and after Stop.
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

// Pause makes the janitor inactive: its jobs are cancelled, and a batch in flight is abandoned - its statement
// cancelled, its transaction rolled back. It does not wait for them.
func (j *Janitor) Pause() {
	j.life.Lock()
	defer j.life.Unlock()
	if j.active == nil {
		return
	}
	j.stopActive()
	j.active, j.stopActive = nil, nil
}

// Stop ends the run: it pauses the janitor, returns once its jobs' goroutines have, and releases what its jobs
// registered. A stopped janitor never resumes.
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

// Drain runs the jobs' rounds while the janitor is active, each job's until a round makes no progress, over and over
// until a pass over every job makes none, and returns there: where a running job would wait. A job whose candidates
// keep failing or are held therefore does not keep it going. It returns early when ctx ends or the janitor pauses.
func (j *Janitor) Drain(ctx context.Context) {
	j.drain(ctx, func(string) bool { return true })
}

// DrainKinds is Drain over the jobs of kinds alone - each added under a kind's name or a share of it (ShareName) - until
// a pass over them makes no progress; the other jobs run no round. No kinds drains nothing.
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

// JobAges returns, by job, how long at now since its last round that made progress, or since the janitor resumed or
// the job was added to it while active; nothing for a job before then.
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

// batch returns the batchFunc of the job named name.
// stopped reports whether ctx ended because the job is stopping - a pause, a stop, its removal - rather than because the
// batch's deadline passed. Inside a batch, ctx is the batch's deadline context, and a deadline is the batch failing:
// it takes the failure path, its roots split and taken again one at a time, its failure episode begun, as any failed
// batch does. Read as a stop, a batch too large for its deadline kept its position and size, and failed the same way
// on every pass with nothing to show for it.
func stopped(ctx context.Context) bool {
	return ctx.Err() != nil && !database.IsShardDeadline(context.Cause(ctx))
}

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
