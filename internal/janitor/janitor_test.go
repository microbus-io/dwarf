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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/turnstile"
	"github.com/microbus-io/seamster"
	"github.com/microbus-io/sequel"
	"github.com/microbus-io/testarossa"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// testJanitor returns a started, active janitor of shard 1 on db, reporting through d, that runs jobs in place of
// its own, set up by set before it starts.
func testJanitor(t *testing.T, db *sequel.DB, d *diagnostics.Diags, set func(j *Janitor), jobs ...*funcJob) *Janitor {
	t.Helper()
	j := New(database.NewShard(1, db), d)
	for _, jb := range jobs {
		j.AddJob(jb.name, jb)
	}
	if set != nil {
		set(j)
	}
	j.Start(t.Context())
	j.Resume()
	t.Cleanup(j.Stop)
	return j
}

// funcJob is a test's job: its round, its idle wait, and what its reset and its attach do, nothing when nil.
type funcJob struct {
	name     string
	idle     time.Duration
	roundFn  func(ctx context.Context, batch batchFunc) bool
	onReset  func()
	onAttach func()
}

func (f *funcJob) attach(*Janitor, string) {
	if f.onAttach != nil {
		f.onAttach()
	}
}
func (f *funcJob) detach()                 {}
func (f *funcJob) idleWait() time.Duration { return f.idle }
func (f *funcJob) round(ctx context.Context, batch batchFunc) bool {
	return f.roundFn(ctx, batch)
}
func (f *funcJob) reset() {
	if f.onReset != nil {
		f.onReset()
	}
}

// testJob is a job of round named name, waiting a second after a round without progress, with nothing to reset.
func testJob(name string, round func(ctx context.Context, batch batchFunc) bool) *funcJob {
	return &funcJob{name: name, idle: time.Second, roundFn: round}
}

// recorder returns a job's round that records when each round began, on the channel it returns, and reports progress
// as told. Once n records wait unread, a round waits for its cancellation instead, so the job neither spins nor runs on
// unrecorded.
func recorder(n int, progress bool) (round func(ctx context.Context, _ batchFunc) bool, at chan time.Time) {
	at = make(chan time.Time, n)
	return func(ctx context.Context, _ batchFunc) bool {
		select {
		case at <- time.Now():
			return progress
		default:
			<-ctx.Done()
			return false
		}
	}, at
}

// collect receives n values from ch, failing the test with msg if they do not all arrive within the ceiling.
func collect[T any](t *testing.T, ch <-chan T, n int, msg string) []T {
	t.Helper()
	ceiling := time.After(10 * time.Second * timeoutScale)
	got := make([]T, 0, n)
	for len(got) < n {
		select {
		case v := <-ch:
			got = append(got, v)
		case <-ceiling:
			t.Fatalf("%s: %d of %d", msg, len(got), n)
		}
	}
	return got
}

// gaps returns the intervals between consecutive times.
func gaps(at []time.Time) []time.Duration {
	var d []time.Duration
	for i := 1; i < len(at); i++ {
		d = append(d, at[i].Sub(at[i-1]))
	}
	return d
}

// blockingSQL is a statement that runs until it is cancelled, told apart by label from another run of it.
func blockingSQL(driver string, label string) string {
	switch driver {
	case "pgx":
		return "SELECT pg_sleep(600) AS " + label
	case "mysql", "mariadb":
		return "SELECT SLEEP(600) AS " + label
	case "mssql":
		return "WAITFOR DELAY '00:10:00'"
	default:
		return "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<1000000000000) SELECT MAX(x) AS " + label + " FROM c"
	}
}

// awaitRunning waits until the server runs statement in the rig's database, asleep inside it, read from its own view
// of its sessions: a positive reading, which only a statement already begun can give. Only PostgreSQL's view is read here; on the other dialects it waits
// a fixed moment, and a statement not begun by then is cancelled before it starts, which passes a test of its
// cancellation without its subject.
func awaitRunning(t *testing.T, db *sequel.DB, statement string) {
	t.Helper()
	if db.DriverName() != "pgx" {
		time.Sleep(200 * time.Millisecond)
		return
	}
	deadline := time.Now().Add(10 * time.Second * timeoutScale)
	for {
		var n int
		err := db.QueryRowContext(t.Context(),
			"SELECT COUNT(*) FROM pg_stat_activity WHERE datname=current_database() AND state='active' AND wait_event='PgSleep' AND query=?", statement,
		).Scan(&n)
		if err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the server never ran %q", statement)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestJanitor_EachJobRunsOnItsOwnGoroutine pins one goroutine per job: a job blocked in its round holds back no other.
func TestJanitor_EachJobRunsOnItsOwnGoroutine(t *testing.T) {
	t.Parallel()
	blocked := make(chan struct{}, 1)
	otherRound, otherAt := recorder(10, false)
	other := testJob("other", otherRound)
	other.idle = time.Hour // so only SetIdle's millisecond lets it run ten rounds
	testJanitor(t, nil, nil, func(j *Janitor) { j.SetIdle(time.Millisecond) },
		testJob("blocked", func(ctx context.Context, _ batchFunc) bool {
			select {
			case blocked <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return false
		}),
		other,
	)
	<-blocked
	collect(t, otherAt, 10, "a blocked job held back another")
}

// TestJanitor_ARoundWithoutProgressWaits pins the idle wait: a job whose rounds make no progress - its candidates
// held or failing - runs a round per idle period rather than spinning, while one that makes progress runs back to
// back. A round's wait starts after the round, so every round of the first begins at least an idle period after the
// one before; were a round with progress followed by the wait too, no round of the second would begin sooner.
func TestJanitor_ARoundWithoutProgressWaits(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	const idle = 100 * time.Millisecond
	idleRound, idleAt := recorder(4, false)
	busyRound, busyAt := recorder(20, true)
	idleJob, busyJob := testJob("idle", idleRound), testJob("busy", busyRound)
	idleJob.idle, busyJob.idle = time.Hour, time.Hour // SetIdle's wait, not the jobs' own, is the one measured
	testJanitor(t, nil, nil, func(j *Janitor) { j.SetIdle(idle) }, idleJob, busyJob)
	for _, gap := range gaps(collect(t, idleAt, 4, "rounds without progress")) {
		assert.True(gap >= idle, "a round %v after one without progress, at %v idle", gap, idle)
	}
	assert.True(slices.Min(gaps(collect(t, busyAt, 20, "rounds with progress"))) < idle, "rounds with progress wait")
}

// TestJanitor_EachJobKeepsItsOwnIdle pins that the idle wait is the job's own, until a test replaces every job's: each
// job's rounds begin at least its own wait apart, and the short job's sooner than the long job's wait.
func TestJanitor_EachJobKeepsItsOwnIdle(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	const shortIdle, longIdle = 50 * time.Millisecond, 400 * time.Millisecond
	shortRound, shortAt := recorder(5, false)
	shortJob := testJob("short", shortRound)
	shortJob.idle = shortIdle
	longRound, longAt := recorder(3, false)
	longJob := testJob("long", longRound)
	longJob.idle = longIdle
	testJanitor(t, nil, nil, nil, shortJob, longJob)
	shortGaps := gaps(collect(t, shortAt, 5, "the short job's rounds"))
	for _, gap := range shortGaps {
		assert.True(gap >= shortIdle, "a round %v after the last, at %v idle", gap, shortIdle)
	}
	assert.True(slices.Min(shortGaps) < longIdle, "the short job waits the long job's idle")
	for _, gap := range gaps(collect(t, longAt, 3, "the long job's rounds")) {
		assert.True(gap >= longIdle, "a round %v after the last, at %v idle", gap, longIdle)
	}
}

// TestJanitor_DrainReturnsWhereAJobWouldWait pins the test hook: Drain runs a job until a round makes no progress, goes
// on while any job made progress, and returns once a pass over every job makes none - also when every round fails,
// so a test with held or failing roots cannot hang. A Manual janitor starts no goroutine.
func TestJanitor_DrainReturnsWhereAJobWouldWait(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	// A job with three rounds of work, and one that always fails.
	var work, failing atomic.Int64
	j := testJanitor(t, nil, nil, func(j *Janitor) { j.SetManual(true) },
		testJob("work", func(ctx context.Context, _ batchFunc) bool { return work.Add(1) <= 3 }),
		testJob("failing", func(ctx context.Context, _ batchFunc) bool { failing.Add(1); return false }),
	)
	j.life.Lock()
	for _, rn := range j.jobs {
		assert.True(rn.cancel == nil, "a Manual janitor starts no goroutine, here for %s", rn.name)
	}
	j.life.Unlock()
	assert.Equal(int64(0), work.Load()+failing.Load(), "nothing runs before the Drain")
	j.Drain(t.Context())
	assert.Equal(int64(5), work.Load(), "three rounds of work, then one without, then a pass without")
	assert.Equal(int64(2), failing.Load(), "a failing job is run once per pass")

	// Two jobs that feed each other: Drain goes on until both are done.
	var a, b atomic.Int64
	var forB, forA atomic.Int64
	forA.Store(1)
	j = testJanitor(t, nil, nil, func(j *Janitor) { j.SetManual(true) },
		testJob("a", func(ctx context.Context, _ batchFunc) bool {
			if forA.Load() == 0 {
				return false
			}
			forA.Add(-1)
			if a.Add(1) < 3 {
				forB.Add(1)
			}
			return true
		}),
		testJob("b", func(ctx context.Context, _ batchFunc) bool {
			if forB.Load() == 0 {
				return false
			}
			forB.Add(-1)
			b.Add(1)
			forA.Add(1)
			return true
		}),
	)
	j.Drain(t.Context())
	assert.Equal(int64(3), a.Load())
	assert.Equal(int64(2), b.Load())
}

// TestJanitor_DrainKindsRunsOnlyThoseKinds pins DrainKinds: it drains the jobs of the kinds it is given, every share of
// one, and runs no round of any other job - one whose name only begins with a kind's included; given no kind, it runs
// nothing.
func TestJanitor_DrainKindsRunsOnlyThoseKinds(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	names := []string{JobStops, ShareName(JobFastArchiving, 1), ShareName(JobFastArchiving, 2), JobStops + "_extra", JobLeaseRecovery}
	rounds := map[string]*atomic.Int64{}
	var jobs []*funcJob
	for _, name := range names {
		n := &atomic.Int64{}
		rounds[name] = n
		jobs = append(jobs, testJob(name, func(ctx context.Context, _ batchFunc) bool { return n.Add(1) == 1 }))
	}
	j := testJanitor(t, nil, nil, func(j *Janitor) { j.SetManual(true) }, jobs...)
	ran := func() map[string]int64 {
		got := map[string]int64{}
		for name, n := range rounds {
			got[name] = n.Load()
		}
		return got
	}

	j.DrainKinds(t.Context())
	assert.Equal(map[string]int64{JobStops: 0, "fast_archiving_1": 0, "fast_archiving_2": 0, "stops_extra": 0, JobLeaseRecovery: 0},
		ran(), "no kind drains nothing")

	j.DrainKinds(t.Context(), JobFastArchiving)
	assert.Equal(map[string]int64{JobStops: 0, "fast_archiving_1": 3, "fast_archiving_2": 3, "stops_extra": 0, JobLeaseRecovery: 0},
		ran(), "every share of the kind: a round with progress, one without, and a pass without")

	j.DrainKinds(t.Context(), JobStops, JobLeaseRecovery)
	assert.Equal(map[string]int64{JobStops: 3, "fast_archiving_1": 3, "fast_archiving_2": 3, "stops_extra": 0, JobLeaseRecovery: 3},
		ran(), "a job named after a kind is of it, and one whose name only begins with it is not")
}

// TestJanitor_PauseAndResume pins the janitor's activity: a pause cancels the round in flight; a paused janitor runs
// no round, a Drain included; and a resume starts every job over - its position forgotten - and runs it again.
func TestJanitor_PauseAndResume(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var rounds, resets atomic.Int64
	in := make(chan struct{}, 1)
	ended := make(chan struct{}, 1)
	jb := testJob("job", func(ctx context.Context, _ batchFunc) bool {
		rounds.Add(1)
		select {
		case in <- struct{}{}:
		default:
		}
		<-ctx.Done()
		select {
		case ended <- struct{}{}:
		default:
		}
		return false
	})
	jb.onReset = func() { resets.Add(1) }
	j := testJanitor(t, nil, nil, nil, jb)
	<-in
	assert.Equal(int64(1), resets.Load(), "the first resume starts the job over too")

	j.Pause()
	collect(t, ended, 1, "a pause cancels the round in flight")
	j.life.Lock()
	rn := j.jobs[0]
	j.life.Unlock()
	gone := make(chan struct{})
	go func() { rn.done.Wait(); close(gone) }()
	collect(t, gone, 1, "the job's goroutine ends with the pause")
	assert.Equal(int64(2), resets.Load(), "the job forgets what it learned as its goroutine ends")
	assert.Equal(int64(1), rounds.Load(), "no round after the pause")
	j.Drain(t.Context())
	assert.Equal(int64(1), rounds.Load(), "a paused janitor runs no round, a Drain's included")

	j.Resume()
	<-in
	assert.Equal(int64(3), resets.Load(), "a resume starts the job over")
	assert.Equal(int64(2), rounds.Load())
}

// TestJanitor_ABlockedStatementIsCancelled pins cancellation of a job inside a statement that would not end on its own
// - SQL Server's unbounded lock wait is the production case - by a pause and by a stop, and that the pool is usable
// after it.
func TestJanitor_ABlockedStatementIsCancelled(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	db := newRig(t, 30).db
	labels := make(chan string, 2)
	labels <- "paused"
	labels <- "stopped"
	in := make(chan string, 1)
	out := make(chan error, 1)
	j := testJanitor(t, db, nil, func(j *Janitor) { j.SetIdle(10 * time.Millisecond) },
		testJob("job", func(ctx context.Context, batch batchFunc) bool {
			err := batch(ctx, func(ctx context.Context, h handle) error {
				statement := blockingSQL(h.DriverName(), <-labels)
				in <- statement
				_, err := h.ExecContext(ctx, statement)
				return err
			})
			out <- err
			return false
		}),
	)
	for _, stop := range []func(){j.Pause, j.Stop} {
		awaitRunning(t, db, <-in)
		start := time.Now()
		stop()
		select {
		case err := <-out:
			assert.Error(err, "the statement was cancelled")
			assert.True(time.Since(start) < 10*time.Second*timeoutScale, "cancelled after %v", time.Since(start))
		case <-time.After(30 * time.Second * timeoutScale):
			t.Fatal("the statement was not cancelled")
		}
		var one int
		assert.NoError(db.QueryRowContext(t.Context(), "SELECT 1").Scan(&one), "the pool is usable after a cancellation")
		j.Resume()
	}
}

// TestJanitor_StopCancelsABlockedJob pins the stop: a job blocked in its round is cancelled, and Stop returns once it
// has, without waiting out the block.
func TestJanitor_StopCancelsABlockedJob(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	in := make(chan struct{})
	var ended atomic.Bool
	j := testJanitor(t, newRig(t, 30).db, nil, nil, testJob("blocked", func(ctx context.Context, batch batchFunc) bool {
		_ = batch(ctx, func(ctx context.Context, _ handle) error {
			close(in)
			select {
			case <-ctx.Done():
			case <-time.After(time.Minute):
			}
			return ctx.Err()
		})
		ended.Store(true)
		<-ctx.Done()
		return false
	}))
	<-in
	start := time.Now()
	j.Stop()
	assert.True(time.Since(start) < 5*time.Second, "Stop took %v", time.Since(start))
	assert.True(ended.Load(), "Stop returned before the job did")
}

// TestJanitor_EachBatchTakesAFreshClaim pins the turn: each batch takes a claim of its own, in the common band, so
// a job's later batch is younger than dispatch that arrived meanwhile rather than older than all of it; and a batch run
// on a context that carries a claim already - a batch's own - fails rather than keep that claim's age or nest a turn.
func TestJanitor_EachBatchTakesAFreshClaim(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var claims []turnstile.Claim
	var nested error
	d := diagnostics.New()
	d.SetSeams(seamster.New(true))
	j := testJanitor(t, newRig(t, 30).db, d, func(j *Janitor) { j.SetManual(true); j.shard.SetTurnLimit(4) },
		testJob("two", func(ctx context.Context, batch batchFunc) bool {
			for range 2 {
				err := batch(ctx, func(batchCtx context.Context, _ handle) error {
					c, ok := turnstile.ClaimFrom(batchCtx)
					assert.True(ok)
					claims = append(claims, c)
					nested = batch(batchCtx, func(context.Context, handle) error { return nil })
					return nil
				})
				assert.NoError(err)
				time.Sleep(10 * time.Millisecond)
			}
			return false
		}),
	)
	j.Drain(t.Context())
	assert.Must(assert.Len(claims, 2))
	commonCtx, pass := database.NewShard(1, nil).WaitTurn(t.Context())
	pass.Return()
	common, _ := turnstile.ClaimFrom(commonCtx)
	assert.Equal(common.Priority, claims[0].Priority, "the common band")
	assert.NotEqual(claims[0].Seq, claims[1].Seq, "each batch is a job of its own at the turnstile")
	assert.True(claims[1].Since.After(claims[0].Since), "the second batch's claim is as old as the batch, not the round")
	assert.Error(nested, "a batch inside a batch")
	assert.Equal(2, d.Seams().Visits(diagnostics.CheckpointJanitorFailed), "each refused batch reported")
}

// TestJanitor_JobAgesReportTimeSinceProgress pins the reading: zero at the resume, growing through rounds without
// progress, reset by one with; nothing before the first resume.
func TestJanitor_JobAgesReportTimeSinceProgress(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var progress atomic.Bool
	j := New(database.NewShard(1, nil), nil)
	j.AddJob("job", testJob("job", func(ctx context.Context, _ batchFunc) bool { return progress.Swap(false) }))
	j.SetManual(true)
	assert.Len(j.JobAges(time.Now()), 0, "nothing to report before the first resume")
	j.Start(t.Context())
	beforeResume := time.Now()
	j.Resume()
	resumed := time.Now()
	defer j.Stop()
	now := time.Now()
	assert.True(j.JobAges(now)["job"] <= now.Sub(beforeResume), "zero at the resume")

	j.Drain(t.Context())
	now = time.Now()
	assert.True(j.JobAges(now)["job"] >= now.Sub(resumed), "a round without progress resets nothing")
	beforeProgress := time.Now()
	progress.Store(true)
	j.Drain(t.Context())
	now = time.Now()
	assert.True(j.JobAges(now)["job"] <= now.Sub(beforeProgress), "a round with progress resets it")
}

// TestJanitor_ADrainBesideTheGoroutineNeverOverlapsARound pins that one job's rounds never overlap, so a test's Drain
// on a janitor that runs its jobs is safe.
func TestJanitor_ADrainBesideTheGoroutineNeverOverlapsARound(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	var inside, overlaps, rounds atomic.Int64
	j := testJanitor(t, nil, nil, func(j *Janitor) { j.SetIdle(time.Millisecond) },
		testJob("job", func(ctx context.Context, _ batchFunc) bool {
			if inside.Add(1) > 1 {
				overlaps.Add(1)
			}
			time.Sleep(100 * time.Microsecond)
			inside.Add(-1)
			return rounds.Add(1) < 2000
		}),
	)
	for rounds.Load() < 2000 {
		j.Drain(t.Context())
	}
	j.Stop()
	assert.Equal(int64(0), overlaps.Load())
}

// batchParts collects dwarf_janitor_batch_seconds: its samples by part, every one of shard 1 and job "job", and the
// work part's total seconds.
func batchParts(t *testing.T, assert *testarossa.Asserter, reader *sdkmetric.ManualReader) (counts map[string]uint64, work float64) {
	t.Helper()
	var rm metricdata.ResourceMetrics
	assert.Must(assert.NoError(reader.Collect(t.Context(), &rm)))
	counts = map[string]uint64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			h, ok := m.Data.(metricdata.Histogram[float64])
			if m.Name != "dwarf_janitor_batch_seconds" || !ok {
				continue
			}
			for _, dp := range h.DataPoints {
				shard, _ := dp.Attributes.Value("shard")
				job, _ := dp.Attributes.Value("job")
				part, _ := dp.Attributes.Value("part")
				assert.Equal("1", shard.AsString())
				assert.Equal("job", job.AsString())
				counts[part.AsString()] += dp.Count
				if part.AsString() == partWork {
					work = dp.Sum
				}
			}
		}
	}
	return counts, work
}

// TestJanitor_BatchTimings pins dwarf_janitor_batch_seconds: one sample per batch for each part, by shard and job.
func TestJanitor_BatchTimings(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	reader := sdkmetric.NewManualReader()
	d := diagnostics.New()
	d.SetMeter(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"))
	j := testJanitor(t, newRig(t, 30).db, d, func(j *Janitor) { j.SetManual(true) }, testJob("job", func(ctx context.Context, batch batchFunc) bool {
		for range 2 {
			_ = batch(ctx, func(context.Context, handle) error { time.Sleep(10 * time.Millisecond); return nil })
		}
		return false
	}))
	j.Drain(t.Context())
	counts, work := batchParts(t, assert, reader)
	assert.Equal(map[string]uint64{partTurn: 2, partWork: 2}, counts)
	assert.True(work >= 0.02, "work %v", work)
}

// TestJanitor_TheIdleWaits pins each job's wait after a round without progress: a second for the fast jobs, which poll
// for work that keeps arriving; 30 s for the repair jobs, which normally have none, and would otherwise retry a root or
// tree that keeps failing every second.
func TestJanitor_TheIdleWaits(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	r := newRig(t, 30)
	assert.Equal(time.Second, r.fast().idleWait())
	assert.Equal(time.Second, r.del().idleWait())
	assert.Equal(30*time.Second, r.sweep().idleWait())
	assert.Equal(30*time.Second, r.large().idleWait())
}

// TestJanitor_AReplacementByNameIsOneStep pins that adding a job under a name replaces the job there in one step: a
// second AddJob of the name waits for the first, held in its attach, and replaces its job, so one job runs under the
// name, the last added. Unserialized, the second removes nothing - the first has not added its job yet - and both add.
func TestJanitor_AReplacementByNameIsOneStep(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	j := testJanitor(t, nil, nil, func(j *Janitor) { j.SetManual(true) })
	attaching, release := make(chan struct{}), make(chan struct{})
	first := testJob("x", func(ctx context.Context, _ batchFunc) bool { return false })
	first.onAttach = func() { close(attaching); <-release }
	second := testJob("x", func(ctx context.Context, _ batchFunc) bool { return false })
	var wg sync.WaitGroup
	wg.Go(func() { j.AddJob("x", first) })
	<-attaching
	wg.Go(func() { j.AddJob("x", second) })
	time.Sleep(50 * time.Millisecond) // the second AddJob reaches its wait, or - unserialized - adds its job
	close(release)
	wg.Wait()
	j.life.Lock()
	var under []Job
	for _, rn := range j.jobs {
		if rn.name == "x" {
			under = append(under, rn.job)
		}
	}
	j.life.Unlock()
	if assert.Len(under, 1, "one job under the name") {
		assert.True(under[0] == Job(second), "the last added")
	}
}

// TestJanitor_RemovingAJobEndsItsDrainedRound pins that a removal reaches a Drain's rounds, which run on the active
// period's context and a copy of the jobs: the round in flight is cancelled, RemoveJob returns once it has, and the
// Drain runs the removed job no more.
func TestJanitor_RemovingAJobEndsItsDrainedRound(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	entered := make(chan struct{}, 1)
	var rounds atomic.Int64
	j := testJanitor(t, nil, nil, func(j *Janitor) { j.SetManual(true) },
		testJob("x", func(ctx context.Context, _ batchFunc) bool {
			rounds.Add(1)
			entered <- struct{}{}
			<-ctx.Done()
			return true // progress, so a Drain that ignored the removal would run it again
		}),
	)
	drained := make(chan struct{})
	go func() { j.Drain(t.Context()); close(drained) }()
	<-entered
	removed := make(chan struct{})
	go func() { j.RemoveJob("x"); close(removed) }()
	select {
	case <-removed:
	case <-time.After(10 * time.Second):
		t.Fatal("RemoveJob did not end the drained round")
	}
	select {
	case <-drained:
	case <-time.After(10 * time.Second):
		t.Fatal("the Drain did not return")
	}
	assert.Equal(int64(1), rounds.Load(), "no round after the removal")
}
