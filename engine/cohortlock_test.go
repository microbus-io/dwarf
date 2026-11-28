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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// waitQueued waits until the stripe has n waiters queued.
func waitQueued(t *testing.T, s *cohortStripe, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second * enginetest.TimeoutScale())
	for time.Now().Before(deadline) {
		s.mu.Lock()
		got := len(s.queue)
		s.mu.Unlock()
		if got == n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("never saw %d waiters queued", n)
}

// waitBatched waits until the stripe has one batch open for spawn holding n arrivals.
func waitBatched(t *testing.T, s *cohortStripe, shard, spawn, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second * enginetest.TimeoutScale())
	for time.Now().Before(deadline) {
		s.mu.Lock()
		got := 0
		if b := s.batches[arrivalKey{shard: shard, spawn: spawn}]; b != nil {
			got = len(b.members)
		}
		s.mu.Unlock()
		if got == n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("never saw %d arrivals batched", n)
}

// TestCohortStripe_FIFO pins the property the stripe exists for: waiters are served in arrival order, whether they wait
// for as long as it takes or until a deadline that has not come.
func TestCohortStripe_FIFO(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	var s cohortStripe
	assert.True(s.lock(time.Time{})) // uncontended: no wait

	const n = 5
	var order []int
	var orderMu sync.Mutex
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var deadline time.Time
			if i%2 == 1 {
				deadline = time.Now().Add(time.Hour)
			}
			assert.True(s.lock(deadline))
			orderMu.Lock()
			order = append(order, i)
			orderMu.Unlock()
			s.unlock()
		}()
		waitQueued(t, &s, i+1) // fix the arrival order
	}
	s.unlock()
	wg.Wait()
	assert.Equal([]int{0, 1, 2, 3, 4}, order, "a waiter lost its place")

	assert.True(s.lock(time.Time{}), "the stripe was not free once the queue drained")
	s.unlock()
}

// TestCohortStripe_Abandon pins both abandon paths: a queued waiter whose deadline passes leaves the queue without the
// stripe, and the ones behind it are unaffected; a waiter handed the stripe as its deadline passed passes it on.
func TestCohortStripe_Abandon(t *testing.T) {
	t.Parallel()

	t.Run("queued", func(t *testing.T) {
		assert := testarossa.For(t)
		var s cohortStripe
		assert.True(s.lock(time.Time{}))
		quitter := make(chan bool, 1)
		go func() { quitter <- s.lock(time.Now().Add(time.Millisecond)) }()
		assert.False(<-quitter, "a waiter past its deadline acquired the stripe")
		follower := make(chan bool, 1)
		go func() { follower <- s.lock(time.Time{}) }()
		waitQueued(t, &s, 1)
		s.unlock()
		assert.True(<-follower, "the waiter behind an abandoned one was not served")
		s.unlock()
	})

	t.Run("handed_over_at_the_deadline", func(t *testing.T) {
		assert := testarossa.For(t)
		var s cohortStripe
		assert.True(s.lock(time.Time{}))
		// The quitter's place in line, as lock queues it; its deadline fires as unlock hands it the stripe.
		turn := make(chan struct{})
		s.mu.Lock()
		s.queue = append(s.queue, turn)
		s.mu.Unlock()
		follower := make(chan bool, 1)
		go func() { follower <- s.lock(time.Time{}) }()
		waitQueued(t, &s, 2)
		s.unlock() // hands the stripe to the quitter
		s.abandon(turn)
		assert.True(<-follower, "a stripe handed to an abandoning waiter was not passed on")
		s.unlock()
	})
}

// TestCohortStripe_AQueueOutlastingItsLeasesIsReplayed pins what a fan-in's queue does when it outlasts its members'
// leases: nothing keeps a waiter's lease, so the orphan repair takes the queued arrivals back once their leases lapse,
// and their replays land them - the join runs once, and no task runs again. The test holds the cohort's stripe itself,
// so both branches complete and queue behind it with their steps `completed` and flagged - the stranded shape. Both are
// pure arrivals: one leads their batch, waiting on the stripe, and the other waits in the batch; the replays join it,
// and the batch lands each step at its newest generation.
func TestCohortStripe_AQueueOutlastingItsLeasesIsReplayed(t *testing.T) {
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	g := workflow.NewGraph("Queue")
	g.SetURL("A", "queue/a")
	g.SetURL("B1", "queue/b1")
	g.SetURL("B2", "queue/b2")
	g.SetURL("J", "queue/j")
	g.AddTransitionFanOut("A", "B1", "B2")
	g.AddTransition("B1", "J")
	g.AddTransition("B2", "J")
	g.SetFanIn("J")
	g.AddTransition("J", workflow.End)
	mux.HandleGraph("queue/g", g)
	release := make(chan struct{})
	var started, runsB, runsJ atomic.Int32
	branch := func(ctx context.Context, f *workflow.Flow) error { started.Add(1); <-release; runsB.Add(1); return nil }
	mux.HandleTask("queue/a", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("queue/b1", branch)
	mux.HandleTask("queue/b2", branch)
	mux.HandleTask("queue/j", func(ctx context.Context, f *workflow.Flow) error { runsJ.Add(1); return nil })

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	e.leaseMargin = 200 * time.Millisecond
	assert.Must(assert.NoError(e.Startup(t.Context())))

	fk, err := e.Create(ctx, "queue/g", nil, &workflow.FlowOptions{TimeBudget: time.Second})
	assert.NoError(err)
	assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool { return started.Load() == 2 }), "branches never started")
	shard, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.NoError(err)
	sh, err := e.db.Shard(shard)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	var spawnID int
	assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name='A'", flowID).Scan(&spawnID))

	stripe := &e.cohortLocks[cohortLockStripe(shard, spawnID)]
	assert.True(stripe.lock(time.Time{}))
	close(release)
	queued := "SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND task_name IN ('B1', 'B2') AND status='" + workflow.StatusCompleted + "' AND advancing=1"
	assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool { return enginetest.CountRows(t, e, shard, queued, flowID) == 2 }),
		"the branches never queued on the stripe")
	waitQueued(t, stripe, 1)
	waitBatched(t, stripe, shard, spawnID, 2)

	// Nothing extends a waiter's lease: once both lapse, the orphan repair takes them back, and the replays join the
	// batch still waiting on the stripe.
	lapsed := "SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND task_name IN ('B1', 'B2') AND lease_expires < NOW_UTC()"
	assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool { return enginetest.CountRows(t, e, shard, lapsed, flowID) == 2 }),
		"the queued waiters' leases never lapsed")
	// The replays' claims size their leases from the rows' budgets: a long one keeps them live until the batch lands
	// them, however slowly the test gets there, while the queued arrivals keep the lapsed leases they claimed with.
	_, err = db.ExecContext(ctx, "UPDATE dwarf_steps SET time_budget_ms=? WHERE flow_id=? AND task_name IN ('B1', 'B2')", time.Minute.Milliseconds(), flowID)
	assert.Must(assert.NoError(err))
	e.recoverOrphanedFlows(ctx, db, shard)
	waitBatched(t, stripe, shard, spawnID, 4)

	stripe.unlock()
	awaitCtx, cancel := context.WithTimeout(ctx, 10*time.Second*enginetest.TimeoutScale())
	defer cancel()
	out, err := e.Await(awaitCtx, fk)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}
	assert.Equal(int32(2), runsB.Load(), "a replayed arrival ran its task again")
	assert.Equal(int32(1), runsJ.Load(), "the join did not run exactly once")
	enginetest.AssertInvariants(t, e)
}
