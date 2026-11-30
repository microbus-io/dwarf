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
	"strconv"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/testarossa"
)

// stopsJanitor returns a manual janitor on r's shard running only a stops job of pass, a batch of batch steps a round,
// with an hour's backstop.
func stopsJanitor(t *testing.T, r *rig, pass StopPass, batch int) *Janitor {
	t.Helper()
	d := diagnostics.New()
	d.SetSeams(r.seams)
	j := New(r.shard, d)
	j.AddJob(JobStops, NewStops(pass, time.Hour, batch))
	j.SetManual(true)
	j.Start(t.Context())
	j.Resume()
	t.Cleanup(j.Stop)
	return j
}

// stoppingRoots seeds n open roots asked to stop, oldest first, their work due a second ago.
func stoppingRoots(t *testing.T, r *rig, n int) []int {
	t.Helper()
	roots := seedTrees(t, r.db, n, soloShape)
	if _, err := r.db.ExecContext(t.Context(), "UPDATE dwarf_flows SET status='running', parked=1, unpark_after_ms=1,"+
		" updated_at=DATE_ADD_MILLIS(NOW_UTC(), -1000) WHERE flow_id IN ("+idsSQL(roots)+")"); err != nil {
		t.Fatal(err)
	}
	return roots
}

// TestStops_EveryRootTakesItsTurn pins the probe's rotation: roots past the first page are reached in the same round,
// though the page's roots wait out their backstops.
func TestStops_EveryRootTakesItsTurn(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	r := newRig(t, 30)
	roots := stoppingRoots(t, r, stoppingRootsLimit+6)

	// Every walk ends at once and waits an hour for its backstop.
	turns := map[int]int{}
	j := stopsJanitor(t, r, func(ctx context.Context, root StoppingRoot, walk *StopWalk, budget int) (int, error) {
		turns[root.FlowID]++
		walk.Done = time.Now()
		return 1, nil
	}, 10_000)
	assert.True(j.round(ctx, j.jobs[0]))
	assert.Len(turns, len(roots), "every root has its turn in one round, past the first page")
	for _, id := range roots {
		assert.Equal(1, turns[id], "root %d, once: the second lap finds every walk in its backstop", id)
	}
}

// TestStops_AWalkThatRunsOutTheDeadlineLeavesTheRestTheirTurn pins that a walk spending the batch's whole deadline -
// a statement blocked on a held lock - ends the round there: the roots after it are not passed over on the dead
// context, and the next round gives them their turn rather than the blocked root again.
func TestStops_AWalkThatRunsOutTheDeadlineLeavesTheRestTheirTurn(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	r := newRig(t, 30)
	roots := stoppingRoots(t, r, 2)
	r.shard.SetTimeoutLong(300 * time.Millisecond)
	var turns []int
	j := stopsJanitor(t, r, func(ctx context.Context, root StoppingRoot, walk *StopWalk, budget int) (int, error) {
		if root.FlowID == roots[0] {
			<-ctx.Done() // blocked until the batch's deadline ends it
			return 0, ctx.Err()
		}
		if ctx.Err() == nil { // a pass on a dead context fails at its first statement: no turn
			turns = append(turns, root.FlowID)
		}
		walk.Done = time.Now()
		return 1, nil
	}, 10_000)
	j.round(ctx, j.jobs[0])
	j.round(ctx, j.jobs[0])
	assert.Equal([]int{roots[1]}, turns, "the root after the blocked one has its turn in the next round")
}

// TestStops_ATreeSpendingTheBudgetTakesTurns pins that a round whose budget one tree's walk spends goes on, the next
// round, with the root after it, wrapping past the last, so no root waits behind another's walk for more than a lap.
func TestStops_ATreeSpendingTheBudgetTakesTurns(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	r := newRig(t, 30)
	roots := stoppingRoots(t, r, 3)
	var order []int
	j := stopsJanitor(t, r, func(ctx context.Context, root StoppingRoot, walk *StopWalk, budget int) (int, error) {
		order = append(order, root.FlowID)
		walk.Step++
		return budget, nil
	}, 100)
	for range 4 {
		assert.True(j.round(ctx, j.jobs[0]))
	}
	assert.Equal([]int{roots[0], roots[1], roots[2], roots[0]}, order)
}

// TestStops_ALapEndsWhereItBegan pins the lap's fixed end: roots marked once a lap has begun wait for the next, so the
// lap reaches its end and the older roots their next turn, whatever arrives behind them.
func TestStops_ALapEndsWhereItBegan(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	r := newRig(t, 30)
	roots := stoppingRoots(t, r, 3)
	var order []int
	j := stopsJanitor(t, r, func(ctx context.Context, root StoppingRoot, walk *StopWalk, budget int) (int, error) {
		order = append(order, root.FlowID)
		walk.Step++
		return budget, nil // each walk spends the round
	}, 100)
	assert.True(j.round(ctx, j.jobs[0]))
	later := stoppingRoots(t, r, 2) // marked during the lap
	for range 3 {
		assert.True(j.round(ctx, j.jobs[0]))
	}
	assert.Equal([]int{roots[0], roots[1], roots[2], roots[0]}, order, "the lap ends at %d before the roots marked during it", roots[2])
	for range 4 {
		assert.True(j.round(ctx, j.jobs[0]))
	}
	assert.Equal([]int{roots[1], roots[2], later[0], later[1]}, order[4:], "the next lap takes them in turn")
}

// TestStops_ASmallBudgetStillWalks pins that reading the roots never spends a round's whole budget: a page as large as
// the budget still leaves its first root a walk, and the next round goes on with the root after it - with a batch of
// as many rows as a page holds roots, and with a batch of one.
func TestStops_ASmallBudgetStillWalks(t *testing.T) {
	t.Parallel()
	for _, batch := range []int{stoppingRootsLimit, 1} {
		t.Run(strconv.Itoa(batch), func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			ctx := t.Context()
			r := newRig(t, 30)
			roots := stoppingRoots(t, r, stoppingRootsLimit)
			var order []int
			j := stopsJanitor(t, r, func(ctx context.Context, root StoppingRoot, walk *StopWalk, budget int) (int, error) {
				order = append(order, root.FlowID)
				walk.Step++
				return 1, nil
			}, batch)
			assert.True(j.round(ctx, j.jobs[0]), "the first round walks a root")
			assert.True(j.round(ctx, j.jobs[0]), "and so does the next")
			assert.True(len(order) >= 2 && order[0] == roots[0] && order[len(order)-1] != roots[0], "the next round goes on past the first root: %v", order)
		})
	}
}

// TestStops_AChangedMarkIsWalkedAgainAtOnce pins the backstop's exception: a tree walked to its end waits out the
// backstop while its root's stops and work generation are those its walk began with, and is walked again at once when
// either changed since - work re-armed, or a stop asked - with the walk recording the root as it then stands.
func TestStops_AChangedMarkIsWalkedAgainAtOnce(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	r := newRig(t, 30)
	root := stoppingRoots(t, r, 1)[0]
	var walks []StopWalk
	j := stopsJanitor(t, r, func(ctx context.Context, root StoppingRoot, walk *StopWalk, budget int) (int, error) {
		walks = append(walks, *walk)
		walk.Done = time.Now()
		return 1, nil
	}, 100)
	assert.True(j.round(ctx, j.jobs[0]), "the first walk")
	assert.False(j.round(ctx, j.jobs[0]), "the walk waits out its backstop")
	_, err := r.db.ExecContext(ctx, "UPDATE dwarf_flows SET unpark_seq=unpark_seq+1 WHERE flow_id=?", root)
	assert.Must(assert.NoError(err))
	assert.True(j.round(ctx, j.jobs[0]), "work re-armed is walked again at once")
	assert.False(j.round(ctx, j.jobs[0]))
	_, err = r.db.ExecContext(ctx, "UPDATE dwarf_flows SET parked=3 WHERE flow_id=?", root)
	assert.Must(assert.NoError(err))
	assert.True(j.round(ctx, j.jobs[0]), "a stop asked since is walked again at once")
	if assert.Len(walks, 3) {
		assert.Equal(int64(0), walks[0].Seq)
		assert.Equal(int64(1), walks[1].Seq, "the walk records the generation it began with")
		assert.Equal(3, walks[2].Parked, "and the stops")
	}
}

// TestStops_AStopAskedMidWalkStartsItOver pins that a walk under way starts over when its root's stops change - a
// Terminate asked during a Cancel's walk - recording the new stops, while work re-armed lets it go on.
func TestStops_AStopAskedMidWalkStartsItOver(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	r := newRig(t, 30)
	root := stoppingRoots(t, r, 1)[0]
	var walks []StopWalk
	j := stopsJanitor(t, r, func(ctx context.Context, root StoppingRoot, walk *StopWalk, budget int) (int, error) {
		walks = append(walks, *walk)
		if walk.Flow == 0 {
			walk.Flow = root.FlowID
		}
		walk.Step++ // never done: a wide tree, a page a round
		return budget, nil
	}, 100)
	assert.True(j.round(ctx, j.jobs[0]))
	_, err := r.db.ExecContext(ctx, "UPDATE dwarf_flows SET unpark_seq=unpark_seq+1 WHERE flow_id=?", root)
	assert.Must(assert.NoError(err))
	assert.True(j.round(ctx, j.jobs[0]))
	_, err = r.db.ExecContext(ctx, "UPDATE dwarf_flows SET parked=3 WHERE flow_id=?", root)
	assert.Must(assert.NoError(err))
	assert.True(j.round(ctx, j.jobs[0]))
	if assert.Len(walks, 3) {
		assert.Equal(1, walks[1].Step, "work re-armed lets the walk go on")
		assert.Equal(0, walks[2].Step, "a stop asked since starts it over")
		assert.Equal(0, walks[2].Flow)
		assert.Equal(3, walks[2].Parked, "recording the stops it begins with")
	}
}
