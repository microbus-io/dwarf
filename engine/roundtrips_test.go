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
	"fmt"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// TestRoundTrips_LinearStep measures k, the round trips one linear step makes, by charging every round trip a
// simulated delay and timing linear flows of two lengths: the difference divided by the extra steps cancels the
// fixed costs of creating, completing and awaiting a flow. Opt-in (DWARF_TESTING_MEASURE_K=1), since it is slow by
// design; run it against the database whose k is wanted (SEQUEL_TESTING_DSN).
func TestRoundTrips_LinearStep(t *testing.T) {
	if os.Getenv("DWARF_TESTING_MEASURE_K") == "" {
		t.Skip("set DWARF_TESTING_MEASURE_K=1 to measure")
	}
	assert := testarossa.For(t)
	ctx := context.Background()
	const rtt = 20 * time.Millisecond

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	mux := hosts.NewMux()
	e.SetHost(mux)
	assert.NoError(e.SetWorkers(1))
	assert.Must(assert.NoError(e.Startup(t.Context())))

	run := func(steps int) time.Duration {
		name := "rt/linear" + strconv.Itoa(steps)
		g := workflow.NewGraph("Linear" + strconv.Itoa(steps))
		for i := range steps {
			task := fmt.Sprintf("S%d", i)
			g.SetURL(task, "rt/s")
			if i+1 < steps {
				g.AddTransition(task, fmt.Sprintf("S%d", i+1))
			} else {
				g.AddTransition(task, workflow.End)
			}
		}
		assert.NoError(g.Validate())
		mux.HandleGraph(name, g)
		start := time.Now()
		_, outcome, err := e.Run(ctx, name, nil, nil)
		assert.NoError(err)
		assert.Equal(workflow.StatusCompleted, outcome.Status)
		return time.Since(start)
	}
	mux.HandleTask("rt/s", func(ctx context.Context, f *workflow.Flow) error { return nil })

	run(5) // warm the statement caches on the connections before timing
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	db.SimulateRTT(rtt)
	defer db.SimulateRTT(0)
	// What one simulated round trip really costs: the timer oversleeps by an amount that varies by platform, and
	// dividing by the nominal delay would count the oversleep as extra round trips.
	const probes = 30
	start := time.Now()
	for range probes {
		_, err := db.ExecContext(ctx, "SELECT 1")
		assert.NoError(err)
	}
	perRT := time.Since(start) / probes
	short, long := run(10), run(30)
	k := float64(long-short) / float64(20*perRT)
	t.Logf("driver=%s rtt=%v per-round-trip=%v short=%v long=%v k=%.2f round trips per linear step",
		db.DriverName(), rtt, perRT, short, long, k)
}

// TestRoundTrips_FanInCycle measures the round trips of one fan-out cycle - a source fanning out over two
// elements, the two branch steps (one a plain arrival, one the arrival that resolves the cohort) and the fan-in
// step - the same way TestRoundTrips_LinearStep measures a linear step: chains of cycles of two lengths, the
// difference divided by the extra cycles. Opt-in (DWARF_TESTING_MEASURE_K=1).
func TestRoundTrips_FanInCycle(t *testing.T) {
	if os.Getenv("DWARF_TESTING_MEASURE_K") == "" {
		t.Skip("set DWARF_TESTING_MEASURE_K=1 to measure")
	}
	assert := testarossa.For(t)
	ctx := context.Background()
	const rtt = 20 * time.Millisecond

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	mux := hosts.NewMux()
	e.SetHost(mux)
	assert.NoError(e.SetWorkers(1))
	assert.Must(assert.NoError(e.Startup(t.Context())))

	// Cycle i: Src<i> -forEach-> Work<i> -> Join<i>, and Join<i> is Src<i+1>.
	run := func(cycles int) time.Duration {
		name := "rt/fanin" + strconv.Itoa(cycles)
		g := workflow.NewGraph("FanIn" + strconv.Itoa(cycles))
		for i := range cycles {
			src, work, join := fmt.Sprintf("J%d", i), fmt.Sprintf("W%d", i), fmt.Sprintf("J%d", i+1)
			g.SetURL(src, "rt/s")
			g.SetURL(work, "rt/s")
			g.SetFanIn(join)
			g.AddTransitionForEach(src, work, "items", "n")
			g.AddTransition(work, join)
		}
		g.SetURL(fmt.Sprintf("J%d", cycles), "rt/s")
		g.AddTransition(fmt.Sprintf("J%d", cycles), workflow.End)
		assert.NoError(g.Validate())
		mux.HandleGraph(name, g)
		start := time.Now()
		_, outcome, err := e.Run(ctx, name, map[string]any{"items": []int{1, 2}}, nil)
		assert.NoError(err)
		assert.Equal(workflow.StatusCompleted, outcome.Status)
		return time.Since(start)
	}
	mux.HandleTask("rt/s", func(ctx context.Context, f *workflow.Flow) error { return nil })

	run(3) // warm the statement caches on the connections before timing
	run(9)
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	db.SimulateRTT(rtt)
	defer db.SimulateRTT(0)
	const probes = 30
	start := time.Now()
	for range probes {
		_, err := db.ExecContext(ctx, "SELECT 1")
		assert.NoError(err)
	}
	perRT := time.Since(start) / probes
	short, long := run(3), run(9)
	k := float64(long-short) / float64(6*perRT)
	t.Logf("driver=%s rtt=%v per-round-trip=%v short=%v long=%v k=%.2f round trips per fan-out cycle",
		db.DriverName(), rtt, perRT, short, long, k)
}

// TestRoundTrips_OneStepFlow measures the round trips of a whole one-step flow - its creation, its one step, its
// completion and the caller's await - by timing sequential runs under a simulated delay per round trip. Opt-in
// (DWARF_TESTING_MEASURE_K=1).
func TestRoundTrips_OneStepFlow(t *testing.T) {
	if os.Getenv("DWARF_TESTING_MEASURE_K") == "" {
		t.Skip("set DWARF_TESTING_MEASURE_K=1 to measure")
	}
	assert := testarossa.For(t)
	ctx := context.Background()
	const rtt = 20 * time.Millisecond

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	mux := hosts.NewMux()
	e.SetHost(mux)
	assert.NoError(e.SetWorkers(1))
	assert.Must(assert.NoError(e.Startup(t.Context())))

	g := workflow.NewGraph("One")
	g.SetURL("S", "rt/s")
	g.AddTransition("S", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("rt/one", g)
	mux.HandleTask("rt/s", func(ctx context.Context, f *workflow.Flow) error { return nil })
	run := func(flows int) time.Duration {
		start := time.Now()
		for range flows {
			_, outcome, err := e.Run(ctx, "rt/one", nil, nil)
			assert.NoError(err)
			assert.Equal(workflow.StatusCompleted, outcome.Status)
		}
		return time.Since(start)
	}

	run(10) // warm the statement caches on the connections before timing
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	db.SimulateRTT(rtt)
	defer db.SimulateRTT(0)
	const probes = 30
	start := time.Now()
	for range probes {
		_, err := db.ExecContext(ctx, "SELECT 1")
		assert.NoError(err)
	}
	perRT := time.Since(start) / probes
	const flows = 20
	elapsed := run(flows)
	k := float64(elapsed) / float64(flows*perRT)
	t.Logf("driver=%s rtt=%v per-round-trip=%v elapsed=%v k=%.2f round trips per one-step flow",
		db.DriverName(), rtt, perRT, elapsed, k)
}

// TestRoundTrips_ForkFrame measures the round trips Fork makes per branch of the fan-out the forked step runs inside,
// the way TestRoundTrips_LinearStep measures a step's: forks into frames of two widths, each timed with every round
// trip charged a simulated delay, the difference divided by the extra branches. Opt-in (DWARF_TESTING_MEASURE_K=1).
func TestRoundTrips_ForkFrame(t *testing.T) {
	if os.Getenv("DWARF_TESTING_MEASURE_K") == "" {
		t.Skip("set DWARF_TESTING_MEASURE_K=1 to measure")
	}
	assert := testarossa.For(t)
	ctx := context.Background()
	const rtt = 5 * time.Millisecond

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	mux := hosts.NewMux()
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	g := workflow.NewGraph("ForkFrame")
	g.SetURL("Seed", "rt/seed")
	g.SetURL("Cell", "rt/cell")
	g.SetURL("J", "rt/j")
	g.SetFanIn("J")
	g.AddTransitionForEach("Seed", "Cell", "cells", "cell")
	g.AddTransitionChain("Cell", "J", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("rt/frame", g)
	nothing := func(context.Context, *workflow.Flow) error { return nil }
	mux.HandleTask("rt/seed", nothing)
	mux.HandleTask("rt/j", nothing)
	mux.HandleTask("rt/cell", func(_ context.Context, f *workflow.Flow) error {
		if f.GetInt("cell") == 0 && !f.GetBool("fixed") {
			return errors.New("cell 0 is broken")
		}
		return nil
	})
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()

	// fork runs a fan-out of width branches whose first branch fails, and times a fork at that branch with every round
	// trip charged rtt.
	fork := func(width int) time.Duration {
		cells := make([]int, width)
		for i := range cells {
			cells[i] = i
		}
		flowKey, outcome, err := e.Run(ctx, "rt/frame", map[string]any{"cells": cells}, nil)
		assert.Must(assert.NoError(err))
		assert.Must(assert.Equal(workflow.StatusFailed, outcome.Status))
		steps, err := e.History(ctx, flowKey)
		assert.Must(assert.NoError(err))
		var cellKey string
		for _, s := range steps {
			if s.TaskName == "Cell" && s.Status == workflow.StatusFailed {
				cellKey = s.StepKey
			}
		}
		db.SimulateRTT(rtt)
		start := time.Now()
		forkKey, err := e.Fork(ctx, cellKey, map[string]any{"fixed": true})
		elapsed := time.Since(start)
		db.SimulateRTT(0)
		assert.Must(assert.NoError(err))
		outcome, err = e.Await(ctx, forkKey)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCompleted, outcome.Status)
		return elapsed
	}
	fork(20) // warm the statement caches on the connections before timing

	db.SimulateRTT(rtt)
	const probes = 30
	start := time.Now()
	for range probes {
		_, err := db.ExecContext(ctx, "SELECT 1")
		assert.NoError(err)
	}
	perRT := time.Since(start) / probes
	db.SimulateRTT(0)
	narrow, wide := fork(100), fork(1100)
	k := float64(wide-narrow) / float64(1000*perRT)
	t.Logf("driver=%s rtt=%v per-round-trip=%v narrow=%v wide=%v k=%.2f round trips per branch",
		db.DriverName(), rtt, perRT, narrow, wide, k)
}

// TestRoundTrips_Spawn measures what a forEach spawn costs per branch: spawns of two widths, each timed from the source
// task's return to the first branch's start, the difference divided by the extra branches. The same two widths are
// timed with no delay, for the database's own cost per branch, and with every call charged a simulated delay; what
// the delay adds, divided by what it adds to one call, is the calls per branch. A call is one wire round trip on
// PostgreSQL, SQLite and SQL Server, and on MySQL with interpolateParams; without it, as the test DSNs run, MySQL
// sends a call with arguments as a prepare and an execute, two. The source task turns the delay on, so it is charged
// from the source's completion on; the first branch turns it off. Opt-in (DWARF_TESTING_MEASURE_K=1).
func TestRoundTrips_Spawn(t *testing.T) {
	if os.Getenv("DWARF_TESTING_MEASURE_K") == "" {
		t.Skip("set DWARF_TESTING_MEASURE_K=1 to measure")
	}
	assert := testarossa.For(t)
	ctx := context.Background()
	const rtt = 5 * time.Millisecond

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	mux := hosts.NewMux()
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()

	g := workflow.NewGraph("Spawn")
	g.SetURL("Seed", "rt/seed")
	g.SetURL("Cell", "rt/cell")
	g.SetURL("J", "rt/j")
	g.SetFanIn("J")
	g.AddTransitionForEach("Seed", "Cell", "cells", "cell")
	g.AddTransitionChain("Cell", "J", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("rt/spawn", g)
	var delay, returned, started atomic.Int64
	mux.HandleTask("rt/seed", func(context.Context, *workflow.Flow) error {
		db.SimulateRTT(time.Duration(delay.Load()))
		returned.Store(time.Now().UnixNano())
		return nil
	})
	mux.HandleTask("rt/cell", func(context.Context, *workflow.Flow) error {
		if started.CompareAndSwap(0, time.Now().UnixNano()) {
			db.SimulateRTT(0)
		}
		return nil
	})
	mux.HandleTask("rt/j", func(context.Context, *workflow.Flow) error { return nil })

	spawn := func(width int) time.Duration {
		cells := make([]int, width)
		for i := range cells {
			cells[i] = i
		}
		started.Store(0)
		_, outcome, err := e.Run(ctx, "rt/spawn", map[string]any{"cells": cells}, nil)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCompleted, outcome.Status)
		return time.Duration(started.Load() - returned.Load())
	}
	spawn(200) // warm the statement caches on the connections before timing

	// perRT is what one call costs at a delay: the timer oversleeps by an amount that varies by platform.
	perRT := func(d time.Duration) time.Duration {
		db.SimulateRTT(d)
		defer db.SimulateRTT(0)
		const probes = 30
		start := time.Now()
		for range probes {
			_, err := db.ExecContext(ctx, "SELECT 1")
			assert.NoError(err)
		}
		return time.Since(start) / probes
	}
	const narrowWidth, wideWidth = 100, 2100
	const extra = wideWidth - narrowWidth
	narrow, wide := spawn(narrowWidth), spawn(wideWidth)
	perRT0 := perRT(0)
	delay.Store(int64(rtt))
	perRTDelayed := perRT(rtt)
	narrowDelayed, wideDelayed := spawn(narrowWidth), spawn(wideWidth)
	perBranch := (wide - narrow) / extra
	k := float64((wideDelayed-narrowDelayed)-(wide-narrow)) / float64(extra) / float64(perRTDelayed-perRT0)
	t.Logf("driver=%s per-branch=%v (narrow=%v wide=%v) rtt=%v per-call=%v (undelayed %v) narrow=%v wide=%v k=%.3f calls per branch",
		db.DriverName(), perBranch, narrow, wide, rtt, perRTDelayed, perRT0, narrowDelayed, wideDelayed, k)
}
