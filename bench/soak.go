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

package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/workflow"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// The soak drives a mixed, production-shaped workload against one engine for a fixed duration under a
// create-purge steady state, sampling drift periodically. Unlike the concurrency sweep (which measures
// throughput/latency over short windows), the soak asks a different question: does anything drift or wedge
// over time? It exercises the full operation surface - Create/Run/Await, Interrupt/Resume, Continue, and
// retention (DeleteOnCompletion + a periodic Purge) so the janitor churns - and watches goroutines, heap,
// row counts, and the engine's alarm counters (dwarf_steps_unwedged / dwarf_flows_orphaned /
// dwarf_steps_write_failed must stay at zero).

// soakSample is one periodic drift reading.
type soakSample struct {
	TSec        float64 `json:"tSec"`
	Goroutines  int     `json:"goroutines"`
	HeapAllocMB float64 `json:"heapAllocMB"`
	HeapSysMB   float64 `json:"heapSysMB"`
	Steps       int     `json:"steps"` // live dwarf_steps rows across shards (rowCounts)
	Flows       int     `json:"flows"` // live dwarf_flows rows across shards
	// ArchiveSteps and ArchiveFlows are the rows in every archive day's tables: the retention's side of the steady
	// state, which grows without bound if Purge or the day drops fall behind.
	ArchiveSteps int   `json:"archiveSteps"`
	ArchiveFlows int   `json:"archiveFlows"`
	Unwedged     int64 `json:"unwedged"`     // alarm: must stay 0
	Orphaned     int64 `json:"orphaned"`     // alarm: must stay 0
	WriteFailed  int64 `json:"writeFailed"`  // alarm: must stay 0
	Recovered    int64 `json:"recovered"`    // lease recoveries since soak start (watch)
	WriteRetried int64 `json:"writeRetried"` // transient write retries absorbed (watch)
	// Database-side readings (Postgres only; zero elsewhere): server connection count and the on-disk
	// size of the two dwarf tables including indexes/TOAST - the bloat-under-churn signal row counts
	// cannot show.
	DBConnections int     `json:"dbConnections,omitzero"`
	StepsDiskMB   float64 `json:"stepsDiskMB,omitzero"`
	FlowsDiskMB   float64 `json:"flowsDiskMB,omitzero"`
	// ArchiveStepsDiskMB and ArchiveFlowsDiskMB are the archive day tables' size, every day summed.
	ArchiveStepsDiskMB float64 `json:"archiveStepsDiskMB,omitzero"`
	ArchiveFlowsDiskMB float64 `json:"archiveFlowsDiskMB,omitzero"`
	// CollectionFailed says a reading in this sample failed - the counters (now or at the soak's start) or the
	// row count - so its alarms read 0 for want of a reading, not because nothing fired. On the final sample
	// it invalidates the soak.
	CollectionFailed bool `json:"collectionFailed,omitzero"`
}

// soakReport is the soak's artifact section.
type soakReport struct {
	DurationSec float64          `json:"durationSec"`
	Concurrency int              `json:"concurrency"`
	Ops         map[string]int64 `json:"ops"`      // per operation-type success count
	OpErrors    map[string]int64 `json:"opErrors"` // per operation-type error count
	Purged      int64            `json:"purged"`   // roots removed by the periodic retention sweep
	// SweepErrors counts the retention sweep's failed ListClosed and Purge calls.
	SweepErrors   int64            `json:"sweepErrors"`
	Samples       []soakSample     `json:"samples"`
	FinalCounters map[string]int64 `json:"finalCounters"` // all dwarf_* deltas over the soak; empty if a collection failed
	// Stalled says why the watchdog ended the soak early, or is empty.
	Stalled string `json:"stalled,omitzero"`
}

// runSoak runs the soak for dur with k concurrent submitters round-robined across the replicas, sampling
// every sampleEvery. k=0 is drain/observe mode: no submitters, just the engines recovering and reaping
// whatever the database already holds - the post-crash verification shape. The interrupt graph is
// registered by registerWorkloads, so nothing mutates the shared registry after the engines start.
func runSoak(ctx context.Context, engines []*engine.Engine, readers []*sdkmetric.ManualReader,
	dbs *dbStatsSampler, pick func() *workload, k int, dur, sampleEvery time.Duration) *soakReport {

	var (
		stop       atomic.Bool
		inFlight   atomic.Int64
		opMu       sync.Mutex
		ops        = map[string]int64{}
		opErrs     = map[string]int64{}
		purged     atomic.Int64
		sweepErrs  atomic.Int64
		submitters sync.WaitGroup
	)
	record := func(name string, err error) {
		inFlight.Add(-1)
		opMu.Lock()
		if err != nil {
			opErrs[name]++
		} else {
			ops[name]++
		}
		opMu.Unlock()
	}

	// Submitters: each is pinned to one replica (a client behind a load balancer) and loops picking a
	// weighted-random operation until stopped. Disposable flows dominate (the create-complete-reap steady
	// state); slices of interrupt/resume, continue-chain, and fork exercise the parked-step, continue, and
	// clone paths. Execution still distributes cluster-wide because any replica can claim any pending
	// step. k=0 spawns no submitters (drain/observe mode).
	for i := range k {
		eng := engines[i%len(engines)]
		submitters.Go(func() {
			for !stop.Load() {
				inFlight.Add(1) // record takes it back
				switch r := rand.IntN(100); {
				case r < 74:
					record("disposable", runDisposable(ctx, eng, pick))
				case r < 86:
					record("interruptResume", runInterruptResume(ctx, eng, "bench/interrupt"))
				case r < 96:
					record("continueChain", runContinueChain(ctx, eng))
				default:
					record("forkChain", runForkChain(ctx, eng))
				}
			}
		})
	}

	// Retention sweep: ListClosed a page of flows (the cross-shard read path under load), then Purge
	// completed non-disposable flows (continue chains, fork sources) once they age past the grace
	// window, so their rows don't grow unbounded and the operator-driven Purge path is exercised
	// alongside the DeleteOnCompletion deletions.
	stopCh := make(chan struct{})
	var sweeper sync.WaitGroup
	sweeper.Go(func() {
		t := time.NewTicker(60 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-t.C:
				pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
				if _, err := engines[0].ListClosed(pctx, workflow.Query{FromTime: time.Now().Add(-time.Hour), ToTime: time.Now().Add(time.Hour), Limit: 100}); err != nil {
					sweepErrs.Add(1)
					fmt.Println("soak: retention sweep ListClosed:", err)
				}
				n, _, err := engines[0].Purge(pctx, workflow.Query{Status: workflow.StatusCompleted,
					FromTime: time.Now().Add(-30 * 24 * time.Hour), ToTime: time.Now().Add(-90 * time.Second), Limit: 4096})
				cancel()
				if err != nil {
					sweepErrs.Add(1)
					fmt.Println("soak: retention sweep Purge:", err)
				} else {
					purged.Add(int64(n))
				}
			}
		}
	})

	watch := watchProgress(ctx, engines, readers, inFlight.Load)
	defer watch.stop()
	report := &soakReport{Concurrency: k}
	base := collectAllCounters(readers)
	start := time.Now()
	takeSample := func() {
		s := soakSampleNow(ctx, engines[0], readers, dbs, base, start)
		report.Samples = append(report.Samples, s)
		fmt.Printf("%-6.0f %8d %9.1f %9.1f %8d %8d %7d %8.1f %8.1f %9d %9d %8d %8d\n",
			s.TSec, s.Goroutines, s.HeapAllocMB, s.HeapSysMB, s.Steps, s.Flows,
			s.DBConnections, s.StepsDiskMB, s.FlowsDiskMB,
			s.Unwedged, s.Orphaned, s.Recovered, s.WriteRetried)
	}

	fmt.Printf("%-6s %8s %9s %9s %8s %8s %7s %8s %8s %9s %9s %8s %8s\n",
		"t(s)", "gorout", "heapMB", "heapSysMB", "steps", "flows", "dbconn", "stepsMB", "flowsMB", "unwedged", "orphaned", "recov", "wretry")
	sampler := time.NewTicker(sampleEvery)
	deadline := time.After(dur)
loop:
	for {
		select {
		case <-sampler.C:
			takeSample()
		case <-deadline:
			break loop
		case <-watch.stalled:
			break loop
		}
	}
	sampler.Stop()

	stop.Store(true)
	close(stopCh)
	// A submitter or the sweeper stuck on a hung engine may never return, so the wait gives up when the
	// watchdog fires.
	watch.await(func() {
		submitters.Wait()
		sweeper.Wait()
	})
	watch.stop()
	if report.Stalled = watch.reason(); report.Stalled != "" {
		fmt.Println("STALLED:", report.Stalled)
	}

	takeSample() // final reading after the load drains
	report.DurationSec = time.Since(start).Seconds()
	report.Purged = purged.Load()
	report.SweepErrors = sweepErrs.Load()
	report.Ops = ops
	report.OpErrors = opErrs
	if final := collectAllCounters(readers); base != nil && final != nil {
		report.FinalCounters = counterDeltas(base, final)
	}
	return report
}

// runDisposable creates and awaits one mixed-shape flow marked DeleteOnCompletion (the janitor removes it
// after the grace window), occasionally reading its outcome back via Snapshot during that window. Each
// flow carries a fuzzed extra payload - random size (0..8KB) and content - so state rows vary realistically
// rather than repeating one fixed shape.
func runDisposable(ctx context.Context, eng *engine.Engine, pick func() *workload) error {
	w := pick()
	state := w.initialState()
	if state == nil {
		state = map[string]any{}
	}
	state["fuzz"] = randAlnum(rand.IntN(8 << 10))
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	key, out, err := eng.Run(cctx, w.graphURL, state, &workflow.FlowOptions{DeleteOnCompletion: true})
	if err != nil {
		return err
	}
	if out.Status != workflow.StatusCompleted {
		return fmt.Errorf("disposable ended %s", out.Status)
	}
	if rand.IntN(5) == 0 {
		if _, err := eng.Snapshot(cctx, key); err != nil {
			return err
		}
	}
	return nil
}

// runForkChain runs a linear flow to completion, then forks it from a mid step (via History) and awaits
// the fork - the clone path under load. Both flows are non-disposable; the retention sweep purges them.
func runForkChain(ctx context.Context, eng *engine.Engine) error {
	cctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	key, out, err := eng.Run(cctx, "bench/linear", nil, nil)
	if err != nil {
		return err
	}
	if out.Status != workflow.StatusCompleted {
		return fmt.Errorf("fork source ended %s", out.Status)
	}
	hist, err := eng.History(cctx, key)
	if err != nil {
		return err
	}
	if len(hist) == 0 {
		return fmt.Errorf("fork source has empty history")
	}
	fkey, err := eng.Fork(cctx, hist[len(hist)/2].StepKey, map[string]any{"forked": true}, nil)
	if err != nil {
		return err
	}
	fout, err := eng.Await(cctx, fkey)
	if err != nil {
		return err
	}
	if fout.Status != workflow.StatusCompleted {
		return fmt.Errorf("fork ended %s", fout.Status)
	}
	return nil
}

// randAlnum returns n random alphanumeric bytes (incompressible enough to keep byte counts honest, and
// JSON-escape-free so the stored size matches).
func randAlnum(n int) string {
	const alnum = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, n)
	for i := range b {
		b[i] = alnum[rand.IntN(len(alnum))]
	}
	return string(b)
}

// runInterruptResume creates a flow that interrupts at its entry gate, awaits the interrupted state,
// resumes it, and awaits completion - exercising the park/resume path under load.
func runInterruptResume(ctx context.Context, eng *engine.Engine, url string) error {
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	key, err := eng.Create(cctx, url, nil, &workflow.FlowOptions{DeleteOnCompletion: true})
	if err != nil {
		return err
	}
	out, err := eng.Await(cctx, key)
	if err != nil {
		return err
	}
	if out.Status != workflow.StatusInterrupted {
		return fmt.Errorf("expected interrupted, got %s", out.Status)
	}
	if err := eng.Resume(cctx, key, "gate", nil); err != nil {
		return err
	}
	out, err = eng.Await(cctx, key)
	if err != nil {
		return err
	}
	if out.Status != workflow.StatusCompleted {
		return fmt.Errorf("post-resume ended %s", out.Status)
	}
	return nil
}

// runContinueChain runs a linear flow, reads its History, then continues it two more turns, each from the
// last - exercising Continue and the History reader. These flows are not disposable; the retention sweep
// purges them once they age.
func runContinueChain(ctx context.Context, eng *engine.Engine) error {
	cctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	key, out, err := eng.Run(cctx, "bench/linear", nil, nil)
	if err != nil {
		return err
	}
	if out.Status != workflow.StatusCompleted {
		return fmt.Errorf("continue turn 0 ended %s", out.Status)
	}
	if _, err := eng.History(cctx, key); err != nil {
		return err
	}
	for turn := range 2 {
		nk, err := eng.Continue(cctx, key, map[string]any{"turn": turn}, nil)
		if err != nil {
			return err
		}
		out, err := eng.Await(cctx, nk)
		if err != nil {
			return err
		}
		if out.Status != workflow.StatusCompleted {
			return fmt.Errorf("continue turn %d ended %s", turn+1, out.Status)
		}
		key = nk
	}
	return nil
}

// soakSampleNow reads the current drift indicators: goroutines and heap from the Go runtime, live row
// counts (rowCounts), and the alarm/watch counter deltas since the soak began.
func soakSampleNow(ctx context.Context, eng *engine.Engine, readers []*sdkmetric.ManualReader,
	dbs *dbStatsSampler, base map[string]int64, start time.Time) soakSample {

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	cur := collectAllCounters(readers)
	dbst := dbs.sample(ctx)

	steps, flows, rerr := rowCounts(ctx, eng, false)
	allSteps, allFlows, aerr := rowCounts(ctx, eng, true)

	return soakSample{
		TSec:               time.Since(start).Seconds(),
		Goroutines:         runtime.NumGoroutine(),
		HeapAllocMB:        float64(ms.HeapAlloc) / (1 << 20),
		HeapSysMB:          float64(ms.HeapSys) / (1 << 20),
		Steps:              steps,
		Flows:              flows,
		ArchiveSteps:       max(0, allSteps-steps),
		ArchiveFlows:       max(0, allFlows-flows),
		Unwedged:           cur["dwarf_steps_unwedged"] - base["dwarf_steps_unwedged"],
		Orphaned:           cur["dwarf_flows_orphaned"] - base["dwarf_flows_orphaned"],
		WriteFailed:        cur["dwarf_steps_write_failed"] - base["dwarf_steps_write_failed"],
		Recovered:          cur["dwarf_steps_recovered"] - base["dwarf_steps_recovered"],
		WriteRetried:       cur["dwarf_steps_write_retried"] - base["dwarf_steps_write_retried"],
		DBConnections:      dbst.Connections,
		StepsDiskMB:        float64(dbst.StepsBytes) / (1 << 20),
		FlowsDiskMB:        float64(dbst.FlowsBytes) / (1 << 20),
		ArchiveStepsDiskMB: float64(dbst.ArchiveStepsBytes) / (1 << 20),
		ArchiveFlowsDiskMB: float64(dbst.ArchiveFlowsBytes) / (1 << 20),
		CollectionFailed:   base == nil || cur == nil || rerr != nil || aerr != nil,
	}
}
