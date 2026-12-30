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
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// TestChaosSoak mechanizes hunting for the lease-fence and lifecycle-race bug class: it
// runs a mixed workload of three graph shapes while a chaos goroutine fires random lifecycle operations
// (Terminate/Resume/Snapshot/History/Fork/Delete/duplicate work doorbell) at random flows, then drives every
// flow to terminal and asserts (a) nothing wedged - every Await returns - (b) the structural invariants
// are clean, and (c) the dwarf_steps_unwedged "latent bug" alarm never fired. The RNG seed is logged so a
// failure reproduces (DWARF_TESTING_SOAK_SEED overrides it).
func TestChaosSoak(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	seed := int64(20260703)
	if s := os.Getenv("DWARF_TESTING_SOAK_SEED"); s != "" {
		if v, err := strconv.ParseInt(s, 10, 64); err == nil {
			seed = v
		}
	}
	t.Logf("chaos soak seed=%d (set DWARF_TESTING_SOAK_SEED to reproduce)", seed)
	rng := rand.New(rand.NewSource(seed))
	var rngMu sync.Mutex
	roll := func(n int) int { rngMu.Lock(); defer rngMu.Unlock(); return rng.Intn(n) }

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	mux := hosts.NewMux()
	registerChaosGraphs(t, mux)

	eng := NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	assert.NoError(eng.SetMaxWorkers(8))
	eng.SetHost(mux)
	eng.SetMeterProvider(mp)
	assert.MustNoError(eng.Startup(t.Context()))

	// Shapes: (a) linear, (b) fan-out+fan-in, (c) parent+subgraph child with a random interrupt/retry.
	shapes := []struct {
		url   string
		state func() map[string]any
	}{
		{"chaossoak.verify:428/linear", func() map[string]any { return nil }},
		{"chaossoak.verify:428/fanout", func() map[string]any { return nil }},
		{"chaossoak.verify:428/parent", func() map[string]any { return map[string]any{"mode": roll(2)} }},
	}

	const flows = 40
	var mu sync.Mutex
	live := make([]string, 0, flows) // every flow/step-bearing key we may act on (roots + forks)
	stepKeys := make([]string, 0)    // step keys seen, for Fork chaos
	addFlow := func(k string) { mu.Lock(); live = append(live, k); mu.Unlock() }
	randFlow := func() string {
		mu.Lock()
		defer mu.Unlock()
		if len(live) == 0 {
			return ""
		}
		return live[roll(len(live))]
	}
	randStep := func() string {
		mu.Lock()
		defer mu.Unlock()
		if len(stepKeys) == 0 {
			return ""
		}
		return stepKeys[roll(len(stepKeys))]
	}
	recordSteps := func(flowKey string) {
		hist, err := eng.History(ctx, flowKey)
		if err != nil {
			return
		}
		mu.Lock()
		for _, s := range hist {
			if s.StepKey != "" {
				stepKeys = append(stepKeys, s.StepKey)
			}
		}
		mu.Unlock()
	}

	for i := range flows {
		sh := shapes[i%len(shapes)]
		k, err := eng.Create(ctx, sh.url, sh.state(), nil)
		if !assert.NoError(err) {
			return
		}
		addFlow(k)
	}

	// Chaos: fire random operations for a fixed window. All errors are legitimate outcomes under chaos.
	stop := make(chan struct{})
	var chaosWG sync.WaitGroup
	for range 2 {
		chaosWG.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				k := randFlow()
				if k != "" {
					switch roll(8) {
					case 0:
						_ = eng.Terminate(ctx, k, "chaos")
					case 1:
						_ = enginetest.ResumeOnly(ctx, eng, k, map[string]any{"chaos": true})
					case 2:
						_, _ = eng.Snapshot(ctx, k)
					case 3:
						recordSteps(k)
					case 4:
						if sk := randStep(); sk != "" {
							if fk, err := eng.Fork(ctx, sk, nil, nil); err == nil {
								addFlow(fk)
							}
						}
					case 5:
						_ = eng.Delete(ctx, k)
					case 6:
						chaosEnqueue(ctx, eng, k)
					case 7:
						_, _ = eng.History(ctx, k)
					}
				}
				time.Sleep(time.Duration(roll(3)+1) * time.Millisecond)
			}
		})
	}

	time.Sleep(4 * time.Second)
	close(stop)
	chaosWG.Wait()

	// Drive every known flow to terminal: Terminate stops anything still running/interrupted, its tree drained by the
	// janitors, then Await must return for each - a timeout is a
	// wedge and fails the test. Errors (404 on a genuinely-gone flow, 400 on a fork's subgraph step key that
	// never became a root) are legitimate.
	mu.Lock()
	all := append([]string(nil), live...)
	mu.Unlock()
	for _, k := range all {
		_ = eng.Terminate(ctx, k, "drain")
	}
	// A final live-tables sweep catches any open root not in `live` (e.g. a subgraph child promoted nowhere).
	for _, st := range []string{workflow.StatusRunning, workflow.StatusInterrupted} {
		summaries, err := enginetest.ListAll(ctx, eng, workflow.Query{Status: st, Limit: 200})
		if err == nil {
			for _, s := range summaries {
				_ = eng.Terminate(ctx, s.FlowKey, "drain")
			}
		}
	}
	drainSoak(t, eng, all)
	for _, k := range all {
		awaitCtx, cancel := context.WithTimeout(ctx, 60*time.Second*enginetest.TimeoutScale())
		_, err := eng.Await(awaitCtx, k)
		cancel()
		if err != nil && !soakKeyGone(err) {
			// A 408 is an Await that ran out of time: the flow never stopped, a wedge.
			t.Errorf("Await(%s) did not return a stopped flow: %v", k, err)
		}
	}

	// The workload has quiesced: the structural invariants must be clean.
	enginetest.AssertInvariants(t, eng)

	// The always-on wedge alarm must never have fired - a nonzero value means a latent bug let a step wedge.
	var rm metricdata.ResourceMetrics
	if assert.NoError(reader.Collect(ctx, &rm)) {
		unwedged, ok := sumCounter(rm, "dwarf_steps_unwedged", "", "")
		if ok {
			assert.Equal(int64(0), unwedged, "dwarf_steps_unwedged fired: a step wedged")
		}
	}
}

// chaosEnqueue rings a duplicate/possibly-stale LOCAL work doorbell for one of the flow's steps,
// exercising the documented idempotency of a candidate hint: the cache holds hints, never ownership, so
// re-offering a step that is already running, completed or gone must be absorbed by the claim CAS.
func chaosEnqueue(ctx context.Context, eng *Engine, flowKey string) {
	shardNum, _, flowID, _, err := keys.ParseFlowKey(flowKey)
	if err != nil {
		return
	}
	sh, err := eng.db.Shard(shardNum)
	if err != nil {
		return
	}
	db := sh.DB()
	var stepID int
	if err := db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? ORDER BY step_id LIMIT_OFFSET(1, 0)", flowID).Scan(&stepID); err != nil {
		return
	}
	eng.enqueueStep(ctx, shardNum, stepID)
}

// registerChaosGraphs registers the three workload shapes and their tasks on the mux.
func registerChaosGraphs(t *testing.T, mux *hosts.Mux) {
	t.Helper()
	assert := testarossa.For(t)

	// (a) linear 4-task chain.
	lin := workflow.NewGraph("Linear")
	for _, n := range []string{"A", "B", "C", "D"} {
		lin.SetURL(n, "chaossoak.verify:428/lin-"+n)
	}
	lin.AddTransitionChain("A", "B", "C", "D", workflow.End)
	assert.NoError(lin.Validate())
	mux.HandleGraph("chaossoak.verify:428/linear", lin)
	for _, n := range []string{"A", "B", "C", "D"} {
		mux.HandleTask("chaossoak.verify:428/lin-"+n, func(ctx context.Context, f *workflow.Flow) error { return nil })
	}

	// (b) fan-out 3 branches -> fan-in J with an append reducer.
	fan := workflow.NewGraph("FanOut")
	fan.SetURL("S", "chaossoak.verify:428/fan-s")
	for _, n := range []string{"P", "Q", "R"} {
		fan.SetURL(n, "chaossoak.verify:428/fan-"+n)
	}
	fan.SetURL("J", "chaossoak.verify:428/fan-j")
	fan.SetFanIn("J")
	fan.SetReducer("log", workflow.ReducerAppend)
	fan.AddTransition("S", "P")
	fan.AddTransition("S", "Q")
	fan.AddTransition("S", "R")
	fan.AddTransition("P", "J")
	fan.AddTransition("Q", "J")
	fan.AddTransition("R", "J")
	fan.AddTransition("J", workflow.End)
	assert.NoError(fan.Validate())
	mux.HandleGraph("chaossoak.verify:428/fanout", fan)
	mux.HandleTask("chaossoak.verify:428/fan-s", func(ctx context.Context, f *workflow.Flow) error { return nil })
	for _, n := range []string{"P", "Q", "R"} {
		branch := n
		mux.HandleTask("chaossoak.verify:428/fan-"+n, func(ctx context.Context, f *workflow.Flow) error {
			f.SetStrings("log", []string{branch})
			return nil
		})
	}
	mux.HandleTask("chaossoak.verify:428/fan-j", func(ctx context.Context, f *workflow.Flow) error { return nil })

	// (c) parent + subgraph child; the child's middle task interrupts (mode 0) or retries once (mode 1).
	parent := workflow.NewGraph("Parent")
	parent.SetURL("P0", "chaossoak.verify:428/parent-p0")
	parent.AddTransition("P0", workflow.End)
	assert.NoError(parent.Validate())
	mux.HandleGraph("chaossoak.verify:428/parent", parent)
	mux.HandleTask("chaossoak.verify:428/parent-p0", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("chaossoak.verify:428/child", map[string]any{"mode": f.GetInt("mode")}, nil)
		if yield || err != nil {
			return err
		}
		return nil
	})

	child := workflow.NewGraph("Child")
	child.SetURL("CA", "chaossoak.verify:428/child-ca")
	child.SetURL("CB", "chaossoak.verify:428/child-cb")
	child.SetURL("CC", "chaossoak.verify:428/child-cc")
	child.AddTransitionChain("CA", "CB", "CC", workflow.End)
	assert.NoError(child.Validate())
	mux.HandleGraph("chaossoak.verify:428/child", child)
	mux.HandleTask("chaossoak.verify:428/child-ca", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("chaossoak.verify:428/child-cb", func(ctx context.Context, f *workflow.Flow) error {
		if f.GetInt("mode") == 0 {
			yield, err := f.Interrupt("", nil, nil) // mode 0: park for external input
			if yield || err != nil {
				return err
			}
			return nil
		}
		if f.Attempt() == 0 { // mode 1: retry exactly once
			f.Retry(20*time.Millisecond, 2, time.Second, 0, time.Minute)
			return nil
		}
		return nil
	})
	mux.HandleTask("chaossoak.verify:428/child-cc", func(ctx context.Context, f *workflow.Flow) error { return nil })
}

// TestChaosSoak_Faults layers random test-only fault injection over the chaos soak: alongside the
// random lifecycle operations (Terminate/Resume/Fork/Delete/doorbell) a fault goroutine continuously arms
// random recovery faults - transition/completion-commit failures, lock contention, stale-lease zombie writes,
// dropped wakes, a refiller scan error (and, under longsoak, a mid-tree janitor abort)
// - scoped to random live task names. This exercises *recovery interacting with chaos*, the surface where the
// sharpest residue bugs hide (deferred-deletion and lease-fence races).
//
// The faults are all cleared before the drain, so termination is deterministic: after draining every flow to
// terminal, the same asserts as the fault-free soak must hold - every Await returns (no permanent wedge), the
// structural invariants are clean, and the always-on dwarf_steps_unwedged alarm reads zero. The alarm stays a
// meaningful zero because the wedge sweep keeps its default 5m age guard through the window, and no fault here
// wedges a park: a lost revive or delivery leaves a caller parked on its closed child, which a Terminate's drain
// leaves to the wedge sweep, and TestTerminateDrain_ALostDeliveryIsTheWedgeSweeps pins that repair. Seed is logged (DWARF_TESTING_SOAK_SEED overrides); DWARF_TESTING_LONGSOAK=1 lengthens the window
// and raises fault density.
func TestChaosSoak_Faults(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	longsoak := os.Getenv("DWARF_TESTING_LONGSOAK") != ""

	seed := int64(20260704)
	if s := os.Getenv("DWARF_TESTING_SOAK_SEED"); s != "" {
		if v, err := strconv.ParseInt(s, 10, 64); err == nil {
			seed = v
		}
	}
	t.Logf("fault chaos soak seed=%d longsoak=%v (set DWARF_TESTING_SOAK_SEED to reproduce, DWARF_TESTING_LONGSOAK=1 for the heavy run)", seed, longsoak)
	rng := newLockedRNG(seed)

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	mux := hosts.NewMux()
	registerChaosGraphs(t, mux)

	eng := NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	assert.NoError(eng.SetMaxWorkers(8))
	eng.SetHost(mux)
	eng.SetMeterProvider(mp)
	assert.MustNoError(eng.Startup(t.Context()))

	shapes := []string{
		"chaossoak.verify:428/linear",
		"chaossoak.verify:428/fanout",
		"chaossoak.verify:428/parent",
	}

	flows := 40
	window := 4 * time.Second
	faultInterval := 40 * time.Millisecond
	if longsoak {
		flows = 60
		window = 25 * time.Second
		faultInterval = 12 * time.Millisecond
	}

	var mu sync.Mutex
	live := make([]string, 0, flows)
	stepKeys := make([]string, 0)
	addFlow := func(k string) { mu.Lock(); live = append(live, k); mu.Unlock() }
	randFlow := func() string {
		mu.Lock()
		defer mu.Unlock()
		if len(live) == 0 {
			return ""
		}
		return live[rng.intn(len(live))]
	}
	randStep := func() string {
		mu.Lock()
		defer mu.Unlock()
		if len(stepKeys) == 0 {
			return ""
		}
		return stepKeys[rng.intn(len(stepKeys))]
	}
	recordSteps := func(flowKey string) {
		hist, err := eng.History(ctx, flowKey)
		if err != nil {
			return
		}
		mu.Lock()
		for _, s := range hist {
			if s.StepKey != "" {
				stepKeys = append(stepKeys, s.StepKey)
			}
		}
		mu.Unlock()
	}

	for i := range flows {
		var st map[string]any
		url := shapes[i%len(shapes)]
		if url == "chaossoak.verify:428/parent" {
			st = map[string]any{"mode": rng.intn(2)}
		}
		k, err := eng.Create(ctx, url, st, nil)
		if !assert.NoError(err) {
			return
		}
		addFlow(k)
	}

	// The fault repertoire: task-scoped commit/lease faults + process-wide wake/revive/scan faults. reapMidTree
	// is longsoak-only (test mode runs the janitors only on a drain, so it rarely fires in the short window anyway).
	type faultSpec struct {
		name   string
		scoped bool // append a random task node name as the scope
	}
	faultSpecs := []faultSpec{
		{diagnostics.FaultTransitionCommit, true},
		{diagnostics.FaultContention, true},
		{diagnostics.FaultLeaseStaleWrite, true},
		{diagnostics.FaultCompleteFlowCommit, false},
		{diagnostics.FaultDropSignalStop, false},
		{diagnostics.FaultDropDoorbell, false},
		{diagnostics.FaultRefillScanErr, false},
	}
	if longsoak {
		faultSpecs = append(faultSpecs, faultSpec{diagnostics.FaultReapMidTree, false})
	}
	// The graph-node names across the three chaos shapes (the scope for task-scoped faults).
	taskNodes := []string{"A", "B", "C", "D", "S", "P", "Q", "R", "J", "P0", "CA", "CB", "CC"}

	var armedMu sync.Mutex
	armed := map[string]bool{} // every name armed, scope joined, so the drain withdraws each
	armRandomFault := func() {
		fs := faultSpecs[rng.intn(len(faultSpecs))]
		name := fs.name
		if fs.scoped {
			name = diagnostics.Join(fs.name, taskNodes[rng.intn(len(taskNodes))])
		}
		armedMu.Lock()
		eng.diags.Seams().Inject(name)
		armed[name] = true
		armedMu.Unlock()
	}

	stop := make(chan struct{})
	var chaosWG sync.WaitGroup

	// Two lifecycle-chaos goroutines (as in the fault-free soak).
	for range 2 {
		chaosWG.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				k := randFlow()
				if k != "" {
					// Bound every chaos op: under the heavy fault contention a stuck engine call must fail fast,
					// never block this goroutine (and thus chaosWG.Wait) indefinitely. An op erroring on the
					// deadline is a legitimate chaos outcome, so all returns are discarded as elsewhere.
					opCtx, opCancel := context.WithTimeout(ctx, 15*time.Second)
					switch rng.intn(8) {
					case 0:
						_ = eng.Terminate(opCtx, k, "chaos")
					case 1:
						_ = enginetest.ResumeOnly(opCtx, eng, k, map[string]any{"chaos": true})
					case 2:
						_, _ = eng.Snapshot(opCtx, k)
					case 3:
						recordSteps(k)
					case 4:
						if sk := randStep(); sk != "" {
							if fk, err := eng.Fork(opCtx, sk, nil, nil); err == nil {
								addFlow(fk)
							}
						}
					case 5:
						_ = eng.Delete(opCtx, k)
					case 6:
						chaosEnqueue(opCtx, eng, k)
					case 7:
						_, _ = eng.History(opCtx, k)
					}
					opCancel()
				}
				time.Sleep(time.Duration(rng.intn(3)+1) * time.Millisecond)
			}
		})
	}

	// One fault-arming goroutine, running throughout the chaos window.
	chaosWG.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			armRandomFault()
			time.Sleep(faultInterval)
		}
	})

	time.Sleep(window)
	close(stop)
	chaosWG.Wait()

	// Disarm every fault before draining, so termination is deterministic (no leftover fault fires mid-drain).
	armedMu.Lock()
	tripped := 0
	for name := range armed {
		tripped += eng.diags.Seams().Trips(name)
	}
	assert.True(tripped > 0, "no armed fault tripped: the soak ran fault-free")
	for name := range armed {
		eng.diags.Seams().Withdraw(name)
	}
	armedMu.Unlock()

	// Drive every known flow to terminal, then assert each Await returns (a timeout is a wedge).
	mu.Lock()
	all := append([]string(nil), live...)
	mu.Unlock()
	for _, k := range all {
		_ = eng.Terminate(ctx, k, "drain")
	}
	// A live-tables sweep catches any open root not in `live`.
	for _, st := range []string{workflow.StatusRunning, workflow.StatusInterrupted} {
		summaries, err := enginetest.ListAll(ctx, eng, workflow.Query{Status: st, Limit: 200})
		if err == nil {
			for _, s := range summaries {
				_ = eng.Terminate(ctx, s.FlowKey, "drain")
			}
		}
	}
	drainSoak(t, eng, all)
	for _, k := range all {
		awaitCtx, cancel := context.WithTimeout(ctx, 60*time.Second*enginetest.TimeoutScale())
		_, err := eng.Await(awaitCtx, k)
		cancel()
		if err != nil && !soakKeyGone(err) {
			t.Errorf("Await(%s) did not return a stopped flow: %v", k, err)
		}
	}

	// The workload has quiesced: structural invariants clean and the wedge alarm silent.
	enginetest.AssertInvariants(t, eng)
	var rm metricdata.ResourceMetrics
	if assert.NoError(reader.Collect(ctx, &rm)) {
		if unwedged, ok := sumCounter(rm, "dwarf_steps_unwedged", "", ""); ok {
			assert.Equal(int64(0), unwedged, "dwarf_steps_unwedged fired: a fault drove a step into a genuinely-wedged state the drain missed")
		}
	}
}

// drainSoak drives the janitors until every flow of keys has stopped, and ends the test naming the flows still open
// once a minute has passed - each Await after it would otherwise wait out its own minute on them: a Terminate's tree closes once the stops job has woken what dispatch would not reach, and
// the soak's janitors run only when driven, each drain within the minute. It runs the wedge sweep with no age guard as
// well, so a wedged park - which no fault here makes - is repaired and counted by the alarm the soak reads, where its
// 5m guard would hold the drain past its minute. A caller parked on a closed child is never a passing state: the
// child's close settles its caller in the same transaction.
func drainSoak(t *testing.T, eng *Engine, keys []string) {
	t.Helper()
	deadline := time.Now().Add(time.Minute * enginetest.TimeoutScale())
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	for {
		eng.drainJanitors(ctx)
		for _, shard := range eng.db.Indices() {
			if sh, err := eng.db.Shard(shard); err == nil {
				_ = eng.recoverWedgedSubgraphParks(ctx, sh.DB(), shard, 0)
			}
		}
		var open []string
		for _, k := range keys {
			out, err := eng.Snapshot(ctx, k)
			if err != nil && soakKeyGone(err) || err == nil && out.Stopped() {
				continue
			}
			open = append(open, k) // open, or not read: a read the deadline ended, or one that failed
		}
		if len(open) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d flows never drained, among them %v", len(open), open[:min(len(open), 8)])
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// soakKeyGone reports whether an Await's error is one a drained soak expects: a 404 for a flow a Delete removed, a 400
// for a key that names no root.
func soakKeyGone(err error) bool {
	code := errors.StatusCode(err)
	return code == http.StatusNotFound || code == http.StatusBadRequest
}

// lockedRNG is a tiny mutex-guarded RNG so the lifecycle- and fault-chaos goroutines share one seeded stream
// (reproducible under a fixed DWARF_TESTING_SOAK_SEED).
type lockedRNG struct {
	mu  sync.Mutex
	src *rand.Rand
}

func newLockedRNG(seed int64) *lockedRNG { return &lockedRNG{src: rand.New(rand.NewSource(seed))} }
func (r *lockedRNG) intn(n int) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.src.Intn(n)
}
