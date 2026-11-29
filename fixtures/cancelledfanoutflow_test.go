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

package fixtures

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

func TestCancelledfanoutflow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()

	graph := workflow.NewGraph("CancelledFanOut")
	graph.SetURL("Source", "cancelledfanoutflow.verify:428/source")
	graph.SetURL("A", "cancelledfanoutflow.verify:428/a")
	graph.SetURL("B", "cancelledfanoutflow.verify:428/b")
	graph.SetURL("C", "cancelledfanoutflow.verify:428/c")
	graph.SetURL("J", "cancelledfanoutflow.verify:428/j")
	graph.SetFanIn("J")
	graph.SetReducer("executed", workflow.ReducerAdd)
	graph.AddTransition("Source", "A")
	graph.AddTransition("Source", "B")
	graph.AddTransition("Source", "C")
	graph.AddTransition("A", "J")
	graph.AddTransition("B", "J")
	graph.AddTransitionChain("C", "J", workflow.End)
	mux.HandleGraph("cancelledfanoutflow.verify:428/cancelled-fan-out", graph)

	var executed atomic.Int32

	// A branch reports that it is in flight and then HOLDS the single worker until the test lets go. Both
	// halves replace a duration: the report is what the terminate is sequenced against (a sleep long enough
	// to cover dispatch on a loaded suite is a guess, and one that reads as "no branch ever ran" when it is
	// short), and the hold is what keeps a second branch from starting behind the first (a fixed branch
	// duration has to outlast the Terminate round trip, which is equally unbounded). With the worker held and
	// growth disabled by SetWorkers(1), exactly one branch can ever have run when the terminate lands.
	// The release is deferred at the engine below rather than here, so it unwinds BEFORE the Shutdown
	// defer (LIFO); the drain would otherwise wait forever on the very worker this is holding.
	var executedOnce sync.Once
	inFlight := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	letGo := func() { releaseOnce.Do(func() { close(release) }) }

	branch := func(ctx context.Context, f *workflow.Flow) error {
		executed.Add(1)
		executedOnce.Do(func() { close(inFlight) })
		select {
		case <-release:
		case <-ctx.Done():
			return errors.Trace(ctx.Err())
		}
		f.SetInt("executed", 1)
		return nil
	}

	mux.HandleTask("cancelledfanoutflow.verify:428/source", func(ctx context.Context, f *workflow.Flow) error {
		return nil
	})
	mux.HandleTask("cancelledfanoutflow.verify:428/a", branch)
	mux.HandleTask("cancelledfanoutflow.verify:428/b", branch)
	mux.HandleTask("cancelledfanoutflow.verify:428/c", branch)
	mux.HandleTask("cancelledfanoutflow.verify:428/j", func(ctx context.Context, f *workflow.Flow) error {
		return nil
	})

	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	// Released here, after the Shutdown defer, so it unwinds FIRST: Shutdown drains the workers, and
	// one still holding this would never return.
	defer letGo()
	eng.SetHost(mux)
	eng.SetWorkers(1)
	assert.Must(assert.NoError(eng.Startup(t.Context())))

	t.Run("terminate_mid_fan_out", func(t *testing.T) {
		assert := testarossa.For(t)

		flowKey, err := eng.Create(ctx, "cancelledfanoutflow.verify:428/cancelled-fan-out", nil, nil)
		if !assert.NoError(err) {
			return
		}
		select {
		case <-inFlight:
		case <-time.After(30 * time.Second * enginetest.TimeoutScale()):
			t.Fatal("no branch of the fan-out ever started, so there was nothing to terminate mid-flight")
		}
		err = eng.Terminate(ctx, flowKey, "")
		if !assert.NoError(err) {
			return
		}
		// Let the held branch go: it finishes under the mark, and the worker it frees claims the other two branches,
		// each preempted at its claim without running, so the cohort resolves and the flow closes terminated.
		letGo()
		outcome, err := enginetest.BoundedAwait(t, eng, flowKey)
		if !assert.NoError(err) {
			return
		}
		assert.Equal(workflow.StatusTerminated, outcome.Status)
		assert.Equal(1, int(executed.Load()))
	})
}
