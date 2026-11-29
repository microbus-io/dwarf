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
Deeply nested subgraphs (5 levels: g0 -> g1 -> g2 -> g3 -> leaf) exercise the
tree walks end to end at depth. An interrupt raised in the deepest leaf propagates
up the whole chain (surgraphChain, one level per query) so the caller awaiting the
root sees interrupted; Resume on the root descends back down (interruptedSubgraphChain,
a root_flow_id tree scan, + surgraphChain) to the leaf and the chain runs to
completion, with state threaded correctly through every level. A second case
terminates a deeply-interrupted tree from the root (the membership down-walk
allSubgraphFlows).
*/
package fixtures

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

func TestDeepsubgraphflow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.Must(assert.NoError(eng.Startup(t.Context())))

	const depth = 4 // intermediate levels g0..g3; g4 is the interrupting leaf

	// Intermediate levels: each is a single task that calls the next level as a subgraph and wraps the
	// returned v, so the root's final v reflects every level it passed through.
	for i := range depth {
		gURL := "deepnest.verify:0/g" + strconv.Itoa(i)
		taskURL := "deepnest.verify:0/call" + strconv.Itoa(i)
		g := workflow.NewGraph("G" + strconv.Itoa(i))
		g.SetURL("Call", taskURL)
		g.AddTransition("Call", workflow.End)
		mux.HandleGraph(gURL, g)

		level := i
		nextURL := "deepnest.verify:0/g" + strconv.Itoa(i+1)
		mux.HandleTask(taskURL, func(ctx context.Context, f *workflow.Flow) error {
			var out map[string]any
			yield, err := f.Subgraph(nextURL, nil, &out)
			if yield || err != nil {
				return err
			}
			inner, _ := out["v"].(string)
			f.SetString("v", inner+"<"+strconv.Itoa(level)+">")
			return nil
		})
	}

	// Leaf level g4: interrupts, then bakes the resume answer into v.
	leafG := workflow.NewGraph("Leaf")
	leafG.SetURL("Leaf", "deepnest.verify:0/leaf")
	leafG.AddTransition("Leaf", workflow.End)
	mux.HandleGraph("deepnest.verify:0/g"+strconv.Itoa(depth), leafG)
	mux.HandleTask("deepnest.verify:0/leaf", func(ctx context.Context, f *workflow.Flow) error {
		var rd map[string]any
		yield, err := f.Interrupt(map[string]any{"depth": depth}, &rd)
		if yield || err != nil {
			return err
		}
		ans, _ := rd["answer"].(string)
		f.SetString("v", "leaf("+ans+")")
		return nil
	})

	t.Run("deep_interrupt_propagates_up_and_resume_descends", func(t *testing.T) {
		assert := testarossa.For(t)

		flowKey, err := eng.Create(ctx, "deepnest.verify:0/g0", nil, nil)
		if !assert.NoError(err) {
			return
		}

		// The interrupt raised 5 levels deep surfaces at the root (surgraphChain up-walk).
		outcome, err := eng.Await(ctx, flowKey)
		if !assert.NoError(err) {
			return
		}
		assert.Equal(workflow.StatusInterrupted, outcome.Status)
		assert.Equal(float64(depth), stateVal(outcome.InterruptPayload, "depth"))

		// Resume on the root descends to the leaf (interruptedSubgraphChain) and bubbles completion back up.
		if !assert.NoError(eng.Resume(ctx, flowKey, map[string]any{"answer": "ok"})) {
			return
		}
		outcome, err = eng.Await(ctx, flowKey)
		if !assert.NoError(err) {
			return
		}
		assert.Equal(workflow.StatusCompleted, outcome.Status)
		// State threaded correctly through every level: leaf, then wrapped by g3,g2,g1,g0.
		assert.Equal("leaf(ok)<3><2><1><0>", stateVal(outcome.State, "v"))
	})

	t.Run("terminate_deeply_interrupted_tree_from_root", func(t *testing.T) {
		assert := testarossa.For(t)

		flowKey, err := eng.Create(ctx, "deepnest.verify:0/g0", nil, nil)
		if !assert.NoError(err) {
			return
		}
		outcome, err := eng.Await(ctx, flowKey)
		if !assert.NoError(err) {
			return
		}
		assert.Equal(workflow.StatusInterrupted, outcome.Status)

		// Terminate from the root tears down the whole interrupted tree: the stops job wakes the deepest leaf, its
		// claim preempts it, and each level closes and delivers the termination to its caller in turn.
		if !assert.NoError(eng.Terminate(ctx, flowKey, "stop")) {
			return
		}
		enginetest.AwaitDrainedKinds(t, eng, flowKey, workflow.StatusTerminated, time.Minute, janitor.JobStops)
		outcome, err = eng.Snapshot(ctx, flowKey)
		if !assert.NoError(err) {
			return
		}
		assert.Equal(workflow.StatusTerminated, outcome.Status)
		assert.Equal("stop", outcome.TerminateReason)
	})
}
