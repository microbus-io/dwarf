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

// Both-order interleavings. A race with two legal outcomes is pinned in BOTH directions
// deterministically by freezing the racing operations at checkpoints and releasing them in a chosen order -
// where a probabilistic loop only ever samples "whichever won this time". These use the checkpoint seam's
// Break on one or two sites to drive each order.
package fixtures

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/accessors"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// The checkpoint rendezvous is accessors.Seams(e).WaitTimeout; enginetest.AwaitFlowStatus is the flow-status wait
// shared by every checkpoint-driven test.

// TestCompleteFlowVsTerminate_BothOrders pins the completeFlow-vs-Terminate race in both directions. The window:
// the terminal step is already marked completed, and completeFlow is about to flip the flow to completed when
// a Terminate arrives. Released completion-first the flow completes and the later Terminate is a no-op;
// released Terminate-first the mark is on the root when completeFlow grabs it, and the completion closes the flow
// terminated rather than completed, from the bits the grab read back.
func TestCompleteFlowVsTerminate_BothOrders(t *testing.T) {
	t.Parallel()
	newEngine := func(t *testing.T, prefix string) (*engine.Engine, string) {
		assert := testarossa.For(t)
		mux := hosts.NewMux()
		g := workflow.NewGraph("Solo")
		g.SetURL("A", prefix+"/a")
		g.AddTransition("A", workflow.End)
		assert.NoError(g.Validate())
		mux.HandleGraph(prefix+"/g", g)
		mux.HandleTask(prefix+"/a", func(ctx context.Context, f *workflow.Flow) error { return nil })
		e := engine.NewEngineUnderTest(t.Name())
		e.SetHost(mux)
		assert.MustNoError(e.Startup(t.Context()))
		return e, prefix + "/g"
	}

	t.Run("terminate_first", func(t *testing.T) {
		assert := testarossa.For(t)
		ctx := context.Background()
		e, url := newEngine(t, "cfvc1")
		defer e.Shutdown(ctx)

		// Freeze the worker just before completeFlow's transaction (A is already marked completed).
		accessors.Seams(e).Break(diagnostics.CheckpointBeforeCompleteFlowWrite)
		fk, err := e.Create(ctx, url, nil, nil)
		assert.NoError(err)
		assert.True(accessors.Seams(e).WaitTimeout(ctx, diagnostics.CheckpointBeforeCompleteFlowWrite, 10*time.Second), "engine never reached checkpoint diagnostics.CheckpointBeforeCompleteFlowWrite")

		// Terminate marks the root while the completion is held: the flow is still running.
		assert.NoError(e.Terminate(ctx, fk, "test"))

		// Release completion: its grab reads the mark back, and it closes the flow terminated.
		accessors.Seams(e).Resume(diagnostics.CheckpointBeforeCompleteFlowWrite)
		enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusTerminated, 10*time.Second)
		assert.Equal(workflow.StatusTerminated, enginetest.FlowStatus(t, e, fk))
		enginetest.AssertInvariants(t, e)
	})

	t.Run("completion_first", func(t *testing.T) {
		assert := testarossa.For(t)
		ctx := context.Background()
		e, url := newEngine(t, "cfvc2")
		defer e.Shutdown(ctx)

		// Freeze at the same window, then release completion FIRST so the flow completes.
		accessors.Seams(e).Break(diagnostics.CheckpointBeforeCompleteFlowWrite)
		fk, err := e.Create(ctx, url, nil, nil)
		assert.NoError(err)
		assert.True(accessors.Seams(e).WaitTimeout(ctx, diagnostics.CheckpointBeforeCompleteFlowWrite, 10*time.Second), "engine never reached checkpoint diagnostics.CheckpointBeforeCompleteFlowWrite")
		accessors.Seams(e).Resume(diagnostics.CheckpointBeforeCompleteFlowWrite)
		enginetest.AwaitFlowStatus(t, e, fk, workflow.StatusCompleted, 10*time.Second)

		// Terminate now arrives on a closed flow: a no-op, and the flow stays completed.
		assert.NoError(e.Terminate(ctx, fk, "test"))
		assert.Equal(workflow.StatusCompleted, enginetest.FlowStatus(t, e, fk))
		enginetest.AssertInvariants(t, e)
	})
}

// TestConcurrentInterrupt_EachKeepsItsPrompt pins two fan-out siblings inside a subgraph that both interrupt, through one
// SHARED caller: each prompt is listed with its own payload, and the caller, interrupted for both, holds none. IY
// interrupts only once IX's propagation has landed, so the caller's second interrupt finds it interrupted.
func TestConcurrentInterrupt_EachKeepsItsPrompt(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	yGate := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(yGate) }) }

	mux := hosts.NewMux()
	// Parent: one subgraph caller. Its Call step is the shared ancestor both child branches interrupt up to.
	parent := workflow.NewGraph("Parent")
	parent.SetURL("Call", "cip/call")
	parent.AddTransition("Call", workflow.End)
	assert.NoError(parent.Validate())
	mux.HandleGraph("cip/parent", parent)
	// Child: fan-out Split -> {IX, IY} -> J. Both branches interrupt with distinct payloads.
	child := workflow.NewGraph("Child")
	child.SetURL("Split", "cip/split")
	child.SetURL("IX", "cip/ix")
	child.SetURL("IY", "cip/iy")
	child.SetURL("J", "cip/j")
	child.SetFanIn("J")
	child.AddTransition("Split", "IX")
	child.AddTransition("Split", "IY")
	child.AddTransition("IX", "J")
	child.AddTransition("IY", "J")
	child.AddTransition("J", workflow.End)
	assert.NoError(child.Validate())
	mux.HandleGraph("cip/child", child)

	mux.HandleTask("cip/call", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("cip/child", nil, nil)
		if yield || err != nil {
			return err
		}
		return nil
	})
	mux.HandleTask("cip/split", func(ctx context.Context, f *workflow.Flow) error { return nil })
	// IX interrupts immediately.
	mux.HandleTask("cip/ix", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Interrupt("", map[string]any{"branch": "X"}, nil)
		return err
	})
	// IY interrupts only after the test releases it (once IX has committed).
	mux.HandleTask("cip/iy", func(ctx context.Context, f *workflow.Flow) error {
		<-yGate
		_, err := f.Interrupt("", map[string]any{"branch": "Y"}, nil)
		return err
	})
	mux.HandleTask("cip/j", func(ctx context.Context, f *workflow.Flow) error { return nil })

	e := engine.NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	// Release IY here, AFTER the Shutdown defer, so it unwinds FIRST: Shutdown drains the workers, and one
	// still parked on yGate would never return.
	defer release()
	e.SetHost(mux)
	assert.MustNoError(e.Startup(t.Context()))

	fk, err := e.Create(ctx, "cip/parent", nil, nil)
	assert.NoError(err)
	awaitPropagatedInterrupts(t, e, fk, 1, time.Minute)
	release()
	awaitPropagatedInterrupts(t, e, fk, 2, time.Minute)

	prompts, err := e.Interrupts(ctx, fk, workflow.InterruptQuery{Limit: 10})
	assert.MustNoError(err)
	asked := map[string]string{}
	for _, p := range prompts {
		asked[p.TaskName] = p.Payload.GetString("branch")
	}
	assert.Equal(map[string]string{"IX": "X", "IY": "Y"}, asked)
	caller, err := e.Step(ctx, stepKeyByTask(t, e, fk, "Call"))
	assert.MustNoError(err)
	assert.Equal(workflow.StatusInterrupted, caller.Status)
	assert.Equal(0, caller.InterruptPayload.Len())
	enginetest.AssertInvariants(t, e)
}
