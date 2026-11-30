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

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// TestCancelSpawnflow pins that a subgraph asked for by a caller a Cancel covers is not started: no child is created,
// the caller runs once more holding the cancellation, flow.Subgraph returns it, and the caller takes it on its own
// onError - a handler there still recovering the flow, a subgraph it spawns running as any other. A spawn that fails
// to load after the Cancel lands the same way, the caller's own error kept on its step.
func TestCancelSpawnflow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// held is a caller whose first run waits inside its task until released, so a Cancel lands while it runs, and
	// which then asks for its child.
	type held struct {
		started, release chan struct{}
		runs             atomic.Int32
		once             sync.Once
	}
	newHeld := func() *held { return &held{started: make(chan struct{}), release: make(chan struct{})} }
	// call is the caller's task: the first run waits, then spawns the child; a later run hands onward what
	// onReturn makes of the child's outcome.
	call := func(h *held, childURL string, onReturn func(f *workflow.Flow, out workflow.State, err error) error) func(context.Context, *workflow.Flow) error {
		return func(ctx context.Context, f *workflow.Flow) error {
			if h.runs.Add(1) == 1 {
				close(h.started)
				<-h.release
			}
			var out workflow.State
			yield, err := f.Subgraph(childURL, nil, &out)
			if yield {
				return nil
			}
			return onReturn(f, out, err)
		}
	}
	noChild := func(t *testing.T, e *engine.Engine) {
		t.Helper()
		assert := testarossa.For(t)
		assert.Zero(enginetest.CountRows(t, e, 1, "SELECT COUNT(*) FROM dwarf_flows WHERE surgraph_flow_id<>0"), "no child was created")
	}

	t.Run("a_subgraph_asked_for_after_the_cancel_is_not_started", func(t *testing.T) {
		assert := testarossa.For(t)
		mux := hosts.NewMux()
		child := workflow.NewGraph("Ask")
		child.SetURL("Ask", "cancelspawnflow.verify:428/ask")
		child.AddTransition("Ask", workflow.End)
		mux.HandleGraph("cancelspawnflow.verify:428/ask-child", child)
		var asked atomic.Int32
		mux.HandleTask("cancelspawnflow.verify:428/ask", func(ctx context.Context, f *workflow.Flow) error {
			asked.Add(1)
			_, err := f.Interrupt(map[string]any{"ask": "proceed?"}, nil)
			return err
		})
		g := workflow.NewGraph("Caller")
		g.SetURL("Call", "cancelspawnflow.verify:428/call-ask")
		g.AddTransition("Call", workflow.End)
		mux.HandleGraph("cancelspawnflow.verify:428/caller-ask", g)
		h := newHeld()
		var sawCancel atomic.Bool
		mux.HandleTask("cancelspawnflow.verify:428/call-ask", call(h, "cancelspawnflow.verify:428/ask-child",
			func(f *workflow.Flow, out workflow.State, err error) error {
				sawCancel.Store(workflow.IsCancelled(err))
				return err
			}))

		e := engine.NewEngineUnderTest(t.Name())
		defer e.Shutdown(ctx)
		defer h.once.Do(func() { close(h.release) })
		e.SetHost(mux)
		assert.Must(assert.NoError(e.Startup(t.Context())))

		flowKey, err := e.Create(ctx, "cancelspawnflow.verify:428/caller-ask", nil, nil)
		assert.Must(assert.NoError(err))
		<-h.started
		assert.Must(assert.NoError(e.Cancel(ctx, flowKey, "stop")))
		h.once.Do(func() { close(h.release) })

		outcome, err := enginetest.BoundedAwait(t, e, flowKey)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCancelled, outcome.Status, "not interrupted on a prompt from cancelled work")
		assert.Equal("stop", outcome.CancelReason)
		assert.Equal(int32(0), asked.Load(), "the child never ran")
		assert.Equal(int32(2), h.runs.Load(), "the caller runs once more, as after a failed spawn")
		assert.True(sawCancel.Load(), "flow.Subgraph returns the cancellation")
		noChild(t, e)
		enginetest.AssertInvariants(t, e)
	})

	t.Run("the_callers_handler_spawns_an_ordinary_child", func(t *testing.T) {
		assert := testarossa.For(t)
		mux := hosts.NewMux()
		for _, name := range []string{"first", "second"} {
			child := workflow.NewGraph("Child")
			child.SetURL("Child", "cancelspawnflow.verify:428/"+name)
			child.AddTransition("Child", workflow.End)
			mux.HandleGraph("cancelspawnflow.verify:428/"+name+"-child", child)
		}
		var firstRan, secondRan atomic.Int32
		mux.HandleTask("cancelspawnflow.verify:428/first", func(ctx context.Context, f *workflow.Flow) error {
			firstRan.Add(1)
			return nil
		})
		mux.HandleTask("cancelspawnflow.verify:428/second", func(ctx context.Context, f *workflow.Flow) error {
			secondRan.Add(1)
			return nil
		})
		g := workflow.NewGraph("Caller")
		g.SetURL("Call", "cancelspawnflow.verify:428/call-first")
		g.SetURL("Handle", "cancelspawnflow.verify:428/handle")
		g.AddTransition("Call", workflow.End)
		g.AddTransitionOnError("Call", "Handle")
		g.AddTransition("Handle", workflow.End)
		mux.HandleGraph("cancelspawnflow.verify:428/caller-first", g)
		h := newHeld()
		// The caller keeps what it saw: a held caller's changes stand.
		mux.HandleTask("cancelspawnflow.verify:428/call-first", call(h, "cancelspawnflow.verify:428/first-child",
			func(f *workflow.Flow, out workflow.State, err error) error {
				f.SetBool("callerSawCancel", workflow.IsCancelled(err))
				return err
			}))
		// The handler recovers by running a subgraph of its own: it is inserted after the Cancel, its predecessor
		// reached by the cancellation, so its child is started as any other.
		mux.HandleTask("cancelspawnflow.verify:428/handle", func(ctx context.Context, f *workflow.Flow) error {
			yield, err := f.Subgraph("cancelspawnflow.verify:428/second-child", nil, nil)
			if yield || err != nil {
				return err
			}
			var onErr errors.TracedError
			_, _ = f.Get("onErr", &onErr)
			f.SetBool("handlerSawCancel", workflow.IsCancelled(&onErr))
			f.SetBool("recovered", true)
			return nil
		})

		e := engine.NewEngineUnderTest(t.Name())
		defer e.Shutdown(ctx)
		defer h.once.Do(func() { close(h.release) })
		e.SetHost(mux)
		assert.Must(assert.NoError(e.Startup(t.Context())))

		flowKey, err := e.Create(ctx, "cancelspawnflow.verify:428/caller-first", nil, nil)
		assert.Must(assert.NoError(err))
		<-h.started
		assert.Must(assert.NoError(e.Cancel(ctx, flowKey, "stop")))
		h.once.Do(func() { close(h.release) })

		outcome, err := enginetest.BoundedAwait(t, e, flowKey)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCompleted, outcome.Status, "the caller's handler recovered the flow")
		assert.True(outcome.State.GetBool("recovered"))
		assert.True(outcome.State.GetBool("callerSawCancel"), "the caller's changes stand")
		assert.True(outcome.State.GetBool("handlerSawCancel"), "the caller's onError receives the cancellation")
		assert.Equal(int32(0), firstRan.Load(), "the covered caller's spawn started no child")
		assert.Equal(int32(1), secondRan.Load(), "the handler's child ran")
		enginetest.AssertInvariants(t, e)
	})

	t.Run("a_caller_that_swallows_the_cancellation_is_cancelled", func(t *testing.T) {
		assert := testarossa.For(t)
		mux := hosts.NewMux()
		child := workflow.NewGraph("Quick")
		child.SetURL("Quick", "cancelspawnflow.verify:428/quick")
		child.AddTransition("Quick", workflow.End)
		mux.HandleGraph("cancelspawnflow.verify:428/quick-child", child)
		var quickRan atomic.Int32
		mux.HandleTask("cancelspawnflow.verify:428/quick", func(ctx context.Context, f *workflow.Flow) error {
			quickRan.Add(1)
			return nil
		})
		g := workflow.NewGraph("Caller")
		g.SetURL("Call", "cancelspawnflow.verify:428/call-quick")
		g.AddTransition("Call", workflow.End)
		mux.HandleGraph("cancelspawnflow.verify:428/caller-quick", g)
		h := newHeld()
		var consumed atomic.Bool
		// The caller handles the cancellation itself and completes: it runs held, so it takes the cancellation all the
		// same.
		mux.HandleTask("cancelspawnflow.verify:428/call-quick", call(h, "cancelspawnflow.verify:428/quick-child",
			func(f *workflow.Flow, out workflow.State, err error) error {
				consumed.Store(workflow.IsCancelled(err))
				return nil
			}))

		e := engine.NewEngineUnderTest(t.Name())
		defer e.Shutdown(ctx)
		defer h.once.Do(func() { close(h.release) })
		e.SetHost(mux)
		assert.Must(assert.NoError(e.Startup(t.Context())))

		flowKey, err := e.Create(ctx, "cancelspawnflow.verify:428/caller-quick", nil, nil)
		assert.Must(assert.NoError(err))
		<-h.started
		assert.NoError(e.Cancel(ctx, flowKey, "stop"))
		h.once.Do(func() { close(h.release) })

		outcome, err := enginetest.BoundedAwait(t, e, flowKey)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCancelled, outcome.Status, "the caller is cancelled though it swallowed the cancellation")
		assert.True(consumed.Load(), "the caller saw the cancellation")
		assert.Equal(int32(0), quickRan.Load())
		noChild(t, e)
		enginetest.AssertInvariants(t, e)
	})

	t.Run("a_load_failure_after_the_cancel_keeps_the_callers_error", func(t *testing.T) {
		assert := testarossa.For(t)
		mux := hosts.NewMux()
		g := workflow.NewGraph("Caller")
		g.SetURL("Call", "cancelspawnflow.verify:428/call-missing")
		g.AddTransition("Call", workflow.End)
		mux.HandleGraph("cancelspawnflow.verify:428/caller-missing", g)
		h := newHeld()
		// The child's graph is never registered, so its load fails before the spawn reads the Cancel. The caller
		// returns the load's error, its own: it still takes the cancellation, and its step keeps that error.
		mux.HandleTask("cancelspawnflow.verify:428/call-missing", call(h, "cancelspawnflow.verify:428/missing-child",
			func(f *workflow.Flow, out workflow.State, err error) error { return err }))

		e := engine.NewEngineUnderTest(t.Name())
		defer e.Shutdown(ctx)
		defer h.once.Do(func() { close(h.release) })
		e.SetHost(mux)
		assert.Must(assert.NoError(e.Startup(t.Context())))

		flowKey, err := e.Create(ctx, "cancelspawnflow.verify:428/caller-missing", nil, nil)
		assert.Must(assert.NoError(err))
		<-h.started
		assert.NoError(e.Cancel(ctx, flowKey, "stop"))
		h.once.Do(func() { close(h.release) })

		outcome, err := enginetest.BoundedAwait(t, e, flowKey)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCancelled, outcome.Status, "a held caller's own error does not win over the cancellation")
		assert.Equal("stop", outcome.CancelReason)
		assert.Equal(int32(2), h.runs.Load())
		steps, err := e.History(ctx, flowKey)
		assert.Must(assert.NoError(err))
		assert.Must(assert.Len(steps, 1))
		assert.Equal(workflow.StatusCancelled, steps[0].Status)
		assert.Contains(steps[0].Error, "graph not found", "the step keeps the caller's own error")
		noChild(t, e)
		enginetest.AssertInvariants(t, e)
	})
}
