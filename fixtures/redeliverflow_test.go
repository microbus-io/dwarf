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
	"encoding/json"
	"net/http"
	"strings"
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

// TestRedeliverflow pins flow.Redeliver end to end, as a host uses it for a worker it cannot reach: a redelivered step
// comes back as it stands - its resume data, its subgraph's child and result, its earlier writes and its attempt kept -
// and Redeliveries counts the redeliveries since the step last started over or got its answer, which a Retry resets and
// Fork starts again. Redeliver is the host's: a task that calls it fails.
func TestRedeliverflow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	host := newUnreachableHost(mux)
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(host)
	assert.Must(assert.NoError(eng.Startup(t.Context())))

	// stepOf returns the history record of the flow's step that ran task.
	stepOf := func(t *testing.T, flowKey, task string) workflow.FlowStep {
		t.Helper()
		steps, err := eng.History(ctx, flowKey)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range steps {
			if s.TaskName == task {
				return s
			}
		}
		t.Fatalf("no %s step in the history of %s", task, flowKey)
		return workflow.FlowStep{}
	}

	t.Run("keeps_the_resume_data", func(t *testing.T) {
		assert := testarossa.For(t)
		g := workflow.NewGraph("Approve")
		g.SetURL("Ask", "redeliverflow.verify:428/ask")
		g.AddTransition("Ask", workflow.End)
		mux.HandleGraph("redeliverflow.verify:428/approve", g)
		var asked atomic.Int32
		mux.HandleTask("redeliverflow.verify:428/ask", func(ctx context.Context, f *workflow.Flow) error {
			f.SetInt("runs", f.GetInt("runs")+1) // a re-run reads what the step's earlier runs wrote
			var answer struct {
				Approved bool `json:"approved"`
			}
			yield, err := f.Interrupt(map[string]any{"ask": "approve?"}, &answer)
			if err != nil {
				return err
			}
			if yield {
				asked.Add(1)
				return nil
			}
			f.SetBool("approved", answer.Approved)
			return nil
		})
		// The worker is out of reach twice once the answer is in: the step's second and third dispatches.
		host.reach("redeliverflow.verify:428/ask", redeliverWhen(func(n int, f *workflow.Flow) bool { return n == 2 || n == 3 },
			10*time.Millisecond, 1, time.Minute))

		flowKey, err := eng.Create(ctx, "redeliverflow.verify:428/approve", nil, nil)
		assert.Must(assert.NoError(err))
		outcome, err := eng.Await(ctx, flowKey)
		assert.Must(assert.NoError(err))
		assert.Must(assert.Equal(workflow.StatusInterrupted, outcome.Status))
		assert.Must(assert.NoError(eng.Resume(ctx, flowKey, map[string]any{"approved": true})))
		outcome, err = eng.Await(ctx, flowKey)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCompleted, outcome.Status, "one Resume answers the step")
		assert.Equal(int32(1), asked.Load(), "the redelivered runs did not ask again")
		assert.True(outcome.State.GetBool("approved"))
		assert.Equal(2, outcome.State.GetInt("runs"), "the ask's writes are kept, and a redelivery runs nothing")
		ask := stepOf(t, flowKey, "Ask")
		assert.Equal(0, ask.Attempt)
		assert.Equal(2, ask.Redeliveries)
		enginetest.AssertInvariants(t, eng)
	})

	t.Run("keeps_the_subgraph_result", func(t *testing.T) {
		assert := testarossa.For(t)
		child := workflow.NewGraph("Score")
		child.SetURL("Score", "redeliverflow.verify:428/score")
		child.AddTransition("Score", workflow.End)
		mux.HandleGraph("redeliverflow.verify:428/child", child)
		var scored atomic.Int32
		mux.HandleTask("redeliverflow.verify:428/score", func(ctx context.Context, f *workflow.Flow) error {
			scored.Add(1)
			f.SetInt("score", 9)
			return nil
		})
		g := workflow.NewGraph("Caller")
		g.SetURL("Call", "redeliverflow.verify:428/call")
		g.AddTransition("Call", workflow.End)
		mux.HandleGraph("redeliverflow.verify:428/caller", g)
		mux.HandleTask("redeliverflow.verify:428/call", func(ctx context.Context, f *workflow.Flow) error {
			var out struct {
				Score int `json:"score"`
			}
			yield, err := f.Subgraph("redeliverflow.verify:428/child", nil, &out)
			if yield || err != nil {
				return err
			}
			f.SetInt("score", out.Score)
			return nil
		})
		// The caller's worker is out of reach twice once its child returned.
		host.reach("redeliverflow.verify:428/call", redeliverWhen(func(n int, f *workflow.Flow) bool { return n == 2 || n == 3 },
			10*time.Millisecond, 1, time.Minute))

		flowKey, outcome, err := eng.Run(ctx, "redeliverflow.verify:428/caller", nil, nil)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCompleted, outcome.Status)
		assert.Equal(9, outcome.State.GetInt("score"))
		assert.Equal(int32(1), scored.Load(), "the child ran once: a redelivery keeps it")
		call := stepOf(t, flowKey, "Call")
		assert.Equal(2, call.Redeliveries)
		if assert.NotEqual("", call.SubgraphKey) {
			childOutcome, err := eng.Snapshot(ctx, call.SubgraphKey)
			if assert.NoError(err) {
				assert.Equal(workflow.StatusCompleted, childOutcome.Status)
			}
		}
		enginetest.AssertInvariants(t, eng)
	})

	t.Run("counts_apart_from_the_attempt", func(t *testing.T) {
		assert := testarossa.For(t)
		g := workflow.NewGraph("Count")
		g.SetURL("Count", "redeliverflow.verify:428/count")
		g.AddTransition("Count", workflow.End)
		mux.HandleGraph("redeliverflow.verify:428/count-graph", g)
		mux.HandleTask("redeliverflow.verify:428/count", func(ctx context.Context, f *workflow.Flow) error {
			if f.Attempt() == 0 {
				f.Retry(time.Millisecond, 1, 0, 0)
			}
			return nil
		})
		type seen struct{ attempt, redeliveries int }
		var mu sync.Mutex
		var dispatches []seen
		// Out of reach on the first, second and fourth dispatches; the task retries on the third.
		host.reach("redeliverflow.verify:428/count", redeliverWhen(func(n int, f *workflow.Flow) bool {
			mu.Lock()
			dispatches = append(dispatches, seen{f.Attempt(), f.Redeliveries()})
			mu.Unlock()
			return n == 1 || n == 2 || n == 4
		}, time.Millisecond, 1, 0))

		flowKey, outcome, err := eng.Run(ctx, "redeliverflow.verify:428/count-graph", nil, nil)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCompleted, outcome.Status)
		mu.Lock()
		assert.Equal([]seen{{0, 0}, {0, 1}, {0, 2}, {1, 0}, {1, 1}}, dispatches, "a Redeliver leaves the attempt; a Retry resets the redeliveries")
		mu.Unlock()
		count := stepOf(t, flowKey, "Count")
		assert.Equal(1, count.Attempt)
		assert.Equal(1, count.Redeliveries)
	})

	t.Run("gives_up_on_its_own_count", func(t *testing.T) {
		assert := testarossa.For(t)
		g := workflow.NewGraph("Wait")
		g.SetURL("Wait", "redeliverflow.verify:428/wait")
		g.AddTransition("Wait", workflow.End)
		mux.HandleGraph("redeliverflow.verify:428/wait-graph", g)
		var forkedRun atomic.Value
		mux.HandleTask("redeliverflow.verify:428/wait", func(ctx context.Context, f *workflow.Flow) error {
			if f.GetBool("forked") {
				forkedRun.CompareAndSwap(nil, [2]int{f.Attempt(), f.Redeliveries()})
				return nil
			}
			if f.Attempt() < 3 {
				f.Retry(time.Millisecond, 1, 0, 0)
			}
			return nil
		})
		// From the fourth attempt on the worker is out of reach. 40ms, then 80ms: the second would take the total to
		// 120ms, past the bound. Counted by Attempt, the first would already be 40+80+160+320ms.
		host.reach("redeliverflow.verify:428/wait", redeliverWhen(func(n int, f *workflow.Flow) bool {
			return f.Attempt() >= 3 && !f.GetBool("forked")
		}, 40*time.Millisecond, 2, 100*time.Millisecond))

		flowKey, outcome, err := eng.Run(ctx, "redeliverflow.verify:428/wait-graph", nil, nil)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusFailed, outcome.Status)
		assert.Contains(outcome.Error, "no worker")
		wait := stepOf(t, flowKey, "Wait")
		assert.Equal(3, wait.Attempt)
		assert.Equal(1, wait.Redeliveries, "the task's retries spent none of the bound")

		// A fork re-runs the step from the start: both counts start over.
		forkKey, err := eng.Fork(ctx, wait.StepKey, map[string]any{"forked": true})
		assert.Must(assert.NoError(err))
		outcome, err = eng.Await(ctx, forkKey)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCompleted, outcome.Status)
		assert.Equal([2]int{0, 0}, forkedRun.Load())
	})

	t.Run("a_resolved_park_starts_the_count_over", func(t *testing.T) {
		assert := testarossa.For(t)
		g := workflow.NewGraph("Reset")
		g.SetURL("Gate", "redeliverflow.verify:428/gate")
		g.AddTransition("Gate", workflow.End)
		mux.HandleGraph("redeliverflow.verify:428/reset", g)
		mux.HandleTask("redeliverflow.verify:428/gate", func(ctx context.Context, f *workflow.Flow) error {
			_, err := f.Interrupt(nil, nil)
			return err
		})
		var mu sync.Mutex
		var seen []int
		// Two misses before each run: before it asks, and again after the answer arrives.
		host.reach("redeliverflow.verify:428/gate", redeliverWhen(func(n int, f *workflow.Flow) bool {
			mu.Lock()
			seen = append(seen, f.Redeliveries())
			mu.Unlock()
			return f.Redeliveries() < 2
		}, time.Millisecond, 1, 0))

		flowKey, err := eng.Create(ctx, "redeliverflow.verify:428/reset", nil, nil)
		assert.Must(assert.NoError(err))
		outcome, err := eng.Await(ctx, flowKey)
		assert.Must(assert.NoError(err))
		assert.Must(assert.Equal(workflow.StatusInterrupted, outcome.Status))
		assert.Must(assert.NoError(eng.Resume(ctx, flowKey, nil)))
		outcome, err = eng.Await(ctx, flowKey)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCompleted, outcome.Status)
		mu.Lock()
		assert.Equal([]int{0, 1, 2, 0, 1, 2}, seen, "the Resume set the count back to 0")
		mu.Unlock()
	})

	// Each write that resolves a subgraph park starts the count over: the revive of a child that completed, the
	// delivery of one that failed, and the delivery of a spawn that never made a child.
	for _, how := range []string{"child_completes", "child_fails", "spawn_fails"} {
		t.Run("a_returned_subgraph_starts_the_count_over/"+how, func(t *testing.T) {
			assert := testarossa.For(t)
			childURL := "redeliverflow.verify:428/reset-child-" + how
			if how != "spawn_fails" {
				child := workflow.NewGraph("Child")
				child.SetURL("Child", "redeliverflow.verify:428/reset-work-"+how)
				child.AddTransition("Child", workflow.End)
				mux.HandleGraph(childURL, child)
				mux.HandleTask("redeliverflow.verify:428/reset-work-"+how, func(ctx context.Context, f *workflow.Flow) error {
					if how == "child_fails" {
						return errors.New("the child failed")
					}
					return nil
				})
			}
			g := workflow.NewGraph("Caller")
			g.SetURL("Call", "redeliverflow.verify:428/reset-call-"+how)
			g.AddTransition("Call", workflow.End)
			mux.HandleGraph("redeliverflow.verify:428/reset-caller-"+how, g)
			mux.HandleTask("redeliverflow.verify:428/reset-call-"+how, func(ctx context.Context, f *workflow.Flow) error {
				_, _ = f.Subgraph(childURL, nil, nil)
				return nil // the child's outcome, a failure included, is beside the point
			})
			var mu sync.Mutex
			var seen []int
			// Two misses before each run: before it spawns, and again once the child's outcome is in.
			host.reach("redeliverflow.verify:428/reset-call-"+how, redeliverWhen(func(n int, f *workflow.Flow) bool {
				mu.Lock()
				seen = append(seen, f.Redeliveries())
				mu.Unlock()
				return f.Redeliveries() < 2
			}, time.Millisecond, 1, 0))

			_, outcome, err := eng.Run(ctx, "redeliverflow.verify:428/reset-caller-"+how, nil, nil)
			assert.Must(assert.NoError(err))
			assert.Equal(workflow.StatusCompleted, outcome.Status)
			mu.Lock()
			assert.Equal([]int{0, 1, 2, 0, 1, 2}, seen, "the subgraph's outcome set the count back to 0")
			mu.Unlock()
		})
	}

	// A caller whose child returned is redelivered without a bound, which only the cancellation can end. The host
	// returns Redeliver's cancellation, ignores it and runs the task, or returns it to the caller's onError handler.
	for _, mode := range []string{"returns_the_cancellation", "ignores_the_cancellation", "routes_the_cancellation"} {
		t.Run("a_cancelled_caller_stops_redelivering/"+mode, func(t *testing.T) {
			assert := testarossa.For(t)
			child := workflow.NewGraph("Quick")
			child.SetURL("Quick", "redeliverflow.verify:428/quick-"+mode)
			child.AddTransition("Quick", workflow.End)
			mux.HandleGraph("redeliverflow.verify:428/quick-child-"+mode, child)
			mux.HandleTask("redeliverflow.verify:428/quick-"+mode, func(ctx context.Context, f *workflow.Flow) error { return nil })
			g := workflow.NewGraph("Loop")
			g.SetURL("Loop", "redeliverflow.verify:428/loop-"+mode)
			g.AddTransition("Loop", workflow.End)
			if mode == "routes_the_cancellation" {
				g.SetURL("Recover", "redeliverflow.verify:428/recover-"+mode)
				g.AddTransitionOnError("Loop", "Recover")
				g.AddTransition("Recover", workflow.End)
				mux.HandleTask("redeliverflow.verify:428/recover-"+mode, func(ctx context.Context, f *workflow.Flow) error {
					var onErr errors.TracedError
					_, _ = f.Get("onErr", &onErr)
					f.SetBool("recovered", workflow.IsCancelled(&onErr))
					return nil
				})
			}
			mux.HandleGraph("redeliverflow.verify:428/loop-graph-"+mode, g)
			mux.HandleTask("redeliverflow.verify:428/loop-"+mode, func(ctx context.Context, f *workflow.Flow) error {
				_, err := f.Subgraph("redeliverflow.verify:428/quick-child-"+mode, nil, nil)
				return err
			})
			var runs atomic.Int32
			var sawCancel atomic.Bool
			host.reach("redeliverflow.verify:428/loop-"+mode, func(n int, f *workflow.Flow) (bool, error) {
				if n == 1 {
					return false, nil // the spawn
				}
				runs.Add(1)
				yield, err := f.Redeliver(10*time.Millisecond, 1, 0, 0)
				if workflow.IsCancelled(err) {
					sawCancel.Store(true)
				}
				if err != nil && mode == "ignores_the_cancellation" {
					return false, nil
				}
				return yield || err != nil, err
			})

			flowKey, err := eng.Create(ctx, "redeliverflow.verify:428/loop-graph-"+mode, nil, nil)
			assert.Must(assert.NoError(err))
			assert.Must(assert.True(enginetest.WaitUntil(t, time.Minute, func() bool { return runs.Load() >= 2 }), "the caller was redelivered"))
			assert.Must(assert.NoError(eng.Cancel(ctx, flowKey, "stop")))
			atCancel := runs.Load()
			outcome, err := enginetest.BoundedAwait(t, eng, flowKey) // a caller redelivered for ever would never stop
			assert.Must(assert.NoError(err))
			if mode == "routes_the_cancellation" {
				// The caller's onError handler receives the cancellation and carries the flow on.
				assert.Equal(workflow.StatusCompleted, outcome.Status)
				assert.True(outcome.State.GetBool("recovered"))
			} else {
				assert.Equal(workflow.StatusCancelled, outcome.Status)
				assert.Equal("stop", outcome.CancelReason)
			}
			assert.True(sawCancel.Load(), "Redeliver returned the cancellation")
			assert.True(runs.Load()-atCancel <= 2, "at most one run past the claim the Cancel caught: %d", runs.Load()-atCancel)
			enginetest.AssertInvariants(t, eng)
		})
	}

	// A host that takes a reply as it came, unchecked, and a task server that arms Redeliver past its request's
	// cancellation: the engine takes the armed Redeliver as the cancellation.
	t.Run("an_unchecked_reply_that_redelivers_past_the_cancellation", func(t *testing.T) {
		assert := testarossa.For(t)
		loopURL := caller(mux, "redeliverflow.verify:428/forged")
		var forged atomic.Int32
		host.reach(loopURL, func(n int, f *workflow.Flow) (bool, error) {
			if done, _ := requestOf(t, f); !done {
				return false, nil
			}
			forged.Add(1)
			reply := `{"v":1,"redeliver":true,"backoffInitialDelayMillis":10,"backoffDelayMultiplier":1}`
			return true, json.Unmarshal([]byte(reply), workflow.ResultCarrier(f))
		})

		flowKey, err := eng.Create(ctx, "redeliverflow.verify:428/forged-graph", nil, nil)
		assert.Must(assert.NoError(err))
		assert.Must(assert.True(enginetest.WaitUntil(t, time.Minute, func() bool { return forged.Load() >= 2 }), "the reply redelivered"))
		assert.Must(assert.NoError(eng.Cancel(ctx, flowKey, "stop")))
		atCancel := forged.Load()
		outcome, err := enginetest.BoundedAwait(t, eng, flowKey)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCancelled, outcome.Status, "the engine takes the Redeliver as the cancellation")
		assert.True(forged.Load()-atCancel <= 2, "at most one run past the claim the Cancel caught: %d", forged.Load()-atCancel)
		enginetest.AssertInvariants(t, eng)
	})

	// The same reply checked by the host, as hosts.Remote checks it: the task's Redeliver is a real error, which a
	// caller held by the cancellation does not take as its route - it is cancelled, its step keeping the error.
	t.Run("a_checked_reply_that_redelivers_is_cancelled_keeping_its_error", func(t *testing.T) {
		assert := testarossa.For(t)
		loopURL := caller(mux, "redeliverflow.verify:428/checked")
		var waits atomic.Int32
		host.reach(loopURL, func(n int, f *workflow.Flow) (bool, error) {
			done, cancelled := requestOf(t, f)
			switch {
			case !done:
				return false, nil
			case !cancelled:
				// Out of reach until the flow is cancelled, so the caller waits holding its child's result.
				waits.Add(1)
				yield, err := f.Redeliver(10*time.Millisecond, 1, 0, 0)
				return yield || err != nil, err
			}
			reply := `{"v":1,"redeliver":true,"backoffInitialDelayMillis":10,"backoffDelayMultiplier":1}`
			if err := json.Unmarshal([]byte(reply), workflow.ResultCarrier(f)); err != nil {
				return true, errors.Trace(err)
			}
			err := workflow.ValidateResult(f)
			return true, errors.Trace(err)
		})

		flowKey, err := eng.Create(ctx, "redeliverflow.verify:428/checked-graph", nil, nil)
		assert.Must(assert.NoError(err))
		assert.Must(assert.True(enginetest.WaitUntil(t, time.Minute, func() bool { return waits.Load() >= 1 }), "the caller waited"))
		assert.Must(assert.NoError(eng.Cancel(ctx, flowKey, "stop")))
		outcome, err := enginetest.BoundedAwait(t, eng, flowKey)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCancelled, outcome.Status, "a held caller takes the cancellation whatever it returns")
		steps, err := eng.History(ctx, flowKey)
		assert.Must(assert.NoError(err))
		kept := false
		for _, s := range steps {
			kept = kept || s.Status == workflow.StatusCancelled && strings.Contains(s.Error, "Redeliver is for the host")
		}
		assert.True(kept, "the caller's step keeps its own error beside its cancellation")
		enginetest.AssertInvariants(t, eng)
	})

	// A task that calls Redeliver fails as for any error it returns: its step fails, or goes to its onError handler.
	for _, mode := range []string{"fails_the_step", "routes_to_on_error"} {
		t.Run("a_task_that_calls_redeliver/"+mode, func(t *testing.T) {
			assert := testarossa.For(t)
			g := workflow.NewGraph("Misuse")
			g.SetURL("Misuse", "redeliverflow.verify:428/misuse-"+mode)
			g.AddTransition("Misuse", workflow.End)
			if mode == "routes_to_on_error" {
				g.SetURL("Handle", "redeliverflow.verify:428/handle-"+mode)
				g.AddTransitionOnError("Misuse", "Handle")
				g.AddTransition("Handle", workflow.End)
				mux.HandleTask("redeliverflow.verify:428/handle-"+mode, func(ctx context.Context, f *workflow.Flow) error {
					var onErr errors.TracedError
					_, _ = f.Get("onErr", &onErr)
					f.SetInt("status", onErr.StatusCode)
					return nil
				})
			}
			mux.HandleGraph("redeliverflow.verify:428/misuse-graph-"+mode, g)
			var ran atomic.Int32
			mux.HandleTask("redeliverflow.verify:428/misuse-"+mode, func(ctx context.Context, f *workflow.Flow) error {
				ran.Add(1)
				f.SetBool("written", true)
				// A short bound, so a host that let the call through fails the assertions below, not the test's timeout.
				yield, err := f.Redeliver(time.Millisecond, 1, 0, 10*time.Millisecond)
				if yield || err != nil {
					return err
				}
				return nil
			})

			flowKey, outcome, err := eng.Run(ctx, "redeliverflow.verify:428/misuse-graph-"+mode, nil, nil)
			assert.Must(assert.NoError(err))
			if mode == "routes_to_on_error" {
				assert.Equal(workflow.StatusCompleted, outcome.Status)
				assert.Equal(http.StatusBadRequest, outcome.State.GetInt("status"))
			} else {
				assert.Equal(workflow.StatusFailed, outcome.Status)
				assert.Contains(outcome.Error, "Redeliver is for the host")
			}
			assert.False(outcome.State.GetBool("written"), "an error voids the run's writes")
			assert.Equal(int32(1), ran.Load(), "the step was not redelivered")
			assert.Equal(0, stepOf(t, flowKey, "Misuse").Redeliveries)
		})
	}

	t.Run("competes_with_retry", func(t *testing.T) {
		assert := testarossa.For(t)
		g := workflow.NewGraph("Both")
		g.SetURL("Both", "redeliverflow.verify:428/both")
		g.AddTransition("Both", workflow.End)
		mux.HandleGraph("redeliverflow.verify:428/both-graph", g)
		// A host that arms both signals, unchecked: the engine refuses the pair.
		host.reach("redeliverflow.verify:428/both", func(n int, f *workflow.Flow) (bool, error) {
			f.Retry(time.Millisecond, 1, 0, 0)
			f.Redeliver(time.Millisecond, 1, 0, 0)
			return true, nil
		})

		_, outcome, err := eng.Run(ctx, "redeliverflow.verify:428/both-graph", nil, nil)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusFailed, outcome.Status)
		assert.Contains(outcome.Error, "competing control signals")
	})
}

// unreachableHost serves every task through the host it wraps, except a task with a reach rule: the rule runs first
// on each of the task's dispatches, numbered from 1, and when it handles one - a worker it could not reach,
// redelivered with flow.Redeliver, or a reply it made up - the wrapped host does not run the task.
type unreachableHost struct {
	engine.Host
	mu    sync.Mutex
	rules map[string]reachRule
	n     map[string]int
}

// reachRule decides one dispatch of a task: handled reports that it answered the dispatch itself, with err.
type reachRule func(n int, f *workflow.Flow) (handled bool, err error)

func newUnreachableHost(host engine.Host) *unreachableHost {
	return &unreachableHost{Host: host, rules: map[string]reachRule{}, n: map[string]int{}}
}

// reach sets taskURL's rule.
func (h *unreachableHost) reach(taskURL string, rule reachRule) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.rules[taskURL] = rule
}

func (h *unreachableHost) ExecuteTask(ctx context.Context, taskURL string, f *workflow.Flow) error {
	h.mu.Lock()
	h.n[taskURL]++
	n, rule := h.n[taskURL], h.rules[taskURL]
	h.mu.Unlock()
	if rule != nil {
		if handled, err := rule(n, f); handled {
			return err
		}
	}
	return h.Host.ExecuteTask(ctx, taskURL, f)
}

// redeliverWhen is the rule of a worker out of reach on the dispatches missed picks: it redelivers them with
// Redeliver's arguments, and past the bound fails the step with a 503, as a host gives up on a worker.
func redeliverWhen(missed func(n int, f *workflow.Flow) bool, initialDelay time.Duration, multiplier float64, giveUpAfter time.Duration) reachRule {
	return func(n int, f *workflow.Flow) (bool, error) {
		if !missed(n, f) {
			return false, nil
		}
		if yield, err := f.Redeliver(initialDelay, multiplier, 0, giveUpAfter); yield || err != nil {
			return true, err
		}
		return true, errors.New("no worker for the task", http.StatusServiceUnavailable)
	}
}

// caller registers a graph at prefix+"-graph" whose one step calls a quick child, and returns the step's task URL.
func caller(mux *hosts.Mux, prefix string) (loopURL string) {
	child := workflow.NewGraph("Quick")
	child.SetURL("Quick", prefix+"-quick")
	child.AddTransition("Quick", workflow.End)
	mux.HandleGraph(prefix+"-child", child)
	mux.HandleTask(prefix+"-quick", func(ctx context.Context, f *workflow.Flow) error { return nil })
	g := workflow.NewGraph("Loop")
	g.SetURL("Loop", prefix+"-loop")
	g.AddTransition("Loop", workflow.End)
	mux.HandleGraph(prefix+"-graph", g)
	mux.HandleTask(prefix+"-loop", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Subgraph(prefix+"-child", nil, nil)
		return err
	})
	return prefix + "-loop"
}

// requestOf reads the dispatch as a task server reads its request: whether the step's subgraph has returned, and
// whether the step runs after its flow was cancelled.
func requestOf(t *testing.T, f *workflow.Flow) (subgraphDone bool, cancelled bool) {
	request, err := json.Marshal(workflow.RequestCarrier(f))
	if err != nil {
		t.Error(err)
		return false, false
	}
	var seen struct {
		SubgraphDone   bool            `json:"subgraphDone"`
		CancelledError json.RawMessage `json:"cancelledError"`
	}
	if err := json.Unmarshal(request, &seen); err != nil {
		t.Error(err)
	}
	return seen.SubgraphDone, len(seen.CancelledError) > 0
}
