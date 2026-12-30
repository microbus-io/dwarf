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
	"encoding/json/v2"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// askUnder is a task that asks once under name and is done once it is answered.
func askUnder(name string) func(ctx context.Context, f *workflow.Flow) error {
	return func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Interrupt(name, nil, nil)
		return err
	}
}

// stepsOf returns the steps of task in a flow's history.
func stepsOf(t *testing.T, eng *engine.Engine, flowKey, task string) (steps []workflow.FlowStep) {
	history, err := eng.History(t.Context(), flowKey)
	testarossa.For(t).MustNoError(err)
	for _, s := range history {
		if s.TaskName == task {
			steps = append(steps, s)
		}
	}
	return steps
}

// TestInterruptNameFlow_Recorded pins the name that an interrupt records on its step: the task's, or a generated one
// that no other step has, which fits its column under a task name of the greatest length. It outlives the answer.
func TestInterruptNameFlow_Recorded(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(context.Background())
	eng.SetHost(mux)
	assert.MustNoError(eng.Startup(ctx))

	t.Run("chosen", func(t *testing.T) {
		assert := testarossa.For(t)
		g := workflow.NewGraph("Chosen")
		g.SetURL("Ask", "interruptname/chosen-ask")
		g.AddTransition("Ask", workflow.End)
		mux.HandleGraph("interruptname/chosen", g)
		mux.HandleTask("interruptname/chosen-ask", askUnder("manager-approval"))
		flowKey, err := eng.Create(ctx, "interruptname/chosen", nil, nil)
		assert.MustNoError(err)
		for _, status := range []string{workflow.StatusInterrupted, workflow.StatusCompleted} {
			outcome, err := eng.Await(ctx, flowKey)
			assert.MustNoError(err)
			assert.Equal(status, outcome.Status)
			steps := stepsOf(t, eng, flowKey, "Ask")
			assert.Must(assert.Len(steps, 1))
			assert.Equal("manager-approval", steps[0].InterruptName, "in History, %s", status)
			step, err := eng.Step(ctx, steps[0].StepKey)
			assert.MustNoError(err)
			assert.Equal("manager-approval", step.InterruptName, "in Step, %s", status)
			if status == workflow.StatusInterrupted {
				assert.MustNoError(enginetest.ResumeOnly(ctx, eng, flowKey, nil))
			}
		}
	})

	t.Run("generated", func(t *testing.T) {
		assert := testarossa.For(t)
		long := strings.Repeat("n", 512)
		g := workflow.NewGraph("Generated")
		g.SetURL("Split", "interruptname/generated-split")
		g.SetURL(long, "interruptname/generated-ask")
		g.SetURL("Join", "interruptname/generated-split")
		g.AddTransitionForEach("Split", long, "items", "item")
		g.AddTransitionChain(long, "Join", workflow.End)
		g.SetFanIn("Join")
		mux.HandleGraph("interruptname/generated", g)
		mux.HandleTask("interruptname/generated-split", func(ctx context.Context, f *workflow.Flow) error { return nil })
		mux.HandleTask("interruptname/generated-ask", askUnder(""))
		flowKey, err := eng.Create(ctx, "interruptname/generated", map[string]any{"items": []int{1, 2, 3, 4, 5}}, nil)
		assert.MustNoError(err)
		var steps []workflow.FlowStep
		assert.Must(assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool {
			steps = stepsOf(t, eng, flowKey, long)
			waiting := 0
			for _, s := range steps {
				if s.Status == workflow.StatusInterrupted {
					waiting++
				}
			}
			return waiting == 5
		}), "the five branches never asked"))
		names := map[string]bool{}
		for _, s := range steps {
			names[s.InterruptName] = true
			assert.Equal(512, len(s.InterruptName))
			assert.True(regexp.MustCompile(`^n+ \[\d+-\d+\]$`).MatchString(s.InterruptName), "%s", s.InterruptName)
		}
		assert.Len(names, 5)
	})
}

// TestInterruptNameFlow_Reused pins that a name is used by one step of a flow: another step that interrupts under it,
// whether the first still waits or was answered, fails, and its error does not go to its onError transition.
func TestInterruptNameFlow_Reused(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(context.Background())
	eng.SetHost(mux)
	assert.MustNoError(eng.Startup(ctx))
	noop := func(ctx context.Context, f *workflow.Flow) error { return nil }

	// fails answers the flow's first prompt and expects its second asking to fail the flow.
	fails := func(t *testing.T, url string) {
		assert := testarossa.For(t)
		flowKey, err := eng.Create(ctx, url, nil, nil)
		assert.MustNoError(err)
		outcome, err := eng.Await(ctx, flowKey)
		assert.MustNoError(err)
		assert.Equal(workflow.StatusInterrupted, outcome.Status)
		assert.MustNoError(enginetest.ResumeOnly(ctx, eng, flowKey, nil))
		outcome, err = eng.Await(ctx, flowKey)
		assert.MustNoError(err)
		assert.Equal(workflow.StatusFailed, outcome.Status)
		assert.Contains(outcome.Error, "'approval'")
		assert.Contains(outcome.Error, "unique in its flow")
		assert.Len(stepsOf(t, eng, flowKey, "Handler"), 0, "the reuse was routed to onError")
	}

	t.Run("by_the_next_step", func(t *testing.T) {
		g := workflow.NewGraph("NextStep")
		g.SetURL("Manager", "interruptname/next-manager")
		g.SetURL("Director", "interruptname/next-director")
		g.SetURL("Handler", "interruptname/next-handler")
		g.AddTransitionChain("Manager", "Director", workflow.End)
		g.AddTransitionOnError("Director", "Handler")
		g.AddTransition("Handler", workflow.End)
		mux.HandleGraph("interruptname/next", g)
		mux.HandleTask("interruptname/next-manager", askUnder("approval"))
		mux.HandleTask("interruptname/next-director", askUnder("approval"))
		mux.HandleTask("interruptname/next-handler", noop)
		fails(t, "interruptname/next")
	})

	t.Run("by_the_next_round_of_a_loop", func(t *testing.T) {
		g := workflow.NewGraph("Loop")
		g.SetURL("Ask", "interruptname/loop-ask")
		g.AddTransitionGoto("Ask", "Ask")
		g.AddTransition("Ask", workflow.End)
		mux.HandleGraph("interruptname/loop", g)
		mux.HandleTask("interruptname/loop-ask", func(ctx context.Context, f *workflow.Flow) error {
			yield, err := f.Interrupt("approval", nil, nil)
			if yield || err != nil {
				return err
			}
			f.Goto("Ask")
			return nil
		})
		fails(t, "interruptname/loop")
	})

	// A step keeps its name through a flow.Retry, so another cannot take it, though the first does not ask again.
	t.Run("after_the_first_retried", func(t *testing.T) {
		g := workflow.NewGraph("AfterRetry")
		g.SetURL("First", "interruptname/retried-first")
		g.SetURL("Second", "interruptname/retried-second")
		g.AddTransitionChain("First", "Second", workflow.End)
		mux.HandleGraph("interruptname/retried", g)
		mux.HandleTask("interruptname/retried-first", func(ctx context.Context, f *workflow.Flow) error {
			if f.Attempt() > 0 {
				return nil
			}
			yield, err := f.Interrupt("approval", nil, nil)
			if yield || err != nil {
				return err
			}
			_, err = f.Retry(0, 1, 0, 0, 0)
			return err
		})
		mux.HandleTask("interruptname/retried-second", askUnder("approval"))
		fails(t, "interruptname/retried")
	})

	t.Run("by_two_branches_at_once", func(t *testing.T) {
		assert := testarossa.For(t)
		g := workflow.NewGraph("AtOnce")
		g.SetURL("Split", "interruptname/once-split")
		g.SetURL("Ask", "interruptname/once-ask")
		g.SetURL("Join", "interruptname/once-split")
		g.AddTransitionForEach("Split", "Ask", "items", "item")
		g.AddTransitionChain("Ask", "Join", workflow.End)
		g.SetFanIn("Join")
		mux.HandleGraph("interruptname/once", g)
		mux.HandleTask("interruptname/once-split", noop)
		mux.HandleTask("interruptname/once-ask", askUnder("approval"))
		for range 10 {
			flowKey, err := eng.Create(ctx, "interruptname/once", map[string]any{"items": []int{1, 2, 3}}, nil)
			assert.MustNoError(err)
			counts := map[string]int{}
			assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool {
				clear(counts)
				for _, s := range stepsOf(t, eng, flowKey, "Ask") {
					counts[s.Status]++
				}
				return counts[workflow.StatusInterrupted] == 1 && counts[workflow.StatusFailed] == 2
			}), "one branch waits and the others fail: %v", counts)
			assert.MustNoError(enginetest.ResumeOnly(ctx, eng, flowKey, nil))
			outcome, err := eng.Await(ctx, flowKey)
			assert.MustNoError(err)
			assert.Equal(workflow.StatusFailed, outcome.Status)
		}
	})
}

// TestInterruptNameFlow_NotReused pins what is no reuse of a name: two subgraphs called at once, each a flow of its
// own, a step that asks again after flow.Retry, and a Fork that runs the step again.
func TestInterruptNameFlow_NotReused(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(context.Background())
	eng.SetHost(mux)
	assert.MustNoError(eng.Startup(ctx))

	// completes answers prompts until the flow completes, and returns how many there were.
	completes := func(t *testing.T, flowKey string) (prompts int) {
		assert := testarossa.For(t)
		for {
			outcome, err := eng.Await(ctx, flowKey)
			assert.MustNoError(err)
			if outcome.Status != workflow.StatusInterrupted {
				assert.Equal(workflow.StatusCompleted, outcome.Status, "%s", outcome.Error)
				return prompts
			}
			prompts++
			assert.Must(assert.True(prompts < 10))
			waiting, err := eng.Interrupts(ctx, flowKey, workflow.InterruptQuery{Limit: 10})
			assert.MustNoError(err)
			assert.Must(assert.True(len(waiting) > 0))
			assert.MustNoError(eng.Resume(ctx, waiting[0].FlowKey, waiting[0].Name, nil))
		}
	}

	t.Run("by_two_subgraphs", func(t *testing.T) {
		assert := testarossa.For(t)
		child := workflow.NewGraph("Child")
		child.SetURL("Ask", "interruptname/sub-ask")
		child.AddTransition("Ask", workflow.End)
		mux.HandleGraph("interruptname/sub-child", child)
		mux.HandleTask("interruptname/sub-ask", askUnder("approval"))
		g := workflow.NewGraph("Parent")
		g.SetURL("Split", "interruptname/sub-split")
		g.SetURL("A", "interruptname/sub-call")
		g.SetURL("B", "interruptname/sub-call")
		g.SetURL("Join", "interruptname/sub-split")
		g.AddTransitionFanOut("Split", "A", "B")
		g.AddTransition("A", "Join")
		g.AddTransitionChain("B", "Join", workflow.End)
		g.SetFanIn("Join")
		mux.HandleGraph("interruptname/sub", g)
		mux.HandleTask("interruptname/sub-split", func(ctx context.Context, f *workflow.Flow) error { return nil })
		mux.HandleTask("interruptname/sub-call", func(ctx context.Context, f *workflow.Flow) error {
			_, err := f.Subgraph("interruptname/sub-child", nil, nil)
			return err
		})
		flowKey, err := eng.Create(ctx, "interruptname/sub", nil, nil)
		assert.MustNoError(err)
		assert.Must(assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool {
			waiting := 0
			for _, task := range []string{"A", "B"} {
				for _, s := range stepsOf(t, eng, flowKey, task) {
					assert.Equal("", s.InterruptName, "a step that called a subgraph asked nothing")
					if len(s.SubHistory) == 1 && s.SubHistory[0].Status == workflow.StatusInterrupted {
						assert.Equal("approval", s.SubHistory[0].InterruptName)
						waiting++
					}
				}
			}
			return waiting == 2
		}), "the two subgraphs never both waited"))
		assert.Equal(2, completes(t, flowKey))
	})

	t.Run("by_the_same_step_after_a_retry", func(t *testing.T) {
		for _, name := range []string{"approval", ""} {
			t.Run(fmt.Sprintf("%q", name), func(t *testing.T) {
				assert := testarossa.For(t)
				url := "interruptname/again-" + name
				g := workflow.NewGraph("Again")
				g.SetURL("Ask", url+"-ask")
				g.AddTransition("Ask", workflow.End)
				mux.HandleGraph(url, g)
				mux.HandleTask(url+"-ask", func(ctx context.Context, f *workflow.Flow) error {
					yield, err := f.Interrupt(name, nil, nil)
					if yield || err != nil {
						return err
					}
					if f.Attempt() == 0 {
						_, err = f.Retry(0, 1, 0, 0, 0)
					}
					return err
				})
				flowKey, err := eng.Create(ctx, url, nil, nil)
				assert.MustNoError(err)
				_, err = eng.Await(ctx, flowKey)
				assert.MustNoError(err)
				first := stepsOf(t, eng, flowKey, "Ask")[0].InterruptName
				assert.Equal(2, completes(t, flowKey))
				second := stepsOf(t, eng, flowKey, "Ask")[0].InterruptName
				if name != "" {
					assert.Equal(name, second)
				} else {
					assert.NotEqual(first, second, "a generated name is new for each asking")
				}
			})
		}
	})

	t.Run("by_a_fork", func(t *testing.T) {
		assert := testarossa.For(t)
		g := workflow.NewGraph("Forked")
		g.SetURL("Split", "interruptname/fork-split")
		g.SetURL("Manager", "interruptname/fork-manager")
		g.SetURL("Director", "interruptname/fork-director")
		g.SetURL("Join", "interruptname/fork-split")
		g.AddTransitionFanOut("Split", "Manager", "Director")
		g.AddTransition("Manager", "Join")
		g.AddTransitionChain("Director", "Join", workflow.End)
		g.SetFanIn("Join")
		mux.HandleGraph("interruptname/fork", g)
		mux.HandleTask("interruptname/fork-split", func(ctx context.Context, f *workflow.Flow) error { return nil })
		mux.HandleTask("interruptname/fork-manager", askUnder("manager"))
		mux.HandleTask("interruptname/fork-director", askUnder("director"))
		flowKey, err := eng.Create(ctx, "interruptname/fork", nil, nil)
		assert.MustNoError(err)
		completes(t, flowKey)
		forkKey, err := eng.Fork(ctx, stepsOf(t, eng, flowKey, "Director")[0].StepKey, nil, nil)
		assert.MustNoError(err)
		assert.Equal(1, completes(t, forkKey))
		managers, directors := stepsOf(t, eng, forkKey, "Manager"), stepsOf(t, eng, forkKey, "Director")
		assert.Must(assert.Len(managers, 1))
		assert.Must(assert.Len(directors, 1))
		assert.Equal("manager", managers[0].InterruptName, "a copied branch keeps its name")
		assert.Equal("director", directors[0].InterruptName)
	})
}

// TestInterruptNameFlow_Invalid pins that a name Flow.Interrupt would refuse, on a reply that did not come through it,
// fails the step without its onError.
func TestInterruptNameFlow_Invalid(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(context.Background())
	eng.SetHost(mux)
	assert.MustNoError(eng.Startup(ctx))

	g := workflow.NewGraph("Invalid")
	g.SetURL("Ask", "interruptname/invalid-ask")
	g.SetURL("Handler", "interruptname/invalid-handler")
	g.AddTransition("Ask", workflow.End)
	g.AddTransitionOnError("Ask", "Handler")
	g.AddTransition("Handler", workflow.End)
	mux.HandleGraph("interruptname/invalid", g)
	mux.HandleTask("interruptname/invalid-handler", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("interruptname/invalid-ask", func(ctx context.Context, f *workflow.Flow) error {
		reply, err := json.Marshal(map[string]any{"v": 1, "interrupt": true, "interruptName": f.GetString("name")})
		if err != nil {
			return err
		}
		return json.Unmarshal(reply, workflow.ResultCarrier(f))
	})
	for _, name := range []string{" padded", "línea", strings.Repeat("n", 513)} {
		_, outcome, err := eng.Run(ctx, "interruptname/invalid", map[string]any{"name": name}, nil)
		assert.MustNoError(err)
		assert.Equal(workflow.StatusFailed, outcome.Status, "%s", name)
		assert.Contains(outcome.Error, "invalid name")
	}
}
