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
	"net/http"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

const countEarly = "SELECT COUNT(*) FROM dwarf_early_resumes"

// earlyEngine is an engine that serves mux.
func earlyEngine(t *testing.T, mux *hosts.Mux) *Engine {
	t.Helper()
	e := NewEngineUnderTest(t.Name())
	t.Cleanup(func() { e.Shutdown(context.Background()) })
	e.SetHost(mux)
	testarossa.For(t).MustNoError(e.Startup(t.Context()))
	return e
}

// askFor is a task that asks under name and writes the answer to the field of that name.
func askFor(name string) func(ctx context.Context, f *workflow.Flow) error {
	return func(ctx context.Context, f *workflow.Flow) error {
		var reply struct {
			Answer string `json:"answer"`
		}
		yield, err := f.Interrupt(name, nil, &reply)
		if yield || err != nil {
			return err
		}
		return f.Set(name, reply.Answer)
	}
}

func answer(s string) map[string]any { return map[string]any{"answer": s} }

// neverInterrupted fails the test if the flow was reported interrupted.
func neverInterrupted(t *testing.T, e *Engine, flowKey string) {
	t.Helper()
	testarossa.For(t).Equal(0, e.diags.Seams().Visits(diagnostics.Join(diagnostics.CheckpointFlowStopped, flowKey, workflow.StatusInterrupted)), "the flow was reported interrupted")
}

// TestEarlyResume_TakenByThePromptItNames pins an answer that comes before its prompt: it is stored, the step that asks
// under its name takes it and never waits, and a second answer is a 409 before and after. It comes before the step
// exists, and while the step's task runs.
func TestEarlyResume_TakenByThePromptItNames(t *testing.T) {
	t.Parallel()
	for _, running := range []string{"Before", "Ask"} {
		t.Run("while_"+running+"_runs", func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			ctx := t.Context()
			inside, release := make(chan struct{}), make(chan struct{})
			hold := func(task string, then func(ctx context.Context, f *workflow.Flow) error) func(ctx context.Context, f *workflow.Flow) error {
				return func(ctx context.Context, f *workflow.Flow) error {
					if task == running {
						select {
						case inside <- struct{}{}:
							<-release
						case <-release:
						}
					}
					return then(ctx, f)
				}
			}
			mux := hosts.NewMux()
			g := workflow.NewGraph("Early")
			g.SetURL("Before", "early/before")
			g.SetURL("Ask", "early/ask")
			g.AddTransitionChain("Before", "Ask", workflow.End)
			mux.HandleGraph("early/g", g)
			mux.HandleTask("early/before", hold("Before", func(ctx context.Context, f *workflow.Flow) error { return nil }))
			mux.HandleTask("early/ask", hold("Ask", askFor("approval")))
			e := earlyEngine(t, mux)
			flowKey, err := e.Create(ctx, "early/g", nil, nil)
			assert.MustNoError(err)
			<-inside
			assert.NoError(e.Resume(ctx, flowKey, "approval", answer("first")))
			assert.Equal(1, enginetest.CountRows(t, e, 1, countEarly))
			assert.Equal(http.StatusConflict, errors.StatusCode(e.Resume(ctx, flowKey, "approval", answer("second"))), "while the first is stored")
			close(release)
			enginetest.AwaitFlowStatus(t, e, flowKey, workflow.StatusCompleted, 10*time.Second)
			out, err := e.Snapshot(ctx, flowKey)
			assert.MustNoError(err)
			assert.Equal("first", out.State.GetString("approval"))
			neverInterrupted(t, e, flowKey)
			assert.Equal(0, enginetest.CountRows(t, e, 1, countEarly), "the answer was taken")
			assert.Equal(http.StatusConflict, errors.StatusCode(e.Resume(ctx, flowKey, "approval", answer("third"))), "after it was taken")
			enginetest.AssertInvariants(t, e)
		})
	}
}

// TestEarlyResume_MeetsItsPrompt pins the two orders in which a Resume and its prompt can pass each other. A Resume that
// found no prompt, held while the prompt is raised, answers it rather than store its data beside it. An interrupt held
// before its transaction takes the answer stored meanwhile. In both, the flow completes with the answer, nothing is left
// stored, and a sibling's prompt still waits until its own.
func TestEarlyResume_MeetsItsPrompt(t *testing.T) {
	t.Parallel()
	for _, freeze := range []string{diagnostics.CheckpointResumeBeforeStore, diagnostics.CheckpointBeforeInterruptTx} {
		t.Run(freeze, func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			ctx := t.Context()
			mux := hosts.NewMux()
			child := workflow.NewGraph("MeetChild")
			child.SetURL("Split", "meet/noop")
			child.SetURL("A", "meet/a")
			child.SetURL("B", "meet/b")
			child.SetURL("Join", "meet/noop")
			child.AddTransitionFanOut("Split", "A", "B")
			child.AddTransition("A", "Join")
			child.AddTransitionChain("B", "Join", workflow.End)
			child.SetFanIn("Join")
			mux.HandleGraph("meet/child", child)
			root := workflow.NewGraph("MeetRoot")
			root.SetURL("Call", "meet/call")
			root.AddTransition("Call", workflow.End)
			mux.HandleGraph("meet/root", root)
			release := make(chan struct{})
			childKeys := make(chan string, 1)
			mux.HandleTask("meet/noop", func(ctx context.Context, f *workflow.Flow) error {
				select {
				case childKeys <- f.FlowKey():
				default:
				}
				return nil
			})
			mux.HandleTask("meet/a", askFor("a"))
			mux.HandleTask("meet/b", func(ctx context.Context, f *workflow.Flow) error {
				<-release
				return askFor("b")(ctx, f)
			})
			mux.HandleTask("meet/call", func(ctx context.Context, f *workflow.Flow) error {
				var out map[string]any
				yield, err := f.Subgraph("meet/child", nil, &out)
				if yield || err != nil {
					return err
				}
				return f.Set("child", out)
			})
			e := earlyEngine(t, mux)
			rootKey, err := e.Create(ctx, "meet/root", nil, nil)
			assert.MustNoError(err)
			childKey := <-childKeys
			assert.Equal([]string{"a"}, namesOf(promptsOf(t, e, rootKey, 1)))

			seams := e.diags.Seams()
			seams.Break(freeze)
			defer seams.Resume(freeze)
			reached := seams.Waiter(freeze)
			waitFor := func() {
				select {
				case <-reached:
				case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
					t.Fatal("never reached the checkpoint")
				}
			}
			if freeze == diagnostics.CheckpointResumeBeforeStore {
				resumed := make(chan error, 1)
				go func() { resumed <- e.Resume(ctx, childKey, "b", answer("yes")) }()
				waitFor()
				close(release)
				promptsOf(t, e, rootKey, 2)
				seams.Resume(freeze)
				assert.NoError(<-resumed)
			} else {
				close(release)
				waitFor()
				assert.NoError(e.Resume(ctx, childKey, "b", answer("yes")))
				seams.Resume(freeze)
				assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool { return enginetest.CountRows(t, e, 1, countEarly) == 0 }), "the answer was never taken")
			}
			assert.Equal([]string{"a"}, namesOf(promptsOf(t, e, rootKey, 1)), "the sibling still waits")
			for _, key := range []string{rootKey, childKey} {
				out, err := e.Snapshot(ctx, key)
				assert.MustNoError(err)
				assert.Equal(workflow.StatusInterrupted, out.Status)
			}
			enginetest.AssertInvariants(t, e)
			assert.NoError(e.Resume(ctx, childKey, "a", answer("no")))
			enginetest.AwaitFlowStatus(t, e, rootKey, workflow.StatusCompleted, 10*time.Second)
			out, err := e.Snapshot(ctx, rootKey)
			assert.MustNoError(err)
			var got map[string]any
			_, err = out.State.Get("child", &got)
			assert.NoError(err)
			assert.Equal("no", got["a"])
			assert.Equal("yes", got["b"])
			assert.Equal(0, enginetest.CountRows(t, e, 1, countEarly))
		})
	}
}

// TestEarlyResume_RacesItsPrompt lets answers and prompts race freely, many at once in one flow, each answer sent as its
// task begins: each is delivered exactly once, whichever came first, and none is left stored.
func TestEarlyResume_RacesItsPrompt(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	const width = 24
	mux := hosts.NewMux()
	g := workflow.NewGraph("Race")
	g.SetURL("Split", "race/noop")
	g.SetURL("Ask", "race/ask")
	g.SetURL("Join", "race/noop")
	g.SetReducer("answers", workflow.ReducerAppend)
	g.AddTransitionForEach("Split", "Ask", "items", "item")
	g.AddTransitionChain("Ask", "Join", workflow.End)
	g.SetFanIn("Join")
	mux.HandleGraph("race/g", g)
	mux.HandleTask("race/noop", func(ctx context.Context, f *workflow.Flow) error { return nil })
	begun := make(chan string, 2*width)
	mux.HandleTask("race/ask", func(ctx context.Context, f *workflow.Flow) error {
		var reply struct {
			Answer string `json:"answer"`
		}
		name := f.GetString("item")
		begun <- name
		yield, err := f.Interrupt(name, nil, &reply)
		if yield || err != nil {
			return err
		}
		return f.Set("answers", []string{reply.Answer})
	})
	e := earlyEngine(t, mux)
	var items []string
	for i := range width {
		items = append(items, "item-"+string(rune('a'+i)))
	}
	for range 3 {
		flowKey, err := e.Create(ctx, "race/g", map[string]any{"items": items}, nil)
		assert.MustNoError(err)
		sent := map[string]bool{}
		results := make(chan error, width)
		for len(sent) < width {
			name := <-begun // a step begins twice: to ask, and to take its answer
			if !sent[name] {
				sent[name] = true
				go func() { results <- e.Resume(ctx, flowKey, name, answer(name)) }()
			}
		}
		for range width {
			assert.NoError(<-results)
		}
		enginetest.AwaitFlowStatus(t, e, flowKey, workflow.StatusCompleted, 30*time.Second)
		out, err := e.Snapshot(ctx, flowKey)
		assert.MustNoError(err)
		assert.Equal(items, out.State.GetStrings("answers"))
		assert.Equal(0, enginetest.CountRows(t, e, 1, countEarly), "an answer was left stored")
		for len(begun) > 0 {
			<-begun
		}
	}
	enginetest.AssertInvariants(t, e)
}

// TestEarlyResume_AfterARetry pins a step that asked, was answered and retries: an answer under its name that comes
// before it asks again is stored for it, and it takes it. Another step that asks under the name meanwhile fails, and the
// stored answer is not given to it.
func TestEarlyResume_AfterARetry(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Again")
	g.SetURL("Split", "again/noop")
	g.SetURL("Ask", "again/ask")
	g.SetURL("Thief", "again/thief")
	g.SetURL("Join", "again/noop")
	g.AddTransitionFanOut("Split", "Ask", "Thief")
	g.AddTransition("Ask", "Join")
	g.AddTransitionChain("Thief", "Join", workflow.End)
	g.SetFanIn("Join")
	mux.HandleGraph("again/g", g)
	mux.HandleTask("again/noop", func(ctx context.Context, f *workflow.Flow) error { return nil })
	retried, release, thieve := make(chan struct{}), make(chan struct{}), make(chan struct{})
	answers := make(chan string, 2)
	mux.HandleTask("again/ask", func(ctx context.Context, f *workflow.Flow) error {
		if f.Attempt() == 1 {
			select {
			case retried <- struct{}{}:
				<-release
			case <-release:
			}
		}
		var reply struct {
			Answer string `json:"answer"`
		}
		yield, err := f.Interrupt("approval", nil, &reply)
		if yield || err != nil {
			return err
		}
		answers <- reply.Answer
		if f.Attempt() == 0 {
			_, err = f.Retry(0, 1, 0, 0, 0)
		}
		return err
	})
	mux.HandleTask("again/thief", func(ctx context.Context, f *workflow.Flow) error {
		<-thieve
		return askFor("approval")(ctx, f)
	})
	e := earlyEngine(t, mux)
	flowKey, err := e.Create(ctx, "again/g", nil, nil)
	assert.MustNoError(err)
	promptsOf(t, e, flowKey, 1)
	assert.NoError(e.Resume(ctx, flowKey, "approval", answer("first")))
	assert.Equal("first", <-answers)
	<-retried
	assert.NoError(e.Resume(ctx, flowKey, "approval", answer("second")), "the step has yet to ask again")
	close(thieve)
	assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool {
		return enginetest.CountRows(t, e, 1, "SELECT COUNT(*) FROM dwarf_steps WHERE task_name='Thief' AND status='"+workflow.StatusFailed+"'") == 1
	}), "the reuse never failed")
	assert.Equal(1, enginetest.CountRows(t, e, 1, countEarly), "the failed step left the answer where it was")
	close(release)
	assert.Equal("second", <-answers)
	enginetest.AwaitFlowStatus(t, e, flowKey, workflow.StatusFailed, 10*time.Second)
	assert.Equal(0, enginetest.CountRows(t, e, 1, countEarly))
}

// TestEarlyResume_LeftoversAreDeleted pins what happens to an answer that nobody takes: it stays while its flow is open,
// the janitor's job deletes it once the flow has closed, and a flow that closed takes no more.
func TestEarlyResume_LeftoversAreDeleted(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Leftover")
	g.SetURL("Ask", "leftover/ask")
	g.AddTransition("Ask", workflow.End)
	mux.HandleGraph("leftover/g", g)
	mux.HandleTask("leftover/ask", askFor("approval"))
	e := earlyEngine(t, mux)
	flowKey := createInterruptedFlow(t, e, "leftover/g")
	assert.NoError(e.Resume(ctx, flowKey, "aproval", answer("yes")), "a misspelled name is stored")
	e.drainJanitorKinds(ctx, janitor.JobEarlyResumes)
	assert.Equal(1, enginetest.CountRows(t, e, 1, countEarly), "its flow is open")
	assert.NoError(e.Resume(ctx, flowKey, "approval", answer("yes")))
	enginetest.AwaitFlowStatus(t, e, flowKey, workflow.StatusCompleted, 10*time.Second)
	assert.Equal(http.StatusConflict, errors.StatusCode(e.Resume(ctx, flowKey, "another", answer("yes"))), "its flow has closed")
	assert.Equal(1, enginetest.CountRows(t, e, 1, countEarly))
	e.drainJanitorKinds(ctx, janitor.JobEarlyResumes)
	assert.Equal(0, enginetest.CountRows(t, e, 1, countEarly))
}
