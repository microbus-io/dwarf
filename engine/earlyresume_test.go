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
	"cmp"
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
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
		return f.Set(cmp.Or(name, "answer"), reply.Answer)
	}
}

// taskGate is a channel that a task blocks on, and a function that opens it, once. Defer the function: a test that fails
// while its task is held would otherwise wait for it at the engine's shutdown.
func taskGate() (held chan struct{}, open func()) {
	held = make(chan struct{})
	return held, sync.OnceFunc(func() { close(held) })
}

// mustReceive waits for ch, and fails the test if nothing comes.
func mustReceive[T any](t *testing.T, ch <-chan T, what string) (v T) {
	t.Helper()
	select {
	case v = <-ch:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatalf("waited too long for %s", what)
	}
	return v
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
			inside := make(chan struct{})
			release, open := taskGate()
			defer open()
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
			mustReceive(t, inside, "the task to begin")
			assert.NoError(e.Resume(ctx, flowKey, "approval", answer("first")))
			assert.Equal(1, enginetest.CountRows(t, e, 1, countEarly))
			assert.Equal(http.StatusConflict, errors.StatusCode(e.Resume(ctx, flowKey, "approval", answer("second"))), "while the first is stored")
			open()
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

// TestEarlyResume_AGeneratedNameIsNoException pins that a generated name is checked as a chosen one is: an answer accepted
// under the name that the engine is about to generate is taken, not left stored beside a prompt that waits for it.
func TestEarlyResume_AGeneratedNameIsNoException(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	inside := make(chan struct{})
	release, open := taskGate()
	defer open()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Guessed")
	g.SetURL("Ask", "guessed/ask")
	g.AddTransition("Ask", workflow.End)
	mux.HandleGraph("guessed/g", g)
	var runs atomic.Int32
	mux.HandleTask("guessed/ask", func(ctx context.Context, f *workflow.Flow) error {
		if runs.Add(1) == 1 {
			close(inside)
			<-release
		}
		return askFor("")(ctx, f)
	})
	e := earlyEngine(t, mux)
	flowKey, err := e.Create(ctx, "guessed/g", nil, nil)
	assert.MustNoError(err)
	mustReceive(t, inside, "the task to begin")
	var stepID, leaseSeq int
	assert.MustNoError(firstShard(e).DB().QueryRowContext(ctx, "SELECT step_id, lease_seq FROM dwarf_steps").Scan(&stepID, &leaseSeq))
	assert.NoError(e.Resume(ctx, flowKey, generatedInterruptName("Ask", stepID, leaseSeq), answer("yes")))
	open()
	enginetest.AwaitFlowStatus(t, e, flowKey, workflow.StatusCompleted, 10*time.Second)
	neverInterrupted(t, e, flowKey)
	assert.Equal(0, enginetest.CountRows(t, e, 1, countEarly))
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
			release, open := taskGate()
			defer open()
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
			childKey := mustReceive(t, childKeys, "the child to begin")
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
				open()
				promptsOf(t, e, rootKey, 2)
				seams.Resume(freeze)
				assert.NoError(mustReceive(t, resumed, "the held Resume"))
			} else {
				open()
				waitFor()
				assert.NoError(e.Resume(ctx, childKey, "b", answer("yes")))
				seams.Resume(freeze)
				assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool { return enginetest.CountRows(t, e, 1, countEarly) == 0 }), "the answer was never taken")
			}
			assert.Equal([]string{"a"}, namesOf(promptsOf(t, e, rootKey, 1)), "the sibling still waits")
			// The invariants hold at rest, so B's arrival at its fan-in lands first.
			assert.Must(assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool {
				return enginetest.CountRows(t, e, 1, "SELECT COUNT(*) FROM dwarf_steps WHERE task_name='B' AND status='"+workflow.StatusCompleted+"' AND advancing=0") == 1
			}), "B never arrived"))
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
			name := mustReceive(t, begun, "a branch to begin") // a step begins twice: to ask, and to take its answer
			if !sent[name] {
				sent[name] = true
				go func() { results <- e.Resume(ctx, flowKey, name, answer(name)) }()
			}
		}
		for range width {
			assert.NoError(mustReceive(t, results, "a Resume"))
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
	retried := make(chan struct{})
	release, open := taskGate()
	defer open()
	thieve, letThieve := taskGate()
	defer letThieve()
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
	assert.Equal("first", mustReceive(t, answers, "the first answer"))
	mustReceive(t, retried, "the retry")
	assert.NoError(e.Resume(ctx, flowKey, "approval", answer("second")), "the step has yet to ask again")
	letThieve()
	assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool {
		return enginetest.CountRows(t, e, 1, "SELECT COUNT(*) FROM dwarf_steps WHERE task_name='Thief' AND status='"+workflow.StatusFailed+"'") == 1
	}), "the reuse never failed")
	assert.Equal(1, enginetest.CountRows(t, e, 1, countEarly), "the failed step left the answer where it was")
	open()
	assert.Equal("second", mustReceive(t, answers, "the second answer"))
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

// TestEarlyResume_StoresNothingForAStepOrFlowThatEnded pins the 409s of an answer that nothing can take: under the name of
// a step that asked, retried and ended without asking again, while its flow runs on; and to a flow that closes after
// Resume looked for the prompt and before it stores.
func TestEarlyResume_StoresNothingForAStepOrFlowThatEnded(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	inside := make(chan struct{})
	release, open := taskGate()
	defer open()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Ended")
	g.SetURL("Ask", "ended/ask")
	g.SetURL("Hold", "ended/hold")
	g.AddTransitionChain("Ask", "Hold", workflow.End)
	mux.HandleGraph("ended/g", g)
	mux.HandleTask("ended/ask", func(ctx context.Context, f *workflow.Flow) error {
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
	mux.HandleTask("ended/hold", func(ctx context.Context, f *workflow.Flow) error {
		close(inside)
		<-release
		return nil
	})
	e := earlyEngine(t, mux)
	flowKey := createInterruptedFlow(t, e, "ended/g")
	assert.NoError(e.Resume(ctx, flowKey, "approval", nil))
	mustReceive(t, inside, "the task to begin")
	assert.Equal(http.StatusConflict, errors.StatusCode(e.Resume(ctx, flowKey, "approval", nil)), "its step ended")

	const freeze = diagnostics.CheckpointResumeBeforeStore
	e.diags.Seams().Break(freeze)
	defer e.diags.Seams().Resume(freeze)
	reached := e.diags.Seams().Waiter(freeze)
	resumed := make(chan error, 1)
	go func() { resumed <- e.Resume(ctx, flowKey, "another", nil) }()
	select {
	case <-reached:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("Resume never reached its store")
	}
	open()
	enginetest.AwaitFlowStatus(t, e, flowKey, workflow.StatusCompleted, 10*time.Second)
	e.diags.Seams().Resume(freeze)
	assert.Equal(http.StatusConflict, errors.StatusCode(mustReceive(t, resumed, "the held Resume")), "its flow closed")
	assert.Equal(0, enginetest.CountRows(t, e, 1, countEarly))
}

// TestEarlyResume_ATerminatingTreeTakesNone pins that a tree being terminated takes no answer to store, by the root's key
// or a subflow's, whose own row does not show it.
func TestEarlyResume_ATerminatingTreeTakesNone(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	root := workflow.NewGraph("DyingRoot")
	root.SetURL("Call", "dying/call")
	root.AddTransition("Call", workflow.End)
	mux.HandleGraph("dying/root", root)
	child := workflow.NewGraph("DyingChild")
	child.SetURL("Ask", "dying/ask")
	child.AddTransition("Ask", workflow.End)
	mux.HandleGraph("dying/child", child)
	mux.HandleTask("dying/call", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Subgraph("dying/child", nil, nil)
		return err
	})
	mux.HandleTask("dying/ask", askFor("approval"))
	e := earlyEngine(t, mux)
	rootKey := createInterruptedFlow(t, e, "dying/root")
	childKey := enginetest.OnlyPrompt(t, e, rootKey).FlowKey
	assert.NoError(e.Terminate(ctx, rootKey, "stop")) // the janitors run only when a test drives them, so it stays open
	for _, key := range []string{rootKey, childKey} {
		assert.Equal(http.StatusConflict, errors.StatusCode(e.Resume(ctx, key, "later", nil)))
	}
	assert.Equal(0, enginetest.CountRows(t, e, 1, countEarly))
	enginetest.AwaitDrained(t, e, rootKey, workflow.StatusTerminated, 10*time.Second)
}

// TestEarlyResume_StoredWhileTheInterruptWaitsForItsFlow pins that an interrupt sees what committed while it waited for
// the flow row's lock: an answer stored by the transaction that holds the lock. At REPEATABLE READ, MySQL and MariaDB
// serve the interrupt's plain reads from the snapshot its first one takes, which must therefore come after the lock. The
// holder commits half a second after the interrupt began; committed too soon, the test passes without having waited.
func TestEarlyResume_StoredWhileTheInterruptWaitsForItsFlow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Waits")
	g.SetURL("Ask", "waits/ask")
	g.AddTransition("Ask", workflow.End)
	mux.HandleGraph("waits/g", g)
	mux.HandleTask("waits/ask", askFor("approval"))
	e := earlyEngine(t, mux)
	db := firstShard(e).DB()
	if db.DriverName() == "sqlite" {
		t.Skip("SQLite has one writer, so the interrupt waits before its first statement")
	}
	const freeze = diagnostics.CheckpointBeforeInterruptTx
	e.diags.Seams().Break(freeze)
	defer e.diags.Seams().Resume(freeze)
	reached := e.diags.Seams().Waiter(freeze)
	flowKey, err := e.Create(ctx, "waits/g", nil, nil)
	assert.MustNoError(err)
	select {
	case <-reached:
	case <-time.After(10 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("the task never asked")
	}
	_, _, flowID, _, err := keys.ParseFlowKey(flowKey)
	assert.MustNoError(err)
	assert.MustNoError(db.Transact(ctx, func(tx *sequel.Tx) error {
		if _, err := lockFlowRows(ctx, tx, "flow_id=?", flowID); err != nil {
			return err
		}
		e.diags.Seams().Resume(freeze)
		time.Sleep(500 * time.Millisecond)
		_, err := tx.ExecContext(ctx, "INSERT INTO dwarf_early_resumes (flow_id, interrupt_name, resume_data, resume_data_bytes) VALUES (?, 'approval', ?, 2)", flowID, emptyJSON)
		return err
	}))
	enginetest.AwaitFlowStatus(t, e, flowKey, workflow.StatusCompleted, 10*time.Second)
	neverInterrupted(t, e, flowKey)
}
