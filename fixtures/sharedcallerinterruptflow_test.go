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
	"fmt"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestSharedCallerInterrupt_EachLeafIsResumedInTurn pins Resume of a tree whose two interrupted leaves share a caller:
// a subgraph child whose two fan-out branches each wait on a human, called by the root's one step - directly, and
// through a middle subgraph, two levels down. The first Resume answers one branch and leaves the caller, and every flow
// above it, interrupted on the other, which Snapshot then reports; the second answers it, and the tree completes.
// Re-parking the caller on the first Resume left the root running with a branch still waiting, and the second Resume a
// 409.
func TestSharedCallerInterrupt_EachLeafIsResumedInTurn(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		entry string
	}{{"one_level", "sharedcaller.verify:428/root"}, {"two_levels", "sharedcaller.verify:428/outer"}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			ctx := context.Background()

			mux := hosts.NewMux()
			call := func(child string) func(ctx context.Context, f *workflow.Flow) error {
				return func(ctx context.Context, f *workflow.Flow) error {
					var out map[string]any
					yield, err := f.Subgraph(child, nil, &out)
					if yield || err != nil {
						return err
					}
					return f.Set("answers", out["answers"])
				}
			}
			for _, g := range []struct{ name, url, child string }{
				{"Root", "sharedcaller.verify:428/root", "sharedcaller.verify:428/child"},
				{"Outer", "sharedcaller.verify:428/outer", "sharedcaller.verify:428/root"},
			} {
				graph := workflow.NewGraph(g.name)
				graph.SetURL("Call", g.url+"-call")
				graph.AddTransition("Call", workflow.End)
				mux.HandleGraph(g.url, graph)
				mux.HandleTask(g.url+"-call", call(g.child))
			}
			child := workflow.NewGraph("Child")
			child.SetURL("Src", "sharedcaller.verify:428/src")
			child.SetURL("A", "sharedcaller.verify:428/a")
			child.SetURL("B", "sharedcaller.verify:428/b")
			child.SetURL("J", "sharedcaller.verify:428/j")
			child.SetFanIn("J")
			child.SetReducer("answers", workflow.ReducerAppend)
			child.AddTransition("Src", "A")
			child.AddTransition("Src", "B")
			child.AddTransition("A", "J")
			child.AddTransition("B", "J")
			child.AddTransition("J", workflow.End)
			mux.HandleGraph("sharedcaller.verify:428/child", child)

			// B asks only once A has asked, so A's prompt is the first to reach the shared caller.
			gateB := make(chan struct{})
			ask := func(branch string, gate chan struct{}) func(ctx context.Context, f *workflow.Flow) error {
				return func(ctx context.Context, f *workflow.Flow) error {
					if gate != nil {
						select {
						case <-gate:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					var answer map[string]any
					yield, err := f.Interrupt("", map[string]any{"branch": branch}, &answer)
					if yield || err != nil {
						return err
					}
					return f.Set("answers", []any{branch + "=" + fmt.Sprint(answer["a"])})
				}
			}
			mux.HandleTask("sharedcaller.verify:428/src", func(ctx context.Context, f *workflow.Flow) error { return nil })
			mux.HandleTask("sharedcaller.verify:428/a", ask("A", nil))
			mux.HandleTask("sharedcaller.verify:428/b", ask("B", gateB))
			mux.HandleTask("sharedcaller.verify:428/j", func(ctx context.Context, f *workflow.Flow) error { return nil })

			eng := engine.NewEngineUnderTest(t.Name())
			defer eng.Shutdown(ctx)
			assert.NoError(eng.SetMaxWorkers(4))
			eng.SetHost(mux)
			assert.MustNoError(eng.Startup(t.Context()))

			flowKey, err := eng.Create(ctx, tc.entry, nil, nil)
			assert.MustNoError(err)
			awaitPropagatedInterrupts(t, eng, flowKey, 1, time.Minute)
			close(gateB)
			awaitPropagatedInterrupts(t, eng, flowKey, 2, time.Minute)
			out, err := eng.Snapshot(ctx, flowKey)
			assert.NoError(err)
			assert.Equal(workflow.StatusInterrupted, out.Status)
			assert.Equal("A", stateVal(out.InterruptPayload, "branch"))

			// The first Resume answers A. B still waits below the shared caller, so the root stays interrupted, on B.
			assert.MustNoError(enginetest.ResumeTask(ctx, eng, flowKey, "A", map[string]any{"a": "yes"}))
			out, err = eng.Snapshot(ctx, flowKey)
			assert.NoError(err)
			assert.Equal(workflow.StatusInterrupted, out.Status, "B still waits")
			assert.Equal("B", stateVal(out.InterruptPayload, "branch"), "Snapshot reports the prompt still waiting")

			assert.MustNoError(enginetest.ResumeOnly(ctx, eng, flowKey, map[string]any{"a": "no"}))
			enginetest.AwaitFlowStatus(t, eng, flowKey, workflow.StatusCompleted, time.Minute)
			final, err := eng.Snapshot(ctx, flowKey)
			assert.NoError(err)
			assert.Equal([]any{"A=yes", "B=no"}, stateVal(final.State, "answers"))
		})
	}
}
