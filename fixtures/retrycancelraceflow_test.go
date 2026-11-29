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
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestRetryCancelRaceflow pins that a Retry armed by a task whose step a Terminate took back changes nothing. The
// stops job takes the running step back from its worker - a new lease generation - and its next claim preempts it
// terminated; if the task then arms flow.Retry, a rewind that landed would flip the immutable terminated step back to
// `pending` (with a backoff not_before minutes out) and reap the now-closed tree's subgraph children - a transient
// zombie plus an immutability violation. The rewind is fenced on the generation and guarded on `status='running'`,
// so the step stays terminated and is never re-dispatched. Here the take-back's generation fences it;
// TestRetryRewindVsTerminate_Deterministic pins the status guard, against a termination that writes no generation.
func TestRetryCancelRaceflow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.Must(assert.NoError(eng.Startup(t.Context())))

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var invocations atomic.Int32

	graph := workflow.NewGraph("RetryCancelRace")
	graph.SetURL("Work", "retrycancelraceflow.verify:428/work")
	graph.AddTransitionChain("Work", workflow.End)
	mux.HandleGraph("retrycancelraceflow.verify:428/retry-cancel-race", graph)

	mux.HandleTask("retrycancelraceflow.verify:428/work", func(ctx context.Context, f *workflow.Flow) error {
		if invocations.Add(1) != 1 {
			// A revived zombie dispatch would land here; the guard means it never does.
			return nil
		}
		started <- struct{}{}
		<-release // hold the step in `running` until the test has terminated the flow
		// Arm a retry with a long backoff: without the guard the terminated step would be flipped to
		// `pending` with a not_before ~10s out, which the assertion window below would observe.
		f.Retry(10*time.Second, 2, 30*time.Second, time.Hour)
		return nil
	})

	flowKey, err := eng.Create(ctx, "retrycancelraceflow.verify:428/retry-cancel-race", nil, nil)
	if !assert.NoError(err) {
		return
	}

	// Wait until the task is executing, so the step is definitively `running`.
	select {
	case <-started:
	case <-time.After(5 * time.Second * enginetest.TimeoutScale()):
		assert.True(false, "task never started")
		return
	}

	// Terminate mid-task: the stops job takes the running step back from its worker, its claim preempts it, and the
	// flow closes terminated while the task is still held.
	if !assert.NoError(eng.Terminate(ctx, flowKey, "abort mid-task")) {
		return
	}
	enginetest.AwaitDrainedKinds(t, eng, flowKey, workflow.StatusTerminated, time.Minute, janitor.JobStops)

	// Release the task; it now arms flow.Retry, and the worker runs the retry-rewind branch, fenced by the take-back.
	close(release)

	// Invariant: the terminated step is never revived. With the guard it stays `terminated` (attempt 0);
	// without it the step flips to `pending` (attempt 1) and PERSISTS there for the ~10s retry backoff, so
	// one reading taken after the window has closed is as strong as the two seconds of polling this
	// replaces - and the window closes on the dispatcher's own terms rather than on a clock. Two pushing
	// cycles are the dispatcher demonstrably looking for pending candidates and finding none.
	enginetest.AwaitShardCycles(t, eng, 2)

	final := stepRecordByTask(t, eng, flowKey, "Work")
	assert.Equal(workflow.StatusTerminated, final.Status)
	assert.Equal(0, final.Attempt)
	// The zombie re-dispatch never re-ran the task.
	assert.Equal(int32(1), invocations.Load())
}

// stepRecordByTask returns the full history record of the first step whose task matches taskName.
func stepRecordByTask(t *testing.T, eng *engine.Engine, flowKey, taskName string) workflow.FlowStep {
	t.Helper()
	assert := testarossa.For(t)
	hist, err := eng.History(context.Background(), flowKey)
	assert.NoError(err)
	for _, s := range hist {
		if s.TaskName == taskName {
			return s
		}
	}
	return workflow.FlowStep{}
}
