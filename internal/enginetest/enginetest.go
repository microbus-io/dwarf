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

// Package enginetest holds test helpers for an engine, which the tests of several packages share: helpers that wait
// for a flow or for the engine to reach a point, that answer interrupts and list flows, and [AssertInvariants], which
// checks what the engine left in the database.
//
//	flowKey, err := eng.Create(ctx, workflowURL, nil, nil)
//	// ...
//	enginetest.AwaitAndAssertComplete(t, eng, flowKey)
//	enginetest.AssertInvariants(t, eng)
//
// Pass an *engine.Engine wherever a helper takes an [Engine] or another of the interfaces here. Many helpers wait on
// checkpoints, which an engine passes only in a test binary. Call the helpers that take a *testing.T from the test's
// own goroutine, and not from a task, because they can end the test.
//
// Every timeout is there to catch a hang, and is 5 times as long under -race. Pass it unscaled.
//
// A helper belongs here if several packages use it and it needs only the engine's operations and package accessors.
// This package must not import package engine, whose own tests import this one.
package enginetest

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/internal/accessors"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/seamster"
	"github.com/microbus-io/testarossa"
)

// Engine holds the operations of *engine.Engine that most helpers use. Always pass an *engine.Engine: the helpers also
// hand it to package accessors, which panics on any other type.
type Engine interface {
	Run(ctx context.Context, workflowURL string, initialState any, opts *workflow.FlowOptions) (string, *workflow.FlowOutcome, error)
	Await(ctx context.Context, flowKey string) (*workflow.FlowOutcome, error)
}

// AwaitFlowStatus waits until this engine has brought the flow to the status want, and ends the test if that takes
// longer than the timeout. It returns at once if that already happened. want is a status in which a flow stops:
// completed, failed, terminated, cancelled or interrupted. The status is committed when AwaitFlowStatus returns.
//
// It has two limits. It sees only what this engine did, so it does not return for a flow that another replica stopped.
// And if the flow had the status before, as one that is interrupted for the second time, it returns at once: arm a
// Waiter of the engine's seams before you trigger the second stop instead.
func AwaitFlowStatus(t *testing.T, e Engine, flowKey, want string, timeout time.Duration) {
	t.Helper()
	stopped := diagnostics.Join(diagnostics.CheckpointFlowStopped, flowKey, want)
	reached := accessors.Seams(e).Waiter(stopped) // arm first...
	if accessors.Seams(e).Visits(stopped) > 0 {
		return // ...then catch a stop that beat us to it
	}
	select {
	case <-reached:
	case <-time.After(timeout * testTimeoutScale):
		t.Fatalf("flow %s never reached status %q within %s", flowKey, want, timeout*testTimeoutScale)
	}
}

// AwaitDrained waits until this engine has brought the flow to the status want, and runs the engine's background jobs
// while it waits. Use it where the flow needs those jobs to stop, in a test whose engine does not run them by itself:
// after a Terminate, for example, they wake the steps that sleep or are interrupted. It ends the test if the timeout
// passes, which covers the jobs too. It returns at once if the flow had the status before.
func AwaitDrained(t *testing.T, e Engine, flowKey, want string, timeout time.Duration) {
	t.Helper()
	awaitDrained(t, e, flowKey, want, timeout, func(ctx context.Context) { accessors.DrainJanitors(e, ctx) })
}

// AwaitDrainedKinds is [AwaitDrained] running only the background jobs of the given kinds, for a test that these jobs
// alone bring the flow to the status want. A kind is one of the job names of package janitor, such as janitor.JobStops.
// With no kinds, it runs no jobs and only waits.
func AwaitDrainedKinds(t *testing.T, e Engine, flowKey, want string, timeout time.Duration, kinds ...string) {
	t.Helper()
	awaitDrained(t, e, flowKey, want, timeout, func(ctx context.Context) { accessors.DrainJanitorKinds(e, ctx, kinds...) })
}

// Resumer holds the operations of *engine.Engine with which a helper finds and answers interrupts.
type Resumer interface {
	Interrupts(ctx context.Context, flowKey string) ([]workflow.Interrupt, error)
	Resume(ctx context.Context, flowKey string, name string, resumeData any) error
}

// ResumeOnly answers the interrupt that waits in a flow or its subgraphs, whatever its name. It returns an error if
// there is not exactly one. If several can wait, use [ResumeTask], or Engine.Resume with a name.
func ResumeOnly(ctx context.Context, e Resumer, flowKey string, resumeData any) error {
	return ResumeTask(ctx, e, flowKey, "", resumeData)
}

// ResumeTask answers the interrupt of the named task that waits in a flow or its subgraphs, or that of any task if the
// name is empty. It returns an error if there is not exactly one.
func ResumeTask(ctx context.Context, e Resumer, flowKey string, task string, resumeData any) error {
	prompts, err := e.Interrupts(ctx, flowKey)
	if err != nil {
		return err
	}
	prompts = slices.DeleteFunc(prompts, func(p workflow.Interrupt) bool { return task != "" && p.TaskName != task })
	if len(prompts) != 1 {
		return fmt.Errorf("the flow waits on %d prompts of task %q, not on one", len(prompts), task)
	}
	return e.Resume(ctx, prompts[0].FlowKey, prompts[0].Name, resumeData)
}

// OnlyPrompt returns the interrupt that waits in a flow or its subgraphs, and ends the test if there is not exactly
// one.
func OnlyPrompt(t *testing.T, e Resumer, flowKey string) workflow.Interrupt {
	t.Helper()
	prompts, err := e.Interrupts(t.Context(), flowKey)
	if err != nil {
		t.Fatal(err)
	}
	if len(prompts) != 1 {
		t.Fatalf("the flow waits on %d prompts, not on one", len(prompts))
	}
	return prompts[0]
}

// Snapshotter is an [Engine] with which a helper also reads the outcome of a flow without waiting for it.
type Snapshotter interface {
	Engine
	Snapshot(ctx context.Context, flowKey string) (*workflow.FlowOutcome, error)
}

// AwaitCancelWalked runs the background job that carries out a Cancel until it is done with the flow, which is when
// the flow's outcome no longer has Cancelling set. By then, the job has woken the steps that slept or were
// interrupted, and has left alone a step that is still running. A test that cancels a flow while a task runs can
// therefore call it before it lets the task return. It ends the test if the timeout passes, or if it cannot read the
// flow.
func AwaitCancelWalked(t *testing.T, e Snapshotter, flowKey string, timeout time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout*testTimeoutScale)
	defer cancel()
	for {
		accessors.DrainJanitorKinds(e, ctx, janitor.JobStops)
		out, err := e.Snapshot(ctx, flowKey)
		if err == nil && !out.Cancelling {
			return
		}
		if ctx.Err() != nil {
			t.Fatalf("the Cancel's work on %s never ended within %s", flowKey, timeout*testTimeoutScale)
		}
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// awaitDrained waits for flowKey to reach want, running drain between waits.
func awaitDrained(t *testing.T, e Engine, flowKey, want string, timeout time.Duration, drain func(ctx context.Context)) {
	t.Helper()
	stopped := diagnostics.Join(diagnostics.CheckpointFlowStopped, flowKey, want)
	deadline := time.Now().Add(timeout * testTimeoutScale)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	for {
		reached := accessors.Seams(e).Waiter(stopped) // arm first, as AwaitFlowStatus does
		if accessors.Seams(e).Visits(stopped) > 0 {
			return
		}
		drain(ctx)
		select {
		case <-reached:
			return
		case <-time.After(20 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("flow %s never reached status %q within %s, the janitors drained", flowKey, want, timeout*testTimeoutScale)
		}
	}
}

// BoundedRun runs a flow without initial state and returns its outcome, whatever its status. If Run returns an error,
// which includes a flow that does not stop within 15 seconds, or 75 under -race, the test fails but goes on, and the
// outcome may be nil.
func BoundedRun(t *testing.T, e Engine, url string) *workflow.FlowOutcome {
	t.Helper()
	assert := testarossa.For(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second*testTimeoutScale)
	defer cancel()
	_, out, err := e.Run(ctx, url, nil, nil)
	assert.NoError(err)
	return out
}

// BoundedAwait waits for a flow to stop, for up to 30 seconds, or 150 under -race. It does not fail the test: after
// that time, it returns the error of Engine.Await.
func BoundedAwait(t *testing.T, e Engine, flowKey string) (*workflow.FlowOutcome, error) {
	t.Helper()
	awaitCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second*testTimeoutScale)
	defer cancel()
	return e.Await(awaitCtx, flowKey)
}

// AwaitAndAssertComplete waits for a flow to stop, for up to 30 seconds, or 150 under -race, and asserts that it
// completed. It returns the outcome also if the flow stopped in another status, and nil if it did not stop in time.
func AwaitAndAssertComplete(t *testing.T, e Engine, flowKey string) *workflow.FlowOutcome {
	t.Helper()
	assert := testarossa.For(t)
	out, err := BoundedAwait(t, e, flowKey)
	if !assert.NoError(err) || !assert.NotNil(out) {
		return nil
	}
	assert.Equal(workflow.StatusCompleted, out.Status)
	return out
}

// TimeoutScale returns the factor by which the helpers here lengthen their timeouts: 1 normally, and 5 under -race. A
// test that sets a timeout of its own multiplies it by this factor, because -race slows the engine down. Scale only a
// timeout that catches a hang, and never a duration that the test asserts on.
func TimeoutScale() time.Duration { return testTimeoutScale }

// Race reports whether the test binary was built with -race, for a test that needs another engine configuration there
// and not just a longer timeout.
func Race() bool { return raceEnabled }

// AwaitVisits waits until the engine has passed the named checkpoint n more times, counted from the call, and ends the
// test if that takes longer than the timeout, which covers all n. checkpointName is a constant of package diagnostics,
// joined with an entity where the constant's comment says so.
//
// Use it to give the engine its chance to do something, instead of a sleep: a slow machine makes each pass later, and
// not fewer of them. Passes before the call do not count. If what you wait for can happen before the call, use
// [AwaitVisitCount].
func AwaitVisits(t *testing.T, seams *seamster.Seamster, n int, timeout time.Duration, checkpointName string) {
	t.Helper()
	AwaitVisitCount(t, seams, seams.Visits(checkpointName)+n, timeout, checkpointName)
}

// AwaitVisitCount waits until the engine has passed the named checkpoint want times in all since it was made, and ends
// the test if that takes longer than the timeout. To count from an earlier moment, read the count there:
//
//	base := seams.Visits(name)
//	// trigger the events
//	enginetest.AwaitVisitCount(t, seams, base+n, timeout, name)
//
// A caller that a Break holds at the checkpoint counts as having passed it.
func AwaitVisitCount(t *testing.T, seams *seamster.Seamster, want int, timeout time.Duration, checkpointName string) {
	t.Helper()
	deadline := time.After(timeout * testTimeoutScale)
	for {
		reached := seams.Waiter(checkpointName) // arm FIRST...
		got := seams.Visits(checkpointName)     // ...then read
		if got >= want {
			return
		}
		select {
		case <-reached:
			if seams.Visits(checkpointName) == got {
				time.Sleep(time.Millisecond) // closed by a caller the breakpoint holds, not by an arrival
			}
		case <-deadline:
			t.Fatalf("checkpoint %q reached %d of the %d times awaited within %s",
				checkpointName, seams.Visits(checkpointName), want, timeout*testTimeoutScale)
		}
	}
}

// AwaitShardCycles waits until the engine has scanned every shard for due steps extra more times, and has then replaced
// the cached steps of every shard extra more times. Use it before you assert the order in which steps run: once it
// returns, the engine chooses among all the steps that were committed before the call. No amount of waiting time takes
// its place, because each shard goes at its own pace.
//
// Pass 2 for extra. A scan or a replacement that was already under way at the call may have missed the new steps, and
// only the second is sure to have seen them.
//
// The engine must dispatch every one of its shards. It does not scan a shard that it does not dispatch, so with such a
// shard, or with an engine that has no workers, AwaitShardCycles ends the test after a minute, or 5 under -race.
func AwaitShardCycles(t *testing.T, e Engine, extra int) {
	t.Helper()
	shards := accessors.DB(e).Indices()
	// Every shard scans before any shard's pushes are awaited, so no shard can satisfy its push count
	// against a plan built before a peer had reported.
	for _, shard := range shards {
		AwaitVisits(t, accessors.Seams(e), extra, time.Minute, diagnostics.Join(diagnostics.CheckpointRefillTallyDone, strconv.Itoa(shard)))
	}
	for _, shard := range shards {
		AwaitVisits(t, accessors.Seams(e), extra, time.Minute, diagnostics.Join(diagnostics.CheckpointRefillCycleDone, strconv.Itoa(shard)))
	}
}
