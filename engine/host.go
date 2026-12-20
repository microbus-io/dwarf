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

	"github.com/microbus-io/dwarf/workflow"
)

// Host is the contract between the dwarf engine and the surrounding host application. The engine owns no
// transport of its own; it reaches workflow graphs and tasks exclusively through the host. Register it
// once via Engine.SetHost.
//
// A host supplies only the graphs and the task dispatch below. Replicas sharing a database coordinate by
// reading it: pending work, flow outcomes and fleet membership are all discovered by polling, on cadences the
// engine sets.
type Host interface {
	// LoadGraph fetches a workflow graph definition by its URL (the addressable resolve key passed to
	// Create). The flow's opaque baggage rides on ctx; read it with workflow.BaggageFrom(ctx) if loading
	// is identity-dependent (authz, per-actor graphs). The engine validates the returned graph
	// (graph.Validate) at Create and at subgraph spawn, so the host need not: returning (nil, nil) yields a
	// 404 and a structurally invalid graph a 400, rather than a later dispatch-time failure.
	//
	// Return (nil, nil) for a graph that does not exist, and an error with status 503 when the graph's source
	// cannot be reached right now. At Create the error is returned to the caller; at a subgraph spawn it is
	// returned to the calling task from flow.Subgraph, status code included, so the task can retry a 503 and
	// give up on a 404. The engine itself reads no status code.
	//
	// At a subgraph spawn the load is part of the calling task's execution: ctx ends with what is left of the
	// task's time budget, so honor it. A load the budget cuts short, or one the task's budget left no time for,
	// is returned from flow.Subgraph as a 408.
	LoadGraph(ctx context.Context, workflowURL string) (graph *workflow.Graph, err error)

	// ExecuteTask executes a single task within a workflow. taskURL is the task's dispatch URL (the real
	// downstream address), not the task's name in the graph. The flow carrier has its state pre-populated; the
	// executor should call the task and let it write changes to the flow. The flow's opaque baggage rides
	// on ctx - read it with workflow.BaggageFrom(ctx) (e.g. to mint a token).
	//
	// Execution is at-least-once and may be concurrent: a task can run more than once, and if a worker's
	// lease is lost while it is still running (a task that overruns its ctx deadline, or a forward DB-clock
	// step past the lease) a second worker re-runs it in parallel. The engine guarantees the flow's
	// persisted state reflects exactly one execution, but exactly-once side effects are the task's
	// responsibility - tasks must be idempotent. Honor the ctx deadline (it bounds the step's time budget);
	// a task that ignores it can only be recovered by lease expiry, not cancelled.
	//
	// Shutdown can cancel ctx before its deadline, to stop a call still running when the engine must stop. A call
	// cancelled that way that returns an error is run again, but no sooner than its deadline plus 30 seconds, so a run
	// that goes on where the host sent it does not overlap the next; one the host redelivers counts as any Redeliver
	// and waits for the later of its backoff and that time. That holds only if the host:
	//   - starts no work on a ctx that has already ended;
	//   - carries the deadline to wherever the task runs, and ends the task there by it;
	//   - reports a task ended by cancellation as an error, never as a success, which is recorded and moves the flow
	//     on.
	//
	// A host that cannot reach the task's worker may wait for it with flow.Redeliver, up to a horizon of its own:
	//
	//	if yield, err := flow.Redeliver(time.Second, 2, 30*time.Second, 0.2, horizon); yield || err != nil {
	//		return err // nil while it waits; the flow's cancellation, which the host must return as it is
	//	}
	//	return errors.New("no worker for %s", taskURL, http.StatusServiceUnavailable)
	//
	// The step comes back as it stands - its resume data, its subgraph's result, its attempt - and the wait counts
	// toward flow.Redeliveries. A host that drops Redeliver's error and returns its own leaves that error on the step,
	// which receives the cancellation all the same.
	//
	// Redeliver is the host's alone. After the task ran, the host checks what it returned with
	// workflow.ValidateResult and returns that error as the task's, so a task that armed Redeliver fails. The check
	// belongs to the layer that ran the task or decoded its reply: a host that delegates to hosts.Mux or hosts.Remote
	// leaves it to them.
	//
	//	if err := runTask(ctx, taskURL, flow); err != nil {
	//		return err
	//	}
	//	err := workflow.ValidateResult(flow)
	//	return errors.Trace(err)
	//
	// After ExecuteTask returns, the engine reads only the flow's changes and its control signals. A host that
	// reaches its task across a process boundary carries the flow as JSON - workflow.RequestCarrier going out,
	// workflow.ResultCarrier coming back - and the reply need not carry the state; whatever
	// else it carries is not read.
	ExecuteTask(ctx context.Context, taskURL string, flow *workflow.Flow) error
}

// noopHost is a Host whose methods all do nothing (LoadGraph/ExecuteTask return nil). Used by tests that
// only exercise schema/lifecycle, not dispatch.
type noopHost struct{}

func (noopHost) LoadGraph(ctx context.Context, workflowURL string) (*workflow.Graph, error) {
	return nil, nil
}
func (noopHost) ExecuteTask(ctx context.Context, taskURL string, flow *workflow.Flow) error {
	return nil
}
