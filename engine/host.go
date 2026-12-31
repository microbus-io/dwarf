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

// Host connects the engine to your application: it loads the workflow graphs and runs the tasks. Implement it, or use
// one from the package github.com/microbus-io/dwarf/hosts, and register it with [Engine.SetHost].
//
// The engine calls both methods from many goroutines at once, so they must be safe for concurrent use. A panic in
// either is caught and counts as an error that the method returned.
type Host interface {
	// LoadGraph returns the graph of a workflow by its URL: the one passed to Create or Run, or by a task to
	// flow.Subgraph. The engine calls it when Create or Run makes a flow and when a task starts a subgraph, and stores
	// the graph with the flow. A later change of the graph therefore does not affect the flows that already exist, nor
	// what Continue and Fork make from them. ctx carries the flow's baggage, which [workflow.BaggageFrom] reads, for a
	// host that authorizes the caller or loads another graph for it.
	//
	// Return (nil, nil) for a graph that does not exist, which gives the caller a 404. The engine validates the graph,
	// and gives the caller a 400 for one that is not valid. If the graph cannot be reached right now, return an error
	// with status 503. The error goes to the caller of Create, or from flow.Subgraph to the task that called it, with
	// its status code, so that the caller can retry a 503 and give up on a 404. The engine itself does not act on the
	// status code.
	//
	// For a subgraph, the call is part of the execution of the task that asked for it, and ctx ends when that task's
	// time budget does. If LoadGraph fails after that, or the budget leaves no time to call it, flow.Subgraph returns a
	// 408.
	LoadGraph(ctx context.Context, workflowURL string) (graph *workflow.Graph, err error)

	// ExecuteTask runs one task. taskURL is the URL that the graph binds to the task's name. flow holds the state that
	// the task reads, and takes what it writes. ctx carries the flow's baggage, which [workflow.BaggageFrom] reads, for
	// example to make a token for the call, and its deadline is the end of the task's time budget.
	//
	// If ExecuteTask returns an error, the step fails, or takes the task's onError transition if it has one, and what
	// the task wrote is dropped. The engine does not try again on its own, whatever the status code of the error: a
	// task that wants to arms flow.Retry, and a host that could not reach the task calls flow.Redeliver.
	//
	// A task can run more than once, so make its side effects idempotent. It runs again after its replica crashed, and
	// it may then overlap with the first run: end the task by the deadline of ctx, wherever it runs, to avoid that. The
	// engine cannot stop a task that ignores its deadline. It accepts the result if the task finishes within about 10
	// minutes after the deadline, and otherwise runs the task again. Two runs can also overlap if the clock of the
	// database jumps forward. Whatever happens, only one of the runs changes the flow's state.
	//
	// Shutdown can cancel ctx before its deadline. If the call then returns an error, the task runs again, but no
	// sooner than 30 seconds after the deadline, so that the two runs do not overlap. If the host redelivers instead,
	// the task waits for the later of its backoff and that time. This holds only if the host does the following:
	//
	//   - It starts no work on a ctx that has already ended.
	//   - It passes the deadline on to where the task runs, and the task ends there by it.
	//   - It reports a task that was cancelled as an error. A task reported as a success is recorded, and the flow
	//     moves on.
	//
	// A host that cannot reach the worker that runs the task can wait for it with flow.Redeliver, for as long as it
	// chooses:
	//
	//	yield, err := flow.Redeliver(time.Second, 2, 30*time.Second, 0.2, 10*time.Minute)
	//	if yield || err != nil {
	//		return err // nil if the step is sent again later, or the flow's cancellation
	//	}
	//	return errors.New("no worker for %s", taskURL, http.StatusServiceUnavailable) // github.com/microbus-io/errors
	//
	// When the step comes back, it is as it was, with the same resume data, result of a subgraph, and attempt. The wait
	// counts in flow.Redeliveries. If the flow was cancelled, Redeliver returns the cancellation as an error, which the
	// host returns as it is. A host that returns an error of its own instead leaves that error on the step, which is
	// cancelled all the same.
	//
	// Redeliver is only for the host, not for a task. After the task ran, check with [workflow.ValidateResult] that it
	// did not call Redeliver, and return its error as the task's. The layer that ran the task or decoded its reply
	// makes the check, so a host that delegates to hosts.Mux or hosts.Remote leaves it to them:
	//
	//	err := runTask(ctx, taskURL, flow)
	//	if err != nil {
	//		return err
	//	}
	//	return workflow.ValidateResult(flow)
	//
	// A host that reaches the task in another process sends the flow as JSON, with [workflow.RequestCarrier], and reads
	// the reply with [workflow.ResultCarrier]. The engine reads only the changes and the control signals from the flow,
	// so the reply need not contain the state.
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
