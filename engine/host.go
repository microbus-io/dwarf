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

	// ExecuteTask runs one task. taskURL is the URL that the graph binds to the task's name, and flow holds the state
	// that the task reads and takes what it writes. Read the flow's baggage with [workflow.BaggageFrom]. ctx's deadline
	// is the end of the task's time budget: pass it on to where the task runs, have the task stop by it, and start no
	// work on a ctx that has ended. The engine cannot stop a task that ignores its deadline. It accepts a result that
	// arrives within about 10 minutes after the deadline, and otherwise runs the task again. A task can also run again
	// after a crash, so make its side effects idempotent.
	//
	// Return an error to fail the step or take its onError transition. This normally discards writes from this run.
	// A subgraph caller that runs again to receive its child's result during cancellation keeps its writes and
	// takes the cancellation. Error status codes do not request retries. A task requests one with flow.Retry.
	//
	// When Shutdown cancels ctx early, return an error for work that was cancelled. A success can advance the flow.
	// On an error the task can run again 30 seconds after the task deadline. Redelivery also waits out its backoff.
	// If you cannot dispatch the task, use flow.Redeliver:
	//
	//	yield, err := flow.Redeliver(time.Second, 2, 30*time.Second, 0.2, 10*time.Minute)
	//	if yield || err != nil {
	//		return err // nil if the step is sent again later, or the flow's cancellation
	//	}
	//	return errors.New("no worker for %s", taskURL, http.StatusServiceUnavailable) // github.com/microbus-io/errors
	//
	// Redelivery preserves the step's attempt, resume data and subgraph result. flow.Redeliveries counts these
	// waits. Return a cancellation from flow.Redeliver as received so it reaches the cancellation handler.
	//
	// After a task ran without an error, return the error of [workflow.ValidateResult], which refuses a task that
	// called Redeliver itself. Leave this check to hosts.Mux or hosts.Remote if you delegate to them. To call a task in
	// another process, send [workflow.RequestCarrier] as JSON and decode the reply into [workflow.ResultCarrier]. The
	// engine reads only the changes and the control signals from flow, so the reply need not contain the state.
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
