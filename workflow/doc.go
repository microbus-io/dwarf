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

// Package workflow defines workflow graphs, and holds the types that a host and its tasks exchange with the engine.
//
// It depends on neither the engine nor a database, so code that only defines graphs and tasks can import this package
// alone.
//
// # Defining a workflow
//
// A [Graph] is a directed graph of tasks and the transitions between them. Build one with [NewGraph], [Graph.SetURL]
// and the AddTransition methods:
//
//	g := workflow.NewGraph("Checkout")
//	g.SetURL("Reserve", "inventory.reserve")
//	g.SetURL("Charge", "billing.charge")
//	g.AddTransition("Reserve", "Charge")
//	g.AddTransition("Charge", workflow.End)
//
// The other kinds of transition are:
//
//   - [Graph.AddTransitionSwitch] takes the first transition whose condition holds, like an if/else.
//   - [Graph.AddTransitionWhen] takes every transition whose condition holds, in parallel.
//   - [Graph.AddTransitionFanOut] runs several named tasks in parallel.
//   - [Graph.AddTransitionForEach] runs one task in parallel for each element of a list in the state.
//   - [Graph.AddTransitionOnError] names the task that handles an error of another.
//   - [Graph.AddTransitionGoto] names a task that another may jump to with [Flow.Goto].
//   - [Graph.AddTransitionChain] wires a sequence of tasks.
//
// Parallel branches must converge at a task marked with [Graph.SetFanIn]. The [Reducer] that [Graph.SetReducer] sets
// for a state field says how the values that the branches wrote to it combine there. Without one, the last branch in
// the order of the fan-out wins.
//
// # Running a task
//
// A task receives a [Flow] that holds the state of the workflow. It reads its input and writes its output with the
// typed accessors, Get and Set and their variants. A write replaces the field. Inside a fan-out, it is the value of
// that branch, which the fan-in combines with those of the others.
//
//	func charge(ctx context.Context, f *workflow.Flow) error {
//		amount := f.GetFloat("amount")
//		if amount <= 0 {
//			return errors.New("nothing to charge")
//		}
//		f.SetString("receipt", chargeCard(amount))
//		return nil
//	}
//
// A task can also tell the engine what to do next: run it again later ([Flow.Retry]), wait before the next task
// ([Flow.Sleep]), jump to a given task ([Flow.Goto]), wait for input from outside ([Flow.Interrupt]), or call another
// workflow ([Flow.Subgraph]).
//
// The engine doesn't retry a task because of the error that it returns, whatever its status code or text. The error
// goes to the task's onError transition if the graph has one, and otherwise it fails the flow. To back off from a rate
// limit or an outage, have the task recognize it and call [Flow.Retry].
//
// A Flow is not safe for concurrent use. A task that starts goroutines of its own must collect their results, and write
// them to the Flow from a single goroutine. Concurrent writes can crash the whole process with an error that Go cannot
// recover from, which takes down every other task running in it. To run work in parallel as steps of the workflow
// instead, use [Graph.AddTransitionForEach], which gives each branch a Flow of its own.
//
// # Inspecting flows
//
// The engine describes a flow with [FlowOutcome], [FlowStep], [FlowSummary] and [Interrupt]. [Query] selects the flows
// that it lists or purges. [FlowRenderer] draws the history of a flow as a Mermaid diagram, and [GraphRenderer] draws a
// graph.
package workflow
