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

// Package dwarf is a workflow engine that you embed in a Go application. Its only infrastructure is a SQL database.
//
// Dwarf executes workflow graphs. It runs their tasks, keeps the state between steps, and handles fan-out and fan-in,
// retries, sleeps, conditional transitions, subgraphs, and interrupts that wait for a person. It has no transport of
// its own: your application tells it how to load graphs and run tasks by implementing the Host interface of the engine
// package.
//
// This package only has the constructors of an engine. The API is in three other packages:
//
//   - github.com/microbus-io/dwarf/engine is the engine: its configuration, Startup and Shutdown, the operations such
//     as Create, Run and Await, and the Host interface. Import it only in the process that runs the engine.
//   - github.com/microbus-io/dwarf/workflow has the types that tasks and graphs are written with, such as Graph, Flow,
//     FlowOptions and FlowOutcome. It does not depend on the engine or on a database.
//   - github.com/microbus-io/dwarf/hosts has ready-made hosts, such as Mux, which serves graphs and tasks by their URL
//     from Go values in the same process. It depends on workflow, but not on the engine.
//
// This test runs a workflow of a single task. It ignores the errors for brevity:
//
//	mux := hosts.NewMux()
//	g := workflow.NewGraph("Greet")
//	g.SetURL("Hello", "http://example/hello") // the task "Hello" runs at this URL
//	g.AddTransition("Hello", workflow.End)
//	mux.HandleGraph("http://example/greet", g)
//	mux.HandleTask("http://example/hello", func(ctx context.Context, f *workflow.Flow) error {
//		f.SetString("greeting", "hello "+f.GetString("name"))
//		return nil
//	})
//
//	eng := dwarf.NewEngineUnderTest(t.Name()) // on a SQLite database in memory
//	defer eng.Shutdown(ctx)
//	eng.SetHost(mux)
//	eng.Startup(ctx)
//
//	_, out, _ := eng.Run(ctx, "http://example/greet", map[string]any{"name": "ada"}, nil)
//	fmt.Println(out.State.GetString("greeting")) // hello ada
//
// See https://docs.dwarf.run for guides on graphs, tasks, scheduling, observability and deployment.
package dwarf

import (
	"github.com/microbus-io/dwarf/engine"
)

// NewEngine creates an engine with default settings that is not started. Register a host with SetHost and at least one
// shard with SetShard, and then call Startup. It is the same as NewEngine of the engine package.
func NewEngine() *engine.Engine {
	return engine.NewEngine()
}

// NewEngineUnderTest creates an engine for a test. Engines in the same process with the same testName share
// databases, which are dropped when the last such engine shuts down. The default is in-memory SQLite unless
// SEQUEL_TESTING_DSN or a registered shard selects another database. Register a host, call Startup, and defer Shutdown.
//
// The engine does no background work, such as archiving or waking a step that sleeps for more than a minute. It is the
// same as NewEngineUnderTest of the engine package, whose comment says what that means for a test.
func NewEngineUnderTest(testName string) *engine.Engine {
	return engine.NewEngineUnderTest(testName)
}
