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

// Package hosts provides ready-made implementations of engine.Host, the interface through which the engine loads
// workflow graphs and runs tasks. [Mux] runs tasks as Go functions in the engine's own process, and [Remote] sends them
// to task servers over HTTP. Pass either one to Engine.SetHost, or call it from a Host of your own.
//
// The package does not import the engine or its database drivers.
package hosts

import (
	"context"
	"net/http"
	"sync"

	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
)

// Mux is an engine.Host that maps URLs to workflow graphs and Go functions in the same process. It suits tests, and
// applications whose tasks run in the engine's process. Make one with [NewMux], since registering on a zero Mux panics,
// and pass it to Engine.SetHost.
//
//	mux := hosts.NewMux()
//	mux.HandleGraph("https://example.com/greeting", graph)
//	mux.HandleTask("https://example.com/greet", func(ctx context.Context, flow *workflow.Flow) error {
//		return flow.Set("greeting", "Hello "+flow.GetString("name"))
//	})
//	err := eng.SetHost(mux)
//
// A URL is only a key: it is matched exactly, and nothing is sent to it. A Mux is safe for concurrent use, so you can
// register graphs and tasks while the engine runs. Several engines in one process can share a Mux.
type Mux struct {
	mu     sync.RWMutex
	graphs map[string]*workflow.Graph
	tasks  map[string]func(ctx context.Context, flow *workflow.Flow) error
}

// NewMux creates a Mux with no graphs or tasks registered.
func NewMux() *Mux {
	return &Mux{
		graphs: make(map[string]*workflow.Graph),
		tasks:  make(map[string]func(ctx context.Context, flow *workflow.Flow) error),
	}
}

// HandleGraph registers a workflow graph under workflowURL, the URL that Engine.Create, Engine.Run and Flow.Subgraph
// name it by. It replaces a graph that is already registered there, for the flows created from then on. Do not change a
// graph after you register it, because the engine may be reading it.
func (p *Mux) HandleGraph(workflowURL string, graph *workflow.Graph) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.graphs[workflowURL] = graph
}

// HandleTask registers a task handler under taskURL, the URL that a graph binds to a task with Graph.SetURL. It
// replaces a handler that is already registered there, for the runs that start from then on.
//
// The engine calls a handler from many goroutines at once. ctx carries the deadline of the step's time budget, and the
// flow's baggage, which workflow.BaggageFrom returns. The handler must return when ctx ends, since nothing else can
// stop it. An error that it returns is the task's error.
func (p *Mux) HandleTask(taskURL string, handler func(ctx context.Context, flow *workflow.Flow) error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.tasks[taskURL] = handler
}

// LoadGraph returns the graph registered under workflowURL, or an error with status 404 if there is none. The engine
// calls it, as part of engine.Host. The graph is the registered one and not a copy.
func (p *Mux) LoadGraph(ctx context.Context, workflowURL string) (graph *workflow.Graph, err error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	g, ok := p.graphs[workflowURL]
	if !ok {
		return nil, errors.New("graph not found: %s", workflowURL, http.StatusNotFound)
	}
	return g, nil
}

// ExecuteTask runs the handler registered under taskURL, and returns its error. The engine calls it, as part of
// engine.Host. If no handler is registered there, it returns an error with status 404. If ctx has already ended, it
// returns the error of ctx and does not run the handler.
//
// If the handler succeeds but called flow.Redeliver, which only a host may do, ExecuteTask returns an error with status
// 400. This is the check of [workflow.ValidateResult], so a host that delegates to a Mux must not repeat it.
//
// ExecuteTask does not recover from a handler that panics. The engine does, and takes the panic as the task's error.
func (p *Mux) ExecuteTask(ctx context.Context, taskURL string, flow *workflow.Flow) error {
	p.mu.RLock()
	h, ok := p.tasks[taskURL]
	p.mu.RUnlock()
	if !ok {
		return errors.New("task not found: %s", taskURL, http.StatusNotFound)
	}
	// A call whose context has already ended starts nothing: the engine may cancel it after its own last check.
	if err := ctx.Err(); err != nil {
		return errors.Trace(err)
	}
	if err := h(ctx, flow); err != nil {
		return err
	}
	err := workflow.ValidateResult(flow)
	return errors.Trace(err)
}
