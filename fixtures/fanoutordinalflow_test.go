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
	"sync"
	"testing"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// reverseOrder makes n branches pass a point in reverse input order: branch i waits, before it, until branch i+1 has
// passed it, so each later branch's step after the point is created first. The n branches must be able to run at
// once - all but the last are held - which the test engine's workers allow for a handful. A wait ends with its task's
// context, so a branch that never passes fails the one waiting on it rather than holding the flow.
type reverseOrder struct {
	passed []chan struct{}
	pass   []func()
}

func newReverseOrder(n int) *reverseOrder {
	r := &reverseOrder{passed: make([]chan struct{}, n), pass: make([]func(), n)}
	for i := range n {
		ch := make(chan struct{})
		r.passed[i], r.pass[i] = ch, sync.OnceFunc(func() { close(ch) })
	}
	return r
}

// wait holds branch i until branch i+1 has passed; the last branch does not wait.
func (r *reverseOrder) wait(ctx context.Context, i int) error {
	if i+1 >= len(r.passed) {
		return nil
	}
	select {
	case <-r.passed[i+1]:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// passedBy records that branch i has passed.
func (r *reverseOrder) passedBy(i int) { r.pass[i]() }

// TestFanOutOrdinalFlow pins that an order-sensitive reducer (append/concat/union) folds a MULTI-STEP branch's
// output in input-array order, not in the order the branches happened to complete. fan_out_ordinal identifies
// the branch; the fan-in merge folds by it. A branch's first step carries its spawn ordinal, but a later step
// must inherit it - otherwise every branch's second-or-later step lands in the ordinal-0 bucket and folds by
// completion order, making the reduced result nondeterministic.
//
// The graph is Split -forEach-> Work -> Post -> Join. Only Post writes the reducer field, so the fold order is
// the order of the Post steps. Each Work waits for the next element's Post to start, so the branches complete in
// REVERSE input order - the completion order and the input order disagree, and the result must follow input
// order regardless.
func TestFanOutOrdinalFlow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.Must(assert.NoError(eng.Startup(t.Context())))

	graph := workflow.NewGraph("FanOutOrdinal")
	graph.SetURL("Split", "fanoutordinalflow.verify:828/split")
	graph.SetURL("Work", "fanoutordinalflow.verify:828/work")
	graph.SetURL("Post", "fanoutordinalflow.verify:828/post")
	graph.SetURL("Join", "fanoutordinalflow.verify:828/join")
	graph.SetFanIn("Join")
	graph.SetReducer("results", workflow.ReducerAppend)
	graph.AddTransitionForEach("Split", "Work", "items", "item")
	graph.AddTransitionChain("Work", "Post", "Join", workflow.End)
	assert.NoError(graph.Validate())
	mux.HandleGraph("fanoutordinalflow.verify:828/fan-out-ordinal", graph)

	mux.HandleTask("fanoutordinalflow.verify:828/split", func(ctx context.Context, f *workflow.Flow) error {
		return nil
	})
	// The first step of the branch waits for the next element's Post to start, so branch 0 finishes last: the
	// Post steps are created (and thus ordered by step_id) in reverse input order.
	items := []string{"a", "b", "c", "d"}
	order := newReverseOrder(len(items))
	mux.HandleTask("fanoutordinalflow.verify:828/work", func(ctx context.Context, f *workflow.Flow) error {
		return order.wait(ctx, f.GetInt("itemIndex"))
	})
	// The SECOND step of the branch writes the reducer field. Its fan_out_ordinal must be inherited from Work,
	// or every Post lands in the ordinal-0 bucket and folds by step_id = completion order.
	mux.HandleTask("fanoutordinalflow.verify:828/post", func(ctx context.Context, f *workflow.Flow) error {
		order.passedBy(f.GetInt("itemIndex"))
		f.Set("results", []string{f.GetString("item")})
		return nil
	})
	mux.HandleTask("fanoutordinalflow.verify:828/join", func(ctx context.Context, f *workflow.Flow) error {
		return nil
	})

	_, outcome, err := eng.Run(ctx, "fanoutordinalflow.verify:828/fan-out-ordinal",
		map[string]any{"items": items}, nil)
	assert.NoError(err)
	assert.Equal(workflow.StatusCompleted, outcome.Status)
	// Deterministic input order, NOT the reverse completion order the waits force.
	assert.Equal([]string{"a", "b", "c", "d"}, toStringSlice(stateVal(outcome.State, "results")),
		"an append reducer must fold a multi-step branch in input-array order, not completion order")
}

// TestFanOutOrdinalFlow_Nested pins the nested layer: an inner fan-in step is a member of its OUTER cohort, so
// it must carry the spawning cell's ordinal, or the OUTER fan-in folds the per-cell results by inner-cohort
// completion order. Each cell runs a one-chunk inner fan-out; each chunk waits for the next cell's inner fan-in to
// start, so the cells converge in REVERSE order. The outer append reducer must still be in cell input order.
func TestFanOutOrdinalFlow_Nested(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	mux := hosts.NewMux()
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(ctx)
	eng.SetHost(mux)
	assert.Must(assert.NoError(eng.Startup(t.Context())))

	graph := workflow.NewGraph("NestedOrdinal")
	graph.SetURL("Seed", "fanoutordinalflow.verify:828/n-seed")
	graph.SetURL("Cell", "fanoutordinalflow.verify:828/n-cell")
	graph.SetURL("Chunk", "fanoutordinalflow.verify:828/n-chunk")
	graph.SetURL("JoinChunk", "fanoutordinalflow.verify:828/n-joinchunk")
	graph.SetURL("JoinCell", "fanoutordinalflow.verify:828/n-joincell")
	graph.SetFanIn("JoinChunk")
	graph.SetFanIn("JoinCell")
	graph.SetReducer("order", workflow.ReducerAppend)
	graph.AddTransitionForEach("Seed", "Cell", "cells", "cell")
	graph.AddTransitionForEach("Cell", "Chunk", "chunks", "chunk")
	graph.AddTransitionChain("Chunk", "JoinChunk")
	graph.AddTransitionChain("JoinChunk", "JoinCell", workflow.End)
	assert.NoError(graph.Validate())
	mux.HandleGraph("fanoutordinalflow.verify:828/nested-ordinal", graph)

	mux.HandleTask("fanoutordinalflow.verify:828/n-seed", func(ctx context.Context, f *workflow.Flow) error {
		return nil
	})
	// Each cell fans out over a single chunk.
	mux.HandleTask("fanoutordinalflow.verify:828/n-cell", func(ctx context.Context, f *workflow.Flow) error {
		f.Set("chunks", []string{f.GetString("cell") + "-0"})
		return nil
	})
	// The chunk waits for the next cell's inner fan-in to start, so the inner cohorts converge in reverse cell order.
	cells := []string{"a", "b", "c"}
	order := newReverseOrder(len(cells))
	mux.HandleTask("fanoutordinalflow.verify:828/n-chunk", func(ctx context.Context, f *workflow.Flow) error {
		return order.wait(ctx, f.GetInt("cellIndex"))
	})
	// The INNER fan-in records its cell. It is an outer-cohort member; its ordinal must be the cell's, or the
	// outer fan-in folds these by completion (reverse) order.
	mux.HandleTask("fanoutordinalflow.verify:828/n-joinchunk", func(ctx context.Context, f *workflow.Flow) error {
		order.passedBy(f.GetInt("cellIndex"))
		f.Set("order", []string{f.GetString("cell")})
		return nil
	})
	mux.HandleTask("fanoutordinalflow.verify:828/n-joincell", func(ctx context.Context, f *workflow.Flow) error {
		return nil
	})

	_, outcome, err := eng.Run(ctx, "fanoutordinalflow.verify:828/nested-ordinal",
		map[string]any{"cells": cells}, nil)
	assert.NoError(err)
	assert.Equal(workflow.StatusCompleted, outcome.Status)
	assert.Equal([]string{"a", "b", "c"}, toStringSlice(stateVal(outcome.State, "order")),
		"the outer fan-in must fold each cell's inner fan-in in cell input order")
}
