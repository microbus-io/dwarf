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
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// TestRetire_ARetriedCallersChildLeavesItsTree retries a caller once after its child returned, the child having
// called a subgraph of its own. The earlier child becomes a root stamped for deletion, its own child moved into its
// tree; the caller's tree keeps the root's other child and the new child with its child; the lists' readers and
// History leave the earlier child out, while Snapshot, Await and Fingerprint serve its outcome by its key, and the
// invariants hold. The janitor then deletes the retired tree whole and nothing else, and its key reads as gone.
func TestRetire_ARetriedCallersChildLeavesItsTree(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	parent := workflow.NewGraph("Parent")
	parent.SetURL("Side", "retire/side")
	parent.SetURL("Call", "retire/call")
	parent.AddTransitionChain("Side", "Call", workflow.End)
	mux.HandleGraph("retire/parent", parent)
	mid := workflow.NewGraph("Mid")
	mid.SetURL("Mid", "retire/mid")
	mid.AddTransition("Mid", workflow.End)
	mux.HandleGraph("retire/midgraph", mid)
	leaf := workflow.NewGraph("Leaf")
	leaf.SetURL("Leaf", "retire/leaf")
	leaf.AddTransition("Leaf", workflow.End)
	mux.HandleGraph("retire/leafgraph", leaf)

	callLeaf := func(f *workflow.Flow) error {
		var out map[string]any
		_, err := f.Subgraph("retire/leafgraph", map[string]any{}, &out)
		return err
	}
	var mu sync.Mutex
	var mids []string // each Mid flow's key, in the order the flows first ran
	mux.HandleTask("retire/side", func(ctx context.Context, f *workflow.Flow) error { return callLeaf(f) })
	mux.HandleTask("retire/mid", func(ctx context.Context, f *workflow.Flow) error {
		mu.Lock()
		if !slices.Contains(mids, f.FlowKey()) {
			mids = append(mids, f.FlowKey())
		}
		mu.Unlock()
		return callLeaf(f)
	})
	mux.HandleTask("retire/leaf", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("retire/call", func(ctx context.Context, f *workflow.Flow) error {
		var out map[string]any
		yield, err := f.Subgraph("retire/midgraph", map[string]any{}, &out)
		if yield || err != nil {
			return err
		}
		if f.Attempt() < 1 {
			f.Retry(0, 0, 0, 0)
		}
		return nil
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	assert.NoError(e.SetHost(mux))
	assert.Must(assert.NoError(e.Startup(ctx)))

	rootKey, outcome, err := e.Run(ctx, "retire/parent", nil, nil)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, outcome.Status)
	assert.Must(assert.Len(mids, 2))
	shard, _, root, _, err := keys.ParseFlowKey(rootKey)
	assert.Must(assert.NoError(err))
	_, _, retired, _, err := keys.ParseFlowKey(mids[0])
	assert.Must(assert.NoError(err))
	count := func(query string, args ...any) int { return enginetest.CountRows(t, e, shard, query, args...) }

	assert.Equal(1, count("SELECT COUNT(*) FROM dwarf_flows WHERE flow_id=? AND surgraph_flow_id=0 AND surgraph_step_id=0"+
		" AND root_flow_id=flow_id AND unpark_after_ms=1 AND status='"+workflow.StatusCompleted+"'", retired),
		"the earlier child is a closed root stamped for deletion")
	assert.Equal(1, count("SELECT COUNT(*) FROM dwarf_flows WHERE root_flow_id=? AND surgraph_flow_id=?", retired, retired),
		"its own child moved into its tree, under it")
	assert.Equal(2, count("SELECT COUNT(*) FROM dwarf_flows WHERE root_flow_id=?", retired), "the retired tree holds the two")
	assert.Equal(4, count("SELECT COUNT(*) FROM dwarf_flows WHERE root_flow_id=?", root),
		"the caller's tree holds the root, the side child, the new child and its child")

	_, err = e.Summary(ctx, mids[0])
	assert.Equal(http.StatusNotFound, errors.StatusCode(err), "a retired child reads as a flow marked for deletion")
	// The readers of an outcome by key serve the retired child's until it is gone, as for a deleted root.
	snap, err := e.Snapshot(ctx, mids[0])
	if assert.NoError(err) {
		assert.Equal(workflow.StatusCompleted, snap.Status)
	}
	awaitCtx, cancel := context.WithTimeout(ctx, 10*time.Second*enginetest.TimeoutScale())
	awaited, err := e.Await(awaitCtx, mids[0])
	cancel()
	if assert.NoError(err) {
		assert.Equal(workflow.StatusCompleted, awaited.Status)
	}
	_, status, err := e.Fingerprint(ctx, mids[0])
	assert.NoError(err)
	assert.Equal(workflow.StatusCompleted, status)
	hist, err := e.History(ctx, rootKey)
	assert.Must(assert.NoError(err))
	for _, step := range hist {
		if step.TaskName == "Call" {
			assert.Equal(mids[1], step.SubgraphKey, "the caller shows the child it kept")
		}
	}
	enginetest.AssertInvariants(t, e)

	steps := count("SELECT COUNT(*) FROM dwarf_steps WHERE flow_id IN (SELECT flow_id FROM dwarf_flows WHERE root_flow_id=?)", root)
	e.drainJanitors(ctx)
	assert.Zero(count("SELECT COUNT(*) FROM dwarf_flows WHERE root_flow_id=?", retired), "the janitor deletes the retired tree")
	assert.Zero(count("SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=?", retired), "and the retired child's steps")
	_, err = e.Snapshot(ctx, mids[0])
	assert.Equal(http.StatusNotFound, errors.StatusCode(err), "the retired child's outcome is gone with it")
	awaitCtx, cancel = context.WithTimeout(ctx, 10*time.Second*enginetest.TimeoutScale())
	_, err = e.Await(awaitCtx, mids[0])
	cancel()
	assert.Equal(http.StatusNotFound, errors.StatusCode(err))
	_, _, err = e.Fingerprint(ctx, mids[0])
	assert.Equal(http.StatusNotFound, errors.StatusCode(err))
	hist, err = e.History(ctx, rootKey)
	assert.Must(assert.NoError(err))
	assert.Equal(steps, historySteps(hist), "the caller's tree keeps every step")
}

// historySteps is how many steps a History holds, each subgraph's included.
func historySteps(hist []workflow.FlowStep) (n int) {
	for _, step := range hist {
		n += 1 + historySteps(step.SubHistory)
	}
	return n
}
