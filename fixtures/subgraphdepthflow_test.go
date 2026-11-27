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

/*
A subgraph nests at most 64 levels below its root. A flow at that depth that asks for a subgraph gets a 508 from
flow.Subgraph, as a child that cannot be spawned comes back: no child is created, and the host's LoadGraph is not
called. A flow's depth is in its summary and on History's caller steps, and a Fork keeps each flow's depth.
*/
package fixtures

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/engine"
	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

const depthPrefix = "subgraphdepthflow.verify:428"

// depthHost serves graphs from its Mux and counts the loads.
type depthHost struct {
	*hosts.Mux
	loads atomic.Int32
}

func (h *depthHost) LoadGraph(ctx context.Context, workflowURL string) (*workflow.Graph, error) {
	h.loads.Add(1)
	return h.Mux.LoadGraph(ctx, workflowURL)
}

func TestSubgraphDepthFlow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute*enginetest.TimeoutScale())
	defer cancel()

	host := &depthHost{Mux: hosts.NewMux()}
	mux := host.Mux
	eng := engine.NewEngineUnderTest(t.Name())
	defer eng.Shutdown(context.Background())
	eng.SetHost(host)
	assert.Must(assert.NoError(eng.Startup(t.Context())))

	// Each level calls the graph again one level down, and passes up what the deepest level saw: its own level and
	// the error its spawn returned.
	mux.HandleTask(depthPrefix+"/dive", func(ctx context.Context, f *workflow.Flow) error {
		level := f.GetInt("level")
		var out struct {
			Deepest int    `json:"deepest"`
			Code    int    `json:"code"`
			Message string `json:"message"`
		}
		yield, err := f.Subgraph(depthPrefix+"/nest", map[string]any{"level": level + 1}, &out)
		if yield {
			return nil
		}
		if err != nil {
			f.SetInt("deepest", level)
			f.SetInt("code", errors.StatusCode(err))
			f.SetString("message", err.Error())
			return nil
		}
		f.SetInt("deepest", out.Deepest)
		f.SetInt("code", out.Code)
		f.SetString("message", out.Message)
		return nil
	})
	nest := workflow.NewGraph("Nest")
	nest.SetURL("Dive", depthPrefix+"/dive")
	nest.AddTransition("Dive", workflow.End)
	mux.HandleGraph(depthPrefix+"/nest", nest)

	// deepestOf walks a history down its one chain of subgraphs, checking each child's depth, and returns the
	// deepest flow's key and its step's.
	deepestOf := func(t *testing.T, flowKey string) (flowKey64, stepKey64 string) {
		assert := testarossa.For(t)
		history, err := eng.History(ctx, flowKey)
		assert.Must(assert.NoError(err))
		steps, depth := history, 0
		for {
			assert.Must(assert.Len(steps, 1))
			if !steps[0].Subgraph {
				return flowKey64, steps[0].StepKey
			}
			depth++
			assert.Equal(depth, steps[0].SubgraphDepth)
			flowKey64 = steps[0].SubgraphKey
			steps = steps[0].SubHistory
		}
	}

	rootKey, outcome, err := eng.Run(ctx, depthPrefix+"/nest", map[string]any{"level": 0}, nil)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, outcome.Status)
	assert.Equal(64, outcome.State.GetInt("deepest"))
	assert.Equal(http.StatusLoopDetected, outcome.State.GetInt("code"))
	assert.Contains(outcome.State.GetString("message"), "64")
	// The root's Create and one spawn at each of depths 0 to 63. The refused spawn at 64 loads nothing.
	assert.Equal(int32(65), host.loads.Load())

	t.Run("the_depth_is_read_with_the_flow", func(t *testing.T) {
		assert := testarossa.For(t)
		deepKey, _ := deepestOf(t, rootKey)
		summary, err := eng.Summary(ctx, deepKey)
		if assert.NoError(err) {
			assert.Equal(64, summary.Depth)
		}
		summary, err = eng.Summary(ctx, rootKey)
		if assert.NoError(err) {
			assert.Equal(0, summary.Depth)
		}
	})

	t.Run("a_fork_keeps_each_flows_depth", func(t *testing.T) {
		assert := testarossa.For(t)
		// Forked at the deepest step, the clone runs it again at depth 64, where its spawn is refused again. Cloned
		// at depth 0, it would nest 64 levels further.
		_, stepKey := deepestOf(t, rootKey)
		forkKey, err := eng.Fork(ctx, stepKey, nil)
		assert.Must(assert.NoError(err))
		outcome, err := eng.Await(ctx, forkKey)
		assert.Must(assert.NoError(err))
		assert.Equal(workflow.StatusCompleted, outcome.Status)
		assert.Equal(64, outcome.State.GetInt("deepest"))
		assert.Equal(http.StatusLoopDetected, outcome.State.GetInt("code"))
		// The clone copies its graphs, and its leaf's spawn is refused, so the fork loads none.
		assert.Equal(int32(65), host.loads.Load())
		deepKey, _ := deepestOf(t, forkKey)
		summary, err := eng.Summary(ctx, deepKey)
		if assert.NoError(err) {
			assert.Equal(64, summary.Depth)
		}
	})

	enginetest.AssertInvariants(t, eng)
}
