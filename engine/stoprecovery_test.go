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
	"fmt"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

type stopRecoveryCase struct {
	killPoint string
	status    string
	request   func(*Engine, context.Context, string, string) error
}

var stopRecoveryCases = []stopRecoveryCase{
	{"cancel_walk", workflow.StatusCancelled, (*Engine).Cancel},
	{"terminate_walk", workflow.StatusTerminated, (*Engine).Terminate},
}

const stopRecoveryReason = "stop requested before handoff"

// stopWalkMux has two waits, one on each side of the walk's boundary between the root and its child.
func stopWalkMux(t *testing.T) *hosts.Mux {
	mux := stopMux()
	root := workflow.NewGraph("StopWalk")
	for _, name := range []string{"Start", "Sleep", "After", "Join"} {
		root.SetURL(name, "stop/"+name)
	}
	root.SetURL("Call", "stop/call")
	root.SetFanIn("Join")
	root.AddTransition("Start", "Sleep")
	root.AddTransition("Start", "Call")
	root.AddTransition("Sleep", "After")
	root.AddTransition("After", "Join")
	root.AddTransition("Call", "Join")
	root.AddTransition("Join", workflow.End)
	mux.HandleGraph("stop/walk", root)
	mux.HandleTask("stop/Start", func(context.Context, *workflow.Flow) error { return nil })
	mux.HandleTask("stop/Sleep", func(_ context.Context, f *workflow.Flow) error {
		f.Sleep(time.Hour)
		return nil
	})
	for _, name := range []string{"After", "Join"} {
		mux.HandleTask("stop/"+name, func(context.Context, *workflow.Flow) error {
			t.Errorf("task %s ran after the stop request", name)
			return nil
		})
	}
	return mux
}

// stopWalkChild advances the walk over its first wait, leaving the child interrupted and the work due, then
// hands control back to the process that kills it. The in-memory walk position dies with the engine.
func stopWalkChild(t *testing.T, stop stopRecoveryCase, dsn string) {
	assert := testarossa.For(t)
	ctx := t.Context()
	e := killEngine(t, dsn, stopWalkMux(t))
	e.janitorManual = true
	assert.Must(assert.NoError(e.Startup(ctx)))
	key, err := e.Create(ctx, "stop/walk", nil, nil)
	assert.Must(assert.NoError(err))
	awaitRows(t, e, key, 2, "(s.task_name='After' AND s.status='pending' AND s.not_before>NOW_UTC()) OR"+
		" (s.task_name='Ask' AND s.status='interrupted')", "the two waits never settled")
	assert.Must(assert.NoError(stop.request(e, ctx, key, stopRecoveryReason)))
	root := listedRoot(t, e, key)
	walk := beginWalk(t, e, root, 1)
	for range 4 { // one per step of the root
		_, err := e.stopPass(1)(ctx, root, walk, 1)
		assert.Must(assert.NoError(err))
	}
	assert.Must(assert.Equal(root.FlowID, walk.Flow))
	assert.Must(assert.Equal(1, treeRows(t, e, key, true, "s.task_name='After' AND s.not_before<=NOW_UTC()")))
	assert.Must(assert.Equal(1, treeRows(t, e, key, true, "s.task_name='Ask' AND s.status='interrupted'")))
	assert.Must(assert.Equal(1, rootWork(t, e, key)))
	fmt.Printf("READY %s\n", key)
	<-ctx.Done()
}

func TestProcessKill_StopWalkRecovers(t *testing.T) {
	t.Parallel()
	for _, stop := range stopRecoveryCases {
		t.Run(stop.killPoint, func(t *testing.T) {
			t.Parallel()
			assert := testarossa.For(t)
			dsn := killDatabase(t)
			key := killChild(t, dsn, stop.killPoint, "")

			e := killEngine(t, dsn, stopWalkMux(t))
			e.janitorIdle = 20 * time.Millisecond
			e.archiveGrace = time.Hour
			t.Cleanup(func() { e.Shutdown(context.Background()) })
			assert.Must(assert.NoError(e.Startup(t.Context())))

			assertStopOutcome(t, e, key, stop)
			assert.Equal(2, treeRows(t, e, key, false, "f.status=? AND f.cancel_reason=?", stop.status, stopRecoveryReason))
			assert.Equal(2, treeRows(t, e, key, true, "s.task_name IN ('After', 'Ask') AND s.status=?", stop.status))
			assert.Equal(0, rootWork(t, e, key))
			enginetest.AssertInvariants(t, e)
		})
	}
}

// TestStops_PeersWalkTheirOwnRoots gives each dispatcher a root in its residue class, marked through the other peer.
// After the first peer's round, the second root is still interrupted with work due. The second peer then settles it.
func TestStops_PeersWalkTheirOwnRoots(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	a := drainEngine(t, stopMux(), true)
	b := drainEngine(t, stopMux(), true)
	ao := 0
	assert.Must(assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool {
		ac, aOrd, aOK := firstShard(a).Residency()
		bc, bOrd, bOK := firstShard(b).Residency()
		ao = aOrd
		return ac == 2 && bc == 2 && aOK && bOK && aOrd != bOrd
	}), "the peers never split the shard's roots"))
	// a's class lapses 2 registry cadences after its Sonar's last reading, and a lapsed class takes every root, so a
	// loaded run whose reads fall behind has a's round walk b's root too. So a's Sonar is stopped from publishing - a
	// failed reading publishes nothing - and the class it published is held for a's round. Passes run one at a time,
	// so a second one beginning after the fault means a reading begun before it has landed.
	a.diags.Seams().InjectN(diagnostics.FaultPeerReadErr, 1<<20)
	enginetest.AwaitVisits(t, a.diags.Seams(), 2, 30*time.Second, diagnostics.Join(diagnostics.CheckpointPeerPass, "1"))
	firstShard(a).SetResidency(2, ao, true, time.Now().Add(time.Hour))

	rootKeys := make([]string, 2)
	for range rootKeys {
		key, err := a.Create(ctx, "stop/child", nil, nil)
		assert.Must(assert.NoError(err))
		_, _, id, _, err := keys.ParseFlowKey(key)
		assert.Must(assert.NoError(err))
		rootKeys[id%2] = key // only root flows are created, with consecutive IDs
		out, err := enginetest.BoundedAwait(t, b, key)
		assert.Must(assert.NoError(err))
		assert.Must(assert.Equal(workflow.StatusInterrupted, out.Status))
	}
	aKey, bKey := rootKeys[ao], rootKeys[1-ao]
	cancel, terminate := stopRecoveryCases[0], stopRecoveryCases[1]
	assert.Must(assert.NoError(cancel.request(b, ctx, aKey, stopRecoveryReason)))
	assert.Must(assert.NoError(terminate.request(a, ctx, bKey, stopRecoveryReason)))

	a.drainJanitorKinds(ctx, janitor.JobStops)
	assertStopOutcome(t, b, aKey, cancel)
	assert.Equal(1, treeRows(t, a, bKey, true, "s.status='interrupted'"))
	assert.Equal(1, rootWork(t, a, bKey))

	b.drainJanitorKinds(ctx, janitor.JobStops)
	assertStopOutcome(t, a, bKey, terminate)
	enginetest.AssertInvariants(t, a)
}

func assertStopOutcome(t *testing.T, e *Engine, key string, stop stopRecoveryCase) {
	t.Helper()
	assert := testarossa.For(t)
	out, err := enginetest.BoundedAwait(t, e, key)
	assert.Must(assert.NoError(err))
	assert.Equal(stop.status, out.Status)
	if stop.status == workflow.StatusCancelled {
		assert.Equal(stopRecoveryReason, out.CancelReason)
	} else {
		assert.Equal(stopRecoveryReason, out.TerminateReason)
	}
	assert.False(out.Terminating)
	assert.False(out.Cancelling)
}
