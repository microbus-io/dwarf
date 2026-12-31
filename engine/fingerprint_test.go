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
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestFingerprint_AChangeStampedEarlierShows pins that every change of a step moves the fingerprint, whatever the times say.
// Before each change, all steps are stamped an hour ahead, so the change commits with an earlier updated_at than one
// that was read, as an interrupt does that waited for the flow's lock behind a sibling's. None of them adds a step to
// the flow but the last. The changes are those of two prompts in one flow, of one in a subgraph, and of a step that is
// answered, runs again and completes.
func TestFingerprint_AChangeStampedEarlierShows(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	arrived := make(chan string, 8)
	gates := map[string]chan struct{}{}
	for _, name := range []string{"Manager", "Director", "Child", "ManagerAnswered"} {
		gates[name] = make(chan struct{})
	}
	pass := func(ctx context.Context, name string) {
		arrived <- name
		select {
		case <-gates[name]:
		case <-ctx.Done():
		}
	}
	ask := func(name string) func(ctx context.Context, f *workflow.Flow) error {
		return func(ctx context.Context, f *workflow.Flow) error {
			if !f.GetBool("asked" + name) {
				pass(ctx, name)
				f.Set("asked"+name, true)
			} else if name == "Manager" {
				pass(ctx, "ManagerAnswered")
			}
			_, err := f.Interrupt(name, nil, nil)
			return err
		}
	}
	mux := hosts.NewMux()
	g := workflow.NewGraph("Prompts")
	for _, name := range []string{"Start", "Manager", "Director", "Caller", "Join"} {
		g.SetURL(name, "fingerprint/"+name)
	}
	for _, name := range []string{"Manager", "Director", "Caller"} {
		g.AddTransition("Start", name)
		g.AddTransition(name, "Join")
	}
	g.SetFanIn("Join")
	g.AddTransition("Join", workflow.End)
	mux.HandleGraph("fingerprint/g", g)
	child := workflow.NewGraph("ChildPrompt")
	child.SetURL("Child", "fingerprint/Child")
	child.AddTransition("Child", workflow.End)
	mux.HandleGraph("fingerprint/child", child)
	nop := func(ctx context.Context, f *workflow.Flow) error { return nil }
	mux.HandleTask("fingerprint/Start", nop)
	mux.HandleTask("fingerprint/Join", nop)
	mux.HandleTask("fingerprint/Manager", ask("Manager"))
	mux.HandleTask("fingerprint/Director", ask("Director"))
	mux.HandleTask("fingerprint/Child", ask("Child"))
	mux.HandleTask("fingerprint/Caller", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Subgraph("fingerprint/child", nil, nil)
		return err
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	assert.NoError(e.SetHost(mux))
	assert.MustNoError(e.Startup(ctx))
	sh, err := e.db.Shard(1)
	assert.MustNoError(err)
	flowKey, err := e.Create(ctx, "fingerprint/g", nil, nil)
	assert.MustNoError(err)
	timeout := 20 * time.Second * enginetest.TimeoutScale()
	arrives := func(want ...string) {
		t.Helper()
		for range want {
			select {
			case got := <-arrived:
				assert.Contains(want, got)
			case <-time.After(timeout):
				assert.Must(assert.True(false, "never ran: %v", want))
			}
		}
	}
	count := func(where string) int {
		return enginetest.CountRows(t, e, 1, "SELECT COUNT(*) FROM dwarf_steps WHERE "+where)
	}
	moves := func(what string, change func()) {
		t.Helper()
		_, err := sh.DB().ExecContext(ctx, "UPDATE dwarf_steps SET updated_at=DATE_ADD_MILLIS(NOW_UTC(), 3600000)")
		assert.MustNoError(err)
		before, _, err := e.Fingerprint(ctx, flowKey)
		assert.MustNoError(err)
		again, _, err := e.Fingerprint(ctx, flowKey)
		assert.NoError(err)
		assert.Equal(before, again, "nothing changed")
		change()
		after, _, err := e.Fingerprint(ctx, flowKey)
		assert.NoError(err)
		assert.NotEqual(before, after, what)
	}
	interrupted := func(n int) func() bool {
		return func() bool { return count("status='"+workflow.StatusInterrupted+"'") == n }
	}

	arrives("Manager", "Director", "Child")
	moves("the first prompt", func() {
		close(gates["Director"])
		assert.Must(assert.True(enginetest.WaitUntil(t, timeout, interrupted(1))))
	})
	moves("a second prompt of the flow", func() {
		close(gates["Manager"])
		assert.Must(assert.True(enginetest.WaitUntil(t, timeout, interrupted(2))))
	})
	moves("a prompt in a subgraph", func() {
		close(gates["Child"])
		assert.Must(assert.True(enginetest.WaitUntil(t, timeout, interrupted(4)))) // the caller too
	})
	moves("an answered step runs again", func() {
		assert.NoError(e.Resume(ctx, flowKey, "Manager", nil))
		arrives("ManagerAnswered")
	})
	moves("a branch completes", func() {
		done := count("status='" + workflow.StatusCompleted + "'")
		close(gates["ManagerAnswered"])
		assert.Must(assert.True(enginetest.WaitUntil(t, timeout, func() bool {
			return count("status='"+workflow.StatusCompleted+"'") == done+1
		})))
	})
	moves("the rest is answered", func() {
		assert.NoError(enginetest.ResumeTask(ctx, e, flowKey, "Child", nil))
		assert.NoError(e.Resume(ctx, flowKey, "Director", nil))
		out, err := enginetest.BoundedAwait(t, e, flowKey)
		if assert.NoError(err) {
			assert.Equal(workflow.StatusCompleted, out.Status)
		}
	})
}

// TestFingerprint_AReplacedChildShows pins that a new child in the place of one that a Retry took out of the tree moves the
// fingerprint, though nothing but the ids of its steps tells the two apart: the first child retries twice before it asks,
// so that its claims are as many as the second child's and the caller's two more together, and an older step holds the
// latest time.
func TestFingerprint_AReplacedChildShows(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Replaced")
	g.SetURL("Start", "replaced/start")
	g.SetURL("Caller", "replaced/caller")
	g.AddTransition("Start", "Caller")
	g.AddTransition("Caller", workflow.End)
	mux.HandleGraph("replaced/g", g)
	child := workflow.NewGraph("ReplacedChild")
	child.SetURL("Ask", "replaced/ask")
	child.AddTransition("Ask", workflow.End)
	mux.HandleGraph("replaced/child", child)
	mux.HandleTask("replaced/start", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("replaced/caller", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Subgraph("replaced/child", map[string]any{"round": f.Attempt()}, nil)
		if yield || err != nil || f.Attempt() > 0 {
			return err
		}
		_, err = f.Retry(0, 1, 0, 0, 0)
		return err
	})
	mux.HandleTask("replaced/ask", func(ctx context.Context, f *workflow.Flow) error {
		if f.GetInt("round") == 0 && f.Attempt() < 2 {
			_, err := f.Retry(0, 1, 0, 0, 0)
			return err
		}
		_, err := f.Interrupt([]string{"first", "second"}[f.GetInt("round")], nil, nil)
		return err
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	assert.NoError(e.SetHost(mux))
	assert.MustNoError(e.Startup(ctx))
	flowKey, err := e.Create(ctx, "replaced/g", nil, nil)
	assert.MustNoError(err)
	asks := func(name string) workflow.Interrupt {
		t.Helper()
		var prompt workflow.Interrupt
		assert.Must(assert.True(enginetest.WaitUntil(t, 20*time.Second*enginetest.TimeoutScale(), func() bool {
			prompts, err := e.Interrupts(ctx, flowKey)
			if err != nil || len(prompts) != 1 || prompts[0].Name != name {
				return false
			}
			prompt = prompts[0]
			return true
		}), "never asked %q", name))
		return prompt
	}

	prompt := asks("first")
	sh, err := e.db.Shard(1)
	assert.MustNoError(err)
	_, err = sh.DB().ExecContext(ctx, "UPDATE dwarf_steps SET updated_at=DATE_ADD_MILLIS(NOW_UTC(), 3600000) WHERE task_name='Start'")
	assert.MustNoError(err)
	first, status, err := e.Fingerprint(ctx, flowKey)
	assert.NoError(err)
	assert.Equal(workflow.StatusInterrupted, status)
	assert.NoError(e.Resume(ctx, prompt.FlowKey, "first", nil))
	asks("second")
	second, status, err := e.Fingerprint(ctx, flowKey)
	assert.NoError(err)
	assert.Equal(workflow.StatusInterrupted, status)
	assert.NotEqual(first, second)
}

// TestFingerprint_WritesThatStampNoTimeShow pins the two writes to a step that a reader can see and that move neither its
// status nor its lease nor its time: the wake job's, which History shows as Parked, and the route of a cancellation, which
// changes a completed step's Changes. Each is written as its job writes it.
func TestFingerprint_WritesThatStampNoTimeShow(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	mux := hosts.NewMux()
	g := workflow.NewGraph("Unstamped")
	g.SetURL("A", "unstamped/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph("unstamped/g", g)
	mux.HandleTask("unstamped/a", func(ctx context.Context, f *workflow.Flow) error { return nil })
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	assert.NoError(e.SetHost(mux))
	assert.MustNoError(e.Startup(ctx))
	flowKey, _, err := e.Run(ctx, "unstamped/g", nil, nil)
	assert.MustNoError(err)
	sh, err := e.db.Shard(1)
	assert.MustNoError(err)
	last := ""
	for _, set := range []string{"parked=2", "parked=0", "advance_on_error=1"} {
		_, err := sh.DB().ExecContext(ctx, "UPDATE dwarf_steps SET "+set)
		assert.MustNoError(err)
		fp, _, err := e.Fingerprint(ctx, flowKey)
		assert.NoError(err)
		assert.NotEqual(last, fp, set)
		last = fp
	}
}
