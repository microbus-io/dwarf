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
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// stepColumn reads one column of every step of a task, in step_id order.
func stepColumn(t *testing.T, e *Engine, taskName, column string) []string {
	t.Helper()
	assert := testarossa.For(t)
	sh, err := e.db.Shard(1)
	assert.MustNoError(err)
	db := sh.DB()
	var out []string
	for _, id := range stepIDsByTask(t, e, taskName) {
		var v []byte
		assert.NoError(db.QueryRowContext(context.Background(),
			"SELECT "+column+" FROM dwarf_steps WHERE step_id=?", id,
		).Scan(&v))
		out = append(out, string(v))
	}
	return out
}

// decoded is a stored JSON column decoded, so one value spelled by different encoders compares equal.
func decoded(t *testing.T, column string) any {
	t.Helper()
	assert := testarossa.For(t)
	var v any
	assert.NoError(json.Unmarshal([]byte(column), &v))
	return v
}

// overWire makes a task return its carrier as a remote host would: the carrier crosses the wire as JSON, edit
// changes what came across, and the result is decoded over the carrier.
func overWire(f *workflow.Flow, edit func(wire map[string]jsontext.Value)) error {
	data, err := json.Marshal(f)
	if err != nil {
		return err
	}
	var wire map[string]jsontext.Value
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	edit(wire)
	data, err = json.Marshal(wire)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, f)
}

// TestChanges_ReducersComeFromTheGraph pins that a task, local or remote, is handed no reducers, that the fan-in
// folds through the graph's and never any a remote host returns, and the stored form of a step's changes.
func TestChanges_ReducersComeFromTheGraph(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	mux := hosts.NewMux()
	e.SetHost(mux)
	assert.MustNoError(e.Startup(t.Context()))

	g := workflow.NewGraph("Reducers")
	g.SetURL("Seed", "changes/seed")
	g.SetURL("Work", "changes/work")
	g.SetURL("Join", "changes/join")
	g.SetURL("Ask", "changes/ask")
	g.SetFanIn("Join")
	g.SetReducer("log", workflow.ReducerAppend)
	g.SetReducer("total", workflow.ReducerAdd)
	g.AddTransitionForEach("Seed", "Work", "items", "item")
	g.AddTransitionChain("Work", "Join", "Ask", workflow.End)
	mux.HandleGraph("changes/wf", g)

	var mu sync.Mutex
	var seen []string
	see := func(wire map[string]jsontext.Value) {
		mu.Lock()
		seen = append(seen, string(wire["reducers"]))
		mu.Unlock()
	}
	mux.HandleTask("changes/seed", func(ctx context.Context, f *workflow.Flow) error {
		f.Del("scratch")
		return nil
	})
	mux.HandleTask("changes/work", func(ctx context.Context, f *workflow.Flow) error {
		f.Set("log", []string{f.GetString("item")})
		f.SetInt("total", 1)
		return overWire(f, func(wire map[string]jsontext.Value) {
			see(wire)
			wire["reducers"] = jsontext.Value(`{"log":"union","item":"add"}`)
		})
	})
	mux.HandleTask("changes/join", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("changes/ask", func(ctx context.Context, f *workflow.Flow) error {
		var answer map[string]any
		yield, err := f.Interrupt(map[string]any{"q": 1}, &answer)
		if yield || err != nil {
			return err
		}
		// The re-dispatch after a Resume is handed none either.
		f.Set("log", append(f.GetStrings("log"), "resumed"))
		return overWire(f, see)
	})

	flowKey, err := e.Create(ctx, "changes/wf", map[string]any{"items": []string{"a", "b"}, "scratch": 1}, nil)
	if !assert.NoError(err) {
		return
	}
	outcome, err := e.Await(ctx, flowKey)
	if !assert.NoError(err) || !assert.Equal(workflow.StatusInterrupted, outcome.Status, outcome.Error) {
		return
	}
	assert.NoError(e.Resume(ctx, flowKey, map[string]any{"ok": true}))
	outcome, err = e.Await(ctx, flowKey)
	if !assert.NoError(err) {
		return
	}
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	assert.Equal([]string{"a", "b", "resumed"}, outcome.State.GetStrings("log"))
	assert.Equal(2, outcome.State.GetInt("total"))
	assert.False(outcome.State.Has("scratch"))

	mu.Lock()
	assert.Equal([]string{"", "", ""}, seen, "no dispatch carries the reducers")
	mu.Unlock()

	// A step's changes are stored as one object: each write under the field's name, a delete as a null.
	seedChanges := stepColumn(t, e, "Seed", "changes")
	if assert.Len(seedChanges, 1) {
		assert.Equal(map[string]any{"scratch": nil}, decoded(t, seedChanges[0]))
	}
	for _, c := range stepColumn(t, e, "Work", "changes") {
		var stored map[string]any
		assert.NoError(json.Unmarshal([]byte(c), &stored))
		assert.Len(stored, 2)
		assert.Equal(1.0, stored["total"])
	}
}

// TestChanges_LineageRecordsWhatTheBranchWrote pins the lineage_changes column: a trunk step and a branch's first
// step record nothing; a fan-in inside a branch records what the branch wrote before its spawn, the spawn's own
// writes and the fold's write set; and the step after it carries the same. The outer fan-in takes from the branch's
// last step every field the column names.
func TestChanges_LineageRecordsWhatTheBranchWrote(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	mux := hosts.NewMux()
	e.SetHost(mux)
	assert.MustNoError(e.Startup(t.Context()))

	g := workflow.NewGraph("Reduced")
	for _, n := range []string{"Seed", "Cell", "Chunk", "Inner", "After", "Outer"} {
		g.SetURL(n, "changesreduced/"+n)
		mux.HandleTask("changesreduced/"+n, func(ctx context.Context, f *workflow.Flow) error {
			if n == "Chunk" {
				f.Set("log", []string{f.GetString("line")})
				// Large enough to be stored by a ref if it were merely carried.
				f.SetString("big", f.GetString("page")+f.GetString("line")+blob(60_000))
			}
			if n == "Cell" {
				f.Set("lines", []string{"x", "y"})
			}
			return nil
		})
	}
	g.SetFanIn("Inner")
	g.SetFanIn("Outer")
	g.SetReducer("log", workflow.ReducerAppend)
	g.AddTransitionForEach("Seed", "Cell", "pages", "page")
	g.AddTransitionForEach("Cell", "Chunk", "lines", "line")
	g.AddTransitionChain("Chunk", "Inner", "After", "Outer", workflow.End)
	mux.HandleGraph("changesreduced/wf", g)

	_, outcome, err := e.Run(ctx, "changesreduced/wf", map[string]any{"pages": []string{"a", "b"}}, nil)
	if !assert.NoError(err) {
		return
	}
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	assert.Equal([]string{"x", "y", "x", "y"}, outcome.State.GetStrings("log"))
	assert.Equal("by"+blob(60_000), outcome.State.GetString("big"))

	// lines is the inner spawn's own write; log and big are the inner fold's.
	for _, task := range []string{"Inner", "After"} {
		lineages := stepColumn(t, e, task, "lineage_changes")
		if assert.Len(lineages, 2, task) {
			for _, l := range lineages {
				assert.Equal(decoded(t, `["big","lines","log"]`), decoded(t, l), "task %s", task)
			}
		}
	}
	for _, task := range []string{"Seed", "Cell", "Chunk", "Outer"} {
		for _, l := range stepColumn(t, e, task, "lineage_changes") {
			assert.Equal([]any{}, decoded(t, l), "task %s", task)
		}
	}
}

// TestChanges_RemoteResultIsChecked pins what the engine accepts in a task's changes when the carrier was
// bypassed: only valid field names, and an addition only as a list of elements. A delete of a reduced field, and an
// addition, are accepted on the trunk and in a branch alike.
func TestChanges_RemoteResultIsChecked(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	mux := hosts.NewMux()
	e.SetHost(mux)
	assert.MustNoError(e.Startup(t.Context()))

	var changes string
	returning := func(f *workflow.Flow) error {
		return overWire(f, func(wire map[string]jsontext.Value) {
			wire["changes"] = jsontext.Value(changes)
		})
	}

	g := workflow.NewGraph("Checked")
	g.SetURL("Only", "changeschecked/only")
	g.SetReducer("log", workflow.ReducerAppend)
	g.AddTransition("Only", workflow.End)
	mux.HandleGraph("changeschecked/wf", g)
	mux.HandleTask("changeschecked/only", func(ctx context.Context, f *workflow.Flow) error {
		return returning(f)
	})

	// A name that is not a valid state field name: one ending with a suffix, written either way, and others.
	for _, forged := range []string{`{"x!!":1}`, `{"x!!!":null}`, `{"a.b":1}`, `{"2nd!":1}`, `{"a b+":[1]}`, `{"é":1}`} {
		changes = forged
		_, outcome, err := e.Run(ctx, "changeschecked/wf", nil, nil)
		if assert.NoError(err) {
			assert.Equal(workflow.StatusFailed, outcome.Status, forged)
			assert.Contains(outcome.Error, "invalid state field name", forged)
		}
	}

	// A delete of a reduced field on the trunk.
	changes = `{"log":null}`
	_, outcome, err := e.Run(ctx, "changeschecked/wf", map[string]any{"log": []string{"a"}}, nil)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
		assert.False(outcome.State.Has("log"))
	}

	// The same delete inside a fan-out branch.
	fan := workflow.NewGraph("CheckedBranch")
	fan.SetURL("Seed", "changeschecked/seed")
	fan.SetURL("Branch", "changeschecked/branch")
	fan.SetURL("Join", "changeschecked/join")
	fan.SetFanIn("Join")
	fan.SetReducer("log", workflow.ReducerAppend)
	fan.AddTransitionForEach("Seed", "Branch", "items", "item")
	fan.AddTransitionChain("Branch", "Join", workflow.End)
	mux.HandleGraph("changeschecked/fan", fan)
	mux.HandleTask("changeschecked/seed", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("changeschecked/join", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("changeschecked/branch", func(ctx context.Context, f *workflow.Flow) error {
		return returning(f)
	})
	_, outcome, err = e.Run(ctx, "changeschecked/fan", map[string]any{"items": []string{"x"}, "log": []string{"a"}}, nil)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
		assert.Equal([]string{"a"}, outcome.State.GetStrings("log"), "the branch withdrew its value")
	}

	// An addition the engine could never have recorded: a name ending with the addition suffix, and one whose value
	// is not a list of elements.
	for _, tc := range []struct{ changes, want string }{
		{`{"x++":[1]}`, "invalid state field name"},
		{`{"x+":"b"}`, "not a list of elements"},
		{`{"x+":null}`, "not a list of elements"},
	} {
		changes = tc.changes
		_, outcome, err := e.Run(ctx, "changeschecked/wf", map[string]any{"log": []string{"a"}, "x": []string{"a"}}, nil)
		if assert.NoError(err) {
			assert.Equal(workflow.StatusFailed, outcome.Status, tc.changes)
			assert.Contains(outcome.Error, tc.want, tc.changes)
		}
	}
	changes = `{"x+":["b"]}`
	_, outcome, err = e.Run(ctx, "changeschecked/wf", map[string]any{"x": []string{"a"}}, nil)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
		assert.Equal([]string{"a", "b"}, outcome.State.GetStrings("x"), "an addition on the trunk extends the field")
	}
	changes = `{"log+":["b"]}`
	_, outcome, err = e.Run(ctx, "changeschecked/wf", map[string]any{"log": []string{"a"}}, nil)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
		assert.Equal([]string{"a", "b"}, outcome.State.GetStrings("log"), "an addition on a reduced field extends it")
	}
	changes = `{"x+":["b"]}`
	_, outcome, err = e.Run(ctx, "changeschecked/fan", map[string]any{"items": []string{"x"}, "x": []string{"a"}}, nil)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
		assert.Equal([]string{"a", "b"}, outcome.State.GetStrings("x"), "a branch's addition reaches its fan-in")
	}
}

// TestChanges_InterruptedSnapshotShowsTheTasksView pins that an interrupted flow's Snapshot shows the interrupted
// step's changes applied to its state, as the task sees them on Resume: a write replaces, whatever the reducer.
func TestChanges_InterruptedSnapshotShowsTheTasksView(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	mux := hosts.NewMux()
	e.SetHost(mux)
	assert.MustNoError(e.Startup(t.Context()))

	g := workflow.NewGraph("Snapshot")
	g.SetURL("Ask", "changessnap/ask")
	g.SetReducer("log", workflow.ReducerAppend)
	g.AddTransition("Ask", workflow.End)
	mux.HandleGraph("changessnap/wf", g)
	mux.HandleTask("changessnap/ask", func(ctx context.Context, f *workflow.Flow) error {
		f.Set("log", []string{"b"})
		if f.GetStrings("log")[0] != "b" {
			return errors.New("the write did not replace")
		}
		var answer map[string]any
		_, err := f.Interrupt(map[string]any{"q": 1}, &answer)
		return err
	})

	flowKey, err := e.Create(ctx, "changessnap/wf", map[string]any{"log": []string{"a"}}, nil)
	if !assert.NoError(err) {
		return
	}
	outcome, err := e.Await(ctx, flowKey)
	if assert.NoError(err) && assert.Equal(workflow.StatusInterrupted, outcome.Status, outcome.Error) {
		assert.Equal([]string{"b"}, outcome.State.GetStrings("log"))
	}
}

// TestChanges_ErrorRouteReplacesEarlierWrites pins that the onErr an error-routed step records replaces what the
// step's earlier runs wrote to the field, like any other write of the step, whatever the field's reducer.
func TestChanges_ErrorRouteReplacesEarlierWrites(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	mux := hosts.NewMux()
	e.SetHost(mux)
	assert.MustNoError(e.Startup(t.Context()))

	g := workflow.NewGraph("ErrorRoute")
	g.SetURL("Work", "changeserr/work")
	g.SetURL("Handle", "changeserr/handle")
	g.SetReducer("onErr", workflow.ReducerAppend)
	g.AddTransition("Work", workflow.End)
	g.AddTransitionOnError("Work", "Handle")
	g.AddTransition("Handle", workflow.End)
	mux.HandleGraph("changeserr/wf", g)
	mux.HandleTask("changeserr/work", func(ctx context.Context, f *workflow.Flow) error {
		if f.Attempt() == 0 {
			f.Set("onErr", "first")
			f.Retry(time.Millisecond, 1, time.Millisecond, 0, 0)
			return nil
		}
		return errors.New("second")
	})
	var routed map[string]any
	mux.HandleTask("changeserr/handle", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Get("onErr", &routed)
		return err
	})

	_, outcome, err := e.Run(ctx, "changeserr/wf", nil, nil)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	}
	assert.Equal("second", routed["error"])
}

// TestChanges_UnreadableColumnIsAnErrorNotNoChanges pins that a changes column that does not decode is reported,
// never read as no changes. Read as none, the task's writes vanished silently: Snapshot of an interrupted flow
// returned without them, a Resume re-ran the task without its earlier writes and completed cleanly, and a
// Terminate's final state left them out. Now Snapshot and Step return the error, the resumed dispatch fails the
// step without running the task, and Terminate still stops the flow, with an empty final state.
func TestChanges_UnreadableColumnIsAnErrorNotNoChanges(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	var bRuns atomic.Int32
	mux := hosts.NewMux()
	g := workflow.NewGraph("UnreadableChanges")
	g.SetURL("A", "unreadablechanges/a")
	g.SetURL("B", "unreadablechanges/b")
	g.AddTransitionChain("A", "B", workflow.End)
	mux.HandleGraph("unreadablechanges/wf", g)
	mux.HandleTask("unreadablechanges/a", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("unreadablechanges/b", func(ctx context.Context, f *workflow.Flow) error {
		bRuns.Add(1)
		f.SetInt("x", 42)
		_, err := f.Interrupt(nil, nil)
		return err
	})

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.MustNoError(e.Startup(t.Context()))
	sh, err := e.db.Shard(1)
	if !assert.NoError(err) {
		return
	}
	db := sh.DB()

	// interrupted runs a flow to B's interrupt, checks the write is visible, then makes B's changes unreadable.
	interrupted := func() (flowKey, stepKey string) {
		flowKey, outcome, err := e.Run(ctx, "unreadablechanges/wf", nil, nil)
		if !assert.NoError(err) || !assert.Equal(workflow.StatusInterrupted, outcome.Status) {
			t.FailNow()
		}
		assert.Equal(42, outcome.State.GetInt("x"))
		history, err := e.History(ctx, flowKey)
		if !assert.NoError(err) || !assert.Len(history, 2) {
			t.FailNow()
		}
		_, _, flowID, _, err := keys.ParseFlowKey(flowKey)
		assert.NoError(err)
		_, err = db.ExecContext(ctx,
			"UPDATE dwarf_steps SET changes=? WHERE flow_id=? AND status='"+workflow.StatusInterrupted+"'",
			[]byte(`[1]`), flowID)
		assert.NoError(err)
		return flowKey, history[1].StepKey
	}

	flowKey, stepKey := interrupted()
	_, err = e.Snapshot(ctx, flowKey)
	assert.Error(err, "Snapshot must not report the interrupted state without the step's writes")
	_, err = e.Step(ctx, stepKey)
	assert.Error(err, "Step must not report the step without its writes")

	runsBefore := bRuns.Load()
	assert.NoError(e.Resume(ctx, flowKey, nil))
	outcome, err := enginetest.BoundedAwait(t, e, flowKey)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusFailed, outcome.Status, "the resumed step cannot run without its earlier writes")
	}
	assert.Equal(runsBefore, bRuns.Load(), "the task is not run without its earlier writes")

	flowKey, _ = interrupted()
	assert.NoError(e.Terminate(ctx, flowKey, "stop"))
	enginetest.AwaitDrainedKinds(t, e, flowKey, workflow.StatusTerminated, time.Minute, janitor.JobStops)
	outcome, err = e.Snapshot(ctx, flowKey)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusTerminated, outcome.Status)
		assert.Equal(0, outcome.State.Len(), "a final state that cannot be read is stored empty")
	}
}

// TestArrayLen pins that the scan counts as decoding does: commas and brackets inside strings and nested values,
// escaped quotes and backslashes, and spacing. A miscount would describe an append fold wrongly, which its list's
// element check would then refuse, storing the value inline.
func TestArrayLen(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	for _, s := range []string{
		`[]`, ` [ ] `, "[\n]", `[1]`, `[1,2,3]`, ` [ 1 , 2 ] `, `[null]`, `[[],{}]`, `[[1,2],{"a":[3,4]},"x,y]",null]`,
		`["a\"b,c"]`, `["a\\",1]`, `["\\\\\"",2]`, `[{"k":"]"},"}"]`, `["\u005b","\u0022",3]`, `[true,false,-1.5e3]`,
	} {
		var elems []jsontext.Value
		assert.NoError(json.Unmarshal([]byte(s), &elems), s)
		n, ok := arrayLen(jsontext.Value(s))
		assert.True(ok, s)
		assert.Equal(len(elems), n, s)
	}
	for _, s := range []string{``, ` `, `null`} {
		n, ok := arrayLen(jsontext.Value(s))
		assert.True(ok, "%q", s)
		assert.Equal(0, n, "%q", s)
	}
	for _, s := range []string{`1`, `"x"`, `{"a":[1]}`, `[1`, `["x]`, `[1]]`, `[[1]`} {
		_, ok := arrayLen(jsontext.Value(s))
		assert.False(ok, s)
	}
}

// TestRecordAdditions_KeepsLargeIntegersExact pins that a list a task respells and extends is stored as the elements it
// gained, integers past 2^53 exact, and that one whose element changed past a float64's precision is stored whole.
func TestRecordAdditions_KeepsLargeIntegersExact(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	input, err := workflow.NewState([]byte(`{"ids":[856049323422744577]}`))
	assert.MustNoError(err)
	record := func(value string) workflow.Changes {
		c := workflow.NewChanges()
		assert.MustNoError(c.Set("ids", jsontext.Value(value)))
		recordAdditions(c, input, func(pass func()) { pass() })
		return c
	}

	c := record(`[ 856049323422744577, 856049323422744578 ]`)
	assert.Equal(`[856049323422744578]`, string(c.Additions().GetJSON("ids")))
	assert.False(c.Writes().Has("ids"))

	c = record(`[ 856049323422744578, 856049323422744577 ]`)
	assert.False(c.Additions().Has("ids"))
	assert.Equal(`[ 856049323422744578, 856049323422744577 ]`, string(c.Writes().GetJSON("ids")))
}

// TestSameElement_ComparesByCanonicalForm pins what recordAdditions takes for the element a task was handed: key order,
// spacing and escaping do not matter, while a number is compared as written, so two that round to one float64 stay
// apart and the element the task wrote is kept. Neither value's bytes change.
func TestSameElement_ComparesByCanonicalForm(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	for _, tc := range []struct {
		a, b string
		same bool
	}{
		{`{"a":1,"b":[true,null]}`, `{ "b": [true, null], "a": 1 }`, true},
		{`"caf\u00e9 \u003c"`, `"café <"`, true},
		{`856049323422744577`, `856049323422744578`, false},
		{`{"id":9007199254740993}`, `{ "id": 9007199254740993 }`, true},
		{`{"id":9007199254740993}`, `{ "id": 9007199254740992 }`, false},
		{`[0.12345678901234567891]`, `[ 0.12345678901234567892 ]`, false},
		{`[1e400]`, `[ 1e500 ]`, false},
		{`1.0`, `1`, false},
		{`1`, `"1"`, false},
		{`[1,2]`, `[2,1]`, false},
	} {
		a, b := jsontext.Value(tc.a), jsontext.Value(tc.b)
		assert.Equal(tc.same, sameElement(a, b), "%s and %s", tc.a, tc.b)
		assert.Equal(tc.a, string(a))
		assert.Equal(tc.b, string(b))
	}
}
