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
	"encoding/json"
	"errors"
	"testing"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/staterefs"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// branchOf is a branchValue holding the given fields, each a JSON literal ("null" for a delete).
func branchOf(t *testing.T, fields map[string]string) branchValue {
	t.Helper()
	values, _ := workflow.NewState()
	for k, v := range fields {
		values.SetJSON(k, json.RawMessage(v))
	}
	return branchValue{values: values, entries: map[string][]staterefs.Ref{}}
}

// stateOf builds a state from a JSON object.
func stateOf(t *testing.T, doc string) workflow.State {
	t.Helper()
	s, err := workflow.NewState(json.RawMessage(doc))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func ownAll(string) bool { return true }

// TestFoldBranches_EntryCondition pins which fields a fan-in folds: a combined field only once a branch hands it a
// value, then from nothing with the spawn's value first, so a scalar under append is one element and a union base
// is deduplicated; a field no branch gave a value - untouched, or withdrawn by a delete - keeps its value as it is.
func TestFoldBranches_EntryCondition(t *testing.T) {
	t.Parallel()
	reducers := map[string]workflow.Reducer{"log": workflow.ReducerAppend, "set": workflow.ReducerUnion, "total": workflow.ReducerAdd, "kept": workflow.ReducerAppend}

	t.Run("the_worked_example", func(t *testing.T) {
		assert := testarossa.For(t)
		base := stateOf(t, `{"log":[0]}`)
		written, entering, err := foldBranches(base, ownAll, []branchValue{
			branchOf(t, map[string]string{"log": `2`}),
			branchOf(t, map[string]string{"log": `3`}),
			branchOf(t, map[string]string{"log": `4`}),
		}, reducers)
		assert.NoError(err)
		assert.Equal(`[0,2,3,4]`, string(base.GetJSON("log")))
		assert.True(written["log"])
		assert.True(entering["log"])
	})

	t.Run("a_scalar_base_folds_as_one_element", func(t *testing.T) {
		assert := testarossa.For(t)
		base := stateOf(t, `{"log":1,"kept":7}`)
		_, _, err := foldBranches(base, ownAll, []branchValue{branchOf(t, map[string]string{"log": `[5,6]`})}, reducers)
		assert.NoError(err)
		assert.Equal(`[1,5,6]`, string(base.GetJSON("log")))
		assert.Equal(`7`, string(base.GetJSON("kept")), "an untouched scalar is never normalized")
	})

	t.Run("a_withdrawn_field_keeps_its_value", func(t *testing.T) {
		assert := testarossa.For(t)
		base := stateOf(t, `{"set":[1,1],"total":5}`)
		written, entering, err := foldBranches(base, ownAll, []branchValue{
			branchOf(t, map[string]string{"set": `null`, "total": `null`}),
		}, reducers)
		assert.NoError(err)
		assert.Equal(`[1,1]`, string(base.GetJSON("set")), "no branch gave a value, so the duplicates stay")
		assert.Equal(`5`, string(base.GetJSON("total")))
		assert.False(written["set"])
		assert.False(entering["total"])
	})

	t.Run("an_entering_union_dedupes_its_base", func(t *testing.T) {
		assert := testarossa.For(t)
		base := stateOf(t, `{"set":[1,1]}`)
		_, _, err := foldBranches(base, ownAll, []branchValue{branchOf(t, map[string]string{"set": `[2]`})}, reducers)
		assert.NoError(err)
		assert.Equal(`[1,2]`, string(base.GetJSON("set")))
	})

	t.Run("a_replace_delete_wins_in_branch_order", func(t *testing.T) {
		assert := testarossa.For(t)
		base := stateOf(t, `{"note":"spawn"}`)
		written, _, err := foldBranches(base, ownAll, []branchValue{
			branchOf(t, map[string]string{"note": `"first"`}),
			branchOf(t, map[string]string{"note": `null`}),
		}, reducers)
		assert.NoError(err)
		assert.False(base.Has("note"))
		assert.True(written["note"])

		base = stateOf(t, `{"note":"spawn"}`)
		_, _, err = foldBranches(base, ownAll, []branchValue{
			branchOf(t, map[string]string{"note": `null`}),
			branchOf(t, map[string]string{"note": `"last"`}),
		}, reducers)
		assert.NoError(err)
		assert.Equal(`"last"`, string(base.GetJSON("note")))
	})

	t.Run("an_inherited_value_is_not_folded_inside_a_branch", func(t *testing.T) {
		assert := testarossa.For(t)
		// BASE holds [0]; A1 wrote nothing and fanned out to X and Y.
		base := stateOf(t, `{"log":[0]}`)
		own := spawnOwns(7, nil, workflow.NewChanges())
		_, _, err := foldBranches(base, own, []branchValue{
			branchOf(t, map[string]string{"log": `5`}),
			branchOf(t, map[string]string{"log": `6`}),
		}, reducers)
		assert.NoError(err)
		assert.Equal(`[5,6]`, string(base.GetJSON("log")))

		// A1 wrote 1 before the fan-out: the branch's own value is folded first.
		base = stateOf(t, `{"log":1}`)
		own = spawnOwns(7, map[string]bool{"log": true}, workflow.NewChanges())
		_, _, err = foldBranches(base, own, []branchValue{
			branchOf(t, map[string]string{"log": `5`}),
			branchOf(t, map[string]string{"log": `6`}),
		}, reducers)
		assert.NoError(err)
		assert.Equal(`[1,5,6]`, string(base.GetJSON("log")))
	})
}

// TestLineage_RecordsWhatTheBranchWrote pins the lineage_changes column: a trunk step tracks nothing, a step
// continuing a branch adds its predecessor's writes, and a fan-in inside a branch adds the spawn's writes and the
// fold's write set.
func TestLineage_RecordsWhatTheBranchWrote(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	changes := workflow.NewChanges()
	assert.NoError(changes.Set("b", 1, nil))
	assert.NoError(changes.Del("c"))

	trunk, err := continuedLineage(0, []byte(`["a"]`), changes)
	assert.NoError(err)
	assert.Equal(`[]`, string(trunk))

	branch, err := continuedLineage(9, []byte(`["a"]`), changes)
	assert.NoError(err)
	assert.Equal(`["a","b","c"]`, string(branch))

	names, err := lineageNames(branch)
	assert.NoError(err)
	assert.Equal(map[string]bool{"a": true, "b": true, "c": true}, names)
	_, err = lineageNames([]byte(`{`))
	assert.Error(err)

	assert.Equal(`[]`, string(fanInLineage(0, names, changes, map[string]bool{"d": true})))
	assert.Equal(`["a","b","c","d"]`, string(fanInLineage(9, map[string]bool{"a": true}, changes, map[string]bool{"d": true})))
}

// TestCohortListFolds_LocatesEveryElement pins where a fan-in's list says an append fold's elements are: the spawn's
// value first where it counts, then each branch's entries in fan-out order; and that a field whose elements cannot
// all be located is left inline.
func TestCohortListFolds_LocatesEveryElement(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	reducers := map[string]workflow.Reducer{"log": workflow.ReducerAppend}

	spawnState := stateOf(t, `{"log":["a","b"]}`)
	b1 := branchOf(t, map[string]string{"log": `["c"]`})
	b1.entries["log"] = []staterefs.Ref{{Anchor: 11, Col: staterefs.ColChanges, Span: &staterefs.Span{From: 0, To: 1}}}
	b2 := branchOf(t, map[string]string{"log": `["d","e"]`})
	b2.entries["log"] = []staterefs.Ref{{Anchor: 20, Col: staterefs.ColChanges, Span: &staterefs.Span{From: 0, To: 1}}, {Anchor: 21, Col: staterefs.ColChanges}}
	written := map[string]bool{"log": true}

	folds := cohortListFolds(5, spawnState, nil, workflow.NewChanges(), ownAll, []branchValue{b1, b2}, written, written, reducers)
	if assert.Len(folds["log"].Parts, 3) {
		assert.Equal([]staterefs.Ref{{Anchor: 5, Col: staterefs.ColState, Span: &staterefs.Span{From: 0, To: 2}}}, folds["log"].Parts[0].Entries)
		assert.Equal(b1.entries["log"], folds["log"].Parts[1].Entries)
		assert.Equal(b2.entries["log"], folds["log"].Parts[2].Entries)
	}

	// Inside a branch, an inherited value is not part of the list.
	notOwn := func(string) bool { return false }
	folds = cohortListFolds(5, spawnState, nil, workflow.NewChanges(), notOwn, []branchValue{b1, b2}, written, written, reducers)
	assert.Len(folds["log"].Parts, 2)

	// A branch whose elements cannot be located leaves the field inline.
	b3 := branchOf(t, map[string]string{"log": `["f"]`})
	folds = cohortListFolds(5, spawnState, nil, workflow.NewChanges(), ownAll, []branchValue{b1, b3}, written, written, reducers)
	_, listed := folds["log"]
	assert.False(listed)
}

// TestFanIn_BranchValuesCarriedByRefs pins the fan-in's read of branch values its last steps carry by a ref, on an
// unseeded engine so every anchor read misses the cache: each branch writes a large field with no reducer and a large
// append field, then a step that writes nothing carries both by a ref to the writer. The fold takes every branch's
// appended value and the last branch's plain one - the refs resolved together, a field with no reducer only for the
// branch whose write stands - and the failed-cohort rebuild gives the same.
func TestFanIn_BranchValuesCarriedByRefs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	e := unseeded(NewEngineUnderTest(t.Name()))
	defer e.Shutdown(ctx)
	mux := hosts.NewMux()
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	g := workflow.NewGraph("CarriedValues")
	for _, n := range []string{"Seed", "Write", "Carry", "Join"} {
		g.SetURL(n, "carriedvalues/"+n)
	}
	g.SetFanIn("Join")
	g.SetReducer("log", workflow.ReducerAppend)
	g.AddTransitionForEach("Seed", "Write", "pages", "page")
	g.AddTransitionChain("Write", "Carry", "Join", workflow.End)
	mux.HandleGraph("carriedvalues/wf", g)
	mux.HandleTask("carriedvalues/Seed", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("carriedvalues/Write", func(ctx context.Context, f *workflow.Flow) error {
		page := f.GetString("page")
		f.SetString("text", page+blob(4_000))
		return f.Set("log", []string{page + blob(4_000)})
	})
	mux.HandleTask("carriedvalues/Carry", func(ctx context.Context, f *workflow.Flow) error {
		if f.GetString("page") == "fail" {
			return errors.New("lost branch")
		}
		return nil
	})
	mux.HandleTask("carriedvalues/Join", func(ctx context.Context, f *workflow.Flow) error { return nil })

	for _, tc := range []struct {
		pages  []string
		status string
	}{
		{[]string{"a", "b", "c"}, workflow.StatusCompleted},
		{[]string{"a", "b", "fail"}, workflow.StatusFailed},
	} {
		_, out, err := e.Run(ctx, "carriedvalues/wf", map[string]any{"pages": tc.pages}, nil)
		if !assert.NoError(err) {
			continue
		}
		assert.Equal(tc.status, out.Status, out.Error)
		var log []string
		_, err = out.State.Get("log", &log)
		assert.NoError(err)
		if assert.Len(log, 3, tc.pages) {
			for i, page := range tc.pages {
				assert.Equal(page+blob(4_000), log[i], "branch %d's appended value", i)
			}
		}
		last := tc.pages[len(tc.pages)-1]
		assert.Equal(last+blob(4_000), out.State.GetString("text"), "the last branch's write stands")
	}
	for _, id := range stepIDsByTask(t, e, "Carry") {
		_, refs, _ := stepRefsOf(t, e, id)
		assert.Contains(refs, "text", "the test covers nothing unless the last step carries the value by a ref")
	}
}
