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

package staterefs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestRef_Grammar pins the one ref grammar every form shares: a plain ref, a column, a field and index path,
// a range at the end of the path, and a list of entries joined by ';'. The plain and item ref spellings are
// sentences of it with their meaning unchanged.
func TestRef_Grammar(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	parse := func(s string) Ref {
		var r Ref
		assert.NoError(json.Unmarshal([]byte(s), &r), s)
		return r
	}
	marshal := func(r Ref) string {
		data, err := json.Marshal(r)
		assert.NoError(err)
		return string(data)
	}

	cases := []struct {
		in   string
		ref  Ref
		back string
	}{
		{`1234`, Ref{Anchor: 1234}, `1234`},
		{`"1234c"`, Ref{Anchor: 1234, Col: ColChanges}, `"1234c"`},
		{`"1234s"`, Ref{Anchor: 1234, Col: ColState}, `"1234s"`},
		{`"1234 pages[5]"`, Ref{Anchor: 1234, Field: "pages", Path: []int{5}}, `"1234 pages[5]"`},
		{`"1234c pages[0:2]"`, Ref{Anchor: 1234, Col: ColChanges, Field: "pages", Span: &Span{From: 0, To: 2}}, `"1234c pages[:2]"`},
		{`"1234c[3:]"`, Ref{Anchor: 1234, Col: ColChanges, Span: &Span{From: 3, To: -1}}, `"1234c[3:]"`},
		{`"1234 [1]"`, Ref{Anchor: 1234, Path: []int{1}}, `"1234[1]"`},
		{`"9 data[3][0:4]"`, Ref{Anchor: 9, Field: "data", Path: []int{3}, Span: &Span{From: 0, To: 4}}, `"9 data[3][:4]"`},
		{`"1201s[:2];1202c[:];1203s[0];1204c"`, Ref{List: []Ref{
			{Anchor: 1201, Col: ColState, Span: &Span{From: 0, To: 2}},
			{Anchor: 1202, Col: ColChanges, Span: &Span{From: 0, To: -1}},
			{Anchor: 1203, Col: ColState, Path: []int{0}},
			{Anchor: 1204, Col: ColChanges},
		}}, `"1201s[:2];1202c[:];1203s[0];1204c"`},
		{`"1204c;"`, Ref{List: []Ref{{Anchor: 1204, Col: ColChanges}}}, `"1204c;"`},
	}
	for _, c := range cases {
		r := parse(c.in)
		assert.Equal(c.ref, r, c.in)
		assert.Equal(c.back, marshal(r), c.in)
	}

	for _, bad := range []string{
		`"s[1]"`,   // every entry names its step
		`"7;s[1]"`, // in a list too
		`"c[1];7"`,
		`"1234c[2:1]"`, // a range that runs backwards
		`"1234[1:2][3]"`,
		`"1234x"`,
		`";"`,
		`"7;;8"`,
		`"1234 a b[1]"`,
		`"1234 [1:x]"`,
	} {
		var r Ref
		assert.Error(json.Unmarshal([]byte(bad), &r), bad)
	}
}

// TestLinker_ResolveList pins how a list resolves: its entries concatenated in order, each read from the
// column it names - a range adding its elements, an entry without one adding its value as one element. One
// Loader call serves every anchor, and each is asked only for the columns its entries name.
func TestLinker_ResolveList(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	anchors := &fakeAnchors{rows: map[int]Anchor{
		10: {State: cols(map[string]any{"log": []string{"a", "b"}})},
		11: {Changes: cols(map[string]any{"log": []string{"c"}})},
		12: {Changes: cols(map[string]any{"log": "d"})},
		13: {Changes: cols(map[string]any{"log!": []string{"x", "y", "z"}})},
		14: {State: cols(map[string]any{"log": []string{"s1"}}), Changes: cols(map[string]any{"log": []string{"c1"}})},
	}}
	var list Ref
	assert.NoError(json.Unmarshal([]byte(`"10s[:2];11c[:1];12c;13c[1:];14s[:1];14c[:1]"`), &list))
	want := []any{"a", "b", "c", "d", "y", "z", "s1", "c1"}

	state := newState()
	_, err := New("sqlite", 1, NewCache(testCacheBytes)).Resolve(ctx, testFlow, state, Refs{"log": list}, nil, anchors.load)
	assert.NoError(err)
	assert.Equal(want, stateVal(state, "log"))
	assert.Equal(1, len(anchors.calls), "every anchor of the list in one Loader call")
	byID := map[int]Read{}
	for _, r := range anchors.reads {
		byID[r.ID] = r
	}
	assert.Equal(Read{ID: 10, State: true}, byID[10], "a state entry reads no changes")
	assert.Equal(Read{ID: 11, Changes: true}, byID[11], "a changes entry reads no state - which holds that step's own list")
	assert.Equal(Read{ID: 14, State: true, Changes: true}, byID[14])

	// Flatten splices the same array into the state document.
	flat, err := New("sqlite", 1, NewCache(testCacheBytes)).Flatten(ctx, testFlow, []byte(`{"n":1}`), Refs{"log": list}, anchors.load)
	assert.NoError(err)
	var doc map[string]any
	assert.NoError(json.Unmarshal(flat, &doc))
	assert.Equal(want, doc["log"])
	assert.Equal(float64(1), doc["n"])

	// A range past the array's end is an error, never a shorter array.
	var past Ref
	assert.NoError(json.Unmarshal([]byte(`"11c[:2];10s[:2]"`), &past))
	_, err = New("sqlite", 1, NewCache(testCacheBytes)).Resolve(ctx, testFlow, newState(), Refs{"log": past}, nil, anchors.load)
	assert.Error(err)
}

// TestLinker_MintFoldList pins how a folded field is stored past the bar: the input's elements where they
// already are, then the step's contribution in its changes - never a copy of the value.
func TestLinker_MintFoldList(t *testing.T) {
	t.Parallel()
	const step = 42

	msgs := func(n int) []any {
		out := make([]any, n)
		for i := range out {
			out[i] = map[string]any{"n": i, "text": blob(300)}
		}
		return out
	}
	mint := func(t *testing.T, merged workflow.State, changes workflow.Changes, inherited Refs, folds map[string]Fold) (workflow.State, Refs) {
		t.Helper()
		assert := testarossa.For(t)
		stateJSON, refsJSON, err := New("sqlite", 1, NewCache(testCacheBytes)).Mint(merged, changes, inherited, step, Linear, nil, nil, folds)
		assert.NoError(err)
		var stored workflow.State
		assert.NoError(stored.UnmarshalJSON(stateJSON))
		return stored, mustParse(refsJSON)
	}
	contributed := func() workflow.Changes {
		c := workflow.NewChanges()
		c.Contributions().SetJSON("log", json.RawMessage(`[]`))
		return c
	}
	spelled := func(t *testing.T, r Ref) string {
		t.Helper()
		data, _ := json.Marshal(r)
		return string(data)
	}

	t.Run("base_inline_here", func(t *testing.T) {
		assert := testarossa.For(t)
		stored, refs := mint(t, mustState(map[string]any{"log": msgs(5)}), contributed(), nil, map[string]Fold{"log": {Base: 3, Parts: []Part{{Step: step, Added: 2}}}})
		assert.Equal(`"42s[:3];42c[:2]"`, spelled(t, refs["log"]))
		assert.False(stored.Has("log"), "the folded value is not copied")
	})

	t.Run("base_by_ref", func(t *testing.T) {
		assert := testarossa.For(t)
		_, refs := mint(t, mustState(map[string]any{"log": msgs(5)}), contributed(), Refs{"log": {Anchor: 7}}, map[string]Fold{"log": {Base: 3, Parts: []Part{{Step: step, Added: 2}}}})
		assert.Equal(`"7[:3];42c[:2]"`, spelled(t, refs["log"]), "the base is read where the input's ref points, by the same lookup")
	})

	t.Run("base_is_a_list", func(t *testing.T) {
		assert := testarossa.For(t)
		var base Ref
		assert.NoError(json.Unmarshal([]byte(`"7c[:2];8c"`), &base))
		_, refs := mint(t, mustState(map[string]any{"log": msgs(4)}), contributed(), Refs{"log": base}, map[string]Fold{"log": {Base: 3, Parts: []Part{{Step: step, Single: true}}}})
		assert.Equal(`"7c[:2];8c;42c"`, spelled(t, refs["log"]), "the input's entries, then the step's own")
	})

	t.Run("overwrite", func(t *testing.T) {
		assert := testarossa.For(t)
		_, refs := mint(t, mustState(map[string]any{"log": msgs(4)}), contributed(), Refs{"log": {Anchor: 7}}, map[string]Fold{"log": {Base: 2, Parts: []Part{{Step: step, Overwrite: true, Added: 4}}}})
		assert.Equal(`"42c[:4];"`, spelled(t, refs["log"]), "a list of one entry is marked as a list")
	})

	t.Run("parts_from_several_steps", func(t *testing.T) {
		assert := testarossa.For(t)
		// A fan-in: the spawn's own contribution, then each branch's, in fold order.
		_, refs := mint(t, mustState(map[string]any{"log": msgs(6)}), contributed(), Refs{"log": {Anchor: 7}}, map[string]Fold{"log": {Base: 2, Parts: []Part{
			{Step: step, Added: 1}, {Step: 50, Single: true}, {Step: 51, Added: 2},
		}}})
		assert.Equal(`"7[:2];42c[:1];50c;51c[:2]"`, spelled(t, refs["log"]))
	})

	t.Run("overwrite_drops_what_came_before", func(t *testing.T) {
		assert := testarossa.For(t)
		_, refs := mint(t, mustState(map[string]any{"log": msgs(4)}), contributed(), Refs{"log": {Anchor: 7}}, map[string]Fold{"log": {Base: 4, Parts: []Part{
			{Step: 50, Added: 1}, {Step: step, Overwrite: true, Added: 3}, {Step: 51, Single: true},
		}}})
		assert.Equal(`"42c[:3];51c"`, spelled(t, refs["log"]))
	})

	t.Run("small_stays_inline", func(t *testing.T) {
		assert := testarossa.For(t)
		stored, refs := mint(t, mustState(map[string]any{"log": []any{"a", "b"}}), contributed(), nil, map[string]Fold{"log": {Base: 1, Parts: []Part{{Step: step, Added: 1}}}})
		assert.NotContains(refs, "log")
		assert.True(stored.Has("log"))
	})

	t.Run("count_mismatch_stays_inline", func(t *testing.T) {
		assert := testarossa.For(t)
		stored, refs := mint(t, mustState(map[string]any{"log": msgs(5)}), contributed(), nil, map[string]Fold{"log": {Base: 3, Parts: []Part{{Step: step, Added: 5}}}})
		assert.NotContains(refs, "log", "a list that does not account for every element is never written")
		assert.True(stored.Has("log"))
	})

	t.Run("carried_list_is_unchanged", func(t *testing.T) {
		assert := testarossa.For(t)
		var base Ref
		assert.NoError(json.Unmarshal([]byte(`"7c[:2];8s[:2]"`), &base))
		_, refs := mint(t, mustState(map[string]any{"other": 1}), workflow.NewChanges(), Refs{"log": base}, nil)
		assert.Equal(`"7c[:2];8s[:2]"`, spelled(t, refs["log"]), "a step that did not touch the field carries its list as it is")
	})
}

// TestLinker_MintItemThroughList pins a forEach over an array stored as a list: each element points at the row
// the entry holding it names, never at the list (one hop), and stays inline where the ref cannot say where it
// is.
func TestLinker_MintItemThroughList(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	elements := make([]any, 6)
	for i := range elements {
		elements[i] = map[string]any{"n": i, "text": blob(200)}
	}
	mint := func(list string, index int) (workflow.State, Refs) {
		var src Ref
		assert.NoError(json.Unmarshal([]byte(list), &src))
		merged := mustState(map[string]any{"items": elements, "item": elements[index]})
		stateJSON, refsJSON, err := New("sqlite", 1, NewCache(testCacheBytes)).Mint(merged, workflow.NewChanges(), Refs{"items": src}, 42, len(elements), nil, &Item{Key: "item", Source: "items", Index: index}, nil)
		assert.NoError(err)
		var stored workflow.State
		assert.NoError(stored.UnmarshalJSON(stateJSON))
		return stored, mustParse(refsJSON)
	}

	_, refs := mint(`"7c[:2];8c[1:4];9c"`, 3)
	assert.Equal(Ref{Anchor: 8, Col: ColChanges, Field: "items", Path: []int{2}}, refs["item"])
	_, refs = mint(`"7c[:2];8c[1:4];9c"`, 5)
	assert.Equal(Ref{Anchor: 9, Col: ColChanges, Field: "items"}, refs["item"], "a one-element entry's value is the element")

	stored, refs := mint(`"7c[:];8c"`, 4)
	assert.NotContains(refs, "item", "past an open range the index cannot be placed")
	assert.True(stored.Has("item"))
}

// TestLinker_SeedList pins that the minting replica caches a step's contribution under the key a list's entry
// reads it by, so the successor's resolve reads only the rows the minting step did not write.
func TestLinker_SeedList(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	linker := New("sqlite", 1, NewCache(testCacheBytes))
	changes := workflow.NewChanges()
	changes.Contributions().SetJSON("log", json.RawMessage(`["c","d"]`))
	merged := mustState(map[string]any{"log": []string{"a", "b", "c", "d"}})
	linker.Seed(testFlow, 42, merged, changes, []byte(`{"log":"7[:2];42c[:2]"}`))

	anchors := &fakeAnchors{rows: map[int]Anchor{7: {Changes: cols(map[string]any{"log": []string{"a", "b"}})}}}
	var list Ref
	assert.NoError(json.Unmarshal([]byte(`"7[:2];42c[:2]"`), &list))
	state := newState()
	_, err := linker.Resolve(ctx, testFlow, state, Refs{"log": list}, nil, anchors.load)
	assert.NoError(err)
	assert.Equal([]any{"a", "b", "c", "d"}, stateVal(state, "log"))
	assert.Equal([][]int{{7}}, anchors.calls, "the seeded contribution is not read")

	// An addition is seeded the same way: it is what the step's changes hold of the field.
	linker = New("sqlite", 1, NewCache(testCacheBytes))
	added := workflow.NewChanges()
	added.Additions().SetJSON("log", json.RawMessage(`["c","d"]`))
	linker.Seed(testFlow, 42, merged, added, []byte(`{"log":"7[:2];42c[:2]"}`))
	anchors.calls = nil
	state = newState()
	_, err = linker.Resolve(ctx, testFlow, state, Refs{"log": list}, nil, anchors.load)
	assert.NoError(err)
	assert.Equal([]any{"a", "b", "c", "d"}, stateVal(state, "log"))
	assert.Equal([][]int{{7}}, anchors.calls, "the seeded addition is not read")

	// A list that starts with the value the step was handed in its own state - as it does once that value was
	// stored inline - has that entry seeded too, from the folded value's first elements.
	linker = New("sqlite", 1, NewCache(testCacheBytes))
	linker.Seed(testFlow, 42, merged, changes, []byte(`{"log":"42s[:2];42c[:2]"}`))
	var based Ref
	assert.NoError(json.Unmarshal([]byte(`"42s[:2];42c[:2]"`), &based))
	anchors.calls = nil
	state = newState()
	_, err = linker.Resolve(ctx, testFlow, state, Refs{"log": based}, nil, anchors.load)
	assert.NoError(err)
	assert.Equal([]any{"a", "b", "c", "d"}, stateVal(state, "log"))
	assert.Len(anchors.calls, 0, "neither the step's own input nor its contribution is read")
}

// TestLinker_MintInlinesPastTheCap pins the bound on the rows a load reads: once a state's lists together name
// more than listAnchorCap distinct steps, a mint with one successor stores every list inline, and once its other refs
// name more than fieldAnchorCap, every one of those. The two kinds are counted apart, a step is counted once however many entries name it, and
// a mint with several successors, or none, keeps its refs.
func TestLinker_MintInlinesPastTheCap(t *testing.T) {
	t.Parallel()
	const step = 100_000

	// history is n messages and a list naming steps first..first+n-1, one message each.
	history := func(first, n int) ([]any, Ref) {
		msgs := make([]any, n)
		list := Ref{List: make([]Ref, n)}
		for i := range n {
			msgs[i] = map[string]any{"n": i, "text": blob(20)}
			list.List[i] = Ref{Anchor: first + i, Col: ColChanges}
		}
		return msgs, list
	}
	// appendOne is the fold of one element added by this step onto n.
	appendOne := func(n int) Fold { return Fold{Base: n, Parts: []Part{{Step: step, Single: true}}} }
	mint := func(t *testing.T, merged workflow.State, inherited Refs, successors int, folds map[string]Fold) (workflow.State, Refs) {
		t.Helper()
		assert := testarossa.For(t)
		changes := workflow.NewChanges()
		for k := range folds {
			changes.Contributions().SetJSON(k, json.RawMessage(`{"n":-1}`))
		}
		stateJSON, refsJSON, err := New("sqlite", 1, NewCache(testCacheBytes)).Mint(merged, changes, inherited, step, successors, nil, nil, folds)
		assert.NoError(err)
		var stored workflow.State
		assert.NoError(stored.UnmarshalJSON(stateJSON))
		return stored, mustParse(refsJSON)
	}
	// grown is the state holding each list's messages and one more.
	grown := func(fields map[string][]any) workflow.State {
		m := map[string]any{}
		for k, msgs := range fields {
			m[k] = append(slices.Clone(msgs), map[string]any{"n": -1})
		}
		return mustState(m)
	}

	t.Run("at_the_cap", func(t *testing.T) {
		assert := testarossa.For(t)
		msgs, list := history(1, listAnchorCap-1)
		stored, refs := mint(t, grown(map[string][]any{"log": msgs}), Refs{"log": list}, Linear, map[string]Fold{"log": appendOne(len(msgs))})
		assert.Len(refs["log"].List, listAnchorCap, "the step's own entry makes listAnchorCap steps, which stays a list")
		assert.False(stored.Has("log"))
	})

	t.Run("past_the_cap", func(t *testing.T) {
		assert := testarossa.For(t)
		msgs, list := history(1, listAnchorCap)
		merged := grown(map[string][]any{"log": msgs})
		stored, refs := mint(t, merged, Refs{"log": list}, Linear, map[string]Fold{"log": appendOne(len(msgs))})
		assert.NotContains(refs, "log")
		assert.Equal(string(merged.GetJSON("log")), string(stored.GetJSON("log")), "the whole value, in order, in the successor's state")
	})

	t.Run("lists_share_the_cap", func(t *testing.T) {
		assert := testarossa.For(t)
		a, aList := history(1, listAnchorCap/2)
		b, bList := history(1+listAnchorCap/2, listAnchorCap/2)
		stored, refs := mint(t, grown(map[string][]any{"a": a, "b": b}), Refs{"a": aList, "b": bList}, Linear, map[string]Fold{"a": appendOne(len(a)), "b": appendOne(len(b))})
		assert.NotContains(refs, "a", "neither list is long, but together they name too many steps")
		assert.NotContains(refs, "b")
		assert.True(stored.Has("a") && stored.Has("b"))
	})

	t.Run("a_step_counts_once", func(t *testing.T) {
		assert := testarossa.For(t)
		a, aList := history(1, listAnchorCap-1)
		b, bList := history(1, listAnchorCap-1)
		_, refs := mint(t, grown(map[string][]any{"a": a, "b": b}), Refs{"a": aList, "b": bList}, Linear, map[string]Fold{"a": appendOne(len(a)), "b": appendOne(len(b))})
		assert.Contains(refs, "a", "two lists naming the same steps name them once")
		assert.Contains(refs, "b")
	})

	t.Run("fields_do_not_count_toward_the_lists", func(t *testing.T) {
		assert := testarossa.For(t)
		msgs, list := history(1, listAnchorCap-1)
		fields := map[string]any{"log": append(slices.Clone(msgs), map[string]any{"n": -1})}
		inherited := Refs{"log": list}
		for i := range fieldAnchorCap {
			name := fmt.Sprintf("f%d", i)
			fields[name] = blob(threshold)
			inherited[name] = Ref{Anchor: 10_000 + i}
		}
		_, refs := mint(t, mustState(fields), inherited, Linear, map[string]Fold{"log": appendOne(len(msgs))})
		assert.Contains(refs, "log", "each kind at its own cap, though together past either")
		assert.Len(refs, fieldAnchorCap+1)
	})

	t.Run("fields_past_the_cap", func(t *testing.T) {
		assert := testarossa.For(t)
		msgs, list := history(1, 40)
		fields := map[string]any{"log": append(slices.Clone(msgs), map[string]any{"n": -1}), "doc": blob(10 * threshold)}
		inherited := Refs{"log": list}
		for i := range fieldAnchorCap {
			name := fmt.Sprintf("f%d", i)
			fields[name] = blob(threshold)
			inherited[name] = Ref{Anchor: 10_000 + i}
		}
		inherited["doc"] = Ref{Anchor: 7}
		merged := mustState(fields)
		stored, refs := mint(t, merged, inherited, Linear, map[string]Fold{"log": appendOne(len(msgs))})
		assert.Equal(Refs{"log": refs["log"]}, refs, "every field goes inline, the list - under its own cap - stays")
		assert.Equal(string(merged.GetJSON("doc")), string(stored.GetJSON("doc")))

		// The next mint names the one row now holding them all.
		_, nextRefsJSON, err := New("sqlite", 1, NewCache(testCacheBytes)).Mint(stored, workflow.NewChanges(), nil, step+1, Linear, nil, nil, nil)
		assert.NoError(err)
		steps := map[int]bool{}
		for _, r := range mustParse(nextRefsJSON) {
			steps[r.Anchor] = true
		}
		assert.Equal(map[int]bool{step + 1: true}, steps)
	})

	t.Run("a_fan_out_keeps_its_refs", func(t *testing.T) {
		assert := testarossa.For(t)
		msgs, list := history(1, listAnchorCap)
		_, refs := mint(t, grown(map[string][]any{"log": msgs}), Refs{"log": list}, 3, map[string]Fold{"log": appendOne(len(msgs))})
		assert.Len(refs["log"].List, listAnchorCap+1, "every successor names the same steps; inlining would write a copy for each")
	})

	t.Run("no_successor_keeps_its_refs", func(t *testing.T) {
		assert := testarossa.For(t)
		msgs, list := history(1, listAnchorCap)
		_, refs := mint(t, grown(map[string][]any{"log": msgs}), Refs{"log": list}, 0, map[string]Fold{"log": appendOne(len(msgs))})
		assert.Contains(refs, "log", "a state no step will hold is not inlined")
	})

	t.Run("a_list_merged_lacks_keeps_its_ref", func(t *testing.T) {
		assert := testarossa.For(t)
		_, carried := history(1, listAnchorCap)
		msgs, list := history(1+listAnchorCap, 40)
		stored, refs := mint(t, grown(map[string][]any{"log": msgs}), Refs{"log": list, "old": carried}, Linear, map[string]Fold{"log": appendOne(len(msgs))})
		assert.Equal(carried, refs["old"], "a carried list a fan-in did not resolve has no value here to inline")
		assert.NotContains(refs, "log")
		assert.True(stored.Has("log"))
	})
}

// TestLinker_AppendLoopStaysUnderTheCap runs an agent loop through Mint and Resolve, each step resolving from a
// cold cache as a miss does: at every step the history is whole and in order, the load names at most listAnchorCap
// steps, and the rows its value is stored inline in do not pile up as steps of their own.
func TestLinker_AppendLoopStaysUnderTheCap(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	const steps = 2*listAnchorCap + 50
	type msg struct {
		N    int    `json:"n"`
		Text string `json:"text"`
	}
	reducers := map[string]workflow.Reducer{"log": workflow.ReducerAppend}
	anchors := &fakeAnchors{rows: map[int]Anchor{}}
	stateJSON, refs := []byte(`{}`), Refs(nil)
	inlined := 0
	for step := 1; step <= steps; step++ {
		input, err := workflow.NewState(stateJSON)
		assert.Must(assert.NoError(err))
		anchors.calls = nil
		_, err = New("sqlite", 1, NewCache(testCacheBytes)).Resolve(ctx, testFlow, input, refs, nil, anchors.load)
		assert.Must(assert.NoError(err))
		for _, ids := range anchors.calls {
			assert.True(len(ids) <= listAnchorCap, "step %d reads %d steps", step, len(ids))
		}
		var history []msg
		_, err = input.Get("log", &history)
		assert.NoError(err)
		assert.Must(assert.Len(history, step-1))
		for i, m := range history {
			assert.Must(assert.Equal(i, m.N, "step %d", step))
		}

		changes := workflow.NewChanges()
		assert.NoError(changes.Set("log", []msg{{N: step - 1, Text: blob(100)}}, reducers))
		merged := input.Clone()
		assert.Must(assert.NoError(merged.Apply(changes, reducers)))
		folds := map[string]Fold{"log": {Base: step - 1, Parts: []Part{{Step: step, Added: 1}}}}
		nextState, nextRefsJSON, err := New("sqlite", 1, NewCache(testCacheBytes)).Mint(merged, changes, refs, step, Linear, nil, nil, folds)
		assert.Must(assert.NoError(err))

		changesJSON, err := json.Marshal(changes)
		assert.NoError(err)
		row := Anchor{Refs: refs}
		assert.NoError(json.Unmarshal(stateJSON, &row.State))
		assert.NoError(json.Unmarshal(changesJSON, &row.Changes))
		anchors.rows[step] = row

		nextRefs := mustParse(nextRefsJSON)
		named := map[int]bool{}
		for _, e := range nextRefs["log"].List {
			named[e.Anchor] = true
		}
		assert.True(len(named) <= listAnchorCap, "step %d's successor names %d steps", step, len(named))
		if refs["log"].List != nil && nextRefs["log"].List == nil {
			inlined++
		}
		stateJSON, refs = nextState, nextRefs
	}
	assert.Equal(2, inlined, "the value is stored inline once per listAnchorCap steps")

	final, err := workflow.NewState(stateJSON)
	assert.Must(assert.NoError(err))
	_, err = New("sqlite", 1, NewCache(testCacheBytes)).Resolve(ctx, testFlow, final, refs, nil, anchors.load)
	assert.NoError(err)
	var history []msg
	_, err = final.Get("log", &history)
	assert.NoError(err)
	assert.Len(history, steps)
}

// TestRef_Remap pins Fork's remap of a ref through its clone id map: every anchor a ref names, a list's entries
// included, maps, and an anchor outside the map is reported.
func TestRef_Remap(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	ids := map[int]int{7: 107, 8: 108}
	m := func(a int) (int, bool) { to, ok := ids[a]; return to, ok }
	var list Ref
	assert.NoError(json.Unmarshal([]byte(`"7c[:2];8c"`), &list))
	got, _, ok := list.Remap(m)
	assert.True(ok)
	data, _ := json.Marshal(got)
	assert.Equal(`"107c[:2];108c"`, string(data))
	got, _, ok = Ref{Anchor: 8, Field: "pages", Path: []int{2}}.Remap(m)
	assert.True(ok)
	assert.Equal(Ref{Anchor: 108, Field: "pages", Path: []int{2}}, got)
	assert.NoError(json.Unmarshal([]byte(`"7c[:2];9c"`), &list))
	_, missing, ok := list.Remap(m)
	assert.False(ok)
	assert.Equal(9, missing)
}

// TestInlineExcessAnchors_SkipsLists pins that a list neither counts toward maxAnchors nor is inlined: it names
// an anchor per contributing step by design, and its literal is not in hand to inline anyway.
func TestInlineExcessAnchors_SkipsLists(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	refs := Refs{"log": {List: []Ref{{Anchor: 1, Col: ColChanges}, {Anchor: 2, Col: ColChanges}, {Anchor: 3, Col: ColChanges}, {Anchor: 4, Col: ColChanges}, {Anchor: 5, Col: ColChanges}}}}
	fields := map[string]any{}
	for i := range maxAnchors {
		name := string(rune('a' + i))
		refs[name] = Ref{Anchor: 100 + i}
		fields[name] = blob(10)
	}
	raw := map[string]json.RawMessage{}
	inlineExcessAnchors(raw, refs, mustState(fields), threshold)
	assert.Equal(maxAnchors+1, len(refs), "at maxAnchors plain anchors nothing is inlined, whatever the list names")
	assert.Contains(refs, "log")
}

// TestLinker_ResolveReadsAnAddition pins the addition suffix in an anchor's changes: a list entry reading the
// changes column ranges over the elements the step gained, stored under "field+", while a whole-field ref to such a
// row is an error - its state holds the step's input, a value the step went on to extend.
func TestLinker_ResolveReadsAnAddition(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	anchors := &fakeAnchors{rows: map[int]Anchor{
		15: {State: cols(map[string]any{"log": []string{"a"}}), Changes: cols(map[string]any{"log+": []string{"x", "y"}})},
	}}
	var list Ref
	assert.NoError(json.Unmarshal([]byte(`"15s[:1];15c[:2]"`), &list))
	state := newState()
	_, err := New("sqlite", 1, NewCache(testCacheBytes)).Resolve(ctx, testFlow, state, Refs{"log": list}, nil, anchors.load)
	assert.NoError(err)
	assert.Equal([]any{"a", "x", "y"}, stateVal(state, "log"))

	_, err = New("sqlite", 1, NewCache(testCacheBytes)).Resolve(ctx, testFlow, newState(), Refs{"log": {Anchor: 15}}, nil, anchors.load)
	assert.Error(err, "a whole-field ref never resolves to the stale input of a step that extended the field")
}

// TestIsUnresolvable pins which errors follow from the stored data alone: a ref to a step that does not exist, a
// field or element that is not where a ref says, a refs column that cannot be read. A failure of the read itself
// is not one, so a caller that retries keeps retrying it.
func TestIsUnresolvable(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	anchors := &fakeAnchors{rows: map[int]Anchor{7: {Changes: cols(map[string]any{"log": []string{"a"}})}}}
	resolve := func(refs Refs, load Loader) error {
		_, err := New("sqlite", 1, NewCache(testCacheBytes)).Resolve(ctx, testFlow, newState(), refs, nil, load)
		return err
	}
	var past Ref
	assert.NoError(json.Unmarshal([]byte(`"7c[:3];"`), &past))
	for name, err := range map[string]error{
		"missing step":      resolve(Refs{"log": {Anchor: 99}}, anchors.load),
		"missing field":     resolve(Refs{"other": {Anchor: 7}}, anchors.load),
		"range past an end": resolve(Refs{"log": past}, anchors.load),
	} {
		assert.True(IsUnresolvable(err), name)
	}
	_, err := Parse([]byte(`{"x":true}`))
	assert.True(IsUnresolvable(err), "an unreadable refs column")

	failing := func(ctx context.Context, reads []Read) (map[int]Anchor, error) {
		return nil, errors.New("connection reset")
	}
	err = resolve(Refs{"log": {Anchor: 7}}, failing)
	assert.Error(err)
	assert.False(IsUnresolvable(err), "a failed read is not a fact about the stored data")
}

// TestRebase pins how a step with several successors keeps them under the anchor caps: past a kind's cap, the refs of
// that kind the successors still use leave the step's own refs - the caller stores their values in the step's row -
// and a mint from what is kept names that one row for all of them.
func TestRebase(t *testing.T) {
	t.Parallel()
	const step = 100_000

	// history is n messages and a list naming steps first..first+n-1, one message each.
	history := func(first, n int) ([]any, Ref) {
		msgs := make([]any, n)
		list := Ref{List: make([]Ref, n)}
		for i := range n {
			msgs[i] = map[string]any{"n": i, "text": blob(20)}
			list.List[i] = Ref{Anchor: first + i, Col: ColChanges}
		}
		return msgs, list
	}
	minted := func(t *testing.T, refs Refs) []byte {
		t.Helper()
		data, err := json.Marshal(refs)
		testarossa.For(t).NoError(err)
		return data
	}

	t.Run("under_the_caps", func(t *testing.T) {
		assert := testarossa.For(t)
		msgs, list := history(1, listAnchorCap)
		inherited := Refs{"log": list}
		kept, rebased, err := Rebase(mustState(map[string]any{"log": msgs}), inherited, minted(t, inherited))
		assert.NoError(err)
		assert.False(rebased)
		assert.Equal(inherited, kept)
	})

	t.Run("lists_past_the_cap", func(t *testing.T) {
		assert := testarossa.For(t)
		msgs, list := history(1, listAnchorCap)
		_, overwritten := history(1, 3)
		input := mustState(map[string]any{"log": msgs, "old": []any{1, 2, 3}, "doc": blob(threshold)})
		inherited := Refs{"log": list, "old": overwritten, "doc": {Anchor: 7}}
		grown := Ref{List: append(slices.Clone(list.List), Ref{Anchor: step, Col: ColChanges})}
		kept, rebased, err := Rebase(input, inherited, minted(t, Refs{"log": grown, "old": {Anchor: step}, "doc": {Anchor: 7}}))
		assert.NoError(err)
		assert.True(rebased)
		assert.Equal(Refs{"old": overwritten, "doc": {Anchor: 7}}, kept, "the list the successors use leaves; one the step overwrote, and a field under its own cap, stay")

		// Minted again from what is kept, with the list's value in the step's own state, the successors name one step.
		changes := workflow.NewChanges()
		changes.Contributions().SetJSON("log", json.RawMessage(`{"n":-1}`))
		merged := mustState(map[string]any{"log": append(slices.Clone(msgs), map[string]any{"n": -1}), "doc": blob(threshold)})
		_, refsJSON, err := New("sqlite", 1, NewCache(testCacheBytes)).Mint(merged, changes, kept, step, 3, nil, nil, map[string]Fold{"log": {Base: len(msgs), Parts: []Part{{Step: step, Single: true}}}})
		assert.NoError(err)
		refs := mustParse(refsJSON)
		assert.Equal(Ref{List: []Ref{{Anchor: step, Col: ColState, Span: &Span{From: 0, To: len(msgs)}}, {Anchor: step, Col: ColChanges}}}, refs["log"])
	})

	t.Run("fields_past_the_cap", func(t *testing.T) {
		assert := testarossa.For(t)
		fields := map[string]any{"rewritten": blob(threshold)}
		inherited := Refs{"rewritten": {Anchor: 5}}
		mintedRefs := Refs{"rewritten": {Anchor: step}}
		for i := range fieldAnchorCap + 1 {
			name := fmt.Sprintf("f%d", i)
			fields[name] = blob(threshold)
			inherited[name] = Ref{Anchor: 10_000 + i}
			mintedRefs[name] = Ref{Anchor: 10_000 + i}
		}
		inherited["missing"] = Ref{Anchor: 9}
		mintedRefs["missing"] = Ref{Anchor: 9}
		kept, rebased, err := Rebase(mustState(fields), inherited, minted(t, mintedRefs))
		assert.NoError(err)
		assert.True(rebased)
		assert.Equal(Refs{"rewritten": {Anchor: 5}, "missing": {Anchor: 9}}, kept, "a carried field leaves; one the step rewrote, or whose value it does not hold, stays")
	})
}
