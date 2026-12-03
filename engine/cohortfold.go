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
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/microbus-io/dwarf/internal/staterefs"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// emptyListJSON is the lineage_changes of a step whose lineage has written nothing before it, and of every trunk
// step, which tracks nothing.
var emptyListJSON = []byte("[]")

// lineageNames decodes a lineage_changes column: the fields the step's lineage wrote before it. An empty column
// names none; an unreadable one is a permanentError, never read as none, which would drop the branch's writes
// from its fan-in silently.
func lineageNames(data []byte) (map[string]bool, error) {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || bytes.Equal(data, emptyListJSON) || bytes.Equal(data, []byte("null")) {
		return nil, nil
	}
	var names []string
	if err := json.Unmarshal(data, &names); err != nil {
		return nil, errors.Trace(&permanentError{errors.New("unreadable lineage_changes column: %v", err)})
	}
	set := make(map[string]bool, len(names))
	for _, n := range names {
		set[n] = true
	}
	return set, nil
}

// lineageColumn encodes a set of field names as a lineage_changes column, sorted so equal sets store equal bytes.
func lineageColumn(names map[string]bool) []byte {
	if len(names) == 0 {
		return emptyListJSON
	}
	data, _ := json.Marshal(slices.Sorted(maps.Keys(names)))
	return data
}

// continuedLineage is the lineage_changes of a step that continues its predecessor's lineage: the fields the
// lineage wrote before the predecessor, with the fields the predecessor's changes write. A trunk step's lineage is
// 0 and tracks nothing.
func continuedLineage(lineageID int, lineageJSON []byte, changes workflow.Changes) ([]byte, error) {
	if lineageID == 0 {
		return emptyListJSON, nil
	}
	names, err := lineageNames(lineageJSON)
	if err != nil {
		return nil, err
	}
	if names == nil {
		names = map[string]bool{}
	}
	for k := range changes.Names() {
		names[k] = true
	}
	return lineageColumn(names), nil
}

// forEachNames returns the fields a forEach out of spawnTask injects into each of its branches: <as>, <as>Index
// and <as>Count. They are the branches' own, scoped to the cohort, so its fan-in folds none of them and holds what
// the spawn held for each, whatever a branch wrote to it. Scoping by the spawn's task is what keeps an outer
// cohort's names intact through an inner fan-in.
func forEachNames(graph *workflow.Graph, spawnTask string) map[string]bool {
	var names map[string]bool
	for _, tr := range graph.Transitions() {
		if tr.From != spawnTask || tr.ForEach == "" || tr.As == "" {
			continue
		}
		if names == nil {
			names = map[string]bool{}
		}
		names[tr.As], names[tr.As+"Index"], names[tr.As+"Count"] = true, true, true
	}
	return names
}

// exitRow is a branch's last step as its fan-in reads it.
type exitRow struct {
	stepID      int
	status      string
	cancelling  bool
	depth       int
	cohortSize  int
	fanInStepID int
	stateJSON   []byte
	changesJSON []byte
	refsJSON    []byte
	lineageJSON []byte
}

// exitCols is the select list exitRow.scan reads.
const exitCols = "step_id, status, state, changes, state_refs, lineage_changes, step_depth, cancelling, cohort_size, fan_in_step_id"

// scan reads one exit row.
func (r *exitRow) scan(row interface{ Scan(dest ...any) error }) error {
	var cancelling int
	if err := row.Scan(&r.stepID, &r.status, &r.stateJSON, &r.changesJSON, &r.refsJSON, &r.lineageJSON, &r.depth, &cancelling, &r.cohortSize, &r.fanInStepID); err != nil {
		return errors.Trace(err)
	}
	r.cancelling = cancelling != 0
	return nil
}

// payloadBytes is the bytes of the row's payload columns.
func (r *exitRow) payloadBytes() (state, changes int) {
	return len(r.stateJSON), len(r.changesJSON)
}

// branchValue is what one branch hands its fan-in: each field it wrote, as the branch holds it at its end, a field
// it deleted holding a null; and, for a field whose elements can be located (valueEntries), the list entries saying
// where they are.
type branchValue struct {
	values  workflow.State
	entries map[string][]staterefs.Ref
}

// exitView is a branch's last step decoded for its fan-in: its state, refs and changes, and the fields the branch
// wrote - its lineage_changes with the fields its changes write - minus the cohort's forEach names.
type exitView struct {
	stepID  int
	state   workflow.State
	refs    staterefs.Refs
	changes workflow.Changes
	written map[string]bool
}

// viewOf decodes the branch ending at r, leaving out excluded.
func viewOf(r *exitRow, excluded map[string]bool) (*exitView, error) {
	changes, err := changesOf(r.changesJSON)
	if err != nil {
		return nil, errors.Trace(err)
	}
	written, err := lineageNames(r.lineageJSON)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if written == nil {
		written = map[string]bool{}
	}
	for k := range changes.Names() {
		written[k] = true
	}
	for k := range excluded {
		delete(written, k)
	}
	state, err := workflow.NewState(r.stateJSON)
	if err != nil {
		return nil, errors.Trace(&permanentError{err})
	}
	refs, err := staterefs.Parse(r.refsJSON)
	if err != nil {
		return nil, errors.Trace(&permanentError{err})
	}
	return &exitView{stepID: r.stepID, state: state, refs: refs, changes: changes, written: written}, nil
}

// carried reports whether the view's value for field k is carried by a ref its state does not hold yet: the
// branch wrote k on an earlier step, and the last step's changes do not write it.
func (v *exitView) carried(k string) bool {
	_, isRef := v.refs[k]
	return isRef && v.changes.Writes().GetJSON(k) == nil && !v.state.Has(k)
}

// resolveExitRefs materializes, in one resolve, the fields of views the fold reads that a view's state carries by a
// ref: every such field a reducer combines, and a field with no reducer only in the last view that wrote it, whose
// write is the one that stands. A cohort of N branches so costs one anchor read on a cache miss, not one per branch,
// inside the transaction that holds the spawn's row. Each view's refs are renamed apart (its index, then the field),
// and every renamed ref keeps the field's name at its anchor, so the resolve cache is shared with a plain resolve.
func (e *Engine) resolveExitRefs(ctx context.Context, db sequel.Executor, shardNum int, flowToken string, views []*exitView, reducers map[string]workflow.Reducer, workflowURL string) error {
	last := map[string]int{}
	for i, v := range views {
		for k := range v.written {
			last[k] = i
		}
	}
	refs := staterefs.Refs{}
	for i, v := range views {
		for k := range v.written {
			if !v.carried(k) || (!reducers[k].Combines() && last[k] != i) {
				continue
			}
			refs[strconv.Itoa(i)+"/"+k] = renamedRef(v.refs[k], k)
		}
	}
	if len(refs) == 0 {
		return nil
	}
	combined, _ := workflow.NewState()
	if _, err := e.resolveStateRefs(ctx, db, shardNum, flowToken, combined, refs, nil, workflowURL); err != nil {
		return errors.Trace(err)
	}
	for key := range refs {
		i, k, _ := strings.Cut(key, "/")
		n, _ := strconv.Atoi(i)
		if value := combined.GetJSON(key); value != nil {
			views[n].state.SetJSON(k, value)
		}
	}
	return nil
}

// renamedRef is ref stored under another key, still naming field at its anchor: an entry that takes its field's name
// from the key it is stored under is given it explicitly.
func renamedRef(ref staterefs.Ref, field string) staterefs.Ref {
	if ref.List != nil {
		list := make([]staterefs.Ref, len(ref.List))
		for i, e := range ref.List {
			if e.Field == "" {
				e.Field = field
			}
			list[i] = e
		}
		ref.List = list
		return ref
	}
	if ref.Field == "" {
		ref.Field = field
	}
	return ref
}

// branchValueFrom is the value the branch ending at v hands its fan-in, once resolveExitRefs ran: each field it wrote
// as v's changes applied to its state leave it, a deleted one a null. A field still carried by an unresolved ref is
// one a later branch's write replaces, and stands as a null in its place.
func branchValueFrom(v *exitView) (branchValue, error) {
	bv := branchValue{entries: map[string][]staterefs.Ref{}}
	bv.values, _ = workflow.NewState()
	for k := range v.written {
		if v.carried(k) {
			bv.values.SetJSON(k, json.RawMessage("null"))
			continue
		}
		value, err := valueOf(k, v.state, v.changes)
		if err != nil {
			return branchValue{}, errors.Trace(&permanentError{err})
		}
		bv.values.SetJSON(k, value)
		if entries, ok := valueEntries(v.stepID, k, v.state, v.refs, v.changes); ok {
			bv.entries[k] = entries
		}
	}
	return bv, nil
}

// valueOf is field k as changes applied to state leave it, or a null where they leave it absent: a field a
// branch wrote and then deleted.
func valueOf(k string, state workflow.State, changes workflow.Changes) (json.RawMessage, error) {
	if v := changes.Writes().GetJSON(k); v != nil {
		return v, nil
	}
	if changes.Additions().Has(k) {
		one := workflow.NewChanges()
		one.Additions().SetJSON(k, changes.Additions().GetJSON(k))
		held, _ := workflow.NewState()
		if v := state.GetJSON(k); v != nil {
			held.SetJSON(k, v)
		}
		if err := held.Apply(one); err != nil {
			return nil, errors.Trace(err)
		}
		return held.GetJSON(k), nil
	}
	if v := state.GetJSON(k); v != nil {
		return v, nil
	}
	return json.RawMessage("null"), nil
}

// valueEntries says where the elements of a step's value for field k already are, as list entries - the value
// its changes write, else what its state holds (inline, or where its ref points) followed by any addition in its
// changes. A value that is not a list is one entry. state must hold k resolved, for counting. ok is false when the
// location cannot be said - a ref to a range of a field - and the value is then stored inline. Every entry names
// the row holding literal bytes, so a list built from them stays one hop.
func valueEntries(stepID int, k string, state workflow.State, refs staterefs.Refs, changes workflow.Changes) ([]staterefs.Ref, bool) {
	if v := changes.Writes().GetJSON(k); v != nil {
		return literalEntries(stepID, staterefs.ColChanges, v), true
	}
	var entries []staterefs.Ref
	if ref, isRef := refs[k]; isRef {
		switch {
		case ref.List != nil:
			entries = slices.Clone(ref.List)
		case ref.Span == nil:
			v := bytes.TrimSpace(state.GetJSON(k))
			if n, isArray := arrayLen(v); isArray && len(v) > 0 && v[0] == '[' {
				if n > 0 {
					e := ref
					e.Path = slices.Clone(ref.Path)
					e.Span = &staterefs.Span{From: 0, To: n}
					entries = []staterefs.Ref{e}
				}
			} else {
				entries = []staterefs.Ref{ref}
			}
		default:
			return nil, false
		}
	} else if v := state.GetJSON(k); v != nil {
		entries = literalEntries(stepID, staterefs.ColState, v)
	}
	if add := changes.Additions().GetJSON(k); add != nil {
		if n, _ := arrayLen(add); n > 0 {
			entries = append(entries, staterefs.Ref{Anchor: stepID, Col: staterefs.ColChanges, Span: &staterefs.Span{From: 0, To: n}})
		}
	}
	return entries, true
}

// literalEntries locates a value held literally in a step's column: a list as the range of its elements, anything
// else as one element, and a null or an empty list as none.
func literalEntries(stepID int, col byte, value json.RawMessage) []staterefs.Ref {
	v := bytes.TrimSpace(value)
	if len(v) == 0 || bytes.Equal(v, []byte("null")) {
		return nil
	}
	if v[0] == '[' {
		if n, ok := arrayLen(v); ok {
			if n == 0 {
				return nil
			}
			return []staterefs.Ref{{Anchor: stepID, Col: col, Span: &staterefs.Span{From: 0, To: n}}}
		}
	}
	return []staterefs.Ref{{Anchor: stepID, Col: col}}
}

// foldBranches folds what a cohort's branches hand their fan-in onto base - the spawn's changes applied to its
// state - in fan-out order, mutating base. A field a reducer combines enters the fold only if some branch hands it a
// value, not a null: it is then folded from nothing, the spawn's value first where own says it counts, then each
// branch's value. A field no branch handed a value keeps what base holds. A field with no reducer, or replace,
// takes the last value a branch wrote, a delete included. It returns the fold's write set - the fields that entered
// the fold and the fields with no reducer some branch wrote - and the fields that entered the fold.
//
// The spawn's value goes in as the first contribution, not as the base, so a scalar a write left in a combined
// field folds as the one element it is under append. Only once a branch contributes: an untouched field is left as
// it is, never normalized. On a reducer error base is partly folded and must be discarded.
func foldBranches(base workflow.State, own func(k string) bool, branches []branchValue, reducers map[string]workflow.Reducer) (written, entering map[string]bool, err error) {
	written, entering = map[string]bool{}, map[string]bool{}
	for _, b := range branches {
		for k := range b.values.Names() {
			if !reducers[k].Combines() {
				written[k] = true
			} else if b.values.Has(k) {
				entering[k], written[k] = true, true
			}
		}
	}
	if len(written) == 0 {
		return written, entering, nil
	}
	first := workflow.NewChanges()
	for k := range entering {
		if own(k) && base.Has(k) {
			first.Writes().SetJSON(k, base.GetJSON(k))
		}
		base.Del(k)
	}
	contributions := make([]workflow.Changes, 0, len(branches)+1)
	contributions = append(contributions, first)
	for _, b := range branches {
		contributions = append(contributions, workflow.ChangesOf(b.values))
	}
	// One fold for the whole cohort: a combining reducer decodes its accumulator once and re-encodes it once,
	// where a fold per branch would re-encode a value growing with every branch.
	if err := base.ApplyAll(contributions, reducers); err != nil {
		return nil, nil, errors.Trace(err)
	}
	return written, entering, nil
}

// cohortListFolds describes, for each field a fan-in may store as a list, where its elements already are: a field
// the fold combined under append - the spawn's value first where own says it counts, then each branch's value - a
// field with no reducer whose last write a branch made is a list, and a field the spawn extended by an addition that
// no branch wrote. A field whose elements cannot all be located is left out, and stays inline. Mint checks every list
// against the folded value's element count and stores the value inline on a mismatch.
func cohortListFolds(spawnID int, spawnState workflow.State, spawnRefs staterefs.Refs, spawnChanges workflow.Changes, own func(k string) bool, branches []branchValue, written, entering map[string]bool, reducers map[string]workflow.Reducer) map[string]staterefs.Fold {
	folds := map[string]staterefs.Fold{}
	for k := range written {
		switch {
		case entering[k] && reducers[k] == workflow.ReducerAppend:
			var parts []staterefs.Part
			ok := true
			if own(k) && spawnHolds(k, spawnState, spawnChanges) {
				var e []staterefs.Ref
				if e, ok = valueEntries(spawnID, k, spawnState, spawnRefs, spawnChanges); ok {
					parts = append(parts, staterefs.Part{Entries: e})
				}
			}
			for _, b := range branches {
				if !ok {
					break
				}
				if !b.values.Has(k) {
					continue
				}
				var e []staterefs.Ref
				if e, ok = b.entries[k]; ok {
					parts = append(parts, staterefs.Part{Entries: e})
				}
			}
			if ok && len(parts) > 0 {
				folds[k] = staterefs.Fold{Parts: parts}
			}
		case !reducers[k].Combines():
			for i := len(branches) - 1; i >= 0; i-- {
				b := branches[i]
				if v := bytes.TrimSpace(b.values.GetJSON(k)); v != nil {
					if e, ok := b.entries[k]; ok && len(v) > 0 && v[0] == '[' && len(e) > 0 {
						folds[k] = staterefs.Fold{Parts: []staterefs.Part{{Entries: e}}}
					}
					break
				}
			}
		}
	}
	for k := range spawnChanges.Additions().Names() {
		if written[k] {
			continue
		}
		if e, ok := valueEntries(spawnID, k, spawnState, spawnRefs, spawnChanges); ok && len(e) > 0 {
			folds[k] = staterefs.Fold{Parts: []staterefs.Part{{Entries: e}}}
		}
	}
	if len(folds) == 0 {
		return nil
	}
	return folds
}

// spawnHolds reports whether the spawn's value for field k - its changes applied to its state - holds a value.
func spawnHolds(k string, spawnState workflow.State, spawnChanges workflow.Changes) bool {
	if v := spawnChanges.Writes().GetJSON(k); v != nil {
		return !bytes.Equal(bytes.TrimSpace(v), []byte("null"))
	}
	return spawnState.Has(k) || spawnChanges.Additions().Has(k)
}

// spawnOwns returns the test of whether a fan-in folds its spawn's value for a field: always on the trunk, and inside
// a branch only for a field the branch itself wrote - one its lineage wrote before the spawn, or the spawn's changes
// write. A value the branch inherited is not its own: folded in, the fan-in would carry it out to the outer fan-in,
// which counts it again.
func spawnOwns(spawnLineageID int, spawnLineage map[string]bool, spawnChanges workflow.Changes) func(k string) bool {
	if spawnLineageID == 0 {
		return func(string) bool { return true }
	}
	return func(k string) bool {
		return spawnLineage[k] || spawnChanges.Mentions(k)
	}
}

// fanInLineage is the lineage_changes of a fan-in step: on the trunk nothing; inside a branch the fields the
// branch wrote before the spawn, those the spawn's changes write, and the fold's write set.
func fanInLineage(spawnLineageID int, spawnLineage map[string]bool, spawnChanges workflow.Changes, written map[string]bool) []byte {
	if spawnLineageID == 0 {
		return emptyListJSON
	}
	names := maps.Clone(spawnLineage)
	if names == nil {
		names = map[string]bool{}
	}
	for k := range spawnChanges.Names() {
		names[k] = true
	}
	for k := range written {
		names[k] = true
	}
	return lineageColumn(names)
}
