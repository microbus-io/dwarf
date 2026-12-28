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
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
	"slices"

	"github.com/microbus-io/dwarf/internal/staterefs"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
)

// changesOf decodes a changes column. An empty or null column is no changes; an unreadable one is an error, never
// read as no changes, which would drop the step's writes silently from everything folded from it. The error is a
// permanentError: the stored bytes will not decode on a retry either.
func changesOf(data []byte) (workflow.Changes, error) {
	var c workflow.Changes
	if err := c.UnmarshalJSON(data); err != nil {
		return workflow.NewChanges(), errors.Trace(&permanentError{errors.New("unreadable changes column: %v", err)})
	}
	return c, nil
}

// checkChanges checks what a task wrote, which is untrusted. Every field written must have a valid name
// (workflow.IsValidFieldName), which a remote host can break although the carrier panics on it - a name ending
// with the addition suffix among them. And an addition - which only the engine records, and which a re-run hands
// back to the task with its earlier runs' changes - must be a list of elements.
func checkChanges(changes workflow.Changes) error {
	for k := range changes.Names() {
		if !workflow.IsValidFieldName(k) {
			return errors.New("invalid state field name %q", k)
		}
		if changes.Additions().Has(k) {
			if v := bytes.TrimSpace(changes.Additions().GetJSON(k)); len(v) == 0 || v[0] != '[' {
				return errors.New("state field %q holds an addition that is not a list of elements", k)
			}
		}
	}
	return nil
}

// addedFields returns the fields the Changes extend by an addition. Such a value is in no row until a successor's
// state holds it - not in the step's state, which predates it, nor its changes, which hold only what it gained - so
// it is never anchored at the step: stored as a list (appendFolds) or inline there (Mint's inlineOnly).
func addedFields(c workflow.Changes) map[string]bool {
	var added map[string]bool
	for k := range c.Additions().Names() {
		if added == nil {
			added = map[string]bool{}
		}
		added[k] = true
	}
	return added
}

// appendFolds describes, for each field the changes extend by an addition, how its value came to be from input -
// the step's own state, the base the changes apply onto - so the mint can store it as a list pointing at the rows
// that hold its elements (staterefs.Fold). step is the step whose changes these are. A field whose base is not an
// array is left out, and stays inline.
func appendFolds(input workflow.State, changes workflow.Changes, step int) map[string]staterefs.Fold {
	var folds map[string]staterefs.Fold
	for k := range changes.Additions().Names() {
		base, ok := arrayLen(input.GetJSON(k))
		if !ok {
			continue
		}
		n, _ := arrayLen(changes.Additions().GetJSON(k))
		if folds == nil {
			folds = map[string]staterefs.Fold{}
		}
		folds[k] = staterefs.Fold{Base: base, Parts: []staterefs.Part{{Step: step, Added: n}}}
	}
	return folds
}

// arrayLen is the element count of a JSON array, with absent and null counting as empty. It is false for any
// other value, or for an array it cannot read.
func arrayLen(value jsontext.Value) (int, bool) {
	v := bytes.TrimSpace(value)
	if len(v) == 0 || bytes.Equal(v, []byte("null")) {
		return 0, true
	}
	if len(v) < 2 || v[0] != '[' || v[len(v)-1] != ']' {
		return 0, false
	}
	// A scan, not a decode: an append fold counts its base, the whole history, at every step, and decoding a
	// thousand 1 KB messages measured 1.3 ms and 940 KB allocated against 64 us and nothing. It trusts the bytes to
	// be JSON, which a State's and a Changes' values are, having been decoded into them.
	n, depth, empty := 0, 0, true
	for i := 1; i < len(v)-1; i++ {
		switch v[i] {
		case ' ', '\t', '\r', '\n':
			continue
		case '"':
			// The closing quote is the first one after an even run of backslashes.
			for {
				j := bytes.IndexByte(v[i+1:], '"')
				if j < 0 {
					return 0, false
				}
				i += 1 + j
				k := i - 1
				for v[k] == '\\' {
					k--
				}
				if (i-1-k)%2 == 0 {
					break
				}
			}
		case '[', '{':
			depth++
		case ']', '}':
			if depth--; depth < 0 {
				return 0, false
			}
		case ',':
			if depth == 0 {
				n++
			}
		}
		empty = false
	}
	if depth != 0 {
		return 0, false
	}
	if empty {
		return 0, true
	}
	return n + 1, true
}

// recordAdditions turns each write whose new value is an array that begins with the whole array the field held in
// input - the state the changes apply onto - into an addition of the elements after it, whatever the field's
// reducer: a write replaces the field. Applying the changes onto input gives the same state; they store only what
// the field gained.
//
// The common case is a byte prefix - the input array without its closing bracket, then a comma - which costs a memory
// compare: a task that decodes and re-encodes its history spells it as the engine handed it over. Any other rewrite
// goes to the slow pass, which counts both arrays first: one with no more elements than its input extends nothing,
// however either is spelled. Only a longer rewrite that spells the input differently - a task whose encoder escapes
// non-ASCII characters, say - has both arrays split and compared element by element (sameElement). That misses a number
// spelled two ways, and a miss costs the addition, never the value. The slow pass runs inside slow, which the caller
// uses to hand back its database turn while it runs.
func recordAdditions(c workflow.Changes, input workflow.State, slow func(func())) {
	contributed := c.Writes()
	var undecided []string
	for _, k := range slices.Collect(contributed.Names()) {
		base := bytes.TrimSpace(input.GetJSON(k))
		value := bytes.TrimSpace(contributed.GetJSON(k))
		if len(base) < 3 || base[0] != '[' || base[len(base)-1] != ']' || len(value) < 3 || value[0] != '[' {
			continue
		}
		// Only the byte prefix needs the value to be the longer: an input spelled longer than the task writes it
		// (escaped non-ASCII) can be longer than its extension, so the slow pass goes by elements, not bytes.
		prefix := bytes.TrimRight(base[:len(base)-1], " \t\r\n")
		if rest := bytes.TrimLeft(value[min(len(prefix), len(value)):], " \t\r\n"); len(value) > len(base) && len(prefix) > 1 && bytes.HasPrefix(value, prefix) && len(rest) > 0 && rest[0] == ',' {
			added := append([]byte{'['}, bytes.TrimLeft(rest[1:], " \t\r\n")...)
			contributed.Del(k)
			c.Additions().SetJSON(k, added)
			continue
		}
		undecided = append(undecided, k)
	}
	if len(undecided) == 0 {
		return
	}
	slow(func() {
		for _, k := range undecided {
			base, value := input.GetJSON(k), contributed.GetJSON(k)
			// A rewrite with no more elements than its input - a truncation, a replacement - extends nothing. The
			// count is a scan, about a twentieth of the decoding's cost and allocating nothing, but it is still
			// linear in the arrays' length - two 64 MiB arrays measured ~190 ms - so it too runs off the turn.
			if nb, ok := arrayLen(base); ok {
				if nv, ok := arrayLen(value); ok && nv <= nb {
					continue
				}
			}
			if added, ok := addedElements(base, value); ok {
				contributed.Del(k)
				c.Additions().SetJSON(k, added)
			}
		}
	})
}

// addedElements returns the elements value has after the whole of base, when value begins with base's elements.
func addedElements(base, value jsontext.Value) (jsontext.Value, bool) {
	var baseElems, valueElems []jsontext.Value
	if json.Unmarshal(base, &baseElems) != nil || json.Unmarshal(value, &valueElems) != nil {
		return nil, false
	}
	if len(baseElems) == 0 || len(valueElems) <= len(baseElems) {
		return nil, false
	}
	for i, e := range baseElems {
		if !sameElement(e, valueElems[i]) {
			return nil, false
		}
	}
	added, err := json.Marshal(valueElems[len(baseElems):])
	return added, err == nil
}

// sameElement reports whether two JSON values are equal: by bytes, else by their canonical form, which makes key order,
// spacing and escaping irrelevant. A number is compared as written: the element a match keeps is the one the task was
// handed, and a task that rewrote 1.0 as 1 would have its successor fail to read the 1.0 into an int.
func sameElement(a, b jsontext.Value) bool {
	if bytes.Equal(a, b) {
		return true
	}
	canonical := func(raw jsontext.Value) (jsontext.Value, bool) {
		v := jsontext.Value(bytes.Clone(raw)) // Canonicalize rewrites the bytes in place
		err := v.Canonicalize(jsontext.CanonicalizeRawInts(false), jsontext.CanonicalizeRawFloats(false))
		return v, err == nil
	}
	ca, aok := canonical(a)
	cb, bok := canonical(b)
	return aok && bok && bytes.Equal(ca, cb)
}

// withoutKeys is set minus the keys of drop, sharing set when there is nothing to drop.
func withoutKeys[V any](set map[string]bool, drop map[string]V) map[string]bool {
	if len(drop) == 0 {
		return set
	}
	out := make(map[string]bool, len(set))
	for k := range set {
		if _, gone := drop[k]; !gone {
			out[k] = true
		}
	}
	return out
}

// changesView is how Step shows a step's changes: every field written as its new value, a delete as a null, and
// an addition as the whole value the task wrote - the field's value in state, the step's input, followed by what it
// gained.
func changesView(c workflow.Changes, state workflow.State) workflow.State {
	view := c.Writes().Clone()
	for k := range c.Additions().Names() {
		one := workflow.NewChanges()
		one.Additions().SetJSON(k, c.Additions().GetJSON(k))
		whole := state.Clone()
		if whole.Apply(one) == nil {
			view.SetJSON(k, whole.GetJSON(k))
		}
	}
	return view
}

// checkFieldNames returns a 400 naming the first field of the caller's state whose name is not a valid state
// field name (workflow.IsValidFieldName). Every operation that takes state from a caller checks it at the door.
func checkFieldNames(state workflow.State) error {
	var bad []string
	for k := range state.Names() {
		if !workflow.IsValidFieldName(k) {
			bad = append(bad, k)
		}
	}
	if len(bad) == 0 {
		return nil
	}
	return errors.New("invalid state field name %q", slices.Min(bad), http.StatusBadRequest)
}
