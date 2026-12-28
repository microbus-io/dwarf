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

package workflow

import (
	"bytes"
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"iter"
	"strings"

	"github.com/microbus-io/errors"
)

// AdditionSuffix marks a field in the JSON of Changes as an addition: elements appended to the array the field
// held in the step's input. A field name that ends with it cannot be written by a task.
const AdditionSuffix = "+"

/*
Changes is what a step writes to its flow's state, as the orchestrator records it. Each field it writes is either
a value, which replaces the field, or deletes it when the value is null, or an addition (below). A field is
exactly one of these. State.Apply applies Changes onto a state.

A task does not use Changes directly: Flow.Set and Flow.Del build them.

Its JSON is one object, a deleted field holding a null:

	{"messages": ["m"], "scratch": null}

replaces messages and deletes scratch.

An addition is recorded only by the orchestrator: a field whose new value only extends the array it held, stored
as the elements it gained under the name with AdditionSuffix.

A zero Changes is empty and safe to read (Names, Len, Mentions, MarshalJSON all work on it), but the mutating
methods do not allocate, so Set, Del and Compose panic on it: build one with NewChanges or UnmarshalJSON.
*/
type Changes struct {
	writes    State
	additions State
}

// NewChanges returns empty Changes.
func NewChanges() Changes {
	writes, _ := NewState()
	additions, _ := NewState()
	return Changes{writes: writes, additions: additions}
}

// ChangesOf returns Changes that write every field of s with its value as given. A null deletes the field when
// the Changes are applied, and contributes nothing to a field a reducer combines when they are folded.
func ChangesOf(s State) Changes {
	c := NewChanges()
	for k := range s.Names() {
		c.writes.d[k] = s.d[k]
	}
	return c
}

// IsZero reports whether the Changes were never initialized.
func (c Changes) IsZero() bool {
	return c.writes.IsZero()
}

// Clone returns a copy of the Changes that shares no map with them.
func (c Changes) Clone() Changes {
	return Changes{writes: c.writes.Clone(), additions: c.additions.Clone()}
}

// Writes returns the fields written, and their new values; a deleted field holds a null. It is the Changes' own
// State: a mutation of it mutates the Changes.
func (c Changes) Writes() State {
	return c.writes
}

// Additions returns the fields extended, and the elements each gained. It is the Changes' own State: a mutation
// of it mutates the Changes.
func (c Changes) Additions() State {
	return c.additions
}

// Names iterates the fields the Changes write or extend, in unspecified order.
func (c Changes) Names() iter.Seq[string] {
	return func(yield func(string) bool) {
		for _, m := range []State{c.writes, c.additions} {
			for k := range m.d {
				if !yield(k) {
					return
				}
			}
		}
	}
}

// Len returns the number of fields the Changes write or extend.
func (c Changes) Len() int {
	return c.writes.Len() + c.additions.Len()
}

// Mentions reports whether the Changes write or extend the field, a delete included.
func (c Changes) Mentions(name string) bool {
	_, written := c.writes.d[name]
	_, added := c.additions.d[name]
	return written || added
}

// IsDeleted reports whether the Changes delete the field.
func (c Changes) IsDeleted(name string) bool {
	return c.writes.IsDeleted(name)
}

// Set records that value replaces the field, or deletes it if value is a nil or a nil pointer; a nil slice or map is an
// empty one. It returns an error if the value cannot
// be marshalled or if name is not a valid state field name (IsValidFieldName); on an error the Changes are
// unchanged.
func (c Changes) Set(name string, value any) error {
	raw, err := marshalWrite(name, value)
	if err != nil {
		return errors.Trace(err)
	}
	c.write(name, raw)
	return nil
}

// Del records that the field is deleted, whatever its reducer. It returns an error if name is not a valid state
// field name (IsValidFieldName).
func (c Changes) Del(name string) error {
	if err := checkFieldName(name); err != nil {
		return errors.Trace(err)
	}
	c.write(name, nil)
	return nil
}

// marshalWrite encodes a value written to a field of these Changes, rejecting a name that is not a valid state
// field name (IsValidFieldName), which also keeps AdditionSuffix out of every name written.
func marshalWrite(name string, value any) (jsontext.Value, error) {
	if err := checkFieldName(name); err != nil {
		return nil, errors.Trace(err)
	}
	return marshalField(name, value)
}

// write records that v replaces the field, or deletes it when v is null, dropping any addition to it.
func (c Changes) write(name string, v jsontext.Value) {
	delete(c.additions.d, name)
	c.writes.d[name] = orNull(v)
}

// Compose applies later Changes onto these, mutating the receiver, so that applying the result equals applying
// the two in turn: a later write replaces, and a later addition extends what the field was written or added.
// Like State.ApplyAll, it does not validate the values it composes. On an error the receiver is left partly
// composed; discard it.
func (c Changes) Compose(later Changes) error {
	for k, v := range later.writes.d {
		c.write(k, v)
	}
	for k, v := range later.additions.d {
		if err := c.add(k, v); err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

// add applies an addition, given as the JSON array of the elements gained, onto the Changes: onto an earlier
// write to the field it extends that value, and onto nothing it is an addition of its own.
func (c Changes) add(name string, elems jsontext.Value) error {
	for _, m := range []State{c.writes, c.additions} {
		if prev, ok := m.d[name]; ok {
			extended, err := extend(name, prev, elems)
			if err != nil {
				return errors.Trace(err)
			}
			m.d[name] = extended
			return nil
		}
	}
	c.additions.d[name] = elems
	return nil
}

// extend appends an addition's elements to a field's value. The value must be a list, or absent.
func extend(name string, value, elems jsontext.Value) (jsontext.Value, error) {
	if v := bytes.TrimSpace(value); len(v) > 0 && !bytes.Equal(v, []byte("null")) && v[0] != '[' {
		return nil, errors.New("addition to field %q: the field does not hold a list", name)
	}
	if e := bytes.TrimSpace(elems); len(e) == 0 || e[0] != '[' {
		return nil, errors.New("addition to field %q: the addition is not a list of elements", name)
	}
	extended, err := appendRaw(value, []jsontext.Value{elems}, false)
	if err != nil {
		return nil, errors.New("addition to field %q: %w", name, err)
	}
	return extended, nil
}

// orNull is v, or the JSON null if v is empty.
func orNull(v jsontext.Value) jsontext.Value {
	if len(v) == 0 {
		return jsontext.Value("null")
	}
	return v
}

// MarshalJSON writes the Changes as one JSON object: each write under its field's name, a delete as a null, and
// each addition under its name with AdditionSuffix.
func (c Changes) MarshalJSON() ([]byte, error) {
	return jsonv1.Marshal(c)
}

// MarshalJSONTo writes the Changes as MarshalJSON describes.
func (c Changes) MarshalJSONTo(enc *jsontext.Encoder) error {
	all := make(map[string]jsontext.Value, c.Len())
	for k, v := range c.writes.d {
		all[k] = orNull(v)
	}
	for k, v := range c.additions.d {
		all[k+AdditionSuffix] = v
	}
	return json.MarshalEncode(enc, all)
}

// UnmarshalJSONFrom reads the Changes as UnmarshalJSON does.
func (c *Changes) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	data, err := dec.ReadValue()
	if err != nil {
		return err
	}
	return c.UnmarshalJSON(data)
}

// UnmarshalJSON reads Changes as MarshalJSON writes them. A name ending with AdditionSuffix is an addition to the
// field without it, unless that field is written too, which wins; any other name is a write. An empty payload
// and a JSON null are empty Changes; anything but an object is an error.
func (c *Changes) UnmarshalJSON(data []byte) error {
	*c = NewChanges()
	data = bytes.TrimSpace(data)
	if len(data) == 0 || bytes.Equal(data, []byte("null")) {
		return nil
	}
	var all State
	if err := all.UnmarshalJSON(data); err != nil {
		return errors.Trace(err)
	}
	for k, v := range all.d {
		if !strings.HasSuffix(k, AdditionSuffix) {
			c.writes.d[k] = v
		}
	}
	for k, v := range all.d {
		if name, ok := strings.CutSuffix(k, AdditionSuffix); ok && !c.Mentions(name) {
			c.additions.d[name] = v
		}
	}
	return nil
}
