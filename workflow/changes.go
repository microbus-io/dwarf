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

// AdditionSuffix ends the name of a field in the JSON of Changes if the value is an addition: the elements that the
// step appended to the list that the field held. A task cannot write a field whose name ends with it.
const AdditionSuffix = "+"

/*
Changes is what a step writes to its flow's state. For each field, it holds one of three things: a value, which replaces
the field, a null, which deletes it, or an addition, which appends elements to the list that the field holds.
[State.Apply] applies Changes to a state.

A task does not use Changes directly: Flow.Set and Flow.Del build them.

The JSON of Changes is one object, in which a deleted field holds a null. This one replaces messages and deletes
scratch:

	{"messages": ["m"], "scratch": null}

Only the engine records an addition, when a step's new value for a field only extends the list that the field held. The
JSON holds the added elements under the field's name followed by [AdditionSuffix]. A task server can receive one in the
changes of the step's earlier runs, and must return it unchanged.

Changes refers to shared data, as a map does: a copy made by assignment sees the same writes, so use Clone for an
independent one. The zero Changes is empty and can be read, but Set and Del panic on it. To write, start with
[NewChanges]. Changes is not safe for concurrent use if a goroutine writes to it.
*/
type Changes struct {
	writes    State
	additions State
}

// NewChanges returns empty Changes that are ready to write to.
func NewChanges() Changes {
	writes, _ := NewState()
	additions, _ := NewState()
	return Changes{writes: writes, additions: additions}
}

// ChangesOf returns Changes that write every field of s with the value that it holds. A field that holds a null is a
// delete, or contributes nothing where a reducer combines the field's values.
func ChangesOf(s State) Changes {
	c := NewChanges()
	for k := range s.Names() {
		c.writes.d[k] = s.d[k]
	}
	return c
}

// IsZero reports whether the Changes were never initialized. Changes made by NewChanges are not zero, even if they are
// empty.
func (c Changes) IsZero() bool {
	return c.writes.IsZero()
}

// Clone returns an independent copy of the Changes. A clone of the zero Changes is ready to write to.
func (c Changes) Clone() Changes {
	return Changes{writes: c.writes.Clone(), additions: c.additions.Clone()}
}

// Writes returns the fields that the Changes replace or delete, with their new values. A deleted field holds a null.
// The result is not a copy: modifying it modifies the Changes.
func (c Changes) Writes() State {
	return c.writes
}

// Additions returns the fields whose lists the Changes extend, with the elements that each gained. The result is not a
// copy: modifying it modifies the Changes.
func (c Changes) Additions() State {
	return c.additions
}

// Names iterates the names of the fields that the Changes replace, delete or extend, in unspecified order. Do not
// modify the Changes during the iteration.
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

// Len returns the number of fields that the Changes replace, delete or extend.
func (c Changes) Len() int {
	return c.writes.Len() + c.additions.Len()
}

// Mentions reports whether the Changes replace, delete or extend the field.
func (c Changes) Mentions(name string) bool {
	_, written := c.writes.d[name]
	_, added := c.additions.d[name]
	return written || added
}

// IsDeleted reports whether the Changes delete the field.
func (c Changes) IsDeleted(name string) bool {
	return c.writes.IsDeleted(name)
}

// Set records that value replaces the field. If value is nil or a nil pointer, the field is deleted, while a nil slice
// or map sets it to an empty list or object. Set returns an error, and leaves the Changes as they were, if the value
// cannot be marshalled to JSON or if name is not a valid state field name (see [IsValidFieldName]).
func (c Changes) Set(name string, value any) error {
	raw, err := marshalWrite(name, value)
	if err != nil {
		return errors.Trace(err)
	}
	c.write(name, raw)
	return nil
}

// Del records that the field is deleted. It returns an error if name is not a valid state field name (see
// [IsValidFieldName]).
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

// Compose adds later Changes to these, so that applying the result equals applying the two in turn: a later write
// replaces an earlier one, and a later addition extends what the field was given before. It does not check that the
// values are well-formed JSON. It returns an error if an addition extends a value that is not a list. The Changes are
// then partly composed, so discard them.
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

// MarshalJSON encodes the Changes as one JSON object. Each write is under its field's name, with a null for a delete,
// and each addition is under the field's name followed by [AdditionSuffix].
func (c Changes) MarshalJSON() ([]byte, error) {
	return jsonv1.Marshal(c)
}

// MarshalJSONTo writes the Changes as one JSON object, in the form that MarshalJSON describes.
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

// UnmarshalJSONFrom reads the Changes from one JSON object or a null, as UnmarshalJSON does.
func (c *Changes) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	data, err := dec.ReadValue()
	if err != nil {
		return err
	}
	return c.UnmarshalJSON(data)
}

// UnmarshalJSON decodes the JSON object that MarshalJSON writes, and replaces what the Changes held. A name that ends
// with [AdditionSuffix] is an addition to the field without the suffix, unless the object also writes that field, in
// which case the addition is ignored. An empty input and a JSON null give empty Changes. Anything else but an object is
// an error, and leaves the Changes empty. The names are not checked to be valid state field names.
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
