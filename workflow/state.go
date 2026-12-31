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
	"maps"
	"time"

	"github.com/microbus-io/errors"
)

// State holds the fields of a flow's state, each a name with a JSON value. Set stores a Go value, Get and the typed
// getters read one, Del and Clear remove fields, and Names iterates them.
//
// These are the ways in and out, by what you hold:
//
//	                 in                      out
//	Go value    Set, NewState(v)        Get, GetInt/GetString/..., Parse
//	JSON        SetJSON, NewState(b)    GetJSON, MarshalJSON
//
// State refers to shared data, as a map does: a copy made by assignment sees the same writes, so use Clone for an
// independent one. The zero State is empty and can be read, but storing a field in it panics. To write, start with
// [NewState], UnmarshalJSON or Clone. Several goroutines can read a State at once, but not while one writes to it.
//
// # Values are stored as JSON
//
// A field is held as JSON, and decoded only when you read it. So a large field that a step only carries along costs the
// size of its JSON, not that of the Go value.
//
// The Go type of a value is not kept. JSON has one number type, so a value stored as an int and read into an any comes
// back as a float64. If you read with a typed getter, or with Get into a typed target, you get the type that you ask
// for. Integers beyond ±2^53 are not supported and may be rounded: hold a larger number, such as a 64-bit ID, as a
// string.
type State struct {
	d map[string]jsontext.Value
}

// NewState builds a State from its arguments, in one of two ways. With no arguments, the State is empty and ready to
// use.
//
// A single argument is a whole state:
//   - A []byte or a jsontext.Value is JSON, and must hold an object. An empty one and a JSON null give an empty State.
//   - A nil, including a nil map or pointer, gives an empty State.
//   - A State is copied, so that writes to one do not affect the other.
//   - Any other value, such as a map or a struct, is marshalled to JSON, and must give an object. Its fields are then
//     held as Set would hold them.
//
// Two or more arguments are pairs of a name and a value, as in NewState("count", 3, "name", "abc"). Each value is
// stored as Set does. An odd number of arguments, or a name that is not a string, is an error.
//
// NewState returns an error if a value cannot be stored: a NaN, an infinity, a channel, a string that is not valid
// UTF-8, or JSON that is malformed or names a member of an object twice. For binary data, use a []byte as a field's
// value, which is stored as a base64 string. NewState does not check that field names are valid (see
// [IsValidFieldName]), and accepts an integer beyond ±2^53, which may be rounded later: hold such a number as a string.
func NewState(data ...any) (state State, err error) {
	s := State{d: map[string]jsontext.Value{}}
	// Single-argument normalize mode: a lone value is unmarshaled ([]byte), shallow-copied (an already-
	// normalized State), or JSON-normalized (a map, a struct, or anything else - so nested values decode
	// exactly as a column read would, which is why a raw map[string]any is NOT short-circuited).
	if len(data) == 1 {
		switch v := data[0].(type) {
		case nil:
			return s, nil
		case []byte:
			if err := s.UnmarshalJSON(v); err != nil {
				return State{}, errors.Trace(err)
			}
			return s, nil
		case jsontext.Value:
			if err := s.UnmarshalJSON(v); err != nil {
				return State{}, errors.Trace(err)
			}
			return s, nil
		case State:
			maps.Copy(s.d, v.d)
			return s, nil
		default:
			// One marshal plus a SHALLOW split into fields - the field values are kept as the encoder wrote
			// them rather than decoded and held as Go values.
			b, err := json.Marshal(v, storedOptions)
			if err != nil {
				return State{}, errors.Trace(err)
			}
			if err := json.Unmarshal(b, &s.d); err != nil {
				return State{}, errors.Trace(err)
			}
			if s.d == nil { // a nil pointer marshals to null
				s.d = map[string]jsontext.Value{}
			}
			return s, nil
		}
	}
	if len(data)%2 != 0 {
		return State{}, errors.New("workflow: NewState requires an even number of name/value arguments")
	}
	for i := 0; i < len(data); i += 2 {
		name, ok := data[i].(string)
		if !ok {
			return State{}, errors.New("workflow: NewState name argument must be a string")
		}
		if err := s.Set(name, data[i+1]); err != nil {
			return State{}, errors.Trace(err)
		}
	}
	return s, nil
}

// Set stores value under name as JSON, replacing what the field held. The State keeps its own copy, so a later change
// to value does not affect it. The Go type is not kept: an int reads back as an int with GetInt, but as a float64 with
// a Get into an any.
//
// A time.Duration is stored as an integer number of nanoseconds, a []byte as a base64 string, and a jsontext.Value,
// which is also a json.RawMessage, as the JSON that it holds. A nil slice is stored as an empty list, and a nil map as
// an empty object. A nil itself, or a nil pointer, is stored as a null, and the field then reads as absent.
//
// Set returns an error that names the field, and stores nothing, if value cannot be marshalled, such as a NaN, an
// infinity, a channel or a string that is not valid UTF-8, or if it is a jsontext.Value that is not valid JSON or that
// names a member of an object twice. It does not check that name is a valid state field name (see [IsValidFieldName]):
// the engine does, when it is given the State as a flow's state. Set panics on the zero State.
func (s State) Set(name string, value any) error {
	raw, err := marshalField(name, value)
	if err != nil {
		return errors.Trace(err)
	}
	s.d[name] = raw
	return nil
}

// marshalField encodes a value as Set stores it. A jsontext.Value is already JSON and is kept as-is, validated
// but not decoded. A []byte is NOT - it is binary data and marshals to a base64 string, which is what a caller
// storing a blob wants. The two are distinguished by TYPE, so a call site cannot pick the wrong one by accident.
func marshalField(name string, value any) (jsontext.Value, error) {
	if raw, ok := value.(jsontext.Value); ok {
		var v jsontext.Value
		if err := json.Unmarshal(raw, &v); err != nil { // copies raw's bytes as they are
			return nil, errors.New("workflow: state field %q: value is not valid JSON: %w", name, err)
		}
		return v, nil
	}
	b, err := json.Marshal(value, storedOptions)
	if err != nil {
		return nil, errors.New("workflow: state field %q: %w", name, err)
	}
	return b, nil
}

// SetString stores a string in a field, replacing what it held. It panics if the string is not valid UTF-8.
func (s State) SetString(name string, value string) { s.mustSet(name, value) }

// SetStrings stores a list of strings in a field, replacing what it held. A nil slice is stored as an empty list. It
// panics if a string is not valid UTF-8.
func (s State) SetStrings(name string, value []string) { s.mustSet(name, value) }

// SetInt stores an int in a field, replacing what it held. Integers beyond ±2^53 may be rounded when they are read or
// combined, so hold a larger number, such as a 64-bit ID, as a string.
func (s State) SetInt(name string, value int) { s.mustSet(name, value) }

// SetFloat stores a float64 in a field, replacing what it held. It panics on NaN or an infinity, which JSON cannot
// represent.
func (s State) SetFloat(name string, value float64) { s.mustSet(name, value) }

// SetBool stores a bool in a field, replacing what it held.
func (s State) SetBool(name string, value bool) { s.mustSet(name, value) }

// SetDuration stores a time.Duration in a field as an integer number of nanoseconds, replacing what it held. A reducer,
// such as add, min or max, and a transition's when expression treat it as a number.
func (s State) SetDuration(name string, value time.Duration) { s.mustSet(name, value) }

// mustSet is Set for the typed setters, which have no error to return. The panic is live only for a primitive value
// that does not marshal: SetFloat's NaN or infinity, and a string that is not valid UTF-8.
func (s State) mustSet(name string, value any) {
	if err := s.Set(name, value); err != nil {
		panic(errors.Trace(err))
	}
}

// Len returns the number of fields in the state, including any that hold a null.
func (s State) Len() int {
	return len(s.d)
}

// Del removes the named fields. Names that are not present are ignored.
func (s State) Del(names ...string) {
	for _, name := range names {
		delete(s.d, name)
	}
}

// Clear removes every field.
func (s State) Clear() {
	clear(s.d)
}

// isNumberLiteral reports whether b is exactly a JSON number: -? (0 | [1-9][0-9]*) (.[0-9]+)? ([eE][+-]?[0-9]+)?
func isNumberLiteral(b []byte) bool {
	i := 0
	if i < len(b) && b[i] == '-' {
		i++
	}
	switch {
	case i < len(b) && b[i] == '0':
		i++
	case i < len(b) && b[i] >= '1' && b[i] <= '9':
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	default:
		return false
	}
	if i < len(b) && b[i] == '.' {
		i++
		start := i
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
	}
	if i < len(b) && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < len(b) && (b[i] == '+' || b[i] == '-') {
			i++
		}
		start := i
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
	}
	return i == len(b)
}

// Names iterates the names of the fields, in unspecified order, including any that hold a null:
//
//	for name := range state.Names() {
//	    var v MyType
//	    if ok, _ := state.Get(name, &v); ok { ... }
//	}
//
// A value is decoded only when you read it, so a loop pays only for the fields that it reads. To decode every field at
// once, use Parse with a map[string]any. To get the names as a slice, use slices.Collect(state.Names()). Do not modify
// the State during the iteration.
func (s State) Names() iter.Seq[string] {
	return func(yield func(string) bool) {
		for k := range s.d {
			if !yield(k) {
				return
			}
		}
	}
}

// IsZero reports whether the State was never initialized. A State made by NewState is not zero, even if it is empty.
// IsZero is what lets the omitzero option of a JSON tag leave out a State that was never set.
func (s State) IsZero() bool {
	return s.d == nil
}

// GetJSON returns the field's value as JSON, or nil if the field is absent. A field that was set to nil returns a JSON
// null. Use GetJSON to measure a field, to embed it in a document, or to forward it as JSON. Values are stored as JSON,
// so nothing is decoded or encoded.
//
// The result is the state's own copy. Do not modify it.
func (s State) GetJSON(name string) jsontext.Value {
	return s.d[name]
}

// SetJSON stores data as the field's value, without checking it. The data must be a single well-formed JSON value. Use
// SetJSON for JSON that you produced yourself or read back from storage. For any other JSON, use Set, which checks a
// jsontext.Value and returns an error if it is not valid. The State keeps data itself rather than a copy, so do not
// modify it afterwards. SetJSON panics on the zero State.
func (s State) SetJSON(name string, data jsontext.Value) {
	s.d[name] = data
}

// Get unmarshals the field named name into target, a non-nil pointer, and reports whether the field was present. The
// field is stored as JSON, so a number reads into an int or a float64, and an object into a struct or a map. The names
// in an object match a struct's JSON tags, or its field names where there is no tag, and the match is case-sensitive.
//
// An object is merged into what a struct, a map or an any already holds. Members that the object does not name keep
// their values, so you can fill a struct with defaults first. In a loop, declare a fresh target for each field.
//
// For a field that is absent, or was set to nil, Get returns (false, nil) and leaves target untouched. If the value
// does not fit target's type, Get returns (false, err), and target may be partly filled. The typed getters, such as
// GetInt, panic in that case.
func (s State) Get(name string, target any) (ok bool, err error) {
	raw, exists := s.d[name]
	if !exists || isCleared(raw) {
		return false, nil
	}
	if err := json.Unmarshal(raw, target, valueOptions); err != nil {
		return false, errors.Trace(err)
	}
	return true, nil
}

// The typed getters below coerce through Get and PANIC on a type mismatch - a GetInt off a 1.5 must not
// silently proceed with 0. The panic is not a crash: the orchestrator catches it at the task-call boundary,
// so it surfaces as a normal step failure (routed to onError if the graph has one). Absent and cleared
// fields are not a mismatch - they yield the zero value.

// GetString returns the field as a string. It returns "" if the field is absent or null, and panics if the field holds
// anything but a string. In a task, the panic fails the step.
func (s State) GetString(name string) string {
	var v string
	if _, err := s.Get(name, &v); err != nil {
		panic(errors.Trace(err))
	}
	return v
}

// GetStrings returns the field as a string slice. It returns nil if the field is absent or null and reads null list
// elements as empty strings. It panics on other type mismatches.
func (s State) GetStrings(name string) []string {
	var v []string
	if _, err := s.Get(name, &v); err != nil {
		panic(errors.Trace(err))
	}
	return v
}

// GetInt returns the field as an int. It returns 0 if the field is absent or null, and panics if the field holds
// anything but a number written as an integer: both 1.5 and 1.0 panic. In a task, the panic fails the step.
func (s State) GetInt(name string) int {
	var v int
	if _, err := s.Get(name, &v); err != nil {
		panic(errors.Trace(err))
	}
	return v
}

// GetFloat returns the field as a float64. It returns 0 if the field is absent or null, and panics if the field holds
// anything but a number, or a number beyond the range of a float64. In a task, the panic fails the step.
func (s State) GetFloat(name string) float64 {
	var v float64
	if _, err := s.Get(name, &v); err != nil {
		panic(errors.Trace(err))
	}
	return v
}

// GetBool returns the field as a bool. It returns false if the field is absent or null, and panics if the field holds
// anything but a boolean. In a task, the panic fails the step.
func (s State) GetBool(name string) bool {
	var v bool
	if _, err := s.Get(name, &v); err != nil {
		panic(errors.Trace(err))
	}
	return v
}

// GetDuration returns the field as a time.Duration. The field must hold an integer number of nanoseconds, which is how
// Set and SetDuration store a duration. GetDuration returns 0 if the field is absent or null, and panics if the field
// holds anything but an integer. In a task, the panic fails the step.
func (s State) GetDuration(name string) time.Duration {
	var v time.Duration
	if _, err := s.Get(name, &v); err != nil {
		panic(errors.Trace(err))
	}
	return v
}

// Has reports whether a field is present and holds a value. A field that holds a null, as Set(name, nil) stores, reads
// as absent: IsDeleted recognizes it.
func (s State) Has(name string) bool {
	v, ok := s.d[name]
	return ok && !isCleared(v)
}

// IsDeleted reports whether the field is present and holds a null, as Set(name, nil) stores. A field removed with Del
// is absent, and is not deleted in this sense. In [Changes], a null deletes the field, or contributes nothing where a
// reducer combines the field's values.
func (s State) IsDeleted(name string) bool {
	v, ok := s.d[name]
	return ok && isCleared(v)
}

// Parse unmarshals the state's fields into target, typically a pointer to a struct, though a map works too. Fields
// match the struct's JSON tags, or its field names where there is no tag, and the match is case-sensitive.
//
// State fields with no matching struct field are ignored, as are fields that hold a null, and struct fields with no
// matching state field keep their values. If a value does not fit its field's type, Parse returns an error, and target
// may be partly filled. Parsing the zero State does nothing and returns nil.
func (s State) Parse(target any) error {
	if s.d == nil {
		return nil
	}
	// A cleared field is skipped rather than handed to the decoder as a null, which would reset a pointer,
	// slice, map or interface field the caller had set.
	live := s.d
	for k, v := range s.d {
		if isCleared(v) {
			if len(live) == len(s.d) {
				live = maps.Clone(s.d)
			}
			delete(live, k)
		}
	}
	data, err := json.Marshal(live)
	if err != nil {
		return errors.Trace(err)
	}
	return json.Unmarshal(data, target, valueOptions)
}

// Clone returns an independent copy of the State: storing or removing a field in one does not affect the other. The
// copy shares the stored values, so a large field costs almost nothing to clone.
//
//	safe := state.Clone()
//	if err := state.Apply(changes); err != nil {
//	    state = safe // back to the state before the failed Apply
//	}
func (s State) Clone() State {
	clone := State{d: make(map[string]jsontext.Value, len(s.d))}
	maps.Copy(clone.d, s.d)
	return clone
}

// Apply applies a step's changes to this State. A write replaces its field, or removes it if the value is null,
// whatever the field's reducer. An addition appends its elements to the field's list, and starts one if the field is
// absent. This is how what a step wrote reaches the state of the next step.
//
// Apply returns an error if an addition is to a field that holds something other than a list. The State is then partly
// changed, so discard it. Apply does not check that the values are well-formed JSON.
func (s State) Apply(c Changes) error {
	return s.ApplyAll([]Changes{c}, nil)
}

// ApplyAll applies several Changes to this State in order, and combines the fields that have a reducer. The engine uses
// it where the branches of a fan-out meet, and to add the additional state of a Continue. For each field:
//   - A write to a field with no reducer, or with ReducerReplace, takes the new value, or removes the field if the
//     value is null.
//   - A write to any other field is combined through its reducer, starting from the State's current value, if it holds
//     one. A null contributes nothing.
//   - An addition appends its elements to the field's current value, which must be a list or absent.
//
// With nil reducers, every write replaces its field, as with Apply. ApplyAll does not check the values: each must be
// well-formed JSON, or the result can be malformed without an error. If a reducer cannot combine the values, ApplyAll
// returns an error that names the field. The State is then partly changed, so discard it.
func (s State) ApplyAll(cs []Changes, reducers map[string]Reducer) error {
	// The contributions to each combined field, in order, folded together at the end: folding one at a time would
	// rebuild a list or an object once per contribution, quadratic in a wide fan-in.
	pending := map[string][]jsontext.Value{}
	set := func(k string, v jsontext.Value) {
		delete(pending, k)
		if isCleared(v) {
			delete(s.d, k)
		} else {
			s.d[k] = v
		}
	}
	for _, c := range cs {
		for k, v := range c.writes.d {
			if !reducers[k].Combines() {
				set(k, v)
			} else if !isCleared(v) {
				pending[k] = append(pending[k], v)
			}
		}
		// An addition is relative to its own step's input, so it only ever reaches a plain apply, never a fold
		// that has something pending for its field: it extends the field's current value.
		for k, v := range c.additions.d {
			extended, err := extend(k, s.d[k], v)
			if err != nil {
				return errors.Trace(err)
			}
			set(k, extended)
		}
	}
	for k, incoming := range pending {
		folded, err := foldRaw(reducers[k], s.d[k], incoming)
		if err != nil {
			return errors.New("reducer '%s' for field %q: %w", string(reducers[k]), k, err)
		}
		s.d[k] = folded
	}
	return nil
}

// MarshalJSON encodes the State as a JSON object. The zero State gives an empty object.
func (s State) MarshalJSON() ([]byte, error) {
	return jsonv1.Marshal(s)
}

// MarshalJSONTo writes the State as a JSON object. The zero State gives an empty object.
func (s State) MarshalJSONTo(enc *jsontext.Encoder) error {
	if s.d == nil {
		return enc.WriteValue(jsontext.Value("{}"))
	}
	return json.MarshalEncode(enc, s.d)
}

// UnmarshalJSONFrom populates the State from a JSON object or a null, as UnmarshalJSON does.
func (s *State) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	data, err := dec.ReadValue()
	if err != nil {
		return err
	}
	return s.UnmarshalJSON(data)
}

// UnmarshalJSON replaces the State's fields with those of a JSON object. An empty input and a JSON null give an empty
// State. Anything else, such as an array, a number or malformed JSON, is an error, and leaves the State as it was. The
// Unmarshal function of encoding/json/v2 can change the State before it returns an error for what follows the object, so
// after an error from it, do not use the State.
//
// A string that is not valid UTF-8 and an object that names a member twice are errors, at any depth. Field names are
// not checked to be valid state field names, and white space around the object is ignored. After a successful call, the
// State is ready to use, even if it was the zero State.
func (s *State) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || bytes.Equal(data, []byte("null")) {
		s.d = map[string]jsontext.Value{}
		return nil
	}
	if data[0] != '{' || data[len(data)-1] != '}' {
		return errors.New("workflow: state must be a JSON object")
	}
	var fields map[string]jsontext.Value
	if err := json.Unmarshal(data, &fields); err != nil {
		return errors.Trace(err)
	}
	// A well-formed object never decodes to a nil map ("null" is handled above).
	s.d = fields
	return nil
}
