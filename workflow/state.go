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

// State is a JSON-serializable key/value carrier for workflow data. Values are read and written through its
// methods - Get for a typed read into a caller pointer, Set to store, Has/IsDeleted/Len/Del/Clear to inspect
// and remove, Names to iterate. It wraps a map and is a reference type: methods take a value receiver yet
// mutate through to every copy of the State sharing that map.
//
// The surface is a 2x2 over one question, what the CALLER holds:
//
//	                 in                      out
//	Go value    Set, NewState(v)        Get, GetInt/GetString/..., Parse
//	JSON        SetJSON, NewState(b)    GetJSON, MarshalJSON
//
// # Values are stored as JSON
//
// A field is held as its JSON encoding and decoded only when read. That is what lets a large field be
// carried through a step without being expanded into a Go value for the duration - a step's state is a full
// input snapshot, so most fields on most steps are carried rather than read.
//
// The price is that the Go TYPE is not preserved across a store: JSON has one number type, so a value stored
// as an int and read into an any comes back a float64. Read through a typed getter (GetInt, GetString, ...)
// or through Get with a typed target and you get the type you asked for; only an untyped read is
// float64-domain. An integer that exceeds 2^53 is stored exactly; carry it as a string only if it must survive an
// untyped read.
//
// A zero State is empty and safe to read (Get, Has, Len, Names, MarshalJSON all work on it), but the
// mutating methods do not allocate, so one must be initialized via NewState or UnmarshalJSON before
// Set/Apply.
type State struct {
	d map[string]jsontext.Value
}

// NewState builds a State from its arguments, in one of two mutually exclusive modes.
//
// A single argument is normalized into a state map. A []byte or jsontext.Value is treated as raw JSON and
// must be an object (an empty/nil slice or a JSON "null" yields an empty State; any other non-object is an
// error - see UnmarshalJSON) - this is the one-liner for turning a stored JSON object back into a State:
// state, _ := NewState(stateJSON). A nil argument, including a nil map or pointer, yields an empty State. A
// State is already normalized, so it is shallow-copied. Any other value - a map, a struct, or any
// JSON-marshalable value - is marshalled once and split into its top-level fields, each held as JSON just as
// Set would hold it; it must marshal to a JSON object. This is the normalizer for a caller-supplied value at
// an API boundary: wrap it in NewState. It does NOT validate value ranges: an integer beyond ±2^53 reads back
// inexact through an untyped reader (carry it as a string instead), and the engine refuses a NUL character in a
// string, which the database cannot store (base64-encode binary data instead).
//
// Two or more arguments are variadic name/value pairs, e.g. NewState("count", 3, "name", "abc"); each value
// is stored through Set. An odd count, or a non-string in a name position, is an error.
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

// Set stores value under name as its JSON encoding, exactly as it would be held after a read from the
// database. So a task that stores an int reads it back as an int via GetInt, but a plain Get into an any
// sees a float64 - JSON has one number type, and the typed getters coerce. The stored bytes are the State's
// own, so a later mutation of the caller's value cannot change what was stored.
//
// The encoding is that of encoding/json/v2, with a time.Duration as an integer number of nanoseconds. A nil slice is
// an empty list and a nil map an empty object, not a null; only a nil itself, or a nil pointer, is a null.
//
// It returns an error naming the field if value cannot be marshalled - a NaN, an +Inf, a channel, a string that is not
// valid UTF-8 - or is a jsontext.Value that is not valid JSON, one with a duplicate name in an object included.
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

// SetString stores a string field (normalized through JSON, like Set). It panics if the string is not valid UTF-8.
func (s State) SetString(name string, value string) { s.mustSet(name, value) }

// SetStrings stores a string-slice field (normalized through JSON, like Set). It panics if a string is not valid
// UTF-8.
func (s State) SetStrings(name string, value []string) { s.mustSet(name, value) }

// SetInt stores an int field (normalized through JSON, like Set).
func (s State) SetInt(name string, value int) { s.mustSet(name, value) }

// SetFloat stores a float64 field (normalized through JSON, like Set). It panics on NaN or an infinity, which
// JSON cannot represent.
func (s State) SetFloat(name string, value float64) { s.mustSet(name, value) }

// SetBool stores a bool field (normalized through JSON, like Set).
func (s State) SetBool(name string, value bool) { s.mustSet(name, value) }

// SetDuration stores a time.Duration field as an integer number of nanoseconds, as Set does. A reducer (add, min, max)
// or a transition's when expression treats it as a number.
func (s State) SetDuration(name string, value time.Duration) { s.mustSet(name, value) }

// mustSet is Set for the typed setters, which have no error to return. The panic is live only for a primitive value
// that does not marshal: SetFloat's NaN or infinity, and a string that is not valid UTF-8.
func (s State) mustSet(name string, value any) {
	if err := s.Set(name, value); err != nil {
		panic(errors.Trace(err))
	}
}

// Len returns the number of fields in the state.
func (s State) Len() int {
	return len(s.d)
}

// Del removes the named fields. Names that are not present are ignored.
func (s State) Del(names ...string) {
	for _, name := range names {
		delete(s.d, name)
	}
}

// Clear removes every field, leaving a State with no fields.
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

// Names iterates the field names in unspecified order, for use with range-over-func:
//
//	for name := range state.Names() { ... }
//
// Pair it with Get (or a typed getter) to read only the fields you want:
//
//	for name := range state.Names() {
//	    var v MyType
//	    if ok, _ := state.Get(name, &v); ok { ... }
//	}
//
// A field's value is decoded only when it is read, so a loop pays for the fields it reads and no others.
// To decode every field at once, Parse into a map[string]any.
//
// Collect a slice with slices.Collect(state.Names()) if one is needed. Do not mutate the State during
// iteration.
func (s State) Names() iter.Seq[string] {
	return func(yield func(string) bool) {
		for k := range s.d {
			if !yield(k) {
				return
			}
		}
	}
}

// IsZero reports whether this is the zero State (never initialized). An initialized but empty State is not
// zero. It is what lets a State field be omitted from an encoded struct via the omitzero tag.
func (s State) IsZero() bool {
	return s.d == nil
}

// GetJSON returns the field's value as JSON, or nil if the field is absent. Use it when JSON is what is
// wanted - sizing a field, splicing it into a document, forwarding it somewhere that takes JSON - rather
// than decoding to a Go value only to encode it again. Since values are stored as JSON, this is the read
// that costs nothing.
//
// The returned slice is the state's own. Do not modify it.
func (s State) GetJSON(name string) jsontext.Value {
	return s.d[name]
}

// SetJSON stores a field's value as pre-encoded JSON. It is the unchecked twin of Set: the bytes must be a
// single well-formed JSON value and are NOT validated. Use it for bytes you produced or read back from
// storage; pass anything else through Set, which validates them and returns an error for invalid JSON. The
// State keeps data itself rather than a copy, so the caller must not modify it afterwards.
//
// jsontext.Value rather than []byte is deliberate and is the same distinction Set draws: a []byte is binary
// data and belongs in a base64 string, a jsontext.Value is JSON. The type says which, so the compiler
// keeps a call site honest.
func (s State) SetJSON(name string, data jsontext.Value) {
	s.d[name] = data
}

// Get unmarshals the field named name into target, a non-nil pointer, and reports whether the field was
// present. It coerces through JSON, so a stored number reads into an int or a float64 and a stored object
// into a struct or a map.
//
// It decodes into target as encoding/json/v2 does, so an object is merged into what a struct, a map or an any already
// holds: members it does not name keep their values, which lets a struct be filled with defaults first. In a loop,
// declare a fresh target for each field.
//
// An absent or cleared field (removed with Del, or set to nil) returns (false, nil) and leaves target
// untouched. A present value that cannot be unmarshalled into target's type returns (false, err); the typed
// getters (GetInt, ...) panic on the same mismatch instead.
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

// GetString returns the field as a string. It returns "" if the field is absent or cleared, and panics if
// the field holds a non-string.
func (s State) GetString(name string) string {
	var v string
	if _, err := s.Get(name, &v); err != nil {
		panic(errors.Trace(err))
	}
	return v
}

// GetStrings returns the field as a string slice. It returns nil if the field is absent or cleared, and
// panics if the field holds anything but an array of strings.
func (s State) GetStrings(name string) []string {
	var v []string
	if _, err := s.Get(name, &v); err != nil {
		panic(errors.Trace(err))
	}
	return v
}

// GetInt returns the field as an int. It returns 0 if the field is absent or cleared, and panics if the
// field holds a non-integer (a fractional number included).
func (s State) GetInt(name string) int {
	var v int
	if _, err := s.Get(name, &v); err != nil {
		panic(errors.Trace(err))
	}
	return v
}

// GetFloat returns the field as a float64. It returns 0 if the field is absent or cleared, and panics if the
// field holds a non-number.
func (s State) GetFloat(name string) float64 {
	var v float64
	if _, err := s.Get(name, &v); err != nil {
		panic(errors.Trace(err))
	}
	return v
}

// GetBool returns the field as a bool. It returns false if the field is absent or cleared, and panics if the
// field holds a non-boolean.
func (s State) GetBool(name string) bool {
	var v bool
	if _, err := s.Get(name, &v); err != nil {
		panic(errors.Trace(err))
	}
	return v
}

// GetDuration returns the field, an integer number of nanoseconds as Set and SetDuration store it, as a
// time.Duration. It returns 0 if the field is absent or cleared, and panics if the field holds anything but an integer.
func (s State) GetDuration(name string) time.Duration {
	var v time.Duration
	if _, err := s.Get(name, &v); err != nil {
		panic(errors.Trace(err))
	}
	return v
}

// Has reports whether a field is present and holds a value. A DELETED field reads as absent, which is what
// a caller asking "is there something here to read" wants - see IsDeleted for the other question.
func (s State) Has(name string) bool {
	v, ok := s.d[name]
	return ok && !isCleared(v)
}

// IsDeleted reports whether the field is present and holds a JSON null - what Set(name, nil) stores. Applied (see
// Changes), a null deletes the field; folded, it deletes a field with no reducer and is a reducer's identity
// otherwise.
func (s State) IsDeleted(name string) bool {
	v, ok := s.d[name]
	return ok && isCleared(v)
}

// Parse unmarshals the state's fields into target, typically a pointer to a struct whose fields are matched
// by their JSON tags; any JSON-unmarshalable target works, a map included. State fields with no matching
// struct field are ignored, cleared fields are skipped, and struct fields with no matching state field keep
// their values. Parsing a zero State does nothing and returns nil.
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

// Clone returns a copy of the State backed by a freshly allocated map, so mutations to either side
// (Set/Del/Apply) do not affect the other. Field values are shared, which is safe because a stored value is
// an immutable byte slice - nothing can rewrite one in place - and it is what makes cloning a state with a
// large carried field cost a map entry rather than the field.
//
//	safe := state.Clone()
//	if err := state.Apply(changes, reducers); err != nil {
//	    state = safe // roll back to the state before the failed fold
//	}
func (s State) Clone() State {
	clone := State{d: make(map[string]jsontext.Value, len(s.d))}
	maps.Copy(clone.d, s.d)
	return clone
}

// Apply applies a step's changes onto this State, mutating the receiver: each write replaces its field, or
// removes it if the value is null, and each addition appends its elements to the field's value, which must be a
// list or absent. It is how a step's changes reach the state its successor runs on. It does not validate the values
// it applies (see ApplyAll).
func (s State) Apply(c Changes) error {
	return s.ApplyAll([]Changes{c}, nil)
}

// ApplyAll folds several Changes onto this State in order, mutating the receiver: the fold of a fan-in and of
// Continue's additional state. For each field:
//
//   - a write to a field with no reducer, or ReducerReplace, takes the new value, or removes the field if the
//     value is null;
//   - a write to any other field is combined through its reducer, whose base is this State's current value or
//     nil if it holds none. A null contributes nothing: it is the reducer's identity;
//   - an addition appends its elements to the field's current value, which must be a list or absent.
//
// Pass nil reducers to replace every field, as Apply does. Each combined field is folded once whatever the number of
// changes. It does not validate the values it folds: each must be well-formed JSON, as SetJSON requires, and a
// malformed one can fold into a malformed field without an error. On a reducer error the receiver is left partly
// folded; discard it.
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

// MarshalJSON serializes the State's fields as a JSON object, as encoding/json does.
func (s State) MarshalJSON() ([]byte, error) {
	return jsonv1.Marshal(s)
}

// MarshalJSONTo writes the State's fields as a JSON object.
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

// UnmarshalJSON populates the State from a JSON object. Reading is unaffected by how it got here: Get and
// the typed getters decode into whatever target you name, exactly as for a State built field by field.
//
// The whole document is validated here, so malformed input is an error now rather than a surprise later;
// individual field values are decoded when they are read, which is what lets a field be carried through a
// step without being expanded.
//
// The input must be a JSON object: it must begin with '{' and end with '}' (surrounding whitespace is
// ignored). Two inputs are tolerated as an empty State instead: an empty/nil payload, and a JSON "null" -
// matching an absent or NULL stored value (and a nil value marshaled to "null"). Anything else - a JSON
// array, number, string, or malformed bytes - is an error. The result is always initialized, so the
// mutating methods (Set/Apply), which do not allocate, are safe to call afterward.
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
