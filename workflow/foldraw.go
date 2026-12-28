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
	"encoding/json"
	"encoding/json/jsontext"
	"maps"
	"math/big"
	"strconv"

	"github.com/microbus-io/errors"
)

// foldRaw folds the contributions to a field, in order, onto its stored value with a combining reducer. It works on
// the JSON itself and never decodes a value into an any, so every number a fold does not compute keeps the literal it
// was written with, and every element and entry its bytes. A base that is absent or null is the reducer's identity; no
// contribution is null.
func foldRaw(r Reducer, base json.RawMessage, incoming []json.RawMessage) (json.RawMessage, error) {
	switch r {
	case ReducerAppend:
		return appendRaw(base, incoming, false)
	case ReducerConcat:
		return concatRaw(base, incoming)
	case ReducerUnion:
		return unionRaw(base, incoming)
	case ReducerMerge:
		return mergeRaw(base, incoming)
	case ReducerAdd, ReducerMin, ReducerMax:
		return numericRaw(r, base, incoming)
	case ReducerAnd, ReducerOr:
		return boolRaw(r, base, incoming)
	}
	return nil, errors.New("unknown reducer")
}

// numericRaw is ReducerAdd, ReducerMin and ReducerMax on number literals.
func numericRaw(r Reducer, base json.RawMessage, incoming []json.RawMessage) (json.RawMessage, error) {
	var acc json.Number
	if !isCleared(base) {
		b := bytes.TrimSpace(base)
		if !isNumberLiteral(b) {
			return nil, errors.New("base must be a number")
		}
		acc = json.Number(b)
	}
	for _, inc := range incoming {
		v := bytes.TrimSpace(inc)
		if !isNumberLiteral(v) {
			return nil, errors.New("incoming must be a number")
		}
		if acc == "" {
			acc = json.Number(v)
			continue
		}
		var err error
		if acc, err = numberApply(r, acc, json.Number(v)); err != nil {
			return nil, errors.Trace(err)
		}
	}
	return json.RawMessage(acc), nil
}

// numberApply folds two JSON numbers. Integers fold exactly, in arbitrary precision. Anything else folds in
// float64, as a reader decoding it into any would see it. min and max return the winning literal itself.
func numberApply(r Reducer, a, b json.Number) (json.Number, error) {
	x, xInt := new(big.Int).SetString(string(a), 10)
	y, yInt := new(big.Int).SetString(string(b), 10)
	if xInt && yInt {
		switch r {
		case ReducerAdd:
			return json.Number(x.Add(x, y).String()), nil
		case ReducerMin:
			if y.Cmp(x) < 0 {
				return b, nil
			}
			return a, nil
		default:
			if y.Cmp(x) > 0 {
				return b, nil
			}
			return a, nil
		}
	}
	fa, err := a.Float64()
	if err != nil {
		return "", errors.New("%s reducer: %w", string(r), err)
	}
	fb, err := b.Float64()
	if err != nil {
		return "", errors.New("%s reducer: %w", string(r), err)
	}
	switch r {
	case ReducerAdd:
		sum, err := json.Marshal(fa + fb)
		if err != nil {
			return "", errors.New("%s reducer: %w", string(r), err)
		}
		return json.Number(sum), nil
	case ReducerMin:
		if fb < fa {
			return b, nil
		}
		return a, nil
	default:
		if fb > fa {
			return b, nil
		}
		return a, nil
	}
}

// boolRaw is ReducerAnd and ReducerOr on the literals true and false.
func boolRaw(r Reducer, base json.RawMessage, incoming []json.RawMessage) (json.RawMessage, error) {
	parse := func(raw json.RawMessage) (v bool, ok bool) {
		switch string(bytes.TrimSpace(raw)) {
		case "true":
			return true, true
		case "false":
			return false, true
		}
		return false, false
	}
	acc := r == ReducerAnd // the identity
	if !isCleared(base) {
		b, ok := parse(base)
		if !ok {
			return nil, errors.New("base must be a bool")
		}
		acc = b
	}
	for _, inc := range incoming {
		v, ok := parse(inc)
		if !ok {
			return nil, errors.New("incoming must be a bool")
		}
		if r == ReducerAnd {
			acc = acc && v
		} else {
			acc = acc || v
		}
	}
	if acc {
		return json.RawMessage("true"), nil
	}
	return json.RawMessage("false"), nil
}

// mergeRaw is ReducerMerge on JSON objects, each entry's bytes kept.
func mergeRaw(base json.RawMessage, incoming []json.RawMessage) (json.RawMessage, error) {
	acc := map[string]json.RawMessage{}
	if !isCleared(base) {
		if err := json.Unmarshal(base, &acc); err != nil {
			return nil, errors.New("base must be an object: %w", err)
		}
	}
	for _, inc := range incoming {
		var entries map[string]json.RawMessage
		if err := json.Unmarshal(inc, &entries); err != nil {
			return nil, errors.New("incoming must be an object: %w", err)
		}
		maps.Copy(acc, entries)
	}
	merged, err := json.Marshal(acc)
	return merged, errors.Trace(err)
}

// unionRaw is ReducerUnion on JSON lists: a list contributes its elements and anything else is one element, and an
// element is skipped if its unionKeyRaw is already present. The base's own elements are all kept, duplicates included.
// Each element costs one lookup, so a wide fan-in stays linear.
func unionRaw(base json.RawMessage, incoming []json.RawMessage) (json.RawMessage, error) {
	seen := map[string]struct{}{}
	kept := make([]json.RawMessage, 0, len(incoming))
	add := func(elems []json.RawMessage, dedupe bool) error {
		for _, e := range elems {
			key, err := unionKeyRaw(e)
			if err != nil {
				return errors.Trace(err)
			}
			if _, dup := seen[key]; dup && dedupe {
				continue
			}
			seen[key] = struct{}{}
			kept = append(kept, e)
		}
		return nil
	}
	split := func(list json.RawMessage) (elems []json.RawMessage, err error) {
		err = json.Unmarshal(list, &elems)
		return elems, errors.Trace(err)
	}
	if !isCleared(base) {
		if !bytes.HasPrefix(bytes.TrimSpace(base), []byte("[")) {
			return nil, errors.New("base must be a list")
		}
		elems, err := split(base)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if err := add(elems, false); err != nil {
			return nil, errors.Trace(err)
		}
	}
	for _, inc := range incoming {
		elems := []json.RawMessage{inc}
		if bytes.HasPrefix(bytes.TrimSpace(inc), []byte("[")) {
			var err error
			if elems, err = split(inc); err != nil {
				return nil, errors.Trace(err)
			}
		}
		if err := add(elems, true); err != nil {
			return nil, errors.Trace(err)
		}
	}
	return joinList(kept), nil
}

// unionKeyRaw is what union compares an element by, its canonical JSON: names sorted, strings unescaped, and numbers
// by value, so 1, 1.0 and 1e0 are one element. An integer literal keeps its digits, so two ids past 2^53 that round to
// the same float64 stay two. Canonicalizing clamps a number past the float64 range to the largest float64, so an
// element holding one is keyed with its numbers as written instead: 1e400 and 1e500 stay two.
func unionKeyRaw(elem json.RawMessage) (string, error) {
	v := jsontext.Value(bytes.Clone(elem)) // Canonicalize rewrites the bytes in place
	if err := v.Canonicalize(jsontext.CanonicalizeRawInts(false)); err != nil {
		return "", errors.Trace(err)
	}
	// The scan runs only for a key that holds the largest float64, which a clamped number always leaves in it.
	if bytes.Contains(v, []byte("1.7976931348623157e+308")) && holdsOverflow(elem) {
		v = jsontext.Value(bytes.Clone(elem))
		if err := v.Canonicalize(jsontext.CanonicalizeRawInts(false), jsontext.CanonicalizeRawFloats(false)); err != nil {
			return "", errors.Trace(err)
		}
	}
	return string(v), nil
}

// holdsOverflow reports whether a JSON value holds a number past the float64 range, at any depth.
func holdsOverflow(value json.RawMessage) bool {
	dec := jsontext.NewDecoder(bytes.NewReader(value))
	for {
		tok, err := dec.ReadToken()
		if err != nil {
			return false // the end of the value
		}
		if tok.Kind() == jsontext.KindNumber {
			if _, err := strconv.ParseFloat(tok.String(), 64); err != nil {
				return true
			}
		}
	}
}

// joinList is the JSON list of the elements, or runs of elements, in parts.
func joinList[T ~[]byte](parts []T) json.RawMessage {
	size := 2
	for _, p := range parts {
		size += len(p) + 1
	}
	out := make([]byte, 0, size)
	out = append(out, '[')
	for i, p := range parts {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(out, p...)
	}
	return append(out, ']')
}

// concatRaw is ReducerConcat on JSON bytes: base's string followed by each incoming string, spliced between the quotes
// rather than decoded. JSON escapes are self-contained, so the joined bytes decode to the joined string. A base that
// is absent or null is the empty string; a base or an incoming value that is not a string is an error, as it is for
// the reducer.
func concatRaw(base json.RawMessage, incoming []json.RawMessage) (json.RawMessage, error) {
	isString := func(v []byte) bool { return len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' }
	parts := make([][]byte, 0, len(incoming)+1)
	size := 2
	b := bytes.TrimSpace(base)
	switch {
	case len(b) == 0 || bytes.Equal(b, []byte("null")):
	case isString(b):
		parts = append(parts, b[1:len(b)-1])
		size += len(b) - 2
	default:
		return nil, errors.New("base must be a string")
	}
	for _, inc := range incoming {
		v := bytes.TrimSpace(inc)
		if !isString(v) {
			return nil, errors.New("incoming must be a string")
		}
		parts = append(parts, v[1:len(v)-1])
		size += len(v) - 2
	}
	out := make([]byte, 0, size)
	out = append(out, '"')
	for _, p := range parts {
		out = append(out, p...)
	}
	return append(out, '"'), nil
}

// appendRaw is ReducerAppend on JSON bytes: the elements of base followed by those of each incoming value, where
// an incoming list contributes its elements and anything else is one element. The bytes are spliced, never
// decoded, so a long list costs a copy rather than a decode and re-encode. A base that is absent or null is the
// empty list; a base that is not a list is an error, as it is for the reducer, unless bareBase says a single
// value stored by an older writer stands for the one-element list it is. Every input is already valid JSON: it
// was marshalled by Set or read from a column or a decoded payload.
func appendRaw(base json.RawMessage, incoming []json.RawMessage, bareBase bool) (json.RawMessage, error) {
	parts := make([][]byte, 0, len(incoming)+1)
	add := func(elems []byte) {
		if len(elems) > 0 {
			parts = append(parts, elems)
		}
	}
	b := bytes.TrimSpace(base)
	switch {
	case len(b) == 0 || bytes.Equal(b, []byte("null")):
	case b[0] == '[':
		add(listElements(b))
	case bareBase:
		add(b)
	default:
		return nil, errors.New("base must be a list")
	}
	for _, inc := range incoming {
		v := bytes.TrimSpace(inc)
		if len(v) > 0 && v[0] == '[' {
			add(listElements(v))
		} else {
			add(v)
		}
	}
	return joinList(parts), nil
}

// listElements is what lies between a JSON list's brackets, trimmed; empty for an empty list.
func listElements(list []byte) []byte {
	return bytes.TrimSpace(list[1 : len(list)-1])
}
