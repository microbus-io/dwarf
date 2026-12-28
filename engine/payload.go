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
	"encoding/json"
	"encoding/json/jsontext"
	"maps"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
)

/*
maxPayloadBytes is the largest JSON value the engine writes into one payload column, one figure for every
dialect. MySQL and MariaDB cap a whole statement, and a whole row sent back, at max_allowed_packet, which the
deployment doc asks to be set to 512M: a step row holds its state and its changes side by side, the claim and the
fan-in read them together, and each can be this large. PostgreSQL's TEXT, SQL Server's VARBINARY(MAX) and SQLite's
default SQLITE_MAX_LENGTH are several times larger. Every dialect stores the JSON text as written, so the text is
what is measured.
*/
const maxPayloadBytes = 256_000_000

// checkPayload refuses a payload the engine must not write into a payload column, naming what it is: one over the
// size limit, with its size, its largest field and the limit (a 413), or one holding what unstorableJSON names, with
// the field that holds it (a 400). The error is a permanentError: either verdict is a pure function of the data, so
// persist must not retry it and settlePersist fails the step without counting a write the database refused.
func (e *Engine) checkPayload(what string, payload []byte) error {
	// what can name a task, and a task name may hold a '%', so it is an argument, never part of the pattern.
	if len(payload) > e.maxPayloadBytes {
		msg := "%s is %d bytes, over the %d-byte limit"
		args := []any{what, len(payload), e.maxPayloadBytes}
		if name, size := largestField(payload); name != "" {
			msg += "; its largest field, %q, is %d bytes"
			args = append(args, name, size)
		}
		return errors.Trace(&permanentError{errors.New(msg, args...)}, http.StatusRequestEntityTooLarge)
	}
	if problem := unstorableJSON(payload); problem != "" {
		msg := "%s holds %s"
		args := []any{what, problem}
		if name := fieldHolding(payload, func(v []byte) bool { return unstorableJSON(v) != "" }); name != "" {
			msg += " in field %q"
			args = append(args, name)
		}
		msg += ", which cannot be stored"
		if problem != duplicateName {
			msg += "; carry binary data base64-encoded"
		}
		return errors.Trace(&permanentError{errors.New(msg, args...)}, http.StatusBadRequest)
	}
	return nil
}

// duplicateName is what unstorableJSON calls an object that holds two members of one name.
const duplicateName = "a duplicate member name"

// unstorableJSON names what in a JSON payload must not be stored, or returns "" if nothing is: what unstorableText
// names, and what a strict JSON decoder refuses in a well-formed document, an unpaired surrogate escape or an object
// with two members of one name. Stored, either would fail the first strict read of the state that holds it, such as
// any when expression's, whatever field it reads. Malformed JSON is not named: marshalling refuses it.
func unstorableJSON(payload []byte) string {
	if problem := unstorableText(payload); problem != "" {
		return problem
	}
	v := jsontext.Value(payload)
	switch {
	case v.IsValid():
		return ""
	case v.IsValid(jsontext.AllowInvalidUTF8(true)):
		return "an unpaired surrogate escape"
	case v.IsValid(jsontext.AllowInvalidUTF8(true), jsontext.AllowDuplicateNames(true)):
		return duplicateName
	}
	return ""
}

// unstorableText names what in a payload a dialect refuses to store, or returns "" if nothing is: invalid UTF-8, which
// PostgreSQL's TEXT and MySQL's utf8mb4 columns refuse, and a NUL byte, which PostgreSQL refuses. SQLite and SQL
// Server store both, so refusing them on every dialect is what keeps a flow that runs on one from failing on another.
// Both arrive only in bytes passed through as given (a json.RawMessage, a remote host's changes): encoding/json
// replaces invalid UTF-8 with U+FFFD and writes a NUL as the escape \u0000, which every column stores as written.
func unstorableText(payload []byte) string {
	if !utf8.Valid(payload) {
		return "invalid UTF-8"
	}
	if bytes.IndexByte(payload, 0) >= 0 {
		return "a NUL character"
	}
	return ""
}

// largestField returns the name and size of the largest top-level field of a JSON object, or "" if payload is
// not one. It decodes the whole payload, so it runs only on the way to an error.
func largestField(payload []byte) (name string, size int) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(payload, &fields) != nil {
		return "", 0
	}
	for k, v := range fields {
		if len(v) > size {
			name, size = k, len(v)
		}
	}
	return fieldOfKey(name), size
}

// fieldHolding returns the name of the first top-level field of a JSON object, in key order, whose value satisfies
// bad, or "" if there is none or payload is not an object. It decodes the whole payload, so it runs only on the way
// to an error.
func fieldHolding(payload []byte, bad func(value []byte) bool) string {
	var fields map[string]json.RawMessage
	if json.Unmarshal(payload, &fields) != nil {
		return ""
	}
	for _, k := range slices.Sorted(maps.Keys(fields)) {
		if bad(fields[k]) {
			return fieldOfKey(k)
		}
	}
	return ""
}

// fieldOfKey is the field a payload's top-level key names: an addition in a changes column is reported under its
// field's name.
func fieldOfKey(key string) string {
	return strings.TrimSuffix(key, workflow.AdditionSuffix)
}

// emptyJSON is the empty JSON object, as a BIND value rather than an inline SQL literal.
//
// Every reset of a payload column (`state`/`changes`/`state_refs`/`interrupt_payload`/`resume_data`/
// `subgraph_result`) must bind this instead of writing `SET col='{}'`. Those columns are `VARBINARY(MAX)` on
// SQL Server (see the migrations), and a T-SQL `'{}'` literal is a *varchar*, so an inline assignment fails
// outright: `Implicit conversion from data type varchar to varbinary(max) is not allowed`. Binding a []byte
// sends the matching type and needs no per-driver branch at all - MySQL's `LONGTEXT`, PostgreSQL's and SQLite's
// `TEXT`, and SQL Server's `VARBINARY` all accept it. (A *comparison* against a payload column is the one place
// that still needs a per-driver form - see the `interrupt_payload` empty-guard in execution.go.)
var emptyJSON = []byte("{}")
