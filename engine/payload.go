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
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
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

// marshalPayload encodes a value for a payload column, checked as checkPayload does. The encoder refuses what a
// database or a later read of the column would: invalid UTF-8, an unpaired surrogate escape, an object with two members
// of one name. A value that does not encode, a NaN included, is a 400 naming where in it the problem is, and a
// permanentError like checkPayload's: it will not encode on a retry either.
func (e *Engine) marshalPayload(what string, value any) ([]byte, error) {
	payload, err := json.Marshal(value, jsonv1.FormatDurationAsNano(true))
	if err != nil {
		return nil, errors.Trace(&permanentError{errors.New("%s cannot be encoded as JSON: %w", what, err)}, http.StatusBadRequest)
	}
	if err := e.checkPayload(what, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

// checkPayload refuses a payload over the size limit, naming what it is, its size, its largest field and the limit (a
// 413). The error is a permanentError: the verdict is a pure function of the data, so persist must not retry it and
// settlePersist fails the step without counting a write the database refused.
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
	return nil
}

// unstorableText names what in a text a dialect refuses to store, or returns "" if nothing is: invalid UTF-8, which
// PostgreSQL's TEXT and MySQL's utf8mb4 columns refuse, and a NUL byte, which PostgreSQL refuses. SQLite and SQL
// Server store both, so refusing them on every dialect is what keeps a call that works on one from failing on another.
// It is for text stored as it is, a reason or a filter; the encoder refuses both in a payload.
func unstorableText(text []byte) string {
	if !utf8.Valid(text) {
		return "invalid UTF-8"
	}
	if bytes.IndexByte(text, 0) >= 0 {
		return "a NUL character"
	}
	return ""
}

// largestField returns the name and size of the largest top-level field of a JSON object, or "" if payload is
// not one. It decodes the whole payload, so it runs only on the way to an error.
func largestField(payload []byte) (name string, size int) {
	var fields map[string]jsontext.Value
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
// that still needs a per-driver form: 0x7B7D on SQL Server, and `CAST(col AS TEXT)='{}'` on SQLite, which stores a
// bound []byte as a BLOB.)
var emptyJSON = []byte("{}")
