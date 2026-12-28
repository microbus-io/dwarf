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
)

// valueOptions encode and decode what a caller hands a State or takes from one. A time.Duration, which has no default
// form, is an integer number of nanoseconds.
var valueOptions = jsonv1.FormatDurationAsNano(true)

// storedOptions encode what a State holds. The names of an object are sorted, so that a task which decodes a value and
// sets it again spells it as it was handed, and a list it extends is found by comparing bytes.
var storedOptions = json.JoinOptions(valueOptions, json.Deterministic(true))

// wireOptions keep a caller's options that respell or drop values from the fields dwarf itself writes, which their
// reader decodes with none.
var wireOptions = json.JoinOptions(json.StringifyNumbers(false), json.OmitZeroStructFields(false), json.WithMarshalers(new(json.Marshalers)))

// decodeStrict reads the decoder's next value into v the same way whatever the caller's options: a name matches
// exactly, and a duplicate one is an error. The value is read whole and decoded on its own. Decoding it with
// json.UnmarshalDecode and stricter options instead loses the error for a caller on encoding/json, which finds its
// decoder's namespaces invalidated and reports that.
func decodeStrict(dec *jsontext.Decoder, v any) error {
	data, err := dec.ReadValue()
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

// isCleared reports whether a stored field holds a null - what Set(name, nil) stores, and the form a JSON null
// takes coming from a column or off the wire. A null means "nothing": it deletes a field with no reducer and is
// a reducer's identity (see State.Apply).
//
// A null has two spellings and both must match: a Go nil jsontext.Value and the bytes `null`. A nil jsontext.Value
// is encoded as `null`, so the two are one value; a check that missed either would make a
// null read back from a column stop meaning "nothing".
func isCleared(raw jsontext.Value) bool {
	raw = bytes.TrimSpace(raw)
	return len(raw) == 0 || bytes.Equal(raw, []byte("null"))
}
