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
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"time"

	"github.com/microbus-io/errors"
)

// FlowOptions sets how a new flow is scheduled, how long its tasks may run, what context it carries and whether it is
// deleted when it completes.
//
// In Create and Run, nil options, or a field left at zero, take the engine's defaults. In Continue and Fork, they take
// the value of the flow that is continued or forked, and a field that is set replaces it. DeleteOnCompletion defaults
// to false, and a new FairnessKey uses the default weight unless one is set. Out-of-range values return 400.
type FlowOptions struct {
	// Priority orders the flows that compete for workers: a lower number runs first. It ranges from 1 to the engine's
	// maximum priority, which is 5 unless SetMaxPriority changes it. Zero means unset: Create and Run then take the
	// midpoint of the range, rounded down (3 by default), and Continue and Fork inherit.
	Priority int `json:"priority,omitzero" dv8:"val>=0"`
	// FairnessKey groups flows that share workers fairly with those of other keys at the same priority. It is typically a
	// tenant. Flows with an empty key form a group of their own. A key is at most 256 ASCII letters, digits, '-', '_'
	// and '.'. In Continue and Fork an empty key inherits, so they cannot move a flow back to the group of the empty key.
	FairnessKey string `json:"fairnessKey,omitzero" dv8:"len<=256,regexp ^[A-Za-z0-9_.-]*$"`
	// FairnessWeight is the share of the workers that the flow's fairness key gets, relative to the other keys: a key at
	// weight 4000 gets about 4 times the share of a key at weight 1000. It is a whole number from 1 to 1,000,000, and zero
	// means unset. Create and Run then use 1000. Continue and Fork inherit, unless FairnessKey names a different key: the
	// weight is then 1000 too. Give the flows of one key the same weight: where they differ, the lowest weight among the
	// steps that are ready to run applies to the whole key.
	FairnessWeight int `json:"fairnessWeight,omitzero" dv8:"val>=0,val<=1000000"`
	// TimeBudget limits how long each execution of a task may take. It is not a limit on the whole flow. The context that
	// the host's ExecuteTask receives expires when the budget runs out. Zero means unset: Create and Run then use the
	// engine's default, which SetTimeBudget sets, and Continue and Fork inherit. The budget is fixed for the life of the
	// flow, and the subgraphs that it calls inherit it.
	//
	// The budget starts when a replica takes up the step, so the time that the engine needs to load the step counts
	// against it. If that uses up the budget, the step receives a timeout without calling the task. If a task
	// ignores its deadline, it can continue running and the engine may accept a late result or run the task again.
	//
	// The budget is from 1 millisecond to 24 days, in whole milliseconds with any fraction dropped. For a task that waits
	// for days, use Flow.Sleep or Flow.Interrupt instead of a long budget.
	//
	// In JSON it is "timeBudgetMillis", an integer number of milliseconds, with any fraction rounded up.
	TimeBudget time.Duration `json:"-" dv8:"val>=0,val<=576h"`
	// DeleteOnCompletion deletes the flow and its subgraphs once the flow completes successfully, for a job whose output
	// nobody needs later. A flow that ends failed, terminated or cancelled is kept like any other.
	//
	// The flow is deleted about a minute after it completes. During that minute Await and Snapshot still return its
	// outcome, but no list includes it, and History and Summary return a 404. Afterwards every read returns a 404.
	DeleteOnCompletion bool `json:"deleteOnCompletion,omitzero"`
	// Baggage is context that the host carries with the flow, such as the identity of the caller, the tenant or the
	// locale. The engine does not interpret it. Every call of the host's LoadGraph and ExecuteTask for this flow has it on
	// its context, where BaggageFrom reads it as a State. The subgraphs that the flow calls inherit it.
	//
	// Do not put credentials in it, such as an access token. It is stored in the clear for as long as the flow. Carry
	// who the caller is, and have the host make a token for each call.
	//
	// Baggage is any value that encodes to a JSON object, such as a struct or a map with string keys. A string, a list or
	// a []byte is refused.
	//
	// In Continue and Fork, a nil Baggage inherits that of the original flow, so the new flow runs with the identity of
	// the original's caller. Baggage that is set replaces the inherited baggage as a whole, not field by field. If your
	// host carries its caller's identity here and the caller has none, pass an empty object such as map[string]any{} to
	// clear it. A nil map or a nil pointer clears it too. In JSON, an absent or null "baggage" inherits, and {} clears.
	Baggage any `json:"baggage,omitzero" dv8:"-"`
}

// flowOptionsJSON is FlowOptions' JSON form: its fields but TimeBudget, which goes as whole milliseconds.
type flowOptionsJSON struct {
	*flowOptionsFields
	TimeBudgetMillis *int64 `json:"timeBudgetMillis,omitzero"`
}

// flowOptionsFields is FlowOptions without its methods, so the JSON form can embed it without recursing.
type flowOptionsFields FlowOptions

// MarshalJSON encodes the options as JSON, with TimeBudget as "timeBudgetMillis". Baggage that is a nil map or a nil
// pointer is encoded as an empty object rather than null, which would read back as not set.
func (o FlowOptions) MarshalJSON() ([]byte, error) {
	return jsonv1.Marshal(o)
}

// MarshalJSONTo writes the options as JSON, in the form that [FlowOptions.MarshalJSON] describes. A time.Duration in
// Baggage is written as an integer number of nanoseconds.
func (o FlowOptions) MarshalJSONTo(enc *jsontext.Encoder) error {
	if o.Baggage != nil {
		baggage, err := json.Marshal(o.Baggage, enc.Options(), valueOptions)
		if err != nil {
			return errors.Trace(err)
		}
		// A nil map or pointer in the interface is how a caller says "no identity". Sent as null it would decode to a nil
		// Baggage, and a Continue or Fork would then run as its source's identity.
		if string(baggage) == "null" {
			baggage = []byte("{}")
		}
		o.Baggage = jsontext.Value(baggage)
	}
	w := flowOptionsJSON{flowOptionsFields: (*flowOptionsFields)(&o)}
	if o.TimeBudget != 0 {
		ms := millisRoundedUp(o.TimeBudget)
		w.TimeBudgetMillis = &ms
	}
	return json.MarshalEncode(enc, w, wireOptions)
}

// UnmarshalJSON decodes the options from JSON, with TimeBudget from "timeBudgetMillis". A field that is absent keeps
// the value that it had. A "baggage" replaces Baggage as a whole, and a null one sets it to nil. Use the decoded
// options only after the call succeeds.
func (o *FlowOptions) UnmarshalJSON(data []byte) error {
	return json.Unmarshal(data, o)
}

// UnmarshalJSONFrom reads the options from JSON as [FlowOptions.UnmarshalJSON] does.
func (o *FlowOptions) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	decoded := *o
	w := struct {
		flowOptionsJSON
		// Read apart, since decoding into Baggage would merge an object into the one it holds, a map its caller may share.
		Baggage jsontext.Value `json:"baggage"`
	}{flowOptionsJSON: flowOptionsJSON{flowOptionsFields: (*flowOptionsFields)(&decoded)}}
	if err := decodeStrict(dec, &w); err != nil {
		return err
	}
	if w.TimeBudgetMillis != nil {
		decoded.TimeBudget = durationOfMillis(*w.TimeBudgetMillis)
	}
	if w.Baggage != nil {
		decoded.Baggage = nil
		if err := json.Unmarshal(w.Baggage, &decoded.Baggage); err != nil {
			return err
		}
	}
	*o = decoded
	return nil
}
