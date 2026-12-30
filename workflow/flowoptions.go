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

// FlowOptions sets a new flow's policy. In Create and Run a nil *FlowOptions, or any zero field, uses the engine's
// defaults. In Continue and Fork it inherits from the flow continued or forked, and a field that is set replaces the
// inherited value. DeleteOnCompletion is never inherited.
type FlowOptions struct {
	// Priority orders flows competing for workers: between 1 and the engine's maximum
	// priority (5 by default), lower runs first. Zero means "unset": in Create and Run it takes the
	// midpoint of the range (3 by default), and in Continue and Fork it inherits. A value outside the range is refused.
	Priority int `json:"priority,omitzero" dv8:"val>=0"`
	// FairnessKey groups flows for fair scheduling, typically a tenant.
	// Empty uses the "" bucket. A key is at most 256 ASCII letters, digits, '-', '_'
	// and '.'; Create rejects any other. Continue and Fork cannot move a flow back to the "" bucket, since an empty
	// key inherits.
	FairnessKey string `json:"fairnessKey,omitzero" dv8:"len<=256,regexp ^[A-Za-z0-9_.-]*$"`
	// FairnessWeight is the relative dispatch share of the fairness key, a whole number from 1 to
	// 1,000,000: a key at weight 4000 gets about 4x the share of a key at weight 1000. Zero uses a weight
	// of 1000. Create rejects a negative weight and one above 1,000,000. In Continue and Fork a zero weight inherits,
	// unless FairnessKey names a different key: the weight is then the default, as in Create.
	FairnessWeight int `json:"fairnessWeight,omitzero" dv8:"val>=0,val<=1000000"`
	// TimeBudget overrides the engine's default per-task time budget for this flow, bounding every
	// ExecuteTask call's context deadline. Subgraph descendants inherit it. Zero uses the engine's
	// SetTimeBudget default in Create and Run, and inherits in Continue and Fork. Frozen when the flow is made
	// and immutable for the flow's life; a per-task default, not a flow-wide deadline. It runs from when a
	// replica takes the step up, so the engine's own reads before the call count against it; a budget spent
	// before the call fails the task as a timeout without calling it.
	//
	// Create rejects a negative value, or a positive one below 1ms - the budget is persisted in
	// milliseconds, so a sub-millisecond value would truncate to zero and dispatch every task with a
	// deadline that has already passed - and one over 24 days. A task that waits for days should Sleep or
	// Interrupt instead.
	//
	// In JSON it is "timeBudgetMillis", an integer number of milliseconds, a positive fraction of one rounded up.
	TimeBudget time.Duration `json:"-" dv8:"val>=0,val<=576h"`
	// DeleteOnCompletion marks the flow (and its subgraph subtree) for deletion once it completes
	// successfully - for fire-and-forget jobs whose output is not retained. A failed, terminated or
	// cancelled flow is archived like any other. Deletion is deferred: the flow lingers for a short grace window during
	// which its outcome stays observable (Await/Snapshot return the completed FlowOutcome), then a
	// background deletion removes it and reads return "flow not found". During the window the flow is in
	// no list, since it is never archived, and History 404s.
	DeleteOnCompletion bool `json:"deleteOnCompletion,omitzero"`
	// Baggage is opaque, host-defined context (identity/claims, tenant, locale, ...) carried with the
	// flow. The engine never interprets it: it is set once here, stored on the flow, inherited by
	// subgraphs, Continue and Fork, and delivered to every Host LoadGraph/ExecuteTask call via the dispatch
	// context - read it with BaggageFrom(ctx). Any JSON-marshalable object (a struct or map); the host
	// receives it back as a workflow.State, exactly like flow state. Any other value - a string, an array, a []byte -
	// is refused.
	//
	// In Continue and Fork, Baggage that is set replaces the inherited baggage whole, and a nil one inherits it. A host
	// that carries its caller's identity here must therefore set it for a caller that has none: pass an empty object,
	// such as map[string]any{}, which clears it. A nil map or pointer clears it too. In JSON an absent or null "baggage"
	// inherits, so a client that writes the JSON itself sends {} to clear it.
	Baggage any `json:"baggage,omitzero" dv8:"-"`
}

// flowOptionsJSON is FlowOptions' JSON form: its fields but TimeBudget, which goes as whole milliseconds.
type flowOptionsJSON struct {
	*flowOptionsFields
	TimeBudgetMillis *int64 `json:"timeBudgetMillis,omitzero"`
}

// flowOptionsFields is FlowOptions without its methods, so the JSON form can embed it without recursing.
type flowOptionsFields FlowOptions

// MarshalJSON encodes the options, TimeBudget as "timeBudgetMillis". Baggage that is set is never encoded as null, which
// reads back as not set: a nil map or pointer is encoded as an empty object.
func (o FlowOptions) MarshalJSON() ([]byte, error) {
	return jsonv1.Marshal(o)
}

// MarshalJSONTo writes the options as MarshalJSON describes. A time.Duration in Baggage is an integer number of
// nanoseconds.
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

// UnmarshalJSON decodes the options, TimeBudget from "timeBudgetMillis". An absent field leaves the value as it was,
// and a "baggage" replaces it whole. On an error the options are unchanged.
func (o *FlowOptions) UnmarshalJSON(data []byte) error {
	return json.Unmarshal(data, o)
}

// UnmarshalJSONFrom reads the options as UnmarshalJSON does.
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
