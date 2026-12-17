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
	"encoding/json"
	"time"

	"github.com/microbus-io/errors"
)

// FlowOptions sets a flow's policy at genesis - Create or Run only. Derived operations (Continue, Fork)
// do not take FlowOptions; they inherit policy from their source, so the operation is the
// inherit-vs-default selector. A nil *FlowOptions, or any zero field, uses the engine's defaults.
type FlowOptions struct {
	// Priority orders flows competing for workers: between 1 and the engine's maximum
	// priority (5 by default), lower runs first. Zero means "unset" and takes the
	// midpoint of the range (3 by default). Create rejects a value outside the range.
	Priority int `json:"priority,omitzero"`
	// FairnessKey groups flows for fair scheduling, typically a tenant.
	// Empty uses the "" bucket. A key is at most 256 ASCII letters, digits, '-', '_'
	// and '.'; Create rejects any other.
	FairnessKey string `json:"fairnessKey,omitzero"`
	// FairnessWeight is the relative dispatch share of the fairness key, a whole number from 1 to
	// 1,000,000: a key at weight 4 gets about 4x the share of a key at weight 1. Zero uses a weight
	// of 1. Create rejects a negative weight and one above 1,000,000.
	FairnessWeight int `json:"fairnessWeight,omitzero"`
	// TimeBudget overrides the engine's default per-task time budget for this flow, bounding every
	// ExecuteTask call's context deadline. Subgraph descendants inherit it. Zero uses the engine's
	// SetTimeBudget default. Frozen at Create and immutable for the flow's life; a per-task default, not a
	// flow-wide deadline. It runs from when a replica takes the step up, so the engine's own reads before the
	// call count against it; a budget spent before the call fails the task as a timeout without calling it.
	//
	// Create rejects a negative value, or a positive one below 1ms - the budget is persisted in
	// milliseconds, so a sub-millisecond value would truncate to zero and dispatch every task with a
	// deadline that has already passed - and one over 24 days. A task that waits for days should Sleep or
	// Interrupt instead.
	//
	// In JSON it is "timeBudgetMillis", an integer number of milliseconds, a positive fraction of one rounded up.
	TimeBudget time.Duration `json:"-"`
	// DeleteOnCompletion marks the flow (and its subgraph subtree) for deletion once it completes
	// successfully - for fire-and-forget jobs whose output is not retained. A failed, terminated or
	// cancelled flow is archived like any other. Deletion is deferred: the flow lingers for a short grace window during
	// which its outcome stays observable (Await/Snapshot return the completed FlowOutcome), then a
	// background deletion removes it and reads return "flow not found". During the window the flow is in
	// no list, since it is never archived, and History 404s.
	DeleteOnCompletion bool `json:"deleteOnCompletion,omitzero"`
	// Baggage is opaque, host-defined context (identity/claims, tenant, locale, ...) carried with the
	// flow. The engine never interprets it: it is set once here, stored on the flow, inherited by
	// subgraphs and Continue, and delivered to every Host LoadGraph/ExecuteTask call via the dispatch
	// context - read it with BaggageFrom(ctx). Any JSON-marshalable object (a struct or map); the host
	// receives it back as a workflow.State, exactly like flow state. A non-object value is delivered as an empty State.
	Baggage any `json:"baggage,omitzero"`
}

// flowOptionsJSON is FlowOptions' JSON form: its fields but TimeBudget, which goes as whole milliseconds.
type flowOptionsJSON struct {
	*flowOptionsFields
	TimeBudgetMillis *int64 `json:"timeBudgetMillis,omitempty"`
}

// flowOptionsFields is FlowOptions without its methods, so the JSON form can embed it without recursing.
type flowOptionsFields FlowOptions

// MarshalJSON encodes the options, TimeBudget as "timeBudgetMillis".
func (o FlowOptions) MarshalJSON() ([]byte, error) {
	w := flowOptionsJSON{flowOptionsFields: (*flowOptionsFields)(&o)}
	if o.TimeBudget != 0 {
		ms := millisRoundedUp(o.TimeBudget)
		w.TimeBudgetMillis = &ms
	}
	b, err := json.Marshal(w)
	return b, errors.Trace(err)
}

// UnmarshalJSON decodes the options, TimeBudget from "timeBudgetMillis". An absent field leaves the value as it was.
func (o *FlowOptions) UnmarshalJSON(data []byte) error {
	w := flowOptionsJSON{flowOptionsFields: (*flowOptionsFields)(o)}
	if err := json.Unmarshal(data, &w); err != nil {
		return errors.Trace(err)
	}
	if w.TimeBudgetMillis != nil {
		o.TimeBudget = durationOfMillis(*w.TimeBudgetMillis)
	}
	return nil
}
