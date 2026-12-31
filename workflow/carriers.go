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
	"io"
	"math"
	"net/http"
	"time"

	"github.com/microbus-io/errors"
)

// CarrierVersion is the newest version of a Flow's JSON format that this build reads and writes. The JSON of a Flow
// holds its version in the "v" field. A Flow is encoded in the version that it was decoded with, or in CarrierVersion
// if it was never decoded. So a task server replies in the version of its request, and an older host can read the
// reply.
//
// Decoding fails with status 400 if "v" is missing or is not a positive integer, and with status 501 if it is newer
// than CarrierVersion, in which case the error names both versions. An older version that this build still reads is
// accepted.
const CarrierVersion = 1

// Carrier is one direction of a Flow's JSON format, for a task that runs in another process than its host. It encodes
// only the fields of its direction. When decoding, it sets only those fields on its Flow and ignores the rest of the
// body. Pass it to encoding/json/v2, or to encoding/json, wherever a value goes:
//
//	body, err := json.Marshal(workflow.RequestCarrier(flow))         // host: send the request
//	err = json.UnmarshalRead(r.Body, workflow.RequestCarrier(&flow)) // task server: read it
//	err = json.MarshalWrite(w, workflow.ResultCarrier(&flow))        // task server: send the result
//	err = json.Unmarshal(respBody, workflow.ResultCarrier(flow))     // host: read it onto the flow
//
// The carriers are optional. A Flow's own MarshalJSON and UnmarshalJSON carry every field in both directions, and
// either way the engine reads only the task's changes and control signals from the reply. The carriers leave the state
// out of the result, which can halve what crosses the wire if the state is large, and keep a reply from setting
// anything else on the host's Flow.
//
// Durations cross the wire in milliseconds. sleepMillis drops fractional milliseconds. backoffInitialDelayMillis
// and backoffMaxDelayMillis round positive fractional milliseconds up.
//
// For a truncated body, encoding/json/v2 reports a carrier error with status 400. The older encoding/json package
// can reject the same body before calling the carrier, so its syntax error has no status, and reads as a 500.
type Carrier interface {
	json.MarshalerTo
	json.UnmarshalerFrom
	json.Marshaler
	json.Unmarshaler
}

// RequestCarrier returns the request direction of f's JSON format, from host to task server. It holds:
//   - the state, and the changes of the step's earlier runs, which the state already includes
//   - the flow key and the step key, the timestamps, the attempt and the redeliveries
//   - the answer to an earlier Interrupt, or the result of an earlier Subgraph
//   - the flow's cancellation, if the step runs after its flow was cancelled
//
// Decoding sets those fields on f. It also clears f's control signals, such as a Goto or a Retry, so a request cannot
// hold one.
func RequestCarrier(f *Flow) Carrier {
	return &requestCarrier{f: f}
}

// ResultCarrier returns the result direction of f's JSON format, from task server to host: the step's changes, and the
// control signals Goto, Retry with its backoff, Sleep, Interrupt with its name and payload, and Subgraph with its
// input. Decoding sets those fields on f and leaves everything else as it was, the state included, so f's getters do
// not return what the task wrote.
//
// The changes of the reply replace those that f holds. A task server that does not build its reply from the decoded
// Flow must therefore start from the changes in the request, or what the step's earlier runs wrote is lost.
//
// A reply from a task that called Redeliver decodes without an error, so that the host's [ValidateResult] can refuse
// it.
func ResultCarrier(f *Flow) Carrier {
	return &resultCarrier{f: f}
}

// flowJSON is the wire format for Flow. Every field but V is omitted when zero, so a direction's encoding is
// this struct with the other direction's fields left zero. Durations go out as whole milliseconds under names
// that say so: the engine schedules at millisecond resolution, and a reader in any language can take an
// integer at its word. A sleep is truncated, as the engine truncates it; a backoff delay is rounded up, so a
// positive one never arrives as 0.
type flowJSON struct {
	V                         *int                `json:"v,omitzero"`
	FlowKey                   string              `json:"flowKey,omitzero"`
	StepKey                   string              `json:"stepKey,omitzero"`
	State                     State               `json:"state,omitzero"`
	Changes                   Changes             `json:"changes,omitzero"`
	Goto                      string              `json:"goto,omitzero"`
	Retry                     bool                `json:"retry,omitzero"`
	Redeliver                 bool                `json:"redeliver,omitzero"`
	SleepMillis               int64               `json:"sleepMillis,omitzero"`
	Interrupt                 bool                `json:"interrupt,omitzero"`
	InterruptName             string              `json:"interruptName,omitzero"`
	InterruptPayload          State               `json:"interruptPayload,omitzero"`
	SubgraphURL               string              `json:"subgraphURL,omitzero"`
	SubgraphInput             State               `json:"subgraphInput,omitzero"`
	InterruptDone             bool                `json:"interruptDone,omitzero"`
	ResumeData                State               `json:"resumeData,omitzero"`
	SubgraphDone              bool                `json:"subgraphDone,omitzero"`
	SubgraphResult            State               `json:"subgraphResult,omitzero"`
	SubgraphError             *errors.TracedError `json:"subgraphError,omitzero"`
	CancelledError            *errors.TracedError `json:"cancelledError,omitzero"`
	Attempt                   int                 `json:"attempt,omitzero"`
	Redeliveries              int                 `json:"redeliveries,omitzero"`
	BackoffInitialDelayMillis int64               `json:"backoffInitialDelayMillis,omitzero"`
	BackoffDelayMultiplier    float64             `json:"backoffDelayMultiplier,omitzero"`
	BackoffMaxDelayMillis     int64               `json:"backoffMaxDelayMillis,omitzero"`
	CreatedAt                 time.Time           `json:"createdAt,omitzero"`
	UpdatedAt                 time.Time           `json:"updatedAt,omitzero"`
	StepCreatedAt             time.Time           `json:"stepCreatedAt,omitzero"`
}

// MarshalJSON encodes every field of the Flow, those of a request and those of a result, in the version that the Flow
// was decoded with, or in CarrierVersion if it was never decoded. A host or a task server may use it as its wire
// format, while RequestCarrier and ResultCarrier encode one direction each.
func (f *Flow) MarshalJSON() ([]byte, error) { return jsonv1.Marshal(f) }

// MarshalJSONTo writes the Flow as MarshalJSON describes.
func (f *Flow) MarshalJSONTo(enc *jsontext.Encoder) error {
	w := f.versioned()
	f.putRequest(&w)
	f.putResult(&w)
	return json.MarshalEncode(enc, w, wireOptions)
}

// UnmarshalJSON decodes every field of the Flow, those of a request and those of a result, and replaces what the Flow
// held. It fails with status 400 if the version in "v" is missing or is not a positive integer, and with status 501 if
// it is newer than CarrierVersion. Use the decoded Flow only after the call succeeds.
func (f *Flow) UnmarshalJSON(data []byte) error { return json.Unmarshal(data, f) }

// UnmarshalJSONFrom reads the Flow as UnmarshalJSON describes.
func (f *Flow) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	w, v, err := decodeCarrier(dec)
	if err != nil {
		return err
	}
	f.takeRequest(&w)
	f.takeResult(&w)
	f.carrierVersion = v
	return nil
}

type requestCarrier struct{ f *Flow }

func (c *requestCarrier) MarshalJSON() ([]byte, error) { return jsonv1.Marshal(c) }

func (c *requestCarrier) MarshalJSONTo(enc *jsontext.Encoder) error {
	w := c.f.versioned()
	c.f.putRequest(&w)
	return json.MarshalEncode(enc, w, wireOptions)
}

func (c *requestCarrier) UnmarshalJSON(data []byte) error { return json.Unmarshal(data, c) }

func (c *requestCarrier) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	w, v, err := decodeCarrier(dec)
	if err != nil {
		return err
	}
	c.f.takeRequest(&w)
	c.f.takeResult(&flowJSON{Changes: c.f.changes}) // no control signals: clear any the Flow held
	c.f.carrierVersion = v
	return nil
}

type resultCarrier struct{ f *Flow }

func (c *resultCarrier) MarshalJSON() ([]byte, error) { return jsonv1.Marshal(c) }

func (c *resultCarrier) MarshalJSONTo(enc *jsontext.Encoder) error {
	w := c.f.versioned()
	c.f.putResult(&w)
	return json.MarshalEncode(enc, w, wireOptions)
}

// UnmarshalJSON applies the result onto the Flow the host sent. Its version is not recorded: the host's Flow
// was made by the engine, and stays in the newest format.
func (c *resultCarrier) UnmarshalJSON(data []byte) error { return json.Unmarshal(data, c) }

func (c *resultCarrier) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	w, _, err := decodeCarrier(dec)
	if err != nil {
		return err
	}
	c.f.takeResult(&w)
	return nil
}

// versioned starts a wire value at the version f encodes in.
func (f *Flow) versioned() flowJSON {
	v := f.carrierVersion
	if v == 0 {
		v = CarrierVersion
	}
	return flowJSON{V: &v}
}

// putRequest copies the request direction's fields into w.
func (f *Flow) putRequest(w *flowJSON) {
	w.FlowKey = f.flowKey
	w.StepKey = f.stepKey
	w.State = f.state
	w.Changes = f.changes
	w.InterruptDone = f.interruptDone
	w.ResumeData = f.resumeData
	w.SubgraphDone = f.subgraphDone
	w.SubgraphResult = f.subgraphResult
	w.SubgraphError = f.subgraphError
	w.CancelledError = f.cancelledErr
	w.Attempt = f.attempt
	w.Redeliveries = f.redeliveries
	w.CreatedAt = f.createdAt
	w.UpdatedAt = f.updatedAt
	w.StepCreatedAt = f.stepCreatedAt
}

// putResult copies the result direction's fields into w: the changes and the control signals.
func (f *Flow) putResult(w *flowJSON) {
	w.Changes = f.changes
	w.Goto = f.gotoNext
	w.Retry = f.retry
	w.Redeliver = f.redeliver
	w.SleepMillis = f.sleepDuration.Milliseconds()
	w.Interrupt = f.interrupt
	w.InterruptName = f.interruptName
	w.InterruptPayload = f.interruptPayload
	w.SubgraphURL = f.subgraphURL
	w.SubgraphInput = f.subgraphInput
	w.BackoffInitialDelayMillis = millisRoundedUp(f.backoffInitialDelay)
	w.BackoffDelayMultiplier = f.backoffDelayMultiplier
	w.BackoffMaxDelayMillis = millisRoundedUp(f.backoffMaxDelay)
}

// takeRequest sets the request direction's fields from w.
func (f *Flow) takeRequest(w *flowJSON) {
	f.flowKey = w.FlowKey
	f.stepKey = w.StepKey
	f.state = w.State
	f.changes = w.Changes
	f.ready() // either may be absent from the wire
	// A request begins a run, also when it is decoded onto a Flow that an earlier one used.
	f.interruptCalled = false
	f.subgraphCalled = false
	f.interruptDone = w.InterruptDone
	f.resumeData = w.ResumeData
	f.subgraphDone = w.SubgraphDone
	f.subgraphResult = w.SubgraphResult
	f.subgraphError = w.SubgraphError
	f.cancelledErr = w.CancelledError
	f.attempt = w.Attempt
	f.redeliveries = w.Redeliveries
	f.createdAt = w.CreatedAt
	f.updatedAt = w.UpdatedAt
	f.stepCreatedAt = w.StepCreatedAt
}

// takeResult sets the changes and the control signals from w.
func (f *Flow) takeResult(w *flowJSON) {
	f.changes = w.Changes
	f.ready()
	f.gotoNext = w.Goto
	f.retry = w.Retry
	f.redeliver = w.Redeliver
	f.sleepDuration = durationOfMillis(w.SleepMillis)
	f.interrupt = w.Interrupt
	f.interruptName = w.InterruptName
	f.interruptPayload = w.InterruptPayload
	f.subgraphURL = w.SubgraphURL
	f.subgraphInput = w.SubgraphInput
	f.backoffInitialDelay = durationOfMillis(w.BackoffInitialDelayMillis)
	f.backoffDelayMultiplier = w.BackoffDelayMultiplier
	f.backoffMaxDelay = durationOfMillis(w.BackoffMaxDelayMillis)
}

// decodeCarrier reads a body of either direction and checks its version, which it returns.
func decodeCarrier(dec *jsontext.Decoder) (w flowJSON, v int, err error) {
	data, err := dec.ReadValue()
	var malformed *jsontext.SyntacticError
	if err == nil {
		err = json.Unmarshal(data, &w)
	} else if !errors.As(err, &malformed) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return w, 0, err // the body could not be read, which is not its sender's doing
	}
	if err != nil {
		return w, 0, errors.New("malformed flow carrier: %w", err, http.StatusBadRequest)
	}
	switch {
	case w.V == nil:
		return w, 0, errors.New("flow carrier has no version (v): its sender predates carrier v1 and must be upgraded", http.StatusBadRequest)
	case *w.V < 1:
		return w, 0, errors.New("flow carrier version %d is not a positive integer", *w.V, http.StatusBadRequest)
	case *w.V > CarrierVersion:
		return w, 0, errors.New("flow carrier v%d is newer than this build reads (v%d): upgrade dwarf on this side", *w.V, CarrierVersion, http.StatusNotImplemented)
	}
	return w, *w.V, nil
}

// millisRoundedUp converts a duration to whole milliseconds, rounding a positive one up, for a value whose zero
// means something else: a backoff base (the engine truncates the delay it computes for an attempt, not the base, and
// a base truncated to 0 is grown by no multiplier, so the retry would run back to back) and FlowOptions.TimeBudget
// (whose zero is the engine's default).
func millisRoundedUp(d time.Duration) int64 {
	ms := d.Milliseconds()
	if d > 0 && d%time.Millisecond != 0 {
		ms++
	}
	return ms
}

// durationOfMillis converts whole milliseconds off the wire to a Duration, saturating at the Duration's range
// rather than overflowing.
func durationOfMillis(ms int64) time.Duration {
	const limit = math.MaxInt64 / int64(time.Millisecond)
	switch {
	case ms > limit:
		return math.MaxInt64
	case ms < -limit:
		return math.MinInt64
	}
	return time.Duration(ms) * time.Millisecond
}
