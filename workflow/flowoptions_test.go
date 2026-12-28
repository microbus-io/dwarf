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
	"encoding/json/jsontext"
	"encoding/json/v2"
	"testing"
	"time"

	"github.com/microbus-io/testarossa"
)

// TestFlowOptions_JSONKeepsSetBaggageSet pins that Baggage that is set is still set after a round trip through JSON. Sent
// as null, a nil map or pointer would come back as a nil Baggage, which in a Continue or Fork inherits the source's.
func TestFlowOptions_JSONKeepsSetBaggageSet(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	type claims struct {
		Actor string `json:"actor"`
	}
	for name, tc := range map[string]struct {
		baggage any
		want    string
	}{
		"not set":     {nil, `{}`},
		"nil map":     {map[string]any(nil), `{"baggage":{}}`},
		"nil pointer": {(*claims)(nil), `{"baggage":{}}`},
		"raw null":    {jsontext.Value("null"), `{"baggage":{}}`},
		"zero state":  {State{}, `{"baggage":{}}`},
		"empty map":   {map[string]any{}, `{"baggage":{}}`},
		"struct":      {claims{Actor: "a<b"}, `{"baggage":{"actor":"a<b"}}`},
	} {
		opts := FlowOptions{Baggage: tc.baggage}
		b, err := json.Marshal(opts)
		assert.NoError(err, name)
		assert.Equal(tc.want, string(b), name)
		var back FlowOptions
		assert.NoError(json.Unmarshal(b, &back), name)
		assert.Equal(tc.baggage != nil, back.Baggage != nil, name)
		assert.True(opts.Baggage != nil == (tc.baggage != nil), "%s: the caller's options are left alone", name)
	}
	_, err := json.Marshal(FlowOptions{Baggage: make(chan int)})
	assert.Error(err)
}

// TestFlowOptions_JSONTimeBudgetIsMilliseconds pins FlowOptions' JSON: TimeBudget is "timeBudgetMillis", whole
// milliseconds with a positive fraction rounded up so it never reads back as the default, and every other field
// keeps its own key.
func TestFlowOptions_JSONTimeBudgetIsMilliseconds(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	opts := FlowOptions{Priority: 2, FairnessKey: "t1", TimeBudget: 1500 * time.Millisecond, DeleteOnCompletion: true}
	b, err := json.Marshal(opts)
	assert.NoError(err)
	assert.Equal(`{"priority":2,"fairnessKey":"t1","deleteOnCompletion":true,"timeBudgetMillis":1500}`, string(b))
	var back FlowOptions
	assert.NoError(json.Unmarshal(b, &back))
	assert.Equal(opts, back)

	b, err = json.Marshal(&FlowOptions{TimeBudget: 300 * time.Microsecond})
	assert.NoError(err)
	assert.Equal(`{"timeBudgetMillis":1}`, string(b), "a positive fraction rounds up")
	b, err = json.Marshal(FlowOptions{})
	assert.NoError(err)
	assert.Equal(`{}`, string(b), "zero is omitted")

	back = FlowOptions{TimeBudget: time.Minute}
	assert.NoError(json.Unmarshal([]byte(`{"priority":1}`), &back))
	assert.Equal(time.Minute, back.TimeBudget, "an absent key leaves the value")
	assert.Equal(1, back.Priority)
	assert.Error(json.Unmarshal([]byte(`{"timeBudgetMillis":1.5}`), &back), "not a whole number")
}
