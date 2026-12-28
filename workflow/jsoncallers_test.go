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
	"encoding/json/v2"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// TestCarriers_AMalformedBodyIsA400ForEveryCaller pins that a body that does not decode is a 400 naming what is wrong,
// through encoding/json and encoding/json/v2, from bytes and from a reader, while a failure to read it is the reader's
// own error, not the sender's fault.
func TestCarriers_AMalformedBodyIsA400ForEveryCaller(t *testing.T) {
	assert := testarossa.For(t)
	callers := map[string]func(body string, v any) error{
		"v1":         func(body string, v any) error { return jsonv1.Unmarshal([]byte(body), v) },
		"v1 decoder": func(body string, v any) error { return jsonv1.NewDecoder(strings.NewReader(body)).Decode(v) },
		"v2":         func(body string, v any) error { return json.Unmarshal([]byte(body), v) },
		"v2 reader":  func(body string, v any) error { return json.UnmarshalRead(strings.NewReader(body), v) },
	}
	forms := map[string]func() any{
		"flow":    func() any { return NewFlow() },
		"request": func() any { return RequestCarrier(NewFlow()) },
		"result":  func() any { return ResultCarrier(NewFlow()) },
	}
	for body, want := range map[string]string{
		`{"v":1,"attempt":"x"}`:               "attempt",
		`{"v":1,"state":[]}`:                  "state",
		`{"v":1,"createdAt":"yesterday"}`:     "createdAt",
		`{"v":1,"attempt":1,"attempt":2}`:     "attempt",
		`{"v":1,"state":{"a":{"x":1,"x":2}}}`: "x",
	} {
		for caller, decode := range callers {
			for form, make := range forms {
				err := decode(body, make())
				if assert.Error(err, "%s %s %s", caller, form, body) {
					assert.Equal(http.StatusBadRequest, errors.StatusCode(err), "%s %s %s: %v", caller, form, body, err)
					assert.Contains(err.Error(), "malformed flow carrier", "%s %s %s", caller, form, body)
					assert.Contains(err.Error(), want, "%s %s %s", caller, form, body)
				}
			}
		}
	}
	err := json.UnmarshalRead(strings.NewReader(`{"v":1`), RequestCarrier(NewFlow()))
	assert.Equal(http.StatusBadRequest, errors.StatusCode(err), "a truncated body: %v", err)

	cause := errors.New("connection reset")
	broken := io.MultiReader(strings.NewReader(`{"v":1,`), iotest.ErrReader(cause))
	err = json.UnmarshalRead(broken, RequestCarrier(NewFlow()))
	assert.True(errors.Is(err, cause), "%v", err)
	assert.NotEqual(http.StatusBadRequest, errors.StatusCode(err))
}

// TestJSONTypes_ACallerOnV1SeesWhatIsWrong pins that dwarf's other JSON types report a member of the wrong type to a
// caller on encoding/json by its name.
func TestJSONTypes_ACallerOnV1SeesWhatIsWrong(t *testing.T) {
	assert := testarossa.For(t)
	for _, tc := range []struct {
		body string
		into any
		want string
	}{
		{`{"tasks":[{"name":5}]}`, &Graph{}, "name"},
		{`{"from":5}`, &Transition{}, "from"},
		{`{"priority":"x"}`, &FlowOptions{}, "priority"},
	} {
		err := jsonv1.Unmarshal([]byte(tc.body), tc.into)
		if assert.Error(err, tc.body) {
			assert.Contains(err.Error(), tc.want, tc.body)
		}
	}
}

// TestFlowOptions_DecodingReplacesBaggage pins that a "baggage" in the JSON replaces the options' whole, never merged
// into it nor written into the map the caller still holds, that a null clears it, and that an absent one leaves it.
func TestFlowOptions_DecodingReplacesBaggage(t *testing.T) {
	assert := testarossa.For(t)
	for name, unmarshal := range map[string]func([]byte, any) error{
		"v1": jsonv1.Unmarshal,
		"v2": func(b []byte, v any) error { return json.Unmarshal(b, v) },
	} {
		defaults := FlowOptions{Priority: 3, Baggage: map[string]any{"user": "root", "admin": true}}
		o := defaults
		assert.NoError(unmarshal([]byte(`{"baggage":{"user":"bob"}}`), &o), name)
		assert.Equal(map[string]any{"user": "bob"}, o.Baggage, name)
		assert.Equal(3, o.Priority, name)
		assert.Equal(map[string]any{"user": "root", "admin": true}, defaults.Baggage, name)
		o = defaults
		assert.NoError(unmarshal([]byte(`{"priority":4}`), &o), name)
		assert.Equal(defaults.Baggage, o.Baggage, name)
		assert.NoError(unmarshal([]byte(`{"baggage":null}`), &o), name)
		assert.Nil(o.Baggage, name)
		o = defaults
		assert.Error(unmarshal([]byte(`{"priority":4,"baggage":{"user":"bob"},"timeBudgetMillis":"x"}`), &o), name)
		assert.Equal(defaults, o, "%s: an error leaves the options as they were", name)
	}
}

// TestCarriers_CallerOptionsDoNotChangeTheWire pins that an option of the caller's that respells numbers does not reach
// the fields dwarf writes, which a receiver reads with none.
func TestCarriers_CallerOptionsDoNotChangeTheWire(t *testing.T) {
	assert := testarossa.For(t)
	f := NewRawFlow()
	f.SetAttempt(3)
	respell := json.JoinOptions(json.StringifyNumbers(true), json.WithMarshalers(json.MarshalFunc(func(int) ([]byte, error) {
		return []byte(`"n"`), nil
	})))
	body, err := json.Marshal(RequestCarrier(&f.Flow), respell)
	assert.NoError(err)
	back := NewRawFlow()
	assert.NoError(json.Unmarshal(body, RequestCarrier(&back.Flow)), "%s", body)
	assert.Equal(3, back.Attempt())
	body, err = json.Marshal(FlowOptions{Priority: 2}, respell)
	assert.NoError(err)
	assert.Equal(`{"priority":2}`, string(body))
}
