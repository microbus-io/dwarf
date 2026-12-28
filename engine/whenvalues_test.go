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
	"testing"

	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestEvaluateTransitions_WhenReadsTheFieldsValue pins what a when expression makes of a field's value: an empty
// list or object is false on its own, as a null field is, and two integers past 2^53 that round to the same float64
// are told apart.
func TestEvaluateTransitions_WhenReadsTheFieldsValue(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		value string
		when  string
		taken bool
	}{
		{`90000000000`, "v>60000000000", true}, // a time.Duration of 90s against one of 60s
		{`90000000000`, "v>120000000000", false},
		{`[]`, "v", false},
		{`{}`, "v", false},
		{`null`, "v", false},
		{`[0]`, "v", true},
		{`{"a":null}`, "v", true},
		{`856049323422744577`, "v==856049323422744577", true},
		{`856049323422744577`, "v==856049323422744578", false},
		{`856049323422744577`, "v<856049323422744578", true},
	} {
		t.Run(tc.value+" "+tc.when, func(t *testing.T) {
			assert := testarossa.For(t)
			g := workflow.NewGraph("When")
			g.AddTransitionSwitch("A", "B", tc.when)
			g.AddTransitionSwitch("A", "C", "true")
			state, err := workflow.NewState([]byte(`{"v":` + tc.value + `}`))
			assert.MustNoError(err)
			next, err := evaluateTransitions(g, nil, "A", workflow.NewRawFlow(), state, maxFanOutWidth)
			assert.MustNoError(err)
			if assert.Len(next, 1) {
				assert.Equal(tc.taken, next[0].taskName == "B", "goes to %s", next[0].taskName)
			}
		})
	}
}
