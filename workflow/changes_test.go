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
	"testing"

	"github.com/microbus-io/testarossa"
)

func TestChanges_JSON(t *testing.T) {
	assert := testarossa.For(t)
	reducers := map[string]Reducer{"log": ReducerAppend}

	c := NewChanges()
	assert.NoError(c.Set("log", []string{"m"}, reducers))
	assert.NoError(c.Set("summary", "trimmed", reducers))
	assert.NoError(c.Del("scratch"))
	assert.NoError(c.Set("note", nil, reducers)) // a nil on a plain field deletes it

	data, err := json.Marshal(c)
	assert.NoError(err)
	assert.Equal(`{"log":["m"],"note":null,"scratch":null,"summary":"trimmed"}`, string(data))

	var back Changes
	assert.NoError(json.Unmarshal(data, &back))
	assert.Equal([]string{"m"}, back.Writes().GetStrings("log"))
	assert.Equal("trimmed", back.Writes().GetString("summary"))
	assert.True(back.IsDeleted("scratch"))
	assert.True(back.IsDeleted("note"))
	assert.Equal(4, back.Len())

	// A field written and added reads as written; empty input reads as empty Changes.
	assert.NoError(json.Unmarshal([]byte(`{"k":1,"k+":[2]}`), &back))
	assert.Equal(1, back.Len())
	assert.Equal(1, back.Writes().GetInt("k"))
	for _, empty := range []string{"", "null", "{}"} {
		assert.NoError(back.UnmarshalJSON([]byte(empty)))
		assert.Equal(0, back.Len(), "%q", empty)
	}
	assert.Error(back.UnmarshalJSON([]byte(`[1]`)))
}

// TestChanges_NilOnACombinedFieldIsDropped pins the one place a reducer reaches a write: a nil written to a field
// a reducer combines records nothing, so a task that collected nothing into a nil slice changes nothing, while Del
// deletes the field whatever its reducer.
func TestChanges_NilOnACombinedFieldIsDropped(t *testing.T) {
	assert := testarossa.For(t)
	reducers := map[string]Reducer{"log": ReducerAppend, "plain": ReducerReplace}

	c := NewChanges()
	assert.NoError(c.Set("log", []string{"m"}, reducers))
	var none []string
	assert.NoError(c.Set("log", none, reducers))
	assert.Equal([]string{"m"}, c.Writes().GetStrings("log"), "the earlier write stands")
	assert.NoError(c.Set("fresh", nil, map[string]Reducer{"fresh": ReducerAdd}))
	assert.False(c.Mentions("fresh"))

	assert.NoError(c.Set("plain", nil, reducers))
	assert.True(c.IsDeleted("plain"), "replace deletes on nil")
	assert.NoError(c.Del("log"))
	assert.True(c.IsDeleted("log"))
}

func TestChanges_ReservedSuffix(t *testing.T) {
	assert := testarossa.For(t)
	c := NewChanges()
	assert.Error(c.Set("x!", 1, nil))
	assert.Error(c.Set("x+", 1, nil))
	assert.Error(c.Del("x+"))
	assert.Equal(0, c.Len())
}

// TestChanges_ComposeTable pins that a later write replaces an earlier one, whatever the field's reducer: a step's
// writes compose as plain values, and only a fold combines them.
func TestChanges_ComposeTable(t *testing.T) {
	assert := testarossa.For(t)
	reducers := map[string]Reducer{"f": ReducerAppend}
	write := func(v any) Changes {
		c := NewChanges()
		if v == nil {
			assert.NoError(c.Del("f"))
		} else {
			assert.NoError(c.Set("f", v, reducers))
		}
		return c
	}
	cases := []struct {
		name    string
		earlier Changes
		later   Changes
		want    any
		deleted bool
	}{
		{"write then write", write([]any{"a"}), write([]any{"b"}), []any{"b"}, false},
		{"delete then write", write(nil), write([]any{"b"}), []any{"b"}, false},
		{"write then delete", write([]any{"a"}), write(nil), nil, true},
	}
	for _, tc := range cases {
		assert.NoError(tc.earlier.Compose(tc.later), tc.name)
		var got any
		_, _ = tc.earlier.Writes().Get("f", &got)
		assert.Equal(tc.want, got, tc.name)
		assert.Equal(tc.deleted, tc.earlier.IsDeleted("f"), tc.name)
		assert.Equal(1, tc.earlier.Len(), "%s: a field is in one map only", tc.name)
	}
}

// TestChanges_ComposeIsApplyInTurn pins that applying two Changes composed into one equals applying them in turn,
// deletes included. It is what lets a step's runs, and a task's writes within a run, accumulate in one Changes.
func TestChanges_ComposeIsApplyInTurn(t *testing.T) {
	t.Parallel()
	values := [][3]any{ // base, first write, second write (nil deletes)
		{"base", "a", "b"},
		{[]any{"x"}, []any{"a"}, nil},
		{[]any{"x"}, nil, []any{"b"}},
		{10.0, 1.0, 2.0},
	}
	for _, v := range values {
		assert := testarossa.For(t)
		write := func(value any) Changes {
			c := NewChanges()
			if value == nil {
				assert.NoError(c.Del("f"))
			} else {
				assert.NoError(c.Set("f", value, nil))
			}
			return c
		}
		c1, c2 := write(v[1]), write(v[2])

		inTurn, _ := NewState("f", v[0])
		assert.NoError(inTurn.Apply(c1))
		assert.NoError(inTurn.Apply(c2))

		composed := write(v[1])
		assert.NoError(composed.Compose(c2))
		once, _ := NewState("f", v[0])
		assert.NoError(once.Apply(composed))

		want, _ := inTurn.MarshalJSON()
		got, _ := once.MarshalJSON()
		assert.Equal(string(want), string(got), "%v", v)
	}
}
