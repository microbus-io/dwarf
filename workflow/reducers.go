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

// Reducer names how the values that parallel branches write to a state field combine at their fan-in, and how the
// additional state given to Continue combines with the final state of the flow that it continues. Everywhere else a
// write replaces the field, whatever its reducer. Set the reducer of a field with [Graph.SetReducer]. [Graph.Validate]
// rejects a name other than the constants below.
//
// The values combine in this order: first the value that the field held before the fan-out, then that of each branch,
// in the order of the fan-out rather than the order in which the branches finished. A value of a type that the reducer
// does not take, such as a string under [ReducerAdd], fails the flow at the fan-in, and no onError transition is taken.
// Continue refuses it with an error. Numbers combine as float64, so integers beyond 2^53 may round.
type Reducer string

const (
	// ReducerReplace keeps the last value, that of the last branch in the order of the fan-out that wrote the field. It is
	// the default.
	ReducerReplace Reducer = "replace"
	// ReducerAppend joins lists. A value that is not a list is added as one element.
	ReducerAppend Reducer = "append"
	// ReducerAdd sums numbers.
	ReducerAdd Reducer = "add"
	// ReducerMin keeps the smallest number.
	ReducerMin Reducer = "min"
	// ReducerMax keeps the largest number.
	ReducerMax Reducer = "max"
	// ReducerUnion joins lists and drops duplicates, keeping the first of each. Numbers compare by value, so 1 and 1.0 are
	// duplicates, and the order of an object's names does not matter. A value that is not a list is added as one element.
	ReducerUnion Reducer = "union"
	// ReducerMerge merges the top-level names of objects. A name that several objects have takes the last value, whole.
	ReducerMerge Reducer = "merge"
	// ReducerAnd is true if every boolean is.
	ReducerAnd Reducer = "and"
	// ReducerOr is true if any boolean is.
	ReducerOr Reducer = "or"
	// ReducerConcat joins strings, with nothing between them.
	ReducerConcat Reducer = "concat"
)

// Combines reports whether r combines values. It is false for [ReducerReplace] and for the empty Reducer, which means
// the same.
func (r Reducer) Combines() bool {
	return r != "" && r != ReducerReplace
}

// isKnown reports whether r names one of the reducers above. The empty Reducer means replace.
func (r Reducer) isKnown() bool {
	switch r {
	case "", ReducerReplace, ReducerAppend, ReducerAdd, ReducerMin, ReducerMax, ReducerUnion, ReducerMerge,
		ReducerAnd, ReducerOr, ReducerConcat:
		return true
	}
	return false
}
