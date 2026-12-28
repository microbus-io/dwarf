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

// Reducer names how the values parallel branches give a state field combine at their fan-in, and how Continue's
// additional state combines with the state it continues. Bound to a field with graph.SetReducer; everywhere else a
// write replaces the field. A name other than the constants below is rejected by Graph.Validate.
type Reducer string

const (
	ReducerReplace Reducer = "replace" // Last write wins (default)
	ReducerAppend  Reducer = "append"  // Concatenate arrays
	ReducerAdd     Reducer = "add"     // Sum numeric values
	ReducerMin     Reducer = "min"     // Smaller of two numeric values
	ReducerMax     Reducer = "max"     // Larger of two numeric values
	ReducerUnion   Reducer = "union"   // Merge arrays, deduplicate (numbers compare by value)
	ReducerMerge   Reducer = "merge"   // Merge objects, new key wins
	ReducerAnd     Reducer = "and"     // Logical AND of booleans
	ReducerOr      Reducer = "or"      // Logical OR of booleans
	ReducerConcat  Reducer = "concat"  // Concatenate strings
)

// Combines reports whether r combines values, rather than replacing like ReducerReplace and the empty Reducer.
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
