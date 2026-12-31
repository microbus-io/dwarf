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

// Package cancelmarker builds the error that stands for a cancellation: the engine gives it to a step that its Cancel
// operation covers, and to a step whose subgraph ended as cancelled. workflow.IsCancelled detects it.
//
// The package is internal so that the constructor is not part of the public API. Detection goes by a plain error
// property, so a task can still build such an error by hand.
package cancelmarker

import "github.com/microbus-io/errors"

// Property and Value are the name and the value of the error property that marks an error as a cancellation. The
// workflow package keeps its own copy of both for IsCancelled, and its tests check that the two agree. The same
// property with another value does not mark a cancellation.
const (
	Property = "dwarf_type"
	Value    = "cancelled"
)

// New returns a cancellation error. Its message is "flow cancelled", followed by a colon and the reason if the reason
// is not empty. The reason is used as is: a percent sign in it is not a format verb.
func New(reason string) error {
	msg := "flow cancelled"
	if reason != "" {
		msg += ": " + reason
	}
	// Never pass the message as the pattern: errors.New treats every % in it as a format verb consuming a
	// trailing argument, so an operator's "50% off" would swallow the marker property.
	return errors.New("%s", msg, Property, Value)
}
