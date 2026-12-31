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

import "time"

// Interrupt is a request for external input that a flow waits on: a step whose task called Flow.Interrupt, and that has
// not been answered. To answer it, pass its FlowKey and its Name to Engine.Resume.
type Interrupt struct {
	// FlowKey is the key of the flow whose task asks. If the task runs in a subgraph, it is the key of the subgraph's flow.
	FlowKey string `json:"flowKey,omitzero"`
	// Name is the interrupt's name, unique in the flow that asks: the one the task passed to Flow.Interrupt, or the one
	// the engine generated.
	Name string `json:"name,omitzero"`
	// StepKey is the key of the step that asks. Engine.Step returns its state.
	StepKey string `json:"stepKey,omitzero"`
	// TaskName is the name in the graph of the task that asks.
	TaskName string `json:"taskName,omitzero"`
	// Payload is what the task passed to Flow.Interrupt, empty if it passed none.
	Payload State `json:"payload,omitzero"`
	// InterruptedAt is when the step interrupted, by the database's clock.
	InterruptedAt time.Time `json:"interruptedAt,omitzero"`
}
