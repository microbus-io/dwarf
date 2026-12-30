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

// Interrupt is a prompt that a flow waits on: a step whose task called Flow.Interrupt, and that has not been answered.
type Interrupt struct {
	// FlowKey is the key of the flow whose task asks, which is a subgraph's when the task runs in one.
	FlowKey string `json:"flowKey,omitzero"`
	// Name is the interrupt's name, unique in the flow that asks: the one the task passed to Flow.Interrupt, or the one
	// the engine generated.
	Name string `json:"name,omitzero"`
	// StepKey is the key of the step that asks. Engine.Step returns its state.
	StepKey string `json:"stepKey,omitzero"`
	// TaskName is the graph task that asks.
	TaskName string `json:"taskName,omitzero"`
	// Payload is what the task passed to Flow.Interrupt.
	Payload State `json:"payload,omitzero"`
	// InterruptedAt is when the step interrupted.
	InterruptedAt time.Time `json:"interruptedAt,omitzero"`
}

// InterruptQuery is one page of the prompts that Engine.Interrupts lists.
type InterruptQuery struct {
	// After is the StepKey of the last prompt of the page before. Empty starts from the beginning. It is a position only,
	// so it can be used after that prompt has been answered.
	After string `json:"after,omitzero"`
	// Limit is the most prompts to return: required, at most 65,536. A payload can be up to the engine's payload limit
	// and nothing bounds a page's total, so keep the limit low when payloads are large.
	Limit int `json:"limit,omitzero"`
}
