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

// FlowStep is one step of a flow: one task, and what came of running it. A task that retries stays the same step.
//
// Engine.History returns every step of a flow, but leaves State, Changes, InterruptPayload, PrevKey and NextKey empty.
// Engine.Step returns one step with those fields, but leaves StartedAt, EngineID, Parked and the subgraph fields empty.
type FlowStep struct {
	// StepKey identifies the step; pass it to Engine.Step or Engine.Fork.
	StepKey string `json:"stepKey,omitzero"`
	// StepDepth orders the steps along the flow: each step is one deeper than the step it follows, so the
	// parallel branches of a fan-out share a depth, and a subgraph's steps continue from their caller's depth.
	// It is informational; PredecessorKey and SuccessorKey record the execution graph.
	StepDepth int `json:"stepDepth,omitzero"`
	// TaskName is the name of the step's task in the graph.
	TaskName string `json:"taskName,omitzero"`
	// Attempt is how many times the task has retried with Flow.Retry: 0 until the first retry.
	Attempt int `json:"attempt,omitzero"`
	// Redeliveries is how many times the host has asked for the task to be delivered again with Flow.Redeliver. It goes
	// back to 0 when the task retries, when its interrupt is answered and when its subgraph returns.
	Redeliveries int `json:"redeliveries,omitzero"`
	// EngineID identifies the engine replica that last ran the step or, for a step that has not run yet, the one that
	// created it. It is the ID given to SetEngineID, or else a random one that changes whenever the replica restarts, so
	// it can tell you which steps ran on the same replica, but it is not an address.
	EngineID int64 `json:"engineID,omitzero"`
	// PredecessorKey and SuccessorKey are the keys of the steps before and after this one in the same flow, or empty where
	// none is recorded. Where branches fork or join, not every edge is recorded at both of its ends. The first step of
	// every branch has the fan-out step as its PredecessorKey, but the SuccessorKey of the fan-out step names only the
	// first branch. The last step of every branch has the fan-in step as its SuccessorKey. To draw the whole graph,
	// combine the edges that all steps of the flow give you.
	PredecessorKey string `json:"predecessorKey,omitzero"`
	SuccessorKey   string `json:"successorKey,omitzero"`
	// PrevKey and NextKey are the keys of the previous and the next step when you walk through the flow one step at a
	// time. Unlike PredecessorKey and SuccessorKey, they lead through subgraphs: instead of the step that called a
	// subgraph, you get the steps of the subgraph, and after its last step the one that follows the caller. Only
	// Engine.Step sets them.
	PrevKey string `json:"prevKey,omitzero"`
	NextKey string `json:"nextKey,omitzero"`
	// Subgraph reports whether the step called a subgraph, which the other fields here describe. SubgraphKey is the key
	// of the flow that ran the subgraph. SubgraphURL and SubgraphName are the URL and the name of its workflow.
	// SubgraphDepth is how many levels it is below the root flow. SubHistory holds its steps, with their own subgraphs
	// nested in the same way. If a retry made the step call its subgraph again, they describe the latest call. Only
	// Engine.History sets them.
	//
	// You can pass SubgraphKey to the operations that read a flow, such as Engine.Snapshot for the result of the subgraph,
	// and to Resume, to answer an interrupt in it. Terminate, Cancel, Delete and Continue refuse it, because they take the
	// key of the root flow.
	Subgraph      bool       `json:"subgraph,omitzero"`
	SubgraphKey   string     `json:"subgraphKey,omitzero"`
	SubgraphURL   string     `json:"subgraphURL,omitzero"`
	SubgraphName  string     `json:"subgraphName,omitzero"`
	SubgraphDepth int        `json:"subgraphDepth,omitzero"`
	SubHistory    []FlowStep `json:"subHistory,omitzero"`
	// State is the input of the step: the state that the task received.
	State State `json:"state,omitzero"`
	// Changes is what the task wrote. A field that it wrote has its new value, and one that it deleted is null. If the
	// error of the task went to its onError transition, Changes has the error in the field "onErr".
	//
	// To see a field's value after the step, look at the State of the next step, or at the final state of the flow after
	// the last one. After the last step of a branch, that is the State of the fan-in, where the field's reducer has
	// combined the values of all branches.
	Changes State `json:"changes,omitzero"`
	// InterruptName is the name of the step's latest interrupt: the one that the task passed to Flow.Interrupt, or the
	// one that the engine generated if that was empty. It stays after the interrupt is answered, and is empty if the step
	// never interrupted.
	InterruptName string `json:"interruptName,omitzero"`
	// InterruptPayload is the payload that the task passed to Flow.Interrupt with the latest interrupt.
	InterruptPayload State `json:"interruptPayload,omitzero"`
	// Status is the status of the step: one of the Status constants. A step whose error went to its onError transition is
	// "completed", not "failed".
	Status string `json:"status,omitzero"`
	// Parked reports whether the engine has set the step aside: because it waits for the subgraph that it called, or for a
	// sleep or a backoff of more than a minute. A step that sleeps stops being parked during the last minute before it is
	// due. A step that has ended is never parked.
	Parked bool `json:"parked,omitzero"`
	// Error is the message of the error that ended the step, a cancellation or a termination included. If the error went
	// to the step's onError transition, Error is empty, and Changes has the error in "onErr". One case has both: after
	// Cancel, a step that called a subgraph and then returned an error of its own keeps that error here, while its onError
	// transition receives the cancellation. A message over 16 KB is cut to that size and ends with " ... [truncated]".
	Error string `json:"error,omitzero"`
	// CreatedAt is when the step was created.
	CreatedAt time.Time `json:"createdAt,omitzero"`
	// StartedAt is when the step first began to run. A retry does not change it, nor does the wait for a redelivery, an
	// interrupt or a subgraph, so the time from StartedAt to UpdatedAt of a step that has ended includes them all. If the
	// replica that runs the first attempt is lost, the step starts over with a new StartedAt. The time is meaningful only
	// if HasStarted reports true, and Engine.Step leaves it zero.
	StartedAt time.Time `json:"startedAt,omitzero"`
	// UpdatedAt is when the step was last updated.
	UpdatedAt time.Time `json:"updatedAt,omitzero"`
}

// HasStarted reports whether the step has begun to run, going by its Status: true for a step that is running,
// interrupted or has ended, and false for a pending one. Until then, the StartedAt that Engine.History returns is only
// when the step was created. A step that waits to retry is pending as well, so HasStarted reports false for it although
// it has run before.
func (s FlowStep) HasStarted() bool {
	switch s.Status {
	case StatusRunning, StatusCompleted, StatusFailed, StatusTerminated, StatusCancelled, StatusInterrupted:
		return true
	}
	return false
}
