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

// FlowOutcome carries the status and side-channel signals of a flow at a moment in time.
// Returned by Snapshot, Await, and Run. Side-channel fields are populated only for the matching
// Status; for example InterruptPayload is populated only when Status is "interrupted".
type FlowOutcome struct {
	// Status is the flow's current lifecycle status: running, interrupted, completed, failed, terminated, or
	// cancelled.
	Status string `json:"status,omitzero"`
	// State is the flow's accumulated state. For a closed flow this is the flow's final state, which a terminated
	// flow does not have; for an interrupted flow it is the merged snapshot of the interrupted step. For a running
	// flow, and a terminated one, it is empty.
	State State `json:"state,omitzero"`
	// Error is the task error string. Populated when Status is "failed". A message over 16 KB is cut to that
	// size and ends with " ... [truncated]".
	Error string `json:"error,omitzero"`
	// InterruptPayload is the raw payload from flow.Interrupt(payload). Populated when Status is "interrupted".
	InterruptPayload State `json:"interruptPayload,omitzero"`
	// TerminateReason is the reason string passed to Terminate(flowKey, reason). Populated when Status is
	// "terminated".
	TerminateReason string `json:"terminateReason,omitzero"`
	// CancelReason is the reason string passed to Cancel(flowKey, reason). Populated when Status is "cancelled".
	CancelReason string `json:"cancelReason,omitzero"`
	// Terminating is true while the flow's tree is being terminated: Terminate was called on its root, or its
	// expiration passed, and the tree has not finished stopping. The flow is still running or interrupted; it closes
	// terminated once everything beneath it has. An interrupted flow that is terminating waits for no one: Snapshot
	// still reports its State and InterruptPayload, and an outcome Poll returns at its deadline carries neither.
	Terminating bool `json:"terminating,omitzero"`
	// Cancelling is true while Cancel's work on the flow's tree is under way: Cancel was called on its root, and the
	// engine has not yet reached every waiting step the Cancel covers - a sleep to cut short, a prompt to withdraw. The
	// flow is still running or interrupted, and it goes back to false once that work is done, though a flow that
	// recovers from the cancellation may run on long after. It can come back while the flow runs on, for a moment,
	// when a step the Cancel covers parks on a prompt. An interrupted flow that is Cancelling may be waiting for no one:
	// its prompt may be about to be withdrawn: Snapshot still reports its State and InterruptPayload, and an outcome
	// Poll returns at its deadline carries neither. False does not mean every covered step has the cancellation: a
	// covered task still running receives it when it finishes, and a covered sleep or backoff begun after the engine
	// passed it when it ends.
	Cancelling bool `json:"cancelling,omitzero"`
}

// Stopped reports whether the flow has stopped: it is closed (completed, failed, terminated or cancelled) or
// interrupted, waiting for Resume - the outcomes Await returns on. An interrupted flow that is Terminating has not
// stopped: it is on its way to terminated, and no Resume will be taken. Nor has one that is Cancelling: its prompt
// may be about to be withdrawn, and it stops once Cancel's work is done - closed, or interrupted on a prompt Cancel
// leaves waiting. A running outcome returned by Poll
// (Stopped() == false) means the flow has not stopped yet and the caller should poll again.
func (o *FlowOutcome) Stopped() bool {
	if o == nil {
		return false
	}
	switch o.Status {
	case "", StatusCreated, StatusPending, StatusRunning:
		return false
	case StatusInterrupted:
		return !o.Terminating && !o.Cancelling
	default:
		return true
	}
}
