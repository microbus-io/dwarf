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

// FlowOutcome is the status of a flow at a moment in time and, once the flow has closed, its result: the final state,
// and the error or the reason that explains the status. Snapshot, Await, Poll and Run return it.
type FlowOutcome struct {
	// Status is the flow's current lifecycle status: running, interrupted, completed, failed, terminated, or
	// cancelled.
	Status string `json:"status,omitzero"`
	// State is the final state of a completed, failed or cancelled flow. It is empty for a terminated flow, which has
	// none, and for a flow that is still running or interrupted. Engine.Interrupts lists what an interrupted flow waits
	// on.
	State State `json:"state,omitzero"`
	// Error is the message of the error that failed the flow. It is set only when Status is "failed". A message over
	// 16 KB is cut to that size and ends with " ... [truncated]".
	Error string `json:"error,omitzero"`
	// TerminateReason is the reason passed to Terminate, or the one that the engine gives when the flow's expiration
	// terminates it. It is set only when Status is "terminated".
	TerminateReason string `json:"terminateReason,omitzero"`
	// CancelReason is the reason passed to Cancel. It is set only when Status is "cancelled". A fork that ends cancelled
	// because it copied a cancelled branch has the reason of the original.
	CancelReason string `json:"cancelReason,omitzero"`
	// Terminating is true from when Terminate is called on the root flow, or its expiration passes, until this flow
	// closes. Status is still running or interrupted meanwhile. The flow closes once every subgraph beneath it has. An
	// interrupted flow that is terminating no longer waits for a Resume, and refuses one.
	Terminating bool `json:"terminating,omitzero"`
	// Cancelling is true from when Cancel is called on the root flow until the engine has woken the steps that were
	// waiting at the time, to cut a sleep short or to withdraw a prompt. Status is still running or interrupted meanwhile.
	// The prompt of an interrupted flow that is cancelling may be about to be withdrawn.
	//
	// False does not mean that the flow has finished cancelling. A task that was running receives no cancellation, but the
	// step after it does, once the task finishes. A step that began to sleep or back off too late to be woken receives it
	// when its wait ends. A flow whose onError transition took the cancellation may run on long after.
	Cancelling bool `json:"cancelling,omitzero"`
}

// Stopped reports whether the flow has stopped, which is what Await waits for: it has closed (completed, failed,
// terminated or cancelled), or it is interrupted and waits for a Resume. When Poll returns an outcome that has not
// stopped, poll again.
//
// An interrupted flow that is Terminating has not stopped, since it takes no Resume and is about to close. Nor has one
// that is Cancelling, since its prompt may be about to be withdrawn. A nil outcome has not stopped.
func (o *FlowOutcome) Stopped() bool {
	if o == nil {
		return false
	}
	switch o.Status {
	case "", StatusPending, StatusRunning:
		return false
	case StatusInterrupted:
		return !o.Terminating && !o.Cancelling
	default:
		return true
	}
}
