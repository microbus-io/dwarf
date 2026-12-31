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

// The statuses of a flow and of its steps.
const (
	// StatusPending is the status of a step that waits to run, a sleep or a backoff included. A flow is never pending.
	StatusPending = "pending"
	// StatusRunning is the status of a flow in progress, also while all its steps wait to run, and of a step whose task
	// runs or waits on the subgraph that it called.
	StatusRunning = "running"
	// StatusInterrupted is the status of a step that waits for external input, and of a flow with such a step in it or
	// in a subgraph beneath it. Other branches of an interrupted flow may still run.
	StatusInterrupted = "interrupted"
	// StatusCompleted is the status of a flow or a step that finished. A step whose error was routed to its onError
	// transition is completed too.
	StatusCompleted = "completed"
	// StatusFailed is the status of a flow or a step that ended with an error that no onError transition took.
	StatusFailed = "failed"
	// StatusTerminated is the status of a flow or a step stopped unconditionally, by Terminate or by the flow's
	// expiration, with no onError transition taken.
	StatusTerminated = "terminated"
	// StatusCancelled is the status of a flow or a step stopped gracefully by Cancel. A flow ends cancelled when no
	// onError transition took the cancellation and it lost no step to another error, which would make it failed.
	StatusCancelled = "cancelled"
)

// IsValidStatus reports whether s is one of the Status constants.
func IsValidStatus(s string) bool {
	switch s {
	case StatusPending, StatusRunning, StatusInterrupted,
		StatusCompleted, StatusFailed, StatusTerminated, StatusCancelled:
		return true
	}
	return false
}

// IsTerminalStatus reports whether s is one of the terminal statuses: completed, failed, terminated or
// cancelled. A flow whose status is terminal is closed; a running or interrupted one is open.
func IsTerminalStatus(s string) bool {
	switch s {
	case StatusCompleted, StatusFailed, StatusTerminated, StatusCancelled:
		return true
	}
	return false
}
