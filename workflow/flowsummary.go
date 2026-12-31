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

// FlowSummary describes a flow without its state. Engine.Summary returns that of one flow, and ListOpen,
// ListRecentlyClosed and ListClosed those of many.
type FlowSummary struct {
	// FlowKey is the flow's key, which the operations on one flow take.
	FlowKey string `json:"flowKey,omitzero"`
	// WorkflowURL is the URL the flow's graph was loaded from, as Create was given it.
	WorkflowURL string `json:"workflowURL,omitzero"`
	// WorkflowName is the name of the flow's graph, as given to NewGraph.
	WorkflowName string `json:"workflowName,omitzero"`
	// Status is the flow's status: running or interrupted while it is open; completed, failed, terminated or cancelled
	// once it has closed.
	Status string `json:"status,omitzero"`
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
	// closes. Status is still running or interrupted meanwhile. The flow closes once every subgraph beneath it has.
	Terminating bool `json:"terminating,omitzero"`
	// Cancelling is true from when Cancel is called on the root flow until the engine has woken the steps that were
	// waiting at the time. Status is still running or interrupted meanwhile. False does not mean that the flow has
	// finished cancelling: the step after a task that was still running receives the cancellation only when that task
	// finishes.
	Cancelling bool `json:"cancelling,omitzero"`
	// CreatedAt is when the flow was created, by the clock of its database.
	CreatedAt time.Time `json:"createdAt,omitzero"`
	// StartedAt is when the engine started the flow. The engine starts a flow as part of creating it, before any
	// task has to run.
	StartedAt time.Time `json:"startedAt,omitzero"`
	// UpdatedAt is when the flow last changed status or raised another interrupt. It does not move as steps run. For a
	// closed flow it is when the flow closed. ListOpen and ListRecentlyClosed order by it, and apply the time window of
	// the Query to it.
	UpdatedAt time.Time `json:"updatedAt,omitzero"`
	// ArchivedAt is when archiving started, by the database's clock, normally about a minute after the flow closed. A
	// tree is listed once archiving finishes, which can be later than this timestamp. It is zero for a flow that is not
	// archived. ListClosed uses it to order results and apply the time window.
	ArchivedAt time.Time `json:"archivedAt,omitzero"`
	// Priority is the priority that the flow runs at: 1 or more, where a lower number runs first.
	Priority int `json:"priority,omitzero"`
	// FairnessKey is the key that groups the flow with others for fair scheduling, typically a tenant.
	FairnessKey string `json:"fairnessKey,omitzero"`
	// TraceID is the ID of the flow's OpenTelemetry trace, 32 hexadecimal digits, to look the flow up in your tracing
	// backend. It is empty if the engine had no tracer when the flow was created. Unlike FlowKey, it gives no access to
	// the flow.
	TraceID string `json:"traceID,omitzero"`
	// Subgraph is true for a flow that runs as a subgraph of another, and false for a root flow. The lists return only
	// root flows unless Query.IncludeSubgraphs is set.
	Subgraph bool `json:"subgraph,omitzero"`
	// Depth is how many subgraph levels below its root the flow is: 0 for a root flow, 1 for a subgraph its root
	// called, and so on. Subgraphs nest at most 64 levels deep.
	Depth int `json:"depth,omitzero"`
	// ParentStepKey is the key of the step in the parent flow that called this flow as its subgraph. It is empty for a
	// root flow. You can pass it to Engine.Step or Engine.Fork.
	ParentStepKey string `json:"parentStepKey,omitzero"`
	// RootFlowKey is the key of the root flow that this flow runs beneath, or the flow's own key if it is a root. Cancel,
	// Terminate, Delete and Continue take the key of a root flow and refuse that of a subgraph.
	RootFlowKey string `json:"rootFlowKey,omitzero"`
}
