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

// Query selects the flows that ListOpen, ListRecentlyClosed and ListClosed return, and that Purge removes. A flow has
// to match every filter that is set, and a filter left at zero matches every flow. Text filters other than Search match
// the whole value, case included.
//
// Limit is always required. FromTime and ToTime are required for ListClosed and Purge, and optional for ListOpen and
// ListRecentlyClosed. A query that is not valid is refused with a 400, such as one with a text filter that is not valid
// UTF-8 or holds a NUL character.
type Query struct {
	// Status selects the flows with this status: running or interrupted for ListOpen, and completed, failed, terminated or
	// cancelled for the others. Any other status is refused with a 400.
	Status string `json:"status,omitzero"`
	// WorkflowURL selects the flows of the workflow with this URL, as it was given to Create.
	WorkflowURL string `json:"workflowURL,omitzero"`
	// WorkflowName selects the flows whose graph has this name, as it was given to NewGraph.
	WorkflowName string `json:"workflowName,omitzero"`
	// FairnessKey selects the flows with this fairness key. If your host uses the tenant as the key, this lists the flows
	// of one tenant. You cannot select the flows that have no key.
	FairnessKey string `json:"fairnessKey,omitzero"`
	// Priority selects the flows with this priority.
	Priority int `json:"priority,omitzero"`
	// FromTime is the start of the time window, inclusive, to the millisecond. ListOpen and ListRecentlyClosed compare the
	// window with FlowSummary.UpdatedAt, and ListClosed and Purge with FlowSummary.ArchivedAt.
	//
	// For ListClosed and Purge, the window is limited to retained archive days through today, by the process's
	// clock. That portion may reach at most 31 days or the call returns 400. If the window reaches tomorrow, the
	// engine also checks that day to allow for a database clock ahead of the process's.
	FromTime time.Time `json:"fromTime,omitzero"`
	// ToTime is the end of the time window, exclusive, to the millisecond. It must not be before FromTime.
	ToTime time.Time `json:"toTime,omitzero"`
	// IncludeSubgraphs adds the flows that ran as subgraphs of others, which the lists otherwise leave out.
	// FlowSummary.Subgraph tells the two apart. Set it together with WorkflowURL to find every run of a workflow that
	// others call as a subgraph. Purge refuses it with a 400, since a subgraph is only removed together with its root
	// flow.
	IncludeSubgraphs bool `json:"includeSubgraphs,omitzero"`
	// Shard selects the flows on the shard with this index, as declared in the engine's shard spec. Zero selects all
	// shards. An index that the engine does not have is refused with a 400.
	Shard int `json:"shard,omitzero"`
	// Search selects the flows with this text anywhere in their WorkflowURL, WorkflowName, Error, TerminateReason,
	// CancelReason or flow key, ignoring case as the database's LOWER function does. That of SQLite ignores the case of
	// the letters A to Z only, so there an accented letter matches only in the same case. The text is matched literally:
	// '%' and '_' are not wildcards.
	Search string `json:"search,omitzero"`
	// Limit is the most flows that the call returns, or that Purge removes, over all shards: from 1 to 65,536. The call
	// takes the first ones in its order, which is the latest first for the lists and the oldest first for Purge. Subgraphs
	// that Purge removes with their root flow do not count. ListClosed can return more than Limit, because it adds every
	// other flow that was archived in the same millisecond as the last one. For a Search over many days, use a low Limit.
	Limit int `json:"limit,omitzero"`
}
