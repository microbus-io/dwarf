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

package enginetest

import (
	"context"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/internal/accessors"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// NoopHost is an engine.Host that does nothing. It is for a test that only starts and configures an engine: it has no
// graphs, so Create and Run return an error with status 404.
type NoopHost struct{}

// LoadGraph returns no graph and no error, which the engine reports as a graph that does not exist.
func (NoopHost) LoadGraph(ctx context.Context, name string) (*workflow.Graph, error) { return nil, nil }

// ExecuteTask succeeds without doing anything.
func (NoopHost) ExecuteTask(ctx context.Context, name string, flow *workflow.Flow) error {
	return nil
}

// WaitUntil calls cond every 5 milliseconds until it returns true or the timeout passes, and reports whether it did. It
// does not fail the test, so assert its result. Under -race the timeout is 5 times as long, so pass it unscaled.
func WaitUntil(t *testing.T, timeout time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(timeout * testTimeoutScale)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return cond()
}

// FlowStatus returns the status of a flow as its row in the live tables has it, read with SQL and not through the
// engine's operations. If the flow is not there, because it was deleted or archived, the test fails and FlowStatus
// returns an empty string. A malformed key or a shard that the engine does not have ends in a panic.
func FlowStatus(t *testing.T, e Engine, flowKey string) string {
	t.Helper()
	assert := testarossa.For(t)
	shard, _, flowID, _, err := keys.ParseFlowKey(flowKey)
	assert.NoError(err)
	sh, err := accessors.DB(e).Shard(shard)
	assert.NoError(err)
	db := sh.DB()
	var status string
	assert.NoError(db.QueryRowContext(context.Background(), "SELECT status FROM dwarf_flows WHERE flow_id=?", flowID).Scan(&status))
	return status
}

// CountRows runs a query that returns a single number, such as a SELECT COUNT(*), on the given shard, and returns that
// number. If the query fails, the test fails and CountRows returns 0. If the engine does not have the shard, the test
// fails and CountRows returns -1.
func CountRows(t *testing.T, e Engine, shard int, query string, args ...any) int {
	t.Helper()
	assert := testarossa.For(t)
	sh, err := accessors.DB(e).Shard(shard)
	if !assert.NoError(err) {
		return -1
	}
	db := sh.DB()
	var n int
	assert.NoError(db.QueryRowContext(context.Background(), query, args...).Scan(&n))
	return n
}

// Lister holds the operations of *engine.Engine that [ListAll] uses.
type Lister interface {
	ListOpen(ctx context.Context, query workflow.Query) ([]workflow.FlowSummary, error)
	ListClosed(ctx context.Context, query workflow.Query) ([]workflow.FlowSummary, error)
}

// Recent returns query with a FromTime a day ago, a ToTime an hour from now, and a Limit of 1,000, each only if query
// leaves it zero.
func Recent(query workflow.Query) workflow.Query {
	if query.FromTime.IsZero() {
		query.FromTime = time.Now().Add(-24 * time.Hour)
	}
	if query.ToTime.IsZero() {
		query.ToTime = time.Now().Add(time.Hour)
	}
	if query.Limit == 0 {
		query.Limit = 1000
	}
	return query
}

// ListAll returns the open flows, the closed flows that are not archived yet, and the archived flows that match query,
// with the defaults of [Recent]. Use it to find a flow that a test just closed, since neither ListOpen nor ListClosed
// returns a flow between its close and its archiving.
//
// The archived flows come after the others, and each flow is listed once. The Limit applies to the two groups
// separately, so ListAll can return up to twice as many flows.
func ListAll(ctx context.Context, e Lister, query workflow.Query) ([]workflow.FlowSummary, error) {
	query = Recent(query)
	all, err := accessors.ListLive(e, ctx, query)
	if err != nil {
		return nil, err
	}
	if query.Status != "" && !workflow.IsTerminalStatus(query.Status) {
		return all, nil
	}
	archived, err := e.ListClosed(ctx, query)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(all))
	for _, f := range all {
		seen[f.FlowKey] = true
	}
	for _, f := range archived {
		if !seen[f.FlowKey] {
			all = append(all, f)
		}
	}
	return all, nil
}
