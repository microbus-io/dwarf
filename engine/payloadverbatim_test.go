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

package engine

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// TestPayload_StoredAsWritten pins that every dialect hands a payload back byte for byte as the engine wrote it:
// an object's keys in their written order, and no spacing added. A database that respells JSON
// defeats the byte compare that finds what a rewrite of a list added (recordAdditions), so every later step of a
// rewrite loop takes the decoding pass.
func TestPayload_StoredAsWritten(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	const doc = `{"zz":1,"a":"b","m":[3,1,2]}`
	g := workflow.NewGraph("Verbatim")
	g.SetURL("Write", "verbatim/write")
	g.SetURL("Read", "verbatim/read")
	g.AddTransitionChain("Write", "Read", workflow.End)
	mux := hosts.NewMux()
	mux.HandleGraph("verbatim/wf", g)
	mux.HandleTask("verbatim/write", func(ctx context.Context, f *workflow.Flow) error {
		return f.Set("doc", json.RawMessage(doc))
	})
	mux.HandleTask("verbatim/read", func(ctx context.Context, f *workflow.Flow) error { return nil })
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(t.Context())))

	fk, outcome, err := e.Run(ctx, "verbatim/wf", nil, nil)
	assert.Must(assert.NoError(err))
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)

	_, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	read := func(column, task string) map[string]json.RawMessage {
		var data []byte
		assert.NoError(sh.DB().QueryRowContext(ctx, "SELECT "+column+" FROM dwarf_steps WHERE flow_id=? AND task_name=?", flowID, task).Scan(&data))
		fields := map[string]json.RawMessage{}
		assert.NoError(json.Unmarshal(data, &fields))
		return fields
	}
	assert.Equal(doc, string(read("changes", "Write")["doc"]), "the task's write, in the changes it was stored in")
	assert.Equal(doc, string(read("state", "Read")["doc"]), "the successor's input")
}
