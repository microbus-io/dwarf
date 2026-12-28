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
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// TestSubgraphError_ReachesTheCallerWhole pins the subgraph_error column: a failed child's error reaches the
// caller's flow.Subgraph with its status code, fault code and properties, its message sanitized as every error
// message stored for a task is (a NUL in it replaced), and a caller retried after it sees no error on the re-run
// child. When the properties make the JSON too big to store, the caller still gets the message, status code and
// fault code, unless the fault code is too long to keep.
func TestSubgraphError_ReachesTheCallerWhole(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	run := func(t *testing.T, detail string, faultCode string) error {
		assert := testarossa.For(t)
		mux := hosts.NewMux()
		parent := workflow.NewGraph("Parent")
		parent.SetURL("Call", "sge/call")
		parent.AddTransition("Call", workflow.End)
		assert.NoError(parent.Validate())
		mux.HandleGraph("sge/parent", parent)
		child := workflow.NewGraph("Child")
		child.SetURL("Fail", "sge/fail")
		child.AddTransition("Fail", workflow.End)
		assert.NoError(child.Validate())
		mux.HandleGraph("sge/child", child)

		var got error
		mux.HandleTask("sge/call", func(ctx context.Context, f *workflow.Flow) error {
			yield, err := f.Subgraph("sge/child", nil, nil)
			if yield {
				return nil
			}
			if err != nil && f.Attempt() == 0 {
				got = err
				// The retry's re-run child succeeds, and the caller must see no error from the cleared column.
				if yield, err := f.Retry(time.Millisecond, 1, 0, 0, 0); yield || err != nil {
					return err
				}
			}
			return err
		})
		mux.HandleTask("sge/fail", func(ctx context.Context, f *workflow.Flow) error {
			if f.Attempt() > 0 || got != nil {
				return nil
			}
			return errors.New("bad\x00thing", http.StatusTeapot, "["+faultCode+"]", "detail", detail)
		})

		e := NewEngineUnderTest(t.Name())
		defer e.Shutdown(ctx)
		e.SetHost(mux)
		e.maxPayloadBytes = 1000
		assert.MustNoError(e.Startup(t.Context()))

		runCtx, cancel := context.WithTimeout(ctx, 30*time.Second*enginetest.TimeoutScale())
		defer cancel()
		_, outcome, err := e.Run(runCtx, "sge/parent", nil, nil)
		if assert.NoError(err) {
			assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
		}
		return got
	}

	t.Run("properties_kept", func(t *testing.T) {
		assert := testarossa.For(t)
		got := run(t, "small", "bad_thing")
		if assert.Error(got) {
			assert.Equal("bad�thing", got.Error())
			assert.Equal(http.StatusTeapot, errors.StatusCode(got))
			assert.Equal("bad_thing", errors.FaultCode(got))
			assert.Equal("small", errors.Convert(got).Properties["detail"])
		}
	})

	t.Run("unstorable_properties_dropped", func(t *testing.T) {
		assert := testarossa.For(t)
		got := run(t, strings.Repeat("d", 2000), "bad_thing")
		if assert.Error(got) {
			assert.Equal("bad�thing", got.Error())
			assert.Equal(http.StatusTeapot, errors.StatusCode(got))
			assert.Equal("bad_thing", errors.FaultCode(got))
			_, has := errors.Convert(got).Properties["detail"]
			assert.False(has, "properties too big to store are dropped")
		}
	})

	t.Run("long_fault_code_dropped_with_properties", func(t *testing.T) {
		assert := testarossa.For(t)
		got := run(t, strings.Repeat("d", 2000), strings.Repeat("c", maxFaultCodeBytes+1))
		if assert.Error(got) {
			assert.Equal(http.StatusTeapot, errors.StatusCode(got))
			assert.Equal("", errors.FaultCode(got))
		}
	})
}

// TestSubgraphErrorOf_KeepsAnErrorWithNoMessage pins that a child's error whose message is empty reaches the caller as
// itself, its status code and properties kept, and not as the text of its JSON.
func TestSubgraphErrorOf_KeepsAnErrorWithNoMessage(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	e := &Engine{maxPayloadBytes: maxPayloadBytes}
	col, err := e.encodeSubgraphError(errors.New("%s", "", http.StatusTeapot, "detail", "small"))
	assert.MustNoError(err)
	got := subgraphErrorOf(col)
	if assert.Error(got) {
		assert.Equal("", got.Error())
		assert.Equal(http.StatusTeapot, errors.StatusCode(got))
		assert.Equal("small", errors.Convert(got).Properties["detail"])
	}
	bare := subgraphErrorOf([]byte("50% done"))
	if assert.Error(bare) {
		assert.Equal("50% done", bare.Error())
	}
	assert.NoError(subgraphErrorOf([]byte("{}")))
}
