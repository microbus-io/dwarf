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
	"strconv"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// deadlineHold is how long a test holds an operation past its shard's deadline, set to deadlineTimeout.
const (
	deadlineTimeout = 400 * time.Millisecond
	deadlineHold    = 3 * deadlineTimeout / 2
)

// holdPastDeadline runs op, holds it at checkpoint until the shard's deadline has passed, lets it go and returns its
// error.
func holdPastDeadline(t *testing.T, e *Engine, checkpoint string, op func() error) error {
	t.Helper()
	assert := testarossa.For(t)
	seams := e.diags.Seams()
	seams.Break(checkpoint)
	defer seams.Resume(checkpoint)
	done := make(chan error, 1)
	go func() { done <- op() }()
	assert.Must(assert.True(seams.WaitTimeout(t.Context(), checkpoint, 10*time.Second*enginetest.TimeoutScale()), "the operation never reached %s", checkpoint))
	time.Sleep(deadlineHold)
	seams.Resume(checkpoint)
	return <-done
}

// TestDeadline_ALostCreateCommitIs504 pins the uncertain outcome at the operation: a Create whose commit landed while
// its deadline passed and its reply was lost answers a 504, not the retryable 503, and the flow exists.
func TestDeadline_ALostCreateCommitIs504(t *testing.T) {
	assert := testarossa.For(t)
	mux := hosts.NewMux()
	lostCommitLinear(mux, "dlcreate", nil)
	e, _ := newLostCommitEngine(t, mux)
	sh, err := e.db.Shard(1)
	assert.MustNoError(err)

	e.diags.Seams().Inject(diagnostics.Join(diagnostics.FaultCreateCommitLost, "dlcreate/g"))
	sh.SetTimeoutShort(deadlineTimeout)
	err = holdPastDeadline(t, e, diagnostics.Join(diagnostics.CheckpointCommitLost, diagnostics.FaultCreateCommitLost), func() error {
		_, err := e.Create(t.Context(), "dlcreate/g", nil, nil)
		return err
	})
	sh.SetTimeoutShort(0)
	assert.Equal(http.StatusGatewayTimeout, errors.StatusCode(err), "%v", err)
	var flows int
	assert.MustNoError(sh.DB().QueryRowContext(t.Context(), "SELECT COUNT(*) FROM dwarf_flows").Scan(&flows))
	assert.Equal(1, flows, "the commit landed")
}

// TestDeadline_AResumeCutShortBeforeItsTransactionIs503 pins the certain outcome: a Resume its deadline ended before its
// transaction began wrote nothing, and answers the retryable 503; the flow is still interrupted, and the retry resumes it.
func TestDeadline_AResumeCutShortBeforeItsTransactionIs503(t *testing.T) {
	assert := testarossa.For(t)
	mux := hosts.NewMux()
	g := workflow.NewGraph("DeadlineResume")
	g.SetURL("A", "dlresume/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph("dlresume/g", g)
	mux.HandleTask("dlresume/a", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Interrupt("", nil, nil)
		if yield || err != nil {
			return err
		}
		return nil
	})
	e, _ := newLostCommitEngine(t, mux)
	sh, err := e.db.Shard(1)
	assert.MustNoError(err)
	fk := createInterruptedFlow(t, e, "dlresume/g")

	sh.SetTimeoutMedium(deadlineTimeout)
	err = holdPastDeadline(t, e, diagnostics.CheckpointResumeBeforeFlowWrite, func() error {
		return enginetest.ResumeOnly(t.Context(), e, fk, nil)
	})
	sh.SetTimeoutMedium(0)
	assert.Equal(http.StatusServiceUnavailable, errors.StatusCode(err), "%v", err)
	assert.True(database.IsDeadline(err))
	out, err := e.Snapshot(t.Context(), fk)
	assert.MustNoError(err)
	assert.Equal(workflow.StatusInterrupted, out.Status, "the cut-short Resume wrote nothing")
	assert.NoError(enginetest.ResumeOnly(t.Context(), e, fk, nil))
	assert.Equal(workflow.StatusCompleted, awaitBounded(t, e, fk).Status)
}

// TestDeadline_ALostResumeCommitIs503 pins that an uncertain Resume is the retryable 503: it names the interrupt it
// answers, so on a flow with two interruptions a retry after a commit that landed is a 409, and the other one still
// waits for its own answer.
func TestDeadline_ALostResumeCommitIs503(t *testing.T) {
	assert := testarossa.For(t)
	mux := hosts.NewMux()
	g := workflow.NewGraph("DeadlineTwoAsks")
	g.SetURL("Src", "dltwo/src")
	g.SetURL("A", "dltwo/ask")
	g.SetURL("B", "dltwo/ask")
	g.SetURL("J", "dltwo/join")
	g.SetFanIn("J")
	g.AddTransition("Src", "A")
	g.AddTransition("Src", "B")
	g.AddTransition("A", "J")
	g.AddTransition("B", "J")
	g.AddTransition("J", workflow.End)
	mux.HandleGraph("dltwo/g", g)
	mux.HandleTask("dltwo/src", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("dltwo/ask", func(ctx context.Context, f *workflow.Flow) error {
		yield, err := f.Interrupt(f.StepKey(), nil, nil)
		if yield || err != nil {
			return err
		}
		return nil
	})
	mux.HandleTask("dltwo/join", func(ctx context.Context, f *workflow.Flow) error { return nil })
	e, _ := newLostCommitEngine(t, mux)
	sh, err := e.db.Shard(1)
	assert.MustNoError(err)
	fk, err := e.Create(t.Context(), "dltwo/g", nil, nil)
	assert.MustNoError(err)
	_, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.MustNoError(err)
	interrupted := func() int {
		var n int
		assert.MustNoError(sh.DB().QueryRowContext(t.Context(),
			"SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND status='"+workflow.StatusInterrupted+"'", flowID).Scan(&n))
		return n
	}
	assert.Must(assert.True(enginetest.WaitUntil(t, 10*time.Second, func() bool { return interrupted() == 2 }), "both branches never interrupted"))

	prompts, err := e.Interrupts(t.Context(), fk, workflow.InterruptQuery{Limit: 10})
	assert.MustNoError(err)
	assert.Must(assert.Len(prompts, 2))
	fault := diagnostics.Join(diagnostics.FaultResumeCommitLost, strconv.Itoa(flowID))
	e.diags.Seams().Inject(fault)
	sh.SetTimeoutMedium(deadlineTimeout)
	err = holdPastDeadline(t, e, diagnostics.Join(diagnostics.CheckpointCommitLost, diagnostics.FaultResumeCommitLost), func() error {
		return e.Resume(t.Context(), fk, prompts[0].Name, map[string]any{"answer": "first"})
	})
	sh.SetTimeoutMedium(0)
	assert.Equal(http.StatusServiceUnavailable, errors.StatusCode(err), "%v", err)
	assert.Equal(1, interrupted(), "the lost commit resumed one interruption")
	assert.Equal(http.StatusConflict, errors.StatusCode(e.Resume(t.Context(), fk, prompts[0].Name, map[string]any{"answer": "first"})))
	assert.Equal(1, interrupted(), "the retry answered the other interruption")
	assert.NoError(e.Resume(t.Context(), fk, prompts[1].Name, nil))
	assert.Equal(workflow.StatusCompleted, awaitBounded(t, e, fk).Status)
}

// TestDeadline_ARunCutShortInItsWaitIs504 pins Run's wait phase: once Run's flow exists, a deadline in its wait answers
// a 504 beside the flow's key, not the 503 a caller would retry into a second flow.
func TestDeadline_ARunCutShortInItsWaitIs504(t *testing.T) {
	assert := testarossa.For(t)
	mux := hosts.NewMux()
	lostCommitLinear(mux, "dlrun", nil)
	e, _ := newLostCommitEngine(t, mux)
	sh, err := e.db.Shard(1)
	assert.MustNoError(err)

	sh.SetTimeoutMedium(time.Nanosecond) // the wait's reads; the create's are short
	fk, out, err := e.Run(t.Context(), "dlrun/g", nil, nil)
	sh.SetTimeoutMedium(0)
	assert.Equal(http.StatusGatewayTimeout, errors.StatusCode(err), "%v", err)
	assert.NotEqual("", fk, "the flow's key comes back with the error")
	assert.Nil(out)
	assert.Equal(workflow.StatusCompleted, awaitBounded(t, e, fk).Status, "the flow runs on")
}
