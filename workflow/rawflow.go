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

import (
	"math"
	"time"

	"github.com/microbus-io/errors"
)

// RawFlow lets you prepare a [Flow] for a task and inspect its writes and control requests after the call. To drive
// a task directly, set up a RawFlow, pass its Flow to the task and inspect the RawFlow when it returns. Use a single
// goroutine to access it.
type RawFlow struct {
	Flow
}

// NewRawFlow creates a RawFlow with an empty state.
func NewRawFlow() *RawFlow {
	return &RawFlow{
		Flow: *NewFlow(),
	}
}

// --- Raw state access (for orchestrator use) ---

// RawState returns a copy of the state as the task sees it, including what the task wrote.
func (f *RawFlow) RawState() State {
	return f.state.Clone()
}

// RawChanges returns a copy of what the step wrote: the changes set with SetRawChanges, and what the task wrote on top
// of them.
func (f *RawFlow) RawChanges() Changes {
	return f.changes.Clone()
}

// SetRawState replaces the state that the task reads with a copy of the given state. Unlike Set, it does not record the
// fields as written by the task.
func (f *RawFlow) SetRawState(state State) {
	f.state = state.Clone()
}

// SetRawChanges replaces what the step has written with a copy of the given changes, such as those of the step's
// earlier runs. It does not apply them to the state that the task reads: set that with SetRawState.
func (f *RawFlow) SetRawChanges(changes Changes) {
	f.changes = changes.Clone()
}

// SetAttempt sets how many times the step has called Retry before. [Flow.Attempt] returns it, and Retry computes its
// delay and its limit from it.
func (f *RawFlow) SetAttempt(attempt int) {
	f.attempt = attempt
}

// SetRedeliveries sets how many times the host has redelivered the step before. [Flow.Redeliveries] returns it, and
// Redeliver computes its delay and its limit from it.
func (f *RawFlow) SetRedeliveries(redeliveries int) {
	f.redeliveries = redeliveries
}

// SetCreatedAt sets when the flow was created, which [Flow.CreatedAt] returns.
func (f *RawFlow) SetCreatedAt(createdAt time.Time) {
	f.createdAt = createdAt
}

// SetUpdatedAt sets the time that [Flow.UpdatedAt] returns.
func (f *RawFlow) SetUpdatedAt(updatedAt time.Time) {
	f.updatedAt = updatedAt
}

// SetStepCreatedAt sets when the step was created, which [Flow.StepCreatedAt] returns.
func (f *RawFlow) SetStepCreatedAt(stepCreatedAt time.Time) {
	f.stepCreatedAt = stepCreatedAt
}

// SetFlowKey sets the key of the flow, which [Flow.FlowKey] returns.
func (f *RawFlow) SetFlowKey(flowKey string) {
	f.flowKey = flowKey
}

// SetStepKey sets the key of the step, which [Flow.StepKey] returns.
func (f *RawFlow) SetStepKey(stepKey string) {
	f.stepKey = stepKey
}

// SetInterruptResolution makes the step one whose interrupt was answered: [Flow.Interrupt] returns resumeData with
// yield=false instead of asking. It begins another run of the step, so that Interrupt can be called once more. The state
// is not copied, so do not modify it afterwards.
func (f *RawFlow) SetInterruptResolution(resumeData State) {
	f.interruptDone = true
	f.interruptCalled = false
	f.resumeData = resumeData
}

// SetSubgraphResolution makes the step one whose subgraph has ended: [Flow.Subgraph] returns the child's final state
// and its error, nil for none, with yield=false instead of requesting a child. It begins another run of the step, so
// that Subgraph can be called once more. The state is not copied, so do not modify it afterwards.
//
// The task receives the error as an *errors.TracedError without a stack. If err is one itself, its message, status
// code, fault code, trace ID and properties are kept. Any other error keeps only its message, and reads as a 500, even
// if it wraps an error that has a status.
func (f *RawFlow) SetSubgraphResolution(result State, err error) {
	f.subgraphDone = true
	f.subgraphCalled = false
	f.subgraphResult = result
	f.subgraphError = nil
	if err != nil {
		delivered := errors.TracedError{Err: err}
		if traced, ok := err.(*errors.TracedError); ok {
			delivered = *traced
		}
		delivered.Stack = nil
		f.subgraphError = &delivered
	}
}

// SetCancellation makes the step one that runs after its flow was cancelled: Retry and Redeliver return err and
// schedule nothing. A nil err undoes it. The task receives the error without its stack.
func (f *RawFlow) SetCancellation(err error) {
	f.cancelledErr = nil
	if err != nil {
		delivered := errors.TracedError{Err: err}
		if traced, ok := err.(*errors.TracedError); ok {
			delivered = *traced
		}
		delivered.Stack = nil
		f.cancelledErr = &delivered
	}
}

// --- Control signal inspection (what the task asked of the orchestrator) ---

// GotoRequested returns the name of the task that the task asked for with Goto, or "" if it did not.
func (f *RawFlow) GotoRequested() string {
	return f.gotoNext
}

// RetryRequested returns the backoff that the task asked for, and reports in ok whether it did: whether a call to Retry
// returned yield=true. If that call passed a jitter, initialDelay is the delay already drawn for the next attempt, and
// multiplier is 1. A zero maxDelay means no cap.
func (f *RawFlow) RetryRequested() (initialDelay time.Duration, multiplier float64, maxDelay time.Duration, ok bool) {
	if !f.retry {
		return 0, 0, 0, false
	}
	return f.backoffInitialDelay, f.backoffDelayMultiplier, f.backoffMaxDelay, true
}

// RetryDelay returns how long the step waits before it runs again, given its attempt when it called Retry, counted from
// 0, or zero if it did not call Retry. The delay is min(initialDelay * multiplier^attempt, maxDelay), with the values
// that RetryRequested returns: a multiplier of 0 keeps the delay constant, and a zero maxDelay means no cap. A Sleep is
// not included.
func (f *RawFlow) RetryDelay(attempt int) time.Duration {
	if !f.retry {
		return 0
	}
	return backoffDelay(f.backoffInitialDelay, f.backoffDelayMultiplier, f.backoffMaxDelay, attempt)
}

// RedeliverRequested returns the backoff that the host asked for, and reports in ok whether it did: whether a call to
// Redeliver returned yield=true. If that call passed a jitter, initialDelay is the delay already drawn for the next
// run, and multiplier is 1. A zero maxDelay means no cap.
func (f *RawFlow) RedeliverRequested() (initialDelay time.Duration, multiplier float64, maxDelay time.Duration, ok bool) {
	if !f.redeliver {
		return 0, 0, 0, false
	}
	return f.backoffInitialDelay, f.backoffDelayMultiplier, f.backoffMaxDelay, true
}

// RedeliverDelay returns how long the step waits before it is sent again, given its number of redeliveries when
// Redeliver was called, or zero if it was not. The delay is min(initialDelay * multiplier^redeliveries, maxDelay), with
// the values that RedeliverRequested returns: a multiplier of 0 keeps the delay constant, and a zero maxDelay means no
// cap. A Sleep is not included.
func (f *RawFlow) RedeliverDelay(redeliveries int) time.Duration {
	if !f.redeliver {
		return 0
	}
	return backoffDelay(f.backoffInitialDelay, f.backoffDelayMultiplier, f.backoffMaxDelay, redeliveries)
}

// backoffDelay is min(initialDelay * multiplier^attempt, maxDelay); a non-positive multiplier or maxDelay
// disables that term. A negative initialDelay, which Retry refuses but a carrier decoded off the wire may hold,
// comes back as it is, for the engine to refuse. Without a maxDelay the product saturates at the largest Duration:
// converting a float64 past int64's range is implementation-defined, and a huge delay came out negative on amd64.
//
// The loop stops early once the product reaches the ceiling only for a multiplier that cannot bring it back down:
// a multiplier below 1 decays a delay that starts above the cap, so stopping there returned the cap at every
// attempt. A decaying product stops once it reaches zero.
func backoffDelay(initialDelay time.Duration, multiplier float64, maxDelay time.Duration, attempt int) time.Duration {
	ceiling := time.Duration(math.MaxInt64)
	if maxDelay > 0 {
		ceiling = maxDelay
	}
	delay := float64(initialDelay)
	if multiplier > 0 && multiplier != 1 && delay > 0 {
		for range attempt {
			if (multiplier >= 1 && delay >= float64(ceiling)) || delay == 0 {
				break
			}
			delay *= multiplier
		}
	}
	if delay >= float64(ceiling) {
		return ceiling
	}
	return time.Duration(delay)
}

// backoffFits checks delays 0..attempt against budget, with inputs validated by Retry or Redeliver. The unrounded product
// advances once per delay so the sum matches backoffDelay's per-attempt rounding without replaying every prefix.
// Constant and capped tails use division to avoid overflowing either the sum or attempt+1.
func backoffFits(initialDelay time.Duration, multiplier float64, maxDelay time.Duration, attempt int, budget time.Duration) bool {
	if attempt < 0 || initialDelay == 0 {
		return true
	}
	ceiling := time.Duration(math.MaxInt64)
	if maxDelay > 0 {
		ceiling = maxDelay
	}
	product := float64(initialDelay)
	for remaining := attempt; ; remaining-- {
		delay := ceiling
		if product < float64(ceiling) {
			delay = time.Duration(product)
		}
		if delay == 0 {
			return true // a decaying product below one nanosecond contributes no more delay
		}
		next := product * multiplier
		if multiplier == 0 || next == product || (multiplier > 1 && delay == ceiling) {
			return int64(remaining) < int64(budget/delay)
		}
		if delay > budget {
			return false
		}
		budget -= delay
		if remaining == 0 {
			return true
		}
		product = next
	}
}

// SleepRequested returns the duration that the task asked for with Sleep, or zero if it did not ask or if the duration
// was negative.
func (f *RawFlow) SleepRequested() time.Duration {
	return max(f.sleepDuration, 0)
}

// InterruptRequested returns the name and the payload that the task passed to Interrupt, and reports whether it asked
// to interrupt the flow. The name is empty if the task left it to the engine to generate one. A Flow decoded from the
// reply of a task server may carry a name that Interrupt would have refused.
func (f *RawFlow) InterruptRequested() (name string, payload State, requested bool) {
	return f.interruptName, f.interruptPayload, f.interrupt
}

// SubgraphRequested returns the workflow URL and the input that the task passed to Subgraph, and reports whether it
// asked for a child.
func (f *RawFlow) SubgraphRequested() (url string, input State, ok bool) {
	if f.subgraphURL == "" {
		return "", State{}, false
	}
	return f.subgraphURL, f.subgraphInput, true
}
