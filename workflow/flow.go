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
	"math/rand/v2"
	"net/http"
	"regexp"
	"slices"
	"time"

	"github.com/microbus-io/errors"
)

// Flow is what a task receives for one step of a workflow. The task reads the flow's state from it, writes its output
// to it, and steers what happens next through its control methods: [Flow.Goto], [Flow.Retry], [Flow.Sleep],
// [Flow.Interrupt] and [Flow.Subgraph].
//
// A control request takes effect only if the task returns nil. If the task returns an error, the request is dropped,
// and so is everything that this run wrote. A run that makes more than one of the requests Goto, Retry, Interrupt and
// Subgraph fails its step, and the failure does not go to the task's onError transition. A Sleep can accompany a Goto
// or a Retry.
//
// When a step runs its task again, after a Retry, after an answered Interrupt or after a Subgraph returned, the state
// already includes what its earlier runs wrote.
//
// # A Flow is not safe for concurrent use
//
// A task has its Flow to itself while it runs, and the Flow has no lock. If your task starts goroutines, let them
// collect their results, and write the results to the Flow from a single goroutine before the task returns:
//
//	// WRONG: concurrent map writes
//	var g errgroup.Group
//	for _, id := range f.GetStrings("ids") {
//	    g.Go(func() error { f.SetString("r_"+id, lookup(id)); return nil })
//	}
//	return g.Wait()
//
//	// RIGHT: fan out, then write from one goroutine
//	ids := f.GetStrings("ids")
//	results := make([]string, len(ids))
//	var g errgroup.Group
//	for i, id := range ids {
//	    g.Go(func() error { results[i] = lookup(id); return nil })
//	}
//	if err := g.Wait(); err != nil {
//	    return err
//	}
//	for i, id := range ids {
//	    f.SetString("r_"+id, results[i])
//	}
//
// This matters more than the usual "not thread-safe" caveat. When the Go runtime detects two goroutines writing a map
// at once, it ends the process, and unlike a panic, this cannot be recovered. So one task that does this takes down the
// whole process that it runs in, with every unrelated task in it.
//
// To run work in parallel as steps of the workflow, fan out in the graph, such as with a forEach transition. Each
// branch then gets a Flow of its own.
type Flow struct {
	// State: the task's view (input with what it wrote applied) and what it wrote.
	state   State
	changes Changes

	// Control
	gotoNext         string
	retry            bool
	redeliver        bool
	sleepDuration    time.Duration
	interrupt        bool
	interruptName    string
	interruptPayload State

	// Dynamic subgraph request. subgraphURL holds the graph URL the engine LoadGraph's; subgraphInput is
	// the child's initial state.
	subgraphURL   string
	subgraphInput State

	// Park resolution (inbound), set by the orchestrator on dispatch from the step row.
	// interruptDone/resumeData resolve an Interrupt park; subgraphDone/subgraphResult/
	// subgraphError resolve a Subgraph park. A parker returns its resolved value once the
	// matching *Done flag is set, instead of re-arming.
	interruptDone  bool
	resumeData     State
	subgraphDone   bool
	subgraphResult State
	subgraphError  *errors.TracedError

	// cancelledErr is the flow's cancellation, set by the orchestrator when it runs a step of a cancelled flow;
	// Retry and Redeliver return it instead of arming.
	cancelledErr *errors.TracedError

	// Backoff of a Retry or a Redeliver. attempt counts the step's Retries, redeliveries its Redelivers since it last
	// started over or got its answer.
	attempt                int
	redeliveries           int
	backoffInitialDelay    time.Duration
	backoffDelayMultiplier float64
	backoffMaxDelay        time.Duration

	// Flow lifecycle timestamps, populated by the orchestrator on dispatch.
	// Useful to a task implementing its own elapsed-time / lifetime guard.
	createdAt     time.Time
	updatedAt     time.Time
	stepCreatedAt time.Time

	// Identity of the dispatch, populated by the orchestrator. The task's own flow and step keys,
	// for correlating logs/traces or calling back into the engine (History/Step) with its own keys.
	flowKey string
	stepKey string

	// carrierVersion is the carrier format version the Flow was decoded with, which every encoding of it repeats;
	// 0 if it was never decoded.
	carrierVersion int
}

// NewFlow creates a Flow with an empty state. The zero Flow is ready to use as well.
func NewFlow() *Flow {
	state, _ := NewState()
	return &Flow{
		state:   state,
		changes: NewChanges(),
	}
}

// --- State access ---

// The typed getters below return the zero value for a field that is absent or cleared, and PANIC on a
// field that is present but holds a value of the wrong type - reading a string as an int is a bug in the
// workflow, and returning 0 for it would let the task proceed on a value it never had (a GetInt of a 1.5
// retry delay yielding 0 is a hot loop against the downstream, not a slow retry).
//
// A panic here is a clean failure, not a crash: the orchestrator catches panics at the task-call boundary,
// so a mistyped read fails the step - routed to the graph's onError handler if it has one - with the stack
// trace attached. Use Get to HANDLE a mistyped field instead of failing on it: it returns the error.

// GetString returns a state field as a string. It returns "" if the field is absent or deleted, and panics if the field
// holds anything but a string, which fails the step. To handle a mismatch instead, use Get.
func (f *Flow) GetString(name string) string { return f.state.GetString(name) }

// GetStrings returns a state field as a string slice. It returns nil if the field is absent or deleted, and panics if
// the field holds anything but a list of strings, which fails the step. To handle a mismatch instead, use Get.
func (f *Flow) GetStrings(name string) []string { return f.state.GetStrings(name) }

// GetInt returns a state field as an int. It returns 0 if the field is absent or deleted, and panics if the field holds
// anything but a number written as an integer, which fails the step. Both 1.5 and 1.0 panic, so if a task in another
// language may write 1.0, use GetFloat. To handle a mismatch instead, use Get.
func (f *Flow) GetInt(name string) int { return f.state.GetInt(name) }

// GetFloat returns a state field as a float64. It returns 0 if the field is absent or deleted, and panics if the field
// holds anything but a number, or a number beyond the range of a float64, which fails the step. To handle a mismatch
// instead, use Get.
func (f *Flow) GetFloat(name string) float64 { return f.state.GetFloat(name) }

// GetBool returns a state field as a bool. It returns false if the field is absent or deleted, and panics if the field
// holds anything but a boolean, which fails the step. To handle a mismatch instead, use Get.
func (f *Flow) GetBool(name string) bool { return f.state.GetBool(name) }

// GetDuration returns a state field as a time.Duration. The field must hold an integer number of nanoseconds, which is
// how Set and SetDuration store a duration. GetDuration returns 0 if the field is absent or deleted, and panics if the
// field holds anything but an integer, which fails the step. To handle a mismatch instead, use Get.
func (f *Flow) GetDuration(name string) time.Duration { return f.state.GetDuration(name) }

// Get unmarshals the state field named name into target, a non-nil pointer, and reports whether the field was present.
// It sees what the task has written so far, on top of the state that the step was given.
//
// The field is stored as JSON, so a number reads into an int or a float64, and an object into a struct or a map. The
// names in an object match a struct's JSON tags, or its field names where there is no tag, and the match is
// case-sensitive. Use Get for structs and maps, and wherever you want to handle a type mismatch: Get returns it as an
// error, where the typed getters, such as GetInt, panic and fail the step.
//
// An object is merged into what a struct, a map or an any already holds. Members that the object does not name keep
// their values, so you can fill a struct with defaults first. In a loop, declare a fresh target for each field.
//
// For a field that is absent or deleted, Get returns (false, nil) and leaves target untouched, so a default that you
// set beforehand survives:
//
//	limit := 10
//	if _, err := f.Get("limit", &limit); err != nil {
//		return err
//	}
//
// If the value does not fit target's type, Get returns (false, err), and target may be partly filled.
func (f *Flow) Get(name string, target any) (ok bool, err error) {
	return f.state.Get(name, target)
}

// Has reports whether a state field is present and holds a value. A field that was deleted, or set to nil, is not
// present.
func (f *Flow) Has(name string) bool {
	return f.state.Has(name)
}

// Parse unmarshals the flow's state into target, typically a pointer to a struct. It sees what the task has written so
// far, on top of the state that the step was given. State fields match the struct's JSON tags, or its field names where
// there is no tag, and the match is case-sensitive.
//
// State fields with no matching struct field are ignored, and struct fields with no matching state field keep their
// values. If a value does not fit its field's type, Parse returns an error, and target may be partly filled.
//
// Parse only reads. A later change to target does not reach the flow: a task writes its output with Set and the typed
// setters.
func (f *Flow) Parse(target any) error {
	return f.state.Parse(target)
}

// CreatedAt returns when the flow was created, by the database's clock. In a subgraph, that is when the subgraph's own
// flow was created. A task can use it to limit the age of the flow, for example by returning an error if
// time.Since(flow.CreatedAt()) is over 24 hours. It is zero outside a task that the engine runs.
func (f *Flow) CreatedAt() time.Time {
	return f.createdAt
}

// UpdatedAt returns when the flow's status last changed, by the database's clock: when it was created, or when it was
// last interrupted or resumed. It does not move as steps run. It is zero outside a task that the engine runs.
func (f *Flow) UpdatedAt() time.Time {
	return f.updatedAt
}

// StepCreatedAt returns when this step was created, by the database's clock. It stays the same when the step runs
// again, such as after a Retry. The giveUpAfter of Retry does not count from it, so a task that wants to limit the time
// that has passed compares it with the clock before calling Retry. It is zero outside a task that the engine runs.
func (f *Flow) StepCreatedAt() time.Time {
	return f.stepCreatedAt
}

// Attempt returns how many times this step has called Retry: 0 on the first run, and 1 more after each Retry. A task
// can use it to limit retries by count, as in "if flow.Attempt() < 3", instead of or alongside Retry's giveUpAfter. A
// run that repeats for another reason keeps the same Attempt: after a crash, after a host's Redeliver, after an
// answered Interrupt or after a Subgraph returned.
func (f *Flow) Attempt() int {
	return f.attempt
}

// Redeliveries returns how many times the host has called Redeliver for this step. The count starts over at 0 after a
// Retry, when an Interrupt is answered and when a Subgraph returns. A host reads it to limit how long it waits for a
// worker that it cannot reach.
func (f *Flow) Redeliveries() int {
	return f.redeliveries
}

// FlowKey returns the key of the flow that this task runs in, in the form "{shard}-{hour}-{flowID}-{token}". Use it to
// correlate logs and traces, or to read the flow with Engine.History or Engine.Snapshot. In a subgraph, it is the key
// of the subgraph's own flow, which can be read but not cancelled, terminated, deleted or continued. It is empty
// outside a task that the engine runs.
func (f *Flow) FlowKey() string {
	return f.flowKey
}

// StepKey returns the key of the step that this task runs, in the form "{shard}-{hour}-{flowID}-{stepID}-{token}". Use
// it to correlate logs and traces, to read the step with Engine.Step, or as an idempotency key. It is empty outside a
// task that the engine runs.
//
// The key is the same on every run of the step, whether it repeats because of a Retry, a Redeliver, or the crash of a
// worker. That makes it the idempotency key for a side effect that the step makes: pass it to a service that
// deduplicates by it, or record it in the same transaction as the effect. A new step has a new key, and its effects
// happen again. That is the case for each round of a loop, for a Fork, a Continue and a new flow, and for the child
// that Subgraph starts again after a Retry. See https://docs.dwarf.run/building-workflows/tasks/#idempotency.
func (f *Flow) StepKey() string {
	return f.stepKey
}

// --- State mutation ---

// A task's output is its changes; state is the in-task working view. Every setter writes BOTH: changes (which is
// what the orchestrator persists) and state (so a later read in the same task sees the value written). A write
// replaces the field, whatever its reducer: a reducer only combines the values parallel branches hand their fan-in.

// ready makes a zero Flow writable: every write goes into both state and changes.
func (f *Flow) ready() {
	if f.state.IsZero() {
		f.state, _ = NewState()
	}
	if f.changes.IsZero() {
		f.changes = NewChanges()
	}
}

// Set writes a state field, replacing what it held. The value is stored as JSON, so it can be a struct, a map or any
// other value that marshals to JSON. A []byte is stored as a base64 string, and a jsontext.Value, which is also a
// json.RawMessage, as the JSON that it holds. A nil slice sets the field to an empty list, and a nil map to an empty
// object. A nil itself, or a nil pointer, deletes the field, as Del does.
//
// A write replaces the field even if the graph declares a reducer for it. A reducer combines values in two places only:
// where the parallel branches of a fan-out meet, and where Continue adds state to a completed flow. To accumulate a
// list, read it, append to it and write it back. Inside a fan-out branch, write only what the branch produced, as in
// Set("results", r) under ReducerAppend. The branches' values are then added to the field where they meet. If a branch
// writes back a value that it was handed, that value is counted again for each such branch. A later step of the same
// branch can read back what the branch wrote, and add to it.
//
// What a run wrote is discarded if its task returns an error. If all that a step wrote comes to more than 256,000,000
// bytes of JSON, the step fails, and the failure does not go to the task's onError transition.
//
// Set returns an error that names the field, and writes nothing, if the value cannot be marshalled to JSON, such as a
// NaN, an infinity, a channel or a string that is not valid UTF-8. For binary data, use a []byte. Set panics if name is
// not a valid state field name (see [IsValidFieldName]), which fails the step.
func (f *Flow) Set(name string, value any) error {
	mustBeFieldName(name)
	raw, err := marshalWrite(name, value)
	if err != nil {
		return errors.Trace(err)
	}
	f.ready()
	f.changes.write(name, raw)
	if isCleared(raw) {
		delete(f.state.d, name)
	} else {
		f.state.d[name] = raw
	}
	return nil
}

// mustSet is Set for the typed setters, which have no error to return. The panic is for a value that does not marshal,
// SetFloat's NaN or infinity or a string that is not valid UTF-8 (an invalid name panics in Set itself); the
// orchestrator turns it into a failure of the step, naming the field.
func (f *Flow) mustSet(name string, value any) {
	if err := f.Set(name, value); err != nil {
		panic(errors.Trace(err))
	}
}

// SetString writes a string to a state field, replacing what it held. It panics, which fails the step, if the string is
// not valid UTF-8 or if name is not a valid state field name.
func (f *Flow) SetString(name string, value string) { f.mustSet(name, value) }

// SetStrings writes a list of strings to a state field, replacing what it held. A nil slice sets the field to an empty
// list. It panics, which fails the step, if a string is not valid UTF-8 or if name is not a valid state field name.
func (f *Flow) SetStrings(name string, value []string) { f.mustSet(name, value) }

// SetInt writes an int to a state field, replacing what it held. Integers beyond ±2^53 may be rounded when they are
// read or combined, so hold a larger number, such as a 64-bit ID, as a string. SetInt panics, which fails the step, if
// name is not a valid state field name.
func (f *Flow) SetInt(name string, value int) { f.mustSet(name, value) }

// SetFloat writes a float64 to a state field, replacing what it held. It panics, which fails the step, on NaN or an
// infinity, which JSON cannot represent, or if name is not a valid state field name.
func (f *Flow) SetFloat(name string, value float64) { f.mustSet(name, value) }

// SetBool writes a bool to a state field, replacing what it held. It panics, which fails the step, if name is not a
// valid state field name.
func (f *Flow) SetBool(name string, value bool) { f.mustSet(name, value) }

// SetDuration writes a time.Duration to a state field as an integer number of nanoseconds, replacing what it held. A
// reducer or a when expression treats it as a number. SetDuration panics, which fails the step, if name is not a valid
// state field name.
func (f *Flow) SetDuration(name string, value time.Duration) { f.mustSet(name, value) }

// Del deletes the named state fields, whatever reducer they have. The task then sees each field as absent. Inside a
// fan-out branch, deleting a field that has a reducer withdraws the branch's value: where the branches meet, only the
// values of the other branches are combined, and if none of them gives one, the field keeps what the branches were
// handed. Del panics, which fails the step, if a name is not a valid state field name (see [IsValidFieldName]).
func (f *Flow) Del(names ...string) {
	for _, n := range names {
		mustBeFieldName(n)
		f.ready()
		f.changes.write(n, nil)
		delete(f.state.d, n)
	}
}

// Clear deletes every state field, as Del does. Use it where a task wants to start from a blank slate, such as at the
// boundary of a workflow. Like Del, it panics if the state holds a name that is not a valid state field name.
func (f *Flow) Clear() {
	for _, k := range slices.Collect(f.state.Names()) {
		f.Del(k)
	}
}

// Snapshot returns a copy of the flow's current state, including what the task has written so far. Use it, for
// instance, to pass the flow's whole state to a subgraph as its input. The copy is independent: a later write to the
// flow does not change it. It shares the stored values, so it is cheap in memory even if a field is large.
func (f *Flow) Snapshot() State {
	return f.state.Clone()
}

// --- Control ---

// Goto makes the flow continue with the named task, without evaluating the conditions of the current task's
// transitions. The graph must declare the jump with [Graph.AddTransitionGoto], from this task to that one. If it does
// not, the step fails, and the failure does not go to the task's onError transition. If Goto is called more than once,
// the last call counts, and an empty name withdraws the request.
func (f *Flow) Goto(taskName string) {
	f.gotoNext = taskName
}

// generatedInterruptName is the form of the names the engine generates, which a task may not choose. The engine holds the
// same form, for a reply that did not come through Interrupt.
var generatedInterruptName = regexp.MustCompile(`^interrupt-[0-9]+-[0-9]+$`)

/*
Interrupt pauses the flow until it gets external input, or returns that input once it has arrived.

On the first call, Interrupt records the request and returns yield=true, and the task must return nil right away. The
flow is then interrupted. Whoever answers finds the request, with its name and payload, through Engine.Interrupts, and
answers it with Engine.Resume. The task then runs again from the top. This time, Interrupt unmarshals the answer into
out, returns yield=false, and the task proceeds. If Resume was called with that name before the task asked, the first
call still returns yield=true, and the task runs again at once, without the flow being interrupted.

	var resume ResumeData
	yield, err := flow.Interrupt("", map[string]any{"request": "userInput"}, &resume)
	if err != nil || yield {
	    return err // nil: waiting for Resume
	}
	// proceed with resume

The payload is any value that marshals to a JSON object, such as a struct or a map[string]any, or nil for none. It is
copied, so a later change to it has no effect. The out argument is a pointer, such as a *struct or a *map[string]any, or
nil to ignore the answer. Fields match its JSON tags, and the match is case-sensitive.

A step can ask only once, unless a Retry starts it over, and can either interrupt or call a subgraph, not both. Before
the answer arrives, a second Interrupt in one run returns an error, as does an Interrupt after a Subgraph. After it
arrives, the name and the payload are ignored, and every call to Interrupt returns the same answer. To ask a second
question, use another step.

A name must be unique in its flow. If another step of the flow has already interrupted under the same name, whether it
still waits or was answered, the step fails, and the failure does not go to the task's onError transition. That includes
a name that a step used before it called Retry. The simplest way to keep to the rule is to pass an empty name: the
engine then generates one, such as "interrupt-81234-3", which is always unique. Choose a name when something outside the
flow must know it in advance, and make each one distinct: in a forEach, add the item ("approval-<item>"), and in a loop,
the round ("approval-<round>"). A subgraph is a flow of its own, so two subgraphs may use the same name.

A step that calls Retry may interrupt again under its own name, but if the first answer was sent twice, the second copy
can then answer the second request. To rule that out, pass an empty name or add the attempt to it.

A chosen name is 1 to 512 printable ASCII characters other than '|', neither beginning nor ending with a space (see
[IsValidName]). It cannot have the form of a generated name, "interrupt-<number>-<number>".

Interrupt returns an error, and does not pause the flow, if the name is not valid (status 400), if the payload does not
marshal to a JSON object, or if the step has already interrupted or called a subgraph. It also returns an error if the
answer does not fit out.
*/
func (f *Flow) Interrupt(name string, payload any, out any) (yield bool, err error) {
	if f.interruptDone {
		if out != nil {
			err := f.resumeData.Parse(out)
			if err != nil {
				return false, errors.Trace(err)
			}
		}
		return false, nil
	}
	// Single-park guard: a step parks at most once - interrupt XOR subgraph, and at most once per kind.
	// Reject arming an interrupt when this step already parked for a subgraph (resolved subgraphDone, or
	// armed earlier in this same dispatch via subgraphURL)...
	if f.subgraphDone || f.subgraphURL != "" {
		return false, errors.New("cannot interrupt: step already parked for a subgraph")
	}
	// ...or when an interrupt was already armed earlier in this same dispatch: a second flow.Interrupt
	// call before the task returns would otherwise silently overwrite the payload.
	if f.interrupt {
		return false, errors.New("cannot interrupt: step already armed an interrupt this dispatch")
	}
	if name != "" && !IsValidName(name) {
		return false, errors.New("cannot interrupt: invalid name %q: %s", name, nameRule, http.StatusBadRequest)
	}
	if generatedInterruptName.MatchString(name) {
		return false, errors.New("cannot interrupt: name %q has the form of a generated name", name, http.StatusBadRequest)
	}
	payloadState, err := NewState(payload)
	if err != nil {
		return false, errors.Trace(err)
	}
	f.interrupt = true
	f.interruptName = name
	f.interruptPayload = payloadState
	return true, nil
}

/*
Subgraph runs another workflow as a child of this flow, and returns its result once it completes.

On the first call, Subgraph records the request and returns yield=true, and the task must return nil right away. When
the child ends, the task runs again from the top. This time, Subgraph unmarshals the child's final state into out and
returns yield=false, with an error if the child failed or was cancelled ([IsCancelled] recognizes a cancellation).

	var out ChildOut
	yield, err := flow.Subgraph(childURL, ChildIn{Value: value}, &out)
	if yield {
	    return nil // the child is running
	}
	if errors.StatusCode(err) == http.StatusServiceUnavailable {
	    if yield, retryErr := flow.Retry(time.Second, 2.0, 30*time.Second, 0.2, time.Hour); yield || retryErr != nil {
	        return retryErr // nil: start the child again later
	    }
	}
	if err != nil {
	    return err
	}
	// read fields from out

Subgraph works like a function call. Only in crosses into the child, and only its final state crosses back: the child
does not see this flow's state, and does not change it. The in argument is any value that marshals to a JSON object,
such as a struct or a map[string]any, and its fields become the child's initial state. With a nil in, the child starts
with an empty state. To hand over this flow's whole state, pass flow.Snapshot(). The out argument is a pointer, such as
a *struct or a *map[string]any, or nil to ignore the result. Fields match its JSON tags, and the match is
case-sensitive.

A step can run only one child, unless a Retry starts it over, and can either call a subgraph or interrupt, not both.
Before the child ends, a second Subgraph in one run returns an error, as does a Subgraph after an Interrupt. After it
ends, workflowURL and in are ignored, and every call to Subgraph returns the result of that one child. To run a second
child, use another step.

Subgraph returns an error on the first call, and requests no child, if in does not marshal to a JSON object, if the step
has already interrupted or called a subgraph, or with status 400 if workflowURL is not valid (see [IsValidURL]).

If the child could not be started, the task runs again as if the child had failed, with nothing in out and one of these
errors, whose status is in errors.StatusCode:
  - the host's own error if it could not load the child's graph, such as a 503 if the graph cannot be reached right now
  - 404 if the graph does not exist
  - 400 if the graph is invalid, or if in holds a name that is not a valid state field name
  - 408 if the graph did not load within what was left of this task's time budget
  - 508 if this flow is already 64 subgraph levels below its root, the deepest that subgraphs nest

If the task returns the error, it takes the task's onError transition, if the graph has one. If the task calls Retry, it
runs again, and its next call to Subgraph starts a new child.
*/
func (f *Flow) Subgraph(workflowURL string, in any, out any) (yield bool, err error) {
	if f.subgraphDone {
		if out != nil {
			err := f.subgraphResult.Parse(out)
			if err != nil {
				return false, errors.Trace(err)
			}
		}
		if f.subgraphError != nil {
			// A copy, so a task that traces or annotates the error leaves the carrier's as delivered.
			delivered := *f.subgraphError
			return false, &delivered
		}
		return false, nil
	}
	// An empty URL is also how "no subgraph requested" reads (SubgraphRequested), so arming one would answer
	// yield=true for a request the engine never sees: the step would complete with no child.
	if !IsValidURL(workflowURL) {
		return false, errors.New("cannot start subgraph: invalid workflow URL %q: %s", workflowURL, urlRule, http.StatusBadRequest)
	}
	// Single-park guard: a step parks at most once - interrupt XOR subgraph, and at most once per kind.
	// Reject arming a subgraph when this step already parked for an interrupt (resolved interruptDone, or
	// armed earlier in this same dispatch via interrupt)...
	if f.interruptDone || f.interrupt {
		return false, errors.New("cannot start subgraph: step already parked for an interrupt")
	}
	// ...or when a subgraph was already armed earlier in this same dispatch: a second flow.Subgraph call
	// before the task returns would otherwise silently overwrite the child workflow/input.
	if f.subgraphURL != "" {
		return false, errors.New("cannot start subgraph: step already armed a subgraph this dispatch")
	}
	inputState, err := NewState(in)
	if err != nil {
		return false, errors.Trace(err)
	}
	f.subgraphURL = workflowURL
	f.subgraphInput = inputState
	return true, nil
}

/*
Retry asks the engine to run this task again after a backoff delay.

Retry has no condition of its own. Call it inside the error branch that your task decides is worth retrying, since most
errors, such as a validation failure or a rejected input, are not:

	result, err := callExternalAPI(ctx)
	if isTransient(err) {
	    if yield, retryErr := flow.Retry(1*time.Second, 2.0, 30*time.Second, 0.2, 1*time.Hour); yield || retryErr != nil {
	        return retryErr // nil: the retry is scheduled
	    }
	}
	if err != nil {
	    return err // not transient, or past the limit
	}
	return flow.Set("result", result)

Retry returns yield=true while the retry is within giveUpAfter. The task must then return nil, and runs again after the
delay: if it returns an error, that error ends the step instead. Once giveUpAfter is reached, Retry returns yield=false
and a nil err, and the task returns its own error. Retry schedules nothing and returns an error in two cases, and the
task returns that error:
  - The flow was cancelled, and this step runs once more only because its subgraph returned. The error is the
    cancellation, which [IsCancelled] recognizes. The step's onError transition receives it, or without one the step
    ends cancelled.
  - An argument is invalid, with status 400: initialDelay and maxIntervalDelay must not be negative, delayMultiplier
    must be a finite number that is not negative, and jitter must be between 0 and 1.

A retry starts the step over: an answered Interrupt asks again, and a returned Subgraph runs a new child. If your task
must not ask its human again, or run its child again, do the work that may need retrying in the next step. What the task
wrote before it called Retry is kept, and the next run sees it in its state, so call Retry before an append that must
not repeat.

giveUpAfter limits the total backoff: yield is true while the delays of every attempt so far, including the next one,
add up to at most giveUpAfter. With giveUpAfter <= 0, there is no limit. The limit counts only the delays that Retry
asks for, never the time on the clock, so a step that waits behind higher-priority work does not use up its retries. A
Sleep is the task's own wait, and is not counted either. To limit your sleeps too, keep a budget of your own, for
example in a state field, and check it before you call Retry. A zero initialDelay adds nothing to the total and never
reaches the limit, so limit immediate retries by count: pass a giveUpAfter of 0 and check flow.Attempt() first. The
delays are counted before jitter shortens them, so the number of attempts does not depend on chance. The delays of the
earlier attempts are computed again from the arguments of this call, so pass the same arguments on every call, and put a
wait that varies in a Sleep.

The first retry waits initialDelay, and each later one waits delayMultiplier times as long as the one before, up to
maxIntervalDelay: the delay after attempt N, counted from 0 as in Attempt, is min(initialDelay * delayMultiplier^N,
maxIntervalDelay). Pass a zero initialDelay to retry immediately, a zero maxIntervalDelay for no cap, and a
delayMultiplier of 1.0 to keep the delay constant, as 0 does too. If you also call Sleep, its duration is added to the
delay. To honor a provider's Retry-After, Sleep for it and call Retry with a jitter: the step waits at least that long,
and steps that were told to wait together still spread out after it.

jitter is the share of each delay that is random, from 0 to 1. Steps that fail in the same moment, such as when a
service that they all call goes down, otherwise come due together on every attempt. Jitter turns a delay d into a random
one between (1-jitter)*d and d: with 0 it is d itself, with 0.2 at least 80% of it, and with 1 anything up to d. Jitter
only shortens a delay, so maxIntervalDelay and giveUpAfter stay upper limits, and it never shortens a Sleep. If a wait
must not be cut short, put it in a Sleep, or pass a jitter of 0.
*/
func (f *Flow) Retry(initialDelay time.Duration, delayMultiplier float64, maxIntervalDelay time.Duration, jitter float64, giveUpAfter time.Duration) (yield bool, err error) {
	yield, err = f.backoff("Retry", initialDelay, delayMultiplier, maxIntervalDelay, jitter, giveUpAfter, f.attempt)
	f.retry = yield
	return yield, err
}

/*
Redeliver asks the engine to send this step to its task again later, as it stands. It is for a host, never for a task: a
host calls it when it could not deliver the step, because it could not reach the worker that runs the task, or because
the worker's reply was lost.

	err := send(ctx, taskURL, flow)
	if isUnreachable(err) {
	    yield, redeliverErr := flow.Redeliver(1*time.Second, 2.0, 30*time.Second, 0.2, 10*time.Minute)
	    if yield || redeliverErr != nil {
	        return redeliverErr // nil: sent again later
	    }
	    return errors.New("worker unreachable", http.StatusServiceUnavailable)
	}

Unlike Retry, Redeliver does not start the step over: in the next run, Interrupt returns the same answer, Subgraph
returns the same result of the same child, and Attempt stays as it was. What the step's earlier runs wrote is kept.

Redeliver returns yield=true while the redelivery is within giveUpAfter, and the host returns nil. Once giveUpAfter is
reached, Redeliver returns yield=false and a nil err, and the host returns its own error. If the step runs after its
flow was cancelled, Redeliver schedules nothing and returns the cancellation, which the host returns. If an argument is
invalid, it returns an error with status 400: initialDelay and maxIntervalDelay must not be negative, delayMultiplier
must be a finite number that is not negative, and jitter must be between 0 and 1.

The first redelivery waits initialDelay, and each later one waits delayMultiplier times as long as the one before, up to
maxIntervalDelay, or without a cap if that is zero. A delayMultiplier of 0 or 1.0 keeps the delay constant. jitter is
the share of each delay that is random: it shortens a delay d to a random one between (1-jitter)*d and d. Pass a jitter
if many steps can wait for one worker, or they all come due at once when it returns.

giveUpAfter limits the total backoff: yield is true while the delays of every redelivery so far, including the next one,
add up to at most giveUpAfter. With giveUpAfter <= 0, there is no limit. The delays are computed from the arguments of
this call and from Redeliveries, so pass the same arguments on every call. The count starts over after a Retry, when an
Interrupt is answered and when a Subgraph returns. giveUpAfter is not a deadline: the time that the step waits in the
engine, behind other work or while no engine runs, does not use it up. Choose it by how long a worker may stay
unreachable, not by the task's time budget. A task that must finish by some time checks StepCreatedAt itself, since the
engine does not promise when a step runs.

If the host redelivers a call whose reply was lost, the task may still be running, and a backoff shorter than the time
that it can still run lets two runs overlap. Choosing a long enough backoff is up to the host, with one exception. If
the engine's Shutdown cancelled the call, the engine makes sure that the step runs again no sooner than 30 seconds after
the call's deadline, or after the backoff if that is later. Such a Redeliver counts as any other.

A task that calls Redeliver itself fails, because the host checks what the task returned with [ValidateResult].
*/
func (f *Flow) Redeliver(initialDelay time.Duration, delayMultiplier float64, maxIntervalDelay time.Duration, jitter float64, giveUpAfter time.Duration) (yield bool, err error) {
	yield, err = f.backoff("Redeliver", initialDelay, delayMultiplier, maxIntervalDelay, jitter, giveUpAfter, f.redeliveries)
	f.redeliver = yield
	return yield, err
}

// ValidateResult checks the flow that a task returned, and returns an error with status 400 if the task called
// Redeliver, which only the host may do. A host calls it after the task ran without an error, whether in its own
// process or behind a transport whose reply the host decoded onto the flow. The host returns the error as the task's
// own, so the step fails or takes its onError transition. A call to Redeliver that scheduled nothing, because it was
// past its limit or the flow was cancelled, is not reported.
//
// Only the layer that ran the task or decoded its reply makes the check. A host that delegates to hosts.Mux or
// hosts.Remote leaves it to them, and no host checks after its own Redeliver: the check would take the host's request
// for the task's.
func ValidateResult(f *Flow) error {
	if f.redeliver {
		return errors.New("Redeliver is for the host, not for a task: a task tries again with Retry", http.StatusBadRequest)
	}
	return nil
}

// backoff records the backoff of a Retry or a Redeliver, named by signal, whose n earlier runs have backed off, and
// reports whether it is within giveUpAfter. A cancelled flow or an invalid argument records nothing and returns the
// error.
//
// The bound is checked on the delays before jitter: checked after, one draw would rescale the delays of all the earlier
// runs, which are recomputed from this call's arguments. With jitter, what is recorded is the one delay drawn for this
// run, as a constant backoff. Do not shorten the initial delay instead: a carrier rounds it to whole milliseconds, and
// the multiplier then grows the rounding along with it, until a short initial delay has no jitter left.
func (f *Flow) backoff(signal string, initialDelay time.Duration, delayMultiplier float64, maxIntervalDelay time.Duration, jitter float64, giveUpAfter time.Duration, n int) (yield bool, err error) {
	if f.cancelledErr != nil {
		// A copy, so a task that traces or annotates the error leaves the carrier's as delivered.
		delivered := *f.cancelledErr
		return false, &delivered
	}
	switch {
	case initialDelay < 0:
		return false, errors.New("%s: initialDelay %v is negative", signal, initialDelay, http.StatusBadRequest)
	case maxIntervalDelay < 0:
		return false, errors.New("%s: maxIntervalDelay %v is negative", signal, maxIntervalDelay, http.StatusBadRequest)
	case !(delayMultiplier >= 0) || math.IsInf(delayMultiplier, 1):
		return false, errors.New("%s: delayMultiplier %v is not a finite number that is not negative", signal, delayMultiplier, http.StatusBadRequest)
	case !(jitter >= 0 && jitter <= 1):
		return false, errors.New("%s: jitter %v is not between 0 and 1", signal, jitter, http.StatusBadRequest)
	}
	if giveUpAfter > 0 && !backoffFits(initialDelay, delayMultiplier, maxIntervalDelay, n, giveUpAfter) {
		return false, nil
	}
	if jitter > 0 {
		delay := backoffDelay(initialDelay, delayMultiplier, maxIntervalDelay, n)
		initialDelay, delayMultiplier = shorten(delay, 1-jitter*rand.Float64()), 1
	}
	f.backoffInitialDelay = initialDelay
	f.backoffDelayMultiplier = delayMultiplier
	f.backoffMaxDelay = maxIntervalDelay
	return true, nil
}

// shorten returns d scaled by a factor of at most 1, never longer than d: the largest Duration rounds up as a float64,
// to one that does not convert back.
func shorten(d time.Duration, factor float64) time.Duration {
	if scaled := float64(d) * factor; scaled < float64(d) {
		return time.Duration(scaled)
	}
	return d
}

// Sleep makes the engine wait for the given duration before the flow's next run: the next step, or this step again if
// the task also calls Retry. The wait starts when the task returns, and survives a restart of the engine. It is counted
// in whole milliseconds, and a fraction is dropped. If the step runs its next steps in parallel, each of them waits.
// Where the branches of a fan-out meet, only the Sleep of the branch that arrives last delays the next step.
//
// Sleep has no effect if the task returns an error, calls Interrupt or Subgraph, or is the last of its flow. If Sleep
// is called more than once, the last call counts. A duration of zero or less means no wait, and is not an error, so a
// computed delay needs no check first.
func (f *Flow) Sleep(duration time.Duration) {
	f.sleepDuration = duration
}
