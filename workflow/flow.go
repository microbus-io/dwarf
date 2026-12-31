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

// Flow is the carrier object passed to tasks. It holds the state and control
// signals for a single step in a workflow execution.
//
// # A Flow is NOT safe for concurrent use
//
// A task owns its Flow exclusively for the duration of its execution, and the Flow carries no lock. A
// task that fans out internally must therefore collect results in its own goroutines and write them to
// the Flow from a single goroutine:
//
//	// WRONG - concurrent map writes
//	var g errgroup.Group
//	for _, id := range f.GetStrings("ids") {
//	    g.Go(func() error { f.SetString("r_"+id, lookup(id)); return nil })
//	}
//	return g.Wait()
//
//	// RIGHT - fan out, then write from one goroutine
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
// This matters more than the usual "not thread-safe" caveat. Two goroutines writing a Flow trip the Go
// runtime's concurrent-map-write detector, which is a *throw*, not a panic: it cannot be recovered, so
// the engine's panic isolation around a task cannot contain it. One task that does this takes down the
// whole replica, and every unrelated flow in flight on it.
//
// Fanning work out across STEPS (a forEach transition) is the first-class way to parallelize, and each
// branch gets its own Flow.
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

// NewFlow creates a new Flow with initialized state. The zero Flow is ready to use as well.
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

// GetString returns a state field as a string. It returns "" if the field is absent, and panics if the
// field holds a non-string.
func (f *Flow) GetString(name string) string { return f.state.GetString(name) }

// GetStrings returns a state field as a string slice. It returns nil if the field is absent, and panics
// if the field holds anything but an array of strings.
func (f *Flow) GetStrings(name string) []string { return f.state.GetStrings(name) }

// GetInt returns a state field as an int. It returns 0 if the field is absent, and panics if the field
// holds a non-integer (a fractional number included).
func (f *Flow) GetInt(name string) int { return f.state.GetInt(name) }

// GetFloat returns a state field as a float64. It returns 0 if the field is absent, and panics if the
// field holds a non-number.
func (f *Flow) GetFloat(name string) float64 { return f.state.GetFloat(name) }

// GetBool returns a state field as a bool. It returns false if the field is absent, and panics if the
// field holds a non-boolean.
func (f *Flow) GetBool(name string) bool { return f.state.GetBool(name) }

// GetDuration returns a state field, an integer number of nanoseconds as Set and SetDuration store it, as a
// time.Duration. It returns 0 if the field is absent, and panics if the field holds anything but an integer.
func (f *Flow) GetDuration(name string) time.Duration { return f.state.GetDuration(name) }

// Get unmarshals the state field named name into target, a non-nil pointer, and reports whether the field
// was present. It reads the step's input state together with anything this task has already set.
//
// It coerces through JSON, so a stored number reads into an int or a float64 and a stored object into a
// struct or a map. Use it for those, and wherever a type mismatch should be handled rather than fail the
// step: Get returns the mismatch as an error, where the typed getters (GetInt, ...) panic.
//
// It decodes into target as encoding/json/v2 does, so an object is merged into what a struct, a map or an any already
// holds: members it does not name keep their values, which lets a struct be filled with defaults first. In a loop,
// declare a fresh target for each field.
//
// An absent or cleared field returns (false, nil) and leaves target untouched, so a default set beforehand
// survives:
//
//	limit := 10
//	if _, err := f.Get("limit", &limit); err != nil {
//		return err
//	}
//
// A present value that cannot be unmarshalled into target's type returns (false, err).
func (f *Flow) Get(name string, target any) (ok bool, err error) {
	return f.state.Get(name, target)
}

// Has reports whether a state field exists. A cleared slot (JSON null) reads
// as absent.
func (f *Flow) Has(name string) bool {
	return f.state.Has(name)
}

// Parse unmarshals the flow's state into target, typically a pointer to a struct whose fields are matched by
// their JSON tags. It reads the step's input state together with anything this task has already set. State
// fields with no matching struct field are ignored, cleared fields are skipped, and struct fields with no
// matching state field keep their values.
//
// Parse only reads. A task writes its output with Set and the typed setters.
func (f *Flow) Parse(target any) error {
	return f.state.Parse(target)
}

// CreatedAt returns the wall-clock time at which the flow was created. Useful for tasks that
// want to implement their own elapsed-time guard (e.g. "if time.Since(flow.CreatedAt()) > 24h
// then return an error to fail the workflow"). Zero when called outside a dispatched task or
// when the orchestrator has not populated it.
func (f *Flow) CreatedAt() time.Time {
	return f.createdAt
}

// UpdatedAt returns the wall-clock time of the flow's last status change, such as its start or its latest
// Resume; it does not move as steps run. Zero when called outside a dispatched task or when the orchestrator
// has not populated it.
func (f *Flow) UpdatedAt() time.Time {
	return f.updatedAt
}

// StepCreatedAt returns the wall-clock time at which this step was first created, preserved across
// retries of the step. Retry's giveUpAfter does not use it; a task that wants an elapsed-time bound reads it
// and gates Retry on it. Zero when called outside a dispatched task.
func (f *Flow) StepCreatedAt() time.Time {
	return f.stepCreatedAt
}

// Attempt returns the zero-based retry attempt counter for the current step: 0 on the first
// execution, incremented by the orchestrator on each Retry. A task can gate on it to bound retries
// by count (e.g. "if flow.Attempt() < 3") instead of, or alongside, Retry's time-based horizon.
// A host's Redeliver leaves it as it is.
func (f *Flow) Attempt() int {
	return f.attempt
}

// Redeliveries returns how many times the host redelivered the current step since it last started over or got its
// answer: 0 on its first execution, after a Retry, after a Resume of its Interrupt and when its Subgraph returns,
// incremented by the orchestrator on each Redeliver. A host reads it to bound its waits for a worker it cannot reach.
func (f *Flow) Redeliveries() int {
	return f.redeliveries
}

// FlowKey returns the external key of the flow this task is executing in, in the form
// "{shard}-{hour}-{flowID}-{token}". Useful for correlating logs/traces or calling back into the engine
// (e.g. History, Snapshot) for the task's own flow. Empty when called outside a dispatched task.
func (f *Flow) FlowKey() string {
	return f.flowKey
}

// StepKey returns the external key of the step this task is executing, in the form
// "{shard}-{hour}-{flowID}-{stepID}-{token}". Useful for correlating logs/traces or calling back into the engine
// (e.g. Step) for the task's own step. Empty when called outside a dispatched task.
//
// The key is the same on every execution of the step - a Retry, a Redeliver, or a re-run after a crash or an expired claim -
// so it is the idempotency key for a side effect the step makes: pass it to a downstream that deduplicates by it,
// or record it in the same transaction as the effect. A new step (a loop through Goto), a Fork, a Continue and a
// new flow each have a new key, and their effects happen again. See
// https://docs.dwarf.run/building-workflows/tasks/#idempotency.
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

// Set writes a state field, replacing what it held. Use this for complex types (structs, maps, etc.). A nil slice sets
// the field to an empty list and a nil map to an empty object; to delete the field, use Del. A nil itself, or a nil
// pointer, is a null, which deletes it too.
//
// A write replaces the field whatever reducer the graph declares for it: a reducer combines only the values
// parallel branches hand their fan-in, and Continue's additional state. So inside a fan-out branch, write the
// branch's own value - under ReducerAppend, Set("results", r) - and the fan-in adds it to the field; writing back
// the value read there would add what the branch was handed once per branch. A task that accumulates a list reads
// it, appends and writes it back, and the engine stores what the write added; inside a branch, it starts from the
// branch's own first write.
//
// It returns an error naming the field if the value cannot be marshalled to JSON: a NaN, an +Inf, a channel, a string
// that is not valid UTF-8 (carry binary data as a []byte, which is base64-encoded). It panics if name is
// not a valid state field name (IsValidFieldName); the orchestrator turns the panic into a failure of the step.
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

// SetString writes a state string field, as Set does. It panics if the string is not valid UTF-8.
func (f *Flow) SetString(name string, value string) { f.mustSet(name, value) }

// SetStrings writes a state string slice field, as Set does. It panics if a string is not valid UTF-8.
func (f *Flow) SetStrings(name string, value []string) { f.mustSet(name, value) }

// SetInt writes a state int field, as Set does.
func (f *Flow) SetInt(name string, value int) { f.mustSet(name, value) }

// SetFloat writes a state float64 field, as Set does. It panics on NaN or an infinity, which JSON cannot
// represent.
func (f *Flow) SetFloat(name string, value float64) { f.mustSet(name, value) }

// SetBool writes a state bool field, as Set does.
func (f *Flow) SetBool(name string, value bool) { f.mustSet(name, value) }

// SetDuration writes a state time.Duration field as an integer number of nanoseconds, as Set does. A reducer or a when
// expression treats it as a number.
func (f *Flow) SetDuration(name string, value time.Duration) { f.mustSet(name, value) }

// Del deletes the listed state fields, whatever reducer they have. Later reads in the task see each field as
// absent. Inside a fan-out branch, deleting a field a reducer combines withdraws the branch's value from the fan-in,
// which folds the other branches' values, or keeps what the branches were handed when none gives one. It panics,
// like Set, if a name is not a valid state field name.
func (f *Flow) Del(names ...string) {
	for _, n := range names {
		mustBeFieldName(n)
		f.ready()
		f.changes.write(n, nil)
		delete(f.state.d, n)
	}
}

// Clear deletes every state field, as Del on each, so it panics if the state holds a name that is not a valid
// state field name. Useful at workflow boundaries or anywhere a task wants a blank slate before populating it.
func (f *Flow) Clear() {
	for _, k := range slices.Collect(f.state.Names()) {
		f.Del(k)
	}
}

// Snapshot captures an independent copy of the flow's current state (including any changes applied so far) -
// for instance, to pass a subgraph the flow's whole state as its input.
//
// The copy is independent of the flow, so writing to the flow afterwards does not disturb it. It does not
// materialize field values, so snapshotting a large carried payload costs a map entry rather than the payload.
func (f *Flow) Snapshot() State {
	return f.state.Clone()
}

// --- Control ---

// Goto overrides transition routing. The orchestrator skips condition evaluation and follows the specified
// task instead.
//
// The target must be wired with graph.AddTransitionGoto(from, target) from this task. An unmatched target
// FAILS the step - it does not fall through to normal routing - because a goto that silently did nothing
// would send the flow down the very path the task was trying to override.
func (f *Flow) Goto(taskName string) {
	f.gotoNext = taskName
}

// generatedInterruptName is the form of the names the engine generates, which a task may not choose. The engine holds the
// same form, for a reply that did not come through Interrupt.
var generatedInterruptName = regexp.MustCompile(`^interrupt-[0-9]+-[0-9]+$`)

/*
Interrupt parks the flow to await external input, or returns the resume data once it has arrived.

A name must be unique in its flow. If another step of the flow has already interrupted under the same name, whether it
still waits or was answered, the step fails, and the failure does not go to the task's onError transition. Unique
includes a name that a step used before it called Retry. The simplest way to keep to the rule is to pass an empty name:
the engine then generates one, such as "interrupt-81234-3", which is always unique. Choose a name when something outside
the flow must know it in advance, and make each one distinct: a forEach adds its item ("approval-<item>") and a loop its
round ("approval-<round>"). A subgraph is a flow of its own, so two subgraphs may use the same name. A step that calls
Retry may interrupt again under its own name, but an answer to the first asking that is sent twice can then answer the
second. To rule that out, pass an empty name or add the attempt to it.

A chosen name is 1 to 512 printable ASCII characters other than '|', neither beginning nor ending with a space (IsValidName).
It cannot have the form of a generated name, "interrupt-<number>-<number>".

On the first call (not yet resumed) it records the interrupt request with the given payload - surfaced to the
awaiting caller so it can see what input the task needs - and returns yield=true. The task must return
immediately.

If Resume has already been called with that name, the answer is waiting: the call still returns yield=true, and the
task is run again at once, without the flow being interrupted.

On re-entry after Resume it unmarshals the resume data into out with yield=false and does not re-arm; the task
proceeds. The name and the payload are ignored then. The payload is any JSON-marshalable value (a struct or a map[string]any); out is a pointer (a *struct or
*map[string]any) the resume data is unmarshaled into by JSON tag, or nil to ignore it. The returned err is non-nil
if the name is not valid, if the payload cannot be marshalled, if out fails to unmarshal, or if this step already parked: a step parks at
most once, so a second Interrupt in one dispatch, or an Interrupt after a Subgraph, is rejected. A rejected call
does not arm the interrupt. The payload is copied, so
mutating it after the call does not change what is persisted. Symmetric with Subgraph: any in, pointer out.

	var resume ResumeData
	yield, err := flow.Interrupt("", map[string]any{"request": "userInput"}, &resume)
	if yield {
	    return nil // parked, awaiting Resume
	}
	// proceed with resume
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
Subgraph runs a child workflow and unmarshals its result once it completes, parking the step in between.

Semantically a function call: only the explicit in argument crosses the boundary into the child, and only the explicit
out crosses back. The parent's state does NOT auto-cross either direction. in is any JSON-marshalable value (a
struct or a map[string]any) and becomes the child's initial state field-by-field; a nil in means "no arguments"
(the child starts with empty state). A caller that wants the parent's full state to cross can pass flow.Snapshot() as
in. The out argument is a pointer (a *struct or *map[string]any) into which the child's final state is unmarshaled
by JSON tag; pass nil to ignore the result. Using a typed struct reads only the fields you declare, with type safety.

On the first call (child not yet run) it arms the subgraph park with the child workflow URL and in and returns
yield=true; the task must return immediately.

On re-entry after the child terminates it unmarshals the child's final state into out, returns yield=false, and sets
err if the child failed. Does not re-arm on re-entry. Like Interrupt, it returns an error without arming if in cannot
be marshalled or this step already parked, and a 400 if workflowURL is not valid (IsValidURL).

A child that could not be started comes back the same way, with no subflow created and nothing in out: err
carries the host's error when the child's graph could not be loaded (a 503 when its source is unreachable), a 404
when the graph does not exist, a 400 when it is invalid, a 408 when loading it did not finish within what was left of
this task's time budget, or a 508 when this flow is already 64 subgraph levels below its root, the deepest subgraphs
nest. Read the code with errors.StatusCode. Returning err takes the task's onError transition, if the graph has one;
flow.Retry runs the task again, and its next Subgraph call starts a new child.

	var out ChildOut
	yield, err := flow.Subgraph(childURL, ChildIn{Value: value}, &out)
	if yield {
	    return nil // parked, child running
	}
	if errors.StatusCode(err) == http.StatusServiceUnavailable {
	    if yield, retryErr := flow.Retry(time.Second, 2.0, 30*time.Second, 0.2, time.Hour); yield || retryErr != nil {
	        return retryErr // nil: spawn the child again later
	    }
	}
	if err != nil {
	    return err
	}
	// read fields from out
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
Retry asks the orchestrator to run this task again with exponential backoff, starting the step over: a resolved
Interrupt asks again and a returned Subgraph runs a new child. A step is what Retry repeats, so a task that must not
ask its human again, or run its child again, when it retries does the work that may need retrying in the next step.

Retry carries no condition of its own - it is the single retry primitive, called inside whatever error branch the
task decides is retryable. Keeping the condition explicit at the call site avoids the "retry on every error" trap
(most errors - validation, bad input, business rejections - should not be retried):

	result, err := callExternalAPI(ctx)
	if isTransient(err) {
	    if yield, retryErr := flow.Retry(1*time.Second, 2.0, 30*time.Second, 0.2, 1*time.Hour); yield || retryErr != nil {
	        return retryErr // nil: the retry is scheduled
	    }
	}
	if err != nil {
	    return err // not transient, or past the bound
	}
	flow.Set("result", result)

Retry returns yield=true while the retry is within its bound; the task returns nil and runs again after the delay.
It returns yield=false and a nil err once the bound is reached; the task returns its own error. It arms nothing and
returns an error in two cases, and the task returns that error:
  - The step runs after its flow was cancelled: the cancellation, which IsCancelled recognizes, so the step's onError
    handler receives it or the step ends cancelled.
  - An argument is invalid, with status 400: initialDelay and maxIntervalDelay must not be negative,
    delayMultiplier must be a finite number that is not negative, and jitter must be between 0 and 1.

giveUpAfter bounds the total backoff: yield is true while the backoff delays of every attempt so far, the next one
included, add up to at most giveUpAfter. Pass giveUpAfter <= 0 for unlimited retry. The bound counts only the
delays Retry itself asks for, computed from this call's arguments and Attempt, never the clock: the engine cannot
promise when an attempt runs, and time a step spends queued behind higher-priority work, or running, must not use
up its retries. A Sleep is the task's own wait, whichever is called first, and is not counted either; a task that
wants its sleeps bounded keeps its own budget, for example in a state field, and gates Retry on it. With a zero
initialDelay the total stays zero and never reaches the bound, so bound immediate retries by Attempt: pass
giveUpAfter 0 and check flow.Attempt() at the call site. The delays are counted before jitter shortens them, so the
number of attempts does not depend on chance. The earlier attempts' delays are recomputed from this call's arguments:
pass the same arguments on every call, and carry a wait that varies in a Sleep.

The delay before attempt N is min(initialDelay * delayMultiplier^N, maxIntervalDelay); pass a zero initialDelay for
immediate retries, a zero maxIntervalDelay for no per-interval cap, and a delayMultiplier of 1.0 to hold the delay
constant. Sleep, if also set, is added on top as a floor: to honor a provider's Retry-After, Sleep for it and Retry with
a jitter, so the step waits at least that long and the steps told to wait together still spread out after it.

jitter is the share of each delay that is random, from 0 to 1. Steps that fail in the same moment - a downstream's
outage - share a schedule and come due together on every attempt; jitter spreads them. A delay d becomes a random one
between (1-jitter)*d and d: with 0 it is d itself, with 0.2 at least 80% of it, with 1 anything up to d. Jitter only
shortens a delay, so maxIntervalDelay and giveUpAfter stay upper limits, and never a Sleep. Carry a wait that must not
be cut short in a Sleep, or pass 0.
*/
func (f *Flow) Retry(initialDelay time.Duration, delayMultiplier float64, maxIntervalDelay time.Duration, jitter float64, giveUpAfter time.Duration) (yield bool, err error) {
	yield, err = f.backoff("Retry", initialDelay, delayMultiplier, maxIntervalDelay, jitter, giveUpAfter, f.attempt)
	f.retry = yield
	return yield, err
}

/*
Redeliver is for a host, never for task code: it asks the orchestrator to send this step to its task again later,
as it stands, because the host could not deliver it - the worker that runs the task could not be reached, or its
reply was lost. Unlike Retry, it does not start the step over: the next run's Interrupt returns the same resume data,
its Subgraph the same result of the same child, and Attempt stays as it was. What the step's earlier runs wrote is
kept.

	err := send(ctx, taskURL, flow)
	if isUnreachable(err) {
	    if yield, redeliverErr := flow.Redeliver(1*time.Second, 2.0, 30*time.Second, 0.2, 10*time.Minute); yield || redeliverErr != nil {
	        return redeliverErr // nil: sent again later
	    }
	    return errors.New("worker unreachable", http.StatusServiceUnavailable)
	}

Its results, arguments, backoff and bound are Retry's, the bound counted by Redeliveries instead of Attempt: yield is
true while the backoff delays of every redelivery so far, the next one included, add up to at most giveUpAfter. A
Retry resets Redeliveries, and so does the step resolving an Interrupt or a Subgraph. A step that runs after its flow
was cancelled is not redelivered: Redeliver returns the cancellation, which the host returns. Pass a jitter if many steps
can wait on one worker, or they all come due at once when it returns.

giveUpAfter is a backoff budget, not a deadline: time the step spends waiting on the engine - behind other work, or
after a Shutdown - does not use it up. Choose it for how long a worker may stay unreachable, not from the task's time
budget. A task that must finish by some time checks StepCreatedAt itself; the engine does not promise when a step runs.

A task that arms Redeliver fails: the host checks what the task returned with ValidateResult, which refuses it. Called
in a step of a cancelled flow it returns the cancellation first and arms nothing, as Retry does.

The backoff is the host's to choose, and a host that redelivers a call whose reply was lost, while the task may still be
running, owns the overlap: a backoff shorter than the time the task can still run lets two runs overlap. For a call the
engine's Shutdown cancelled, the engine lengthens the wait if it must: the step runs again no sooner than the call's
deadline plus 30 seconds, or after the backoff if that is later. The Redeliver counts as any other.
*/
func (f *Flow) Redeliver(initialDelay time.Duration, delayMultiplier float64, maxIntervalDelay time.Duration, jitter float64, giveUpAfter time.Duration) (yield bool, err error) {
	yield, err = f.backoff("Redeliver", initialDelay, delayMultiplier, maxIntervalDelay, jitter, giveUpAfter, f.redeliveries)
	f.redeliver = yield
	return yield, err
}

// ValidateResult checks the flow a task returned. A host calls it after the task ran - in its own process, or across
// a transport whose reply it decoded onto the flow - and returns its error as the task's own, so the step fails, or
// takes its onError transition, as for any error the task returns. It reports a task that armed Redeliver, which is
// the host's alone, whether or not the flow was cancelled.
//
// The check belongs to the layer that ran the task or decoded its reply. A host that delegates to hosts.Mux or
// hosts.Remote leaves it to them, and no host checks after its own Redeliver: checked again, a wait the inner host
// armed reads as the task's.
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

// Sleep tells the orchestrator to wait for the given duration before the next execution. A non-positive
// duration is a no-op (no sleep is requested), not an error - "wait for no time" and "do not wait" are the
// same instruction, so a computed delay that lands at or below zero needs no guard at the call site.
func (f *Flow) Sleep(duration time.Duration) {
	f.sleepDuration = duration
}
