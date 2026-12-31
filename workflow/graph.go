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
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/microbus-io/boolexp"
	"github.com/microbus-io/errors"
)

// End is the target of a transition that ends the flow. It is not a task. Its value, "END", stands for it in the JSON
// of a graph and in diagrams.
const End = "END"

// Task is one task in a workflow graph. Name identifies it in the graph and on the steps that run it
// (FlowStep.TaskName). URL is what the host's ExecuteTask receives to find the code to run.
type Task struct {
	Name string `json:"name"`
	URL  string `json:"url,omitzero"`
}

// The kinds of transition, held in Transition.Kind. An ordinary transition has an empty kind. It is taken when the
// source task succeeds and its When holds, if it has one. If several ordinary transitions of a task qualify, all are
// taken, and their targets run in parallel.
const (
	// TransitionSwitch is taken when the source task succeeds, if it is the first switch transition of the task whose
	// When holds. At most one switch transition of a task is taken.
	TransitionSwitch = "switch"
	// TransitionGoto is taken only when the source task calls Flow.Goto with the name of its target.
	TransitionGoto = "goto"
	// TransitionError is taken when the source task returns an error, instead of failing the flow.
	TransitionError = "error"
)

// Transition is a possible move from one task of a graph to another. From and To are names of tasks, not URLs, and To
// can also be [End].
type Transition struct {
	From string `json:"from"`
	To   string `json:"to"`
	// Kind is empty for an ordinary transition, or TransitionSwitch, TransitionGoto or TransitionError.
	Kind string `json:"kind,omitzero"`
	// When is a boolean expression over the flow's state, such as "score > 0.8", that has to hold for the transition to be
	// taken. It is required on a switch transition, optional on an ordinary one, and not allowed on the other kinds.
	When string `json:"when,omitzero"`
	// ForEach names a state field that holds a list. The target then runs once for each element, in parallel. Only an
	// ordinary transition can have it.
	ForEach string `json:"forEach,omitzero"`
	// As names the state field in which each branch of a ForEach finds its element: "item" if
	// Graph.AddTransitionForEach or the JSON of the graph gives no name.
	As string `json:"as,omitzero"`
}

// UnmarshalJSON decodes a transition from JSON. In place of "kind" it also accepts "onError", "withGoto" or "switch"
// set to true. If "forEach" is set without "as", As becomes "item".
func (t *Transition) UnmarshalJSON(data []byte) error {
	return json.Unmarshal(data, t)
}

// UnmarshalJSONFrom decodes a transition from JSON as [Transition.UnmarshalJSON] does.
func (t *Transition) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	type plain Transition
	var v struct {
		plain
		WithGoto bool `json:"withGoto"`
		OnError  bool `json:"onError"`
		Switch   bool `json:"switch"`
	}
	if err := decodeStrict(dec, &v); err != nil {
		return err
	}
	*t = Transition(v.plain)
	// The alias defaults here, as AddTransitionForEach defaults it, so a decoded graph and a built one mean the
	// same state: the engine strips the alias's branch-private names at the fan-in only under the name stored.
	if t.ForEach != "" && t.As == "" {
		t.As = "item"
	}
	if t.Kind == "" {
		switch {
		case v.OnError:
			t.Kind = TransitionError
		case v.WithGoto:
			t.Kind = TransitionGoto
		case v.Switch:
			t.Kind = TransitionSwitch
		}
	}
	return nil
}

// Graph is the definition of a workflow: its tasks, the transitions between them, and the reducers that say how the
// values of parallel branches combine. Create one with [NewGraph]. The methods that build the graph do not return
// errors: [Graph.Validate] finds the mistakes.
//
// Finish building a graph before you share it: it is safe for concurrent use only as long as nobody changes it.
type Graph struct {
	name        string
	entryPoint  string
	tasks       []Task
	transitions []Transition
	reducers    map[string]Reducer
	fanInTasks  map[string]bool
}

// NewGraph creates an empty graph with the given name, which FlowSummary.WorkflowName and error messages show. The name
// has to satisfy [IsValidName], or [Graph.Validate] rejects the graph. It is not what identifies the workflow to the
// engine: that is the URL that you pass to Create or Run, from which the host's LoadGraph finds the graph.
func NewGraph(name string) *Graph {
	return &Graph{
		name: name,
	}
}

// Name returns the name that the graph was created with.
func (g *Graph) Name() string {
	return g.name
}

// EntryPoint returns the name of the task that a flow starts with, or "" for a graph with no tasks.
func (g *Graph) EntryPoint() string {
	return g.entryPoint
}

// Tasks returns the graph's tasks. The slice is the graph's own storage, not a copy: read it, but do not
// modify it or its elements. Change a graph through SetURL and the AddTransition methods instead.
func (g *Graph) Tasks() []Task {
	return g.tasks
}

// Transitions returns the graph's transitions. The slice is the graph's own storage, not a copy: read it,
// but do not modify it or its elements. Change a graph through the AddTransition methods instead.
func (g *Graph) Transitions() []Transition {
	return g.transitions
}

// SetURL sets the URL of the task with the given name, and adds the task to the graph if it is not in it. The name
// identifies the task in the graph. The URL is what the host's ExecuteTask receives to find the code to run. To run the
// same code at several places in a graph, give several names the same URL. Each name then has transitions of its own.
//
// Do not put credentials in the URL. It is stored in the clear with every flow of the graph, and can appear in errors.
// Authenticate the calls to a task server in the host instead.
//
// SetURL is optional: a task that an AddTransition method adds has its own name as its URL.
//
// The first task added to the graph, here or by an AddTransition method, is the entry point unless
// [Graph.SetEntryPoint] names another. SetURL ignores [End]. The name has to satisfy [IsValidName] and the URL
// [IsValidURL], or [Graph.Validate] rejects the graph.
func (g *Graph) SetURL(name, url string) {
	if name == End {
		return
	}
	for i := range g.tasks {
		if g.tasks[i].Name == name {
			g.tasks[i].URL = url
			return
		}
	}
	g.tasks = append(g.tasks, Task{Name: name, URL: url})
	if g.entryPoint == "" {
		g.entryPoint = name
	}
}

// URLOf returns the URL of the task with the given name, or "" if the graph has no such task. For [End] it returns End.
func (g *Graph) URLOf(name string) string {
	if name == End {
		return End
	}
	for _, n := range g.tasks {
		if n.Name == name {
			return n.URL
		}
	}
	return ""
}

// SetEntryPoint sets the task that a flow starts with, in place of the default, which is the first task added to the
// graph. It does not add the task: [Graph.Validate] rejects a name that is not in the graph.
func (g *Graph) SetEntryPoint(name string) {
	g.entryPoint = name
}

// AddTransition adds a transition that is taken whenever the source task succeeds. Use [End] as the target to end the
// flow. Two or more such transitions from one task run their targets in parallel, and the branches must then converge
// at a task marked with [Graph.SetFanIn].
//
// Like every AddTransition method, it adds the tasks that are not in the graph yet, with their own name as their URL.
// If your names are the URLs, you need nothing else:
//
//	g.AddTransition("billing.charge", "billing.receipt")
//
// Call [Graph.SetURL] for a task whose name should differ from its URL, to make the graph easier to read or to use the
// same code at two places:
//
//	g.SetURL("Charge", "billing.charge")
//	g.SetURL("ChargeAgain", "billing.charge") // the same code, with transitions of its own
//
// If you use SetURL for some tasks of a graph, use it for all of them. [Graph.Validate] cannot tell that you forgot
// one: the task is valid, with its name as its URL, and the mistake shows only when the host is asked to run that URL.
func (g *Graph) AddTransition(from, to string) {
	g.autoRegister(from)
	g.autoRegister(to)
	g.transitions = append(g.transitions, Transition{From: from, To: to})
}

// AddTransitionWhen adds a transition that is taken when the source task succeeds and the expression in when is true
// for the flow's state, with the task's changes applied. A field on its own is true unless it is absent, null, false,
// zero, or an empty string, list or object.
//
// Each When transition of a task is evaluated on its own. If two of them hold, both targets run in parallel. So two or
// more When transitions from a task are always a fan-out, even if their conditions exclude each other, and
// [Graph.Validate] requires the branches to converge at a task marked with [Graph.SetFanIn]. For an if/else, use
// [Graph.AddTransitionSwitch], which takes only one transition and needs no fan-in:
//
//	// Wrong: a fan-out, which Validate rejects without a fan-in.
//	g.AddTransitionWhen("Check", "Approve", "score > 0.8")
//	g.AddTransitionWhen("Check", "Reject", "score <= 0.8")
//
//	// Right: exactly one of the two is taken.
//	g.AddTransitionSwitch("Check", "Approve", "score > 0.8")
//	g.AddTransitionSwitch("Check", "Reject", "true") // everything else
//
// If none of a task's transitions is taken, what happens next depends on the graph. If the task has several of them, or
// a forEach one, the flow goes on at the fan-in with no values from branches. If it has only this one, the flow
// completes, but a task inside a branch of a fan-out fails the flow instead, since every branch must reach the fan-in.
//
// An expression that cannot be evaluated, for example because a regular expression that it takes from the state is
// malformed, fails the flow, and the task's onError transition is not taken. A field with a hyphen in its name cannot
// be used in an expression.
func (g *Graph) AddTransitionWhen(from, to string, when string) {
	g.autoRegister(from)
	g.autoRegister(to)
	g.transitions = append(g.transitions, Transition{From: from, To: to, When: when})
}

// AddTransitionSwitch adds one case of a choice between transitions. When the source task succeeds, its switch
// transitions are tried in the order in which they were added, and only the first whose expression in when is true for
// the flow's state is taken. Since only one target runs, no [Graph.SetFanIn] is needed.
//
// If none is true, the flow completes. Inside a branch of a fan-out it fails instead, since every branch must reach the
// fan-in. To avoid either, make the last case a catch-all, with "true" as its expression.
//
// A task that has a switch transition cannot also have ordinary ones, those of [Graph.AddTransition],
// [Graph.AddTransitionWhen] and [Graph.AddTransitionForEach]: [Graph.Validate] rejects the mix. Goto and onError
// transitions are allowed beside it.
//
// The expression follows the rules of [Graph.AddTransitionWhen]: a field on its own is true unless it is absent, null,
// false, zero or empty, and an expression that cannot be evaluated fails the flow.
func (g *Graph) AddTransitionSwitch(from, to string, when string) {
	g.autoRegister(from)
	g.autoRegister(to)
	g.transitions = append(g.transitions, Transition{From: from, To: to, Kind: TransitionSwitch, When: when})
}

// AddTransitionGoto adds a transition that is taken only when the source task calls [Flow.Goto] with the name of the
// target. It is then taken instead of the task's other transitions. A Goto to a target that has no such transition from
// the task fails the flow.
func (g *Graph) AddTransitionGoto(from, to string) {
	g.autoRegister(from)
	g.autoRegister(to)
	g.transitions = append(g.transitions, Transition{From: from, To: to, Kind: TransitionGoto})
}

// AddTransitionForEach adds a transition that runs the target once for each element of a list, in parallel. The
// argument forEach names the state field that holds the list.
//
// Each branch gets the flow's state, with the source task's changes applied, and three more fields:
//
//	<as>        the element ("item" if as is empty)
//	<as>Index   its position in the list, from 0
//	<as>Count   the number of elements in the list
//
// The branches must converge at one task marked with [Graph.SetFanIn], or [Graph.Validate] rejects the graph. There,
// the reducer of each field combines the values that the branches wrote to it (see [Graph.SetReducer]). In a field with
// a reducer, a branch must write only its own value. If it adds its value to the one that it received and writes back
// the result, the fan-in counts the received value once per branch.
//
// The three extra fields belong to the branch. After the fan-in, each holds what it held before the fan-out, or
// nothing, whatever a branch wrote to it. To pass an element on, write it to another field.
//
// If the list is empty, or the field is absent or null, no branch runs, and the flow goes on at the fan-in with the
// state that the source task left. So write the fan-in task to work without any output from branches. A field that
// holds anything but a list fails the flow, and the source task's onError transition is not taken.
//
// Every branch also sees the whole list, since it is part of the flow's state. The engine stores a large list, or a
// large element, once for all branches rather than once for each. If you don't need the list after the fan-in, have a
// branch or the fan-in task delete it with [Flow.Del]. If the source task deletes it, no branch runs.
//
// A task can fan out to at most 1,000,000 branches, over all of its transitions. More than that is an error with status
// 413 after the task has completed. It goes to the task's onError transition if there is one, together with the task's
// changes, and fails the flow otherwise. For a longer list, fan out over chunks of it, and then over the elements of
// each chunk.
//
// Both forEach and as have to satisfy [IsValidFieldName], or Validate rejects the graph.
func (g *Graph) AddTransitionForEach(from, to string, forEach string, as string) {
	g.autoRegister(from)
	g.autoRegister(to)
	if as == "" {
		as = "item"
	}
	g.transitions = append(g.transitions, Transition{From: from, To: to, ForEach: forEach, As: as})
}

// AddTransitionOnError adds a transition that is taken when the source task returns an error, instead of failing the
// flow. It is taken for any error, whatever its status code or text, for a panic, for a task that runs out of its time
// budget, and for a cancellation by Cancel. It is not taken when the flow is terminated, nor when the task succeeds but
// the engine cannot use what it returned or requested, or cannot evaluate its transitions. One such case is an
// exception: a fan-out over too many branches (see [Graph.AddTransitionForEach]).
//
// The target finds the error in the state field "onErr", with its message, status code, trace ID and properties, but no
// stack trace. None of the source task's other transitions is taken. [Graph.Validate] allows one onError transition per
// task, and not to the task itself: to run a task again, call [Flow.Retry] in it.
//
// The error discards what the task wrote during the run that returned it, whether or not there is an onError
// transition. What earlier runs of the same step wrote is kept, that is before a Retry, an Interrupt or a Subgraph
// call. To hand something to the target, put it in the error. If the task has an effect outside the workflow that the
// target must know about, give that effect a task of its own, so that its result is stored before anything after it can
// fail.
func (g *Graph) AddTransitionOnError(from, to string) {
	g.autoRegister(from)
	g.autoRegister(to)
	g.transitions = append(g.transitions, Transition{From: from, To: to, Kind: TransitionError})
}

// AddTransitionChain adds a transition from each task to the next: AddTransitionChain("A", "B", "C") is the same as
// AddTransition("A", "B") and AddTransition("B", "C"). [End] can only come last, or [Graph.Validate] rejects the graph.
// Fewer than two names add nothing.
func (g *Graph) AddTransitionChain(names ...string) {
	for i := 0; i+1 < len(names); i++ {
		g.AddTransition(names[i], names[i+1])
	}
}

// AddTransitionFanOut adds a transition from one task to each of several others, which then run in parallel:
// AddTransitionFanOut("A", "B", "C") is the same as AddTransition("A", "B") and AddTransition("A", "C"). The branches
// must converge at a task marked with [Graph.SetFanIn], which you connect yourself. If they write to the same field,
// set its reducer with [Graph.SetReducer], or only the value of the last one is kept.
//
// To run one task for each element of a list instead, use [Graph.AddTransitionForEach].
func (g *Graph) AddTransitionFanOut(from string, to ...string) {
	for _, dest := range to {
		g.AddTransition(from, dest)
	}
}

// autoRegister registers a new task if one does not exist for the name.
func (g *Graph) autoRegister(name string) {
	if name == End {
		return
	}
	for _, n := range g.tasks {
		if n.Name == name {
			return
		}
	}
	g.SetURL(name, name)
}

// ErrorTransition returns the onError transition of the task with the given name. ok is false if it has none.
func (g *Graph) ErrorTransition(name string) (transition Transition, ok bool) {
	for _, tr := range g.transitions {
		if tr.From == name && tr.Kind == TransitionError {
			return tr, true
		}
	}
	return Transition{}, false
}

// SetFanIn marks the task where the branches of a fan-out converge. It runs once, after every branch has arrived, and
// the fields' reducers combine what the branches wrote (see [Graph.SetReducer]). All branches of a fan-out must
// converge at the same task, and only they or the task that fans out may lead to it: [Graph.Validate] rejects
// the graph otherwise. If a branch fails, the fan-in does not run, and the flow fails once the other branches have
// ended.
func (g *Graph) SetFanIn(name string) {
	if g.fanInTasks == nil {
		g.fanInTasks = make(map[string]bool)
	}
	g.fanInTasks[name] = true
}

// IsFanIn reports whether the task with the given name is marked with [Graph.SetFanIn].
func (g *Graph) IsFanIn(name string) bool {
	return g.fanInTasks[name]
}

// IsFanOutSource reports whether the task with the given name can start parallel branches: it has a forEach transition,
// or at least two ordinary ones, with a condition or without. Switch, goto and onError transitions do not count, since
// only one of them is ever taken.
func (g *Graph) IsFanOutSource(name string) bool {
	return isFanOutSource(name, g.transitions)
}

// isFanOutSource accepts either the whole edge list or a source's outgoing edges.
func isFanOutSource(name string, transitions []Transition) bool {
	var normalCount int
	for _, tr := range transitions {
		if tr.From != name || tr.Kind != "" {
			continue
		}
		if tr.ForEach != "" {
			return true
		}
		normalCount++
		if normalCount >= 2 {
			return true
		}
	}
	return false
}

// SetReducer sets how the values that parallel branches write to a state field combine at their fan-in, and how the
// additional state given to Continue combines with the field. Everywhere else a write replaces the field. Without a
// reducer the field takes the value of the last branch that wrote it, in the order of the fan-out, and is deleted if
// that branch deleted it.
//
// A reducer combines the value that the field held before the fan-out with the last value that each branch wrote to it,
// in the order of the fan-out. A branch that did not write the field, or deleted it, adds nothing. If no branch adds a
// value, the field keeps what it held.
//
// Fan-outs can be nested. The value from before an inner fan-out then counts only if the enclosing branch wrote it.
// Otherwise it would count again at the outer fan-in.
//
// The field has to satisfy [IsValidFieldName], and the reducer must be one of the [Reducer] constants, or
// [Graph.Validate] rejects the graph.
func (g *Graph) SetReducer(field string, reducer Reducer) {
	if g.reducers == nil {
		g.reducers = make(map[string]Reducer)
	}
	g.reducers[field] = reducer
}

// Reducers returns the graph's reducers by state field. The map is the graph's own storage, not a copy: read it, but do
// not modify it. Set a field's reducer with [Graph.SetReducer] instead.
func (g *Graph) Reducers() map[string]Reducer {
	return g.reducers
}

// Validate returns an error that names the first mistake it finds in the graph, or nil. Create, Run and a task's
// Subgraph call validate the graph that the host loads, so call Validate yourself where you build the graph, for
// example in a test.
//
// A valid graph has at least one task and a transition to [End], and every task can be reached from the entry point.
// Every transition connects tasks of the graph, and its kind, condition and forEach fit together as [Transition]
// describes. All branches of a fan-out converge at one task marked with [Graph.SetFanIn] before they reach End, so every
// task of a branch has a transition. No task can be reached both inside and outside a fan-out, or from two different
// ones.
//
// Validate also checks names, URLs, field names, reducers and the syntax of every condition. It does not find
// everything that can go wrong in a flow: a branch passes Validate but fails the flow if none of a task's conditions
// hold, or if a task that has only an error transition succeeds. Nor can it tell whether the host serves the tasks'
// URLs.
func (g *Graph) Validate() error {
	if !IsValidName(g.name) {
		return errors.New("invalid graph name %q: %s", g.name, nameRule)
	}
	if len(g.tasks) == 0 {
		return errors.New("graph '%s' has no tasks", g.name)
	}
	taskSet := make(map[string]bool, len(g.tasks)+1)
	taskSet[End] = true
	for _, t := range g.tasks {
		if !IsValidName(t.Name) {
			return errors.New("invalid task name %q in graph '%s': %s", stripProto(t.Name), g.name, nameRule)
		}
		if taskSet[t.Name] {
			return errors.New("duplicate task '%s' in graph '%s'", stripProto(t.Name), g.name)
		}
		taskSet[t.Name] = true
		if !IsValidURL(t.URL) {
			return errors.New("invalid URL %q for task '%s' in graph '%s': %s", t.URL, stripProto(t.Name), g.name, urlRule)
		}
	}
	if !taskSet[g.entryPoint] {
		return errors.New("entry point '%s' is not a registered task in graph '%s'", stripProto(g.entryPoint), g.name)
	}
	for fanInName := range g.fanInTasks {
		if !taskSet[fanInName] {
			return errors.New("SetFanIn references unknown task '%s' in graph '%s'", stripProto(fanInName), g.name)
		}
		if fanInName == End {
			return errors.New("SetFanIn cannot mark END in graph '%s'", g.name)
		}
	}
	onErrorFrom := make(map[string]bool, len(g.tasks))
	for _, tr := range g.transitions {
		if tr.From == End {
			return errors.New("transition out of END to '%s' in graph '%s'; END is terminal and has no outgoing transitions", stripProto(tr.To), g.name)
		}
		if !taskSet[tr.From] {
			return errors.New("transition from unknown task '%s' to '%s' in graph '%s'", stripProto(tr.From), stripProto(tr.To), g.name)
		}
		if !taskSet[tr.To] {
			return errors.New("transition from '%s' to unknown task '%s' in graph '%s'", stripProto(tr.From), stripProto(tr.To), g.name)
		}
		switch tr.Kind {
		case "", TransitionSwitch, TransitionGoto, TransitionError:
		default:
			return errors.New("transition from '%s' to '%s' in graph '%s' has unknown kind '%s'", stripProto(tr.From), stripProto(tr.To), g.name, tr.Kind)
		}
		if tr.ForEach != "" && tr.Kind != "" {
			return errors.New("%s transition from '%s' to '%s' in graph '%s' cannot have 'forEach'; only an ordinary transition fans out", tr.Kind, stripProto(tr.From), stripProto(tr.To), g.name)
		}
		if tr.As != "" && tr.ForEach == "" {
			return errors.New("transition from '%s' to '%s' in graph '%s' has 'as' without 'forEach'", stripProto(tr.From), stripProto(tr.To), g.name)
		}
		if tr.When != "" && (tr.Kind == TransitionGoto || tr.Kind == TransitionError) {
			return errors.New("%s transition from '%s' to '%s' in graph '%s' cannot have a 'when' expression; it is taken whenever its trigger fires", tr.Kind, stripProto(tr.From), stripProto(tr.To), g.name)
		}
		if tr.Kind == TransitionError {
			if onErrorFrom[tr.From] {
				return errors.New("task '%s' in graph '%s' has more than one error transition; only one is allowed (ErrorTransition takes the first)", stripProto(tr.From), g.name)
			}
			onErrorFrom[tr.From] = true
		}
		if tr.Kind == TransitionSwitch && tr.When == "" {
			return errors.New("switch transition from '%s' to '%s' in graph '%s' requires a 'when' expression (use \"true\" for the default branch)", stripProto(tr.From), stripProto(tr.To), g.name)
		}
		if tr.Kind == TransitionError && tr.From == tr.To {
			return errors.New("transition from '%s' to itself in graph '%s' would loop unboundedly; use flow.Retry in the task body for bounded retries with backoff", stripProto(tr.From), g.name)
		}
		if tr.When != "" {
			if !utf8.ValidString(tr.When) || strings.ContainsRune(tr.When, 0) {
				return errors.New("transition from '%s' to '%s' in graph '%s' has a 'when' expression that is not valid UTF-8 or holds a NUL", stripProto(tr.From), stripProto(tr.To), g.name)
			}
			err := boolexp.Validate(tr.When)
			if err != nil {
				return errors.New("transition from '%s' to '%s' in graph '%s' has invalid 'when' expression: %v", stripProto(tr.From), stripProto(tr.To), g.name, err)
			}
		}
		if tr.ForEach != "" && !IsValidFieldName(tr.ForEach) {
			return errors.New("transition from '%s' to '%s' in graph '%s' has invalid 'forEach' field name '%s'; %s", stripProto(tr.From), stripProto(tr.To), g.name, tr.ForEach, fieldNameRule)
		}
		if tr.As != "" && !IsValidFieldName(tr.As) {
			return errors.New("transition from '%s' to '%s' in graph '%s' has invalid 'as' field name '%s'; %s", stripProto(tr.From), stripProto(tr.To), g.name, tr.As, fieldNameRule)
		}
	}
	for _, field := range slices.Sorted(maps.Keys(g.reducers)) {
		if !IsValidFieldName(field) {
			return errors.New("reducer in graph '%s' is set on invalid field name '%s'; %s", g.name, field, fieldNameRule)
		}
		if r := g.reducers[field]; !r.isKnown() {
			return errors.New("reducer '%s' on field '%s' in graph '%s' is not a known reducer", string(r), field, g.name)
		}
	}

	outgoing := make(map[string][]Transition, len(g.tasks))
	hasSwitchFrom := make(map[string]bool, len(g.tasks))
	for _, tr := range g.transitions {
		outgoing[tr.From] = append(outgoing[tr.From], tr)
		if tr.Kind == TransitionSwitch {
			hasSwitchFrom[tr.From] = true
		}
	}
	for _, tr := range g.transitions {
		if !hasSwitchFrom[tr.From] || tr.Kind != "" {
			continue
		}
		return errors.New("task '%s' in graph '%s' mixes a switch transition with a non-switch success-path transition to '%s'; convert all outgoing success-path transitions to switch (use when=\"true\" for the default), or use a goto transition for explicit overrides", stripProto(tr.From), g.name, stripProto(tr.To))
	}

	reachable := make(map[string]bool)
	queue := []string{g.entryPoint}
	reachable[g.entryPoint] = true
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		for _, tr := range outgoing[current] {
			if tr.To != End && !reachable[tr.To] {
				reachable[tr.To] = true
				queue = append(queue, tr.To)
			}
		}
	}
	for _, t := range g.tasks {
		if !reachable[t.Name] {
			return errors.New("task '%s' is not reachable from entry point '%s' in graph '%s'", stripProto(t.Name), stripProto(g.entryPoint), g.name)
		}
	}

	hasEnd := false
	for _, tr := range g.transitions {
		if tr.To == End {
			hasEnd = true
			break
		}
	}
	if !hasEnd {
		return errors.New("graph '%s' has no transition to END", g.name)
	}

	return g.validateLineage(outgoing)
}

// validateLineage checks fan-out/fan-in convergence: every fan-out's branches must converge on the same
// fan-in, every branch must pop its frame before END, and no task may be reached with two different lineage
// stacks. It builds a local fan-out->fan-in map to run these checks and stores nothing on the graph; the
// engine derives the same map at dispatch (internal/faninmap) for routing.
func (g *Graph) validateLineage(outgoing map[string][]Transition) error {
	fanOutToFanIn := make(map[string]string)

	// Use IsFanOutSource's predicate on each adjacency list so classification visits each edge once.
	// Validation and execution must agree about which sources open cohorts.
	//
	// It is a SET, not a task->bool table: the "every fan-out source needs a fan-in" check below iterates
	// its KEYS, so storing an explicit false would enrol every task in the graph as a fan-out source.
	fanOutSources := make(map[string]bool, len(g.tasks))
	for _, t := range g.tasks {
		if isFanOutSource(t.Name, outgoing[t.Name]) {
			fanOutSources[t.Name] = true
		}
	}

	stacks := make(map[string][]string, len(g.tasks))
	queue := []string{g.entryPoint}
	stacks[g.entryPoint] = nil

	stackEqual := func(a, b []string) bool {
		if len(a) != len(b) {
			return false
		}
		for i := range a {
			if a[i] != b[i] {
				return false
			}
		}
		return true
	}
	stackCopy := func(s []string) []string {
		if len(s) == 0 {
			return nil
		}
		c := make([]string, len(s))
		copy(c, s)
		return c
	}

	for len(queue) > 0 {
		from := queue[0]
		queue = queue[1:]
		fromStack := stacks[from]
		fromIsFanOut := fanOutSources[from]

		for _, tr := range outgoing[from] {
			var nextStack []string
			switch {
			// The fan-in arm MUST precede the goto/error/switch arm. The engine treats any transition
			// whose target is a fan-in task as a cohort arrival - it does not care which kind of edge
			// carried it - so a goto/error/switch edge into a fan-in from a task with no fan-out
			// frame is exactly the "arrive at a cohort that does not exist" shape, and at runtime it bumps
			// cohort_arrivals on step_id=0 and hot-loops the flow. Testing goto/error/switch first would
			// skip the frame-pop check for precisely the edges that can reach a fan-in from outside a
			// cohort. internal/faninmap's traversal must order its arms the same way.
			case g.fanInTasks[tr.To]:
				var fanOutSource string
				if fromIsFanOut {
					nextStack = fromStack
					fanOutSource = from
				} else {
					if len(fromStack) == 0 {
						return errors.New(
							"transition from '%s' to fan-in task '%s' in graph '%s' has no fan-out frame to pop",
							stripProto(from), stripProto(tr.To), g.name,
						)
					}
					nextStack = stackCopy(fromStack[:len(fromStack)-1])
					fanOutSource = fromStack[len(fromStack)-1]
				}
				// All branches of one fan-out must converge on the SAME fan-in. The cohort shares a spawn
				// step, and the cohort-resolution path picks the fan-in from whichever sibling completes
				// last - so divergent fan-in targets make the convergence task nondeterministic. A prior
				// mapping to a different fan-in is that divergence.
				if prior, ok := fanOutToFanIn[fanOutSource]; ok && prior != tr.To {
					return errors.New(
						"fan-out source '%s' in graph '%s' has branches converging on different fan-in tasks ('%s' and '%s'); all siblings of a fan-out must converge on the same fan-in",
						stripProto(fanOutSource), g.name, stripProto(prior), stripProto(tr.To),
					)
				}
				fanOutToFanIn[fanOutSource] = tr.To
			// A goto/error/switch edge is a runtime override the task body chooses, not a structural
			// branch of the fan-out, so it pushes no frame: the cohort it would push is one the engine
			// never spawns. Without this arm a fan-out source can route nowhere but its own branches -
			// its `goto END` inherits the source's own frame and trips the END check below - which
			// rejects "fan out over the array, or end the flow when the task decides there is nothing
			// to do". The arm must stay BELOW the fan-in arm; see that comment for why.
			case tr.Kind != "":
				nextStack = fromStack
			case fromIsFanOut:
				nextStack = append(stackCopy(fromStack), from)
			default:
				nextStack = fromStack
			}

			if tr.To == End {
				if len(nextStack) != 0 {
					return errors.New(
						"transition from '%s' to END in graph '%s' has unpopped fan-out frames %v; every branch must pass through a fan-in task before reaching END",
						stripProto(from), g.name, stripProtoAll(nextStack),
					)
				}
				continue
			}

			if prior, seen := stacks[tr.To]; seen {
				if !stackEqual(prior, nextStack) {
					return errors.New(
						"task '%s' in graph '%s' is reachable with two different lineage stacks (%v and %v); register a separate alias task via SetURL to disambiguate",
						stripProto(tr.To), g.name, stripProtoAll(prior), stripProtoAll(nextStack),
					)
				}
				continue
			}
			stacks[tr.To] = nextStack
			queue = append(queue, tr.To)
		}
	}

	for source := range fanOutSources {
		if _, ok := fanOutToFanIn[source]; !ok {
			return errors.New(
				"fan-out source '%s' in graph '%s' has no fan-in task downstream; mark the convergence task with SetFanIn",
				stripProto(source), g.name,
			)
		}
	}

	// A task of a branch without transitions fails every flow that reaches it. Outside a fan-out, it ends the flow. Do not
	// ask for a transition other than an error transition: a task that always fails goes on by that one.
	for _, t := range g.tasks {
		if stack := stacks[t.Name]; len(stack) > 0 && len(outgoing[t.Name]) == 0 {
			return errors.New(
				"task '%s' in graph '%s' is in a branch of fan-out source '%s' and has no transitions; every branch must reach a fan-in task",
				stripProto(t.Name), g.name, stripProto(stack[len(stack)-1]),
			)
		}
	}

	return nil
}

// stripProto removes the scheme prefix from a URL-like string, for cleaner error messages and diagram
// labels. A string with nothing after the scheme ("x://") is returned whole rather than as the empty
// string it strips down to - both sinks are human-facing, and a blank label or a message naming no task
// is worse than a slightly ugly one.
func stripProto(s string) string {
	var x string
	if _, x, _ = strings.Cut(s, "://"); x == "" {
		x = s
	}
	return x
}

// stripProtoAll is stripProto of every name in names, as a new slice.
func stripProtoAll(names []string) []string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = stripProto(n)
	}
	return out
}

// graphJSON is the graph's wire form, shared by MarshalJSON and UnmarshalJSON.
type graphJSON struct {
	Name        string             `json:"name,omitzero"`
	EntryPoint  string             `json:"entryPoint"`
	Tasks       []taskJSON         `json:"tasks"`
	Transitions []Transition       `json:"transitions"`
	Reducers    map[string]Reducer `json:"reducers,omitzero"`
}

// taskJSON is one task's wire form.
type taskJSON struct {
	Name  string `json:"name"`
	URL   string `json:"url,omitzero"`
	FanIn bool   `json:"fanIn,omitzero"`
}

// MarshalJSON encodes the graph as JSON. It does not validate the graph.
func (g *Graph) MarshalJSON() ([]byte, error) {
	return jsonv1.Marshal(g)
}

// MarshalJSONTo writes the graph as JSON, in the form of [Graph.MarshalJSON].
func (g *Graph) MarshalJSONTo(enc *jsontext.Encoder) error {
	tasks := make([]taskJSON, len(g.tasks))
	for i, t := range g.tasks {
		tasks[i] = taskJSON{Name: t.Name, URL: t.URL, FanIn: g.fanInTasks[t.Name]}
	}
	jg := graphJSON{
		Name:        g.name,
		EntryPoint:  g.entryPoint,
		Tasks:       tasks,
		Transitions: g.transitions,
		Reducers:    g.reducers,
	}
	if jg.Tasks == nil {
		jg.Tasks = []taskJSON{}
	}
	if jg.Transitions == nil {
		jg.Transitions = []Transition{}
	}
	return json.MarshalEncode(enc, jg, wireOptions)
}

// UnmarshalJSON decodes the graph from JSON and replaces everything that the graph held. A task without a URL gets its
// name as its URL. The entry point must be given: the first task is not the default here. UnmarshalJSON does not
// validate the graph, so call [Graph.Validate] after decoding one from outside. Use the graph only if UnmarshalJSON
// succeeds.
func (g *Graph) UnmarshalJSON(data []byte) error {
	return json.Unmarshal(data, g)
}

// UnmarshalJSONFrom reads the graph from JSON as [Graph.UnmarshalJSON] does.
func (g *Graph) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	var jg graphJSON
	err := decodeStrict(dec, &jg)
	if err != nil {
		return err
	}
	g.name = jg.Name
	g.entryPoint = jg.EntryPoint
	g.tasks = make([]Task, len(jg.Tasks))
	g.fanInTasks = nil
	for i, jt := range jg.Tasks {
		g.tasks[i].Name = jt.Name
		g.tasks[i].URL = jt.URL
		if g.tasks[i].URL == "" {
			g.tasks[i].URL = jt.Name
		}
		if jt.FanIn {
			if g.fanInTasks == nil {
				g.fanInTasks = make(map[string]bool)
			}
			g.fanInTasks[jt.Name] = true
		}
	}
	g.transitions = jg.Transitions
	g.reducers = jg.Reducers
	return nil
}
