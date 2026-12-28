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
	"encoding/json/jsontext"
	"net/http"
	"strings"

	"github.com/microbus-io/boolexp"
	"github.com/microbus-io/dwarf/internal/graphcache"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
)

// maxFanOutWidth is how many branches one fan-out may spawn. A forEach over more elements fails its step with a
// fanOutTooWideError instead.
const maxFanOutWidth = 1_000_000

// fanOutTooWideError is a step whose fan-out holds more branches than the engine's width limit. It is the engine's
// refusal, not the task's bug: the task completed, so its onError handler receives the error in the step's
// completion write (complete).
type fanOutTooWideError struct{ err error }

func (f *fanOutTooWideError) Error() string { return f.err.Error() }
func (f *fanOutTooWideError) Unwrap() error { return f.err }

// setMaxFanOutWidth lowers the fan-out width limit for a test, before Startup.
func (e *Engine) setMaxFanOutWidth(n int) error {
	if e.configFrozen() {
		return errSetAfterStartup("the fan-out width limit")
	}
	if n < 1 {
		return errors.New("the fan-out width limit must be at least 1, not %d", n, http.StatusBadRequest)
	}
	e.maxFanOutWidth = n
	return nil
}

// nextStep describes a step to be created during transition evaluation.
type nextStep struct {
	taskName    string
	item        jsontext.Value // the forEach element as stored, so a branch is handed its exact bytes
	itemKey     string
	forEachKey  string
	cohortIndex int
	cohortCount int
}

// evaluateTransitions determines the next task(s) to execute based on the graph transitions. Returns multiple
// candidates for fan-out. The task's Goto is read from flow; `when`, `switch` and `forEach` read state, which is
// what the successors will be handed - the engine's own fold of the step's input and changes, never the task's
// returned view. A fan-out past maxWidth branches is a fanOutTooWideError.
func evaluateTransitions(graph *workflow.Graph, conditions graphcache.Conditions, currentTask string, flow *workflow.RawFlow, state workflow.State, maxWidth int) ([]nextStep, error) {
	edges, width, err := takenEdges(graph, conditions, currentTask, flow, state)
	if err != nil {
		return nil, err
	}
	if width > maxWidth {
		return nil, fanOutTooWide(currentTask, width, maxWidth)
	}
	var candidates []nextStep
	for _, edge := range edges {
		tr := edge.tr
		if tr.ForEach == "" {
			candidates = append(candidates, nextStep{taskName: tr.To})
			continue
		}
		// A forEach has to see the elements to spawn one branch each, but not their values: each element is split
		// out as the JSON it is stored as and handed to its branch as those bytes. Decoded into Go values it would
		// come back through float64, rounding an integer past 2^53 - a pair of ids would reach their branches as one.
		var items []jsontext.Value
		if _, err := state.Get(tr.ForEach, &items); err != nil {
			return nil, errors.New("forEach field '%s' is not an array", tr.ForEach)
		}
		for idx, item := range items {
			candidates = append(candidates, nextStep{
				taskName:    tr.To,
				item:        item,
				itemKey:     tr.As,
				forEachKey:  tr.ForEach,
				cohortIndex: idx,
				cohortCount: len(items),
			})
		}
	}
	return candidates, nil
}

// fanOutTooWide is the refusal of a fan-out of width branches past the limit.
func fanOutTooWide(currentTask string, width, maxWidth int) error {
	return errors.Trace(&fanOutTooWideError{errors.New(
		"task '%s' fans out to %d branches, past the limit of %d branches a fan-out; fan out over chunks of the array instead, each fanning out over its chunk",
		stripProto(currentTask), width, maxWidth)}, http.StatusRequestEntityTooLarge)
}

// takenEdge is an edge the step takes, with the elements of its forEach's array (0 for an ordinary edge).
type takenEdge struct {
	tr       workflow.Transition
	elements int
}

// takenEdges selects the edges the step takes and counts the branches they spawn, without building one: a forEach's
// elements are counted by a scan of the stored array (arrayLen), never a split, since an array within the payload
// limit can hold tens of millions of them. The count covers every edge, so the width limit holds whatever order the
// graph declares them in.
func takenEdges(graph *workflow.Graph, conditions graphcache.Conditions, currentTask string, flow *workflow.RawFlow, state workflow.State) (edges []takenEdge, width int, err error) {
	if gotoTarget := flow.GotoRequested(); gotoTarget != "" {
		for _, tr := range graph.Transitions() {
			if tr.From != currentTask || tr.Kind != workflow.TransitionGoto {
				continue
			}
			if tr.To == gotoTarget {
				return []takenEdge{{tr: tr}}, 1, nil
			}
		}
		return nil, 0, errors.New("task '%s' requested goto to '%s' but no goto transition exists from this task", stripProto(currentTask), stripProto(gotoTarget))
	}

	// Switch/When transitions share one boolexp.Normalize of the flow state instead of one per edge,
	// computed lazily so a graph with no conditional edges never pays for it.
	var normalized map[string]any
	var normalizeErr error
	haveNormalized := false
	normalize := func() (map[string]any, error) {
		if !haveNormalized {
			normalized, normalizeErr = boolexp.Normalize(state)
			haveNormalized = true
		}
		return normalized, errors.Trace(normalizeErr)
	}

	// A task with switch edges takes the first that matches, in declaration order, or none.
	hasSwitch := false
	for _, sw := range graph.Transitions() {
		if sw.From != currentTask || sw.Kind != workflow.TransitionSwitch {
			continue
		}
		hasSwitch = true
		symbols, err := normalize()
		if err != nil {
			return nil, 0, errors.Trace(err)
		}
		match, err := conditions.Eval(sw.When, symbols)
		if err != nil {
			return nil, 0, errors.Trace(err)
		}
		if match {
			return []takenEdge{{tr: sw}}, 1, nil
		}
	}
	if hasSwitch {
		return nil, 0, nil
	}

	for _, tr := range graph.Transitions() {
		if tr.From != currentTask || tr.Kind != "" {
			continue // a switch from this task returned above; goto and error transitions are not evaluated here
		}
		taken := false
		if tr.When == "" {
			taken = true
		} else {
			symbols, err := normalize()
			if err != nil {
				return nil, 0, errors.Trace(err)
			}
			match, err := conditions.Eval(tr.When, symbols)
			if err != nil {
				return nil, 0, errors.Trace(err)
			}
			taken = match
		}
		if !taken {
			continue
		}
		if tr.ForEach == "" {
			edges = append(edges, takenEdge{tr: tr})
			if tr.To != workflow.End {
				width++
			}
			continue
		}
		// An absent or cleared source yields no elements (like an empty array), which routes straight to the fan-in;
		// any non-array is an error.
		n, ok := arrayLen(state.GetJSON(tr.ForEach))
		if !ok {
			return nil, 0, errors.New("forEach field '%s' is not an array", tr.ForEach)
		}
		if n > 0 {
			edges = append(edges, takenEdge{tr: tr, elements: n})
			width += n
		}
	}
	return edges, width, nil
}

// stripProto removes the scheme prefix from a URL-like string for cleaner error messages.
func stripProto(s string) string {
	var x string
	if _, x, _ = strings.Cut(s, "://"); x == "" {
		x = s
	}
	return x
}
