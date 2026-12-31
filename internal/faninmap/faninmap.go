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

// Package faninmap tells, for each fan-out of a workflow graph, which fan-in task its branches converge on.
//
//	fanIn := faninmap.New(graph)
//	target := fanIn.For(sourceTask) // "" if sourceTask is not a fan-out source
//
// The engine needs the map where a fan-out source reaches its fan-in with no branches in between: a forEach over an
// empty list, or a source that routes straight to its own fan-in.
//
// The map depends only on the structure of the graph, so build it once per parsed graph and keep it beside the graph.
package faninmap

import "github.com/microbus-io/dwarf/workflow"

// Map holds the fan-in task of each fan-out source of one graph. It is read-only once built, and safe for concurrent
// use.
type Map struct {
	m map[string]string
}

// New builds the fan-in map of a graph, which it does not keep or modify. The graph must have passed
// workflow.Graph.Validate: New does not check it, and for a graph that Validate rejects the map may be incomplete or
// name any one of several fan-ins.
func New(g *workflow.Graph) *Map {
	fanOutToFanIn := make(map[string]string)
	outgoing := make(map[string][]workflow.Transition)
	normalCount := make(map[string]int)
	fanOut := make(map[string]bool)
	for _, tr := range g.Transitions() {
		outgoing[tr.From] = append(outgoing[tr.From], tr)
		// Match Graph.IsFanOutSource: only ordinary edges open cohorts; conditions do not make them exclusive.
		if tr.Kind == "" {
			normalCount[tr.From]++
			if tr.ForEach != "" || normalCount[tr.From] >= 2 {
				fanOut[tr.From] = true
			}
		}
	}
	entry := g.EntryPoint()

	// stacks records, per reached task, the fan-out frames still open on the path to it.
	stacks := map[string][]string{entry: nil}
	queue := []string{entry}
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
		fromIsFanOut := fanOut[from]

		for _, tr := range outgoing[from] {
			var nextStack []string
			switch {
			// The fan-in arm precedes the override arm, as in Validate: an edge of any kind into a fan-in is a
			// cohort arrival, so a goto/error edge that is a branch's only route to the fan-in must still map it.
			case g.IsFanIn(tr.To):
				var source string
				if fromIsFanOut {
					// A fan-out feeding a fan-in directly converges on itself.
					nextStack = fromStack
					source = from
				} else if len(fromStack) > 0 {
					nextStack = stackCopy(fromStack[:len(fromStack)-1])
					source = fromStack[len(fromStack)-1]
				}
				if source != "" {
					fanOutToFanIn[source] = tr.To
				}
			case tr.Kind != "":
				// Control-flow edges neither push nor pop a fan-out frame.
				nextStack = fromStack
			case fromIsFanOut:
				nextStack = append(stackCopy(fromStack), from)
			default:
				nextStack = fromStack
			}

			if tr.To == workflow.End {
				continue
			}
			// On a validated graph every path to a task carries the same lineage, so the first visit wins.
			if _, seen := stacks[tr.To]; seen {
				continue
			}
			stacks[tr.To] = nextStack
			queue = append(queue, tr.To)
		}
	}
	return &Map{m: fanOutToFanIn}
}

// For returns the fan-in task that the branches of the fan-out at source converge on. It returns "" if source is not a
// fan-out source, or not a task of the graph.
func (fim *Map) For(source string) string {
	return fim.m[source]
}
