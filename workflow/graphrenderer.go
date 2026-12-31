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
	"fmt"
	"net/url"
	"strings"
)

const (
	defaultPrimaryFill   = "#32a7c1"
	defaultPrimaryText   = "#f4f2ef"
	defaultSecondaryFill = "#e5f4f3"
	defaultSecondaryText = "#434343"
)

// GraphRenderer draws a [Graph] as a Mermaid flowchart. Create one with [NewGraphRenderer], adjust it with its With
// methods, which return the same renderer so that you can chain them, and call [GraphRenderer.Render].
//
// Colors are CSS colors, such as "#32a7c1" or "var(--primary)". If a text color is empty, the diagram does not set one,
// and the text takes the color of Mermaid's theme. Colors are written into the diagram as they are, so do not take them
// from an untrusted source.
type GraphRenderer struct {
	g             *Graph
	primaryFill   string
	primaryText   string
	secondaryFill string
	secondaryText string
	direction     string
	linkParam     string
}

// NewGraphRenderer creates a renderer for a graph, with default colors and the diagram running from left to right.
func NewGraphRenderer(g *Graph) *GraphRenderer {
	return &GraphRenderer{
		g:             g,
		primaryFill:   defaultPrimaryFill,
		primaryText:   defaultPrimaryText,
		secondaryFill: defaultSecondaryFill,
		secondaryText: defaultSecondaryText,
		direction:     "LR",
	}
}

// WithPrimaryColors sets the fill and text colors of the tasks. The fill is also the color of the lines.
func (r *GraphRenderer) WithPrimaryColors(fill, text string) *GraphRenderer {
	r.primaryFill = fill
	r.primaryText = text
	return r
}

// WithSecondaryColors sets the fill and text colors of everything that is not a task: the start and the end, the
// choices and the points where branches converge.
func (r *GraphRenderer) WithSecondaryColors(fill, text string) *GraphRenderer {
	r.secondaryFill = fill
	r.secondaryText = text
	return r
}

// WithTopDown draws the diagram from top to bottom.
func (r *GraphRenderer) WithTopDown() *GraphRenderer {
	r.direction = "TD"
	return r
}

// WithLeftRight draws the diagram from left to right, which is the default.
func (r *GraphRenderer) WithLeftRight() *GraphRenderer {
	r.direction = "LR"
	return r
}

// WithLinks makes every task in the diagram a link to "?<paramName>=<task name>", with the task name escaped for a URL.
// The page that shows the diagram can read that query parameter to show the details of the task.
//
// paramName is at most 32 characters: an ASCII letter or underscore, then ASCII letters, digits, underscores or
// hyphens. With an empty or any other name the diagram has no links, which is the default.
func (r *GraphRenderer) WithLinks(paramName string) *GraphRenderer {
	r.linkParam = linkParamOrNone(paramName)
	return r
}

// Render returns the graph as the text of a Mermaid flowchart. It also draws a graph that [Graph.Validate] rejects, so
// that you can look at it to find the mistake. For a nil graph it returns "".
func (r *GraphRenderer) Render() string {
	if r.g == nil {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "graph %s\n", r.direction)
	flowClassDefLine(&b, "task", r.primaryFill, r.primaryText, r.primaryFill, "")
	flowClassDefLine(&b, "term", r.secondaryFill, r.secondaryText, r.primaryFill, "")
	linkStyleLine(&b, r.primaryFill)
	b.WriteString("\n")

	heads, endEdges := r.renderBody(&b)

	if len(heads) > 0 {
		for _, h := range heads {
			fmt.Fprintf(&b, "    _start(( )):::term --> %s\n", h)
		}
	} else {
		b.WriteString("    _start(( )):::term\n")
	}
	for _, ee := range endEdges {
		if ee.label != "" {
			fmt.Fprintf(&b, "    %s -->|\"%s\"| _end(( )):::term\n", ee.from, escapeMermaid(ee.label))
		} else {
			fmt.Fprintf(&b, "    %s --> _end(( )):::term\n", ee.from)
		}
	}

	return b.String()
}

type endEdge struct {
	from  string
	label string
}

func (r *GraphRenderer) renderBody(b *strings.Builder) (heads []string, endEdges []endEdge) {
	const indent = "    "
	g := r.g
	// The graph carries no URL of its own; use the entry node's URL host as the "own host"
	// for stripping the local host:port from node labels (cosmetic). Bare keys (no "://") yield "".
	ownHost := hostOf(g.URLOf(g.entryPoint))
	ids := make(map[string]string, len(g.tasks))
	labels := make(map[string]string, len(g.tasks))
	for i, t := range g.tasks {
		ids[t.Name] = fmt.Sprintf("t%d", i)
		labels[t.Name] = stripHostPort(t.Name, ownHost)
	}

	entries := make(map[string][]string, len(g.tasks))
	exits := make(map[string][]string, len(g.tasks))
	for _, t := range g.tasks {
		if g.fanInTasks[t.Name] {
			entries[t.Name] = []string{ids[t.Name] + "_reduce"}
		} else {
			entries[t.Name] = []string{ids[t.Name]}
		}
		exits[t.Name] = []string{ids[t.Name]}
	}

	type diamondArm struct {
		to    string
		label string
	}
	switchArms := map[string][]diamondArm{}
	whenArms := map[string][]diamondArm{}
	for _, tr := range g.transitions {
		switch {
		case tr.Kind == TransitionSwitch:
			label := tr.When
			if label == "true" {
				label = "default"
			}
			switchArms[tr.From] = append(switchArms[tr.From], diamondArm{to: tr.To, label: label})
		case tr.Kind == "" && tr.When != "" && tr.ForEach == "":
			whenArms[tr.From] = append(whenArms[tr.From], diamondArm{to: tr.To, label: tr.When})
		}
	}

	emitNodeBody := func(name string) {
		fmt.Fprintf(b, "%s%s[\"%s\"]:::task\n", indent, ids[name], escapeMermaid(labels[name]))
		if r.linkParam != "" {
			fmt.Fprintf(b, "%sclick %s \"?%s=%s\"\n", indent, ids[name], r.linkParam, url.QueryEscape(name))
		}
	}
	emitOneNode := func(name string) {
		emitNodeBody(name)
		if g.fanInTasks[name] {
			fmt.Fprintf(b, "%s%s_reduce((%q)):::term\n", indent, ids[name], "reduce")
			fmt.Fprintf(b, "%s%s_reduce --> %s\n", indent, ids[name], ids[name])
		}
		if len(switchArms[name]) > 0 {
			fmt.Fprintf(b, "%s%s_switch{%q}:::term\n", indent, ids[name], "switch")
		}
		if len(whenArms[name]) > 0 {
			fmt.Fprintf(b, "%s%s_when{%q}:::term\n", indent, ids[name], "when")
		}
	}

	for _, t := range g.tasks {
		emitOneNode(t.Name)
	}

	type edge struct {
		from string
		to   string
	}
	edgeOrder := []edge{}
	edgeLabels := map[edge][]string{}
	for _, tr := range g.transitions {
		if tr.Kind == TransitionSwitch || (tr.Kind == "" && tr.When != "" && tr.ForEach == "") {
			continue // drawn through the source's switch or when diamond
		}
		e := edge{tr.From, tr.To}
		if _, ok := edgeLabels[e]; !ok {
			edgeOrder = append(edgeOrder, e)
			edgeLabels[e] = nil
		}
		var label string
		switch {
		case tr.Kind == TransitionGoto:
			label = "goto"
		case tr.Kind == TransitionError:
			label = "onError"
		case tr.ForEach != "" && tr.When != "":
			label = "for each when " + tr.When
		case tr.ForEach != "":
			label = "for each"
		}
		if label != "" {
			edgeLabels[e] = append(edgeLabels[e], label)
		}
	}

	for _, e := range edgeOrder {
		label := strings.Join(edgeLabels[e], " | ")
		srcExits := exits[e.from]
		if e.to == End {
			for _, src := range srcExits {
				endEdges = append(endEdges, endEdge{from: src, label: label})
			}
			continue
		}
		dstEntries := entries[e.to]
		for _, src := range srcExits {
			for _, dst := range dstEntries {
				if label != "" {
					fmt.Fprintf(b, "%s%s -->|\"%s\"| %s\n", indent, src, escapeMermaid(label), dst)
				} else {
					fmt.Fprintf(b, "%s%s --> %s\n", indent, src, dst)
				}
			}
		}
	}

	emitDiamond := func(from string, suffix string, arms []diamondArm) {
		if len(arms) == 0 {
			return
		}
		diamondID := ids[from] + suffix
		for _, src := range exits[from] {
			fmt.Fprintf(b, "%s%s --> %s\n", indent, src, diamondID)
		}
		for _, arm := range arms {
			if arm.to == End {
				endEdges = append(endEdges, endEdge{from: diamondID, label: arm.label})
				continue
			}
			for _, dst := range entries[arm.to] {
				fmt.Fprintf(b, "%s%s -->|\"%s\"| %s\n", indent, diamondID, escapeMermaid(arm.label), dst)
			}
		}
	}
	for _, t := range g.tasks {
		emitDiamond(t.Name, "_switch", switchArms[t.Name])
		emitDiamond(t.Name, "_when", whenArms[t.Name])
	}

	if _, ok := ids[g.entryPoint]; ok {
		heads = entries[g.entryPoint]
	}
	return heads, endEdges
}

func hostOf(s string) string {
	_, after, ok := strings.Cut(s, "://")
	if !ok {
		return ""
	}
	if before, _, ok := strings.Cut(after, "/"); ok {
		return before
	}
	return after
}

func stripHostPort(s, ownHost string) string {
	_, after, ok := strings.Cut(s, "://")
	if !ok {
		return s
	}
	host, path := after, ""
	if before, after0, ok := strings.Cut(after, "/"); ok {
		host = before
		path = after0
	}
	if (ownHost == "" || host == ownHost) && path != "" {
		return path
	}
	return after
}
