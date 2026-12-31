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
	"time"
)

// The flow renderer's palette extends the graph renderer's (defaultPrimaryFill and friends) with the two
// status pairs only an execution has.
const (
	defaultErrorFill     = "#f15922"
	defaultErrorText     = "#f4f2ef"
	defaultAttentionFill = "#ed2e92"
	defaultAttentionText = "#f4f2ef"
)

// FlowRenderer draws the history of a flow as a Mermaid flowchart: its steps, colored by status, with how long each
// took and the subgraphs that they called. Create one with [NewFlowRenderer], adjust it with its With methods, which
// return the same renderer so that you can chain them, and call [FlowRenderer.Render].
//
// Colors are CSS colors, such as "#32a7c1". On a page with a light and a dark theme, use custom properties such as
// "var(--primary)", and the diagram follows the theme without being rendered again. If the text color is empty, the
// diagram does not set one, and the text takes the color of Mermaid's theme. Colors are written into the diagram as they
// are, so do not take them from an untrusted source.
type FlowRenderer struct {
	steps         []FlowStep
	primaryFill   string
	primaryText   string
	secondaryFill string
	secondaryText string
	errorFill     string
	errorText     string
	attentionFill string
	attentionText string
	direction     string
	linkParam     string
}

// NewFlowRenderer creates a renderer for the steps that Engine.History returns, with default colors and the diagram
// running from top to bottom. A step without a StepKey is left out.
func NewFlowRenderer(steps []FlowStep) *FlowRenderer {
	return &FlowRenderer{
		steps:         steps,
		primaryFill:   defaultPrimaryFill,
		primaryText:   defaultPrimaryText,
		secondaryFill: defaultSecondaryFill,
		secondaryText: defaultSecondaryText,
		errorFill:     defaultErrorFill,
		errorText:     defaultErrorText,
		attentionFill: defaultAttentionFill,
		attentionText: defaultAttentionText,
		direction:     "TD",
	}
}

func hasInflightStep(steps []FlowStep) bool {
	for _, s := range steps {
		switch s.Status {
		case StatusPending, StatusRunning, StatusInterrupted, "":
			return true
		}
		if s.Subgraph && hasInflightStep(s.SubHistory) {
			return true
		}
	}
	return false
}

// WithPrimaryColors sets the fill and text colors of completed and running steps. A running step also has a dashed
// border. The fill is also the color of the lines.
func (r *FlowRenderer) WithPrimaryColors(fill, text string) *FlowRenderer {
	r.primaryFill = fill
	r.primaryText = text
	return r
}

// WithSecondaryColors sets the fill and text colors of pending steps, and of the start and the end.
func (r *FlowRenderer) WithSecondaryColors(fill, text string) *FlowRenderer {
	r.secondaryFill = fill
	r.secondaryText = text
	return r
}

// WithErrorColors sets the fill and text colors of failed, terminated and cancelled steps.
func (r *FlowRenderer) WithErrorColors(fill, text string) *FlowRenderer {
	r.errorFill = fill
	r.errorText = text
	return r
}

// WithAttentionColors sets the fill and text colors of interrupted steps, which wait for input from outside.
func (r *FlowRenderer) WithAttentionColors(fill, text string) *FlowRenderer {
	r.attentionFill = fill
	r.attentionText = text
	return r
}

// WithTopDown draws the diagram from top to bottom, which is the default.
func (r *FlowRenderer) WithTopDown() *FlowRenderer {
	r.direction = "TD"
	return r
}

// WithLeftRight draws the diagram from left to right.
func (r *FlowRenderer) WithLeftRight() *FlowRenderer {
	r.direction = "LR"
	return r
}

// WithLinks makes every step in the diagram a link to "?<paramName>=<step key>", with the step key escaped for a URL.
// The page that shows the diagram can read that query parameter to show the details of the step.
//
// paramName is at most 32 characters: an ASCII letter or underscore, then ASCII letters, digits, underscores or
// hyphens. With an empty or any other name the diagram has no links, which is the default.
func (r *FlowRenderer) WithLinks(paramName string) *FlowRenderer {
	r.linkParam = linkParamOrNone(paramName)
	return r
}

// Render returns the history as the text of a Mermaid flowchart. The end is drawn only once no step is pending, running
// or interrupted. With no steps, the diagram has only the start and the end.
func (r *FlowRenderer) Render() string {
	var b strings.Builder
	fmt.Fprintf(&b, "flowchart %s\n", r.direction)

	chromeStroke := r.secondaryText
	if chromeStroke == "" {
		chromeStroke = r.secondaryFill
	}
	flowClassDefLine(&b, StatusCompleted, r.primaryFill, r.primaryText, r.primaryFill, "")
	flowClassDefLine(&b, StatusRunning, r.primaryFill, r.primaryText, r.primaryFill, "stroke-dasharray:4 2")
	flowClassDefLine(&b, StatusPending, r.secondaryFill, r.secondaryText, chromeStroke, "")
	flowClassDefLine(&b, StatusFailed, r.errorFill, r.errorText, r.errorFill, "")
	flowClassDefLine(&b, StatusTerminated, r.errorFill, r.errorText, r.errorFill, "")
	flowClassDefLine(&b, StatusCancelled, r.errorFill, r.errorText, r.errorFill, "")
	flowClassDefLine(&b, StatusInterrupted, r.attentionFill, r.attentionText, r.attentionFill, "")
	flowClassDefLine(&b, "term", r.secondaryFill, r.secondaryText, chromeStroke, "")

	linkStyleLine(&b, r.primaryFill)
	b.WriteString("\n")

	showEnd := !hasInflightStep(r.steps)

	b.WriteString("    _start((\" \")):::term\n")
	if showEnd {
		b.WriteString("    _end((\" \")):::term\n")
	}

	heads, tails := r.renderSteps(&b, "", r.steps)
	for _, h := range heads {
		fmt.Fprintf(&b, "    _start --> %s\n", h)
	}
	if showEnd {
		for _, t := range tails {
			fmt.Fprintf(&b, "    %s --> _end\n", t)
		}
	}

	return b.String()
}

func (r *FlowRenderer) renderSteps(buf *strings.Builder, prefix string, steps []FlowStep) (heads []string, tails []string) {
	if len(steps) == 0 {
		return nil, nil
	}

	type renderNode struct {
		entries []string
		exits   []string
	}
	byID := make(map[int]*renderNode, len(steps))
	stepByID := make(map[int]FlowStep, len(steps))
	order := make([]int, 0, len(steps))

	type subBlock struct {
		blockID, label, body string
		innerHeads           []string
		callEdgeLabel        string
	}
	subBlocks := map[int]subBlock{}

	// Steps are numbered by position for node IDs and edge lookups; the edges name their ends by key.
	idOf := make(map[string]int, len(steps))
	for i, s := range steps {
		if s.StepKey != "" {
			idOf[s.StepKey] = i + 1
		}
	}

	for _, s := range steps {
		id := idOf[s.StepKey]
		if id == 0 {
			continue
		}
		nodeID := fmt.Sprintf("%ss%d", prefix, id)
		byID[id] = &renderNode{entries: []string{nodeID}, exits: []string{nodeID}}
		if s.Subgraph && len(s.SubHistory) > 0 {
			subPrefix := fmt.Sprintf("%ss%d_sub", prefix, id)
			var body strings.Builder
			subHeads, subTails := r.renderSteps(&body, subPrefix, s.SubHistory)
			blockID := fmt.Sprintf("%ss%d_sg", prefix, id)
			label := s.SubgraphName
			var callEdgeLabel string
			for _, sub := range s.SubHistory {
				if sub.PredecessorKey == "" && sub.HasStarted() && !sub.StartedAt.IsZero() && !sub.CreatedAt.IsZero() {
					if d := sub.StartedAt.Sub(sub.CreatedAt); d > 0 {
						callEdgeLabel = flowFormatDuration(d)
					}
					break
				}
			}
			subBlocks[id] = subBlock{blockID: blockID, label: label, body: body.String(), innerHeads: subHeads, callEdgeLabel: callEdgeLabel}
			if len(subTails) > 0 {
				byID[id].exits = subTails
			}
		}
		stepByID[id] = s
		order = append(order, id)
	}

	emitClick := func(nodeID, stepKey string) {
		if r.linkParam == "" || stepKey == "" {
			return
		}
		fmt.Fprintf(buf, "    click %s \"?%s=%s\"\n", nodeID, r.linkParam, url.QueryEscape(stepKey))
	}

	emitStep := func(stepID int) {
		s := stepByID[stepID]
		nodeID := fmt.Sprintf("%ss%d", prefix, stepID)
		label := stripProto(s.TaskName)
		blk, isSubgraphCaller := subBlocks[stepID]
		if isSubgraphCaller {
			if isTerminalStepStatus(s.Status) && s.HasStarted() && !s.UpdatedAt.IsZero() && !s.StartedAt.IsZero() {
				if subDur, ok := subgraphWallTime(s.SubHistory); ok {
					net := max(s.UpdatedAt.Sub(s.StartedAt)-subDur, 0)
					label += "\n" + flowFormatDuration(net)
				}
			}
		} else if s.HasStarted() && isTerminalStepStatus(s.Status) && !s.UpdatedAt.IsZero() && !s.StartedAt.IsZero() {
			label += "\n" + flowFormatDuration(s.UpdatedAt.Sub(s.StartedAt))
		}
		statusClass := s.Status
		if statusClass == "" {
			statusClass = StatusPending
		}
		fmt.Fprintf(buf, "    %s[\"%s\"]:::%s\n", nodeID, escapeMermaid(label), statusClass)
		emitClick(nodeID, s.StepKey)
		if isSubgraphCaller {
			fmt.Fprintf(buf, "    subgraph %s [\"%s\"]\n", blk.blockID, escapeMermaid(blk.label))
			buf.WriteString(blk.body)
			buf.WriteString("    end\n")
			fmt.Fprintf(buf, "    style %s %s\n", blk.blockID, r.clusterStyle())
		}
	}

	childrenOf := map[int][]int{}
	for _, id := range order {
		pid := idOf[stepByID[id].PredecessorKey]
		if pid == 0 {
			continue
		}
		childrenOf[pid] = append(childrenOf[pid], id)
	}
	cohortOf := map[int]int{}
	for parentID, kids := range childrenOf {
		if len(kids) >= 2 {
			for _, k := range kids {
				cohortOf[k] = parentID
			}
		}
	}

	emittedSteps := map[int]bool{}
	for _, id := range order {
		if emittedSteps[id] {
			continue
		}
		pid, ok := cohortOf[id]
		if !ok {
			emitStep(id)
			emittedSteps[id] = true
			continue
		}
		blockID := fmt.Sprintf("%sfo_s%d", prefix, pid)
		fmt.Fprintf(buf, "    subgraph %s [\" \"]\n", blockID)
		for _, child := range childrenOf[pid] {
			emitStep(child)
			emittedSteps[child] = true
		}
		buf.WriteString("    end\n")
		fmt.Fprintf(buf, "    style %s fill:none,stroke:none\n", blockID)
	}

	emitted := map[string]bool{}
	hasIncoming := map[int]bool{}
	hasOutgoing := map[int]bool{}
	emitEdge := func(src, dst, label string) {
		if src == dst {
			return
		}
		key := src + "\x00" + dst
		if emitted[key] {
			return
		}
		emitted[key] = true
		if label == "" {
			fmt.Fprintf(buf, "    %s --> %s\n", src, dst)
			return
		}
		fmt.Fprintf(buf, "    %s -- \"%s\" --> %s\n", src, escapeMermaid(label), dst)
	}
	edgeLabel := func(from, to FlowStep) string {
		if from.UpdatedAt.IsZero() || !to.HasStarted() || to.StartedAt.IsZero() {
			return ""
		}
		d := max(to.StartedAt.Sub(from.UpdatedAt), 0)
		return flowFormatDuration(d)
	}
	addEdge := func(fromID, toID int) {
		from := byID[fromID]
		to := byID[toID]
		if from == nil || to == nil || fromID == toID {
			return
		}
		label := edgeLabel(stepByID[fromID], stepByID[toID])
		for _, src := range from.exits {
			for _, dst := range to.entries {
				emitEdge(src, dst, label)
			}
		}
		hasOutgoing[fromID] = true
		hasIncoming[toID] = true
	}
	for _, id := range order {
		s := stepByID[id]
		if pid := idOf[s.PredecessorKey]; pid != 0 {
			addEdge(pid, id)
		}
		if sid := idOf[s.SuccessorKey]; sid != 0 {
			addEdge(id, sid)
		}
	}

	for _, id := range order {
		blk, ok := subBlocks[id]
		if !ok {
			continue
		}
		callerNodeID := fmt.Sprintf("%ss%d", prefix, id)
		for _, h := range blk.innerHeads {
			emitEdge(callerNodeID, h, blk.callEdgeLabel)
		}
	}

	for _, id := range order {
		if !hasIncoming[id] {
			heads = append(heads, byID[id].entries...)
		}
		if !hasOutgoing[id] {
			tails = append(tails, byID[id].exits...)
		}
	}
	return heads, tails
}

func (r *FlowRenderer) clusterStyle() string {
	parts := make([]string, 0, 4)
	if r.primaryFill != "" {
		parts = append(parts, "fill:"+r.primaryFill)
	}
	parts = append(parts, "fill-opacity:0.06")
	parts = append(parts, "stroke:none")
	if r.primaryText != "" && r.primaryFill != "" {
		parts = append(parts, "color:"+r.primaryFill)
	}
	return strings.Join(parts, ",")
}

// flowClassDefLine writes the definition of a class with the properties that are not empty, or nothing if all are.
func flowClassDefLine(b *strings.Builder, name, fill, text, stroke, extra string) {
	parts := make([]string, 0, 4)
	if fill != "" {
		parts = append(parts, "fill:"+fill)
	}
	if text != "" {
		parts = append(parts, "color:"+text)
	}
	if stroke != "" {
		parts = append(parts, "stroke:"+stroke)
	}
	if extra != "" {
		parts = append(parts, extra)
	}
	if len(parts) == 0 {
		return
	}
	fmt.Fprintf(b, "    classDef %s %s\n", name, strings.Join(parts, ","))
}

// linkStyleLine writes the color of the lines, or nothing if there is none: Mermaid's theme then colors them.
func linkStyleLine(b *strings.Builder, stroke string) {
	if stroke != "" {
		fmt.Fprintf(b, "    linkStyle default stroke:%s\n", stroke)
	}
}

// mermaidEscaper rewrites Mermaid metacharacters to numeric character references; '#' must be escaped
// first so an already-#-shaped reference in the input cannot survive as a live one.
var mermaidEscaper = strings.NewReplacer(
	"#", "#35;",
	"\"", "#quot;",
	"'", "#39;",
	"<", "#lt;",
	">", "#gt;",
	"`", "#96;",
	"[", "#91;",
	"]", "#93;",
	"{", "#123;",
	"}", "#125;",
	"(", "#40;",
	")", "#41;",
	"|", "#124;",
)

// maxLinkParamLen bounds a WithLinks parameter name.
const maxLinkParamLen = 32

// linkParamOrNone is name if it may be a WithLinks query parameter, else "" (no links). The field-name rule keeps it
// to characters that need no escaping in a query string or in the click directive's quoted string, so a name taken
// from a request cannot end the string and add a directive of its own.
func linkParamOrNone(name string) string {
	if len(name) > maxLinkParamLen || !IsValidFieldName(name) {
		return ""
	}
	return name
}

// escapeMermaid is the single Mermaid-aware escaper for every author-controlled string in both renderers.
func escapeMermaid(s string) string {
	return mermaidEscaper.Replace(s)
}

func isTerminalStepStatus(status string) bool {
	return IsTerminalStatus(status)
}

func subgraphWallTime(history []FlowStep) (time.Duration, bool) {
	if len(history) == 0 {
		return 0, false
	}
	var minCreated, maxUpdated time.Time
	var walk func(steps []FlowStep) bool
	walk = func(steps []FlowStep) bool {
		for _, s := range steps {
			if !isTerminalStepStatus(s.Status) {
				return false
			}
			if minCreated.IsZero() || s.CreatedAt.Before(minCreated) {
				minCreated = s.CreatedAt
			}
			if s.UpdatedAt.After(maxUpdated) {
				maxUpdated = s.UpdatedAt
			}
			if s.Subgraph && len(s.SubHistory) > 0 {
				if !walk(s.SubHistory) {
					return false
				}
			}
		}
		return true
	}
	if !walk(history) {
		return 0, false
	}
	return maxUpdated.Sub(minCreated), true
}

func flowFormatDuration(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	switch {
	case d < time.Second:
		return fmt.Sprintf("%dms", d.Milliseconds())
	case d < time.Minute:
		return fmt.Sprintf("%.3gs", d.Seconds())
	case d < time.Hour:
		m := int(d.Minutes())
		s := int(d.Seconds()) % 60
		if s == 0 {
			return fmt.Sprintf("%dm", m)
		}
		return fmt.Sprintf("%dm%ds", m, s)
	case d < 24*time.Hour:
		h := int(d.Hours())
		m := int(d.Minutes()) % 60
		if m == 0 {
			return fmt.Sprintf("%dh", h)
		}
		return fmt.Sprintf("%dh%dm", h, m)
	default:
		days := int(d.Hours() / 24)
		h := int(d.Hours()) % 24
		if h == 0 {
			return fmt.Sprintf("%dd", days)
		}
		return fmt.Sprintf("%dd%dh", days, h)
	}
}
