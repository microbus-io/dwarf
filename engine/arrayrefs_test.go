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
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/internal/staterefs"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
)

// loopMsg is one message an agent-loop step adds. N is its index, so a task can check the history it was handed
// is whole and in order.
type loopMsg struct {
	N    int    `json:"n"`
	Text string `json:"text"`
}

// registerLoop registers an agent loop under prefix: steps L0..L(n-1), each writing back "messages", on the append
// reducer, with one ~600-byte message appended, after an optional Gate that interrupts once (so a test can change the flow's
// format before any loop step runs). Each step fails if the history it sees is not 0..k-1 in order.
func registerLoop(mux *hosts.Mux, prefix string, steps int, gate bool) {
	g := workflow.NewGraph("Loop")
	g.SetReducer("messages", workflow.ReducerAppend)
	var chain []string
	if gate {
		g.SetURL("Gate", prefix+"/gate")
		chain = append(chain, "Gate")
		mux.HandleTask(prefix+"/gate", func(ctx context.Context, f *workflow.Flow) error {
			_, err := f.Interrupt("", nil, nil)
			return err
		})
	}
	for i := range steps {
		n := fmt.Sprintf("L%d", i)
		g.SetURL(n, prefix+"/step")
		chain = append(chain, n)
	}
	g.AddTransitionChain(append(chain, workflow.End)...)
	mux.HandleGraph(prefix+"/wf", g)
	mux.HandleTask(prefix+"/step", func(ctx context.Context, f *workflow.Flow) error {
		var history []loopMsg
		if _, err := f.Get("messages", &history); err != nil {
			return err
		}
		if err := checkLoopHistory(history); err != nil {
			return fmt.Errorf("%s: %w", f.StepKey(), err)
		}
		return f.Set("messages", append(history, loopMsg{N: len(history), Text: blob(600)}))
	})
}

// checkLoopHistory reports a history that is not messages 0..k-1, in order.
func checkLoopHistory(history []loopMsg) error {
	for i, m := range history {
		if m.N != i {
			return fmt.Errorf("message %d of %d carries index %d", i, len(history), m.N)
		}
	}
	return nil
}

// loopRows reads every step row of a flow: task name, state column and refs.
type loopRow struct {
	stepID    int
	task      string
	state     workflow.State
	refs      staterefs.Refs
	stateSize int
}

func loopRows(t *testing.T, e *Engine, flowKey string) []loopRow {
	t.Helper()
	assert := testarossa.For(t)
	shard, _, flowID, _, err := keys.ParseFlowKey(flowKey)
	assert.NoError(err)
	sh, err := e.db.Shard(shard)
	assert.MustNoError(err)
	db := sh.DB()
	rows, err := db.QueryContext(t.Context(), "SELECT step_id, task_name, state, state_refs FROM dwarf_steps WHERE flow_id=? ORDER BY step_id", flowID)
	assert.NoError(err)
	defer rows.Close()
	var out []loopRow
	for rows.Next() {
		var r loopRow
		var stateJSON, refsJSON []byte
		assert.NoError(rows.Scan(&r.stepID, &r.task, &stateJSON, &refsJSON))
		r.state, err = workflow.NewState(stateJSON)
		assert.NoError(err)
		r.refs, err = staterefs.Parse(refsJSON)
		assert.NoError(err)
		r.stateSize = len(stateJSON)
		out = append(out, r)
	}
	assert.NoError(rows.Err())
	return out
}

// awaitLoop waits for a flow and checks it completed holding messages 0..want-1.
func awaitLoop(t *testing.T, e *Engine, flowKey string, want int) {
	t.Helper()
	assert := testarossa.For(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second*enginetest.TimeoutScale())
	defer cancel()
	out, err := e.Await(ctx, flowKey)
	assert.NoError(err)
	if !assert.NotNil(out) {
		return
	}
	assert.Equal(workflow.StatusCompleted, out.Status, out.Error)
	var history []loopMsg
	_, err = out.State.Get("messages", &history)
	assert.NoError(err)
	assert.Len(history, want)
	assert.NoError(checkLoopHistory(history))
}

// TestArrayRefs_AppendLoopStoresEachElementOnce pins what lists buy an agent loop: each step's state stores the
// folded history as a list naming the rows that hold its messages - each in the changes of the step that added it -
// instead of the whole history again.
func TestArrayRefs_AppendLoopStoresEachElementOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	const steps = 20
	mux := hosts.NewMux()
	registerLoop(mux, "arrayloop", steps, false)
	e := unseeded(NewEngineUnderTest(t.Name()))
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.MustNoError(e.Startup(t.Context()))

	fk, outcome, err := e.Run(ctx, "arrayloop/wf", nil, nil)
	assert.NoError(err)
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)
	awaitLoop(t, e, fk, steps)
	rows := loopRows(t, e, fk)

	// The last loop step's input holds the 19 messages before it: a list of 19 entries, none of them a copy.
	last := rows[len(rows)-1]
	assert.Equal(fmt.Sprintf("L%d", steps-1), last.task)
	assert.False(last.state.Has("messages"), "the history is not copied into the step's state")
	if list := last.refs["messages"].List; assert.Len(list, steps-1) {
		for _, entry := range list[1:] {
			assert.Equal(staterefs.ColChanges, entry.Col, "each message is read from the changes of the step that added it")
		}
	}
	// Inline, the 19 messages before the last step would be ~12 KB of its state alone; every step stays small.
	for _, r := range rows {
		assert.True(r.stateSize < 1500, "step %s stores %d bytes of state", r.task, r.stateSize)
	}
}

// TestArrayRefs_ForEachOverAList pins a forEach over an array stored as a list: each branch's element is an item
// ref into the row of the step that added it - never into the list, which would be two hops - and each branch
// sees its own element.
func TestArrayRefs_ForEachOverAList(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	const steps = 4
	mux := hosts.NewMux()
	registerLoop(mux, "arrayeach-loop", steps, false)
	g := workflow.NewGraph("EachOverList")
	g.SetReducer("messages", workflow.ReducerAppend)
	var chain []string
	for i := range steps {
		n := fmt.Sprintf("L%d", i)
		g.SetURL(n, "arrayeach-loop/step")
		chain = append(chain, n)
	}
	g.SetURL("Fan", "arrayeach/fan")
	g.SetURL("Work", "arrayeach/work")
	g.SetURL("Join", "arrayeach/join")
	g.SetFanIn("Join")
	g.AddTransitionChain(append(chain, "Fan")...)
	g.AddTransitionForEach("Fan", "Work", "messages", "msg")
	g.AddTransitionChain("Work", "Join", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("arrayeach/wf", g)
	mux.HandleTask("arrayeach/fan", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("arrayeach/work", func(ctx context.Context, f *workflow.Flow) error {
		var msg loopMsg
		if _, err := f.Get("msg", &msg); err != nil {
			return err
		}
		if msg.N != f.GetInt("msgIndex") || len(msg.Text) != 600 {
			return fmt.Errorf("branch %d sees message %d of %d bytes", f.GetInt("msgIndex"), msg.N, len(msg.Text))
		}
		return nil
	})
	mux.HandleTask("arrayeach/join", func(ctx context.Context, f *workflow.Flow) error { return nil })

	e := unseeded(NewEngineUnderTest(t.Name()))
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.MustNoError(e.Startup(t.Context()))

	fk, outcome, err := e.Run(ctx, "arrayeach/wf", nil, nil)
	assert.NoError(err)
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)

	var fan int
	works := 0
	for _, r := range loopRows(t, e, fk) {
		if r.task == "Fan" {
			fan = r.stepID
		}
		if r.task != "Work" {
			continue
		}
		works++
		ref, ok := r.refs["msg"]
		if assert.True(ok, "branch step %d stores its element by ref", r.stepID) {
			assert.Nil(ref.List)
			assert.NotEqual(fan, ref.Anchor, "the element points at the row holding it, not the step carrying the list")
			assert.Len(ref.Path, 1)
		}
	}
	assert.Equal(steps, works)
}

// TestArrayRefs_ForkAndContinueMidLoop pins the two operations that move a list across flows: Fork remaps every
// entry's anchor into the clone, so a fork from the middle of a loop resumes on the history it had there; and
// Continue flattens the final state, so the next turn starts from the whole history.
func TestArrayRefs_ForkAndContinueMidLoop(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	const steps = 10
	mux := hosts.NewMux()
	registerLoop(mux, "arrayfork", steps, false)
	e := unseeded(NewEngineUnderTest(t.Name()))
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.MustNoError(e.Startup(t.Context()))

	fk, outcome, err := e.Run(ctx, "arrayfork/wf", nil, nil)
	assert.NoError(err)
	assert.Equal(workflow.StatusCompleted, outcome.Status, outcome.Error)

	hist, err := e.History(ctx, fk)
	assert.NoError(err)
	var mid string
	for _, step := range hist {
		if step.TaskName == "L6" {
			mid = step.StepKey
		}
	}
	forked, err := e.Fork(ctx, mid, nil, nil)
	assert.NoError(err)
	awaitLoop(t, e, forked, steps)
	_, _, forkedFlowID, _, err := keys.ParseFlowKey(forked)
	assert.NoError(err)
	for _, r := range loopRows(t, e, forked) {
		for _, entry := range r.refs["messages"].List {
			if entry.Anchor == 0 {
				continue
			}
			var flowOf int
			sh, err := e.db.Shard(1)
			assert.MustNoError(err)
			db := sh.DB()
			assert.NoError(db.QueryRowContext(ctx, "SELECT flow_id FROM dwarf_steps WHERE step_id=?", entry.Anchor).Scan(&flowOf))
			assert.Equal(forkedFlowID, flowOf, "a cloned list names the clone's own rows")
		}
	}

	next, err := e.Continue(ctx, fk, nil, nil)
	assert.NoError(err)
	awaitLoop(t, e, next, 2*steps)
}

// TestArrayRefs_ReplaceLoopStoresOnlyWhatEachStepAdds pins additions: a loop whose field has no reducer, and whose
// task writes the whole history plus one message each step, stores in each step's changes only the message it
// added, and in each successor's state a list - as an append loop does. A branch step records one too (it is relative
// to the step's own input, which is what the fan-in applies a branch's last step's changes onto), the fan-in stores the
// winning branch's list by reference, and Step still shows the whole value the task wrote.
func TestArrayRefs_ReplaceLoopStoresOnlyWhatEachStepAdds(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	const steps = 12
	mux := hosts.NewMux()
	g := workflow.NewGraph("ReplaceLoop")
	var chain []string
	for i := range steps {
		n := fmt.Sprintf("L%d", i)
		g.SetURL(n, "replaceloop/step")
		chain = append(chain, n)
	}
	g.SetURL("Work", "replaceloop/work")
	g.SetURL("Join", "replaceloop/join")
	g.SetFanIn("Join")
	g.AddTransitionChain(chain...)
	g.AddTransitionForEach(chain[len(chain)-1], "Work", "pages", "page")
	g.AddTransitionChain("Work", "Join", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("replaceloop/wf", g)
	rewrite := func(f *workflow.Flow) error {
		var history []loopMsg
		if _, err := f.Get("messages", &history); err != nil {
			return err
		}
		if err := checkLoopHistory(history); err != nil {
			return fmt.Errorf("%s: %w", f.StepKey(), err)
		}
		return f.Set("messages", append(history, loopMsg{N: len(history), Text: blob(600)}))
	}
	mux.HandleTask("replaceloop/step", func(ctx context.Context, f *workflow.Flow) error { return rewrite(f) })
	mux.HandleTask("replaceloop/work", func(ctx context.Context, f *workflow.Flow) error { return rewrite(f) })
	mux.HandleTask("replaceloop/join", func(ctx context.Context, f *workflow.Flow) error { return nil })

	e := unseeded(NewEngineUnderTest(t.Name()))
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.MustNoError(e.Startup(t.Context()))

	fk, err := e.Create(ctx, "replaceloop/wf", map[string]any{"pages": []string{"a", "b"}}, nil)
	assert.NoError(err)
	// The fan-in's value is one branch's rewrite (the last in fold order): the loop's history plus one.
	awaitLoop(t, e, fk, steps+1)
	rows := loopRows(t, e, fk)
	changesOfStep := func(stepID int) workflow.Changes {
		sh, err := e.db.Shard(1)
		assert.MustNoError(err)
		db := sh.DB()
		var changesJSON []byte
		assert.NoError(db.QueryRowContext(ctx, "SELECT changes FROM dwarf_steps WHERE step_id=?", stepID).Scan(&changesJSON))
		c, err := changesOf(changesJSON)
		assert.NoError(err)
		return c
	}

	for _, r := range rows {
		c := changesOfStep(r.stepID)
		switch {
		case r.task == "L0":
			assert.True(c.Writes().Has("messages"), "the first write extends nothing")
		case strings.HasPrefix(r.task, "L"):
			if assert.True(c.Additions().Has("messages"), "%s stores what it added", r.task) {
				n, _ := arrayLen(c.Additions().GetJSON("messages"))
				assert.Equal(1, n, r.task)
			}
		case r.task == "Work":
			assert.True(c.Additions().Has("messages"), "a branch step stores what it added")
			assert.False(c.Writes().Has("messages"))
		case r.task == "Join":
			assert.False(r.state.Has("messages"), "the fan-in names the winning branch's rows")
			assert.NotNil(r.refs["messages"].List)
		}
		if r.task == fmt.Sprintf("L%d", steps-1) {
			assert.False(r.state.Has("messages"), "the history is not copied into the step's state")
			assert.NotNil(r.refs["messages"].List)
		}
	}
	// Step shows the whole value the task wrote, not the addition.
	hist, err := e.History(ctx, fk)
	assert.NoError(err)
	for _, step := range hist {
		if step.TaskName == "L5" {
			full, err := e.Step(ctx, step.StepKey)
			assert.NoError(err)
			var written []loopMsg
			_, err = full.Changes.Get("messages", &written)
			assert.NoError(err)
			assert.Len(written, 6)
		}
	}
}

// TestRecordAdditions pins when a write is stored as what it gained: its new value is an array that begins with the
// whole array the field held, whatever the field's reducer. A byte prefix is decided at once; anything else goes to the
// slow pass, which the engine runs with its database turn handed back. Elements there compare by bytes, else by
// their canonical form, so an input reordered and respaced still matches; a number spelled two ways does not, and
// the write is stored whole.
func TestRecordAdditions(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	slowPasses := 0
	record := func(input, value string) workflow.Changes {
		in, err := workflow.NewState(jsontext.Value(`{"f":` + input + `}`))
		assert.NoError(err)
		c := workflow.NewChanges()
		c.Writes().SetJSON("f", jsontext.Value(value))
		recordAdditions(c, in, func(decode func()) {
			slowPasses++
			decode()
		})
		return c
	}

	c := record(`[{"a":1,"b":"x"},2]`, `[{"a":1,"b":"x"},2,3,{"c":4}]`)
	assert.Equal(`[3,{"c":4}]`, string(c.Additions().GetJSON("f")))
	assert.Equal(0, slowPasses, "a byte prefix is decided without decoding")

	c = record(`[{"a":1, "b":"x"},2]`, `[{"b":"x","a":1},2,3,{"c":4}]`)
	assert.True(c.Additions().Has("f"), "a reordered, respaced prefix is still the same prefix")
	assert.False(c.Writes().Has("f"))
	assert.Equal(`[3,{"c":4}]`, string(c.Additions().GetJSON("f")))
	assert.Equal(1, slowPasses, "a respelled prefix takes the decoding pass")

	c = record(`[{"a": 1, "b": "x"}, {"a": 2, "b": "y"}]`, `[{"a":1,"b":"x"},{"a":2,"b":"y"},3]`)
	assert.Equal(`[3]`, string(c.Additions().GetJSON("f")), "an input spelled longer than the value extending it - a database's spacing - still yields the addition")
	assert.Equal(2, slowPasses)

	c = record(`[1.0]`, `[1,2]`)
	assert.Equal(`[1,2]`, string(c.Writes().GetJSON("f")), "a task's spelling of a number is kept: 1.0 does not read into an int")

	for _, tc := range []struct{ name, input, value string }{
		{"different prefix", `[1,2]`, `[1,3,4]`},
		{"a byte prefix inside an element", `[1,2]`, `[1,23,4]`},
		{"a number spelled two ways", `[1]`, `[1.0,2]`},
		{"same length", `[1,2]`, `[1,2]`},
		{"shorter", `[1,2]`, `[1]`},
		{"fewer elements in more bytes", `[1,2,3]`, `["a longer first element",2]`},
		{"as many elements spelled longer", `[{"a":1},{"b":2}]`, `[{"a": 1}, {"b": 2}]`},
		{"empty input", `[]`, `[1]`},
		{"input not an array", `"x"`, `["x",1]`},
		{"value not an array", `[1]`, `1`},
	} {
		c := record(tc.input, tc.value)
		assert.False(c.Additions().Has("f"), tc.name)
		assert.True(c.Writes().Has("f"), tc.name)
	}

	c = record(`[1]`, `[1,2]`)
	assert.Equal(`[2]`, string(c.Additions().GetJSON("f")), "a reduced field's write replaces it too")
}

// TestRecordAdditions_ACountDecidesARewriteThatDoesNotExtend pins that the slow pass counts before it decodes: a
// rewrite with no more elements than its input - a truncation, a replacement, the input respelled - extends nothing,
// and counting both arrays allocates nothing where decoding them allocates for every element. Not parallel:
// AllocsPerRun counts every goroutine's allocations.
func TestRecordAdditions_ACountDecidesARewriteThatDoesNotExtend(t *testing.T) {
	assert := testarossa.For(t)

	elems := make([]string, 1000)
	for i := range elems {
		elems[i] = fmt.Sprintf(`{"n":%d,"text":"m%d"}`, i, i)
	}
	input, err := workflow.NewState(jsontext.Value(`{"f":[` + strings.Join(elems, ",") + `]}`))
	assert.MustNoError(err)
	for name, value := range map[string]string{
		"truncated":   `[` + strings.Join(elems[:999], ",") + `]`,
		"replaced":    `[` + strings.Join(elems[500:], ",") + `,` + strings.Join(elems[:500], ",") + `]`,
		"respelled":   `[` + strings.Join(elems, ", ") + `]`,
		"one element": `[{"n":0}]`,
	} {
		c := workflow.NewChanges()
		c.Writes().SetJSON("f", jsontext.Value(value))
		passes := 0
		allocs := testing.AllocsPerRun(10, func() {
			recordAdditions(c, input, func(pass func()) {
				passes++
				pass()
			})
		})
		assert.True(passes > 0, "%s: the rewrite goes to the slow pass", name)
		assert.True(allocs < 100, "%s: %v allocations a call, as if both arrays were decoded", name, allocs)
		assert.False(c.Additions().Has("f"), name)
	}
}

// TestArrayRefs_ReplaceLoopFromARespelledInput pins additions when a step's input is spelled longer than the task
// writes it: each step here adds its message as a host that escapes non-ASCII spells it (Python's json.dumps writes
// an accented letter as a six-byte escape), and rewrites the earlier ones as Go spells them, two bytes a letter. From
// the third step on a rewrite one message longer is shorter in bytes than its input, and every step still stores
// only the message it added.
func TestArrayRefs_ReplaceLoopFromARespelledInput(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	const steps = 20
	accented := strings.Repeat("\u00e9", 50)
	g := workflow.NewGraph("RespelledLoop")
	chain := make([]string, 0, steps+1)
	for i := range steps {
		n := fmt.Sprintf("L%d", i)
		g.SetURL(n, "respelledloop/step")
		chain = append(chain, n)
	}
	g.AddTransitionChain(append(chain, workflow.End)...)
	mux := hosts.NewMux()
	mux.HandleGraph("respelledloop/wf", g)
	mux.HandleTask("respelledloop/step", func(ctx context.Context, f *workflow.Flow) error {
		history, err := rewriteHistory(f)
		if err != nil {
			return err
		}
		plain, err := json.Marshal(history)
		if err != nil {
			return err
		}
		added := `{"n":` + strconv.Itoa(len(history)) + `,"text":` + strconv.QuoteToASCII(accented) + `}`
		value := "[" + added + "]"
		if len(history) > 0 {
			value = string(plain[:len(plain)-1]) + "," + added + "]"
		}
		return f.Set("messages", jsontext.Value(value))
	})
	e := unseeded(NewEngineUnderTest(t.Name()))
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.MustNoError(e.Startup(t.Context()))

	fk, err := e.Create(ctx, "respelledloop/wf", nil, nil)
	assert.MustNoError(err)
	awaitLoop(t, e, fk, steps)

	sh, err := e.db.Shard(1)
	assert.MustNoError(err)
	for _, r := range loopRows(t, e, fk) {
		if r.task == "L0" {
			continue
		}
		var changesJSON []byte
		assert.NoError(sh.DB().QueryRowContext(ctx, "SELECT changes FROM dwarf_steps WHERE step_id=?", r.stepID).Scan(&changesJSON))
		c, err := changesOf(changesJSON)
		assert.NoError(err)
		n, _ := arrayLen(c.Additions().GetJSON("messages"))
		assert.Equal(1, n, "%s stores the one message it added", r.task)
	}
}

// rewriteHistory reads "messages", fails unless it is messages 0..k-1, and returns it.
func rewriteHistory(f *workflow.Flow) ([]loopMsg, error) {
	var history []loopMsg
	if _, err := f.Get("messages", &history); err != nil {
		return nil, err
	}
	if err := checkLoopHistory(history); err != nil {
		return nil, fmt.Errorf("%s: %w", f.StepKey(), err)
	}
	return history, nil
}

// TestArrayRefs_FanOutSourceAddition pins the fan-in's base for a field the fan-out source extended by an addition:
// the source's changes hold only what it added, so the fan-in must resolve the source's input before applying
// them (valueOf), or the history before the source is lost. Over another array and over the extended field itself
// (each branch's element an item ref into the addition).
func TestArrayRefs_FanOutSourceAddition(t *testing.T) {
	t.Parallel()
	for _, overMessages := range []bool{false, true} {
		t.Run(fmt.Sprintf("over_messages=%v", overMessages), func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			assert := testarossa.For(t)
			prefix := fmt.Sprintf("srcaddition%v", overMessages)
			mux := hosts.NewMux()
			g := workflow.NewGraph("SourceAddition")
			chain := []string{"L0", "L1", "L2", "Src"}
			for _, n := range chain {
				g.SetURL(n, prefix+"/step")
			}
			g.SetURL("Work", prefix+"/work")
			g.SetURL("Join", prefix+"/join")
			g.SetURL("Tail", prefix+"/step")
			g.SetFanIn("Join")
			g.AddTransitionChain(chain...)
			source := "pages"
			if overMessages {
				source = "messages"
			}
			g.AddTransitionForEach("Src", "Work", source, "page")
			g.AddTransitionChain("Work", "Join", "Tail", workflow.End)
			assert.NoError(g.Validate())
			mux.HandleGraph(prefix+"/wf", g)
			mux.HandleTask(prefix+"/step", func(ctx context.Context, f *workflow.Flow) error {
				history, err := rewriteHistory(f)
				if err != nil {
					return err
				}
				return f.Set("messages", append(history, loopMsg{N: len(history), Text: blob(600)}))
			})
			mux.HandleTask(prefix+"/work", func(ctx context.Context, f *workflow.Flow) error {
				history, err := rewriteHistory(f)
				if err != nil {
					return err
				}
				if len(history) != 4 {
					return fmt.Errorf("branch sees %d messages, want 4", len(history))
				}
				if overMessages {
					var m loopMsg
					if _, err := f.Get("page", &m); err != nil {
						return err
					}
					if m.N != f.GetInt("pageIndex") || len(m.Text) != 600 {
						return fmt.Errorf("branch %d sees element %d", f.GetInt("pageIndex"), m.N)
					}
				}
				return nil
			})
			mux.HandleTask(prefix+"/join", func(ctx context.Context, f *workflow.Flow) error {
				history, err := rewriteHistory(f)
				if err == nil && len(history) != 4 {
					err = fmt.Errorf("the fan-in sees %d messages, want 4", len(history))
				}
				return err
			})
			e := unseeded(NewEngineUnderTest(t.Name()))
			defer e.Shutdown(ctx)
			e.SetHost(mux)
			assert.MustNoError(e.Startup(t.Context()))

			fk, err := e.Create(ctx, prefix+"/wf", map[string]any{"pages": []string{"a", "b", "c"}}, nil)
			assert.NoError(err)
			awaitLoop(t, e, fk, 5)
		})
	}
}

// TestArrayRefs_BranchRewriteOfASpawnAddition pins that a branch's rewrite of a field the fan-out source extended
// wins at the fan-in, even one that keeps its length: the fan-in's list would otherwise be built from the source's
// addition, and the element count, the only thing the list is checked against, is the same.
func TestArrayRefs_BranchRewriteOfASpawnAddition(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	mux := hosts.NewMux()
	g := workflow.NewGraph("BranchRewrite")
	chain := []string{"L0", "L1", "L2", "Src"}
	for _, n := range chain {
		g.SetURL(n, "branchrewrite/step")
	}
	g.SetURL("Work", "branchrewrite/work")
	g.SetURL("Join", "branchrewrite/join")
	g.SetFanIn("Join")
	g.AddTransitionChain(chain...)
	g.AddTransitionForEach("Src", "Work", "pages", "page")
	g.AddTransitionChain("Work", "Join", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("branchrewrite/wf", g)
	mux.HandleTask("branchrewrite/step", func(ctx context.Context, f *workflow.Flow) error {
		history, err := rewriteHistory(f)
		if err != nil {
			return err
		}
		return f.Set("messages", append(history, loopMsg{N: len(history), Text: blob(600)}))
	})
	mux.HandleTask("branchrewrite/work", func(ctx context.Context, f *workflow.Flow) error {
		history, err := rewriteHistory(f)
		if err != nil {
			return err
		}
		if f.GetInt("pageIndex") == 2 {
			history[len(history)-1].Text = strings.Repeat("X", 600)
			return f.Set("messages", history)
		}
		return nil
	})
	mux.HandleTask("branchrewrite/join", func(ctx context.Context, f *workflow.Flow) error { return nil })
	e := unseeded(NewEngineUnderTest(t.Name()))
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.MustNoError(e.Startup(t.Context()))

	_, out, err := e.Run(ctx, "branchrewrite/wf", map[string]any{"pages": []string{"a", "b", "c"}}, nil)
	assert.NoError(err)
	assert.Equal(workflow.StatusCompleted, out.Status, out.Error)
	var history []loopMsg
	_, _ = out.State.Get("messages", &history)
	if assert.Len(history, 4) {
		assert.Equal(strings.Repeat("X", 600), history[3].Text, "the branch's rewrite wins")
	}
}

// TestArrayRefs_ListAtTrunkFanInAfterInnerCohort pins the lists fan-ins build from branches whose last step comes
// after an inner fan-in: each branch's value for the outer field ends at that step, and its value for the inner
// field is the inner fan-in's list, carried on. An inner fan-in folds its branches onto what its own branch wrote,
// never onto the trunk's value it inherited, so the trunk fan-in counts the seed once.
func TestArrayRefs_ListAtTrunkFanInAfterInnerCohort(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert := testarossa.For(t)

	mux := hosts.NewMux()
	g := workflow.NewGraph("Nested")
	g.SetReducer("log", workflow.ReducerAppend)
	g.SetReducer("inner", workflow.ReducerAppend)
	for _, n := range []string{"Seed", "Group", "Item", "JoinItems", "After", "JoinGroups", "Tail"} {
		g.SetURL(n, "trunklist/"+strings.ToLower(n))
	}
	g.SetFanIn("JoinItems")
	g.SetFanIn("JoinGroups")
	g.AddTransitionForEach("Seed", "Group", "groups", "group")
	g.AddTransitionForEach("Group", "Item", "items", "item")
	g.AddTransitionChain("Item", "JoinItems", "After", "JoinGroups", "Tail", workflow.End)
	assert.NoError(g.Validate())
	mux.HandleGraph("trunklist/wf", g)
	entry := func(tag string) []string { return []string{tag + strings.Repeat("e", 600)} }
	mux.HandleTask("trunklist/seed", func(ctx context.Context, f *workflow.Flow) error {
		if err := f.Set("inner", entry("seed")); err != nil {
			return err
		}
		return f.Set("log", entry("seed"))
	})
	mux.HandleTask("trunklist/group", func(ctx context.Context, f *workflow.Flow) error {
		return f.Set("log", entry("group"+f.GetString("group")))
	})
	mux.HandleTask("trunklist/item", func(ctx context.Context, f *workflow.Flow) error {
		return f.Set("inner", entry("item"+f.GetString("group")+f.GetString("item")))
	})
	mux.HandleTask("trunklist/joinitems", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("trunklist/after", func(ctx context.Context, f *workflow.Flow) error {
		if n := len(f.GetStrings("inner")); n != 3 {
			return fmt.Errorf("after sees %d inner entries, want its own branch's 3", n)
		}
		return f.Set("log", append(f.GetStrings("log"), entry("after"+f.GetString("group"))...))
	})
	mux.HandleTask("trunklist/joingroups", func(ctx context.Context, f *workflow.Flow) error { return nil })
	mux.HandleTask("trunklist/tail", func(ctx context.Context, f *workflow.Flow) error {
		return f.Set("log", append(f.GetStrings("log"), entry("tail")...))
	})
	e := unseeded(NewEngineUnderTest(t.Name()))
	defer e.Shutdown(ctx)
	e.SetHost(mux)
	assert.MustNoError(e.Startup(t.Context()))

	fk, out, err := e.Run(ctx, "trunklist/wf", map[string]any{"groups": []string{"A", "B"}, "items": []string{"1", "2", "3"}}, nil)
	assert.NoError(err)
	assert.Equal(workflow.StatusCompleted, out.Status, out.Error)
	tagsOf := func(field string) []string {
		var tags []string
		for _, x := range out.State.GetStrings(field) {
			tags = append(tags, strings.TrimRight(x, "e"))
		}
		return tags
	}
	assert.Equal([]string{"seed", "groupA", "afterA", "groupB", "afterB", "tail"}, tagsOf("log"))
	assert.Equal([]string{"seed", "itemA1", "itemA2", "itemA3", "itemB1", "itemB2", "itemB3"}, tagsOf("inner"))
	for _, r := range loopRows(t, e, fk) {
		if r.task != "JoinGroups" {
			continue
		}
		assert.NotNil(r.refs["log"].List, "the trunk fan-in stores the outer field as a list")
		assert.NotNil(r.refs["inner"].List, "and the inner field, from the inner fan-ins' lists")
	}
}
