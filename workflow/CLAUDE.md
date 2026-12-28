# Dwarf `workflow` package — carrier, state, and rendering

> Load when: editing the `workflow.Flow` carrier, state/merge semantics, control signals, or the Mermaid renderer.
> Coupled with: root `CLAUDE.md` — the engine dispatch side implements much of what these describe.

### Graph traversal indexes

`Graph.Validate` builds an outgoing-edge index local to the call and shares it between reachability and
`validateLineage`. Each source's edges retain definition order. Fan-out classification uses the same private
predicate as `IsFanOutSource`, applied to each adjacency list rather than the whole graph. The index is never
stored on the graph: validation stays pure, and a later call sees any author edits.

Edge discovery and classification cost O(V+E). Lineage stacks still cost time to copy and compare in proportion
to their depth; do not describe the entire validator as unconditionally O(V+E). The corresponding engine-side
traversal in `internal/faninmap` follows the same rules. `BenchmarkGraphTraversal` in that package measures both
traversals on chains, wide fan-outs, and nested cohorts, excluding graph construction.

### Task self-identity on the carrier

`Flow.FlowKey()` and `Flow.StepKey()` return the task's own flow/step keys (`{shard}-{hour}-{flowID}-{token}` and
`{shard}-{hour}-{flowID}-{stepID}-{token}`), populated by the
orchestrator on every dispatch alongside the timestamps. They let a task correlate logs/traces or call back into the
engine (`History`, `Step`, `Snapshot`) for its own flow without the host threading identity through baggage. `step_token`
is read alongside the claim/read in `processStep` (added to the RETURNING/OUTPUT/SELECT of all three driver branches);
`flow_token` already rides the flow-row load. Both keys also survive the `Flow` JSON round-trip (the `flowJSON` wire
format carries them), so a remote task reached over a transport sees the same identity as an in-process one. Empty when
read outside a dispatched task.

**The step key is the same on every execution of its step**, since its token is the step row's, written when the row
is inserted, never the claim's. That is what makes it the public idempotency key, so do not fold anything
per-execution into it (the lease generation, the attempt). Pinned by the engine's
`TestStepKey_ARetryAfterALostResponseKeepsTheKey` and `TestStepKey_AStaleWorkerAndItsReplacementShareTheKey`, both of
which fail with the lease generation appended.

### State Model

Each step has three JSON columns: `state` (input snapshot), `changes` (output delta), `interrupt_payload` (from
`flow.Interrupt`). `state` is set at creation and normally immutable; `changes` is written after execution. The next
step's `state` is `merge(currentState, changes)`. This immutability enables checkpointing, `Fork`, `flow.Retry` and
crash recovery.

**A task's output is its `changes`, never the state map - the public API must not offer a raw-state write.**
The engine reads back only `changes`, so a write into `state` alone (marshal a struct into it, tracking nothing)
is never persisted. Such a method reads as the natural write-side twin of `Parse` - `Parse(&order)` / mutate /
write - and the result is **silent, inconsistent data loss**: `processStep` sees an empty `changes` and persists
the *prior* attempt's, so the write never reaches the next step's `state` nor `final_state`. A task writes with `Set` and the typed setters. `RawFlow.SetRawState` is the engine's own seeding
path, not task-facing.

**A task writes field by field; do not add a typed-struct writer** (the write-side twin of `Parse`). Marshalling
the struct decides which fields are written, so an `omitzero`/`omitempty` field left at zero is never written and
a task cannot reset it to `false`, `0` or nil; a host's generated wrappers write each output with `Set`. Nor may a
writer diff against a snapshot: a diff drops a write whose value happens to equal what the field held, and in a
branch that write is the branch's value - `total` 5 under `add` over an inherited 5 never reaches the fan-in.

**A step's runs compose:** on `flow.Retry()`, a host's `flow.Redeliver()`, a resumed `Interrupt` or a `Subgraph`
re-entry, the re-dispatched carrier's view is `state` with the earlier runs' `changes` applied, and its `changes` are
seeded with them, so the run's writes compose onto theirs (a later write replaces, an addition extends) and the
carrier returns the step's WHOLE changes. The engine persists them as they are. **Never compose the earlier runs'
changes onto the carrier's returned changes again**: an addition composed twice extends the field twice, which a
replay (whose carrier is the recorded changes) makes visible at once - pinned by the `reduced` case of
`TestOrphanSweep_ReplaysSlowWorkersStep`. `Resume` does **not** mutate `state`: it writes the caller's data to
`resume_data`, which `flow.Interrupt` returns on re-dispatch.

**A write replaces the field, whatever its reducer; a reducer acts only where branches meet.** A field's reducer
combines the values a cohort's branches hand their fan-in, and `Continue`'s `additionalState` with the final state it
continues (`engine/CLAUDE.md`, "Fan-in"). Everywhere else - a successor's state, a re-run's view, the final state's
tails, an interrupted Snapshot - a step's `changes` apply onto its input as plain values (`State.Apply`). So a task
that accumulates (an agent loop) reads the field, appends and writes it back, on a field with or without a reducer;
and inside a fan-out branch a task writes the branch's own value, which the fan-in combines. **A branch that writes back
the value it was handed counts it once per branch at the fan-in** - documented as the anti-pattern, not detected: the
engine cannot tell a branch's own value from one it copied. Pinned by `fixtures/reducehandoffflow_test.go` (a write
replaces; a read-append-write accumulates) and `fixtures/terminalreducerflow_test.go` (padding does not change the
outcome).

The rule was chosen over two others; do not re-propose them without new evidence:
- **Every write to a reduced field a contribution, folded at every hand-off** (LangGraph's model). A task's habit then
  differs from every other field's - a read-append-write counts the history twice - and a fan-in must read every step
  of every branch, since each step's `changes` hold only its own contribution: O(steps) where the last steps give
  O(branches). It also needs an `Overwrite` to reset a reduced field, which has no meaning inside a branch.
- **A branch's whole output as its contribution, with no record of what it wrote.** One level of `append` over base
  `[a]`, with branches writing `x` and `y`, gives `[a, x, a, y]`: every branch carries the base. The fan-in takes only
  the fields a branch wrote (`lineage_changes`), and a fan-in inside a branch folds onto what its branch wrote, never
  onto a value it inherited - the one place the engine itself would carry a base back.

**The carrier (`flow.go`): every write lands in both `changes` and the view, as the value written.** `Set` writes the
encoded bytes into both; a `Set` of a nil or a nil pointer and `Del` write a null into `changes` and remove the field
from the view, whatever its reducer. **A nil slice or map is an empty one**, `[]` or `{}`, as `encoding/json/v2`
writes it: a task that collected nothing sets the field, and only a null deletes it. The carrier holds no reducers
and none crosses the wire: no write depends on one. **Do not give a nil `Set` on a field a reducer combines a meaning
of its own** (recording nothing, say): the rule needs the graph's reducers on every carrier, and a remote host's
`null` deletes the field regardless, so Go and remote tasks would disagree. Two traps, each pinned:

- **Routing reads the ENGINE's apply, never the carrier's returned view** (`evaluateTransitions` takes the
  successor base). A remote task is untrusted and may compute its view differently.
- **A value in no row is never anchored at the step that made it**: a fan-in's fold, and a list a step extended by an
  addition. Under `append`, or for an addition, the engine stores it as a list of the rows holding its elements;
  otherwise inline in the successor's state (`engine/CLAUDE.md`, "A fold's result is in no row"). Never assume
  `reduce(nil, d) == d` - false for `append` of a single value and for `union` with duplicates.

**A stored null is a delete, and a materialized state holds no deletes.** `State.Apply` enacts it. A null reaches
`changes` from `Del`, from a nil `Set` and from a remote host, a delete whatever the field. Folded - at a fan-in, or
from `Continue`'s `additionalState` - a null is no value: it deletes a field with no reducer, and a field a reducer
combines keeps what it held. `isCleared` therefore still recognizes both null spellings (a Go-nil `jsontext.Value`
and the bytes `null`).

**Inside a fan-out branch, deleting a field a reducer combines withdraws the branch's value**: the fan-in folds the
other branches onto what the field held, and nothing a branch does removes that. A field with no reducer may be deleted
in a branch, and the delete takes its place in branch order. Pinned by `fixtures/reducerdeleteflow_test.go`.

### State field names (`fieldname.go`)

A state field name is an ASCII letter or underscore, then ASCII letters, digits, `_` or `-`
(`IsValidFieldName`). One rule for every name: graph declarations, caller state at the door (a 400 from
`Create`/`Run`/`Continue`/`Fork`, `checkFieldNames` in the engine), a subgraph's `in` (`flow.Subgraph`'s error),
a task's writes, and a remote host's result (`checkChanges`). Resume data and interrupt payloads are not state, so
they are not checked.

- **Every `Flow` writer PANICS on a bad name** (`mustBeFieldName`), and `Clear` with it through `Del`. A bad name
  is a typo in the task's code, and `Set`'s error is routinely ignored (`flow.Set("result", result)`), so an
  error would drop the write silently. The panic takes the typed getters' route (below). `Changes` returns an
  error instead: it is a value type the engine composes, not task-facing.
- **ASCII only.** Loosening the rule later is additive; tightening it breaks callers. Non-ASCII names also meet
  Unicode normalization (`é` as one code point or two is two JSON keys) and cannot be referenced by `when`.
- **No dots.** `boolexp` flattens nested state into dotted keys, so a top-level `a.b` collides with
  `{"a": {"b": ...}}`; dots are also the natural spelling of any future nested declaration.
- **No other punctuation.** `!`/`+` are the `changes` suffixes, `[`, `]` and space are state-ref item-ref
  syntax, and the rest is `boolexp` operator syntax.
- **A hyphenated name cannot be referenced from `when`**: `boolexp`'s identifier is `^\w+(\.\w+)*$`. Do not
  extend `boolexp` to accept `-` without deciding how a future arithmetic `a-b` would parse (CSS `calc()` requires
  spaces around a binary minus), and do not convert `-` to `_` before evaluation (`line-item` and `line_item`
  collide, and the expression needs a literal-aware rewrite).

Pinned by `TestIsValidFieldName`, `TestFlow_InvalidNamePanicsInEveryWriter`, `TestChanges_RemoteResultIsChecked`
and `fixtures/fieldnameflow_test.go`.

### `Changes` is ONE JSON object: a write under its name, an addition under `name+`

`Changes.MarshalJSON` writes each write under the field's name, a delete as a null, and an addition under `name+`
(`AdditionSuffix`). That one object is the `changes` column, the carrier's `changes` wire field, and a remote host's
result. `State`'s JSON stays plain data.

- **The suffix can never be part of a field name**: `+` is outside the name rule ("State field names" above), so
  `x+` is never a field, only the addition spelling of `x`. A remote host can still send `x++`, which decodes as an
  addition to the invalid `x+`; `checkChanges` fails the step.
- **Every reader of a `changes` column decodes it as `Changes`** (`changesOf` in the engine). A plain `State`
  decode reads `name+` as a field of its own. The state-refs anchor lookup is the one exception, reading the raw
  object and trying `field+` before `field` for a list entry. `FlowStep.Changes` stays a `State`, showing an addition
  as the whole value the task wrote and a delete as a null.

### An addition: `name+`, the elements a list gained

`Changes` holds a second kind, written under `name+`: the elements appended to the array the field held in the step's
input. Only the engine records one (`recordAdditions`, before storing a step's changes): a write whose new value
begins with the whole input array, whatever the field's reducer, on the trunk and in a branch. So a loop that rewrites
a growing list each step stores each element once. Applying the Changes onto that input gives the value written.

- **It is relative to the step's OWN input**, so it is correct only where a step's changes are applied onto its own
  state - and every apply is: the successor base, a re-run's view, the final state's tails, a fan-in's spawn base,
  and a branch's last step at its fan-in, whose `changes` apply onto its own `state` before the fold. Never apply a
  step's changes onto another step's state.
- **Compose:** a later write drops it; a later addition joins it; an addition onto an earlier write extends that
  write (`Changes.add`). `Apply` appends it to the field's current value.
- **`+` is outside the name rule**, and the anchor lookup probes `field+` only for a list entry reading the changes
  column - a whole-field ref never resolves to the elements a step gained.
- **It reaches a task only on a re-run** (retry, resume, subgraph return), in the earlier runs' changes the carrier
  is seeded with; the task's own `Set` replaces it. Elements compare by bytes, else by canonical form (the
  engine's `sameElement`), since another writer orders, spaces and escapes what it encodes in its own way; a number
  spelled two ways, or a task that does not round-trip elements faithfully, gets no addition, and nothing depends on getting one. Pinned by `TestRecordAdditions`
  (engine) and `TestChanges_AdditionsApplyAndCompose`.

`Graph.Validate` rejects a reducer name that is not one of the `Reducer` constants, so a misspelled reducer fails
at `Create` rather than at the first fold.

**forEach element injection:** the current element is injected into `state` only (under `as`), not `changes`, so it is
available to the task but does not participate in fan-in merge.

### `State` stores every value as JSON, and decodes only what is read

`State` wraps `map[string]jsontext.Value` in a struct. A field is held as its JSON encoding and decoded
only when something reads it. A step's `state` is a full input snapshot, so most fields on most steps are
carried rather than read, and decoding a carried field costs several times its byte length for the whole
duration of the host call - the phase where a worker holds no connection and the crew may grow to thousands.

**Measured.** Interleaved 3-rep A/B per row, alternating binaries against one database, structured 64KB
payload, 200ms tasks, concurrency 16:

| shape | carriers in flight | heap mean, decoded -> JSON-stored | heap peak |
|---|---|---|---|
| linear, D=6 | 14 | 32.2 -> 26.6 MB (**-18%**) | 52.2 -> 47.0 MB (-10%) |
| fan-out, width 16 | 83 | 98.8 -> 27.8 MB (**-72%**) | 194.7 -> 49.8 MB (-74%) |
| fan-out, width 64 | 131 | 281.2 -> 21.7 MB (**-92%**) | 521.9 -> 36.4 MB (-93%) |

**Read the columns, not the percentages: the stored-as-JSON arm is FLAT (26.6 / 27.8 / 21.7 MB) while the
decoded arm grows with the carrier count.** The N-carriers multiplier is not reduced, it is GONE - which is
why the percentage climbs with width rather than settling. A decoded width-64 fan-out peaked at **522 MB**
for one replica on one workload; that is the ceiling this removes.

**Throughput is not measurable on this rig and must not be quoted.** It tracks RTT (rho ~ -0.90, see
`bench/CLAUDE.md`): across arms, every apparent win or loss lined up with an RTT difference, and comparing
only the RTT-matched reps leaves everything inside noise.

### Why the storage is UNIFORM rather than either-or

Every field is held as JSON; there is no per-field choice between a decoded Go value and JSON. **Do not add a
decoded slot beside the JSON one.** A per-field either-or representation measures the same - the
carried-payload win is captured once carried fields are not decoded, and an RTT-matched A/B between the two
came out within noise on heap and throughput - so uniformity is chosen for what it removes:

- **Every extra null spelling is one more for a cleared-check to miss.** A null value already has two: a Go
  nil `jsontext.Value` and the bytes `null` (a `Set(k, nil)`, or a value read back from a column).
  `encoding/json/v2` encodes a nil `jsontext.Value` as `null`, so both persist as one value, and `isCleared`
  recognizes both. A decoded slot adds a third (a nil `any`). A cleared-check that misses any spelling makes a
  null read back from a column stop meaning "nothing" - `Has` reports the field present, nothing logs.
- **No branch to get wrong.** With one representation no reader has to ask "is this one decoded or not",
  so no path can answer it wrongly.
- **Reads and writes each do one codec pass.** `Get` only unmarshals and `Set` only marshals; a decoded slot
  makes `Get` marshal-then-unmarshal and `Set` marshal-then-decode.

The price is stated plainly in the godoc because callers feel it: **the Go type is not preserved by a
store.** JSON has one number type, so a value stored as an `int` and read into an `any` comes back a
`float64`. A typed getter (`GetInt`, ...) or `Get` with a typed target returns the type asked for; only an
untyped read is float64-domain. This is a deliberate trade of that intuition for the memory above, and it
is why some tests assert `float64` where a reader might expect `int`.

**`State.Names` yields names only; do not add a name/value iterator.** Yielding values means materializing
every one, and a field held as JSON is decoded to be yielded, so a loop that reads two fields out of forty pays
the decode for all forty - the cost this type exists to avoid. Iterating names is free and the reads stay
explicit; `Parse` into a `map[string]any` is the escape hatch, visible at the call site.

### The constraints that hold this up

1. **JSON storage normalizes the Go TYPE - not byte order.** `Set` stores a value as its JSON, so a struct contributed
   by a caller comes back from any untyped read as `map[string]any`/`float64`, exactly as a column read does, and a
   fold sees one element whether a caller's struct or a stored object holds it. Key ORDER is not part of it: `union`
   canonicalizes what it compares. Pinned by `TestState_SetNormalizesGoType`. `NewState` holds every field as JSON
   too: its variadic pairs go through `Set`, and a single map/struct argument is marshalled once and split shallowly
   into fields, each kept as the encoder wrote it.
2. **`[]byte` and `jsontext.Value` are distinguished by TYPE, not by method name.** `Set` stores a
   `[]byte` base64-encoded (right for binary) and a `jsontext.Value` as JSON. `SetJSON`/`GetJSON` are the
   explicit pair, typed on `jsontext.Value` so the compiler keeps a call site honest. `SetJSON` does not
   validate and returns nothing - a method with no error return cannot be reporting one; `Set` validates a
   `jsontext.Value` and can tell you. **`Set` COPIES a `jsontext.Value` (the decode into it); `SetJSON` keeps the
   caller's slice.** A stored value is shared by `Clone` and every fan-out branch on the strength of being
   immutable, so a caller reusing its buffer after `Set` must not be able to rewrite it (pinned by
   `TestState_SetCopiesRawMessage`); `SetJSON` is for bytes the caller hands over for good.
3. **A combining reducer folds the JSON itself, a cohort in ONE pass** (`foldRaw`). `ApplyAll` collects each field's
   contributions and folds them once at the end; it never folds per member, where a growing list or object would be
   rebuilt for each - quadratic in a wide fan-in, inside its transaction. The replace path (the default, and the
   overwhelming majority of fields) moves bytes.
   **No fold decodes into an `any`, and none may:** that rounds an integer past 2^53, and costs time and allocation in
   proportion to the accumulated history on every fold. `append` and `concat` splice bytes (`appendRaw`, also an
   addition's extend, and `concatRaw`); `union` and `merge` split one level and keep each element's or entry's literals;
   `add`, `min` and `max` read number literals, `and` and `or` the literals `true` and `false`. `BenchmarkFold_*`
   measures them. Pinned by `TestAppendRaw_EqualsTheDecodingFold` and `TestConcatRaw_EqualsTheDecodingFold` (every
   input shape, escapes and another encoder's whitespace included), `TestUnion_ComparesElementsByValue` and
   `TestFoldRaw_TakesOnlyOneValueOfItsKind`. **The splices trust their input to be well-formed** (`SetJSON`'s
   contract, stated on `ApplyAll`): a malformed base such as `[1] [2]` splices into malformed JSON with no error. Do
   not add a validity check on this path, and do not settle for a first/last-byte check - `[1] [2]` passes it; only a
   full scan catches it.
   `Apply` is `ApplyAll` of one member with no reducers, so there is one fold to keep correct. Pinned by
   `TestState_ApplyAllMatchesPerMember`, which asserts the one-pass and per-member results are byte-identical, so
   the optimization can never quietly change a fan-in outcome. **On a reducer error the receiver is left partly
   merged and must be discarded** - every caller propagates the error and drops the state, so nothing restores a
   consistent partial result.
4. **Reads do not memoize.** Decoding on read and writing the result back would make a READ a map write, and
   a `State` is read concurrently in at least one place (baggage on a context), where that is an
   unrecoverable runtime **throw** `errors.CatchPanic` cannot contain. Two reads of a field therefore yield
   independent values, which is also what makes sharing one stored value across fan-out branches safe.
5. **`Has` and `IsDeleted` are different questions.** `Has` = present and holding a value; `IsDeleted` =
   present as a null. A stored delete is the place the difference is observable. Whether a STEP rewrote a field is
   `Changes.Mentions` - a write or an addition, a delete included - which is what the state-refs mint needs; `Has`
   alone would carry a deleted field's ref forward.

**Stored bytes are NOT canonical, and nothing compares them as they are.** `Set` keeps what the encoder writes, a
`jsontext.Value` and `SetJSON` keep the caller's bytes as given, and a remote host's changes keep its encoder's
spelling. A comparison canonicalizes a copy of both sides just in time (`jsontext.Value.Canonicalize`, which rewrites
its receiver's bytes in place, so never a stored slice): `union` by `unionKeyRaw`, and the engine's `sameElement`. The
two differ on numbers on purpose: `union` compares them by value, while `sameElement` compares them as written, since
there a false match would replace what the task wrote. Both pass `CanonicalizeRawInts(false)`; without it an integer
past 2^53 is rounded and two ids match.

**A blob payload cannot measure any of this.** A JSON string decodes to a Go string of about the same size,
so an opaque payload expands ~1x and a measurement taken with one reads flat however state is represented.
Structured data is where the expansion lives: 800 small records (50.3KB of JSON) occupy 340.7KB decoded -
**6.8x** - because every element costs an interface, a boxed float64 and a map entry. Element count drives
it, not byte count. See the carry payload's comment in `bench/workloads.go`.

### Untyped reads are float64-domain; integers beyond 2^53 are a KNOWN, UNGUARDED punt

**Invariant: an untyped reader sees every number as a `float64`; storage keeps the literal.** State, baggage
and payloads are `State` values held as JSON, and the decoder reads a JSON number into a **`float64`**
whenever the target is an `any` - exact for integers only up to **2^53**. So every untyped reader - `Get` into an
`any`, `Parse` into a map - treats numbers as `float64` without qualification, while the stored bytes keep the
literal that was written (see "Storage is exact" below). That includes a value dwarf derives: an `add` fold of
integers is exact at any magnitude, so a sum past 2^53 is stored exactly and reads rounded through an untyped
reader (exactly through `GetInt`, within int64). Do **not** "fix"
the read side with a decode that keeps the literal: it changes the Go type every state-map reader sees
(`outcome.State["x"].(float64)` stops matching for an integral value; JSON has one number type, so no scheme
preserves the writer's Go type through the database), needs a reflect-walker for caller-supplied targets, and
buys exactness for a value an author can carry losslessly as a string anyway.

**One *external/authored* value is NOT guarded - a deliberate, backlogged punt.** Nothing on the write side
checks it: not `Flow.Set`/`set`/`Interrupt`/`Subgraph`, and not the engine's `Create`/`Continue`/`Fork`/`resume`
ingress. It fails *silently*, which is why the punt is a real exposure to revisit, not a non-issue:

- **Integer beyond ±2^53.** A read into an `any` comes back **rounded** (`1234567890123456789` ->
  `1234567890123456800`), so a task that reads one acts on the wrong number and nothing errors. Only
  **integer-shaped** literals are affected - a fractional/exponent number is float64-domain at any magnitude
  (`1e300` is fine). **Workaround: carry a large id as a string** (the `id_str` pattern 64-bit-id APIs
  already publish).

  **Storage is exact, carried and folded alike.** Raw field storage means a carried field is never decoded, so it
  round-trips exactly into the next step's `state`, `final_state`, a `Fork` and a `Continue`; a read does not
  memoize, so even reading one leaves storage exact; and every dialect stores the bytes as written
  (`internal/migrations/CLAUDE.md`). A JSON column type would not: MySQL's `JSON` stores an integer outside its
  64-bit range as a double (`12345678901234567890123` -> `1.2345678901234568e22`). **Do not decode carried fields at
  dispatch:** that stores `...800` from the first hop onward. A forEach decodes nothing either: it splits its source
  into raw elements (`engine/transitions.go`). A fold keeps it too: `add`/`min`/`max` fold integer literals in
  arbitrary precision (`numberApply`; a fraction or exponent folds in float64, as an untyped reader sees it),
  `min`/`max` keep the winning literal, and the other reducers keep each element's bytes. **`union` compares numbers
  by value, never by literal** (`unionKeyRaw`, the element's canonical JSON): writers spell a number differently -
  Go writes `1e-7`, Python `1e-07` - so the same value from two writers would land twice. `1`, `1.0` and `1e0` are
  one element, while an integer literal keeps its digits, so two ids past 2^53 stay two. The cost of keeping them:
  an integer written in full at 1e21 or above does not match its exponent form. **Canonicalizing clamps a number
  past the float64 range**, so an element holding one is keyed with its numbers as written; without that `1e400` and
  `1e500` are one element, and one is lost. Pinned by `TestState_FoldsKeepNumbersExact`.

  Two consequences worth holding. **The rounding is per-READER, not per-field**: a plain `Get` into an `any`
  (and `Parse` into a map) rounds, while `GetInt` does not - it unmarshals
  straight into an `int`, which is exact at any int64 magnitude - and neither does a `when` expression: it
  compares a >2^53 id as an integer rather than through a float64 (`boolexp` v1.2+ normalizes a JSON
  integer literal to an exact `int64` instead of decoding it through `float64`).
- **Not part of the punt: what a strict JSON encoder refuses.** Invalid UTF-8, a lone surrogate's escape and a
  duplicate member name fail the `Set`, and so the task, with the field's name (`marshalField`), and any that
  `SetJSON` let through fails the engine's own encode (`engine/CLAUDE.md`, "What one column can store"). A `\u0000`
  escape is stored as written.

If a 2^53 guard is ever added, it must run on the RAW marshaled bytes *before* the decode (the decode rounds
a >2^53 integer to `float64`, so checking the decoded value is too late) and must NOT re-check the engine's own
derived sums (a legitimate `ReducerAdd` result past 2^53 marshals integer-shaped and would be falsely rejected).

### The typed getters panic on a type mismatch (and that is the safe option here)

`GetString`/`GetInt`/`GetFloat`/`GetBool`/`GetDuration`/`GetStrings` **panic** when the key holds a value of the
wrong type (the typed getters on `State` in `state.go` delegate to `Get` and `panic(errors.Trace(err))` on its
error; `Flow`'s getters forward to them). **Do not discard that error and return the zero value:** it makes
*absent*, *cleared*, and *wrong-typed* indistinguishable, and the zero value is an actively dangerous answer -
`GetInt("retryAfter")` over a `1.5` (a fractional number from an upstream task, a host's `initialState`, or
`ReducerAdd`) reads as `0`, and the task builds a zero-delay retry loop against its downstream. `Has` returns
`true`, so the usual guard does not help.

Panicking is the right disposition *because of the engine's panic isolation*, not despite it: `ExecuteTask` is
wrapped in `errors.CatchPanic` at the call boundary, so the panic becomes the call's error and takes the normal
disposition - routed to `onError` if the graph has one, else `failStep` - with a stack trace attached. It is a
clean, immediate, correctly-attributed step failure, not a crash. (This is the *boundary* catch, which releases
the lease; the coarse worker-loop catch would have wedged the step. See "Host-call panic isolation" in
`engine/CLAUDE.md`.)

The rejected alternative was two-valued getters (`(T, error)`). `f.GetString("x")` is used inline everywhere
(conditions, arguments, struct literals), so it would force a temp var at every call site and the realistic
outcome is `v, _ := f.GetInt(…)` - the same silent zero with more ceremony. **`Get(key, target) (ok, err)` already is
the two-valued form**, and is the documented escape hatch for a task that wants to *handle* a mistyped field.

Absent and cleared keys are **not** a mismatch - they still yield the zero value, so the optional-field idiom is
untouched. Only the typed getters panic; the engine's own `when`-expression evaluation does not go through them.
Pinned by `TestFlow_TypedGetterPanicsOnTypeMismatch` (workflow) and
`fixtures/panicflow_test.go` (end-to-end: a mistyped read fails the step and routes to `onError`, and the task is
proven not to have proceeded past the read).

### The `Flow` carrier is single-owner and carries no lock

A task owns its `Flow` exclusively for its execution; `Flow` is a bare struct holding a `State` and a `Changes`
(`state` and `changes`, references to maps) with no mutex, and **deliberately so** - a mutex would paper over a misuse pattern (concurrent writes with
no defined ordering) rather than prevent it, and the carrier is single-owner by design.

The failure mode is why this is documented rather than merely implied: two goroutines writing a `Flow`
trip the Go runtime's concurrent-map-write detector, which is a **`throw`, not a panic**. `errors.CatchPanic`
around `ExecuteTask` (the host-call panic isolation) **cannot recover it**, so one task fanning out
internally with an errgroup and writing results straight back to the `Flow` takes down the whole replica and
every unrelated in-flight flow on it. The godoc on `Flow` (and the package doc) says so, with the
collect-then-write-from-one-goroutine pattern spelled out. Parallelizing across *steps* (a `forEach`
transition, one `Flow` per branch) is the first-class answer.

**The zero `Flow` is writable.** Every write path (`write`, `Set`'s plain path) and `Flow.UnmarshalJSON` call
`ready`, which creates both maps, since the setters write to both and a nil map panics. A write path that skips
it panics on the zero value while its siblings work (`TestFlow_ZeroValueTakesEveryWrite`).

### The carrier's wire format (`carriers.go`)

Everything that turns a `Flow` into JSON and back lives in `carriers.go`: the wire struct (`flowJSON`), the version
rules, the duration conversion, the `Flow`'s own `MarshalJSON`/`UnmarshalJSON`, and the two direction views,
`RequestCarrier` and `ResultCarrier`.

- **The `Flow`'s own `MarshalJSON`/`UnmarshalJSON` are the wire format**, every field both ways, and stay valid for
  good: a host may carry the flow with the default `json` package, and one known host does. So
  the version check and the duration encoding live there, on the path nothing can skip.
- **The views are an optimization over the same field names**, each direction's fields and no others, so they add
  nothing to the frozen format. `RequestCarrier`'s decode clears the control signals (a request cannot arm one);
  `ResultCarrier`'s decode sets only the changes and signals, leaving the host's state, keys and attempt.
  They return the exported `Carrier` interface holding a pointer, because `json.Unmarshal` refuses a non-pointer.
- **The trust boundary is what the engine READS, not how a reply is decoded.** After `ExecuteTask` the engine reads
  only `RawChanges()` and the `...Requested` signals (`d.result` in `engine/dispatch.go`); routing folds onto its own
  input, reducers come from the graph, `attempt` from the step row. A host decoding a reply with the default
  `UnmarshalJSON` puts a forged state on the carrier, and nothing reads it. **Do not start reading anything else off
  the returned carrier** - `fixtures/carrierwireflow_test.go`'s `forged` mode (a reply forging state, attempt and
  keys) pins that the outcome cannot tell.

**dwarf's JSON types encode through `MarshalJSONTo` and decode through `UnmarshalJSONFrom`** (`State`, `Changes`,
`Graph`, `FlowOptions`, `ShardSummary`, the carriers). Encoding takes the caller's options, so a host on
`encoding/json` gets that package's bytes - sorted names, HTML escaped - and one on `encoding/json/v2` gets its own.
Only `wireOptions` are held back, so a caller that writes numbers as strings does not put a string in `v`. Decoding
takes none of the caller's options: `decodeStrict` reads the value whole and decodes it on its own. **Do not decode
it with `json.UnmarshalDecode` and stricter options:** a caller on `encoding/json` then gets `object keyspace is in
an invalid state` in place of the error, its status with it. **Decoding into what a value already holds merges**, in
v2 for an `any` too, so `FlowOptions`' baggage decodes into a fresh one: merged, one caller's identity would keep
another's claims. `State.Get` and `Parse` do merge, as `json.Unmarshal` does, since a caller fills a target with
defaults first; do not clear the target for one type only. `MarshalJSON` and `UnmarshalJSON` stay for a caller that
holds bytes, the engine's column reads among them, which take an empty payload as an empty State. A value's own
encoding (`Set`, `NewState`) sorts names (`storedOptions`): a task that decodes a list and sets it again must spell
it as it was handed, or `recordAdditions` misses its byte compare and canonicalizes the whole history at every step.
Elsewhere names are in no order, so a comparison of stored bytes, a test's included, canonicalizes first. Pinned by
`workflow/jsoncallers_test.go`, `TestCarrierGolden_Decode`, `TestCarriers_ACallerOnV1GetsItsForm` and
`TestState_SetSpellsAValueOneWay`.

**The version, `v`.** `CarrierVersion` is 1. Every encoding writes `v`; every decode checks it:
- **Missing: refused (400). Do not default a missing `v` to 1.** A body without `v` is an older sender's, whose
  durations are integer nanoseconds under `sleepDuration`, `backoffInitialDelay` and `backoffMaxDelay` - names
  Go's decoder ignores without a word, so read as v1 its sleep and backoff would vanish. Measured: a body carrying
  `"retry": true` and the old `backoffInitialDelay` re-ran its task 4.7 million times in 15 minutes.
- **Not a positive integer: refused (400). Newer than `CarrierVersion`: refused (501), naming both versions.**
  501 matches the engine's own "data in a newer format than this replica reads".
- **Older and still read: accepted.** N reads 1..N, as `payload_ver` does.
- **A Flow encodes in the version it was decoded with, or the newest if never decoded** (`carrierVersion`, never
  persisted). So a task server replies in its request's version and an older engine can read the reply, which
  makes "task servers first, then the engine" a clean rollout. The echo is in `Flow` itself, not only in
  `ResultCarrier`, because a task server may reply with the default encoder. `ResultCarrier`'s decode does not
  record the reply's version: the host's Flow is the engine's and stays in the newest format.
- **Introducing v2:** bump `CarrierVersion`; make every encoder write the old form for a Flow whose
  `carrierVersion` is older, failing the encode, naming the feature, when the task used something the old version
  cannot carry (never dropping it); keep every decoder reading 1..N; add golden files at both versions.

**Durations are whole milliseconds** (`sleepMillis`, `backoffInitialDelayMillis`, `backoffMaxDelayMillis`): the
engine schedules at millisecond resolution (`d.sleep.Milliseconds()`), so a finer unit carries nothing it reads,
and an integer millisecond is exact in every language (JavaScript loses integer precision past 2^53 - ~104 days in
nanoseconds, ~285,000 years in milliseconds). A sleep is truncated, as the engine truncates it. **A backoff delay is
rounded UP (`millisRoundedUp`), never truncated:** the engine truncates the delay it computes for an attempt, not
the base, so a truncated 500µs base would arrive as 0, which no multiplier grows, and the retry would run back to
back where in process it backs off to a minute. Decoding saturates at the `Duration`'s range rather than
overflowing. Timestamps stay RFC 3339 strings. Field names are case-sensitive, to Go's decoder too.

**A subgraph's error is a JSON object, never a string holding one.** `subgraphError` is the child's
`errors.TracedError` as its own JSON methods write it: `error` (the message), `statusCode`, `trace`, and its
properties as keys beside them - the cancellation marker that makes `IsCancelled` true for a cancelled child is one.
A string of that JSON made a receiver in another language decode twice and copy a Go library's format to read it.
It carries no stack: `SetSubgraphResolution` drops it, as the engine's stored copy already has (`deliveredError`), so
no Go frame reaches the wire. The engine decodes the `subgraph_error` column into the object at the claim
(`subgraphErrorOf`); `Subgraph` hands the task a copy, so a task that traces the error leaves the carrier's as
delivered. Pinned by the `subgraph_returned` golden files.

**A `time.Duration` in state is an integer number of nanoseconds; a duration under a key dwarf names is an integer
number of milliseconds, the key ending `Millis`.** State holds what Go's encoder writes, so `Set`, `SetDuration`, a
struct's field and a Create's initial state all agree, and so does a host that passes its own JSON input into state.
The keys dwarf names are the carrier's three, `FlowOptions`' `timeBudgetMillis` and `ShardSummary`'s `latencyMillis`
(each Go field tagged `json:"-"` and written by the type's own JSON methods): do not move them to nanoseconds, since
a JavaScript reader rounds an integer past 2^53, ~104 days in nanoseconds, which a flow's sleep can pass. Do not add
fractional seconds or a `"1.5s"` string in either place: an integer is what `add`/`min`/`max` fold and a `when`
expression compares. Rounding of the `Millis` keys follows what a zero would mean: a latency rounds to the nearest
millisecond; a time budget, like a backoff base, rounds a positive fraction up, because its zero means the engine's
default. Pinned by `TestState_DurationIsNanoseconds`, `TestState_DurationsFold`,
`TestFlowOptions_JSONTimeBudgetIsMilliseconds` and `engine`'s `TestShardSummary_JSONLatencyIsMilliseconds`.

**The golden files under `testdata/carrier` are the conformance fixtures** (`carriers_test.go`): each direction for
a task that writes and for each control signal, the bodies every decoder refuses (`refused.json`), and each
reducer's fold (`reducers.json`). Each body is also decoded with its form's decoder and re-encoded, which must give
the same bytes (`TestCarrierGolden_Decode`), so a field a decoder drops fails there; the request bodies hold the
state as the engine sends it, with the earlier runs' changes folded in. Regenerate with
`go test ./workflow -run 'TestCarrierGolden|TestReducerGolden' -update` and review the diff as a wire change: after
v1.0, a change to an existing file is a breaking change and needs a new `CarrierVersion`. A carrier implementation
in another language reads the same files.

### Task-Initiated Control Signals

Tasks signal the engine via control methods on the `Flow` carrier (distinct from the operations above):

- **`flow.Retry(initialDelay, delayMultiplier, maxIntervalDelay, jitter, giveUpAfter) (yield bool, err error)`** - re-execute
  this task with exponential backoff: `yield` true (task returns `nil`) while the retry is within its bound, else
  `yield` false and a nil `err` (task returns its own error). It has `Interrupt`'s and `Subgraph`'s shape on purpose, so
  every signal that hands control back reads `if yield, err := ...; yield || err != nil { return err }`. The check is
  made client-side in `Retry`; the engine only consumes the backoff shape. `Retry` refuses a negative delay or cap,
  a negative, NaN or infinite multiplier, and a jitter outside 0 to 1 with a 400 naming the argument, never a bare
  `false`: a `false` sends the task to return its downstream's error, hiding the bug in its arguments. A remote host's
  carrier is not bound by that, so the engine fails a step whose retry delay comes out negative
  (`TestRetry_NegativeDelayFailsTheStep`), and `backoffDelay` saturates at the largest `Duration`.
  - **`giveUpAfter` bounds the TOTAL BACKOFF - the delays `Retry` itself asks for - and nothing else. This is a
    design decision; do not move it onto the clock.** `Retry` stops yielding once the delays of attempts
    `0..Attempt()`, the next included, would sum past `giveUpAfter`, computed from the call's own arguments.
    - *Not the clock* (time since `StepCreatedAt`). The engine cannot promise when an attempt runs: a step can
      wait behind higher-priority bands, a loaded fleet or an absent worker, and that time, the attempts' run time
      and earlier sleeps would all use up retries the task asked for. Measured: a clock-based horizon gave up at
      attempt 0 against a loaded SQL Server.
    - *Not the run's `Sleep`*, whichever is called first, although the engine waits Sleep + backoff. A Sleep is
      the task's explicit wait (a provider's Retry-After, say), which it could have clamped and chose not to; the
      bound is for the retry. Do not count it, and do not fail a step whose Sleep plus backoff passes the bound.
    - A task that wants its sleeps, or wall time, bounded too keeps its own budget (a state field) and gates
      `Retry` on it.
    - *Do not store the total of the delays already asked for* (a column on the step, checked in place of recomputing
      it). It would serve only a caller whose arguments vary between calls, such as one passing a provider's
      `Retry-After` as `initialDelay`, for whom the recomputed total is wrong: a long one after several short ones
      counts as if every wait had been long. Such a wait belongs in a `Sleep`, which is added to the backoff and not
      counted, so the arguments stay the same; the godoc says so. A column would add two counters with reset points of
      their own, as `attempt` and `redeliveries` have, to every step.
    - Consequence: a zero `initialDelay` never adds to the total, so immediate retries are bounded only by
      `Attempt()`. The public docs say so.
    - Compute the budget with one unrounded running product (`backoffFits`), folding constant and capped tails
      by division. Summing independently recomputed prefixes is quadratic in `Attempt()`; feeding rounded delays
      back into the product changes the per-attempt delays. Stop when decay truncates to zero nanoseconds.

    Pinned by `TestFlow_Retry` (a two-hour-old step still retries; the exact give-up attempt),
    `TestFlow_RetryHorizonIgnoresSleep` and `fixtures/retryhorizonflow_test.go` (gives up at exactly attempt 6).

  Pass `giveUpAfter <= 0` for unlimited; to bound by count instead, pass `0` and gate on `flow.Attempt()`. The step row
  is reused. The engine tracks `attempt` and computes the re-dispatch delay `min(initialDelay * delayMultiplier^attempt,
  maxIntervalDelay)`. The rewind keeps the attempt's whole changes and leaves `state` alone; the next attempt sees
  them applied and writes on from there ("A step's runs compose"), so a fan-in, which reads a branch's last step,
  takes what its attempts left. `flow.Retry`
  rewinds the step row in place (it is task-initiated, while the flow is still `running` - distinct from `Fork`, which
  clones a *terminal* flow into a new one). **A retry clears the park
  slot** (`interrupt_done`/`subgraph_done` -> 0, `resume_data`/`subgraph_result`/`subgraph_error` -> `'{}'`),
  so a retry after a resolved `flow.Subgraph` re-runs the child and after a resolved `flow.Interrupt` re-interrupts.
  **A retry of a step that launched a subgraph retires the prior attempt's child flow in the same transaction as the
  rewind** (`retireSubgraphChildren(stepID)`): the child and its subtree leave the caller's tree as a tree of their
  own, stamped for deletion, which the janitor deletes (`engine/CLAUDE.md`, "Denormalized root pointer"). The child is
  always *terminal* at retry time (the park resolves only on a terminal child), so this moves inert rows, not live
  work. Leaving it would make the execution DAG claim two paths (`X -> iter1 -> iter2 -> Y`) when the model is
  single-path, and let History assembly attach the discarded child's subtree to the caller. The retirement is
  **step-scoped** (only this caller's children). **The rewind is guarded on `status='running'`, and the retirement
  runs only if it fires:** a Terminate
  landing mid-task has the step taken back from its worker and preempted `terminated` before the task returns and
  arms the retry (or the orphan sweep's termination terminates it outright), so an
  unguarded rewind would revive the immutable terminated step to `pending` (with a far backoff `not_before` - a transient
  zombie the closed-flow check only clears minutes later) *and* retire the now-closed tree's children (inert, but
  belonging to a closed flow - an immutability violation). `processStep` therefore rewinds first under the guard and
  retires/re-dispatches only when it actually rewound a still-running step; a lost guard leaves the step terminated and
  returns. (A graceful `Cancel` does not interfere: it never rewinds
  or closes a step, and the rewound step it covers is preempted at its next claim.) This is the enforcement behind "`flow.Retry` rewinds
  a step in place but only while the flow is `running`" (see root "Closed flows are immutable"). Defense in depth:
  History's `loadSubgraphChildren` keeps only the latest child per caller step (`ORDER BY flow_id`, last row wins =
  highest `flow_id`), matching `completeSurgraphFlow`/wedge/`Continue`, so even a stray dangling child never renders. `flow.Retry` carries no condition - the task writes the retryable condition explicitly in the surrounding `if`
  (retry-on-any-error is usually wrong). To retry only on a timeout, gate on
  `errors.StatusCode(err) == http.StatusRequestTimeout`.
- **A step is what `Retry` repeats.** A task that retries after a resumed `Interrupt` asks its human again, and after
  a returned `Subgraph` runs a new child, whose steps have new keys, so a side effect in it happens again. The task
  that must not repeat them does the work that may need retrying in the next step. **Do not give the task a way to
  keep a resolved answer across its own `Retry`** (a keeping `Retry`, an `Unpark`, a task-side `Redeliver`): it makes
  `Retry` mean two things by what the step had resolved.
- **`flow.Redeliver(initialDelay, delayMultiplier, maxIntervalDelay, jitter, giveUpAfter) (yield bool, err error)`** - the
  HOST's, never a task's: send the step again later, as it stands, because the host could not deliver it (an absent
  worker, a lost reply). `Retry`'s arguments, backoff and client-side bound, counted by `Redeliveries()` instead of
  `Attempt()` (`Flow.backoff` is the one shared body). Where `Retry` starts the step over, `Redeliver` keeps what it
  resolved - resume data, a subgraph's result and child, a subgraph's error too - and `Attempt()`; both keep the
  run's writes. **Do not merge the two counters:** a Retry rewind resets `redeliveries`, and so does every write that
  resolves a park (Resume's leaf, the subgraph revive, the two subgraph-error deliveries), so a task's own retries and
  an outage before the step got its answer spend none of a host's horizon, where a count that mixes them gives a task
  that has retried itself many times no wait at all. Not "sleep": `Sleep` delays the next step. On the wire it reuses
  the backoff fields under its own `redeliver` flag, and `redeliveries` rides the request. Pinned by
  `TestFlow_Redeliver`, the `redeliver` golden files and `fixtures/redeliverflow_test.go`.
- **A task's `Redeliver` fails its step, through `ValidateResult`, which the host calls.** The carrier cannot tell a
  task's call from its host's, since both hold the one `*Flow`, but the host can: it redelivers only when it could
  not reach the task, so a `Redeliver` armed by a task that ran is the task's. `ValidateResult` returns a 400, which
  the host returns as the task's error: the step fails, or takes its `onError` handler, as for any task error.
  `hosts.Mux` calls it after the handler, `hosts.Remote` after decoding a reply; the `ResultCarrier` decode keeps
  reading `redeliver` so the check can see it. **It returns its own error even when the flow carries a
  cancellation**: a task that arms `Redeliver` has a bug, and its error is kept - on the step of the held caller that
  carries a cancellation, which takes the cancellation on its `onError` whatever it returns (`engine/CLAUDE.md`,
  "Cancel"). Do not return the flow's cancellation from it (the cancellation is a request-only field, which
  a host decoding the reply with the full `Flow.UnmarshalJSON` overwrites from the reply), and do not have the engine
  recognize its error to substitute one (an `errors.Is` match does not survive a hop over the wire).
  - **Two calls arm nothing, and so pass**: a Go task's `Redeliver` in a step of a cancelled flow returns the
    cancellation first, so that run ends cancelled, and one past its bound returns `(false, nil)`, after which the
    task returns its own error. Accepted (user, 2026-11-26: the pair is "rare and indicates a bug anyways", and
    either outcome is fine); the misuse shows on every other run. Do not add a "called" flag to close them.
  - **The check belongs to the layer that ran the task or decoded its reply.** A host that delegates to `Mux` or
    `Remote` must not check again: `Remote`'s own wait arms `Redeliver` on the same flow, and a second check reads
    it as the task's, turning every unreachable-server wait into a 400.

  Pinned by `TestValidateResult`, `redeliverflow_test.go`'s `a_task_that_calls_redeliver` and
  `a_checked_reply_that_redelivers_is_cancelled_keeping_its_error`, and `hosts`' `TestRemote_MapsReplies` (a raw reply,
  so a `Remote` without its own check fails it).
- **A cancelled flow cannot back off: `Retry` and `Redeliver` return its cancellation and arm nothing.** The engine
  sets it on the carrier (`RawFlow.SetCancellation`, the request's `cancelledError`, an error object as
  `subgraphError` is) for the one covered step it still runs, the subgraph caller revived after its child. A `Redeliver`
  keeps the child's result and so the exemption, so without this a caller its host keeps redelivering would run past
  the Cancel at every claim. The error is handed out as a copy, as `Subgraph`'s is. A host that arms one anyway, past
  the carrier's refusal, is the engine's to refuse: it honours no request of a held run (`engine/CLAUDE.md`, "A
  Redeliver re-pends the step as it stands"). Pinned by `TestFlow_RetryAndRedeliverReturnTheCancellation`, the `cancelled` golden files and
  `redeliverflow_test.go`'s `a_cancelled_caller_stops_redelivering` (a host that returns the cancellation, one that
  ignores it and runs the task, and one whose caller routes it to `onError`; each fails with the carrier left unset).
- **`jitter` is applied in the carrier, after the bound, and only shortens.** `Flow.backoff` checks `giveUpAfter` on the
  delays as asked for, then computes the delay of the run at hand, draws a shorter one, and records that as a constant
  backoff (multiplier 1). The engine and the wire format know nothing of it: the engine owns no backpressure policy
  ("Backpressure is the task's or host's job" in `engine/CLAUDE.md`), and a task server in another language draws its
  own. Steps failed in the same moment by a downstream's outage come due together on every round without it, as the crew
  bounds each replica's concurrency, not the fleet's. Three rules:
  - **Do not check the bound on the shortened delays.** The earlier runs' delays are recomputed from this call's
    arguments, so one draw would rescale them all and the last draw would decide when the step gives up.
  - **Do not shorten the initial delay and leave the growth to the engine.** A carrier rounds delays up to whole
    milliseconds, and the multiplier grows the rounding too: at an initial 1 ms every run came back with no jitter, and
    an initial delay cut to nothing never grows.
  - **Do not lengthen a delay.** The cap and `giveUpAfter` are upper limits. A range below the delay spreads as well as
    one around it - the width does the spreading - and a caller who wants the mean back raises the delay.

  Pinned by `TestFlow_BackoffJitter`, in process and through a carrier. `hosts.Remote` passes 0.2 (`retryJitter`,
  `TestRemote_SpreadsItsRedeliveries`).
- **`flow.Sleep(duration)`** - delay the *next* step's execution by setting its `not_before`. There is no timer:
  the step is invisible to selection until `not_before` passes, and the next scheduling cycle after that picks it
  up. In fan-out, only the last sibling's sleep affects the fan-in point.
- **`flow.Goto(target)`** - override transition routing: skip normal evaluation and follow the `goto` transition
  to `target`, if registered. Goto transitions are never taken during normal evaluation.
- **`flow.Interrupt(payload, out) (yield bool, err error)`** - pause and park the flow, or return the resume data
  once it has arrived. On the first call the payload is stored in `interrupt_payload` and propagated up the surgraph
  chain, and `yield` is true: the task returns at once. On re-dispatch after `Resume` it unmarshals the resume data
  into `out` with `yield` false and does not re-arm. The engine sets the flow `interrupted`; a caller wanting to be
  told uses `Await` or an orchestrating workflow (the engine has no stop callback).

**Single-park guard.** A step parks at most once - interrupt XOR subgraph, never both and never the other kind on
re-entry. `processStep` enforces this after the task returns: a competing-signals check fails the step if more than
one control signal (`Goto`, `Retry`, `Redeliver`, `Interrupt`, `Subgraph`) is set in one dispatch, and a second check fails the step when the returned flow arms a park while
the step row's materialized `interrupt_done`/`subgraph_done` shows the *other* kind already resolved. The `workflow`
package's parkers already reject a conflicting second park at the call site; this guard is the trust boundary for an
untrusted returned flow.

## Flow Rendering (`workflow.FlowRenderer`)

`FlowRenderer` produces a Mermaid flowchart from a `History` result. Diagnostic intent: answer "where did the time go
in this flow?" at a glance. Defaults render top-down; `With*Colors` swap palettes; `WithLinks` enables per-node click
directives. The engine has no rendering method of its own: a caller renders `History`'s result, choosing the options.

### CSS-variable theming model

Color values flow through `classDef`/`style` directives; the renderer emits no themeVariables init block. Callers pass
either hex literals (static rendering) or CSS custom-property references like `var(--primary-container)` (host pages
that track a page-level theme). With `var()` values, browsers resolve through the SVG's CSS cascade and the diagram
re-colors on light/dark toggle without reinvocation. The CSS-mode pattern: pass `"currentColor"` for fill and `""`
for text - the generated classDef omits `color:`, host CSS sets it, and Mermaid inherits via `currentColor`.

### Color knobs and status groups

| Pair | Statuses |
|---|---|
| primary | `completed`, `running` (running gets a dashed border), every edge's stroke, and the subgraph block fill (at 6% opacity) |
| secondary | `pending` (and a step with no status) + the `_start`/`_end` terminals |
| error | `failed`, `terminated`, `cancelled` |
| attention | `interrupted` (distinct from error - "needs human eyes," not hard failure) |

Fan-out cohort wrappers take no color at all (`fill:none,stroke:none`); they are layout containers only.

### DAG-edge model

The execution DAG is reconstructed from `PredecessorKey`/`SuccessorKey`, NOT `step_depth`. Every edge is recorded on at
least one endpoint - fan-out via each child's `PredecessorKey`, fan-in via each cohort exit's `SuccessorKey`, linear on
both - and the rendered edge set is their deduped union, exact for arbitrary nesting.

### Subgraph caller decomposition

A subgraph caller step renders as **two** visual elements: the caller's task node and a visible Mermaid subgraph
wrapper block containing the recursively-rendered SubHistory. The caller node's duration label is the **net** caller
cost: `net = (caller.UpdatedAt - caller.StartedAt) - subgraph_wall_time`, where `subgraph_wall_time = max(SubHistory*
.UpdatedAt) - min(SubHistory*.CreatedAt)` walked recursively. The net is the caller's own pre-call + post-return body
time; total call cost reconstructs as `net + subgraph_wall_time` without double-counting. Edges thread:

```
predecessor --> caller         (parent DAG, transition gap label)
caller --> innerHead           (the call, queue-wait label)
innerTail --> Y.entries        (the return, transition gap label)
```

`byID[caller].exits` is set to the subgraph's inner tails, so the existing `addEdge(caller, Y)` machinery emits one
edge per inner-tail x parent-DAG-successor combination. A terminal subgraph caller surfaces its inner tails as outer
tails, connected to `_end`.

### Node and edge label semantics

**Node label** = `UpdatedAt - StartedAt` (task body time) for any non-caller step that ran and reached a terminal
status. Pending/in-flight steps render with just the task name. Subgraph callers render the *net* cost.

**Edge label** = `to.StartedAt - from.UpdatedAt` (transition gap: DB commit + queue + dispatch). Computed from the
step records.

**Call edge label** = `entry.StartedAt - entry.CreatedAt` (queue wait on the subgraph's entry step). Without it, that
time would be inside `subgraph_wall_time` but invisible on any rendered edge.

### Fan-out cohort wrappers

Two-or-more steps sharing one `PredecessorKey` get wrapped in an invisible Mermaid `subgraph` block (empty label, no
fill, no stroke) - purely a layout container so siblings cluster near their parent. Edges always go between actual
task nodes; nothing terminates at the cohort wrapper.

### Truncation in label formatting

`flowFormatDuration` uses integer-millisecond truncation for sub-second values (`%dms`). A diagram with N labeled edges
accumulates up to ~N/2 ms of systematic underestimation in any path sum - diagnostically irrelevant (the goal is to
spot where time went, not reconcile to the millisecond).

### Mermaid escaping (author-controlled strings)

Task names, workflow/subgraph names, and `when`-expressions are **author-controlled** and land in a
diagram a host renders in a UI, so every one of them passes through the single `escapeMermaid` helper (defined in
`flowrenderer.go`, shared by both renderers). **Go `%q` is not Mermaid escaping** and must never be used for these:
Mermaid honors no backslash escaping inside a label, so a raw `"` ends the label and lets the rest inject
node/edge/`click` syntax, and `<`/`>`/`` ` `` pass straight through into the label's HTML rendering (an XSS/markup
vector). `escapeMermaid` rewrites `" ' < > `` ` `` [ ] { } ( ) | #` to their Mermaid character references (`#quot;`,
`#lt;`, `#124;`, …), each rendering as the literal glyph; `#` is escaped **first** so an input already shaped like
`#quot;` cannot survive as a live reference (`strings.NewReplacer` is a single non-overlapping pass). Every sink
supplies its own surrounding quotes (`["%s"]`, `-->|"%s"|`, `subgraph id ["%s"]`) and escapes only the
content. Neither renderer draws a title: the page that shows a diagram labels it. Engine-generated edge
labels (durations) are escaped too, harmlessly, so no sink is a `%q` exception a future edit could cargo-cult. Pinned
by `TestEscapeMermaid`, `TestGraph_MermaidEscapesInjection`, `TestFlow_MermaidEscapesInjection`.

The `click` directive's target is a URL, not a label, so it is not `escapeMermaid`'d: the task name or step key is
query-escaped, and the `WithLinks` parameter name - host input, possibly from a request - is held to the field-name
rule and 32 characters (`linkParamOrNone`), so it cannot close the quoted string; any other name turns links off.
Pinned by `TestRenderers_WithLinksRefusesAnUnsafeParamName` and `TestFlowRenderer_WithLinksEscapesTheStepKey`.

## Fuzz targets (`fuzz_test.go`)

Six targets here and two in `internal/keys` (`FuzzParseFlowKey`, `FuzzParseStepKey`), all pure - no database.
Plain `go test` runs every seed and every saved corpus entry under `testdata/fuzz/<Target>/`, so a found input
stays a regression test on every push. What `go test` never runs is **discovery**.

**Discovery is run by hand, not on a schedule, and that is a decision.** Its finds concentrate in the first
minutes on new or changed code, and the fuzzed surfaces (key parsing, reducers, state merge, Mermaid escaping,
`when` expressions, the graph and flow wire formats) change rarely - a nightly job would mostly re-fuzz code
nobody touched, and needs someone to triage its failures. Do not add discovery to the push workflow either: a
time-boxed fuzz run fails nondeterministically, on pushes that did not cause it.

Run it when it can find something - after changing a fuzzed surface, or after bumping `boolexp` - one target
per invocation:

```
go test ./workflow -run '^$' -fuzz '^FuzzGraphJSON$' -fuzztime 2m
```

A failure writes the input under `testdata/fuzz/<Target>/`. Commit it with the fix: it becomes a permanent
seed. A target whose failure mode is a hang (`FuzzWhenExpression`, `FuzzGraphJSON`) runs the call under a 3s
watchdog so a hang fails the test instead of stalling it; keep that on any target reaching `boolexp`.
