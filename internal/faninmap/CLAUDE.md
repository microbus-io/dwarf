# Dwarf `internal/faninmap` — the fan-out → fan-in convergence map

> Load when: changing the traversal, what counts as a fan-out source, or where the map is built and
> cached.
> Coupled with: `workflow/CLAUDE.md` (`Graph.Validate`, which rejects the shapes this traversal is
> allowed to assume away) and `engine/CLAUDE.md` §"Fan-Out and Fan-In" (the direct fan-in that consumes
> this map).

## It is a derived VIEW, not part of the graph

`workflow.Graph` carries only the author's definition — tasks, transitions, fan-in flags. This mapping is
an engine-side lookup computed from that definition, and keeping it out of the graph is what stops it
from leaking into the public API and into every flow's frozen graph JSON.

**It is never persisted.** The map is a pure, deterministic function of the graph structure, so
freezing it onto the flow row would store something rederivable, and — worse — would pin a stale copy for
the life of every flow already running when the traversal changes. The engine computes it once per parsed
graph per replica (`faninmap.New` beside the parse, in the graph cache's shared layer), so it has the same
lifetime the parse already has.

**`Graph.Validate` computes the same mapping and throws it away.** That is deliberate, not waste:
`Validate` is *pure* (it needs the mapping only to reject branches of one fan-out converging on different
fan-in tasks) and storing its result on the graph would make the author's definition carry engine state.
Two cheap traversals of a small structure, on two paths that run at completely different times, beat one
shared mutable field.

Each traversal builds local outgoing-edge lists, preserving definition order, so discovering edges costs
O(V+E). `New` also counts ordinary outgoing edges in that pass: two ordinary edges or any ordinary `forEach`
edge mark a fan-out source, exactly as `Graph.IsFanOutSource` does. Switch, goto, and error edges never count;
`when` does not make ordinary edges exclusive. Keep this classification in agreement with the public predicate.
Lineage-stack copies and comparisons still depend on nesting depth, so the whole traversal is not promised to
be O(V+E) for arbitrarily nested graphs. `BenchmarkGraphTraversal` measures both validation and mapping with
construction outside the timer.

## The traversal assumes a VALIDATED graph, and that assumption is load-bearing

`Validate` runs at `Create` and rejects the malformed shapes — a fan-out whose branches converge on
different fan-in tasks, a fan-in reached from outside any cohort, a graph with no explicit `END` edge —
so this package only *builds* the mapping and guards none of them.

The consequence to hold in mind: **a graph frozen onto a flow before a validator fix is replayed from the
flow row on every dispatch and is never re-validated.** So a shape the current validator would reject can
still reach this code. The engine carries its own runtime guard for the case that matters (a fan-in
arrival with no cohort), and that guard is in `processStep`, not here. If you find yourself wanting to
harden this traversal against a malformed graph, the question to ask first is whether the engine already
fails that flow loudly — it does for the known case.

**The traversal must stay in lockstep with `validateLineage`, arm for arm.** In particular the fan-in arm
precedes the goto/error arm in both: an edge of any kind into a fan-in is a cohort arrival, so a branch whose only
route to the fan-in is a goto or onError edge still converges there. With the arms the other way round, `Validate`
accepts that graph while this map answers `""`, and an empty `forEach` completes the flow at the source, skipping
the fan-in and everything after it. Pinned by `TestFanInMap_OverrideEdgeIsTheOnlyRouteToFanIn` and
`fixtures/overridefaninflow_test.go`.

## What consumes it

The engine's **direct fan-in** (`fireFanInDirect`): a fan-out source whose fan-in converges at once on the
source's own state, with no cohort spawned. Two shapes reach it - an **empty** `forEach`, and a source that
routes STRAIGHT to its own fan-in task by a `Goto`, `onError`, `when` or `switch` edge. A spawned
cohort resolves through ordinary arrival accounting. `For` returning `""` means
"this source converges nowhere", and the engine's empty-cohort path treats that as complete-the-flow — an arm
that is effectively unreachable for any graph `Validate` accepted, and is a defensive fallback rather than
documented behavior.

Fork uses the map to find the fan-in task of a kept completed branch whose transition was fenced.
