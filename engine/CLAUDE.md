# Dwarf `engine` package — orchestrator internals

> Load when: editing anything under `engine/` - operations, execution/scheduling, subgraphs, fan-in,
> crash recovery, metrics/tracing, sharding, or the Host seam.
> Coupled with: root `CLAUDE.md` (conventions, Core Concepts vocabulary, radiating landmines) and the
> `workflow/`, `migrations/`, `fixtures/` package docs it cross-references.

### The Host interface (how the engine reaches the outside world)

The graph/task seam is a single **`Host`** interface, registered once via `SetHost`; the observability
providers below are injected separately. It has exactly two methods, both required.

**THE ENGINE SENDS NOTHING TO ITS PEERS, and nothing may be added that does.** Replicas coordinate purely
by reading the database they share - work discovery, `Await` wakes and fleet membership are all polled, on
cadences the engine derives - so there is no inter-replica transport in the contract and no host obligation
to provide one. Three signal kinds are ruled out by measurement: a per-step work doorbell (volume O(steps),
and it buys no latency because every piston is already scanning at its cycle interval), a per-flow stop
broadcast (the await latch's detector reads the shared rows on a tighter cadence than a broadcast could
beat), and a fleet-membership nudge (peers re-read the registry every 250ms, which is faster than a
broadcast converges). The rule behind each: a signal may only ACCELERATE a convergence the database already
guarantees, and once the poll is faster than the message, it accelerates nothing. Do not add one without
showing it beats the poll it would replace.

The interface methods:

- **`LoadGraph(ctx, workflowURL string) (graph *workflow.Graph, err error)`** - fetches a workflow graph by its workflow URL.
  Called at `Create` (and on subgraph spawn); the graph JSON is then frozen on the flow row. The flow's opaque
  baggage rides on ctx (`workflow.BaggageFrom(ctx)`) for identity-dependent loading (authz, per-actor graphs).
- **`ExecuteTask(ctx, taskURL string, flow *workflow.Flow) error`** - executes one task. Receives the flow
  carrier with state pre-populated; writes its changes back onto the flow. The engine never knows *how* the task is
  reached (local call, RPC, message bus). Any error the task returns is terminal for that attempt: routed via the
  graph's `onError` transition if one exists, else the step fails. A **panic** in the in-process handler is caught at
  the call boundary and treated as such an error (see "Host-call panic isolation"). The engine never sniffs status
  codes or error text; a task backing off on a transient failure detects that itself and arms `flow.Retry`.

The observability providers, injected separately (none is a `Host` method):

- **`*slog.Logger`** - structured logging sink (`SetLogger`); defaults to a **discard** logger (the engine and
  its sequel DB layer stay silent until a logger is injected, rather than writing to the application-owned
  `slog.Default()` - the library convention). A nil logger resets to that silent default. The engine logs through
  the `…Context` variants so a context-aware handler (e.g. the `otelslog` bridge) can correlate records with the
  active step span. The engine's logger is also the SQL layer's, so sequel's migration logs flow through the
  same sink. Its per-statement debug lines never do (`internal/database`'s `applyTelemetry`): a step runs several
  statements, and they would bury the engine's own debug lines.
- **`metric.MeterProvider`** (`SetMeterProvider`) and **`trace.TracerProvider`** (`SetTracerProvider`) - default
  to the OTel globals; the engine builds its `dwarf_*` instruments and its spans under the
  `github.com/microbus-io/dwarf` scope, and the host injects only the provider, no span code (see "Metrics" and
  "Tracing").

The **baggage** (`FlowOptions.Baggage`, an `any`) is opaque to the engine, frozen at `Create` (flow-scoped, unlike
per-request W3C/OTel baggage), and delivered on the dispatch context to every `LoadGraph`/`ExecuteTask` call;
`workflow.BaggageFrom(ctx)` returns it as a `workflow.State` (nil when none was set). See "Identity / baggage
propagation".

### Backpressure is the task's or host's job, never the engine's

The engine deliberately holds **no** backpressure machinery - no rate valve, no circuit breaker, no failure
dispositions - and none of the three may be added. The reason is structural:
the engine's only vantage is the **task URL**, and that is the wrong axis for every scarcity that actually causes
backpressure.

- A **rate limit** is keyed by the *account*, which is invisible to the engine, shared across many task URLs, and a
  single task URL may even span several accounts. A controller keyed on the task URL throttles a dimension that was
  never the constraint - and for a single never-satisfiable request (one larger than the whole per-window budget) it
  ratchets throughput toward zero and never recovers, because the request keeps failing identically.
- **Availability** is keyed by the *downstream service the task calls*, also invisible: the engine sees the task's
  call site, never what that task reaches. A present task whose own downstream is down is not the engine's to detect.

So resource-accurate control must live in the layer that holds the resource identity. That is the **task itself**
(it sees its downstream's 429/503, knows the account, and arms `flow.Retry` with an appropriate horizon), or the
**host adapter** for the one case only it can see - *no responder for the dispatch* (the task's hosting microservice
is absent), which the host detects and rides out by arming `flow.Redeliver` on the carrier. The engine just executes,
routes `onError`, and honors the backoff primitives.

A consequence of having no breaker is no probe *election*: each parked step is its own probe and discovers recovery
independently on its own backoff. The trade is the breaker's coordinated backlog release (instant unblock the moment
one probe succeeds) for zero engine-side policy and no shared-state machinery to coordinate across replicas.

**Pacing a resource the engine itself owns is not backpressure in this sense, and the fan-in hold is the one
instance** (under "Fan-Out and Fan-In"). It meters a cohort's fan-in - a lock and a transaction the engine runs, not a
downstream or an account - and it reads that resource directly, as a count of the workers waiting there against a
fixed depth: no task URL, no observed rate, no error signal. That is the axis the rules above say the engine lacks
for a downstream, and it has it here. Anything new of the kind must meet the same bar: the engine's own resource,
read directly, a fuse rather than a loop on what it actuates.

### Host-supplied payloads are NOT precision-checked

Integers beyond ±2^53 are not supported (`workflow/CLAUDE.md`), and nothing checks for one: no ingress
(`Create`/`Run`, `Resume`, `Fork`'s overrides, `Continue`'s `additionalState`) returns a 400 for one, and
`workflow.NewState` normalizes each input without range-checking it. Text is checked: see "What one column can store" below.

### Size and count limits are the host's job, not the engine's - nesting depth and fan-out width apart

The engine enforces **no** size or count bound as policy (the storage limit below is a storage fact, nesting depth
is structure, and fan-out width a capacity fact, all three below) - not on initial state, `baggage`, the
per-flow-frozen graph JSON, or interrupt/resume payloads. This is the **same structural reason** as backpressure and the absent
time-budget ceiling: the sizing that matters is workload-defined and keyed on identity the engine cannot see.
A cap that fits a small control flow would reject a document-processing workflow that legitimately channels
tens of megabytes of state per flow, and picking one number for both is impossible - so the engine refuses to
own the number. The host holds the caller/tenant identity a quota turns on, so it enforces limits where that
context lives: reject an over-large `initialState`/`Baggage` before `Create`, cap a `forEach` source array below
the engine's width limit in an author-space entry task, bound retention (`Purge` takes at most its `Limit` roots per call, so a
retention job loops until it is done). For a **pass-through host** that adds no policy of its own, the obligation flows through to the
application using that host - it is not silently absorbed anywhere.

**What one column can store** is the one bound the engine does enforce (`maxPayloadBytes`, 256,000,000 bytes,
`payload.go`). It is a storage fact, not a policy: a value over it would be refused by the database anyway, only after
the task ran, the bytes were sent and the write retries ran out. Every payload write checks the marshalled bytes
first - a task's changes (before any outcome write), each successor's and fan-in's minted state, the interrupt payload, the
final state, and at the door the initial state, baggage, `Continue`'s state, resume data and Fork's leaf. The error is
a `permanentError` with a 413, so persist does not retry it and `failFlowTx` takes an oversized final state as `{}`; a
terminated flow computes none. **What it means for a flow:** refs keep carried fields out of `state`, so mid-flow the
binding column is a step's `changes`; but every flow boundary flattens (`final_state`, `Continue`, subgraph in/out,
Fork's leaf), so the whole state must fit when the flow ends. A fold under a reducer other than `append` is stored
inline, so it can still grow a `state` past the limit mid-flow; `maxAnchors` inlines only anchors below the bar for
opening one (`internal/staterefs`). Pinned by `engine/payload_test.go`. A new payload column write encodes with
`marshalPayload`, or passes bytes already encoded to `checkPayload`. It must also set the column's byte count
(`<column>_bytes`) in the same statement, or every sum of the counts reads that payload as empty
(`TestPayloadBytes_EveryWriterCountsWhatItWrites`).

**What a database or a later read refuses, the encoder refuses first, on every dialect** (`marshalPayload`, a 400 and
a `permanentError`). Every payload column's bytes come out of `encoding/json/v2` with no option that relaxes it, so
none holds invalid UTF-8, which PostgreSQL's `TEXT` and MySQL's `utf8mb4` columns refuse and SQLite and SQL Server
store; nor a raw NUL, which is not JSON; nor a `\u` escape of a lone surrogate or an object with two members of one
name, which every dialect stores and the next strict read of the state fails on, a `when` on an unrelated field
included. A `\u0000` escape is text, stored as written - do not refuse it. **Do not pass `AllowInvalidUTF8` or
`AllowDuplicateNames` where a payload is encoded or decoded, and never drop an encoding's error:** ignored, a step's
changes are stored empty. A task's `Set` meets the same rule before the engine does, and names the field. Pinned by
`TestPayloadText_CreateAndResumeRefuseUnstorableText`, `TestPayloadText_UnstorableChangesFailTheStepOnce` (each also
stores the `\u0000`) and `TestPayloadText_ContinueForkAndInterruptRefuseUnstorableText`. Text stored outside a payload
has a check of its own (`unstorableText`, pinned by `TestPayloadText_NamesWhatADialectRefuses`): a Terminate or Cancel
reason (`checkReason`), a list or Purge text filter likewise (`queryClauses`), and a workflow URL and a Goto target to
the rule `Graph.Validate` holds names and task URLs to (`workflow.IsValidURL`, `workflow.IsValidName`). An error the
engine stores for a task to read - an `onErr`, a `subgraph_error` - is made storable instead of refused
(`deliveredError`): refusing it would lose the error itself.

**Subgraph nesting is bounded at 64 levels below the root** (`maxDepth`), one of the two counts the engine holds. It is
not a workload size the host can judge: depth is structure, like a call stack, and the legitimate deep shape -
recursion over a tree-shaped input, a nested document or an org chart - rarely passes 20 levels. The shape that
reaches hundreds is a loop written as recursion, which keeps a parked caller and its state at every level for the
flow's life; `Goto` or `Continue` is that loop, and a clear error at the spawn serves its author better. So a chain
is at most 65 flows, and every walk along one - the interrupt's and Resume's, a child's delivery, Fork's
`surgraphChain` - is bounded by it; the interrupt's and Resume's chain writes are one statement each, 231 binds at
the most. The stops job's walk of a stopping tree still scales with the tree's width, which is not bounded: it pages
through the tree a budget a round.
- **Each flow row holds its `depth`**: 0 for a root (`Create`, `Continue`, Fork's new root), its parent's plus
  one at a spawn's insert (`createSubgraphFlow` reads the parent's with the rest of what the child inherits), and
  the origin's in each flow Fork copies, which keeps the chain's shape. A copy left at the column's default puts
  every copied flow at depth 0, and a fork at the deepest step then nests 64 levels further.
- **The check is in `parkSubgraph`, before the host's `LoadGraph`**, on the depth the claim read with the flow's
  other columns (it never changes, so the claim's copy is current). It refuses through `resolveFailedSpawn` with a
  508 (`http.StatusLoopDetected`), so `flow.Subgraph` returns it as any failed spawn, and the task can route it by
  `onError`. Before `LoadGraph`, a refused spawn costs the host nothing and is fixed work in the leased phase.
- **Do not make the limit a setting**: a configurable one is the policy knob this section refuses.

Pinned by `fixtures/subgraphdepthflow_test.go` (a chain to the limit, the spawn past it, and a Fork at the deepest
step, which nests 64 levels further with the depth uncopied) and by the invariant checker's `depth not one below
the parent's`. `Fork` copies only the chain of flows from the root to its step, so it holds at most 65 flows' rows -
their `graph`/`baggage` JSON among them - for its transaction.

**A fan-out spawns at most 1,000,000 branches** (`maxFanOutWidth`, `transitions.go`; user, 2026-12-02), the other
count the engine holds. It is a capacity fact, as the storage limit is a storage fact: every call that grows with one
cohort is one database call under the Medium deadline - the spawn, the resolving arrival's read and fold, the
completion merge, a failed cohort's rebuild, the fan-in's ref loads - and a deadline is transient, so a cohort too
wide for it would be retried forever, never failed. The limit keeps each of them bounded; on MySQL and MariaDB the
spawn's room rests on their 1,000-row INSERTs (`mysqlBatchMax`, under "Round-trip minimization"). A wider job nests: a
`forEach` over chunks of the array, each fanning out over its chunk, or over subgraphs, which bounds every spawn and
every fan-in on its own. The error says so.
- **One count, checked twice.** `takenEdges` selects the edges the step takes and counts the branches they spawn -
  every edge, whatever order the graph declares them in, a `forEach`'s elements by a scan of the stored array
  (`arrayLen`), never a split, since an array within the payload limit can hold tens of millions of them. Split before
  the check, a refused array allocates per element just to be refused.
  - **With an `onError` handler the step is routed in its completion write** (`complete`, before the write): the task
    completed, so its changes stand, `onErr` is added to them (`addOnErr`), and the route is recorded in that one
    write, as any error route is. A replay takes the route, and the step counts as `error_routed`. The width is counted
    there only for a fan-out source with a handler, the only steps it can route, so no other step evaluates its edges
    twice. If `onErr` does not fit beside the task's changes under the payload limit, the step goes on as without a
    handler - `addOnErr` changes nothing when it fails - so the task's output is still saved.
  - **Without a handler** the completion write lands as usual and `evaluateTransitions` refuses the width in the
    transition, which fails the step with its changes kept, as every failure after a completed task does.
  - **An error the task returned reaches its handler without the task's changes; one the engine raised after the task
    completed - a cancellation, a fan-out past the limit - with them.**
  - **Do not route it with a write after the completion's**, as the Cancel reroute does: that write can be fenced, and
    the replay that then records the route is not counted (a replay never is), so the step's execution is lost to
    `dwarf_steps_executed`.
- **The other failures where the branches are built fail the step outright**: a `Goto` with no edge, a `forEach` over
  a non-array, a `when` that cannot be evaluated. Each is the task or its graph breaking their contract, as
  `outcome`'s checks are, which a handler cannot repair.
- **Do not make the limit a setting**, for the depth limit's reason. A test lowers it through `internal/accessors`
  (`SetMaxFanOutWidth`).

Pinned by `TestEvaluateTransitions_AFanOutPastTheLimitIsRefused` (the production value),
`TestEvaluateTransitions_TheLimitCountsEveryForEachOfTheStep`, `TestEvaluateTransitions_TheLimitCountsEveryEdge` (both
declaration orders, and an ordinary fan-out alone), `TestEvaluateTransitions_ARefusedArrayIsNotSplit` (a bound on
allocations), `TestMetrics_AWidthRouteIsCountedErrorRouted`,
`TestFanOutWidth_AnOnErrPastThePayloadLimitKeepsTheTasksChanges`, and `fixtures/fanoutwidthflow_test.go`: the step
failing with its changes, its handler receiving the error with them, a fan-out at the limit, and nested fan-outs
past it.

### Configuration (`Set*` methods)

Configuration is applied through `Set*` methods, each returning an `error` rather than chaining a `*Engine` (so
every setter can surface an error). They split into two groups by whether the knob can change safely on a running
engine:

- **Live** (take effect immediately, callable any time): `SetTimeBudget` and the bench override
  `setRefillInterval`, reached through `internal/accessors`. The pool lever is
  construction-time, not live: `ShardSpec.MaxConnections` declares a shard's fleet-wide budget (see "Connection
  pool sizing"). There is deliberately no seam that pins a per-replica pool: such a pool is never divided and
  makes every replica dispatch every shard, so a test or bench using one exercises a fleet shape no deployment
  can reach. Pin through `MaxConnections` instead (identical to a per-replica pin at R=1).
  `SetTimeBudget` is read fresh at each `Create` (an existing flow keeps the budget frozen at its own
  `Create`). Which replicas dispatch a shard, and so how its
  derived budget divides, is NOT a setter - it is **read** live from the shared `dwarf_peers` registry (see "Peer
  discovery" and "Dispatchers" below), and `recomputePools` pushes each shard's recomputed size through
  `ShardSet.SetShardPool` (hot/atomic, and it applies the test-mode cap). **The derived *worker* ceiling follows the
  pools, and EVERY path that changes a pool must re-derive it** (`recomputeWorkerCeiling`): the ceiling encodes how
  fast a completion storm drains through `M` connections, so a shrunken pool must never leave a stale, too-high bound
  on exactly the storm the ceiling exists to contain. Startup derives it, and `recomputePools` (a fleet change) is
  the one live path. Pinned by `TestPoolSizing_CeilingFollowsLivePoolChange`.
  The RTT the ceiling is derived from, and the server's connection limit the budget is clamped to, are measured by
  the shard set as each shard opens (`database.Shard.RTT`, `MaxConnections`) and fixed for the run;
  `shardFacts` derives every shard's sizing and ceiling RTT from them and the specs whenever a recompute needs them.
- **Construction-time only** (return an error if called after `Startup`): `SetShard(ShardSpec)`, `SetMaxWorkers`,
  `SetEngineID`, `SetStateCacheSize`, `SetHost`, `SetLogger`, `SetMeterProvider`, `SetTracerProvider` (plus the
  `SetDebugLogger` convenience). Applying
  these on a running engine would mean opening live connections and mutating a shard set that flow keys already
  encode (`SetShard` - see "Database Sharding"), resizing the worker Crew + candidate
  cache (`SetMaxWorkers`), or re-resolving a frozen provider - so the setter **rejects** it with an explicit error rather
  than silently no-op'ing. The error is a 409, worded `"<what> cannot be changed after Startup"`.

For the observability providers specifically (`SetLogger`/`SetMeterProvider`/`SetTracerProvider`): the engine
resolves the logger/tracer/meter once at startup (the logger feeds the worker hot path and is read lock-free; the
meter registers an async gauge callback) and passes all three into `ShardSet.Open` (via `database.Config`), which
wires them into every shard's sequel DB. Hot-swapping a provider on a live engine is deliberately unsupported: a
half-hot version
that only re-pointed the DBs (sequel's setters are atomic/hot) but left the engine's own logger/tracer/metrics
frozen would be inconsistent, and a full-hot version (atomic logger + tracer re-resolve + meter rebuild/Unregister)
is real complexity for a need that does not arise in practice.

### Engine Operations

These are methods on `*engine.Engine`.

**Every public operation is admitted by `admitIngress` (503 when the engine is not running, or once Shutdown has been
called), and the stop ends every call admitted before it drains anything (`ingress.go`).** The 503 is not a nicety: without it a
stopped engine *lies*. The key-addressed operations all route through `ShardSet.Shard`, which returns
**"flow not found" (404)** when no shard is open - so a stopped engine tells the caller its flow does not
exist, and the caller may act on that (stop retrying, recreate the work). The cross-shard operations are
worse: `ListOpen`/`ListClosed`/`Purge`/`ShardInfo` fan out over an **empty index set** and return **success with an empty
result** - "you have no flows." Both are indistinguishable from the truth; 503 says the one true thing. A host
still serving while it tears the engine down reaches it, so it is a production state, not API misuse.

A gate alone does not cover a call **already past it** when `Shutdown` lands. Such a call would run on against
closing shards (the 404 again); and after a failed Startup's unwind, one held in host code would read the per-run
state a retried `Startup` assigns in place - `e.metrics`, `e.graphs`, the candidate cache's fields - with nothing
ordering the reads after the writes. So `closeIngress` runs in the stop before anything closes (and in
on a launch that fails after reporting itself started): it flips `started`, cancels every admitted call's context with `errIngressShutdown`, and waits until
each has returned.
- **A call it ended returns 503 (`shutdownErr`), decided by the context's cause, not the error:** what a cancelled
  statement or wait returns varies. So an error the call produced after the cancellation reads 503 too, even one
  that was the caller's own - a 404 from a host's `LoadGraph` that ignored its ctx - and the caller's retry learns it.
  A success is never rewritten, which is why a call that **succeeds while reporting a failure** checks the cause
  itself: `Poll` (its not-stopped answer tells the caller its budget ran out) and `ShardInfo` (a probe's failure is
  recorded on its row, so a cancelled probe reads as a shard down). A new operation of that shape does the same.
- **A call cancelled mid-write may have taken effect:** a Create whose commit lands as its reply is cut reports 503
  for a flow that exists, as a call whose caller gives up does. `Shutdown`'s godoc says so.
- **A call the shard's deadline cut short answers 503, or 504 where a retry could do it twice** (`deadlineErr`).
  Each operation takes one deadline per shard right after its `opTurn` (`opDeadline`), of the kind its work grows
  with: Short for Create, Continue, Delete, Summary and ShardInfo; Medium for Snapshot (so Await and Poll), Terminate,
  Cancel, Resume - its chain is at most 65 flows, but each level's statements read a flow's steps - Fork, History,
  Interrupts, Step and Fingerprint; Long for the lists, Purge and PurgeBefore.
  - *The cause rides on the error of the call that failed.* The operation's deadline, at its end, marks its error
    with the shard's cause when that deadline passed (`database.Deadlined`), whatever the driver returned: SQL
    Server's stream error does not unwrap to the deadline. An error carrying a status the operation chose - Fork's 409
    for an open source as its rollback crossed the deadline, a 400 a reducer returned after it, Await's 408 - is its
    own answer and is left as it is (`Deadlined` keeps any status but 500). What no status can tell apart is an
    unclassified failure the operation's own code made as the deadline passed, a decode after the read: attributed to
    the deadline, a 503 the retry clears. Admission maps an error that carries the cause (`database.IsShardDeadline`) while the
    caller's own context is alive. **Do not decide it from a record that a deadline fired anywhere in the operation**:
    such a record cannot say which error the deadline caused, so it rewrites an error the operation went on to
    return of its own, and a driver error that hides the deadline misses it.
  - *504 where a retry could do the work twice*, recorded on the call (`ingressCall`): a commit that may have landed
    (`noteUncertainCommit`, in Create's, Continue's and Fork's transactions: the closure ran to its end with
    its context alive, and the deadline then ended the commit) - a retried Create, Continue or Fork makes a second
    flow, where a retried Resume names the prompt it answers and is a 409; and Run's wait once its flow exists (`noteCreated`), awaited by its key. A context already ended at the closure's end
    means database/sql refuses the COMMIT, as `sql.ErrTxDone` is its rollback: both certain, so both 503. Do not
    answer either 504 case 503: a caller retries a 503. **An established 504 stands over a Shutdown** that cancelled
    the call after it, whose 503 would invite the retry.

  Pinned by `TestIngress_ADatabaseDeadlineIs503` (fails with the marking off), `TestIngress_AnUncertainCommitIs504`
  (a stream error a 503, a 400 and a 408 kept, the 504 over a Shutdown), and at the operations
  `TestDeadline_ALostCreateCommitIs504`, `TestDeadline_AResumeCutShortBeforeItsTransactionIs503`,
  `TestDeadline_ALostResumeCommitIs503` (two interruptions, the retry a 409 that leaves the other) and
  `TestDeadline_ARunCutShortInItsWaitIs504` (fails with the created mark off). A background pass logs a deadline that
  ended it, and not a stop (`logSweepError`, `logExpireError`).
- **The check of `started` and the count-in share `ingressMu` with `closeIngress`.** Checked outside it, a call
  passes the check, `closeIngress` finds nothing in flight, and the call runs on against closing shards.
- **The record of `dwarf_ingress_operations` is made inside `release`, before the call counts out.** After it, its
  read of `e.metrics` races the write of a `Startup` retrying a failed one. `-race` does not catch that order reliably (the drain's
  own reads of the field crowd the released call's out of the detector's history), so
  `TestIngress_TheCallIsCountedBeforeItLeaves` holds the call inside the counter's `Add` and asserts it is still
  counted in. The count-out is `release`'s defer, so a panic in the host's meter cannot strand `Shutdown`.
- **`closeIngress` calls the cancels outside `ingressMu`.** A cancel detaches the call's context from the caller's,
  which runs the caller's own context code when the caller's context brings its own `AfterFunc`; code that calls
  the engine would deadlock on the lock.
- **Each call's cancel is held in admission's own map, not attached to a shared cancellable context with
  `context.AfterFunc`.** That would register on the shared context's one mutex per call, beside the admission lock,
  at up to tens of thousands of calls a second; the map rides the two acquisitions of `ingressMu` admission takes
  anyway. The call's own queries register on its context (pgx's per-query watch, see "Worker context"), which no
  other call shares, so the cancellable context adds no shared lock to them.
- **The stop waits as long as the slowest admitted call takes to notice its cancellation:** a host's `LoadGraph`
  that ignores its ctx holds it until it returns, as an overrunning task holds the worker drain. A `Shutdown` caller
  keeps its own deadline all the same; one called from inside a host call returns only when its ctx ends, since the
  stop waits for that call. `Shutdown`'s godoc says both.
- **`pickShard` keeps its own no-open-shards guard** although no admitted call reaches it on closed shards: indexing
  the empty index slice (`rand.IntN(0)`) **panicked the host's process**, so the guard does not rest on that order.

Pinned by `TestPoolSizing_NoOpenShardsIs503` (operations called after Shutdown) and `engine/ingress_test.go`: a
Create held in `LoadGraph` ended by Shutdown, a `LoadGraph` that ignores its ctx keeping the stop from finishing, an
Await, a Poll, a Run's await and a ShardInfo ended with a 503, and the count recorded while the call is still
counted in.

**Policy is set once, when a flow is made: an option left unset means the default in `Create`/`Run`, and inherit in
`Continue`/`Fork`.** A flow's policy is its priority, fairness, time budget and baggage. All four operations take
`FlowOptions` and check them the same way (`checkFlowOptions`); `Create` resolves an unset one to the engine's default
(`resolveFlowOptions`), `Continue` and `Fork` keep the source's (`flowScheduling.override`, `derivedBaggage`), and a
subgraph child always inherits its parent's. The rules:
- **Only a nil `Baggage` inherits; an empty object clears it**, and what is set replaces the source's whole, never
  merged into it. The source's baggage is usually an identity, so a host that leaves it nil for a caller without one
  runs that caller's flow as the source's. The engine cannot tell the two apart, so the godoc says it. A nil map or
  pointer is set, and clears: `FlowOptions.MarshalJSON` encodes it as `{}`, since a null reads back as not set and would
  turn "no identity" into the source's on the way through a host's transport
  (`TestFlowOptions_JSONKeepsSetBaggageSet`).
- **Baggage that is not a JSON object is a 400 in all four operations** (`baggageObject`), as every dispatch reads it as
  an object and would fail the step. `Create` checks it **before** `LoadGraph`: a host that authorizes there must not be
  shown unreadable baggage as none. Pinned by `TestCreate_RefusesBaggageThatIsNotAnObject`. **What is stored is the
  JSON checked, never the `State` handed to `LoadGraph`**, whose map the host can write to
  (`TestCreate_StoresTheBaggageItChecked`). Inherited baggage is copied as stored and not checked: should it be
  unreadable, the new flow's first step fails, where dropping it would run the flow with no identity
  (`TestDerivedOptions_UnreadableInheritedBaggageIsNotDropped`).
- **A key other than the source's does not take the source's weight**, but the default unless one is set. A key runs at
  the lowest weight among its due steps, so one flow carrying another key's low weight would slow all that key has
  queued. The same key keeps the source's weight, since a host may pass its tenant on every call.
- **`DeleteOnCompletion` is never inherited**: unset is off.
- **The graphs are the source's, never reloaded**, so new baggage reaches `LoadGraph` only for the subgraphs spawned
  afterwards. A host that authorizes in `LoadGraph` checks the caller before it calls either operation.

Pinned by `TestDerivedOptions_OverrideWhatTheySet` (every flow and step row of the new tree, from a live source and an
archived one), `TestDerivedOptions_DeleteOnCompletionIsNotInherited`,
`TestDerivedOptions_Refused`, `TestDerivedOptions_DeleteOnCompletion` and `fixtures/baggageflow_test.go`.

**Create** - Creates a flow **and runs it**. Calls `LoadGraph` to fetch the graph, **validates it**
(`graph.Validate()` after a nil check), then inserts the flow row (already `running`) and its entry-point
step (`pending`) in one transaction and rings the doorbell - returning a running flow's key. The graph JSON is
frozen at creation. There is no separate start call.

**The frozen graph is permanent: do not add a way to move an open flow onto a new graph.** A flow's position is a
set of step rows naming tasks in the graph it was created with, plus cohort counters sized from that graph's
edges; under an edited graph a pending step can name a task that no longer exists, a cohort can await branches
the new graph never spawns, and there is no general rule for where such a flow resumes. Only `Create` and
subgraph spawn call `LoadGraph`; `Fork` and `Continue` copy the stored graph verbatim. Task implementations may
change freely behind stable names - that, and cancel-and-recreate via `Snapshot`, is the whole migration story,
and [Upgrading](https://docs.dwarf.run/operating/upgrading/) states it as the position.

**Every flow row holds its own copy of the graph JSON; do not move graphs into a shared table keyed by
`graph_hash`.** It would save a graph's bytes per flow - a few percent of the WAL at small payloads, less as they
grow - and costs three things:
- **Dynamic graphs defeat it.** A host may build a graph per flow, so distinct hashes can approach the flow count:
  the table dedupes nothing and adds a write to every `Create`. A URL cannot stand in for the hash, since one URL
  can serve different graphs.
- **Deleting a graph is a liveness question.** A row is removable only when no flow references it and no `Create`
  is about to reuse it, which needs an index on `dwarf_flows.graph_hash` and a grace period against that race.
- **The archive drops a day's tables whole**, taking each flow's graph with it. A shared table outlives the days, so
  it needs reference counts across them, or each day keeps its own copy of the graphs it references, which is the
  per-flow copy again.

Retention already bounds the copies along with everything else. Should a workload ever show large graphs repeated
across many flows, a table can still be added by a new migration.

*Create-time validation is load-bearing, not just doc-hygiene.* A `LoadGraph` returning `(nil, nil)` is a
clean 404 here (it would otherwise nil-deref in `EntryPoint()`); a structurally invalid graph is a 400. In
particular `Validate()` rejects a graph whose fan-out branches don't converge on a single fan-in - the shape
the empty-`forEach` fan-in shortcut depends on - so a malformed fan-in can't reach dispatch, where it would
silently *complete the flow* instead of firing the fan-in (skipping every downstream task: silent data loss).
`Validate()` is **pure**: it computes the fan-out-to-fan-in map into a local to run that check and stores
nothing on the graph, so only the author's definition is frozen into the flow's graph JSON. The routing map
itself is an engine-side optimization derived at dispatch from the frozen definition
(`internal/faninmap.New`, built beside the parse in the shared graph layer), not persisted - it is a pure
function of the structure, computed once per graph per replica rather than per step. The **subgraph-spawn** path
validates identically, but a spawn that fails (`LoadGraph`'s error or panic, a nil graph as a 404, an invalid one as
a 400, a load the task's budget cut short as a 408, a caller already at the depth limit as a 508, before `LoadGraph` -
see "Size and count limits") does not fail the caller step: `resolveFailedSpawn` resolves the park with no child, the error in
`subgraph_error`, and re-pends the step, so `flow.Subgraph` returns it exactly as it returns a failed child's. The
task then returns it (onError included) or `flow.Retry`s, which is how a task rides out a 503 for an absent worker.
**Do not fail the step at the spawn, nor route it straight to `graph.ErrorTransition`**: both skip the task, so a
503 cannot be retried and the two kinds of subgraph failure take different paths. Pinned by
`fixtures/subgraphspawnfailflow_test.go`.
**The spawn's `LoadGraph` runs within what is left of the task's budget - the task's context with its deadline and
without its cancellation, which the crew's interrupt fires ("Worker context"); do not give it a budget of its own.** The lease is the budget plus `leaseMargin`, and the margin is the engine's, for the
writes after the task. Given a fresh budget after a task that ran long, the load outlives the lease: lease recovery
takes the step back, the stale spawn's park matches no row, and the task runs again - on every recovery, for a task
that always runs long. A load the deadline cuts short is a 408 whatever the host returned, and a budget already spent
gets the 408 without calling the host; a graph that loads late is spawned, as a late task result is taken. Pinned by
the fixture's `the_load_ends_with_the_tasks_budget` (the load's deadline is the task's) and
`a_spent_budget_skips_the_load`. One
consequence for graph authors: a graph with no explicit transition to `END` (relying on "no matching
transition completes the flow") is rejected at `Create` - `Validate` requires an explicit `END` edge.
The engine has **no creation-time delay** (no `StartAt`):
every flow runs as soon as it is created. A flow that should wait runs author-side - an entry **gate** task that
calls `flow.Sleep(until)` for a one-shot durable delay, or an interrupt-first entry task + `Resume` (staged
start) - and recurring schedules are an external concern (a host/cron service that calls `Create`/`Run` on a
schedule), never the engine's.

**Snapshot** - Returns a `*workflow.FlowOutcome` for a flow at the current moment. For terminal statuses
(`completed`/`failed`/`terminated`/`cancelled`) it returns the flow's `final_state` (plus
`Error`/`TerminateReason`/`CancelReason`) - a terminated flow has none, its `State` empty; for
`interrupted` it returns the interrupted step's merged `state+changes` and its `interrupt_payload`. When the
flow has several interrupted steps, Snapshot reports one - the one
the flow row records (`stopped_step_id`), then the earliest-`updated_at` (`step_id` tiebreak), *not* by
`step_depth` - which is the one `StoppedTaskName` names; `Interrupts` lists them all. **The record must come first:** the interrupt that commits its flow-row write first is
recorded, and a sibling can write its step earlier (or in the same millisecond) yet commit later, so ordering by
`updated_at` alone reports a different interrupt than `StoppedTaskName`. Pinned by
`fixtures/interruptselectionflow_test.go`'s `TestInterruptSnapshotFollowsTheRecordedInterrupt`. For a `running` flow it returns the status with an **empty `State`** -
dwarf does not reconstruct live in-flight merged state (a fan-out included). Exposing a
live fan-out snapshot is a deliberately-deferred decision; confirm against product intent before implementing.

**Resume** - Answers one interrupt, by the key of the flow that asks and the interrupt's name. The flow can be a
subgraph child, the one lifecycle mutation that takes such a key: a name belongs to one flow, so the key says which
prompt is meant, where the root's would stand for every flow beneath it. The name is not looked for in other flows of
the tree. `findPrompt` finds the step (`namedPromptSQL`, through `idx_dwarf_steps_interrupt_name`): one that waits is
`interrupted` and owns no park, one answered or ended is a 409, and with none the answer is stored ("An answer that
comes first", below). The chain is the walk up from the flow (`surgraphChainIn`), so the cost is the
flow's depth, whatever the size of the tree. Records resume data on the leaf's `resume_data` column (the leaf
already has `interrupt_done=1`, set when the task armed `flow.Interrupt`); on re-dispatch the task's `flow.Interrupt`
call returns that data with `yield=false`. Resume data is **not** merged into `state`/`changes` - the task receives it
as the return value. The chain is then woken from the leaf up (`wakeChain`, `chainwake.go`): the leaf reset to
`pending`, each caller re-parked on its child only once that child holds no interrupted step, and each flow set
`running` only once it holds none. The flow returns to `running` only when no interrupted steps remain.
- **Do not re-park every caller of the chain.** Two interrupted leaves under one caller - a fan-out inside a subgraph -
  both run through it: re-parked when the first is resumed, it leaves its flow, and so the root, with no interrupted
  step, so the root reads as running while the second leaf waits on its human, and every later Resume, which requires an
  interrupted root, is a 409. Walked from the leaf up, the walk stops at the first flow that still holds an interrupted
  step: its caller, and every flow above it, stay interrupted.
- **A caller left interrupted takes the prompt still waiting:** each one's `interrupt_payload` is set, bottom-up, to
  that of the step its child flow now records it stopped at (`repointPrompts`). An interrupt writes its payload onto
  every caller of its chain whose payload is empty, so a shared caller holds the first leaf's prompt; kept, Snapshot of
  the root would report the prompt just answered.
- **The leaf flip requires a leaf** (`parked_child_flow_id=0`), beside its lease. A caller whose child waits is
  interrupted too, and can hold a name of its own, from before a `flow.Retry`. Only a caller owns a park - the interrupt
  leaves the owner the spawn wrote - so `findPrompt` leaves it out, and the flip rolls back as a 409 if a selection
  did not: flipped pending, it would run while its child waits. Pinned by `TestWakeChain_ACallerIsNeverWokenAsALeaf`
  (fails without the guard) and `TestInterrupts_ACallerThatAskedBeforeIsNoPrompt`.
- **The steps are locked before the flows**, the order `handleInterrupt` takes the same rows in: the first statement
  writes every step of the chain, then the root's row is locked, and each flow's interrupted steps are read under
  both - its earliest through the partial `idx_dwarf_steps_interrupted` (`nextInterruptedSQL`), since the stops job's
  walk wakes every leaf of a wide flow one at a time, and through the flow index each wake would read the whole flow.
  MySQL and MariaDB, with no partial index, read it through `interrupted_flow_id` and `interrupted_at`
  (`nextInterruptedMySQL`), which the interrupt sets and every write out of `interrupted` clears, as they read
  Snapshot's prompt and Interrupts' selection (`internal/migrations/CLAUDE.md`). Any other interrupt or wake through the
  chain shares a caller with it - the root's own caller of the subtree - and waits there.

Pinned by `fixtures/sharedcallerinterruptflow_test.go` (two leaves under one caller, one level and two levels down,
each resumed in turn; it fails with every caller re-parked, and with the prompts not re-pointed).

**The leaf flip is fenced on the leaf's `lease_seq` as the query that SELECTED the leaf read it**, not on
`status='interrupted'` and the name alone: `flow.Retry` re-runs the same step row, which can ask again under the same
name, so after another Resume a flip fenced on those hands the stale Resume's payload to that later asking. Every asking
follows a claim, which raises `lease_seq`. **Do not re-read the generation after the selection**, and **do not look the
name up again when the flip matches nothing**: either takes the later asking for the one selected. A zero-row flip rolls
back with a 409. Pinned by `TestResume_ConcurrentResumesOfOneLeaf` and `TestResume_StaleResumeOfAReinterruptedLeaf`
(frozen right after the selection and just before the transaction, with and without a sibling).

**An answer that comes first is stored** (`earlyresume.go`), since a client called back cannot know whether the flow has
asked yet, and the interrupt that asks under its name takes it. `dwarf_early_resumes` holds only such answers, by flow and
name; one whose prompt waits goes straight to the step.
- **The two meet under the lock of the asking flow's row.** `storeEarlyResume` locks it and looks for the prompt again;
  the interrupt looks for an answer after its write of the flow rows. Whichever is second sees the first. Without the
  second look an answer is stored beside a prompt already raised, which then waits for good. Pinned by
  `TestEarlyResume_MeetsItsPrompt` (each order held at a checkpoint) and `TestEarlyResume_RacesItsPrompt`.
- **Do not wake a step in the transaction that stores**: a wake locks the steps before the flows, the reverse order. A
  prompt found there rolls it back (`errPromptRaised`) and the Resume starts over, a few times at most. It is the only
  path that does: one that selected a prompt and lost it is a 409 (above).
- **The interrupt that finds an answer interrupts its chain and wakes it again in its one transaction** (`wakeChain`),
  so nobody sees the flow interrupted, and a sibling still waiting keeps its callers interrupted. It signals no stop. A
  generated name is not looked up.
- **`flow.Retry` keeps the name and clears `interrupt_done`**, which is how `findPrompt` tells a step that may ask again,
  for which an answer is stored, from one answered. So a late duplicate of the first answer can answer the second
  asking, under one name: the same question to the same person, accepted (`TestEarlyResume_AfterARetry`).
- **A root's terminate bit is read without its lock:** an answer stored as a Terminate lands came before it.
- **An answer nobody takes** - a misspelled name, another flow's key, a branch not taken - stays while its flow is open,
  however long, and is the early-resumes job's once it has closed (`internal/janitor/CLAUDE.md`). There is no cap on how
  many a flow holds; who may call `Resume` is the host's.

**Terminate** - Stops a running or interrupted tree, forcefully and unconditionally: every step of it that comes up for
dispatch is failed `terminated` without running, routed to no `onError`, and the tree closes `terminated` from the
bottom up. The call only asks. It marks the root - the terminate bit in its `parked`, the reason in `cancel_reason`
(surfaced as `FlowOutcome.TerminateReason`), `unpark_after_ms=1` - in one statement, and returns; the drain is below
("A terminating tree drains through dispatch"). Must be addressed by the **root** flow key (400 on a subgraph-child
key), 404 on an unknown one. A closed root, an archived one, or one already terminating is a no-op returning nil, the
first reason kept, so a retry after a lost reply changes nothing (`TestLostCommit_Terminate`).
- **The mark writes the root's row and no other**, guarded on the root open and its bit clear, in a write-first
  transaction of its own. It waits only behind a transaction holding the root's row - a flow's closing write or
  Resume's wake, which can run to the Medium deadline, or Cancel's mark - and it takes no step lock, so it meets no
  completion, revive or spawn in a lock order. Its cost does not grow with the tree. Pinned by
  `TestTerminate_TakesNoStepLock` (every step row of the tree and the child's flow row held by another transaction,
  on PostgreSQL and MySQL).
- **Until the root closes, the tree reads as what it is**, running or interrupted, with `Terminating` set on its
  `FlowOutcome` and `FlowSummary` (under "FlowOutcome and side-channel signals").

*Down only - Terminate never walks up.* It is addressed only by the **root** flow key (a mid-tree key is
rejected), so it has no ancestors to walk: `surgraphChain`, the up-walk
helper, has no role here and would find nothing above a root. Every termination the engine performs is
down-only or one-level: a root-addressed Terminate marks a root, which has no ancestors; the orphan sweep starts at a
child whose ancestor chain is already terminal; and a child terminalizing settles its *one* caller step by
`surgraph_step_id` (a PK), not by walking to the root. (`surgraphChain`'s users are `handleInterrupt` and
`Fork`.)

**`terminateSubtree` is the orphan sweep's** (`terminateOrphanedSubtree`): one transaction that terminates every open
step of a subtree, locks its flow rows, terminates the steps again, and closes each flow `terminated` with its own
UPDATE, batched, with no final state - built so that neither a step created mid-transaction nor a subgraph spawned
since its first scan escapes (the rules are under the orphaned-child sweep in "Background Recovery"). A subtree already
terminal is a no-op returning nil. A zero-row flow UPDATE (a racing terminalization) **rolls the transaction back**
rather than committing: the step writes would otherwise flip a straggler on a frozen tree, and the post-commit loop
would count every flow in it as ended a second time. The race pins that hold it against the writes it meets drive it
directly (`terminateTree` in `racepins_test.go`).

**Every UPDATE of the steps of a list of flows goes through `updateFlowSteps` (`flowsteps.go`)** - `terminateSubtree`'s
two step passes and its lease bump, the orphan repair's rewind. A list of flows, even one flow, bounds nothing: a
`forEach` keeps its branches in one flow, so one flow can hold any number of open steps, or of completed ones still
advancing (queued at a fan-in, or left by a crashed worker until the orphan repair), and a statement over it can lock
every flow on the shard out until the transaction commits:
- **On SQL Server** a statement taking ~5,000 row locks on a table escalates to a table lock. The ids are read first
  and updated by primary key, 2,000 a statement, which keeps `terminateSubtree` one transaction: locks of earlier
  statements do not count toward the threshold, and a termination of 131,072 steps held ~137,000 row locks without
  escalating. `UPDATE TOP (n)` passes are no substitute: a pass ends only when its rows stop matching, and the lease
  bump's never do.
- **On MySQL and MariaDB** the statement names `idx_dwarf_steps_flow_id`. At REPEATABLE READ, with one flow 11% of
  `dwarf_steps`, MariaDB scanned the whole table and locked every row, and MySQL served the lease bump from the
  status index, whose range locks the gap every step completing on the shard inserts into. Either way every flow
  on the shard waited; at READ COMMITTED neither did. The flow index still locks the gap after the flow's last step
  until the termination commits, and while the flow is the shard's newest, a new flow's first step waits on it.

Pinned by `TestTerminate_AWideOpenFanOutLeavesTheTablesUnlocked` (8,192 open steps, and 8,192 advancing ones; the
termination held after its rescan while a flow runs beside it, with a newer flow after the wide one), and by SQL
Server's escalation count in `TestOrphanRepair_AWideFlowRewindsWithoutEscalating` (fails with a statement over the
flow).

**Cancel** - The graceful counterpart of Terminate: a cancellation is delivered as an error on the `onError`
transition of each step it covers (detectable with `workflow.IsCancelled`), so an author can catch it and recover. A
Cancel stops a flow from progressing: every step that starts after it is covered, and a step already running finishes
as its own. Root-only (400 on a subgraph-child key), 404 on an unknown key, and a no-op returning nil on a closed flow,
on one being terminated - Terminate wins, and its reason stands - and on one cancelled already: a flow is cancelled
once, so a repeat, a retry after a lost reply included, changes nothing - a re-mark would cancel a flow its author had
recovered (`TestCancelOncePerFlow`).

*The call only asks, on Terminate's machinery* (`cancel`). One short transaction locks the root - open, no stop bit,
`cancel_watermark=0` - reads the shard's highest step id as the cutoff C (`highestID`), and writes, in one statement,
the cancel bit in `parked`, C in `cancel_watermark`, the reason in `cancel_reason` and `unpark_after_ms=1` (the stops
job's work due at once). It writes no step and no other flow, so its cost does not grow with the tree and it meets no
completion, revive or spawn in a lock order. Pinned by `TestCancel_TakesNoStepLock` (every step row of the tree and the
child's flow row held by another transaction, on PostgreSQL, MySQL and MariaDB) and
`TestCancel_AWideOpenFanOutWritesOnlyTheRoot`.
- **The stop bits are tested in the root's lock**, the transaction's first statement: the locking read (the `touch`
  flip elsewhere) re-tests its predicate on the row it waited for, so a Terminate either committed first and is
  seen, or waits and marks the root after. Read before the lock, the bits miss a Terminate landing in between, and
  the mark replaces its reason in `cancel_reason`: the tree closes `terminated` with the Cancel's reason. Pinned by
  `TestTerminating_ACancelReadBeforeTheMarkKeepsTheTerminateReason` and `TestTerminating_ACancelWhoseRootLeftIsANoOp`,
  both held at `CheckpointCancelBeforeWatermark`, each failing with its guard removed.
- **C is read after the lock, as the transaction's first plain read.** A root-flow transition holds the root's row
  while it inserts, so a step it commits while Cancel waits must be at or under C: its claim may already have run it
  without the bit. At REPEATABLE READ, MySQL and MariaDB fix a transaction's snapshot at its first plain read, so a
  plain read ahead of the lock takes C from before that step. **Do not read C in the lock's statement**: a PostgreSQL
  statement's subquery reads the snapshot taken before its lock wait. **Nor in a subquery of the UPDATE that writes
  it**: on MySQL a subquery inside DML share-locks the steps it reads after the root is locked, the reverse of the
  steps-then-flows order the lifecycle mutations take. Pinned by `TestCancel_TheCutoffCoversAStepCommittedWhileItWaited`
  (fails with C read before the lock), which CI also runs at REPEATABLE READ on MySQL and MariaDB.
- **C is an id, never a time**: a millisecond clock ties a fast step with the Cancel (measured: ~1 run in 4 lost it).
  It needs a shard's ids allocated in increasing order, every id allocated after the read above it - not commit
  order, which no dialect gives under concurrency (`highestID`, `TestHighestID_AnIDAllocatedAfterTheReadIsAboveIt`).
  One writer per shard gives it; PostgreSQL holds it only at its sequences' `CACHE 1`, the `BIGSERIAL` default, since a
  larger cache gives each session its own block of ids, and a multi-primary `auto_increment_increment` breaks it too.
  Either loses covered steps silently. `highestID` takes no shared lock: on SQL Server without
  READ_COMMITTED_SNAPSHOT a locking `MAX` waits on the newest row while its insert is uncommitted
  (`TestHighestID_AnOpenInsertDoesNotHoldTheRead`).

*Coverage is decided once, at the claim* (`claimCoverage`, `coverage.go`), and carried in the dispatch (`d.covered`).
Under the root's cancel bit a claim covers its step when the step carries `cancelling=1` - a fan-in its cohort's
resolution covered, or the replay of a covered run - or by `coveredByCutoff`: its id is at or under C - it existed at
the Cancel - or it inherits: above C, its predecessor at or under C and unmarked, so the predecessor's run was claimed
before the Cancel and passes the cancellation on. Inheritance is one hop. The predecessor's mark is read only for a step
above C under the bit, so an uncancelled flow pays no extra round trip. A step stays as the rule decides it: C is fixed,
nothing marks a step while it runs, and a predecessor's mark is final before its successors exist - the run that ends
it writes the mark with its outcome. Pinned by `TestCancelInTransitionGap` (and its wide fan-out),
`TestCancelCoverage_ARunningStepPassesItOn`, `TestCancelCoverage_APendingStepAtOrUnderTheCutoffIsPreempted` and
`TestCancelCoverage_AChildStepInheritsAndItsCallerTakesTheCancellation`.

`cancelling` means **the cancellation reached this step**. It is written at a covered fan-in's insert (below), and
when a run its claim covered ends: the preemption's route to its handler, a held caller's completion write, and every
step `failStep` settles `cancelled`. **Do not write it to a running or pending row**: the claim reads it beside its
root's bits (below), and a mark newer than the bit read with it takes a re-read of the root, which covers only the
one path that can split them.

- **A covered step is preempted**: `ExecuteTask` is skipped and `cancelmarker.New(reason)`, the root's reason read
  with the bit, takes the path a task error would - its `onError`, else `failStep` as `cancelled`. Every covered step
  is preempted alike, an error handler included: a step running at the Cancel that fails into its handler E routes its
  real error there, and E, a next step like any other, is preempted to E's own `onError`, or fails `cancelled`. The
  real error stays on the failing step, as the `onErr` in its changes, which `Step` returns. Retry-rewound, sleeping
  and resumed-interrupt steps all arrive at a claim, so none needs a check of its own. **The handler of a preempted
  step is exempt** - its predecessor is marked - and so is everything after it: that is how a flow recovers. Pinned by
  `TestCancelCoverage_ARunningStepsErrorHandlerIsPreempted` and `fixtures/gracefulcancelflow_test.go`.
- **A step running at the Cancel completes as its own**: its changes and its transition stand, and the step after it
  is covered at its claim. A flow whose last step was running completes: Cancel stops progress, and a flow already
  done has none left (`TestCancelCoverage_ARootsRunningLastStepCompletesIt`). Its Retry re-pends it, and its next claim
  covers it by its id.
- **A replay keeps the verdict its run recorded on the row** (`claimCoverage`'s replay exit): a run claimed before the
  Cancel replays its transition, and its successors inherit at their claims; a covered run's replay finishes the
  cancellation the run left outstanding (below). **Do not decide a replay's coverage at its own claim**: it reads the
  bit, so it reroutes a step whose run completed before the Cancel reached it, and a lost worker changes which handler
  receives the cancellation. Pinned by `TestCancelCoverage_AReplayKeepsItsRunsVerdict`.
- **A subgraph caller revived after its child (`subgraph_done=1`) is held, never preempted.** Covered, it runs once
  more holding the cancellation (`d.held`), so its code sees what its child did, and then takes the cancellation on its
  own `onError` whatever it returns - nothing, the cancellation (`flow.Retry` and `flow.Redeliver` return it rather than
  arm, under "A Redeliver re-pends the step as it stands"), or a real error E of its own. Its run's changes stand and
  nothing it asked for is honored: `outcome` hands the rest of the dispatch a fresh carrier with the run's changes and
  no request. Its completion write records the changes and `cancelling=1` on no error route, with E in the step's
  `error` column; `rerouteCancelled` then routes it to its handler with `onErr` added, or `failStep` settles it
  `cancelled` and keeps E (`error=CASE WHEN error<>''...`: only a held caller's completion leaves an error on a step not
  yet terminal, and Fork's leaf reset clears it). A worker lost between the two writes leaves the step marked and not
  error-routed, which its replay finishes. **Do not let a held caller take the ordinary error route first**: that
  commits E as the route, and a worker lost before the cancellation is rerouted leaves a replay that delivers E to
  the handler. Pinned by `TestCancelCoverage_AHeldCallerLostBeforeItsRouteIsFinishedByTheReplay` (held at
  `CheckpointBeforeCancelRoute`), `TestTerminate_FencesACancelRoute`, `TestPersist_CancelRerouteWriteIsPersisted`,
  `TestPayloadSize_CancelRerouteIsChecked` and `fixtures/redeliverflow_test.go`.
- **An interrupted step resumed after Cancel IS preempted.** Its resume data is new input arriving after the
  cancellation; running on it would keep a cancelled flow acting on a human response.
- **A subgraph asked for after the Cancel is not started** (`parkCaller` in `parkSubgraph`). The spawn reads the root's
  bits and C beside the park, and a caller the rule covers - its claim read no bit, and no terminate bit is set - rolls
  the spawn back (`errSpawnCancelled`) and resolves as a spawn that failed before any child existed, with the
  cancellation (`resolveFailedSpawn`, one fenced write). Revived, its claim covers it again and it runs held, so
  `flow.Subgraph` returns the cancellation and its `onError` receives it. A spawn that fails before the park after the
  Cancel - its input, its `LoadGraph` - lands the same way, the caller's own error kept. **Do not spawn the child born
  cancelled**: its first step's `onError` runs the child on after the Cancel, with nothing to undo. Under the
  terminate bit the spawn goes through and its child is preempted terminated. The read is a plain `SELECT` batched
  with the park - never a subquery inside the park or an INSERT: on MySQL that share-locks the flow row after the
  caller's step, against `failFlowTx`'s flow-then-steps order. Pinned by `TestCancelCoverage_ACoveredSpawnStartsNoChild`,
  `TestCancelCoverage_AHandlerSpawnsAnOrdinaryChild` and `fixtures/cancelspawnflow_test.go`.
- **A fan-in whose cohort resolves under the cancel bit is decided over every exit** (`resolveCohort`, `fanInRow`),
  not from the arrival that resolved it, its recorded predecessor. It is born covered - `cancelling=1` written in its
  insert's transaction - when an exit existed at the Cancel and ran uncovered (at or under C, unmarked), so it runs
  only if every branch reached it through a handler of the Cancel or a step after one. **Do not decide it by
  inheritance alone**: the outcome then turns on which branch arrives last - a branch running at the Cancel covers the
  fan-in, a branch handler exempts it - and a branch running for minutes decides it. The bits and C are those the
  resolving arrival's claim read: a root-flow arrival claimed before the bit is at or under C and ran uncovered, so the
  fan-in inherits from it. A child's can sit above C, inserted between the Cancel's read of C and its commit, so a
  child's arrival whose claim read no bit reads its root, batched with the cohort read. The lone and the batched
  arrival both resolve through `resolveCohort`. Pinned by `TestCancelCoverage_AFanInIsDecidedOverEveryExit` (both
  arrival orders, and the fan-in's own handler recovering), `TestCancelCoverage_ABatchedResolutionIsDecidedOverEveryExit`,
  `TestCancelCoverage_AChildFanInResolvedAboveTheCutoffIsDecidedOverEveryExit` and
  `TestCancelCoverage_AFanInReachedOnlyThroughHandlersRuns` (exits, not every member), and the generated histories of
  a cohort whose branch has a handler (`TestHistories_CohortRecover`), whose floor requires a fan-in only its exits
  cover.
- **The claim reads the step's mark and its root's bits, reason and C together** (`claimFlowFrom`, joined into
  PostgreSQL's claim as the terminate bit is), and **a mark read with no cancel bit reads the root again**. A mark is
  written at a fan-in's insert, after its resolving arrival read the bit, or by the run that ends the row, after a
  claim that read it; but a PostgreSQL claim re-checks a step row another transaction changed while its root join
  keeps the statement's snapshot, from before the Cancel. For a fresh fan-in that change is a rival's claim, which
  leaves the row no longer pending (`TestClaim_ACoveredFanInHeldBehindARivalClaimIsLost`). A covered run's row is
  pending again at once when its dispatch's recovery (`recoverStep`) re-pends it after its completion, with no lease to
  wait out, and passes the claim's due checks within the database millisecond the claim began in: read from the old
  snapshot, its replay would deliver a cancellation with no reason. **Do not drop the re-read on the strength of the
  lease**: that reset waits out none. Pinned by `TestCancelCoverage_AMarkReadWithAnOlderRootReadsTheRootAgain` (the
  split forged at `CheckpointClaimRead`; without the re-read the handler receives no reason).

*The stops job wakes the covered waits, and does nothing else* (`cancelSteps`, under the cancel bit without the
terminate bit; its discovery and pace are `internal/janitor/CLAUDE.md`'s): a sleep, a Retry's or a Redeliver's
backoff made due and unparked (under "A long wait is parked"); an interrupted leaf woken with its chain as Resume wakes one, keeping no record, so its claim
preempts it and its prompt is withdrawn. It never touches an executing step, and a parked caller is covered by its
claim when its child revives it. An uncovered step is left alone - a recovered handler's sleep keeps its time and its
interrupt waits for its human (`TestCancelWalk_LeavesARecoveredHandlersWaitsAlone`). A page's predecessors are read
once, in one statement, and a page is half the round's remaining budget so both fit it
(`TestCancelWalk_ReadsASharedPredecessorOnce`, `TestCancelWalk_KeepsAPageAndItsPredecessorsInTheBudget`). Pinned by
`TestCancelWalk_WakesTheCoveredWaitsAndLeavesTheExecuting`, `TestCancelWalk_AWokenLeafLeavesNoRecord`,
`TestCancelWalk_APartialWakeThroughASharedCaller`, and the generated histories, whose model wakes the covered waits at
the walk (`historymodel_test.go`'s `cancelMark`).
- **A subgraph caller its child revived is left at its time, covered or not** (`subgraph_done=1`). Its claim runs its
  task again, held, and a revived caller is pending with a later `not_before` only on a Redeliver's backoff or a
  take-back's rerun time, behind a host call that may still be running; made due, the two runs overlap. So a caller
  backing off a Redeliver under a Cancel waits out its backoff. **Do not move the skip into `makeDue`**: the terminate
  path shares it, and there the claim preempts the caller before any host call. Pinned by
  `TestCancelWalk_LeavesARevivedCallersRerunTime` (fails with the skip removed).
- **Each walk has a fixed end** - the shard's highest step and flow ids as it begins, Terminate's too - so a tree adding
  steps as fast as the walk reads them cannot keep it from its end; what lands past the end came after the Cancel, and
  its claim reads the bit (`TestCancelWalk_EndsAtItsFixedEnd`).
- **A walk at its end ends the Cancel's work** (`clearCancelWork`): `unpark_after_ms` cleared, the root open, the
  cancel bit set and the terminate bit clear. The bit and C stay, which coverage reads until the root closes. Nothing
  makes the work due again, so a walk clears it whenever it began: a stale one - a janitor's from before an ownership
  handoff - clears work the current walk is also doing, and a wait begun between the two waits its time, as one begun
  after any walk does.
- **A running step's interrupt waits for its human.** At or under C, so covered, it makes no progress either way: a
  walk that reaches its prompt after it is raised withdraws it, and a prompt raised after the walk passed waits, its
  Resume's claim preempting it by its id. **Do not re-arm the root at the interrupt** to guarantee the walk: the walk
  cannot tell this prompt from one that existed at the Cancel, so the guarantee needs that distinction kept, and an
  interrupt is honoured at its write, never a conditional write read for its row count - the class that breaks the
  MySQL fence (see "Lease fencing"). Pinned by `TestCancelWalk_ARunningStepsPromptInEitherOrder`.
- **Do not defer a cancelling tree's claims until the walk ends** (a freeze): it closes none of the races below, since
  the steps already running finish whatever the claim does, and it stalls a recovered handler for the walk's length.
  **Nor refuse Resume while the work is due**: Resume and the walk's wake race on the leaf's lease, and the loser's
  wake rolls back.

*Until the work ends, the tree reads as what it is, with `Cancelling` set* on its `FlowOutcome` and `FlowSummary`
(`cancellingNow`: the flow open, its root carrying the cancel bit without the terminate bit, and the work due), read
from the root as `Terminating` is (under "FlowOutcome and side-channel signals"). An interrupted flow that is
`Cancelling` is not `Stopped()`: its interrupt may be one the walk is about to wake, so Await waits for the work to end
and the latch's detector settles no such key (`awaitStopped`), as for a terminating tree. Once the walk clears the
work, Await returns an interrupt the walk left `interrupted` - a handler's, or a prompt raised after it passed. Pinned
by `TestCancelling_*` and `TestFlowOutcome_Stopped`.

*A retry or interrupt request made by a step running at the Cancel is honored, not intercepted.* Its next claim covers
it by its id: a rewound retry is preempted when its backoff ends - made due by a walk that reaches it, while one begun
after the walk passed waits its time - and an interrupt as above. Do not intercept each request kind at its own write (a
CASE on the park, on the rewind, a rollback on the interrupt chain): built, it multiplied dialect branches at four
sites, and its conditional writes are the class that breaks the MySQL fence.

*The accepted races* - each a step whose claim read the root before the Cancel committed, so it proceeds uncovered:
- **The cancellation reaches the tree through what it left**: its successors by inheritance, a child it closes through
  its caller, a cohort through its fan-in, decided over its exits. Within about a second and a walk - unless the step
  that takes it sleeps or backs off after the walk passed: that sleep or backoff waits its time, with `Cancelling`
  already false.
- **Root-flow and child-flow steps do not race alike.** Cancel holds the root's row, so a root-flow step committed
  before Cancel commits is at or under C. A child-flow successor can commit between the read of C and Cancel's commit,
  above C, and run before the bit is visible; inheritance is one hop, so its own successors inherit nothing, and the
  child's line runs on until the child closes and its covered caller takes the cancellation - unbounded if the line
  reaches an uncovered interrupt or a long sleep. A spawn whose read came before the Cancel committed is the same: its
  child is ordinary and runs to its end. The window is one `UPDATE` and its commit.

*`cancel_watermark` and `cancelling` are not copied by Fork*: a fork is not under cancellation, so none of its steps
may pass one on. The claim takes a step's own mark as its coverage with or without the bit (`claimCoverage`), so a
copied mark would make a covered run's replay take its cancellation in the fork (`TestFork_ACoveredRunReplaysUncovered`).
Fork does copy the origin's `cancel_reason` (under **Fork**).

*Under the root's cancel bit a flow closing `cancelled` takes the reason its close read with the bits* (`failFlowTx`'s
`lockRootStops` for a root, `rootStops` for a child), into its own `cancel_reason` and into the error `flowLossError`
delivers, whatever cancellation its last loss carried - a child's own handler may have re-raised another. Pinned by
`TestCancelling_AChildClosesWithItsRootsReason`, `TestCancelling_ALossClosingAsATerminateLandsKeepsTheCancelsReason`
(held at `CheckpointLossRootRead`) and `TestCancelling_AForeignCancellationClosesWithTheRootsReason`.

*The flow resolves `cancelled` only if EVERY unrecovered loss was a cancellation; one real error makes it
`failed`.* A real error must always win visibility over an incidental cancellation, and the terminal status is
immutable, so the decision is made per loss, never from "was Cancel called on this flow". `cohort_cancellations`
counts, beside `cohort_failures`, the losses that were cancellations; `propagateCohortFailure` carries a
`cancelled` flag up through nested cohorts, and a cohort that resolves passes on a cancellation only if
`cohort_cancellations == cohort_failures` - so a real failure anywhere below makes every enclosing resolution a
failure. A trunk step decides from its own error (`workflow.IsCancelled`). **A `cancelled` step counts as a
loss everywhere a `failed` one does** (`cohort_failures`, Fork's frame count), and Fork counts
`cohort_cancellations` by the same rule the counters apply: a branch is a cancellation if every loss in it is a
cancelled step, or an inner cohort that resolved as one. Get that wrong and a fork resolves `cancelled`, or converges,
where the original failed.

*`flowLossError` picks the error a resolving flow delivers to its surgraph caller.* It runs inside
`failFlowTx`, the one in-transaction flow-fail that `failStep` and the cohort-fail branch in `processStep` both
call (with `endLostFlow` as the shared post-commit tail), so the two paths cannot disagree on a lost flow. A cancelled flow delivers the
cancellation; a failed flow delivers a REAL failure even when the loss that resolved it was a cancellation (it
samples a `failed` step's error) - a cancellation marker on a failed flow would have `IsCancelled` report true
for it. The flow's own `error` column gets that failure's text for a failed flow and nothing for a cancelled
one (`flowErrorText`), whose explanation is its `cancel_reason` - as a terminated flow's is - so the lists and
`Snapshot` agree that a cancelled flow carries no error.

*`subgraph_error` holds the delivered error's `TracedError` JSON, stack stripped, not its message*, and the claim
decodes it (`subgraphErrorOf`) for `flow.Subgraph` to return. That is what carries the cancellation marker across the
boundary - a cancelled child reaches its caller as an error `IsCancelled` recognizes, so a caller that returns it
resolves `cancelled` - and it keeps a real child error's status code and properties, which a bare message lost. The
column is a JSON column, `{}` for no error (`subgraphErrorOf` maps it to none); its writer, inside the child's
terminating transaction, keeps only the message, status code and fault code when the properties would make the
JSON unstorable (it does not encode, or `checkPayload` refuses it), since a failure write that cannot land is read by
the classifier as the database being down. The fault code is kept then only if it is at most `maxFaultCodeBytes` of storable text: it came
from the task, like the properties, and the fallback must fit whatever the error held.

**Never pass a stored or operator-supplied string as `errors.New`'s pattern.** It counts every `%` as a format
verb consuming a trailing argument, so `errors.New(msg, errors.StatusCode)`-style calls silently lose the status
code or a property when `msg` contains `%`: `cancelmarker.New("50% off")` yielded `flow cancelled: 50%!o(...)` and
lost its marker. Pass the text as an argument, `errors.New("%s", msg, ...)`.

Pinned by `fixtures/gracefulcancelflow_test.go`, which the SQLite suite alone cannot vouch for - run it against
a MySQL-family server as well.

**A terminating tree drains through dispatch** (`stops.go`). A root asked to terminate - by Terminate, or by the
flow expiration (under "Data Retention") - carries the terminate bit in its `parked`, with its reason in
`cancel_reason` and `unpark_after_ms=1`, the stops job's work due at once (`internal/migrations/CLAUDE.md`), and
nothing else is written: every step of the tree that comes up for dispatch is
failed `terminated` at its claim, and each flow closes through the failure accounting it already has, from the bottom
of the tree up, so the root closes last.
- **The claim reads the root's bits beside its flow's row** (`claimFlowFrom`): joined into PostgreSQL's claim, and
  into the flow read that follows the claim elsewhere, so no round trip is added. A root's own step looks no root up
  (`NULLIF`, as `summaryJoins`). On PostgreSQL the join reads the claim statement's snapshot, so a claim whose
  snapshot predates the mark runs its task, and its later writes meet the mark below.
- **A claimed step under the bit is preempted before `load`** (`preemptTerminated`): no graph parse, no ref resolve,
  no task, and `failStep` with `terminatedError`, routed to no `onError` - Terminate is forceful. A subgraph caller
  revived after its child is preempted too, as is a replay. `failStep` writes such a step `terminated`, with no error.
- **A step running when the mark lands finishes, and its transition goes through:** its successors - a fan-out's
  included - and a subgraph it spawns are inserted and preempted at their claims. Do not guard the transition on the
  bit: on the resolving cohort arrival's deferred grab, and the batched path's, a bail commits the counter bump with no
  fan-in inserted and no `failFlowTx` run, so nothing would touch the flow again and the root would never close.
- **A flow under the bit closes `terminated` whatever its losses**, with the root's reason, no error and no final
  state (`terminateLostFlowTx`); a child delivers the termination to its caller, which its claim preempts. **The root
  decides under its own row's lock** - `failFlowTx` takes it first (`lockRootStops`), `completeFlow` reads the bits
  back from its grab - and its closing write clears every bit, `parked` last (MySQL evaluates `SET` left to right),
  and sets `unpark_after_ms` from them (`closedUnpark`: due for deletion when asked, else none, a completed
  DeleteOnCompletion root its grace). Decided from an earlier read, a root failing as a mark lands would close
  `failed` after the Terminate committed, and a Delete or an expiration asking for deletion once stopped would return
  while the close went on from the bits it had read: the tree archived, not deleted
  (`TestTerminateDrain_ADeleteDuringTheRootsCloseIsKept`). A child reads its root's bits with a plain read
  (`rootStops`): one closing in the instant of the mark keeps its own outcome, a true one, and the root still closes
  `terminated`. A flow whose last step completes under the bit closes `terminated` too, not `completed`: a root
  from its grab's read, a child from the plain read of its root that `completeFlow` batches with the grab, its
  termination delivered to its caller.
- **The stops job wakes what dispatch would not reach** (`stopPass`; its discovery, positions and pace are
  `internal/janitor/CLAUDE.md`'s): a pending step due later or parked asleep - a Sleep, a Retry's or a Redeliver's
  backoff - made due and unparked; an
  interrupted leaf woken with its chain, from the leaf up, by Resume's routine (`wakeChain`), so each caller is
  re-parked only once its child holds no interrupted step and a caller is never claimed before its child closes -
  every flow keeping the step it records it stopped at and every caller its prompt (`keepStopped`); an
  executing step taken back from its worker, with lease recovery's fence (`takeBack`: the run and the generation read,
  a new generation, and `parked=0`, so a park its worker lands first wins - a park bumps no generation, so without it
  the take-back writes the parked caller pending, which nothing claims or recovers:
  `TestTerminateDrain_ATakeBackLosesToAParkCommittedFirst`). Unlike lease recovery's take-back it makes the step due
  at once, with no rerun time: its claim preempts it before `load`, a revived subgraph caller included, so no host is
  called while the abandoned run may still be going (`TestTerminateDrain_ARevivedCallerTakenBackRunsNoTask`, fails with
  a revived caller exempted). A parked or interrupted caller is left to
  its child, and a step pending and due to dispatch. The task of a step taken back runs on to its end or its budget,
  its writes fenced. **The job cannot set pending steps `terminated` itself:** a cohort resolves only when every
  branch has been counted, which only `failStep` does.
- **A caller parked on a child that closed without settling it is the wedge sweep's, as anywhere** - a lost revive or
  delivery, which only a bug leaves, since a child's close settles its caller in the same transaction. The walk adds
  no repair of its own for it, so such a tree stays open until the sweep re-arms the caller, minutes on, and its
  claim preempts it. Pinned by `TestTerminateDrain_ALostDeliveryIsTheWedgeSweeps` (a revive lost before the mark, a
  delivery lost under it).
- **A flow stranded with no step left to stop is not closed** (an orphan: open, every step terminal and none
  advancing, which only a bug leaves, and the stranded-flow alarm reports as `dwarf_flows_orphaned`). Nothing in it
  comes up for dispatch and the walk acts on steps, so it stays open, `Terminating`. Decided (user, 2026-11-29): the
  runbook reports such a flow for a repair by hand rather than the drain closing it.
- **The walk pages by the indexes' ids and filters after**: a flow's steps by `step_id` through the flow index, the
  tree's flows by `flow_id` through the root index, one flow at a time, every row read counting against the round's
  budget, a terminal step and a closed flow included. **Do not filter in the query** (open steps only, the next open
  flow): one statement then reads every terminal step of a wide flow, or every closed child of a wide tree, before its
  limit, and a batch its deadline cuts short leaves the position where it was, to read the same prefix again.
- **An interrupt, a backoff or a Sleep landing behind the job's position is not refused at its write** - a conditional
  write read for its row count is the class that breaks the MySQL lease fence (see "Lease fencing") - but waits for
  the job's walk again from the start, a backstop later.

Pinned by `TestTerminateDrain_ATreeWaitingEverywhereCloses` (a sleeper, a backoff, two interrupted leaves under one
caller and an executing task, the late worker changing nothing), `TestTerminateDrain_StepsClosingAfterTheMark` (a
completion into a fan-out, a root's last step, a root failing for real, a tree deleted once stopped, none touched by
the job, and a child's last step, whose child closes terminated), `TestTerminateDrain_TheBackstopWalksTheTreeAgain`,
and the generated histories, whose model marks the tree and walks it at once after the mark, or after an execution
that ran across it (`historymodel_test.go`'s `drain`).

**Fork** - The sole recovery/exploration operation, given closed-flow immutability. `Fork(stepKey, stateOverrides)`
copies what re-running a chosen step of a closed flow needs into a brand-new, self-contained **root** flow, then
re-runs from that step (optionally with `stateOverrides` applied onto its input). The original is never mutated. It
inherits the origin flow's scheduling and baggage, but for what its `FlowOptions` set. The fork point may be **any
recorded step** - in the root flow or deep inside a subgraph (so an execution-DAG UI can fork from any clickable
node). Returns the new flow's key.

*Fork duplicates; it never merges, replays a fold or reasons about outcomes* (user, 2026-12-02). A step's `state` is
a complete snapshot of everything its flow accumulated before it ran, so re-running the cut step needs nothing
before it in its flow - only what is still waiting for it: the callers it returns to, and the fan-ins it arrives
at. So the fork copies, for the cut step `CUT` in flow `F_n`, called by `C_(n-1)` in `F_(n-1)` and so on up to the
root (`surgraphChainIn`, at most 65 flows):
- **each flow of that chain**, `F_k'`, with its chain step: `CUT` in `F_n`, the caller `C_k` in an ancestor;
- **each fan-out the chain step runs inside** (a *frame*, `forkFramePlan`): the spawn, and the last step of every
  other branch, copied as it is. Spawns nest outermost first, each the next one's predecessor and lineage:

```
SPAWN1' -> SPAWN2' -> { CUT', the other branches' last steps of SPAWN2 }
        -> { the other branches' last steps of SPAWN1 }
```

Nothing else: no step before a flow's first copied one, no member of a branch but its last step, and no subgraph
child off the chain - a sibling's last step that called one is copied with its outcome, and without the child. A fork's `History` therefore starts at each flow's first copied
step, and forking a fork reaches only what it copied. Pinned by `TestFork_CopiesOnlyTheChain`,
`TestForkStraggler_OffTheChainIsNotCopied`, `fixtures/forkcohort_test.go` and `fixtures/forkframe_test.go`.

*A branch's last step is what the fan-in reads of it* - the same rows `foldLostCohort` rebuilds a cohort from: a
step of the cohort with no forward edge (`successor_id=0`), or an inner spawn whose cohort never converged
(`cohort_size>0 AND fan_in_step_id=0`), ordered by `fan_out_ordinal` and grouped into branches by it. Each is:
- **an arrival** (`branch_exit=1`): counted on the spawn's copy, and read by the fan-in when the cohort converges;
- **a loss** (`failed`, `terminated`, `cancelled`, or an inner cohort that resolved with a loss): counted an arrival
  and a failure, and a cancellation only when every loss in it was one. **A lost sibling is copied as a loss** (user,
  2026-12-02): the fork runs `CUT` until it reaches the fan-in and fails there, as the source did, and forking that
  fork at the sibling repairs it - one lost branch per fork. A fork whose only losses are cancellations resolves
  `cancelled`, with the source's `cancel_reason`, which every copied flow carries; a terminated branch is a real
  loss, never an arrival, since nothing in the fork runs the rest of it (`TestForkCohort_TerminatedBranchIsALoss`);
- **a fenced transition** (completed, `advancing=1`, no successor, fan-in or cohort - the source closed between the
  step's completion and its transition): copied still `advancing`, its lease expired, and counted nothing. After the
  commit the orphan repair re-pends it and dispatch replays the transition, which arrives, or inserts the branch's
  next step. **Do not count it as an arrival**: no arrival flagged it, and its successor may not be the fan-in. An
  inner cohort whose every branch arrived but whose fan-in was fenced has its last arrival copied the same way
  (`branch_exit=0`, one arrival fewer), so its replay resolves the cohort. The replay re-derives the transition the
  run recorded - its `Goto`, its error route - from the copied `advance_*` columns. Pinned by
  `TestFork_ReconnectsCompletedSiblingWithFencedArrival` (an edge into the fan-in), `TestFork_ReplaysAFencedInteriorStep`,
  `TestFork_ReplaysAFencedGoto` and `TestFork_ReplaysAFencedErrorRoute`, each of which drives the orphan repair, as a
  test engine's janitors run only when driven;
- **anything else - a step still open, an `interrupted` one included - refuses the fork with a 409** ("had not
  settled"). A closed source never holds one (an interrupt keeps its whole chain open, and Fork refuses an open
  root), so this is defense in depth: copied into a running fork, such a step would wedge it. Pinned by
  `TestFork_RejectsInterruptedKeptStep`.

A spawn's copy also counts the branches with no members - a source with an edge into its own fan-in arrives on
itself as it spawns - as `cohort_size` minus the branches seen, the chain's own branch among them, or the fork never
converges (`TestForkCohort_SourceEdgeIntoItsOwnFanIn`). An inner cohort that converged is no frame: its fan-in
carries the outer branch's lineage and ordinal, so the outer branch's last step is past it. One that never converged
is planned as a frame of its own (`forkFramePlan` recurses into its spawn): a loss in it is the outer branch's loss,
and a replay in it leaves the outer branch to arrive through that replay
(`TestForkCohort_NestedFailureInAKeptBranchStillFailsTheFork`, `TestForkCohort_NestedRewindExcludesTheWholeOuterBranch`).
**Its copy leads to the first row copied under it**, as a fan-out's `successor_id` names its first branch. Left at 0,
once a replay converges its cohort the copy reads as a completed tail - the final state becomes the failed-cohort
rebuild, without the outer fan-in's output - and as its branch's last step, folded beside the branch's exit and
refusing a fork of the fork. Pinned by `TestFork_ReplaysAFencedArrivalInAnInnerCohort`,
`TestForkFrame_AnInnerFrameLeadsToItsBranches` and `TestForkFrame_AnInnerFrameInAFailedForkFoldsOnce`. A cut inside
the second of two fan-outs in sequence in a branch passes through the first one's fan-in, whose fold the branch holds
as its own (`TestForkFrame_ACutInTheSecondOfTwoInnerFanOuts`).

*What a branch wrote before the cut reaches the fan-in through `lineage_changes`*, which the chain step's copy keeps
(`TestForkFrame_WhatTheBranchWroteBeforeTheCutReachesTheFanIn`). The cut step's overrides are added to it
(`continuedLineage`, in `forkSource`): an override inside a branch is the branch's write, so the fan-in folds it as
the branch's own (`TestForkFrame_AnOverrideInABranchReachesTheFanIn`). On the root branch, outside every fan-out, a
lineage records nothing.

*State refs: each flow's first copied step holds its state resolved whole* - the outermost spawn, or the chain step
on the root branch - and so does the chain step's copy (the leaf's with the overrides applied). Every other copied
row's refs follow one rule, which duplicates and never merges (`forkRef`):
- a ref to a copied row reads the copy, which keeps the columns the ref reads;
- a plain ref the first step's own source state held - same anchor, column and field - reads the first step's
  state, which holds the value: a document set before the fan-out is stored once there, however many siblings carry
  it;
- any other ref is resolved into its row, **by field, never the row**: resolving the whole row inlines every shared
  field into every sibling. The resolved state passes `checkPayload`.

Every anchor is then in the fork's flow, settled, earlier than the rows reading it, and one hop. Pinned by
`TestForkFrame_RefsStayInTheFork` (on an unseeded engine).

*Chain rewind.* The cut step's copy is reset - its input the merged state, no output, park, error, cohort,
interrupt or prompt, attempt 0 - and written `pending`. Each **ancestor caller** is **re-parked** (`running`/`parkedSubgraph`,
`subgraph_done=0`, `changes='{}'`, no prompt) on the copy of the child below it (`parked_child_flow_id`); the re-run child's
completion revives the caller and execution bubbles back to the root. **Clear the caller's `changes`**: the revived
run re-executes the task from the top with `changes` as its prior changes, so keeping the origin's would hand the
re-run the origin's post-`Subgraph` writes, and a read-append-write would extend them again
(`TestForkflow_InsideSubgraphCallerFoldsOnce`). **Clear every chain step's prompt** (`interrupt_payload`): an interrupt
writes its payload onto each step of its chain that holds none, and a Terminate's wake keeps a waiting prompt, so a
kept one hides the prompt the re-run raises (`TestFork_AReRaisedPromptIsTheForks`). Every copied flow is `running`, with no outcome, and keeps its
origin's `depth` (see "Size and count limits").

*One transaction, under the Medium deadline, and no size bound* (user, 2026-12-02). Nothing is visible until it
commits, so a failure is a rollback and nothing is cleaned up. The source root is locked as the transaction's first
statement (see the comment in `forkFrom`), which holds off the janitor's move and a Delete of the source; the live
tables are tried first, then the archive day the tree is in. A fork is as large as its widest frame - a cut in one
branch of a million-branch fan-out copies a million last steps - and costs about one round trip per row it copies,
an `INSERT ... SELECT` each, since each takes a fresh token and its own re-pointed refs (`TestRoundTrips_ForkFrame`,
opt-in). So the widest frame a fork can copy within its deadline shrinks with the database's round trip, and one too
large fails. **Do not refuse a fork by size**: the engine does not know how fast the user's database is.

*Scheduling and identity.* Scheduling (priority/fairness/time-budget) is inherited from the **root's frozen values**,
overridden by the caller's options, resolved once and applied **uniformly to every copied flow and step**, because the
original tree is uniform (subgraph children inherit the parent's scheduling) and a deep-subgraph fork's re-running
leaf lives in a descendant, so it must carry the same values. Baggage the options set replaces that of **every**
copied flow, the callers above the cut step among them, or they would re-run with the source's. The new root mints a
fresh detached trace (like `Continue`), sets `forked_from_step` to the *original* fork step's id (provenance), and is
deleted on completion only if the caller's options ask for it, whatever the source was. Each copied flow copies its
origin's `cancel_reason`, but NOT its `cancel_watermark` (see **Cancel**).

*Caveat:* a copied row keeps the **origin's** timestamps (`created_at`/`started_at`/`updated_at`); only the chain
steps are stamped fork-time (`NOW_UTC()`), the cut step's creation and start included. Every copied step carries the
FORK's creation hour (`flow_created_hour`), so for a copied row that hour and `created_at` disagree: the hour is the
flow's, never the row's.

**Summary** - One flow's `FlowSummary` by key, open or closed, live or archived (`queryLiveOrArchive`), read with
the lists' `summaryColumns`, `summaryJoins` and `scanListRow`, so a summary by key and a listed row cannot differ.
A flow marked for deletion is a 404, as the lists leave it out. It is how a caller holding only a key learns the
flow's place in its tree: `Subgraph`, `RootFlowKey` (the key the mutations take) and `ParentStepKey` (the caller
step). Pinned by `TestSummary_ReadsEachFlowOfATreeAsTheListsDo`.

**History / Step** - `History` returns the step-by-step execution as `[]workflow.FlowStep`; each includes key, depth,
task name, status, error, timestamps, and DAG links - but **not** `state`/`changes` (its two-round-trip tree scan
deliberately omits the payload columns, so `FlowStep.State`/`.Changes` are nil on a History result). Subgraph-executing
steps have `Subgraph=true` with nested `SubHistory` and the child's `SubgraphKey` (the latest child after a
retry, the same one `SubHistory` shows), so a caller can `Snapshot` what the child returned. `Step` returns one step by key **with** its `state`/`changes`
(refs resolved) - it is the payload-bearing reader; use it when you need a step's actual data.

**ListOpen / ListRecentlyClosed / ListClosed** - Return at most `Query.Limit` flows matching the `Query` filters
within its window: `ListOpen` the open flows (`running`, `interrupted`) in the live tables, the most recently updated
first; `ListRecentlyClosed` the closed flows still in the live tables (not archived yet, about a minute), the most
recently closed first; `ListClosed` the archived ones, the most recently archived first. No pagination (see "The
lists are cross-shard top-Ns" under Database Sharding). Each returns a `Subgraph` bool in each `workflow.FlowSummary`. By default it returns **root flows only**;
`Query.IncludeSubgraphs` adds subgraph children to the results. Combined with `WorkflowURL` (a graph that runs only
as a subgraph has no root flows under that URL) this locates every run of a graph that executed as a subgraph.
`Purge` **rejects** the flag with a 400 (`purge cannot include subgraphs`) rather than silently ignoring it, and
always targets roots only (deleting a subgraph child directly would strand its parent's surgraph step).

**Continue** - `Continue(flowKey, additionalState)` creates and runs a new flow from the completed root flow
`flowKey` names, its `final_state` merged with `additionalState` through the graph's reducers - sugar over
`Create` for the multi-turn case. 404 on an unknown key, 400 on a subgraph-child key, 409 on a flow that is not
`completed` or is scheduled for deletion (as for `Fork`: the caller names a flow that is logically gone). The new
flow runs the same stored graph (its bytes and `graph_hash` copied, never reloaded) and is returned **`running`**
(like `Create`). The prior flow's `final_state` passes through unfiltered as the new flow's initial state; a
workflow author wanting narrower carryover scrubs with an entry adapter task using `flow.Del`. As a **derived**
operation `Continue` **inherits the source's policy** (priority/fairness/budget/baggage), but for what its
`FlowOptions` set.

*The engine keeps no chain.* Continue builds on exactly the flow it is given, so the caller holds the latest key,
and continuing one flow twice gives two successors (`TestContinue_BuildsOnTheNamedFlow`). **Do not add a chain
record** - a grouping column, a search for the latest turn, a threads table: the engine cannot know when a
chain is finished, so such a record can never be trimmed, and a search for the latest turn needs a lock on the
chain to keep two concurrent Continues from branching it. A Continue retried after a lost response makes a second
flow, as a retried `Create` does; neither is deduplicated.

*The source is read with no lock and outside the insert's transaction* (`continueFlow`): a completed flow is
immutable, and the new flow copies its state, graph and policy rather than referencing it, so a deletion racing
the read leaves the copy valid. The insert is `insertFlowTx` in a bare transaction, the one copy of the
flow+entry-step INSERTs it shares with `Create` and subgraph spawn.

*`additionalState` is encoded at the door* (`workflow.NewState`), so a caller's struct re-contributing an element the
source already holds is the same JSON object to `union`, whatever the order of its fields (pinned by
`fixtures/continuecanonicalflow_test.go`).

**Run** - Create + Await in one call, returning `(flowKey string, *workflow.FlowOutcome, error)` -
the new flow's key alongside its outcome (the key is the flow's identity, not part of the outcome; callers
need it for later `History`/`Resume`/`Fork`). Error semantics are phase-split: a **create** failure
returns `flowKey == ""` with a nil outcome (no flow exists); an **await** failure (usually the caller's
ctx expiring first) **leaves the flow running** and returns its **`flowKey`** with a nil outcome and the
error, so the caller retains a handle. `Run` never terminates the flow on the caller's behalf - tearing down
a healthy durable flow just because the caller stopped waiting is an availability footgun; a caller that
wants teardown-on-timeout calls `Terminate` itself. (Terminating from inside `Run` would also be issued on the
already-expired await ctx, so the termination would silently never run.)

**Await** - Blocks until the flow stops (see "Await" below).

**Poll** - Await bounded by the caller's ctx deadline: a deadline expiring is not an error, it returns the
current outcome, which has not stopped (`Stopped()` false), so the caller can answer within its budget and re-poll.

**Delete / Purge** - Operator-driven retention (see "Data Retention").

**ShardInfo** - Per-shard health: a trivial query's latency and error. It reads no table, so it stays safe to call
in an incident on a database of any size. Do not add row counts back: a `COUNT(*)` is a full scan on Postgres that
holds a snapshot for its whole run, feeding the vacuum slowdown below, on the call the runbook makes first.

**There is no inbound peer entry point** - see "THE ENGINE SENDS NOTHING TO ITS PEERS" at the top of this file.

### Subgraph keys are read-only

A subgraph child flow has a real flowKey (a task inside it reads its own via `flow.FlowKey()`, and the lists with
`IncludeSubgraphs` surfaces it), but that key is a **read** handle, not a write unit: a child cannot be mutated
independently because its parent is parked waiting on it, and the unit for any lifecycle change is the whole tree.
So the **lifecycle mutations reject a subgraph-child key with 400** (`surgraph_flow_id != 0`): `Terminate`,
`Cancel`, `Delete` and `Continue`. `Resume` is the exception, since its name makes the key precise (under **Resume**). The rejection is folded into
each operation's existing flow-row SELECT (no extra round-trip;
the 404-not-found check still takes precedence). The caller addresses the tree by the **root** key instead - which
it always holds (it came from `Create`/`Run`/`Continue`, or from a list of roots). The rationale per op:
`Terminate` and `Cancel` are inherently tree-wide, so a child key is just a confusing alias for
the root; `Delete` cascades *down* only, so deleting a child directly would strand the parent's surgraph step; and
`Continue` of a child would spin up a detached top-level flow from the subgraph's final state. **Reject, not
silently widen** - widening
`Delete(childKey)` into a whole-tree delete is a
surprising blast radius, so the engine makes the caller name the root.

History hands a child key out on its caller step (`FlowStep.SubgraphKey`, read from the tree scan History
already makes). That grants a root-key holder nothing new: `History` already returns every child step's key, and
`Step` reads any of them. What a subgraph-child key *is* good for: **introspection** - `Snapshot`, `Fingerprint`, `History`,
`Interrupts` and `Step` all operate on that child's own subtree - and **`Fork`**, which intentionally accepts any recorded step,
including one deep inside a subgraph. `fixtures/subflowguardflow_test.go` pins both halves (the `Terminate`/`Delete`/`Continue`
400 rejections, introspection + listing by subgraph URL still working); `fixtures/gracefulcancelflow_test.go` pins
`Cancel`'s.

### FlowOutcome and side-channel signals

`Snapshot`, `Await`, and `Run` return a `*workflow.FlowOutcome` (`Run` also returns the `flowKey` separately;
`Snapshot`/`Await` callers already hold it). The shape:

```go
type FlowOutcome struct {
    Status           string
    State            workflow.State
    Error            string         // populated when Status == "failed"
    InterruptPayload workflow.State // populated when Status == "interrupted"
    TerminateReason  string         // populated when Status == "terminated"
    CancelReason     string         // populated when Status == "cancelled"
    Terminating      bool           // its tree is being terminated, and the flow is still open
    Cancelling       bool           // a Cancel's work on its tree is under way, and the flow is still open
}
```

The flow key is delivered separately, not on the outcome: the caller passed it to `Snapshot`/`Await`, or `Run`
returns it.

Side-channel fields are populated only for the matching status. `Run`'s Go-level `error` return is reserved for
request and infrastructure failures (a bad request or unknown workflow, the database, a timeout); a *workflow
failure* surfaces as `Status == "failed"` with `Error` set, so
callers don't disambiguate "the workflow rejected my input" from "the engine is down."

The interrupt path is split from `State`: `Snapshot` of an `interrupted` flow returns `State` as the merged step
snapshot *at the time of the interrupt* and `InterruptPayload` as the raw payload passed to `flow.Interrupt`. Folding
the payload into `State` would be lossy (the caller could not tell workflow state from the resume request). A caller that
wants the two combined applies the payload onto the state itself, field by field - a resume request is not fan-in
data, so it does not go through the graph's reducers.

**`Interrupts` lists every prompt that waits in a flow and beneath it** (`interrupts.go`), where `Snapshot` shows one:
- **A prompt is an interrupted step that owns no park** (`parked_child_flow_id=0`). A caller whose child waits is
  interrupted too, and its `interrupt_name` does not tell it apart: a step that asked, retried and then called a
  subgraph keeps its name (`TestInterrupts_ACallerThatAskedBeforeIsNoPrompt`).
- **It reads the ids of every waiting step of the tree, then the rows of the page**, since a row holds a payload. A
  prompt answered in between is left out and the next takes its place, so a page shorter than its limit is always the
  last (`TestInterrupts_AnAnsweredPromptLeavesAFullPage`). A subflow's are picked from the tree's by its descendants.
- **Do not put the page's position or order into the selection's SQL:** a range on `step_id` draws SQLite to
  `idx_dwarf_steps_flow_id`, which reads every step of the tree
  (`TestInterrupts_TheSelectionIsReadThroughItsIndex`).
- A terminating tree's list is empty, since it takes no Resume. A cancelling tree's prompts are listed, as Snapshot
  shows them: a Resume still wakes them, to be preempted by the claim.

**`Terminating` and `Cancelling` are read from the root, and only for an open flow** (`FlowOutcome`, and `FlowSummary`
in the lists and `Summary`): the flow's own row is not marked, only its root's. `Snapshot`, `Fingerprint` and the lists
join the root as the lists already do for its key (`summaryJoins`), Snapshot only for an open flow; a closed one is
never stopping, and joined for a closed child its read would wait behind a lock on its root on SQL Server without
READ_COMMITTED_SNAPSHOT. `Cancelling` reads the root's `unpark_after_ms` beside its bits (`cancellingNow`), since the
cancel bit outlives the work: coverage reads it until the root closes.
- **An interrupted flow of a terminating tree, or of a cancelling one, is not stopped** (`Stopped()` false). A
  terminating tree's waits for no one, no Resume is taken, and it is on its way to `terminated`; a cancelling tree's
  interrupt may be one the stops job is about to wake. So Await waits for the close, or for the Cancel's work to end,
  and the latch's detector settles no such key (`awaitStopped`), or it would wake its callers at every sweep only to
  park again. The detector's two reads join the root for an interrupted row alone - no other status's stop depends on
  the root - for the same SQL Server lock. Pinned by `TestTerminating_TheDetectorWaitsForTheClose` (the recent-stop scan
  and the keyed lookup alike, a child and its root), the `detected` arm of `TestTerminating_AWaitPassesAnUnreadablePrompt`,
  `TestCancelling_TheDetectorWaitsForTheWork` and `TestCancelling_AwaitWaitsForTheWalkOnACoveredPrompt`.
- **Snapshot still rebuilds its prompt; a wait does not** (`snapshot`'s `waiting`): a wait reads the outcome on every
  release until the close, and a leaf state it cannot read would fail a wait for a tree the drain closes whatever its
  state holds - the drain reads no step state. Pinned by `TestTerminating_AWaitPassesAnUnreadablePrompt` (Snapshot fails
  on the unreadable leaf; Poll and Await do not) and `TestTerminating_TheOperationsOnAStoppingRoot`.

### Flow-stop notification is not an engine concern

The engine has **no** stop-notification mechanism - no callback, no option, no column - and none may be added. A caller that wants to learn a flow's outcome either
**`Await`s** it (blocking, bridges the workflow clock to a synchronous caller) or **composes** the
notification into the workflow itself - an orchestrating graph whose final task reports the outcome to the
upstream (with `flow.Retry` for durable delivery). This keeps notification policy and transport entirely in
the host/author, matching the engine's "carry facts, not policy" posture (baggage).

### Execution Model

The engine uses a **queue-as-cache execution model** with a configurable worker Crew (`SetMaxWorkers`) and **one
piston per shard** (`internal/piston`; never one merged refiller fanning out through `OnEach`: that is a barrier
whose max-over-shards wait measured 2.02x by 6 shards, on the path that is the engine's throughput ceiling).
The in-memory `candidates.Cache` is bounded, **partitioned by shard** (each
refiller wholesale-replaces its own partition; workers pop from the lowest-floor partition - see
`internal/candidates/CLAUDE.md`), and holds *hints*, not ownership. Each worker pops a candidate and calls
`processStep`:

1. Reserve the step (atomic CAS `UPDATE ... WHERE step_id=? AND status='pending' AND parked=parkedNone AND
   not_before<=NOW AND lease_expires<=NOW`).
2. Check for closed flow status (abort if terminated/cancelled/failed/completed).
3. Load the flow's graph, config, and baggage.
4. Execute the task via the host's `ExecuteTask` with a time budget on the call context.
5. Persist changes, evaluate transitions, create next steps (in a transaction), ring the doorbell.

Acquisition is the atomic CAS, so a stale or duplicated candidate is harmless: the CAS loser gets zero rows and pops
the next. The cache holds hints, never ownership; only the CAS grants a step. **The CAS predicate includes
`parked=parkedNone`**: a step that was offered to the cache and then parked (waiting on a subgraph) is rejected at
claim time rather than dispatched, so a parked step in a stale cache entry never runs.

**Selection (two-level priority + fairness), in three phases, one PISTON per shard.** The pistons, not
the workers, decide *what* runs. Each shard's piston cycles against its own database on its own clock,
with **no barrier anywhere** between shards (a merged pass returns when the slowest shard does - the
order-statistics tax quoted above).
Each piston runs **two independently paced loops** (`internal/pipeline`), meeting only at the planner: a
**Tallier** (`sleep -> tallying`) and a **Supplier** (`sleep -> planning -> fetching -> pushing`), split because the
band scan costs O(due rows at the band), so fused it would set the supply rate lowest exactly when the backlog is
deepest. What goes stale instead is the fairness tally (cheap) and strict *priority* (the real concession: a
peer-created better band is seen up to one Tallier iteration late). The measurement, and the two traps the split
forced (`Plan.Tallied`, and a fetch predicate that must agree with the scan's), are in `internal/pipeline/CLAUDE.md`
and `internal/piston/CLAUDE.md`. (1) **Aggregate scan** (`piston.ScanBand`): the shard returns *one row per fairness
key per due band* - one plain `GROUP BY`: the key's due **count, CAPPED at cache capacity** (see "The phase-1 scan
count is CAPPED, not exact" below), the age of its *oldest* due step, and the *lowest* `fairness_weight` among them;
two statements whatever the number of bands (`internal/piston/CLAUDE.md`). (2) **Global merge + weighted fill**
(`internal/planner`): the planner keeps each shard's LAST tally, which is what makes a barrier unnecessary, and each
piston rolls its own plan over all of them - best band first, a key's counts summed across the shards within a band
at its lowest weight, a weighted key lottery re-rolled per slot, spilling to the next band only while capacity
remains. **The plan is global; only the fetch is per-shard**, so fairness
semantics are exactly the barrier's - never re-derive this as per-shard lotteries, presence-scaled (`1/d`) weights,
or capacity allocated by shard counts (count-proportional capacity makes backlog drive share, repealing the "count
does not drive share" property that makes the design fair). A piston sees the other shards up to one of their cycles
old, which fairness tolerates and dispatch (its own scan, always fresh) never sees. (3) **Sliced fetch** (`planner`'s
slice rule + `piston.FetchSteps`, one statement over every planned band): each shard fetches only its own slice of
the plan's per-key demand, oldest first per key, replaying the plan's interleave; the slice rule (first slot to the
shard holding the key's oldest step, the rest proportional and deterministic) and why it starves nobody are in
`internal/planner/CLAUDE.md`. Intra-key ordering across shards is approximate below the head.

**A cycle is UNCONDITIONAL, and that is what makes an entire class of liveness machinery unnecessary.** There
is no trigger, no nudge, no wake channel and no timer goroutine: a piston scans on its period whether or not
anything happened, so the scan after a completion always sees the freed slot, a sleeping or backed-off step
becomes visible on its own (`not_before<=NOW_UTC()` is in every scan predicate; a wait past the park lead is unparked
by the wake job a lead before it is due, "A long wait is parked"), and a failed cycle's retry
*is* the next cycle. A triggered refiller would need machinery to decide *when* to scan - single-slot triggers,
a census watch on a better band, a starvation self-re-arm - because a parked refiller is woken only by
shard-LOCAL activity, so a shard holding work nothing local announced would sleep. Do not add, each being
strictly dominated by the cycle:

- **a trigger to shave latency** - it shaves at most one interval, and the doorbell covers the case that
  matters. Request-driven refill would also need a subtle rule (request *after* `processStep` returns, never at
  pop time, or the refiller re-selects the in-flight step and wedges a single-worker replica);
- **an early-wake channel or a `MIN(not_before)`/`MIN(lease_expires)` deadline** - verified unnecessary by
  no-oping the wake with the full suite green, and a wake needs its own past-deadline-replace predicate
  (without one `sleepretrycomposeflow` wedged ~1 run in 40). The trade is that `flow.Sleep` and retry backoffs
  land within a cycle of their deadline (up to the 1s `refillIntervalCap`), acceptable for a durable sleep;
- **a due-backlog existence probe** for a missed doorbell - the next cycle covers it, per shard, with one scan;
- **an error clamp** - swallowing a scan error refills the partition **empty** and blocks the shard's workers.

**A shard that could not LOOK must clear itself, and this is the one thing a cycle must never skip**: a scan error
calls `planner.Clear` (a stale better-band tally would leave every peer nothing to spill into, forever) and leaves
the cache partition intact; a fetch error clears neither. Participation is declared, never inferred - no TTL, and a
merely slow shard keeps its tally. The policy table is in `internal/pipeline/CLAUDE.md`, the rationale in
`internal/planner/CLAUDE.md`.

**Strict priority is over CAPACITY: a worse band gets exactly what the better bands leave unused.** Do not draw the
plan from the best band alone - a sparse but continuous better band then idles the rest of the batch every cycle
(`internal/planner/CLAUDE.md`; pinned end to end by `fixtures/bandspillflow_test.go`). The plan's `Reach`, the band
where the fill ran out of capacity, is the cache's bar for the doorbell and the dispatch-lag gauge's bar for what is
held back. A shard holding only work past the reach, or winning no slots, plans an empty slice and its partition is
cleared; `planner.Plan` does not say which case it was, since every case takes the same action.

`created_at` (read as an age, comparable across shards) does two things per
key: gives the key its age (its oldest due step's) and orders dispatch oldest-first within the key. (The key's
`fairness_weight` is its lowest due step's, so a tenant cannot self-promote by queueing heavier tasks.) It is the only ordering signal comparable across
shards: `step_id` is a per-shard auto-increment, so a `(shard, step_id)` order would let a brand-new task on a low
shard jump an old task on a high shard for the *same* tenant (unbounded intra-tenant starvation). The age is
`DATE_DIFF_MILLIS(NOW_UTC(), created_at)` per shard, and `created_at` defaults to that shard's `NOW_UTC()` at insert
- both terms on one shard clock, so per-shard clock offset *cancels exactly*; no inter-shard clock-skew term in
`ageMs`. The only residual is the dispersion in *when* each shard runs its age query (the per-shard refillers scan
on independent cadences, so one shard's tally ages can lag another's by up to one cycle), a soft, self-correcting
reordering of one tenant's own queue - not a fairness violation (the weighted *key* pick governs cross-tenant
fairness) and not a correctness issue (the CAS arbitrates).
Same-age ties break by `(shard, step_id)` for determinism. The pick is re-rolled per step so expected dispatch share
is proportional to weight and independent of backlog depth or shard layout. Strict priority means no aging: a
higher-priority band that keeps the batch full starves lower bands by design.

**The wire/heap cost scales with fairness-key CARDINALITY, not with the backlog, and this is load-bearing.** The
three-phase split exists to keep that promise, and the two simpler shapes it rules out are both traps:

- **Do not return every due row and pick in Go.** Each row is allocated as a Go struct only to be discarded down to
  `capacity` by the pick, so cost grows with the **backlog** - under a deep one, the case the refiller exists for,
  it re-reads hundreds of thousands of rows on every pass.
- **Do not stop at a per-key `ROW_NUMBER() ... rn <= capacity` cut returning rows.** It bounds rows *per key* but
  not the **cardinality** term: with thousands of tenants at the band it returns up to `capacity * keys` rows (e.g.
  768 x thousands) to pick only `capacity`. And a plain global `LIMIT n` is not an option at all - it lets one
  tenant's old backlog fill the window and starve every other key (a fairness bug traded for the waste).

So phase 1 collapses each key to *one* aggregate row (count, oldest age, lowest weight) server-side, so the scan returns
O(distinct keys) rows; phase 2 picks the per-key demand from those aggregates; phase 3 fetches only the selected
steps. Total rows crossing the wire are bounded by `capacity^2` (at most `capacity` distinct keys chosen, each
fetched at the uniform per-key cap `<= capacity`) - **independent of key cardinality**. At high cardinality the
per-key cap is ~1, so the fetch is ~`capacity`.

The uniform per-key fetch cap (phase 3's `perKey`, not each key's exact demand) is a deliberate simplicity choice:
an exact per-key cap would need a per-key limit carried into the join for each key, to shave an over-fetch that only
appears under extreme weight skew among many keys - the low-cardinality regime that never had a scaling problem. The
uniform cap stays complete for every key (a key's globally-oldest N steps sit at most N on any one shard, so a
per-shard cap of N captures them all), and the plan's slice rule then assigns each shard its share. Pinned by
`TestRefillScan_BoundedPerFairnessKey` (one aggregate row per key, the per-key fetch cut, oldest-first).

**The phase-1 scan count is CAPPED, not exact.** The three-phase split bounds the *rows crossing the wire* to
`capacity^2`; the count bounds what phase 1 reports. **Count with the plain `GROUP BY`, never a window.**
`COUNT(*) OVER (PARTITION BY fairness_key)` adds a second full window pass over every due row of a key, and a
single-key flood - a `forEach` fan-out's N branches all inherit the flow's `fairness_key`, so a 3M-way fan-out is
*one* key with 3M due steps - pays it on **every refiller pass** (measured on Postgres at 3M: ~15-23s per pass).
A `ROW_NUMBER()` ranking is ruled out too: it needs the band's rows in key order, so an under-estimated deep band
can be read off the due index and then sorted whole (PostgreSQL 18 did, spilling to disk, with the band a
subquery value sized from the average band). Nothing in a `GROUP BY` needs an order.

The tally `Count` is `min(count, capacity)` - the `GROUP BY`'s `COUNT(*)`, capped in Go (`piston.ScanBand`).
**The cap is LOSSLESS, and this is the whole point:** the planner builds a plan of at most
`capacity` slots, so a single key can be picked at most `capacity` times, and the per-key fetch cap is
`<= capacity` too. So a count above `capacity` is indistinguishable from `capacity` for every downstream consumer.
**This is NOT the forbidden "approximate count"** (below): an approximation is wrong in *either* direction and
distorts fairness; a cap is *exact* where it matters (`count < capacity`) and *saturated-correct* above it.
Pinned by `TestPiston_ScanBandCapsCountAtCapacity`.

**The cap bounds the reported COUNT, not the SCAN, on every dialect.** The `GROUP BY` reads every due row of the
band, so the scan stays O(due rows at the band); sub-linear phase 1 needs distinct-key enumeration (PG18+ skip-scan, or a
recursive-CTE loose index scan) and is deliberately deferred. The cap's correctness depends on none of this.

**Phase 3 (`piston.FetchSteps`) is dialect-split, and the split is not optional:** a lateral `LIMIT`/`TOP` per
key on pgx and mssql (256x faster, reading 32 rows where the window reads 400,000), the window shape on mysql
(MariaDB has no lateral) and sqlite. Do not fetch with a UNION-ALL branch per key (SQLite's 500-term compound
wall; 121s on a 500k-key backlog). The dialect table, the measurements and the MySQL collation trap are in
`internal/piston/CLAUDE.md`.

**The work doorbell is PURELY LOCAL - it reaches this replica's candidate cache and nothing else.** A
broadcast to peers is ruled out by the standing rule at the top of this file; beyond buying no latency (every
peer already cycles on its own derived period), it was measured costing every receiver the PK lookup
`enqueueStepDue` exists to avoid, R-1 times per step, and offering UNPARTITIONED, so a peer raced the residue
class's owner to the claim CAS (`dwarf_steps_claim_lost` scaling with R).

Every piston cycles **unconditionally** on its own period instead: a peer discovers work by scanning, bounded,
with no message at all. The consequence to hold in mind when reading the origination sites: a step created here
is offered to **this replica's cache only**, so if `Offer` declines it (a worse band, or a non-empty partition
with no vacated slot) the step waits for the next cycle of whichever dispatcher's residue class holds it.

**Queue-as-cache: the doorbell is an `Offer`.** The doorbell carries no step to a queue; it is an
`Offer` into `candidates.Cache`. The generic path (`enqueueStep`) resolves the step's priority *and*
`not_before` in one PK lookup (off the selection path) - but the **hot-path origination sites skip the lookup**
(`enqueueStepDue`): the completing worker/creator just bound the step's priority into its INSERT/reset and its own
sleep branch already diverged, so it offers the step directly with the values in hand - one round-trip per completed
step that re-read a row this replica just wrote. The lookup path remains for the cold origination sites
(surgraph revive, a failed or cancelled child re-arming its caller in `endLostFlow`, resume, `Fork`'s leaf, and the
wedge sweep's `deliverSubgraphError`) where the priority is not in hand. If
`not_before` is in the future the doorbell short-circuits and does NOTHING - the work is not due, nothing to
preempt, the cache stays untouched, and nothing is scheduled: the step's own `not_before` keeps it invisible
to selection until it comes due, and visible to the next cycle after that.
Otherwise the step is offered to its own shard's PARTITION (an `Offer` routes by `Job.Shard`), which admits
it, within the plan's reach, into a **vacated slot**: an empty partition always, otherwise while the cache is
under its bound, in BAND ORDER - behind everything cached at its own band or better, so nothing the plan chose there is reordered, and
ahead of everything worse. The one priority test is against a band **worse than the plan's reach**, which is
declined - work at the reach is still waiting uncached, and running a worse band first is a strict inversion.
Admissions are counted as `dwarf_steps_offered` and subtracted from the refiller's discard signal, so waste
stays attributed to whoever caused it.

**An EMPTY partition ADMITS the arrival within the reach, and that is what makes a fixed-cadence refiller
viable.** Do not
make it decline (request a scan, cache nothing) on the reasoning that an arbitrary-priority step must not jump
an idle replica's queue. Declining is only affordable when something answers the decline within a fraction of
a cycle, and nothing does: a sequential chain holds exactly one pending step at a time, so its partition is
empty at *every* hop, and declining costs each hop a uniformly-random fraction of the cycle interval - half on
average, all of it at worst (~330ms over a 10-step flow at the derived ~67ms).

An admitted successor spends a slot its key already won, so this is not a fairness exception, and it earns its
place under load, not only when idle (`internal/candidates/CLAUDE.md` has the argument and the measurement). Band
order in the cache is not preemption; [Scheduling](https://docs.dwarf.run/building-workflows/scheduling/) states
that public contract.

**The cycle period is the supply control, DERIVED per shard (`deriveRefillInterval` /
`recomputeRefillIntervals`, ~67ms at the reference config) - NOT a fixed constant.** `scheduling.go` carries
the formula (*refill when half the partition has been consumed*), its constants, the worker term, the share
clamp and the supply loop's `min(DefaultMinGap, period/3)` gap, each with its measurement. What radiates:

- **The period exists because an unpaced piston runs at a 100% duty cycle** (measured: every refiller scanning
  back to back for a whole 60s window, 3.4x the phase-1 load of a barriered build). Phase 1 costs per DUE ROW
  however many rows the pass then fetches, so sizing the batch never substitutes for scanning less often. The
  pipeline paces from the *start* of the previous scan, so a slow cycle pays for itself rather than stacking.
- **It reads no observed rate**, only static configuration (capacity, the shard's pool, the replica count), and
  it is re-derived on every path that changes a pool, like the dispatch count and the cache.
- **It depends on `workersPerConnBudget` (8) through the cache** (`capacity = 2 x 8 x conns`). Cutting the 8
  shrinks the buffer ~4x and leaves the period longer than the buffer can cover (measured -10% throughput), so
  the crew is shrunk through its own constants (`residentWorkersPerConn`, `turnstilePassesPerConn`, see
  "Worker sizing"), never this one.
- **Scanning less often helps more than the scan count suggests**, because the band scan's apparent fixed
  cost is largely connection-pool wait against worker traffic. The same pool wait is why per-shard pass
  durations diverge (28ms vs 125ms) on identical hardware; do not read the spread as a slow shard.
- **Do not replace the static formula with an adaptive one.** An adaptive fetch depth was inert (the batch is
  set by the backlog and the plan slice), an interval derived from observed consumption was harmful (~1,000x
  the discard, 2.4x the p99, because consumption is `min(demand, supply)`), and an AIMD crawl over the
  `discarded` signal could not see scan cost and over-crawled to the clamp. A control loop here must be a
  fuse, not feedback on its own actuation.
- A throughput number from an IOPS-throttled disk is bimodal and cannot resolve the optimum; see
  `bench/CLAUDE.md`.

**CROSS-SHARD PRIORITY IS STRICT ONLY WITHIN ONE OR TWO CYCLE INTERVALS**, and this must be stated rather
than assumed. Order inverts two ways, neither a correctness bug (the cache holds hints, the claim CAS grants
the step) and neither reachable on a single shard:

- **The publish gap.** Peers learn of a better band only from the arriving shard's next **tally**, so it is
  globally visible up to one Tallier interval (`derived x scanners`, capped at 1s) plus one supply interval
  later. Inside that window a peer fills from a stale picture and dispatches worse-band work: an inversion
  of dispatch ORDER, not merely latency. Do not claim "the rate limit can only delay dispatch, never invert
  order"; that holds only for a cycle planning from a current picture.
- **The local cache.** `Pop` ranks partitions by the band of the candidate it would take, which is only what that
  partition holds, never the current global picture. Each partition is reconciled only by its own shard's next
  pushing cycle, so order is as strict as the SLOWEST piston's reconciliation. The failure is asymmetric: one starved piston strands a stale hint, a uniformly slow
  fleet does not. A test releasing work across shards must wait for two pushing cycles per shard
  (`CheckpointRefillCycleDone`); no elapsed time substitutes (pinned at 1s with no wait, 5 of 5 runs swapped
  adjacent bands).

Ordering among work already tallied **and reconciled** is strict, and nothing is preemptive, in the cache
included. [Scheduling](https://docs.dwarf.run/building-workflows/scheduling/) states the contract publicly - keep the two in step. Pinned by
`fixtures/shardedflow_test.go` and `fixtures/crossshardpriorityflow_test.go`, which asserts urgent-burst
LATENCY because an ordering-only test passes a starved build (a 5s period ordered correctly, 22x slower). Both
are interval-relative: if either fails on timing, suspect the derived period (and `share`'s clamp at 1, see
`scheduling.go`) before the test.

**The period's fuse is the pipeline's `MinGap` - do not move it into the derivation as a clamp on the
period.** A period is a START-to-start bound, so a cycle that outruns it (the deep backlog, where the scan is
O(due rows)) starts its successor at once; `MinGap` bounds the quiet time from END to START, the stronger form
(unpaced, ~half of all pops at high backlog were stale). It is inert at the derived ~67ms. The bench override
(`setRefillInterval`) only ever lowers the gap to match a tighter pin. Pinned by
`TestRefillInterval_DeepBacklogLiveness`.

**Lease recovery is the ONLY thing that recovers a crashed worker**, because a piston never touches a
`running` row, and it is the backstop for nothing else: a missed doorbell leaves a `pending` row the next cycle
selects, and a `pending` step with a future `lease_expires` would be invisible to both (nothing writes one: no
lease is extended). It is the janitor's `lease_recovery` job (see "Background Recovery"); its worst case is
`budget + leaseMargin + recoveryInterval` plus a pass, and the constraints on shortening the interval (never from
the engine's `TimeBudget`, sized for one surviving sweeper, no crash-detection trigger) are at
`recoverExpiredLeases` in `wedge.go`.

**A crashed replica's steps come back once its registry row is stale, not when their leases run out.** The margin
is 10 minutes, so the lease alone would cost a crash 13 at the defaults. So lease recovery and the orphan repair
also take back a step whose lease is live but whose owner (`dwarf_steps.run_id`, the claiming run, minted fresh at
each `Startup`) is gone from the shard's registry - no row refreshed within the straggler age (80 s) names it
(`peers.Sonar.LiveRuns`). About 80 s plus up to a recovery interval - though a running step taken back then waits out
its rerun time (below). The rules that hold it:
- **Only behind the registry's health window** (`peerLossSonar`): the Sonar's `HealthyFor` - the registry
  continuously readable with this replica's own row fresh - must have run `peerLossPatience`, the patience the
  peers prune waits for (`peers.PruneHealthyFor`, 5 min). Right after a stall every row reads stale, and this
  replica's own beat can land first; a reader that trusted its own row alone would take back every live peer's
  steps. Untrusted, both passes run exactly the queries they run without peer loss.
- **The candidates are read before the registry.** An engine registers before its first claim, so an owner seen in
  the candidate read was registered when the registry is read after it; read the other way round, a replica that
  joined in between has its first claim taken for a gone owner's.
- **Only a step written longer ago than the straggler age** (`peerLossClaimAge`, `peers.StragglerAge`; a running
  step's `updated_at` is its claim, an advancing one's its completion write). An owner that died stopped claiming when
  it stopped refreshing its row, so by the time its row is 80 s stale its steps are at least as old, and recovery is no
  slower. A younger claim under a stale row is a live replica whose beats are failing: left to finish, most of its steps
  never run twice; one still running past the age is taken back. The cost: a replica that stopped beating before it
  crashed has its last claims wait a pass longer.
- **Each reset matches the step at the owner and generation read, and bumps the generation.** The lease is live, so
  an owner alive after all - its beats starved of a connection - can still write; the bump fences it at its next
  write. A step re-claimed in between is left alone.
- **A running step taken back runs again only after its rerun time** (`rerunAfterSQL`): the deadline of the host call
  its owner made - the claim's time plus the budget - plus `rerunMargin` (30 s), read on the database's clock as
  `lease_expires` less the lease margin, so no column is added. A gone owner's call does not end at a remote host when
  the owner does, so a sooner rerun overlaps it. The registry finds the loss in ~80 s, but the step runs again only once
  its budget has passed: the take-back saves the 10-minute margin, not the budget, and a step interrupted on a long
  budget waits most of it. Parked asleep past the park lead, as a sleep is. A replay calls no host, so a running step
  that is one (`advancing=1`) is due at once, as is an advancing step the orphan repair rewinds; held to the rerun time,
  a replica lost mid-replay stalls its flow for the whole budget (`TestPeerLoss_ARunningReplayTakenBackIsDueAtOnce`,
  fails with the replay held). `rerunMargin` is held to `leaseMargin` (`rerunAfterArgs`): past it, expiry would take the step
  back first, due at once. Pinned by `TestPeerLoss_ATakenBackStepRunsAgainOnlyAfterItsCallsDeadline` (in real time;
  fails with the take-back due at once) and the take-back tests' `waitsForItsRerun`.
- **Ordinary expiry is untouched**: it needs neither the registry nor its health. A failed or untrusted registry
  read costs only the early take-back; the orphan repair still rewinds the expired steps it found.
- **A restart under a pinned id** (`SetEngineID`) is a new run: its first beat writes the new `run_id` on the id's
  row, so the old run reads as gone to every trusted dispatcher of the shard, whether or not the restarted replica
  dispatches it. The restarted replica also takes them back itself as a previous run's (`previousRun`: this engine's
  id, another run), on every pass, whatever the registry says - lease recovery the running ones, the orphan repair
  the advancing ones under the flow's lock, since the flow may have closed since - so a lone replica does
  not wait out its own registry's health window. **Previous is an identity, never a clock.** A cutoff on the
  database's clock releases the current run's claims when the clock steps back past it, and one derived from the time
  elapsed in this process when a statement is slow to reach the database
  (`TestPeerLoss_ASlowPassLeavesThisRunsClaimsAlone`, a pass held three seconds behind a full pool). Do not do this at
  `Startup`: it would hold every start for a scan of the shard's running steps.

The cost: under a trusted registry lease recovery reads every running step of the shard (owner and generation,
four columns), where it read only the expired ones - the database walks the same index range either way - and the
orphan repair checks every open flow holding an advancing step, not only one whose lease ran out. Untrusted, lease
recovery's scan also tests each running step's engine and run for the previous-run release, and the claim writes one
more `BIGINT`. Accepted: a
replica alive but starved of connections past the straggler age has its steps taken back under it - a duplicate run,
its writes fenced. Pinned by `TestPeerLoss_AGoneOwnersRunningStepIsTakenBack`,
`TestPeerLoss_AGoneOwnersAdvancingStepIsReplayed` (each fails with the take-back off),
`TestPeerLoss_NothingIsTakenBackBeforeTheRegistryIsTrusted`, `TestPeerLoss_AStepReclaimedAfterTheReadIsLeftAlone`,
`TestPeerLoss_ARegistryGapAfterSelectionLeavesTheLiveLeaseAlone`,
`TestPeerLoss_ExpiredAdvancingStepIsRewoundWhenThePeerReadFails`,
`TestPeerLoss_ARestartUnderAPinnedIDReleasesItsPreviousRunsSteps` (fails with the release off),
`TestPeerLoss_ARestartUnderAPinnedIDReplaysItsPreviousRunsAdvancingStep` (fails with the rewind off),
`TestPeerLoss_ASlowPassLeavesThisRunsClaimsAlone` (fails with a cutoff taken from elapsed time),
`TestPeerLoss_APinnedRestartAsAReaderLeavesItsOldRunGone` (fails with the owner keyed on the engine id),
`TestPeerLoss_ARecentClaimIsLeftToItsOwner` (a fresh claim left alone, the same claim past the age taken back), and in
`internal/peers` `TestPeers_HealthyForRunsWithTheHealthyReadings` (the run starts over after a gap and after a
reading with the own row stale), `TestPeers_LiveRunsReadsTheRowsWithinTheStragglerAge` and
`TestPeers_TheBeatNamesThisRun` (fails with the beat leaving the run as it is).

### `processStep` and `dispatch` (`dispatch.go`)

`processStep` is a sequence of stages - `claim`, `load`, `startTask`, `execute`, then `handStepBack` for a call the
crew's interrupt stopped, or `outcome` and one of `parkInterrupt`/`parkSubgraph`/`retry`/`redeliverStep`, or
`complete` then `transition` - each an `Engine` method taking the run's `*dispatch`. A stage returning `done` ends the dispatch (a lost claim, a closed flow, a payload-version deferral, a failed step).

- **`dispatch` is data only: no methods.** Its fields are grouped by the stage that sets them; a later stage reads a
  group and does not rewrite it, except where a field's comment says so and where the payload is let go (below). The claimed columns are the named field
  `row claimRow`, held by value, not embedded (embedding would promote `destinations()` onto it). The dispatch is
  the step's one per-dispatch allocation, so a value a stage needs later lives in it rather than escaping on its own.
- **Every defer that must outlive a stage is registered in `processStep`**, in this order: the entry-phase
  close, the claimed-dispatch checkpoint, the recovery (`recoverStep`), the span's `End`, the budget's cancel, the
  persist pass's return, the exit-phase close. A defer inside a stage runs when that stage returns.
- **The persist pass is `d.pass`, returned through `defer func() { d.pass.Return() }()`**, never
  `defer d.pass.Return()`: `yieldTurn` swaps it, and a bound method value would return the pass that existed when the
  defer was written.
- **`processStep` owns `ctx`.** It moves the claim stamp after the host call (`database.Away`), and the recovery reads
  the ctx it holds at the end. A stage that moves its own `ctx` (`parkSubgraph`'s `yieldTurnAway`) moves only its copy.
- **The turn the dispatch holds is recorded on it** (`d.heldTurn`): `&d.pass` from the host call on, the entry
  phase's failure turn (`entryTurn`, taken by `failEntry` and `preemptTerminated`) before. `failStep` hands it back
  while it waits on the cohort stripe (`yieldHeldTurn`). It is on the dispatch, not the context, because `failStep`
  is reached only from a dispatch; an API operation's `dbTurn` publishes nothing.
- **A dispatch lets go of the step's payload once nothing reads it** (`dropInput`, `dropPayload`), because what a
  worker holds while it waits, every worker waiting with it holds too - at a queued fan-in, as many as the hold's
  depth. Three points:
  - `load` drops the claimed columns once decoded. The decode copies every field, so they are a second copy of the
    input, held across the host call. The in-flight gauge's count is taken first (`heldBytes`).
  - The transition drops the input, the carrier and the stored changes once it has minted the successors' states.
  - A pure fan-in arrival and a failing step, whose remaining writes carry none of the payload, drop the output and
    the minted states too, before they wait at the fan-in. A worker queued there then holds its stack alone.

  **A dropped field reads as empty, not as a crash:** a new read of a payload field past one of those points moves
  the drop with it, or it reads nothing, silently. Pinned for a queued arrival by
  `TestDropPayload_AQueuedArrivalHoldsNoPayload`.
- The persist/fail family (`failStep`, `failAndReturn`, `failOnPersistError`, `settlePersist`, `persistStep`,
  `persistYielding`, `persistStepYielding`) and `deferNewerPayload`, `handleInterrupt` and `fireFanInDirect` take
  `*dispatch` too: every caller is a dispatch. The primitives under them (`persist`, `probeLease`, `releaseLease`)
  take `(shard, stepID, leaseSeq)`.

### Round-trip minimization in `processStep`

`processStep` is the hot path, and it is strictly **sequential** end to end - the engine spawns no goroutines outside
its lifecycle loops and imports no errgroup. What optimization there is collapses round-trips to a remote database,
not parallelism:

- **Claim UPDATE + step SELECT** - on pgx/sqlite/mssql the claim and read are **one** round-trip via
  `RETURNING`/`OUTPUT` (reads the row *as updated* - a consistent snapshot). MySQL lacks RETURNING, so they are two
  statements run **serially** (claim first, read only on success): running them on separate connections is unsafe -
  an independent read snapshot can observe the pre-transition row and deliver an empty resume payload (the reason is
  spelled out at the claim site in `dispatch.go`). **The MySQL read is fenced on the generation the claim took**,
  which the claim returns in its own OK packet through `LAST_INSERT_ID(lease_seq+1)` (`claim.go`): unfenced, a
  worker held between the two statements past its lease reads a later claim's generation and row, passes every
  fence after it, and commits the transition a second time. Pinned on MySQL and MariaDB by
  `TestMySQLClaim_ReadKeepsItsOwnGeneration` (same-engine and peer re-claims). The dispatch records that generation
  before the read, so a read error also leaves its recovery reset fenced (`TestMySQLClaim_ReadErrorRecovery`).
  The lease size comes from the step row's own `time_budget_ms`
  (referenced self-referentially in the claim UPDATE), not a pre-SELECT.
- **Flow data** - on PostgreSQL it comes back with the claim (below); elsewhere it is read after the claim,
  since it needs the `flow_id`.
- **A flow's graph is read once per graph per replica** (`internal/graphcache`, held as `e.graphs`; how it works
  is in `internal/graphcache/CLAUDE.md`). Dispatch and `flowGraph` read the `graph` column (dispatch on its own
  turn) only when both layers miss. Every intern goes through `internGraph`, which makes a parse failure a
  `permanentError`. `Create` seeds the cache only on a replica that dispatches the shard, and after the commit.
  `graph_hash` is carried verbatim by `Continue` and `Fork`, never recomputed: a copy is its source's graph and
  keeps its key.
- **A transition's successors go in as multi-row INSERTs** (`successorBatch`), in chunks of at most 64 rows (21 binds
  each, under SQL Server's 2,100-parameter ceiling), 1,000 on MySQL and MariaDB (`mysqlBatchMax`, under their 65,535),
  and the rest in powers of two, a statement per set bit of its count (`chunkRows`). **A transition reads back only its first
  successor's id**, for its successor link and the doorbell (`d.firstStepID`), and a resolving arrival its fan-in's
  (`d.fanInStepID`). Where `RETURNING`/`OUTPUT` returns the rows, that id is matched by `step_token`, since neither
  promises VALUES order. MySQL has no `RETURNING`; its `LastInsertId` is a multi-row INSERT's first row. **Do not
  derive the other rows' ids from it** (under the default `innodb_autoinc_lock_mode=2` they are not guaranteed
  contiguous), **nor insert MySQL's rows one a statement to learn them**: a spawn measured ~0.4-0.8 ms of database time
  a branch that way on MySQL 8 and MariaDB, against ~30-70 µs in 64-row chunks (`TestRoundTrips_Spawn`, opt-in) and
  ~25-40 µs in 1,000-row chunks, and sends a statement a branch - each a round trip with `interpolateParams`, two
  without. **Do not shrink MySQL's chunk toward 64**: a spawn at the fan-out limit is one call under the medium
  deadline (under "Size and count limits"), so its statements' round trips set the slowest database it fits. Measured
  with a small integer a branch, so `mysqlBatchBytes` cut no batch short (larger branch states flush sooner, in more
  statements): at 64 rows a 1,000,000-branch spawn is 15,625 statements and took 109-194 s at a 5 ms round trip, at
  1,000 rows 1,000 statements and 27-45 s. Extrapolated from those, it reaches 5 minutes at ~8 ms of round trip
  without `interpolateParams` (~17 ms with) at 64 rows, and at ~130 ms (~270 ms with) at 1,000. **On PostgreSQL several successors go in by arrays** (`successorArraySQL`: the per-row columns as
  arrays, expanded by `unnest`), up to `successorArrayMax` (4,096) a statement: one text and one plan whatever the
  count. A wide spawn sends a
  statement per 4,096 branches instead of per 64. A lone successor keeps the single-row INSERT, which the next
  statement names by `currval`.
- **The transition, `completeFlow` and flow creation are statement batches** (`txBatch`: `queue` pairs a
  statement with the function that reads its result, `flush` sends and reads in order; one round trip per flush on
  PostgreSQL, other drivers run the same statements one by one). A flush happens where something must be read
  before the next statement can be written - an id, or the cohort bump - where nothing else may run while results
  are open, and every chunk of successor rows (64, 1,000 on MySQL and MariaDB, 4,096 by arrays on PostgreSQL) or
  `maxPayloadBytes` of their payloads, to
  bound memory and the statement (`successorBatch.full`) - 4 MiB on MySQL and MariaDB (`mysqlBatchBytes`), whose
  default `max_allowed_packet` refuses a larger interpolated statement that its rows would each fit alone.
  Measured on PostgreSQL (`TestRoundTrips_*`, simulated RTT, about +-0.5): a linear step ~5 round trips, a one-step
  flow ~11, a fan-out cycle of two branches ~20.5.
- **On PostgreSQL the claim returns the flow row too** (`UPDATE dwarf_steps s ... FROM dwarf_flows f ...
  RETURNING s.*, f.*`), so dispatch reads the `graph` column only for a graph this replica has never parsed
  (the claim returns `graph_hash`). The join reads the flow row without locking it: Postgres locks only an
  UPDATE's target rows, so the claim cannot deadlock with a transaction that locks a flow row before its steps
  (`failFlowTx`), nor wait on the root's row it joins for the stop bits. **Do not extend it to SQL Server** as things stand: there the join takes a shared lock on the flow row
  while the claim holds the step row - the reverse of that order - unless the database runs
  `READ_COMMITTED_SNAPSHOT` (recommended, not enforced). SQLite's `RETURNING` cannot reference a joined table,
  and MySQL has no `RETURNING`; both keep the separate flow read.
- **An id a later statement needs is named in SQL on PostgreSQL, read first elsewhere** (`txBatch.insertedID`):
  `lastStepIDSQL`/`lastFlowIDSQL`, the table's sequence's `currval`, so the dependent statement shares the INSERT's
  batch; elsewhere the batch is flushed and the id bound, which costs nothing on a driver that does not pipeline.
  **Do not use a session-wide last id** (`lastval()`, SQL Server's `@@IDENTITY`): it reports the last id generated
  in ANY table, so a trigger a deployment adds would silently become the id written. Both ids are `BIGSERIAL`, so a
  role that can insert a row already holds the sequence privilege `currval` needs. **A `WHERE` clause compares
  with `currval` as a scalar subquery** - `flow_id=(SELECT currval(...))` - which PostgreSQL evaluates once as an
  InitPlan; compared directly, the volatile function cannot be an index key (measured on a 100k-row table: a
  sequential scan against a primary-key index scan). `SET` and `VALUES` take it bare. A flow INSERT that draws
  its own id (`selfFlowInsertSQL`) calls `nextval`, which sets `currval` as a default-filled id does.
- **The transition** queues the lock grab, the successor INSERTs (flushed every chunk - 64 rows, 1,000 on MySQL and
  MariaDB, 4,096 on PostgreSQL - or `maxPayloadBytes`, so a wide fan-out holds only one batch's branch states in
  memory) and the fenced own-row write.
  It writes nothing to the flow row.
  - A **lone successor** (every linear and goto step, every step inside a forEach branch) is named by
    `insertedID`, so on PostgreSQL the transition is BEGIN, one batch, COMMIT. Pinned by
    `TestSuccessorBatch_LoneSuccessorLinks` (concurrent flows, every link checked against `predecessor_id`, every
    flow stopped at its own last step).
  - **Several successors** are flushed and the first one's id read: `successor_id` is the FIRST branch, which
    History's step navigation follows, and PostgreSQL's `currval` names the last id a multi-row INSERT drew, not its
    first row's. Do not replace the read with a lookup by `step_token`: the column is
    in no index, so the lookup visits every step of the flow created after the source - every concurrently
    committed step of a wide cohort - and run from every branch step it is quadratic.
  - The terminal-status guard is read after the statements batched with the grab ran, so a closed flow bails by
    **rolling back** (`errTransitionFlowTerminal`, mapped to nil after `Transact`), and the bail shows in
    telemetry as a rolled-back transaction, as a lease-fenced one does. The DEFERRED grab of a resolving fan-in
    arrival is the exception: its bail returns nil and commits the cohort bump (below).
  - Never close batch results with a `defer`: on a driver that does not pipeline, `Close` runs every statement
    not read yet - every successor INSERT of a bailed transition, under the flow-row lock - while the rollback
    after an early return abandons them unrun.
- **The flow row records only the step a flow STOPPED at** (`dwarf_flows.stopped_step_id`), set by writes the flow row
  takes anyway: the completion and loss writes (`completeFlow`, `failFlowTx`) record the step that ended the flow
  (0 for a completing arrival that resolves a failed cohort, which is not the loss); the interrupt write records
  each chain flow's interrupted step, the FIRST interrupt winning; Resume clears it on the flow it sets running and
  re-points a flow left interrupted at its earliest remaining interrupted step; Terminate leaves it, so a terminated
  flow names the interrupt it waited at when the tree was asked to stop, or none: the stops job's wake keeps every
  flow's record and every caller's prompt (`wakeChain`'s `keepStopped`), and a close under the mark writes none
  (`terminateLostFlowTx`) - a flow it woke from `interrupted` reads `running` with its record until it closes, a
  moment later. Recorded by the drain instead, a fan-out would name whichever branch was preempted last; the godoc
  promises the interrupt (`TestStoppedTask_TerminateKeepsWhatWasRecorded`). `terminateSubtree` leaves it too. Two
  rules keep a running flow's kept record from showing or moving: the summary joins the stopped step only for a flow
  not running (`summaryJoins`), so a running flow names none and matches no `StoppedTaskName` filter, and an interrupt
  records its step only on a running flow that holds none (`handleInterrupt`), so a late interrupt under the mark
  leaves the record the stamp found. Every other running flow records 0. Pinned by
  `TestTerminating_ARunningFlowsKeptRecord` (each rule fails it when removed). A running flow records 0. `FlowSummary.StoppedTaskName` and `Query.StoppedTaskName` read it. **Do not advance it per step:** on
  PostgreSQL every UPDATE writes a full new copy of the row, and the flow row is ~1.2 KB with the graph held inline
  (TOAST moves a value out of line only past a ~2 KB row), so a per-step advance is a row version per step on the
  flow's hottest row - for a pointer the lists show and that is stale by the time anyone reads it.
- **A fan-in arrival flushes the transition first**: the cohort bump runs alone, on no open batch, because whether
  the cohort resolved is decided from it. The ARRIVAL THAT RESOLVES the cohort then sends [the deferred flow-row
  grab + the spawn read + the cohort-members read (`queueCohortRead`)], folds them in Go (`fanInRow`), and queues
  [the fan-in INSERT + the spawn's `fan_in_step_id` write], naming the fan-in step by
  `insertedID`. A pure resolving arrival is BEGIN, bump, two batches, COMMIT: 5 round trips on PostgreSQL. The
  deferred grab's terminal bail **returns nil, committing the bump**, which is sound because everything batched
  with the grab is a read (arrivals then equals size, never exceeds it); those reads still run before the bail, on
  every driver. `terminateSubtree` never reaches the bail: it bumps the arriving step's lease generation, so the
  arrival is fenced at the bump itself (see "Lease fencing"). Under a terminate mark the arrival goes through and the
  cohort's resolution closes the flow (the drain, under "Cancel"). The read is each branch's last step, state and
  changes; on PostgreSQL the pipelined batch reads every such raw row when it is sent, and releases each one as the
  reader moves past it (sequel v1.12.1+), and the rows are held raw until the fold. A field the fold needs that arrived
  as a ref - in the spawn's state, or carried in a branch's last step - is resolved between the two batches, by its
  own query, only when there is one. The ref resolution and the
  cohort-failure statements run between flushes, with no batch open.
- **Do not return the spawn's payload from the cohort bump** to spare the resolving arrival its spawn read. The
  bump runs on EVERY arrival and holds the spawn row's write lock until COMMIT - the queue every sibling of the
  cohort waits in - so it would carry the spawn's `state` across the wire N times to save one round trip on the
  last, and lengthen the hold that is kept short on purpose: at fan-out width 64 a follow-up read inside that hold
  measured 10.1 ms for the cohort-row statement against 6.7 ms without it, and 11.3 ms against 7.9 ms for the
  arrival transaction - 7-13% of fan-out throughput and twice the statement's p99. The spawn read belongs where it
  is: in the resolving arrival's own batch, after the bump.
- **Do not collapse the transition into one PostgreSQL data-modifying CTE** (`WITH lock AS (UPDATE dwarf_flows
  ...), ins AS (INSERT INTO dwarf_steps ...) UPDATE ...`). Its sub-statements run against one snapshot with no
  defined order between them, so it cannot express write-first - the flow row's lock taken before any step is
  touched - which is what serializes concurrent workers on one flow. Statement batches already make the
  transition one round trip on PostgreSQL without giving that up. Any shape that reorders the transition's locks
  needs a concurrency test (`completionraceflow`, `soakflow` reproduce the wedge write-first prevents) and a
  lock-order check, not reasoning.
- **`completeFlow`'s lock grab returns the row it locked** (a locking read on PostgreSQL and MySQL,
  `RETURNING`/`OUTPUT` on the `touch` flip elsewhere), and goes out in one batch with the read of the flow's completed tails (`queueCompletedTails`), which
  the final state is merged from: BEGIN, one batch, the final-state UPDATE, COMMIT. The UPDATE depends on the Go
  merge, so it cannot join the batch; the fallback read of any tails, and a ref resolution, follow only when
  needed.
- **Creating a flow** (`insertFlowTx`, shared by `Create`, `Continue` and a subgraph spawn) is [flow INSERT,
  entry-step INSERT naming the flow by `insertedID`]: BEGIN, one batch, COMMIT on PostgreSQL. A new tree's
  `root_flow_id` is the row's own `flow_id`; a known root (a subgraph child) is bound. **On PostgreSQL the INSERT
  writes the self column itself** (`selfFlowInsertSQL`: `INSERT ... SELECT n, n, ... FROM (SELECT nextval(...) AS
  n) s`), so the row is written once. **Do not write it with an UPDATE after the INSERT there:** `root_flow_id` is
  indexed, so that UPDATE can
  never be HOT: a dead row version, and a new entry in each of the row's indexes, for every flow. The other
  dialects keep that fix-up UPDATE, which updates in place, after the entry step; it writes only the self
  column, since the INSERT stamped `updated_at` in the same transaction. Fork builds its flow rows with the same
  helper. Pinned by `TestInsertFlowTx_ConcurrentCreates` (every new flow's root id points at its own row, and its
  entry step belongs to it) and `TestInsertFlowTx_SelfColumnsInTheInsert` (no fix-up on PostgreSQL; the root ids of
  Create, a subgraph spawn, Continue, and a Fork's root and copied child).
- **A batch reader scans with the PostgreSQL driver's own type conversions** when the batch is pipelined, and
  they are stricter than `database/sql`'s: **scan a column into the Go type it is stored as.** A `SMALLINT` flag
  (`delete_on_completion`, `cancelling`, `advancing`, ...) does not scan into a `bool` - it scans into an `int`.
  A `bool` destination for a `SMALLINT` fails every such scan, so a batched `delete_on_completion` read into a
  `bool` fails every flow completion - and only on PostgreSQL, so the default SQLite run never shows it.

Fan-in accounting issues no sibling/subgraph COUNT queries at all - it reads the
`cohort_arrivals`/`cohort_failures`/`cohort_size` counter columns.

**Transaction constraint (do not reintroduce parallelism here):** a function receiving a `sequel.Executor` - which may
be a `*sequel.Tx` - must not run concurrent statements on it, because a SQL transaction is not safe for concurrent
use. This is exactly what forbids wrapping an errgroup around, say, the flow read and `resolveStateRefs` (which takes
a `sequel.Executor`). It applies to `computeFinalState` and code inside `failStep`/`terminateSubtree` transactions.

### Fan-Out and Fan-In

**Static fan-out** occurs when multiple transitions match from one task. All targets run in parallel, sharing a
`step_depth`.

**Dynamic fan-out** uses `forEach` on a transition to iterate a state array and spawn one task instance per element,
each receiving the element under the `as` key. An **empty array** spawns no branches but does **not** stop the flow:
the transition path routes straight to the fan-in task (`fireFanInDirect`), which runs on the source step's own
`changes` folded onto its `state` - the base `fanInRow` folds a populated cohort onto, with nothing more to fold
(`fixtures/emptyforeachreducerflow_test.go`). The
fan-in target comes from the routing map the engine derives once per graph per replica (`internal/faninmap`),
not from `Validate`. The arm that completes the flow at the source serves two cases: a source that routed to
`END` (`routedToEnd`, below - reachable and deliberate), and `fanInOfSource == ""`, which is effectively
unreachable for any graph the engine accepted: `Validate` (run at `Create`) requires a fan-out source to converge on a `SetFanIn`
task. It is a defensive fallback, not the documented behavior of an empty array.

**A task name read back from a step row matches the graph exactly - never normalize it.** `Validate` refuses a
name with leading or trailing whitespace, since a SQL comparison on MySQL or SQL Server ignores trailing spaces and
a Go map does not; past it, `IsFanIn` and `forEachNames` look the stored name up as it
is. A `TrimSpace` at one of those lookups is a no-op for every valid graph, and if the rule is ever relaxed it misses
the task at that site alone: a padded spawn's forEach names would enter its fold.

**An explicit route to END beats the empty-cohort convergence, and the two are told apart by `routedToEnd`, not
by the cohort size.** A fan-out source is free to also carry a `Goto`/`onError` edge to `END` - "fan out over
the array, or end the flow when the task decides there is nothing left to do" is the shape every task-driven
loop takes. Both that and a genuinely empty array leave `cohortSize` at 0, because the END candidate is filtered
out of `realTasks`, so a `cohortSize == 0` test alone reads a deliberate termination as an empty cohort and sends
the flow to the fan-in. Where the fan-in loops back to the source - which is the whole point of the shape - that is
not a wrong-but-quiet outcome: the flow never terminates and writes a step row per lap (**measured: 21,735 steps in
~6 seconds** before an external deadline killed it). Pinned by `fixtures/fanoutgotoendflow_test.go`, which asserts
the step COUNT and not merely the terminal status, since a loop that ends only when something outside gives up
still reports `completed` in the shapes where it eventually does.

**An override edge out of a fan-out source pushes NO lineage frame, because the runtime spawns no cohort for
one.** `isPushTransition` is already false for a `Goto`/`onError`, so `Graph.validateLineage` mirrors it (the
`tr.Kind != ""` arm; why that arm sits below the fan-in arm is argued at the fan-in arm
itself, and `Switch` is inert there - a fan-out source cannot carry a switch edge). What the mirror buys is that
each of these is settled at `Create` rather than at dispatch:

- **Permitted:** the override may go to `END` (the loop above), STRAIGHT to the source's own fan-in (the source
  IS the spawn, so `fireFanInDirect` converges on its own state), or onto any path that never reaches the fan-in.
- **Rejected:** it may not route into one of the branches, nor onto a path that later transitions INTO the
  fan-in. Neither spawns a cohort, so that arrival lands with `cohortSpawnID == 0` - the trunk case fails the
  step on the not-in-a-cohort guard, and a nested source bumps arrivals on its OUTER spawn and silently drops
  the branch. A graph frozen before the check still hits those runtime guards, which is what they are for.

Pinned by `TestLineage_GotoEndFromFanOutSource` and `TestLineage_OverrideRejoiningFanInRejected`.

**A branch sees its flow's state, plus its element.** Each `forEach` branch's local `state` is the flow state with
three injected fields: `<as>` (the element), `<as>Index` (its position), `<as>Count` (the cohort size). Nothing is
removed. **Do not strip the source array from each branch's local state** as a special case (an N-element
forEach feeding `forEach -> A -> B -> C -> J` otherwise writes N copies of the array into every step row of every
branch, which is what tempts it). A strip is a byte optimization for the one carried field the engine happens to
know the name of, while every *other* large carried field pays the same N x chain-length cost unaddressed; it makes
a branch's state a lie (the branch cannot see the array its own element came from); and it makes a failed fan-out's
`final_state` come back *missing* the array - a failed cohort never reaches its fan-in, so the terminal-state merge
bases on a completed sibling's branch-local snapshot, which is precisely the stripped one. De-duplicating large
carried state is a general mechanism - **state refs**, below - not a per-field deletion. The source array is
*ref'd* (one stored copy, every branch pointing at it), which is the same byte saving without deleting anything or
lying to the branch.

**Downstream suppression via explicit clear** is the author-space way to drop a large source array past the
fan-in. A branch that wants to suppress the source array past the fan-in calls
`flow.Set(<forEach>, nil)` in its body. That writes a delete into the branch's `changes`, the fan-in takes the last
branch's write to a field with no reducer, and the field is absent (or whatever the branch wrote) past the fan-in -
useful for a forEach over a very large array where downstream tasks only care about the per-element transformation.

**A cohort's forEach names never enter its fan-in's fold.** The injected per-branch fields (`<as>`, `<as>Index`,
`<as>Count`) are the branches' own: with no reducer, one branch's element would otherwise win arbitrarily and ride
forward, the flow's state saying which element it saw by *completion order*. So they are left out of every branch's
value before any reducer runs (`forEachNames`), and the fan-in holds what its spawn held for each - its changes applied
to its state - or nothing, and records each in its `lineage_changes` exactly when the spawn's did. A workflow wanting
the element value past the fan-in forwards it under a different key. Convergence (`fanInRow`) and the failed-cohort
rebuild (`foldLostCohort`) both apply it.

- **Excluded before the fold, never restored after it.** A write that stays local to the cohort must not reach a
  reducer: an enclosing numeric `page` under `add` with an inner `forEach ... as "page"` whose task writes a string to
  its `page` would fail the flow at the fold, before any restore could run.
- **Scoped to the spawn's own task** (`tr.From == spawnTaskName`), so an outer cohort's names pass an inner fan-in
  untouched: a step converging out of the inner cohort - still inside the outer branch - sees which outer element it
  is working on. When both levels share an `as` (the default `item`), the inner fan-in holds the spawn's item ref to
  the OUTER element (`TestItemRefs_InnerFanInRestoresASharedAs`).
- **A same-named field the enclosing scope wrote survives.** An outer branch's `pageCount`, or a trunk's, keeps its
  value through an inner `forEach ... as "page"`, whose branches' writes to `pageCount` stay in the cohort.

Pinned by `fixtures/foreachstrip_test.go` (the scoping, nesting, and a failed fan-out at either level against its
convergence).

**Fan-in** is implicit. When the last branch of a cohort arrives, the engine folds the branches' values through the
reducers and creates the next step(s) in a transaction that prevents duplicate next steps when several workers finish
branches at once.

**A step's changes apply onto its state as plain values everywhere but a fold (`State.Apply`).** That covers the
dispatch view (input with the earlier runs' changes applied), the successor base (`successorBase`, which routing also
reads), a fan-in's base (the spawn's changes applied to its state - the value every branch was handed),
`fireFanInDirect`, the final state's tails (`mergeTerminalSteps`), and the interrupted `Snapshot`. Only the fan-in and
`Continue` fold through the reducers. An apply that fails - an addition onto a field that holds no list - is a pure
function of the data: a successor-base failure fails the step before anything is written. Pinned by
`fixtures/terminalreducerflow_test.go`, `fixtures/emptyforeachreducerflow_test.go` (branches handed the spawn's 5,
the fan-in 5 plus theirs) and `TestHandOff_ReducerErrorFailsTheStep`.

- **The step's whole changes are what the carrier returns** (it was seeded with the earlier runs' changes); persist
  them as they are, never composed onto them again (`workflow/CLAUDE.md`, "A step's runs compose").
- **A value in no row is never anchored at the step that made it**: a fan-in's fold, and a list a step extended by
  an addition. A ref there would resolve to a branch's value or the addition alone. A list value is stored as a list
  naming the rows that hold its elements (`appendFolds` for an addition at the linear, branch and `fireFanInDirect`
  mints; `cohortListFolds` at a fan-in); any other is stored inline (passed to `Mint` as `inlineOnly`). Pinned by
  `TestArrayRefs_AppendLoopStoresEachElementOnce`, `TestArrayRefs_ListAtTrunkFanInAfterInnerCohort`,
  `TestStateRefs_EmptyForEachFoldsAReffedBase` and `fixtures/arrayrefsflow_test.go`.
- **A base the fold reads may be carried by a ref**, so it is resolved first: `fanInRow` resolves the spawn's fields
  its fold takes as a first contribution and the fields its addition extends, `fireFanInDirect` the fields it extends
  (`TestStateRefs_EmptyForEachFoldsAReffedBase` fails without the resolve). A merely carried ref is left alone, and
  `Mint` carries it forward from the spawn's refs.
- **Known cost: a fold under any reducer but `append` is stored inline.** A large `concat` transcript or `merge` map
  folded at a fan-in is copied into the fan-in's state.

**Fan-in.** `queueCohortRead` reads the spawn and each branch's last step - the rows its arrival flagged
(`branch_exit=1`) - `ORDER BY fan_out_ordinal, step_id`, through `idx_dwarf_steps_exits`, which holds only exits.
`fan_out_ordinal` is stamped at fan-out from the branch's position in the spawn loop (the `forEach` array index or
static declaration order), so order-sensitive reducers (`append`/`union`/`concat`/`merge`) fold in input-array order
rather than completion order. The firing gate is `cohort_arrivals >= cohort_size`, a counter on the spawn step
independent of the read. At a convergence every branch completed. `fanInRow` then:

- **Takes each branch's value from its last step** (`branchValueFrom`): the fields its lineage wrote before that step
  (`lineage_changes`) and the fields the step's `changes` write, minus the cohort's forEach names, each as the
  step's `changes` applied to its `state` leave it, a deleted one a null. Every other step of the branch is unread:
  O(branches), not O(steps). **Do not read a branch's value off its fields alone** (the step's whole state): a field
  the branch never wrote holds the value it inherited, and folding that counts the spawn's value once per branch.
- **Folds a field a reducer combines only if some branch gives it a value, not a null** (`foldBranches`); a field
  no branch gave one keeps what the spawn held, untouched - an untouched scalar under `append` is never wrapped, a
  `union` holding duplicates never deduplicated. An entering field is folded from nothing: **the spawn's value first,
  as a contribution, not as a base**, so a scalar a write left in an `append` field folds as one element (a base must
  be a list), then each branch's value. A field with no reducer takes the last branch's write, a delete included.
- **Folds the spawn's value in only where its branch owns it** (`spawnOwns`): always on the trunk; inside a branch only
  if the branch wrote it - in the spawn's `lineage_changes` or its `changes`. **Do not fold an inherited value at a
  fan-in inside a branch**: it becomes that branch's value, and the outer fan-in counts it again. The fan-in's own
  task reads only what its branch wrote for such a field.
- **Records its write set** - the fields that entered the fold and those without a reducer a branch wrote - in the
  fan-in's `lineage_changes` with the spawn's list and the spawn's writes (`fanInLineage`), when the fan-in is inside
  a branch, so the outer fan-in takes them from the branch's last step.

Pinned by `TestFoldBranches_EntryCondition`, `TestLineage_RecordsWhatTheBranchWrote`,
`TestChanges_LineageRecordsWhatTheBranchWrote`, `fixtures/nestedreducerflow_test.go` (three levels deep, a step after
each inner fan-in, converged, failed at either level, and a Fork at an inner fan-in) and
`fixtures/sequentialfanoutflow_test.go` (two fan-outs in sequence in one branch, the second folding onto the first's
result through the recorded write set alone; fails with the write set left out of `fanInLineage`).

**A fan-out that never converged is rebuilt as its fan-in would have folded it** (`foldLostCohort`, for a failed or
cancelled flow's final state; a terminated flow has none), from each branch's last step: a step of the cohort with no
forward edge (`successor_id=0` - an arrival, or the step that failed, was cancelled or was terminated), or a fan-out
source in the cohort whose own cohort never converged (`cohort_size>0 AND fan_in_step_id=0`), which hands on its inner
cohort's rebuild with that rebuild's write set. A lost branch's last step is NOT flagged `branch_exit`: the rebuild
finds it by the edge it lacks, so no failure path writes anything for it, and a flagged inner spawn - whose
`successor_id` names its first child - would lose that link in History. An error voids a run's writes where the run
ends - a failing run stores none - so a lost step's `changes` hold only what its runs left as facts: a retry's earlier
attempts, the run that interrupted, a run a Cancel covered. **Do not filter by status at the rebuild**: it voids those
writes a second time, and the same work then counts on the trunk and vanishes in a branch. Pinned by
`fixtures/lostbranchflow_test.go`, `fixtures/nestedreducerflow_test.go` and the cohort shapes of `TestHistories_*`.

**A reducer error fails the flow** - a value a reducer cannot fold (a
string under `add`) errors `fanInRow` and the resolving step fails naming the field; never
discard it, or the fan-in runs with that field's branch values silently dropped. It is wrapped as a
`permanentError` - a deterministic failure of the engine's own computation inside a persisted write - which
persist does NOT retry and `settlePersist` fails without `dwarf_steps_write_failed`: routing it through the
storage classifier would page an operator for a type mistake after a minute of pointless backoff. Wrap only a failure
that is a pure function of stored data; a database error from the same computation is transient. The failed flow's `final_state` is `{}` - `computeFinalState` folds the
same values and hits the same error, and `failFlowTx` falls back. (An unknown reducer name never gets this far:
`Graph.Validate` rejects it at `Create`.) Pinned by `TestFanIn_ReducerErrorFailsTheFlow`, which also asserts neither
write metric moves. `foldLostCohort`'s fold - a failed fan-out's final state - is wrapped the same way. A
terminated flow computes no final state - closed under the terminate mark (`terminateLostFlowTx`) or by
`terminateSubtree` - so a flow whose state cannot be folded still stops: propagating the fold's error would leave it
impossible to stop (`TestTerminate_ReducerErrorDoesNotBlockTerminate`).
`isPermanentError` also counts a state ref the stored rows cannot satisfy (`staterefs.IsUnresolvable`: a ref to a
missing step, a field or element not where it says, an unreadable refs or state column), raised from resolves no
engine wrapper reaches, and a stored graph that cannot be parsed (`internGraph`). A failed READ is neither, and
stays transient. Pinned by `TestTerminate_UnresolvableRefDoesNotBlockTerminate` (Terminate of a flow whose
tail refs a missing step: the preemption reads no state) and `TestInternGraph_UnreadableGraphIsPermanent`.

**Escalation is counter-based (`cohort_failures`), not status-based, and happens *before* `fanInRow`.**
`fanInRow` itself never marks the flow terminal - but it is only reached when the cohort resolves with
`cohort_failures == 0`. The escalation decision lives one level up, in the cohort-arrival path of `processStep`:
when a branch's own `failStep` runs with no `onError` handler, `propagateCohortFailure` bumps the spawn step's
`cohort_arrivals` **and** `cohort_failures` - and `cohort_cancellations` too when the loss is a cancellation -
(walking up nested cohorts); and when a cohort fully arrives with
`cohort_failures > 0`, the flow is **failed** instead of creating a fan-in step (`fullyResolved && failures > 0`).
The signal is a *counter* incremented only by a genuine `failStep`. **Do not escalate on member *statuses*
read in the merge** (fail on any `failed`/`cancelled` member): that races with OnError recovery, and made the
fanouterrorflow fixture flaky. A branch that errored but has an `onError` handler
does **not** bump `cohort_failures` - its step is marked `completed` and routed to the handler, so the cohort still
converges and the flow recovers via the handler -> fan-in path. A **`cancelled` member DOES escalate**: a
cancellation reaches the branch through `failStep`, which settles it `cancelled` and bumps both `cohort_failures` and
`cohort_cancellations` - so a new cancellation path must go through `failStep` too, or it skips the bump and lets the
cohort fan in on a cancelled flow. **A member preempted under the terminate mark escalates the same way**, as a
failure, and the resolution closes the flow `terminated` (the drain). A member `terminateSubtree` terminated does not:
it closes the flow in the same transaction. So the invariant is precise: escalate on every unhandled branch loss that
reaches `failStep` with no `onError` (a failure, a cancellation or a preemption under the mark), never on an
onError-handled error or a sibling the orphan sweep terminated.

**Retry rejoins its cohort naturally.** `flow.Retry` rewinds the failed step in place - same `step_id`, `lineage_id`,
`fan_out_ordinal`, just `status='pending'` and the prior error/park slot cleared. The merge query sees one row per
branch regardless of attempts, so retry can't double-count. A host's `flow.Redeliver` re-pends the same row too.

**A Redeliver re-pends the step as it stands (`redeliverStep`).** One statement, fenced and guarded as the Retry
rewind is (`status='running' AND lease_seq=?`, a zero-row match a no-op), writing the run's `changes`,
`redeliveries+1` and the backoff's `not_before`, and nothing else: `attempt`, the park slots and the subgraph children
stay, which is the whole difference from a Retry. It is the host's alone - its wait for a worker it could not reach -
and a task that arms one fails through the host's `workflow.ValidateResult` (`workflow/CLAUDE.md`), so the engine
never sees a task's. Its bound counts `redeliveries`, which the Retry rewind resets, and so does every write that
resolves a park: Resume's leaf flip, the subgraph revive (`reviveCaller`), `deliverSubgraphError` and
`resolveFailedSpawn`. So a step's own retries, and waits from before it got its answer, spend none of a host's
horizon; a Fork's re-parked caller starts over at its revive. Three consequences to hold:
- **A new park-resolving write sets `redeliveries=0` too**, or a wait before the park spends the horizon after it.
  Pinned by `redeliverflow_test.go`'s `a_resolved_park_starts_the_count_over` (Resume) and
  `a_returned_subgraph_starts_the_count_over` (the revive, a failed child, a failed spawn), each failing with its
  own write's reset removed.
- **Redeliver keeps a resolved subgraph's ERROR too.** A spawn that failed (`resolveFailedSpawn`) or a failed child is
  delivered on the same slot, so the redelivered run returns the same error; a task that wants the child spawned
  again retries.
- **The exempt subgraph caller runs holding its flow's cancellation** (`execute` sets it on the carrier), which
  `Retry` and `Redeliver` return instead of arming. Without it the claim's `subgraph_done` exemption, which a
  Redeliver keeps, lets a caller its host keeps redelivering run past the Cancel at every claim. **Do not narrow the
  exemption instead** to "the task saw the result": a host's Redeliver comes from a run the task never saw, and the
  row cannot tell the two apart. A Cancel landing mid-run still costs one more run: that run's Redeliver arms, and the
  next claim carries the cancellation. **The carrier's refusal is not the enforcement:** a host may arm a Retry or
  Redeliver anyway - one that takes a reply unchecked - so `outcome` honours no request of a run that held the
  cancellation: the run takes the cancellation on its `onError` whatever it returned, a host's `ValidateResult` error
  kept on its step as its own (under **Cancel**). Pinned by `redeliverflow_test.go`'s
  `a_cancelled_caller_stops_redelivering`, `an_unchecked_reply_that_redelivers_past_the_cancellation` (it loops until
  the test's ceiling without the check) and `a_checked_reply_that_redelivers_is_cancelled_keeping_its_error`.
Pinned by `fixtures/redeliverflow_test.go`, `TestRedeliverRewindVsTerminate_Deterministic` and `hosts`'
`TestRemote_AWaitKeepsAResumedStepsAnswer` (fails with the host waiting on `Retry`).

**Do NOT replace the shared `cohort_arrivals` counter with per-member arrival state.** Every sibling bumps the
same spawn row and holds its write lock until COMMIT, so siblings serialize, and the idea of marking each
member's own row (`cohort_arrived`, plus a `cohort_resolved` exactly-one-resolver claim) keeps re-suggesting
itself. Built and measured, it cut contention 12-40x and LOST throughput at five of six A/B points (to -29%),
worse as load got realistic: it must commit before counting (counting inside the arrival lets the last two
members miss each other's uncommitted marks under READ COMMITTED and strand the cohort forever), so it trades
a lock wait for a second transaction, and a blocked lock is connection occupancy, which a second transaction
adds to. It also only redistributes row versions (5.59 -> 6.18 updates per step), and production branches,
finishing at different times, convoy less than any zero-delay benchmark (~100ms of spread halves the
contention). Eliminating the lock did not raise the measured fan-out ceiling. **Before trying again, show that
the spawn-row lock is the BINDING constraint on the target workload** - sample `pg_stat_activity` from one
long-lived `psql` session (`wait_event='transactionid'` is a row-lock wait, `'tuple'` the queue behind it;
exclude `ClientRead`).

**The lock's connection occupancy is relieved per-peer with a Go lock instead.** Each worker takes a fixed
striped Go lock (`e.cohortLocks`, keyed on the cohort's spawn via `cohortLockStripe`) BEFORE opening the
transition (`processStep`) or failure (`failStep`) transaction, so a losing sibling parks holding NO
connection; the row stays the cross-peer source of truth, and spawn-row occupancy drops from cohort width to R.
It adds no round trip (measured locally at width 64: `tuple` waiters 146 -> 0, throughput up). It is not a
ceiling fix: at width 256 the binding wait is relation extension from the successor INSERTs.

*Implementation load-bearers (`processStep`, `failStep`, `cohortLockStripe`):*
- **Fixed striped array, never resized.** A stripe array's mutual exclusion rests on a key always mapping to the
  same lock instance; a resize (e.g. to track a changing worker ceiling) would hand two goroutines different
  locks for one key and silently lose exclusion. Sized generously (8192), not tuned: a collision is benign - two
  live cohorts sharing a stripe cost one arrival a brief connection-free wait, never correctness.
- **Acquired before any DB work, at most one per worker, leaf-level only.** The stripe is the direct (bottom)
  cohort level; `propagateCohortFailure`'s ancestor bumps walk UP and stay DB-serialized. Because every worker
  takes its one stripe BEFORE holding any database lock and never takes a second, no Go/DB lock cycle can form.
- **Released before `processStep`'s post-commit switch.** A non-contention persist error routes to
  `failOnPersistError` -> `failStep`, which re-locks the SAME stripe, and the stripe is not reentrant - so the
  normal release is explicit there; the deferred unlock is only the panic backstop.
- **A waiter waits no longer than its lease, so each stripe is a FIFO lock with a deadline (`cohortStripe`), not a
  `sync.Mutex`.** `lockCohortStripe` waits until the stripe is handed over or the lease the claim set runs out
  (`leaseDeadline`: the local time before the claim was sent, plus the step's budget and the margin, a lower bound
  since the database stamps it later). Past that every call the waiter would make ends with the lease anyway, so it
  leaves the line and abandons as a fenced worker does, and its step is taken back - a completed arrival by the orphan
  repair, replayed without its task; a failure not yet written by lease recovery.
  - *Do not keep a waiter's lease alive with extensions.* Under the lease context an extension buys the waiter no time:
    it moves `lease_expires` but not the context, so it only holds recovery off. It is also an UPDATE - a dead tuple
    and its WAL, on the database the queued arrivals are waiting for; ticked on a fixed interval from parking, a
    150,000-branch `forEach` on PostgreSQL 16 made 340,758 of them. The 10-minute margin is what covers a long queue:
    the widest measured (150,000 branches) drains in under a minute.
  - *Why not the obvious locks.* A `sync.Mutex` has no timed acquire. The explicit queue gives one, and unlock HANDS
    the stripe to the head, so service order is arrival order; a waiter whose deadline fires as the stripe is handed
    to it passes it on (`abandon`).
  - *Cost.* The uncontended path allocates nothing; a waiter allocates a channel and a timer. A handoff admits no
    barging, but `sync.Mutex` hands off too once a waiter has blocked past 1ms (starvation mode), which millisecond
    transaction holds reach routinely - so the width measurements above, taken with `sync.Mutex`, were very likely
    already in handoff mode. This lock has not been benchmarked at width. 8192 stripes are ~320KB per engine.
  Pinned by `TestCohortStripe_FIFO`, `TestCohortStripe_Abandon` and
  `TestCohortStripe_AQueueOutlastingItsLeasesIsReplayed` (a queue held past its leases: the orphan repair takes the
  arrivals back, their replays land, the join runs once and no task runs again).
- **The pure arrivals queued on a stripe land in ONE transaction (`arrivalBatch`, `cohortbatch.go`).** Serialized on
  the spawn row, arrivals commit one after another and cannot group their commits, so one cohort absorbs at most one
  arrival per transaction - measured on PostgreSQL 16 at width 150,000: ~2,700 arrivals/s alone, ~8,200 batched, the
  fan-in 33 s after the last branch alone and 2.3 s batched. A pure arrival (`advance`: no successor, not a fan-out
  source) that finds the stripe held joins its cohort's open batch; the first to join leads it, queuing on the stripe
  like any waiter, and seals it when served, so later arrivals open the next. The others wait on the batch, holding no
  turn and extending nothing.
  - *A member takes a turn back only when it landed into a flow it lost by resolving its cohort*, whose tail can
    re-offer a parked caller with a read. A member handed back (`arrivalSolo`) does not hold the stripe, so `advance`
    queues it there with the turn handed back and takes one after. **Do not re-take unconditionally** (`yieldTurn`'s
    shape): a landed or fenced member does no database work after the wait, and a handed-back one returns any turn
    at once, so every member of every batch would queue for a turn only to return it, each ranked ahead of every
    gate acquirer by its older claim. Pinned by `TestCohortBatch_ALandedMemberTakesNoTurn` (fails with the
    unconditional re-take).
  - *Each member's arrival still commits with its own row*, which is what makes this sound. The transaction writes
    the spawn's `+total` first (the lone bump's order), then every member's `advancing=0` in one statement, each row
    fenced on its own member's generation (a `CASE step_id`), then reads the counters; a member whose fence matched
    nothing is taken back off the counter before anything reads it, and the last member not fenced resolves the
    cohort exactly as a lone arrival would (`resolveCohort`). **Do not fold the arrivals into a `+k` held in memory
    and written apart from the members' rows**: either order of the two writes leaves a crash window that strands the
    cohort short of `cohort_size` (the count lost) or handles a member twice.
  - *Do not clear the members with a statement each.* Only PostgreSQL pipelines a batch; on every other driver each
    statement is a round trip under the spawn row's lock, about 258 at the cap. The cleared count says whether any
    member was fenced, and only then does the transaction read the members back to find which - a member the clear
    matched reads `advancing=0` at its own generation, which only its own dispatch writes. Pinned by
    `TestCohortBatch_FencedMemberIsLeftOut` (fails with the read-back skipped).
  - *A batch can hold two members of one step*: the orphan repair takes a waiting member's step back, and the replay
    arrives at the same open batch. **A step's `CASE` arm carries the newest generation among its members**, never
    one arm per member: a `CASE` takes its first matching arm, so the stale member's generation would fence the
    replay too, and the cohort would stall until another lease lapsed. Pinned by
    `TestCohortBatch_AReplayBesideItsStaleMemberLands` (fails with an arm per member).
  - *A member never abandons the batch*, not even when its lease is taken back, because the leader may be using its
    dispatch; the batch's own fence leaves it out. Pinned by `TestCohortBatch_FencedMemberIsLeftOut` (the leader
    fenced; fails with the take-back removed).
  - *Leading and arriving are decided apart.* The leader leads even with its own lease gone, so it waits for the
    stripe holding no turn and with no deadline. But a member arrives only inside its own lease, and the fence cannot
    enforce that: a lapsed member's row still matches its generation until the orphan repair bumps it, so a batch
    bounded by its latest lease counted a lapsed leader's arrival and cleared its flag. So once the leader holds the
    stripe it seals the batch and sets the lapsed members aside (`arrivalLapsed`, the orphan repair's to replay)
    before it waits for anything; with none live it takes no turn and hands the stripe on at once - waiting, it held
    the stripe and every arrival behind it until a turn came free. The turn is taken on the live members' leases, and
    each transaction runs until the first lease among the arrivals it lands. Pinned by
    `TestCohortBatch_ALapsedMemberIsLeftForTheRepair`, `TestCohortBatch_ALapsedBatchWaitsForNoTurn` (each fails with
    the lapse checks removed) and `TestCohortStripe_AQueueOutlastingItsLeasesIsReplayed` (the leader's lease lapsed,
    its replay's not).
  - *A batch that will not commit hands its members back* (`arrivalSolo`, the zero value, also what a panicking leader
    leaves): each then runs its own transaction, which retries and classifies the failure as an arrival that never
    batched does. Do not classify for the batch: one member's permanent error (a reducer that cannot fold, at the
    resolving arrival) would fail every member's step.
  - *The leader's cleanup covers its wait for the stripe, not only its work* (`leadBatch`): a leader that panics
    must still seal the batch and close `done`, or the members wait forever and later arrivals join a batch nobody
    leads (`TestCohortBatch_LeaderPanicReleasesTheBatch`, through `FaultPanicBatchLeader`). `recoverStep` does nothing
    on a panic, so the leader's step stays completed and flagged, and the orphan repair replays it.
  - *The transition's test seams are consulted once per member* before the batch writes, and a member whose fault
    fires leaves the batch and meets it first in its own transaction (`dispatch.firedFault`), so an armed fault means
    what it means for a lone arrival (`TestCohortBatch_FiredFaultLeavesTheBatch`).
  - At most `arrivalBatchMax` (256) members per transaction: the transaction holds the spawn row's lock, which every
    other replica's arrivals wait for. An arrival that finds the stripe free runs its own transaction as before, so
    an uncontended cohort pays nothing.
- **A cohort's claims are paced to its fan-in (`enterFanIn`, `cohortlock.go`).** A worker queued on the stripe or in
  a batch holds its candidate, so the crew counts it busy, and holds no turn, so the gate admits the next claim. When
  a cohort's branches finish faster than its arrivals land, every take then finds nobody idle and the crew grows by a
  worker per branch claimed, to its maximum: the gate brakes growth only for a wait that is a turn
  (`internal/workers/CLAUDE.md`). So each stripe counts this replica's workers at each of its cohorts' fan-ins, and
  while they number `fanInHoldAt` or more the cohort's lineage is held in the candidate cache (`HoldLineage`,
  `internal/candidates/CLAUDE.md`): a worker with nothing else to take parks, counted idle, while the candidates of
  every other key and band are still handed out, and the release as the arrivals land hands the held ones out at
  once. The cohort's share of the plan goes unused meanwhile: no other work is given it, and a held cohort at a better
  band still holds the doorbell's bar at that band. Unpaced,
  the crew becomes the fan-in's queue: as many workers as branches claimed and not yet landed, each with its stack,
  bounded only by the crew's maximum, which knows nothing of memory - a wide forEach of quick tasks can exhaust the
  process on the way.
  - *The pacing happens before the pop because that is the only place a wait stops growth*: a worker that has not
    taken a candidate counts idle, which is the rule the crew's growth turns on (`internal/workers/CLAUDE.md`). So
    the crew's rule needs no exception, and the waiting worker keeps the turn it handed back.
  - *Do not make the fan-in's waiters hold their turns instead.* Every turn would go to one fan-in's queue, starving
    every other flow on the shard, and the batch leader needs a turn to land the batch its members wait on: with
    the turns all held by the members, the two wait on each other.
  - *Do not count a worker waiting at the fan-in as idle for growth.* The crew would stop growing, but the worker
    still holds its candidate, so once every worker is parked there nobody takes another flow's candidate until a
    batch lands. The hold stops only the cohort's own candidates.
  - *Do not skip a held cohort's candidate at the claim instead of keeping it cached.* A dropped candidate returns
    only at the next refill, whose period is fixed while the depth shrinks with the pool, so on a small pool one
    fan-in could start no more than a depth's worth of branches per refill.
  - *It reorders nothing within a fairness key.* A key's fetch takes its oldest due rows, so while a wide cohort is
    held its unclaimed branches fill the key's share of every refill and later work on the key waits behind them -
    as it does unpaced, oldest first within a key being the contract, but at the fan-in's pace rather than the
    claims'. Work on other keys is untouched, which is why a wide flow wants a key of its own. **Do not exclude held
    lineages in the fetch** to let it through: the selection index cannot seek past a lineage, so the scan reads
    every held row to find the runnable ones behind them - up to the cohort's width, every refill.
  - *Handing a waiting arrival to its batch and freeing the worker* would bound the crew without the hold, but
    `processStep` would return before its work is done and the queue would still reach the cohort's width. Held in
    reserve.
  - *The depth is half the cache's capacity* - the dispatch count, re-set wherever the cache is sized - enough for a
    batch landing and the next gathering. Behind a held fan-in the crew stays under its floor, plus the depth, plus
    the one cache of candidates that may already have been handed out when the hold engaged.
  - *Only workers AT the fan-in count*, from joining a batch or queuing for the stripe until the arrival lands -
    never one in a task, so a cohort of long tasks still grows the crew as far as it needs. A worker is counted once:
    an arrival that fails on its way also passes `failStep`'s stripe (`dispatch.atFanIn`).
  - *A candidate carries its lineage* - from the fetch (`lineage_id`) and from every doorbell - so a held cohort's
    steps are known before anyone claims them. A step's lineage is the spawn of the cohort it arrives at.
  - *The cache is called under the stripe's mutex*, so two crossings of the depth cannot reach it out of order; the
    cache never calls out, so the order cannot invert. The hold is re-derived from the count at every arrival and
    departure, so a resized depth takes effect at the next one and the last worker to leave always releases.
  Pinned by `TestFanInHold_AQueuedFanInStopsTheCrew`, which holds a cohort's stripe from its source task (it fails
  without the hold: the crew runs to the cohort's width), and by the cache's hold tests.

### Candidate de-duplication: the partition (cross-peer) and the claim map (intra-peer)

A candidate the refiller selects can be one another worker is already claiming, and every such duplicate
costs a **full dispatch round trip to be told it lost the CAS**. There are two distinct sources, they need
two distinct mechanisms, and each is useless against the other's case:

- **Cross-peer.** The planner's key pick is independently random per replica, but *within* a key the fetch
  is deterministic (`ORDER BY created_at, step_id`), so every replica that picks a key fetches the SAME
  oldest rows. Handled by `partitionPredicate` - `AND step_id % R = ordinal` in **both** phase 1 (so the
  tally reflects the owned slice) and phase 3 (so the fetched ids actually are owned). Phase 1 alone is
  not enough: it only shapes per-key counts, while phase 3 returns the ids workers claim.
- **Intra-peer.** A claim issued but not committed still reads `pending`, so this replica's own next pass
  re-selects a step it is mid-claim on. Handled by the `claims` tracker (`internal/claimstracker`, which owns
  the 2-4s window, the two-generation roll and the `(shard, stepID)` key): `TryClaim` in the worker loop,
  before `processStep`.

Both are **advisory**: the claim CAS remains the only thing that grants a step, so a stale or missing entry
costs a wasted round trip or a deferred dispatch, never correctness.

**Three metrics price the three stages of candidate waste, and they are not interchangeable:**
`dwarf_refill_candidates_discarded` (selected, never popped - refiller oversupply),
`dwarf_steps_claim_preempted` (popped, skipped before any claim - round trips SAVED by the map), and
`dwarf_steps_claim_lost` (popped, claimed, lost the CAS - round trips WASTED). A healthy engine converts
what would have been *lost* into *preempted*; comparing the two is how you tell the map is working rather
than over-suppressing.

**Engine-side load-bearers of the claim map:**

- **Check in the worker loop, not inside `processStep`.** A skip then costs nothing but the next `Pop` (which
  blocks on an empty cache, so no busy-spin), and skips are self-limiting. Do **not** ask for an extra scan
  on the skip path - measured at a 0ms interval, it fed an already-spinning refiller (throughput 1,632 -> 941).
- **EVERY path that re-offers a step to THIS replica must `RelinquishClaim` first**, since the window outlives
  the step's previous dispatch. Five paths do: the recovery-defer reset, the `flow.Retry` rewind and the
  `flow.Redeliver` rewind (all `dispatch.go`), `deferNewerPayload` (`payloadver.go`), and **`enqueueStep`** (`operations.go`), which covers
  every cold re-offer site (surgraph revive, a lost child re-arming its caller, `deliverSubgraphError`, the
  resume leaf, Fork's leaf). `enqueueStep`'s is the easy one to miss, because only the empty-partition `Offer`
  exposes it: a revived caller is popped at once and skipped until the window ages out (189 of 500 flows in
  `fixtures/completionraceflow_test.go` failed to drain in 30s without it).

**The partition divides DISPATCHERS, not the pool divisor** - counted per shard from `dwarf_peers.dispatched_at`
freshness, which is EVIDENCE that a piston turned rather than a claim of intent (`internal/peers/CLAUDE.md`
owns the evidence rules: registration does not stamp it, the busy term is duration-qualified, and the count
needs both of the piston's loops to have turned). Over-counting the pool divisor collapses a database, while over-counting
dispatchers strands work, so the pool errs toward keeping a replica and the partition toward dropping one. A
registered replica that dispatches nothing on a shard must get no residue class there:
`fixtures/crossreplicaawait_test.go` (an await-only replica that registers) hangs if it does.

**Everything fails open.** Solo dispatcher, unknown ordinal, an ordinal out of range, a Sonar gone blind, or no
Sonar at all - each disables partitioning on that shard, because partitioning EXCLUDES rows: a wrong pair
strands a residue class, while declining only restores overlapping selection. The pair is published as ONE
value, so a reader never sees an ordinal against the wrong count, and both come from one shard's rows.

**The doorbell is deliberately NOT partitioned** - it is gated only by role (see "Dispatchers"). Partitioning
it would delay exactly the sequential-hop case it exists for; admissions are bounded by vacated slots, and the
worst case is one lost claim against the owner's fetch. It concerns **only this replica's own** origination
sites: there is no cross-replica `enqueue` - **do not add one**, since a peer's offer is the one case that
genuinely races the residue class's owner.

**Known residual: replica death strands a slice for up to the dispatch window (5s) plus a read cadence**, until
its row ages out and ordinals re-seat. Self-healing, and accepted rather than covered by an age-based fuse (a
threshold above normal queueing delay - seconds under load - would not fire when needed, and below it would
disable partitioning under exactly the load it is for).

**A replica that is SLOW rather than dead keeps beating and keeps its class, so the partition alone strands
its steps; `internal/piston`'s STEAL is the answer** (measured: a crippled peer capped a fleet commanded to
500 steps/s at ~150, worse than removing it; with the steal, ~460-500). The mechanism and measurements are in
`internal/piston/CLAUDE.md`. Three things stay the engine's:

- **The pair is still `partitionOn(shard)`** - the steal relaxes its predicate, not how it is derived, and every
  fail-open case still disables partitioning outright.
- **`dwarf_steps_stolen{shard}` is the operator's signal that a peer is alive but not serving its share** - zero
  in a healthy fleet by construction (the grace blocks a fleet that is keeping up); read
  `dwarf_steps_claim_lost` against it, since stealing trades exclusivity for coverage.
- **The doorbell bypasses all of it, so a fixture must create from an await-only (`SetMaxWorkers(0)`) replica to
  test any of this**: a chain created on a dispatcher walks hop by hop there and never consults a class. The
  fixtures keep the production doorbell and still exercise the steal.

### Reducers come from the graph; `changes` holds every kind of write

**Every fold reads the reducers from the flow's frozen graph** (`graph.Reducers()`), and no row stores them: the
fan-in, the failed-cohort rebuild and `Continue` take them as an argument. No carrier carries them: a write replaces
the field whatever its reducer, and a nil deletes it. A reducer stored on a row could go stale or be forged by a remote host; one read from the
graph cannot. Every other apply - the successor base, a re-run's view, the interrupted `Snapshot`, the error route's
`onErr` - is plain and reads none. Pinned by `TestChanges_ReducersComeFromTheGraph` (no dispatch carries them, and a
remote host returning reducers changes nothing), `TestChanges_InterruptedSnapshotShowsTheTasksView` and `TestChanges_ErrorRouteReplacesEarlierWrites`.

- **The `changes` column is `workflow.Changes` JSON** (`workflow/CLAUDE.md`): read it with `changesOf`, never
  `workflow.NewState`, and write it with `marshalPayload`; `Step` shows it as a `State` (`changesView`). An unreadable
  column is a `permanentError`, never no changes: read as none, every fold, final state and re-dispatch built from it
  drops the step's writes silently (`TestChanges_UnreadableColumnIsAnErrorNotNoChanges`).
- **A task's result is checked, not trusted** (`checkChanges`): every name valid (`workflow.IsValidFieldName`,
  which excludes the addition suffix), and an addition only as a list of elements. Each fails the step, naming the
  field. Pinned by `TestChanges_RemoteResultIsChecked`.
- **An addition is recorded at persist time, on every field, in the trunk and in a branch** (`recordAdditions` in
  `processStep`, before `changesJSON`): an addition is relative to the step's own input, and every apply of a step's
  changes is onto its own input - a branch's last step's included, at its fan-in. The persist turn is already held there, so only a byte compare runs under it (the input array, minus its closing
  bracket, as a prefix of the new one). When it misses, the slow pass runs with the turn handed back (`yieldTurn`):
  it counts both arrays' elements (`arrayLen`), since a rewrite with no more elements than its input - a truncation,
  a replacement - extends nothing, and decodes both only when the count does not decide - measured ~2.8 ms per step
  at 100 respelled 1 KB messages and ~27 ms at 1,000, too long to hold a connection's turn. **Do not move the count
  under the turn:** it allocates nothing, but it is linear in the arrays, ~190 ms for two 64 MiB ones. **Gate the
  decoding on element counts, never on byte length:** an input spelled longer than the task writes it - its elements
  added by a host whose encoder escapes what Go writes plain - makes a rewrite one element longer shorter in bytes
  than its input, and a length gate in front of the decoding pass stores the whole history at every such step
  (`TestArrayRefs_ReplaceLoopFromARespelledInput`). **Keep `arrayLen` a scan:** every append fold counts its base,
  the whole history, at every step. Its field's value is in no row (`addedFields`, `appendFolds`, and
  `cohortListFolds` at a fan-in), so it is a list or inline and never anchored at the step. `fanInRow` resolves its
  base (`TestArrayRefs_FanOutSourceAddition` loses the history without it), and a branch that writes the field
  replaces the spawn's addition at the fan-in (`TestArrayRefs_BranchRewriteOfASpawnAddition`, a same-length rewrite
  the list's count check cannot see). `Step` shows the whole value written (`changesView` applies it onto the step's
  state). Pinned by `TestRecordAdditions`, `TestArrayRefs_ReplaceLoopStoresOnlyWhatEachStepAdds` and
  `fixtures/arrayrefsflow_test.go`'s replace loop.
- **`lineage_changes` holds the names of the fields a step's branch wrote before it, and nothing else** (see
  "Fan-in" above): no values, so a field written many times costs one entry, and Fork copies it unchanged.

### State refs — a large carried field is stored once (`internal/staterefs`)

A field above a size bar is not written into a successor's `state`: `dwarf_steps.state_refs` records the anchor
step that physically holds its bytes (`{"<field>": <anchor step_id>}`, or an item ref
`"<anchor> <array field>[<index>]"` into a forEach array's anchor, one index per level for a nested array). Why -
a carried field otherwise costs N·D copies across a fan-out - and what it saves are in `internal/staterefs/CLAUDE.md`.

**The mechanism, the size policy, and the invariants that cost bugs to find live in `internal/staterefs/CLAUDE.md`
— read it before changing any of them.** Three things stay the engine's, because each is engine state rather than
ref policy, and they are what `engine/staterefs.go` holds:

- **Which Linker.** One per shard, built with the shard's actors (`buildActors`) from the shard's own handle; the driver (the policy's
  one dialect-dependent term) is a property of that handle. Every Linker reads through the replica's one
  `stateCache`, keyed by shard because a `step_id` is only unique within one (`internal/staterefs/CLAUDE.md`,
  "One Linker per shard, one Cache per replica").
- **How an anchor is read.** `anchorLoader` turns a shard handle into the `staterefs.Loader` the Linker calls once
  per resolve. It **may be a transaction**, and at the populated fan-in (`fanInRow`) it is: anchors never cross a flow and a
  flow never crosses a shard, so resolution is always a same-connection read and those paths resolve
  inside the transactions they already run in. That is exactly why the Loader is a per-call argument rather than a
  connection bound at construction.
- **The byte metric.** `anchorLoader` counts the RAW payload columns it scanned and the wrapper attributes the
  total to a workflow. Count there, not from the values the Linker returns: those are the decoded per-field
  bytes, which drop every key, brace and separator and read zero for a column that failed to decode - all wrong
  for `dwarf_state_read_bytes`, whose job is tracking the database's byte-throughput ceiling.

**The shape: resolve once at dispatch, mint once at the successor write.** Everything in between works on
literals — `when` evaluation, `forEach` expansion, the task carrier, the transport to a remote task — so the ref
encoding never leaks into transition evaluation or task-facing code. Minting needs **no database read**, which is
what makes the write-side win free of round-trips. Three cases per key: a literal drops the ref (and may
re-anchor here, unless it is a fold's result - see the reducer section above), a delete drops field and ref,
absence carries the ref forward.

**Engine-side invariants** (the storage-side ones are in `internal/staterefs/CLAUDE.md`):

- **Flatten at every flow boundary** — `final_state` (which outlives its steps; `DeleteOnCompletion` may reap
  them), `Continue`, subgraph `in`/`out`, and Fork's leaf.
- **`Snapshot`/`Step` resolve** — the encoding is internal storage, never API-visible. `History` is exempt: it is
  metadata-only and selects no payload columns, so no ref reaches it — use `Step` for a step's data.
- **Anchors never cross a shard**, which is what lets the fan-in and final-state paths resolve inside their own
  transactions.
- **Refs are minted only from settled predecessors** — a future "re-run a completed step in place" feature would
  invalidate every ref into it.

**Fan-in resolves only what its fold reads** (`fanInRow`'s `need`, and each branch's `branchValueFrom`). A field
the fold takes from the spawn as a first contribution, one the spawn's addition extends, and a branch's value carried
by a ref in its last step's state must be materialized, or the fold would see an *absent* value and silently lose
it. A merely *carried* ref is passed through untouched, still pointing at its original anchor: materializing it at
every fan-in would re-anchor the payload and hand back the win in exactly the fan-out graphs the design exists for.
The fan-in mints against the **spawn** step; a field the fold wrote, and one the spawn extended, is a list of the rows
holding its elements or inline in the fan-in's own `state`.

**A carried ref's anchor is NOT necessarily the spawn**: an anchoring step can precede the fan-out source, so a
merely carried ref is absent from the fan-in's `merged` state, and `Mint`'s re-emit and `inlineExcessAnchors`' pin
(`internal/staterefs/CLAUDE.md`, invariants 4 and 5) are what keep the field. Pinned by
`fixtures/staterefscarryreview_test.go` (populated / empty / nested cohorts, plus `Continue`/`Fork`).

**`Fork` re-points ref targets** into the rows it copies (under **Fork**: a copied anchor, the flow's first step,
or the field resolved into its row), and this is *why refs live in their own column*: Fork copies step rows with a
DB-side `INSERT...SELECT`, so a payload whose refs all re-point never passes through the engine — rewriting a ref
buried inside the state JSON would have meant reading every large blob into Go, hauling precisely the payloads this
feature exists to stop hauling. The fork's first step in each flow and its chain steps get materialized state and
cleared refs.

**The forEach ordinal context is never ref'd** (`<as>Index`/`<as>Count`) — the engine synthesizes it per branch,
so its bytes are in no step row and a ref to it would dangle. The engine passes those names as the mint's
`inlineOnly` set, which is a distinct signal from a field appearing in `changes` (see `internal/staterefs/CLAUDE.md` — a nil
tombstone cannot substitute for it). **The element itself (`<as>`) is passed as the mint's `Item`** (its key, the
`forEach` field, its index): its bytes are one element of the source array, so when the array is stored by a
plain ref the element becomes an *item ref* into the same anchor rather than a second copy of the array's bytes
spread across the branches. Each branch step carries it forward, so no step of the branch copies the element.

Pinned by `internal/staterefs` (the tiers, both-column resolve, one-hop assert, the batched load, the
bytes-not-values cache), `engine/staterefs_test.go` and `engine/itemref_test.go` (the fan-out, fan-in and item-ref
storage assertions against a real database) and `fixtures/staterefsflow_test.go` (end-to-end: a carried document across fan-out/fan-in, `Continue`,
`Fork`, a rewrite and a tombstone).

### Payload format versions (`payload_ver`, `payloadver.go`)

`dwarf_flows.payload_ver` is the format of every payload column of every step row of the flow (`state`, `changes`,
`state_refs`, `lineage_changes`), and `payloadVer` is the newest format this build reads - and the one it creates
flows in. It is what tells **"newer than me"** (a newer replica will read it: wait) from **"corrupt"** (none will:
`Parse` and friends fail as they always did).

**The version is the FLOW's, fixed at creation, and every writer writes into a flow in the flow's format.** That
is the whole design, and it is what makes the read side one check. A step reads far beyond its own row - its
anchors through refs, its cohort at the fan-in, the flow's tails at completion - and every one of those rows
belongs to the same flow (anchors never cross a flow; a cohort is one flow). So "this replica reads the flow's
format" is decided once, at the claim, and holds for everything the dispatch reaches afterwards.

- **Stamped at creation, never raised.** `insertFlowTx` (`Create`, `Continue`, subgraph spawn) stamps `payloadVer`;
  each flow Fork copies keeps its origin's, since it copies the rows. **Do not let a newer replica raise an open flow's
  version when it writes**: an older replica that passed the claim check could then meet the newer rows mid-
  transition - at the fan-in, the anchor resolve, the tails - and none of those can wait. **Do not move the version
  onto the step either**: a step's version says nothing about its anchors or its siblings, so every read site needs
  its own check, and the fan-in's must run after a pure arrival's terminal bail or it rolls back a cohort bump the
  bail must commit.
- **Separate flows are separate formats.** A subgraph child, a `Continue` turn and a Fork's copy of a subgraph
  each carry their own. What crosses between flows - `in`, `final_state`, `subgraph_result`, `Continue`'s
  initial state - is plain JSON, readable in any format, so a v1 parent may run a v2 child. **So `Continue` does
  not check its source's version**: it reads only that `final_state` and the graph, and a check would make an older
  replica refuse a Continue it can serve (pinned by `TestPayloadVer_ContinueReadsANewerSource`).
- **Dispatch defers; the other readers refuse.** The claim reads the flow's `payload_ver` (the joined flow row
  on Postgres, the flow read on the other dialects - free on both), and a newer flow sends the step to
  `deferNewerPayload`: back to `pending` with a doubling backoff (1s to 1min), fenced on `lease_seq` and guarded
  to `running`, before anything decodes it. The reads of a flow's steps that are not one of its dispatches -
  `Snapshot` (interrupted), `Step`, `Fork` and the final-state tails (the wedge sweep, a `failStep` past the bound) -
  cannot wait and return a `permanentError` via `checkPayloadVer`. Fork checks twice: the fork step's
  flow at the leaf read in `forkSource`, before the leaf is decoded, and every copied flow in `forkPlan`, since a
  tree can mix formats. Permanent is load-bearing: `failFlowTx` takes it as `{}`, so a newer flow can still fail
  closed, and a terminated flow computes no final state, so one can still be stopped. The tails query joins the flow row for its version rather than paying a read.
- **Nothing routes a deferred step to a newer replica.** It keeps its `step_id`, so it stays in this replica's
  residue class, and stealing never fires because its owner keeps taking it. It moves only when the fleet does:
  the old replica leaves `dwarf_peers` and the classes re-divide. So the bound is sized to a rolling upgrade
  (`maxPayloadDeferrals` 65, at least an hour), not to a number of re-claims. Past it the step fails naming the
  format. A fixed schedule, not a setting: too long only delays a broken rollout's failures, too short fails a
  step a newer replica could have run, and every replica would have to agree on the value.
- **Deferrals are not attempts.** `attempt` reaches the task as `flow.Attempt()`; counting deferrals there would
  show a task attempts that never ran and trip its own give-up policy. Hence `dwarf_steps.payload_deferrals`,
  which Fork does not copy. It counts over the step's whole life, never reset: a step that runs between two
  rollouts (a `flow.Retry`, a resumed interrupt) has less of the hour left in the second. Nor is it the task's
  `redeliveries` (`flow.Redeliver`'s count), which the Retry rewind resets: an hour of rollout counted there would
  spend a host's whole horizon for an absent worker.
- **Do not filter on `payload_ver` in the claim predicate.** An unclaimable step never reaches the deferral, so
  the bound never fires and the step strands silently. Claim-then-defer costs one claim per backoff, during a
  rollout only.
- **Do not create flows in the fleet's oldest format instead** (peers advertising what they read in
  `dwarf_peers`, writers holding back to it). It would let a rollout run with no waiting at all, but every format
  change would then have to keep its predecessor's writer alive for as long as an un-upgraded peer might exist,
  fleet-wide; the per-flow rule keeps an old writer alive only for the flows created before the change.
- **Do not put the version inside a payload column** (`state_refs` included). Those are keyed by state field
  names, and any key a version could take is also a valid field name, so it would collide with a field of that
  name.

**Introducing payload format 2 (or any next version) - the checklist.** The mechanism above is built and tested
at version 1; the release that first needs it does all of this:

1. **Decide whether the change needs a version at all.** It does if a build at the current version would misread a
   row holding the new form - read it as something else, drop it, or fail on it. A change every existing reader
   already handles (a column it ignores, a form it already parses) does not.
2. **Bump `payloadVer`.** New flows are created at the new version from then on.
3. **Gate every writer of the new form on the FLOW's version**, not on `payloadVer`: a build at version N keeps
   writing version-M rows (M < N) into flows created at M, for as long as such flows exist - and an interrupted
   flow can rest for months. The writers and where each gets the flow's version:
   - **everything a dispatch writes** - the completion, retry and interrupt writes, successors, fan-in rows,
     `fireFanInDirect` - from the claim (`claimRow.flowPayloadVer`);
   - **Fork's leaf rewrite** (`mergedLeafState`, `leafLineage`, computed in `forkSource`) from the leaf read
     there;
   - **Fork's ref re-pointing** in `forkRefs`, which re-marshals every copied row's `state_refs` with this build's
     encoder, from `forkPlan`'s read of each flow - a respelled ref form would otherwise land in a copy stamped
     with the old version;
   - **a new flow** (`insertFlowTx`) is always written in `payloadVer`, so its first rows need no gate.

   Emit the old form below the new version. For an additive form this is one
   condition per mint site; a change to the meaning of an existing encoding needs both writers kept.
4. **Keep every reader able to read every version it may meet**: N reads 1..N. A reader never needs the version to
   decode an older row if the new form is additive; otherwise branch on the flow's version.
5. **Test at both versions**: a flow created at N-1 runs to completion on an N build, writing only N-1 forms (pin
   it by reading the rows back), and an N-1 build defers an N flow (`TestPayloadVer_NewerFlowIsDeferredUnrun`
   simulates that by raising the column).
6. **Say in the release notes** what a mixed fleet does: steps of flows created at N wait, up to an hour, for a
   replica of the new build, and a rollback below N stalls, then fails, those flows.

**Protection starts one release late.** A build predating the column ignores it, so the first version that can
defer anything is a release after the one that shipped the column.

Pinned by `engine/payloadver_test.go`: the deferral (task unrun, `attempt` untouched, backed off, then run once a
reader is in place), the bound (failing with an empty final state), `Snapshot`/`Step`/`Fork` refusing (a newer
subgraph in the tree included), `Terminate` still stopping the flow - its preemption comes before the format check
and reads no payload - Create stamping and Fork copying the version,
and the schedule's arithmetic. The deferral write's `lease_seq` fence and `running` guard are not pinned
separately; they are the same predicate as the retry rewind's.

### Execution-DAG edges (`predecessor_id`, `successor_id`, `branch_exit`, `fan_in_step_id`)

`lineage_id` is a cohort-counting device, not a DAG: every step of a per-element sub-pipeline inherits its spawn's
lineage, so it cannot reconstruct parent/child structure. The edges are *recorded*, not reconstructed, each on at
least one endpoint:

- **Linear** `X->Y`: the insert sets `Y.predecessor_id=X` and the transition sets `X.successor_id=Y`.
- **Fan-out** `X->{Yi}`: each branch head has `predecessor_id=X`. `X.successor_id` names the first branch only.
- **Fan-in** `{Yi}->Z`: `Z.predecessor_id` names the resolving arrival. The exits' edges are recorded once, on the
  spawn: each arrival sets `branch_exit=1` on its own row in the fenced write it already makes (`bumpCohortArrivals`,
  `arrivalBatchTx`), and the resolution sets the spawn's `fan_in_step_id=Z` in the transaction that inserts `Z`. An
  exit's forward edge is the `fan_in_step_id` of the spawn its `lineage_id` names: `0` until `Z` exists, and for good
  when the cohort fails. **Do not write `Z`'s id onto each exit when the cohort resolves**: that is a row write per
  branch inside the resolving transaction, which holds the flow row's and the spawn row's locks while `Z` waits to be
  dispatched, so a wide fan-in's join grows with its width.
  - The arrival flags itself, so the flag marks exactly the steps that transitioned into the fan-in: one that reached
    it by `Goto` or `onError` (unflagged, it stays a tail and `final_state` loses the fan-in's output;
    `fixtures/overridefaninflow_test.go`), and never a loop iteration through the exit task that continued the loop
    (`forEach->{Work -Goto-> Work -> J}`), which keeps its direct edge (`TestFanIn_GotoLoopBranchKeepsInteriorDAGEdges`).
  - A source arriving at its own fan-in is its own spawn and is not flagged: its `lineage_id` names the enclosing
    cohort. An empty fan-out, or a source routed straight to its fan-in (`fireFanInDirect`), writes a direct edge.
  - The resolution decides Cancel coverage over the flagged members (`fanInRow`).
- **flow.Retry** and **flow.Redeliver** re-pend the step in place, so its `predecessor_id` is kept. **Entry and
  subgraph-entry steps** have `predecessor_id=0`.

Every reader of a forward edge follows a flagged exit to its spawn: `History` from the spawn rows its tree scan already
loaded; `Step` (its own row and its caller's), in SQL (`effectiveSuccessorSQL`); and the
tail reads, the final state's and `Step`'s backward skip out of a subgraph (`tailStepSQL`). A new reader of
`successor_id` must too, or it reads every exit as a tail. The renderer ignores
`step_depth` and `lineage_id` and draws the deduped union of `PredecessorKey` and `SuccessorKey` edges; heads are
nodes with no incoming edge, tails with no outgoing.

**Fork** writes every spawn it copies with `fan_in_step_id=0`, since the fork's cohort has not converged, and every
copied exit keeps its flag, so the fan-in the fork's cohort inserts links them. A completed branch step whose
transition the source's close fenced is not flagged and not counted: Fork copies it still `advancing`, and its
replay arrives, or carries the branch on (under **Fork**). Pinned by
`TestFork_ReconnectsCompletedSiblingWithFencedArrival`.

**A failed fan-out's terminal state is rebuilt the way the convergence would have built it, not from the tails.**
When the merge base tail is a cohort member (`lineage_id != 0`), the cohort resolved with failures and never reached
its fan-in, and `computeFinalState` switches to `mergeCohortState` - `foldLostCohort`, the *same* fold `fanInRow`
runs: the **spawn** step's changes applied to its state as the base, then each branch's value, taken from its last
step, through the reducers in `fan_out_ordinal` order (under "Fan-in"). Merging the tails instead loses data: only the
*first* tail's `state` is consulted, so in `forEach -> Cell -> Enrich -> Join` branch 0's `Cell` output rides in via
the base and branches 1..N-1's is silently dropped (measured: 1 of 3 branches surviving, and *which* one is
arbitrary). Each branch's last step holds everything the branch wrote - its `lineage_changes` names the fields, its
state and changes hold the values. Reducer order matters (`append`/`union`/`concat` are not commutative), which is why
the branches are read in their position in the spawn loop rather than by completion order. Pinned by
`TestFailedFanOut_KeepsEveryBranchesIntermediateOutput`.

**Nested, the rebuild starts at the OUTERMOST cohort on the tail's lineage chain** (`outermostSpawn`), whose
spawn is on the trunk. Do not rebuild from the tail's own cohort: the first completed tail can sit deep inside
an inner cohort that failed, and that cohort alone is not the flow's state - its base and every other branch at
every level are outside it. A branch whose last step is a fan-out source with a lost cohort of its own hands on that
cohort's rebuild, recursively, and the rebuild's write set joins the branch's fields: the inner spawn's row has no
record of what its inner branches wrote. It costs, per such cohort, a read of its last steps and any anchor reads their
refs need - on this terminal path only. **Only the outermost rebuild resolves every ref** (the flow-boundary value);
an inner one resolves the fields its fold reads and the fields its outer branch takes from it. Measured: a 512 KiB
history shared by 16 failed inner cohorts allocated ~9.3 MB with every level resolving everything, ~0.6 MB flat. Pinned by `TestForEachStrip_FailedNestedFanOutMatchesConvergence` (three
levels, failed at the innermost and the middle level, with and without a write to an inner `as` name) and
`fixtures/nestedreducerflow_test.go`'s failed cases.

`computeFinalState` also reads the DAG, not `step_depth`. For a flow that is not a failed fan-out the terminal state is
the merge of the tails (`mergeTerminalSteps`): the completed steps with no forward edge, an exit counting as one only
while its spawn's `fan_in_step_id` is `0` (`tailStepSQL`); if none completed, the tails of any status, for a flow
`failStep` closed before any step completed; an empty map for a flow with no steps. **Do not pick the terminal step by
`MAX(step_depth)`**: with a `flow.Goto` self-loop inside a fan-out each iteration pushes `step_depth + 1`, so the
looping branch can outrun the fan-in and the terminal step in depth, and `MAX(step_depth)` selects the dangling loop
step (empty state).

### Time Budgets

Each step has a `time_budget_ms` that bounds the `ExecuteTask` call's context deadline. It defaults to the engine's
`SetTimeBudget` config (default 2m) but is **per-flow overridable** via `FlowOptions.TimeBudget`: the value is
resolved at `Create`, frozen onto the `dwarf_flows.time_budget_ms` column, and denormalized onto every step's
`time_budget_ms` (the entry step at `Create`, fan-out/fan-in steps from the flow-row value read in `processStep`).
The graph still carries no per-task timing - the budget is a per-*flow* default every step inherits. A host that
wants a tighter per-task bound enforces it inside its `ExecuteTask` (or the task itself), shortening the call context;
narrowing the deadline at dispatch is always allowed. The engine's budget is the outer ceiling.

It is immutable for the flow's life, like `priority`, and **inherited by subgraph children** (`createSubgraphFlow` reads the parent's `time_budget_ms` alongside priority/fairness) and by
`Continue` and `Fork`, unless their options set one. A later `SetTimeBudget` change does not
retro-edit existing flows; it only seeds flows created afterward. On a subgraph spawn the child's `LoadGraph` is
bounded by the caller flow's budget; the create-time `LoadGraph` runs on the caller's own request context instead.

**No engine-imposed SLA ceiling** on `FlowOptions.TimeBudget`, for the reason it owns no deadline an author relies on: a host
wanting an SLA cap rejects an over-limit budget before `Create`, and a caller setting a very large one owns the
consequences below. The only bound is storage: `maxTimeBudget`, 24 days, because the claim's `time_budget_ms + ?`
is computed as a 32-bit integer on Postgres. It is a round number below 2^31-1 ms rather than that limit less the
margin, so the margin can grow by up to about 0.85 days without moving a limit flows already carry;
`maxTimeBudgetFits` stops the build if the margin outgrows it.

**The budget runs from the claim, not from the host call**: the call's deadline is `leaseFrom` - the local time just
before the claim - plus the budget (`startTask`). The engine's reads before the call (the flow row, the graph, the
refs) and their waits for a turn count against it. That keeps the deadline no later than the rerun time a take-back
reads off the lease (`rerunAfterSQL`); started after `load`, a call outlives it by however long `load` took, up to a
medium deadline on a large ref resolve. A budget spent before the call calls no host: `execute` returns a 408
wrapping the deadline, and the step takes a timed-out task's path - its `onError`, else it fails. **Do not hand such a
step back instead** on the grounds that the task never ran: a budget shorter than `load` (1 ms, say) then loops on
claim, load and hand-back forever. A task with a very short budget can fail; that is expected (user, 2026-12-16). Pinned by
`TestDeadline_ABudgetSpentBeforeTheCallSkipsTheHost` (fails with the deadline taken at `startTask`, and with the check
before the call removed).

The worker lease is sized from the **step's own `time_budget_ms`** + `leaseMargin` (10 min), written self-referentially
in the claim CAS (`lease_expires = DATE_ADD_MILLIS(NOW_UTC(), time_budget_ms + ?)`, only the margin a bind param), so
the lease always outlasts the budget that bounds the `ExecuteTask` call - even for a flow that overrode its budget
above the engine default. Sizing from the row (not in-memory config) is what keeps lease and budget from diverging;
it needs no upfront SELECT because `time_budget_ms` is already on the step row at claim time, the same read-locality
reason `priority`/`fairness` are denormalized there. Consequence: a *crashed* worker is recovered no sooner than its
step's `budget + leaseMargin`, so a flow's budget directly bounds its worst-case crash-recovery latency - which is the
practical reason a host caps the budget. **Do not size the lease from engine config**: a config-sized lease lets a
mid-flight `SetTimeBudget` decrease expire the lease under a still-running step and re-dispatch it; each step's
lease follows its own frozen budget.

### Persisting a step's outcome: retry the WRITE, never the task (`persist.go`)

The task has **already run** when its outcome is persisted, so this write is the only record that it ran; an
unhandled database error here leaves the step `running` and looking healthy while lease recovery re-executes the
task every `budget + leaseMargin`, forever (`persist.go`'s header has the loop; reproduced with a `\u0000` in
state on Postgres).

The rule is: **retry the WRITE, never the task.** Re-dispatching is the one recovery that re-fires side effects,
and it must not be used for failures the task had nothing to do with. So **every post-execution write of a
step's outcome runs through `persist`** (`persistStepYielding`, or `persistYielding` + `settlePersist` where the
caller acts only on a landed write): the completion write, the Cancel-covered reroute's follow-up write, the
transition, `fireFanInDirect`, flow completion, the `flow.Retry` and `flow.Redeliver` rewinds, the subgraph spawn and `handleInterrupt`. `failStep` is the exception by design: it is
the classifier's own clean, payload-free write (below), so it must not route back through the classifier. A new
outcome write added outside `persist` reopens the loop above. A test fails the rewind
through it with `FaultRetryRewindErr` and the reroute write with `FaultRerouteWriteErr`, as `FaultPersistErr` does
the completion write.

- **In-place retry, holding the lease:** an exponential ladder (1s doubling to 32s, a minute in all), because the
  errors it exists for clear in seconds to tens of seconds (`persist.go`'s header). A longer one is slow to report a
  permanent failure.
- **Nothing renews the lease before a retry.** The ladder - about a minute of backoff - runs inside the step's
  lease, which the 10-minute margin sizes to hold it with `failOnPersistError` after it, and on the lease context, so
  nothing this worker writes lands after the lease ends: a backoff the lease ends hands the step back
  (`database.Deadlined`). A zero-row match on a retry is the write's own fence. **Do not renew per retry:** under the
  lease context a renewal moves `lease_expires` but not the context, so it only holds recovery off - and every
  renewal is a dead tuple on the database the ladder is waiting for.
- **What the ladder does not cover: a write that takes longer than its deadline every time** (measured: 300 MB rows
  rejected after ~25-70s, against the completion write's 30 s). It is cut off on every attempt and handed back (a
  deadline is never classified), its task runs again, and the next run repeats it. That is a payload far past any sensible size on a link too slow for it;
  it shows as `dwarf_steps_recovered` climbing and a `logLostLease` warning (a warning, because a write that landed
  with its acknowledgement lost, or a step a Terminate's drain took back, also loses the step and nothing runs
  again). Do not predict a
  retry's duration to stop the ladder early instead: it fails a step that a later retry would have landed, and it
  needs per-dispatch timing carried through `processStep`.
- **Drain aborts it.** A worker asleep in the backoff selects on `drainStop` (closed first in `stopTakingWork` -
  the lifetime ctx is deliberately not cancelled until *after* the workers drain, so there is nothing else to
  watch), releases its lease, and exits. That *does* re-execute the task on the peer that picks it up - it is the
  at-least-once contract, and it is what lease expiry would have done anyway, only sooner.

**The classifier: ask the database, do not read the error code.** When the retries are exhausted, `persist` first
**brackets one more attempt**: it probes the step (`probeLease`: a payload-free write, fenced on the step's
generation, that moves nothing; no backoff) and, if that lands, retries the real write at once. A read cannot stand
in for the probe: a server that answers reads may refuse writes. A probe that errors means the database is still
away, so nothing is classified
(`persistUnreachableError`; `settlePersist` leaves the step for lease recovery). **Do not classify straight off the
ladder:** its last write follows a backoff, so a failover that ends during it leaves `failStep` landing a moment later
and failing a healthy step - a successful later write proves only that the database is up *now*
(`TestPersist_RecoveryAfterTheLadderLandsTheWrite`). A bracketed write that fails on a lost connection
(`sequel.IsConnectionError`) went out on a connection the outage severed while the probe took a fresh one, so the
bracket runs again, up to `persistConfirmAttempts` (3) times (`TestPersist_LostConnectionInTheBracketRunsItAgain`), and
so does one its deadline cut off (`database.IsDeadline`) (`TestPersist_ADeadlineInTheBracketRunsItAgain`) - which, once
the bracket is spent, is handed back and never classified ("Worker context"). **Keep that bounded:** a payload can end
its own connection - MySQL closes it on a packet over `max_allowed_packet` - and an unbounded re-run would spin on it
forever, probing each pass (`TestPersist_ConnectionLostEveryTimeIsClassified`). Only a write that fails
between that probe and the **clean** terminal write (`failStep` - a status and an error message, none of the payload)
is classified, by `failOnPersistError`:

- it **lands** ⇒ the database is reachable, so the database is not the problem: the **payload** is. The failure is
  permanent, re-running the task would only reproduce it, and the step **fails** naming the driver's actual error.
  **The task ran exactly once.**
- it **also fails** ⇒ the database is unreachable, so nothing was recorded and nothing *can* be. Leave the step for
  lease recovery (`dwarf_steps_recovered` counts it). Re-execution here is unavoidable **and correct** - from the
  database's point of view the step never ran.
- **`failStep` fences on the state the failed write STARTS from** (`stepHeld`, passed by each persist site), not on
  `running` or `completed`. A write that committed but reported an error has moved the step out of it, so `failStep`
  matches nothing and lease recovery settles the landed outcome without re-running the task; the broad guard
  matches a landed completion and fails a flow whose outcome is stored. Flow completion writes nothing to the step
  row, so an ambiguous one still fails the step; the flow stays completed, and `failFlowTx`, whose flow UPDATE then
  matches nothing, returns no loss - no failure delivered to a parent, no second `dwarf_flows_closed`. Pinned by
  `TestPersist_LandedWriteReportingAnErrorIsNotFailed` (`FaultPersistLandedErr`) and `TestFailStep_HeldStates`.

The failed write sits milliseconds from a payload-free write on either side and differs from them only in what it
carries, which is what makes the classification sound. It needs **no per-driver error taxonomy** (the part that
would rot). Guessing the other way - terminalizing
on any unknown error - would kill open flows on every routine failover, and a closed flow is **immutable**
(recovery is a human running `Fork`).

**Lock contention is excluded, and that exclusion is load-bearing.** It is retried to exhaustion before it
reaches `persist` (`Transact`, or `retryContention` for a write outside a transaction - which every such persist
write must use; without it `TestPersist_CompletionWriteContentionIsAbsorbedWithoutReExecution` ran the task 4
times). Past exhaustion contention reaches the recovery **defer** (rewind + re-poll), never the classifier -
terminalizing a flow because the database was busy is exactly backwards, which is why `processStep` tests
`IsLockContentionError` *before* `failOnPersistError`. So the defer's `completed→pending` arm is reached only by
contention or an unwritable classifier, which is what `TestLeaseFence_RecoveryResetFenced` drives it with.

**A fuse that can itself be poisoned is not a fuse.** `failStep` is the only way out, and it reads other steps'
payloads via `computeFinalState`. If an unreadable value had already landed in a row, that merge would die the same
way, `failStep` would error, and the classifier would misread it as "the database is down" - restoring the very
loop this closes. So `computeFinalState` failing on this path falls back to `final_state='{}'`, and the error
message passes `sanitizeErrorMessage` before it goes into a text column: control bytes and invalid UTF-8 replaced
(Postgres rejects both in `text`, so a driver error quoting the offending value back could kill the
clean write), and cut to `maxErrorBytes` (MySQL's `TEXT` refuses a value over 65,535 bytes; measured on MySQL 8,
an uncut 100 KB task error left the step for lease recovery and the task re-running).

Two counters: `dwarf_steps_write_retried` (a blip absorbed - the database is flaky, the workflow is fine) and
`dwarf_steps_write_failed` (an **alarm**, like `dwarf_steps_unwedged`: the database was reachable and the outcome
still could not be stored, so the payload is at fault and a latent bug exists). Pinned by `engine/persist_test.go` -
a transient error absorbed with the task running **once**, a permanent one terminalized with the task running
**once**, and a drain during the backoff releasing the lease instead of sleeping it out. Without `persist`, both of
the first two tests **hang forever**.

### Lease fencing (`lease_seq`) — at-least-once, never state corruption

**Execution is at-least-once and may be concurrent; the fence guarantees only that the flow's persisted
state reflects exactly one execution.** Lease recovery re-dispatches a step whose `lease_expires` passed,
but nothing can distinguish a *crashed* worker from a merely *slow* one (failure detection over an async
boundary is unreliable), so the engine must let a second worker start in both cases — the task body can run
twice, and under lease loss the two runs can overlap. That is the standard durable-workflow contract:
**tasks must be idempotent.** Exactly-once *side effects* are impossible for the engine to provide (it does
not own the task's downstream), the same structural reason it disclaims backpressure and resource control.

What the engine *does* guarantee is that a late/slow worker (a "zombie") can never **corrupt or terminalize**
a flow the current owner is healthily re-executing. Two triggers open the zombie window, and only the first
is a task contract violation:

- The task ignores its `ExecuteTask` ctx deadline and runs past `budget + leaseMargin`.
- The **DB wall clock steps forward** past `lease_expires` (NTP correction, VM migration) while the worker's
  own **monotonic** ctx timer — unaffected by the DB clock — has not fired. No ctx discipline can close this.

The lease is `budget + leaseMargin` (10 min) while the ctx deadline is `budget`, so a *cooperative* task always
returns and writes inside the margin, before its lease can expire — the common case never enters the window.

**The fence.** `dwarf_steps.lease_seq` is the lease **generation**, `lease_seq = lease_seq + 1` in the claim
CAS (and returned via the same `RETURNING`/`OUTPUT`/serial read that loads the step). Every post-execution
write to the *dispatched step* carries `AND lease_seq=?` with the generation the claim returned - the
interrupted call's hand-back (`handStepBack`) included. A zombie
holds a stale generation (the current owner's claim bumped it), so its write matches **zero rows** and it
**bails with `nil`** — the same benign lost-race as losing the claim CAS itself (which also returns `nil`).
Returning an *error* instead would be actively wrong: it would spin `processStep`'s recovery defer (whose own
reset must also be fenced) and log an ERROR for a normal, expected lease-protocol outcome. The predicate is a
genuine `WHERE` filter (not a value-changing `SET`), so no `touch`-column trick is needed on steps - **but only
because every fenced step write changes at least one column on every row it matches.** MySQL's `RowsAffected`
counts CHANGED rows, not matched ones, so a fenced write that can leave its row unchanged - a `SET col=CASE WHEN
... THEN col ELSE ? END` whose fallback is the current value, or a flat bind of the status the row already has -
reports zero on MySQL and is read as a lost lease. The failure it produces: an escalation writing
`status=CASE WHEN status='running' THEN ? ELSE status END` onto an already-`completed` step matches the row,
changes nothing, reads "fenced", and returns without failing the flow - a permanent `running` orphan on MySQL
alone, invisible to the SQLite suite. Keep every fenced step write moving a value (in practice: the status), and
run anything touching these writes against a MySQL-family server (`fixtures/CLAUDE.md`).

**`lease_seq` is bumped where a lease is *granted* — the claim CAS — where a running step is taken from a worker whose
lease is live (`takeBack`: lease recovery's from a gone owner, the stops job's under a terminate mark), and where a
`completed` step still `advancing` is taken from its worker: the orphan repair's rewind and `terminateSubtree`.** The
repair's rewind (`recoverOrphanedFlows`, `completed`→`pending`) must bump it: the
worker it takes the step from is already past its completion gate, so without a new generation nothing would
stop a slow worker's transition committing beside the re-dispatch's. `terminateSubtree`'s bump (on the
tree's `completed` steps still `advancing`) is for the writes such a worker still makes: the Cancel-covered reroute,
the cohort bump, and after a failed transition failStep, the recovery reset and `releaseLease`. Each
matches only `lease_seq` and a status the row still has, so without the bump it rewrites a step of a closed tree -
`failed` or `cancelled` with an error, `pending` and then reaped as `terminated`, `onErr` added to its changes - or
counts a late arrival into its cohort. With it each abandons quietly, and the step stays `completed` and
`advancing`, as a dead worker leaves it. Pinned by `TestTerminate_FencesAFailedTransition`,
`TestTerminate_FencesAnErroredTransition`, `TestTerminate_FencesACancelRoute` and the two
`TestTerminateVs*CohortArrival_Deterministic`.
`recoverExpiredLeases`' expired-lease
reset (`running`→`pending`) leaves it untouched: the reset does not grant a lease, it only makes the step
claimable, and the next claim bumps the generation. Consequence: a step reset-but-not-yet-reclaimed still
carries the prior worker's generation, so that worker's write is *not* fenced — but this is the benign
"before a peer re-claims" case (the peer's claim CAS still arbitrates: it cannot claim until `pending`, and
once it does it bumps the generation and redoes the work correctly). The dangerous case — a peer already
re-claimed and is running concurrently — is exactly the one the bumped generation fences.

**One gate per path; downstream is protected by the gate, not separately fenced.** Each post-execution path
has exactly one fenced write to the dispatched step, and everything after it is safe:

- **complete / goto / fan-out / fan-in-direct / flow-complete** — gated by the completion UPDATE
  (`WHERE step_id=? AND status NOT IN ('terminated', 'cancelled') AND lease_seq=?`). Past it the step is `completed`,
  so no claim can take it (claim needs `pending`). The one thing that can is the orphan sweep's rewind, which
  bumps `lease_seq` - so the transition transaction carries ONE fenced write of its own, folded into a statement
  it already makes on the dispatched row: the successor-link/cohort-size write, the cohort bump
  (`bumpCohortArrivals`, a two-row statement), or `fireFanInDirect`'s successor-link/cohort-size write. Each also clears
  `advancing`; a zero-row match rolls the transaction back via `errLeaseFenced`, which `persist` turns into
  `errPersistFenced` and a quiet abandon. Each fenced clear also requires `advancing=1`, which fences one more case:
  persist re-running the transition after a COMMIT that landed but reported an error finds the flag cleared and
  abandons instead of advancing the flow twice. (On MySQL the cohort bump's fence is `RowsAffected`, honest there
  because every row it matches changes: arrivals rise, the flag goes 1 -> 0.) Pinned by
  `TestOrphanSweep_ReplaysSlowWorkersStep` and `..._OtherTransitions`, which fail with the fence removed.
  `completeFlow` carries the same fence: the completing step's `advancing` clear, on its lease generation and
  `advancing=1`, queued after the flow-row lock grab in the same batch, and a zero-row match on a flow still open
  abandons through `errLeaseFenced`. **A replay does not always re-derive the slow worker's decision**, so the
  flow-row guard alone is not enough: a Cancel that marks the rewound step makes the replay route the cancellation
  to `onError`, and an unfenced slow worker then completed the flow while the handler ran, freezing an outcome the
  handler was still producing. The fence costs no round trip on PostgreSQL (it rides the lock grab's batch) and
  one statement per flow completion elsewhere. Its verdict is read only for a flow open at the lock, so a retry
  after a commit that reported an error finds the flow closed and returns, rather than reading as fenced. Pinned by
  `TestCompleteFlow_StaleWorkerIsFenced`.
  That fence is `completeFlow`'s **only** write to the completing step (a subgraph child's completion also revives
  its caller's step): the gate already completed the step.
  **Do not add a trailing `UPDATE dwarf_steps SET status='completed'` there** - it re-writes the same value, costs
  a transaction on every flow completion, is a post-execution step write with neither a status guard nor a fence,
  and bumps the step's `updated_at` to *after* `completeFlow`'s transaction, inflating the recorded task duration
  (`History` and the `FlowRenderer` compute it as `updated_at - started_at`) by the cost of completing the flow.
- **fail** (`failStep`) — gated by the step-fail UPDATE, the transaction's first write, so a zero-row match
  wrote nothing: it commits the empty tx and returns `fenced=true`, and `failAndReturn` surfaces `nil` so the
  flow the peer is re-running is never failed. This closes the "late error → healthy-flow kill" case.
- **retry** and **subgraph park** — gated by their `status='running' AND lease_seq=?` UPDATE (both already
  bailed on zero rows); their in-tx follow-ups (`retireSubgraphChildren`, child spawn) are protected by
  the gate's row lock.
- **interrupt** (`handleInterrupt`) — the leaf fence needs care: the combined step UPDATE must run **first**
  and lock the whole surgraph chain in PK order (matching `resume`'s lock order, so an interrupt and a concurrent
  `Resume` on the same chain cannot deadlock by taking its rows in opposite orders), so
  the fence cannot be the leaf's first write. Instead the combined UPDATE runs unchanged, then an **in-tx read
  of the leaf's `lease_seq`** decides: on mismatch the whole transaction **rolls back** (undoing the ancestor
  re-park, which would otherwise flip callers out of `parkedSubgraph` and strand the parent revive) via the
  `errLeaseFenced` sentinel, which `persist` turns into a quiet abandon - the interrupt is neither counted in
  `dwarf_steps_executed` nor signalled. The check reads the leaf directly rather than a
  same-table subquery, which MySQL rejects on an `UPDATE` target. **It comes after the write of the flow rows, and is
  the transaction's first plain read:** at REPEATABLE READ, MySQL and MariaDB serve every later plain read from the
  snapshot it takes, and one taken before the flow row's lock would hide the name another branch committed meanwhile.
  **A chosen name that another step of the flow has** (`interruptNameTakenSQL`, read under that lock) rolls the interrupt
  back with a `permanentError`, so `settlePersist` fails the step without its `onError`: a reused name is a bug of the
  workflow, as competing control signals are. A generated name cannot be taken, so it is not looked up. An answer stored for the name is taken next, under the same
  lock ("An answer that comes first", under **Resume**). Do not make the
  lookup a locking read: it would lock another branch's step after the flow row, the reverse order. Pinned by
  `fixtures/interruptnameflow_test.go`.
- **recovery defer reset** — fenced with `AND lease_seq=?` so a zombie's `err`-path reset cannot rewind the
  peer's freshly-claimed step. When no generation was captured, the reset itself is skipped: ownership is
  unknown, and a claim may have been superseded while its response was delayed. Lease expiry supplies the
  recovery backstop. `TestLeaseFence_RecoveryRequiresKnownGeneration` covers unknown, stale, and current owners.

Writes to *other* rows (a shared cohort spawn step, the flow row, child flows) are not the zombie's ownership
to prove and are already arbitrated by the transition-tx flow-row lock-grab; the terminal-flow reap at claim
time (`status=flowStatus WHERE step_id=?`) converges to the frozen outcome idempotently and is left unfenced.

### A flow's deadline is the workflow author's; the engine's expiration is a backstop

The engine sets no deadline a flow's author can rely on as part of its behaviour. Picking a lifetime that fits both a
1-hour batch and a 30-day approval workflow is impossible. `SetFlowExpiration` is not one: it is an operator's backstop
against flows nobody will end (an abandoned interrupt, a poller looping forever), engine-wide, off by default, and it
terminates rather than failing through the graph, so no author code sees it coming, and deletes what it terminated
(see "The archive"). Workflows
needing a bound implement it in author space: a guard task reading `flow.CreatedAt()` that returns a 408 when too much time has
elapsed; a `flow.Retry` loop that exhausts after a chosen bound; an `OnError`/timeout transition; or an external
caller scheduling a `Terminate`. `Flow.CreatedAt()` and `Flow.UpdatedAt()` are populated on every dispatch, so the
elapsed-time guard is one call away inside any task.

### Transition Evaluation

Transitions are evaluated after a task completes successfully:

1. If the task called `flow.Goto(target)`, only the `goto` transition to that target is taken.
2. Otherwise, all non-goto, non-error transitions are evaluated: those without `when` always taken; those with `when`
   taken if the expression matches the merged state.
3. `forEach` transitions iterate a state array and spawn one task per element. Only an ordinary transition (empty
   `Kind`) carries `forEach`.
4. Multiple matches -> all taken in parallel (fan-out).
5. No matches -> the flow completes.

**Error transitions.** When a task returns an error, the failed task's `onError` transition fires and preempts any
other transition (an `error` transition carries no `when` or `forEach`, so it is unconditional). The error is
serialized as a `TracedError` into state field `onErr` **with its stack frames stripped** (`Stack=nil` on a
shallow copy, so the shared error object keeps its stack for logs) - `onErr` rides into `changes`->`final_state`
and is readable by a state-bearing flow reader (`Snapshot`'s `final_state`, `Step`'s `state`/`changes` - not
`History` or the lists, which carry no state), and internal stack traces are code-structure
disclosure; the handler still gets the message, status code, trace id and properties for routing. The handler task
becomes the next step, and the failed step is marked `completed` - **with the task's own changes DROPPED**. (The
`error` *column* already carries only `err.Error()` - the message, no frames.)

**An error voids the task's changes**, and this is the contract on **both** error paths: the `onError` route builds a
**fresh** `RawFlow` seeded with the input snapshot plus `onErr` (`dispatch.go`), so anything the task wrote with
`flow.Set` before returning its error never reaches the handler, the step's `changes` column, or `final_state`; and
`failStep` writes only `status`/`parked`/`error`, never the changes. The two paths agree, so the contract does not
depend on whether the author happened to declare a handler.

The rationale is the same one that governs everything else here: **execution is at-least-once**. If a worker loses
its lease mid-task, a peer re-runs the task from the same input snapshot and *recomputes* its changes - so "what the
failing attempt wrote before it died" is not a stable fact about the flow; it depends on which attempt you observed.
Preserving it would hand authors a record that looks dependable and is not, and compensation logic built on it would
pass its tests and be wrong under lease recovery. It matches Go's own convention (an error voids the other returns).
The deliberate channels for a task that has something to say to its handler: put it **in the error** (`onErr` carries
message, status code, trace id, and properties), or give an external side effect **its own task**, so its success is
durably recorded before anything downstream can fail. Pinned by `fixtures/errorchangesflow_test.go` (both error
paths, plus a success control proving the write is only lost *because* of the error). Fan-out siblings are **not**
cancelled - the errored branch
continues down its handler path and rejoins the cohort as a normal arrival (convergence is by cohort arrivals, not by
cancellation). If there is no `onError` transition, the step fails via `failStep`.

**Fan-out sibling constraint:** `Graph.Validate()` (via `validateLineage`) enforces that all branches of one
fan-out **converge on the same fan-in task**. The cohort shares a spawn step, and the cohort-resolution path in
`processStep` picks the fan-in target from whichever sibling completes *last*, so branches routing to different
fan-in tasks would make the convergence task depend on completion order (nondeterministic). The check walks a
local fan-out-to-fan-in mapping: `validateLineage` records each fan-out source's fan-in as branches pop the
lineage frame, and a second branch popping the same source to a *different* fan-in is the violation. (That map
is validation-only and discarded; the engine recomputes the same mapping for routing via `internal/faninmap`.)
(Divergent
non-fan-in *immediate* targets that still converge on one fan-in are fine - each sibling spawns its own next step;
only the shared fan-in target must be single-valued.)

**A fan-in arrival must have a cohort to arrive at, and this is enforced at BOTH layers.** `cohortSpawnID` is the
dispatched step's `lineage_id`, which is `0` for any step *outside* a cohort - so a trunk step routed into a fan-in
task bumps `cohort_arrivals` on `step_id=0` (zero rows, no error) and then SELECTs that step: `sql.ErrNoRows`, which
aborts the transition transaction. The `processStep` recovery defer then rewinds the just-`completed` step to
`pending`, it is replayed, and it fails identically - **an unbounded hot loop** that hammers the database and never
advances the flow (measured with a re-dispatch that re-ran the task: 2,735 failed transitions in 2 seconds).

- **`validateLineage` rejects the edges that produce it.** Its `switch` tests `g.fanInTasks[tr.To]` **before**
  the `tr.Kind != ""` arm - **the order is load-bearing**. The engine treats *any* transition into a
  fan-in task as a cohort arrival and does not care which kind of edge carried it, so testing the goto/error/switch
  arm first skips the frame-pop check for precisely the edge kinds that can reach a fan-in from
  outside a cohort. A goto into the fan-in from *inside* a cohort stays legal - that branch has a frame to pop.
- **`processStep` guards it at runtime** (`fanInArrivals > 0 && cohortSpawnID == 0` -> `failAndReturn`). Not
  redundant with the validator: a flow's graph is frozen at `Create` and replayed from the flow row on every
  dispatch, **never re-validated**, so a graph frozen by a build whose validator accepted this shape has only the
  guard between it and the hot loop.
  Failing the step is the honest outcome - the flow terminates with a clear error instead of looping forever.

Pinned by `TestGraph_ValidateFanInFromOutsideCohort` and `TestFanInNoCohort_FailsInsteadOfHotLooping`.

### State Across Subgraphs

**Subgraph is a function call.** The signature is `flow.Subgraph(url string, in any, out any) (yield bool, err
error)`. Only the explicit `in` passed in crosses into the child as its initial state; only the explicit `out`
target (the child's `final_state`) crosses back. The parent's state and accumulated changes do NOT auto-cross either
direction. `in` is any JSON-marshalable value (a struct or a `map[string]any`), normalized to a `State` via
`workflow.NewState` (nil → empty state); `out` is a pointer (a `*struct` or `*map[string]any`) the child's
`final_state` is unmarshaled into by JSON tag (`State.Parse`), or nil to ignore the result. A typed struct on either
side gives field-level type safety without manual `map[string]any` casts.

The engine has no single-task front door: a bare task is only ever a task in a graph, never an independently
invocable child. To run one unit of work in isolation, declare a one-task workflow and `Subgraph` it. ("Subflow" is
the umbrella term for any child flow and is the name of the typed host client, not an engine primitive.)

**Into the child:** `SubgraphRequested` passes `subgraphInput` (the `NewState`-normalized `in`) directly to
`createSubgraphFlow` as the child's initial state (nil normalized to `{}`). No merge with parent state. A caller
wanting the parent's full state passes `flow.Snapshot()` as `in` - explicit opt-in.

**Back to the parent:** the child's completion (`completeFlow`, through `reviveCaller`) writes the child's
`final_state` to the surgraph step's `subgraph_result` column, sets `subgraph_done=1` and the step `pending`, and
rings the caller's doorbell after the commit. On re-entry `flow.Subgraph` unmarshals that `final_state` into the
caller's `out` (yield=false), and the task reads the fields it wants. The child output is **not** merged into the
parent's `changes`.

**The revive commits in the transaction that completes the child; do not give it a transaction of its own after
the completion.** A crash between the two leaves the caller parked on a closed child, holding no lease, which only
the wedge sweep recovers - after `parkWedgeThreshold`, on a pass every `wedgeSweepEvery` recovery intervals, 5 to 10
minutes at the defaults - and counts in `dwarf_steps_unwedged` as a latent bug. A failed child's delivery to its
caller (`failFlowTx`) commits with the child's failure the same way. Both take the caller's step lock after the child's flow
row, and `terminateSubtree` (the orphan sweep's) takes every live step of the tree, the parked caller's included,
before the flow rows, so the two can deadlock. `Transact` retries whichever the database ends, and either outcome
settles: the completion ended, its retry finds the child terminated and is a no-op; the termination ended, the
completion commits and the termination's retry terminates the `pending` caller. A Terminate or a Cancel meets neither:
each mark writes the root's row alone (`TestTerminate_TakesNoStepLock`, `TestCancel_TakesNoStepLock`). The cost, only when the orphan sweep's termination
overlaps a child's completion, is a stall until the database detects the deadlock: up to `deadlock_timeout` on PostgreSQL (1 s by default), up to the lock monitor's
interval on SQL Server (5 s by default, shorter while deadlocks are frequent), and none on MySQL and MariaDB with
InnoDB's deadlock detection on, the default. Pinned by `TestReviveVsTerminate_Overlapping` (both wait orders held on
PostgreSQL, each requiring the database to see a deadlock), `TestDeadline_ACompletionCutOffAtItsCallerLeavesTheChildOpen`,
`TestCompleteFlow_TransientReviveErrorIsRetriedNotLost` and the process-kill test's `caller_revived` point.

**Failure back to the parent (a subgraph child fails exactly like a top-level flow, never eagerly).** When a
task inside a subgraph child errors with no `onError`, the child's failure is surfaced to the parent's
`flow.Subgraph` call as the `err` return (carried in `subgraph_error`, re-dispatching the parked caller step -
`deliverFlowFailureToParent`). The child still `signalStop`s its own failure
(a subgraph-child key is a legal read-only `Await`/`Snapshot` target), so a blocked `Await(childKey)` wakes on
the signal rather than waiting for the detector to read the row - **both** child-settle paths signal: `failStep`'s
subgraph-child branch (a failing last-arriver) and the transition path's cohort-fail branch in `processStep` (a
completing last-arriver resolving a cohort with failures), each exactly as the top-level path does. The load-bearing
rule is *when*: the child flow fails only **when it actually fails as a flow** - which, for a child with an
internal fan-out, means **after its cohort fully resolves**, running the *same* `cohort_failures` accounting a
top-level flow runs (`failStep` for a failing last-arriver, the `processStep` cohort-arrival path for a
completing last-arriver; both call `deliverFlowFailureToParent` when `failFlow` becomes true). It is **not** an
eager terminalization on the first branch error. **Do not fail the child eagerly** (a `failStep` short-circuit
straight into `deliverSubgraphError`, bypassing cohort accounting): it strands the child's *other* live branches
and any subgraph descendants they parked on, because every tree walk skips a closed flow (`Resume`
requires an interrupted root; `terminateSubtree`/`allSubgraphFlows` stop at terminal nodes; the parked-caller
wedge sweep sees a *terminal* caller step, not `running`+`parkedSubgraph`), so the stranded sub-tree has no path
out but `Delete`. Deferring the child's failure to cohort resolution means every branch has settled (completed or failed)
before the child terminalizes, so there is no live sibling to strand - and a sibling parked on a grandchild that
*interrupts* propagates up normally, so the whole tree parks `interrupted` and a `Resume` still reaches it
 (rather than the grandchild's approval being silently cancelled). `deliverSubgraphError` is used **only**
by the wedge sweep (a wedged caller whose child already went terminal); the live failStep path does not call it.
Defense in depth for any residual orphan is
`recoverOrphanedSubgraphChildren` (see "Background Recovery"). `fixtures`/`engine`
`TestSubgraphCohortFail_NoStrandOnBranchFailure` pins the child staying `running` after one branch failed while a
sibling is parked on an open grandchild, then converging to a clean closed tree with the branch error surfaced
to the root. `fixtures/subgrapherrorwaitflow_test.go` pins the `Await(childKey)` wake: with an `Await` parked on a
still-running child, the child's failure fires the targeted `CheckpointFlowStopped` for `(childKey, failed)` and
the `Await` returns that failure. The checkpoint proves `signalStop` was RAISED for the child's key - it fires after
`signalStop` consults `FaultDropSignalStop` and before `Board.Release`, so a test waiting on it knows that consult
has run (`TestFault_DropSignalStop`) - not that the release was delivered;
the `Await` returning cannot prove the signal either, because the detector finds the committed stop too, and no
time bound can tell the two apart. Delivery is pinned at unit level (`internal/latch`
`TestRelease_WakesWithoutASweep`), and the detector-only case by
`TestSubgraphChildStopSignal_DroppedThenBackstopped`. `fixtures/subgraphcohortfailwaitflow_test.go` pins the same
for the other settle path (a completing last-arriver resolving a failed cohort).

### Surgraph Step Identification

Each subgraph flow's row stores `surgraph_flow_id` *and* `surgraph_step_id` - the PK of the parked surgraph step
it belongs to. The revive (`reviveCaller`), the wedge sweep's deliveries and the interrupt/resume chain walks look the
surgraph step up by primary key, so they can never match a sibling at the same `(flow_id, step_depth)`. This matters for: (1) a fan-in race
where a non-subgraph sibling at the same depth is momentarily `running`; (2) parallel subgraphs at one depth, each
parked at `parked=1`. The PK lookup keeps each child flow bound to the step that launched it. **Do not link by the
caller's step depth**: matching on depth is ambiguous across parallel callers at one depth; `surgraph_step_id` is
the sole, precise link.

**A park records its owner, and every delivery to it is fenced on that owner** (`dwarf_steps.parked_child_flow_id`,
`parkOwnerGuard` in `subgraph.go`). `running` + `parkedSubgraph` identify a park, not which child owns it: a Retry
retires the child and parks the same `step_id` again on a new one, so a stalled worker's late revive, or a sweep
acting on what it read before the Retry, would settle the new park with the old child's outcome. The spawn's insert
batch writes the owner (`insertFlowTx`), a delivery that consumes the park and the Retry rewind clear it, and Fork
points a re-parked ancestor at its copied child. The wedge sweep fences on the owner its scan read, also when
that child's row is gone. **Do not derive the owner from the child flows in the delivery's predicate** (`MAX(flow_id)
WHERE surgraph_step_id=...`): PostgreSQL rechecks a row it waited to lock against the row's new version, but reads
every other table from the statement's older snapshot, so a delivery that waited out a Retry and re-park still sees
the old child as the latest. A new delivery path must pass the child it delivers. Pinned by
`TestSubgraphRevive_StaleChildDoesNotSettleNewPark` and, on PostgreSQL, `TestSubgraphRevive_StaleDeliveryWaitingOnTheRowLock`
(which fails with the subquery form).

### Denormalized root pointer (`root_flow_id`)

Every flow carries `root_flow_id`, the `flow_id` of the root of its subgraph tree, so a whole tree (a root plus
all its subgraph descendants, recursively) is reachable in **one query** - `WHERE root_flow_id=?` - instead of a
recursive `surgraph_flow_id` walk that issues one round-trip per tree level. It is written at creation, and
rewritten only when a Retry retires a child (below):

- A top-level flow (`Create`/`Run`/`Continue`) is its **own** root: `root_flow_id = its own flow_id` (written by the
  flow's INSERT on PostgreSQL and by a fix-up UPDATE in the same transaction elsewhere - see "Creating a flow").
  The own-id convention - rather than `0`-means-self - keeps the root's *own* row matching the membership scan with no `COALESCE`/`OR` predicate.
- A subgraph child **inherits** the parent's `root_flow_id` (`createSubgraphFlow` reads it alongside the inherited
  scheduling/budget and passes it into `createWithGraph`).
- A `Fork` is a fresh self-contained tree: the new root is its **own** root, and each copied subgraph flow below
  it takes the **new** root's id (`forkWriteFlow`, which writes the chain root first). The fork does **not** inherit
  the origin's `root_flow_id`.

**A Retry's earlier child leaves its tree** (`retireSubgraphChildren`, in the rewind's transaction). The child becomes a
root of its own - `surgraph_flow_id` and `surgraph_step_id` cleared, `root_flow_id` its own id, and `unpark_after_ms=1`,
Delete's stamp, due at once since the child's `updated_at` is its close - and every flow under it takes its id. The
janitor then deletes it as it deletes any stamped tree. The readers treat it as a deleted root from the commit on: the
lists, History and Summary leave it out at once and `Step` once the stamp is due, while `Snapshot`, `Await` and
`Fingerprint` serve its outcome by its key until it is gone, then answer 404. Neither the deletion nor the readers have
a partial-tree path, and archiving the caller's tree never meets it. The rewind writes no step: a child holding a
million steps costs one flow row, a nested child a flow row per descendant.
- **Move the whole subtree in the rewind's transaction.** Moved in part, the descendants left in the caller's tree are
  read and archived with it, their parent gone from it, and the child's stamp, due at once, lets fast deletion take
  the child before them.
- **Do not hang the child under a stamped dummy root instead**: the janitor and the readers find a tree's flows by
  `root_flow_id`, so the child's descendants would stay in the caller's tree.
- **The subtree is walked level by level by `surgraph_flow_id`** (`childFlowsSQL`, on the partial index), at most 64
  levels, not by the tree scan: the caller's tree is live and can be far wider than the child.
- **The child keeps its `depth`**, so the invariant checker's depth rule exempts a tree stamped for deletion.

Pinned by `TestRetire_ARetriedCallersChildLeavesItsTree` (a nested child, every reader by its key before and after the
deletion, the invariants, the janitor's deletion), `TestRetry_AWideChildIsRetiredWithoutEscalating` (none of a child's
8,192 steps written, its 8,192 descendants moved without SQL Server escalating) and
`fixtures/retrysubgraphretireflow_test.go`.

Single-shard by construction: subgraph flows have parent-shard affinity, so a whole tree lives on one shard and
`root_flow_id` never crosses shards. (If that affinity ever changed, tree scans would need cross-shard fan-out.)

**Membership, not structure.** `root_flow_id` answers *which flows are in this tree* (the set); it does **not**
encode *who is whose parent* (the structure). So it **augments**, never replaces, the `surgraph_flow_id`/
`surgraph_step_id` links: `root_flow_id` is the **membership index** that loads the tree's rows in one scan, and
the surgraph links - read from those *in-memory* rows by the down-walks, and by primary key by the up-walk - are
what supplies the parent/caller/child *structure* every walk follows.

**Where it is used.** The three *down*-walks fetch the whole tree in one `root_flow_id` scan
(`WHERE root_flow_id = (SELECT root_flow_id FROM dwarf_flows WHERE flow_id=?)`) and derive their result **in
memory** by following the loaded `surgraph_flow_id`/`surgraph_step_id` pointers - the same result a
level-by-level recursion gives, at a fixed number of round-trips regardless of nesting depth instead of one or two
per level. The subquery resolves the
tree first, so each walk works whether its starting flow is the root or a mid-tree node:

- `allDescendantSubgraphFlows` (`Fingerprint`) - BFS *down* from the given flow over the loaded rows (any
  status). Delete needs no walk: it marks the root, and the janitor deletes by `root_flow_id`.
- `allSubgraphFlows` (the descendant set of `terminateSubtree`) - BFS *down* through
  **non-terminal** nodes only, stopping at a terminal node. Started from a mid-tree flow, as the orphan sweep
  does, it means "descendants of *this* node", not "the whole tree."

**The *up*-walk, `surgraphChain` (Resume, Fork, interrupt propagation), does NOT ride the tree scan.** It
follows `surgraph_flow_id`/`surgraph_step_id` up to the root by primary key, one round trip per level: each
query reads a flow's caller link joined to its parent's token and own link, so a top-level or depth-1 flow costs
one round trip. Do not put it on the tree scan to save the round trips at depth: the chain is as long as the
nesting is deep, the tree as wide as its widest fan-out, and every leaf interrupt walks the chain - so a scan makes
interrupting a fan-out of W subgraph leaves read O(W^2) rows (`TestWideflow/subgraph_tree_past_the_ceiling`, at
W=2,200, is where it shows).

`Fork` walks up with `surgraphChainIn` and copies only that chain, so it needs no tree scan, and
`retireSubgraphChildren` starts from its caller step (`surgraph_step_id`).

`History` assembly rides the same principle with its own two inline `root_flow_id` queries rather than a named
walk (it needs a *caller-step*-keyed child map with each child's `workflow_url`/`workflow_name`, a shape the
`[]int` membership helpers don't supply): one query builds `surgraph_step_id -> latest child flow`
(`ORDER BY flow_id`, last wins = the child the caller used), a second loads every tree flow's steps
(`WHERE flow_id IN (SELECT ... root_flow_id ...)`), and the nested history is stitched **in memory**
(`assembleHistory` recurses caller-step -> child). **Do not look children up per step** (`WHERE
surgraph_step_id=?` for each caller) - that is an N+1 over every step in the tree; `History` is a
fixed two round-trips regardless of nesting depth. (`idx_dwarf_flows_surgraph_step` backs the remaining single-row
`surgraph_step_id=?` lookups
elsewhere - the Retry's retirement, the wedge sweep, and `Step`-navigation.)

**Consistency.** Denormalized and written only at creation and at a retirement, it is low-risk, but a creation path that
forgot to set it (or set it wrong on a fork descendant) would silently drop rows from tree scans - and, because the
down-walks ride the same scan, mis-route a Terminate. `TestRootFlowID_*` (engine package, white-box) pins the
three population paths: top-level self-root, subgraph inheritance, and Fork self-root + non-inheritance; `Continue`
starting a fresh root. `fixtures/deepsubgraphflow_test.go` pins the walks themselves at depth 5: a leaf interrupt
propagating up to the root, a Resume of the leaf waking every level above it with state threaded through each, and a root
Terminate tearing down the whole interrupted tree.

### Interrupt/Resume Propagation Across Subgraphs

**Interrupt propagation (up):** when a step inside a subgraph flow is interrupted, the engine uses `surgraphChain` to
walk to the root surgraph, collecting flow IDs and parked surgraph step IDs, then interrupts all flows and steps in
the chain with bulk `UPDATE ... WHERE flow_id IN (...)` / `WHERE step_id IN (...)`. This ensures the caller awaiting
the top-level flow sees `interrupted`.

**Resume propagation (up)** starts at the flow that asks and runs in one transaction: the mechanics are under
**Resume** in "Engine Operations". One fan-out sibling may interrupt while the others run to
completion: the first marks the flow `interrupted`, and it returns to `running` only when no interrupted step remains
at any level.

### Identity / baggage propagation

The opaque baggage set in `FlowOptions.Baggage` at `Create` (stored in the `baggage` column) is delivered on the
dispatch **context** to every `LoadGraph` and `ExecuteTask` call for the flow's lifetime, including dispatches
long after creation - the host reads it with `workflow.BaggageFrom(ctx)`. The engine never interprets it; a host
uses it to carry the original caller's identity (e.g. mint a fresh token inside its `ExecuteTask`). It is
**inherited** by subgraph flows (`createSubgraphFlow` copies the parent's `baggage`) and by `Continue` (the next
turn reads the prior flow's `baggage` column and carries it forward) and `Fork`, so a multi-turn conversation keeps
the caller's identity across turns. A `Continue` or `Fork` for another caller sets its own `FlowOptions.Baggage`.

**Delivery is context, authoring is `FlowOptions`.** Baggage is *set* explicitly and visibly (a typed
`FlowOptions` field) but *read* ambiently (off ctx), so the value the engine never
interprets is not a parameter on every callback and task handler. The engine injects it into the ctx it hands the
callbacks (in `processStep` for the per-step executor, and at the create-time `LoadGraph` call); the
`ContextWithBaggage`/`BaggageFrom` helpers live in the `workflow` package so task-defining code reads baggage
without importing `engine`; both are typed on `workflow.State` (delivery and read), while the *set* value
(`FlowOptions.Baggage`) stays an `any` the host fills with a struct or map. The create-time injection is
the `State` of the marshalled value (`baggageObject`), each field's raw JSON kept, so the loader
sees the same `State` every dispatch will; the dispatch and inherit paths read the `baggage` column the same way,
via `workflow.NewState`.

### Keys are capabilities, not authorization

A flow key (`{shard}-{hour}-{flowID}-{token}`) or step key (`{shard}-{hour}-{flowID}-{stepID}-{token}`) is an
**unguessable bearer capability**, not an authorization
decision - the host-facing contract is in `doc.go`; the key *format* and the token-entropy decision are in
`internal/keys/CLAUDE.md`; this section is the engine-side *enforcement* and posture. The engine
holds no authN/authZ, no rate limiting, and no notion of caller identity: its only vantage is the flow
reference and the task URL. Ownership and tenancy - the axes any real access-control check turns on - are
structurally invisible to it, the same reason it owns no backpressure (see "Backpressure is the task's or
host's job"). So the token cannot *be* the access control; it can only make the reference **unforgeable**,
and authorization must live in the host, which has the principal (typically via the baggage it set at
`Create`).

**What the token buys, precisely.** `flow_id` is a per-shard sequential integer - an enumeration oracle on
its own. The random `flow_token` turns "an integer anyone can type" into "a handle you must have been
given," so a host authz bug alone is not sufficient to walk the table (you would also need each flow's
token): two independent failures, not one. It also preserves the no-existence-oracle property (every
operation on an unknown-or-mismatched key returns a uniform not-found - verified) and enables opaque
capability-URL patterns (a "resume your approval" link). What it is **not** is access control: a leaked,
logged, or shared key is a full write capability for that one flow. The amplifier is therefore the lists - the only
operations that return keys wholesale (a separate concern) - not the token itself. (There is no `Search` operation;
free-text search is a field on `workflow.Query` that the lists consume.)

**Token entropy (64-bit) and the every-gate-is-`flow_id`+`flow_token`+`created_hour` invariant that makes it adequate** live in
`internal/keys/CLAUDE.md`.

**Related engine-side hardening (all verified, none a substitute for host authz):** uniform not-found on
key mismatch (no existence oracle); telemetry carries only the token-free correlation id and no operation accepts or resolves one -
only the lists, which already return keys, find its flow (see "Tracing"); subgraph-child keys are read-only for lifecycle mutations (see
"Subgraph keys are read-only"). The engine cannot go further - it never sees the principal.

### Await

`Await` blocks until a flow stops (no longer `pending`/`running`); it returns on `completed`/`failed`/
`terminated`/`cancelled`/`interrupted`. Its shape is **read, then park and read until a read sees a stop**:
snapshot and return if the flow has already stopped; otherwise park on its shard's **latch board**
(`internal/latch`, one of the shard's actors, found by `latchBoard`) until it settles, then snapshot to build the outcome. **The park repeats only when that
read finds the flow running again** - an interrupted flow Resumed between its release and the read - and the
caller's ctx is still live. Each iteration follows a release, never a timer, so it is not a poll (a sweep that
read the row before a Resume can release the re-parked caller once more for the same stop - bounded); returning
the running flow instead hands the caller a false 408 (pinned by `TestAwait_StaleStopReparks`). **Both reads map
an error caused by the caller's own deadline to the not-stopped outcome**, never return it raw: each takes a turn,
so a read can straddle the deadline on a saturated shard, and a raw error breaks `Poll`'s re-pollable answer and
`Await`'s 408 (pinned by `TestAwait_ReadAfterReleasePastTheDeadline`).

**Each read earns its place, and the post-release read is not a re-check.**

- **The first** is what lets an already-settled flow answer AT ONCE. Parking instead would be *correct* - the
  detector reports the current state of every parked key, so a stop that landed before the caller arrived is
  found anyway - but it would be found on the sweep's cadence, turning every `Await` on a finished flow into a
  wait of up to one full `latchSweepInterval`. Measured: removing this read **doubled** the `engine` package's
  test time (≈8-11s → ≈17-20s), while `Run` was unaffected (a `Run` caller parks long before its flow stops).
  Keep it.
- **The post-release read** runs only after a release, and a release is a promise that the row **reached a
  stop** (or stopped resolving). `signalStop` **enforces** it by dropping any non-stopped status rather than
  delivering it. Do not wake a caller for a status a flow is merely passing through: every such wake would cost
  the caller a read and a re-park for nothing. (Nothing needs such a wake anyway - nobody is parked on an
  `interrupted` flow, since that is a stop, and nobody can be parked on a key `Fork` has not returned yet.)

**Registering AFTER the first read is safe only because the board is polled** (`internal/latch/CLAUDE.md`): a stop
committing between the read and the park is reported by the next sweep. Do not "restore" an arm-then-read ordering.

**Two things can end a park, and they are not interchangeable:**

- **`signalStop` → `Board.Release`** - instant, in-memory, for a stop THIS replica just committed; it reaches only
  this replica's board for the flow's shard, and a non-terminal (`running`) transition takes the same local path.
- **The detector** (`latchLoop` → `Board.Sweep` → `resolveStoppedFlows`, `latchSweepInterval` **50ms**, one
  loop per shard) - one indexed `IN` lookup on a shard holding a parked key, and *nothing at all* when nobody is
  awaiting there. This is the
  only path that can see a stop made by a **peer**, so it is the primary wake for the cross-replica case, not a
  backstop. Its `IN` lookup scales with concurrent **awaiters**, which is what lets the cadence stay tight
  without watching how fast the engine is running - but the recent-stop pre-scan beside it scales with the
  **stop rate** instead, so the pass is not throughput-independent. See the pre-scan bullet below for
  the axis swap and where it inverts.

**A parked caller runs no query of its own, and that is a property to protect.** `await` parks for the whole
remaining budget in ONE `Latch` call; the detector's per-shard lookup is the only read on its behalf. Do not
re-introduce a per-caller re-read on a timer "as a backstop": it would make the engine's query rate grow with
the number of blocked callers, and it can only find what the sweep - reading the same rows on a far tighter
cadence - has already found. The thing such a timer would guard is a bug in `internal/latch`'s in-memory
bookkeeping, which is unit-tested directly and cheaper to keep correct than to poll around.

**A ctx with no deadline gets `awaitDefaultBudget` (15m), and nothing narrower.** The engine has to bound an
unbounded wait somehow - a flow that never stops otherwise blocks its caller for the life of the process - but
the budget applies *only* where the caller expressed nothing; an explicit deadline is honored as given, however
long. It is set high on purpose: a parked caller is free (previous paragraph), so a shorter budget would buy
nothing and would cut short waits callers legitimately asked for. Note the consequence at the `Await` and `Run`
boundaries: when the budget (rather than the caller's ctx) expires, **`ctx.Err()` is nil**, so both wrap
`cmp.Or(ctx.Err(), context.DeadlineExceeded)` rather than tracing `ctx.Err()` - tracing a nil returns a nil error
beside a nil outcome. Either way the 408 satisfies `errors.Is(err, context.DeadlineExceeded)`. Pinned by
`TestAwait_DefaultBudgetIsADeadlineError`.

**Shutdown ends a parked caller by cancelling its call** (`closeIngress`, before the drain; see "Every public
operation is admitted"): the park returns on its ctx and the call returns 503, for `Poll` as well. A flow that stops
as Shutdown lands can lose its outcome to that 503 - the park picks between a delivered status and the cancelled ctx,
and the read after a release runs on the cancelled ctx - and the caller's retry reads it. `drainRuntime` later closes
the boards, which nothing is parked on by then: a closed board turns away a park with `latch.ErrClosed`, which `await`
also returns as a 503. It stops the detector *before* closing the board (a `Sweep` in flight is not interrupted by
`Close`) and closes it before `e.db.Close()`, so no wake path touches a closing database. Pinned by
`fixtures/awaitshutdownflow_test.go` and `TestIngress_ShutdownEndsTheWaits`.

**One board and one detector per shard, never one board swept across the shards.** A cross-shard pass is a
barrier: it releases nothing until its slowest shard answers, so a shard waiting on a saturated turnstile or a
stalled connection holds every other shard's awaiters - and every later pass - for as long as it waits, which a
background read with no deadline makes unbounded. Releasing each shard's keys as it answers inside one pass is
not enough either: keys parked after that pass still wait for the next one, which the stalled shard holds. Each
detector takes its own shard's turn, so a stalled shard holds only its own awaiters. Pinned by
`TestLatch_StalledShardHoldsOnlyItsOwnAwaiters` (shard 2's turnstile closed, shard 1's Await woken only by the
detector).

**`resolveStoppedFlows` is a shard board's status resolver, and five of its shapes are load-bearing** (`latch.go`):

- **One lookup per pass, not per key.** The board holds only its shard's keys, so the shard is asked once
  (chunked); the queries a pass costs do not grow with the awaiters. A key naming another shard, or none, settles as
  `flowUnresolved` - `latchBoard` never parks one there.
- **A recent-stop PRE-SCAN settles keys without naming them, and it is an optimization ONLY.** It reads the
  flows that stopped within **`2 x latchSweepInterval`** (100ms); every key it matches - by token, the same
  rule as the lookup - is settled and DROPPED from the `IN` list. It never resolves a key as absent (a token
  mismatch goes to the lookup, which owns that verdict), so no width of the window can cost a wake, and a
  scan error is recorded but not fatal. Pinned by
  `TestLatchResolve_RecentStopScanIsOnlyAnOptimization`, which resolves a fresh stop and one backdated past
  the window in the same pass - **with both `updated_at`s stated outright**, because a 100ms window is
  shorter than the test's own setup and a "fresh" row left to real time drifts out of the scan, leaving the
  test passing on the lookup alone and covering nothing.

  **TWO SWEEPS IS THE REQUIREMENT, and widening it is pure cost.** A key stays on the board until some pass
  settles it, so the window only has to span the gap between consecutive scans of one shard - one interval of
  coverage, one of slack for a pass that ran late. Rows scanned grow linearly with it, so a wider window
  (1s, say) buys nothing the next pass would not have caught. No clock term needs padding
  against: `updated_at` is written with `NOW_UTC()` and compared against `NOW_UTC()` on the same shard, so
  the two cancel exactly - the same argument that removes clock skew from the refiller's `ageMs`.

  **It buys on the OPPOSITE axis from the lookup it shrinks.** Its rows are `stop rate x window`; the lookup's
  binds are the awaiter count. So it wins where awaiters are many and flows are long (a `Run`-heavy host) and
  **loses** on a high-throughput engine with few awaiters, where it scans 20x a second per shard to settle
  almost nothing. Only the no-parked-key early-out bounds that. If it is ever measured biting, gate the
  pre-scan on the shard's key count or shorten the window toward the sweep interval - do not widen it.
- **The token is compared against the row.** A flow key is a capability, so resolving on `flow_id` alone would
  answer a caller holding a forged or stale token. Pinned by `TestLatchResolve_ReportsStoppedFlowsOnly`.
- **A key that names NO row settles too**, as `flowUnresolved` - the woken caller's own read turns that into
  the not-found. A row that does not exist can never change status, so without this a parked caller would wait
  out its entire budget for an answer that was already decided. Absence may only be inferred from a chunk whose
  query **fully succeeded**: on a failed chunk every row is missing, and calling those keys unresolved would
  404 existing flows on a transient blip.
- **A chunk error is not a failed pass.** Whatever the other chunks and the pre-scan resolved is returned
  *alongside* the error, and the unresolved keys are simply asked about again next tick.

Two smaller rules at the same site: the `IN` list is **chunked at 500** and bound through `database.IDList`, so
however many awaiters a replica holds the lookup takes one of four texts - it runs several times a second for as
long as anyone awaits (`internal/migrations/CLAUDE.md`). The status
filter is applied **in Go**, not in the `WHERE` clause - the rows are already in hand, and binding a status is
the filtered-index landmine.

**Nothing marks a flow as awaited, and nothing may start.** `Await` is a pure reader: it writes no row, sets
no flag, and is invisible to every stop site - so `Await`/`Poll`/`Run` put no write on their synchronous
request path at all. A flag telling the stop sites whether anyone is waiting only makes sense as a gate on
sending something, and nothing is sent; adding one back would buy a stop site the right to skip a wake that
is already local and free, at the price of a write per await.

### Write-ordering & lock contention

- **Write-first transactions** - `processStep`'s transition transaction takes the flow row's lock
  (`lockFlowRows`) as its first operation (a pure cohort arrival defers that grab, and its cohort bump is the
  first write instead - see "Transactions"). On MySQL/Postgres this serializes concurrent workers. On SQLite with
  `cache=shared`, starting with a write avoids the deadlock where two read-first deferred transactions both hold
  SHARED locks and neither can upgrade. **Every lock-only grab of a flow row goes through `lockFlowRows`** (or
  `lockedFlowRows` in a batch), which returns the rows it locked, so a guarded grab
  (`WHERE ... status NOT IN (terminal)`) bails on zero. It is a locking read on PostgreSQL and MySQL (`FOR NO KEY
  UPDATE` - the lock a non-key UPDATE takes, so it conflicts with exactly what the UPDATE did - and `FOR UPDATE`),
  and a `touch=1-touch` flip on SQLite (which needs a write to take its lock) and SQL Server (whose `UPDLOCK` read
  is unverified under `READ_COMMITTED_SNAPSHOT`). Why never an UPDATE on PostgreSQL, never `updated_at`, and never
  a self-assign is in `internal/migrations/CLAUDE.md` (the `updated_at` and `touch` rows). The rule that radiates:
  **a `dwarf_flows` UPDATE whose matched count is read must change a value on every row it matches** (MySQL counts
  changed rows); the status-transition writes flip `touch` alongside `updated_at=NOW_UTC()`. It is `dwarf_flows`'
  alone: a step row's `updated_at` moves only with its own `pending→running→terminal` transitions, which are
  genuine. **Every flow-terminating transaction must be write-first for the same
  reason**, and the failure mode is worse than a transient error: the terminal step is marked `completed` by
  `processStep` *before* the disposition runs, so if the disposition's `Transact` exhausts its retries and errors,
  lease recovery (which only resets `running` rows) can't re-dispatch the now-`completed` step - the flow strands
  `running` with every step terminal until the orphan sweep rewinds the step, minutes later. The fan-in transaction
  and `completeFlow` take the flow row first; `failStep` is steps-first, but its transaction still opens with a write
  (its step UPDATE). A high-volume soak (`fixtures/soakflow_test.go`) and `fixtures/completionraceflow_test.go`
  reproduce the wedge without write-first. This write-first rule governs the flow-*advancing*/*terminating* transactions only; the
  lifecycle mutations (`Resume`/`terminateSubtree`/`failStep`) run the **opposite** (steps-first) order on purpose
  (Terminate's mark writes the root's row alone, so it takes no side), so
  the two disciplines cross on row-locking engines - see "Transactions" for why that crossing is tolerated (retry-
  recovered) rather than reconciled, and do not "fix" one side into matching the other.
- **Busy timeout** - `sequel` applies `_pragma=busy_timeout(2000)` to SQLite DSNs without one, so concurrent workers
  hitting a write lock wait up to 2s instead of failing immediately with `SQLITE_BUSY`. Essential during fan-out.
- **Lock contention recovery** - `processStep` defers a check: on a lock-contention error
  (`sequel.IsLockContentionError`), it resets the step it had leased (`running` -> `pending`, `lease_expires=NOW`),
  so the step is claimable again; and when the step was already marked `completed` but the follow-up transaction
  (successors, cohort arrival, flow completion) failed to commit, it rewinds `completed` -> `pending` the same way,
  so re-dispatch replays the advance. The reset is load-bearing on its own: `recoverExpiredLeases` only recovers
  running steps whose lease has *already* expired, and a freshly leased step holds a minutes-long lease, so without
  the rewind the step (and its fan-in) would stall until the lease lapsed. It needs no paired re-poll - the
  step goes back to `pending` and the next cycle selects it. Guarded on the from-status, fenced on `lease_seq`
  once one was captured (so a zombie cannot rewind a peer's re-claim), and skips a parked step (`parked=0` in the
  predicate - a rewound park would be pending AND parked, which nothing selects or recovers).

### Database Choice and Configuration

Choosing a SQL dialect (Postgres/MySQL/SQL Server/SQLite tradeoffs under concurrent write load), the shard-count
guidance table, the shard-per-server production topology, and the per-server connection-budget reasoning all live in
`internal/database/CLAUDE.md`. The engine-side concern is the connection **pool sizing** — the *formula*, which is
engine policy — below.

**THE CEILING EQUATION, AND WHY THE POOL IS ONLY HALF OF IT.** A saturated shard serves
`M / (k·RTT + s)` steps/s: `M` connections divided by how long one step OCCUPIES one. `k` is the round
trips a step makes (a code-path property, counted per driver: a linear step is 5 on PostgreSQL, whose claim
returns the flow row and whose transition is one pipelined batch, 8 on SQLite, 9 on SQL Server, and 10 on MySQL, whose claim is two statements -
`completionRoundTrips` plus the claim and the flow read), `s` is the per-step time that is not a round trip
(server execution, WAL, queueing at the pool). Three consequences that govern engine changes:

- **Workers are NOT a term.** A worker inside `ExecuteTask` holds no connection, so adding workers cannot
  move this - it moves the queue. It is why a "grow the crew" fix for a throughput problem is always
  wrong.
- **`k` is the ONLY term the engine controls, and it MULTIPLIES RTT.** At 10 round trips, 0.1 ms of RTT
  costs ~1 ms of occupancy on EVERY step. That is what makes the round-trip collapsing work
  throughput-critical rather than cosmetic - the single-round-trip claim+read via `RETURNING`/`OUTPUT`,
  the `priority`/`fairness_key`/`time_budget_ms` denormalization that keeps selection off `dwarf_flows`,
  `enqueueStepDue` skipping the PK lookup, dropping `completeFlowSequential`'s redundant step UPDATE.
  **Adding a round trip to the hot path costs `RTT × throughput`, permanently. Price any new one this
  way.**
- **RTT is an operator fact the engine cannot see or influence**, and it is not small: two same-zone
  Cloud SQL instances measured **0.32 ms and 0.82 ms**, a **29% throughput difference** on identical
  hardware and build. Never treat an absolute throughput number as portable across rigs without it.

`k` does not vary with WORKLOAD SHAPE - a fan-out costs more per FLOW, not per STEP, since most of its steps are
branches that insert no successor. The fits, their portability and the normalization formula are in
`bench/CLAUDE.md`; the operator-facing version is in [Cloud Benchmarks](https://docs.dwarf.run/performance/benchmark-cloud/) and [Deployment](https://docs.dwarf.run/operating/deployment/).

### Connection pool sizing - a constant budget, ramped by distance, clamped by the server (`poolsize.go`)

Each shard has a fleet-wide BUDGET that its dispatching replicas divide (`shardBudget`, sized once per run at
Startup into `shardSizing`):

- **`ShardSpec.MaxConnections`, when set, is the budget exactly** - the operator's one lever, used as given
  with no ramp and no clamp. Declared fleet-wide, like the shard set.
- **Otherwise 250, ramping linearly to 500 between 0.25 and 1 ms of probed RTT, clamped to half the server's
  `max_connections`, floored at 2. SQLite takes a fixed `sqliteBudget` (8)** - one writer at a time, so more
  connections only queue on its write lock, and it reports no limit to clamp against. An unprobed shard takes
  the near budget (a failed probe must not inflate a pool). `idle = open`; `ConnMaxIdleTime` sheds a pool load
  has left (an idle cap below the ceiling churns connections).

  **Do not size the pool per vCPU, and do not make the budget a fraction of `max_connections`** - the
  measurements behind both, and behind the far end of the ramp, are on the constants in `poolsize.go`. Do not
  cap the pool on a measured collapse past a knee without checking the claim's plan: a claim served by a
  partial index on pending rows (what `claimEligible`'s `CASE` prevents) produces stalls of exactly that shape.
  **Distance is why the ramp exists:** the load a database sees is the duty cycle `M · s/(k·RTT+s)`, not `M`,
  so a distant shard needs more connections for the same work. Past ~1.5-2 ms no pool fully compensates, so
  the ramp holds 500 beyond 1 ms and the answer at distance is co-location or more shards.

  ⚠️ **THE STARTUP RTT PROBE IS TAKEN IDLE AND IS ~HALF THE LOADED VALUE, AND ITS VARIANCE MOVES THE
  BUDGET.** On one 8-vCPU rig: idle probe **0.157-0.182 ms**, RTT under load **p50 0.34-0.38 ms**. Idle probes on
  one same-zone rig drifted 0.13-0.21 ms across an evening, and same-zone placements span 0.05-0.96 ms, so a
  shard near the ramp's start can land either side of it. The probe is taken ONCE and held, so a replica
  that starts during a latency blip keeps that budget for its life. Do not "fix" it by probing under
  load - that would move every near shard up the ramp for no measured gain. **Pin the pool in any sweep whose
  axis is not RTT.**

  How to measure a pool without fooling yourself - count backends rather than connections, treat collapse as a
  transient the window catches, command above saturation and read the mean, establish the noise floor, and
  never fit `k` from a ladder that moves the pool with the RTT - is in `bench/CLAUDE.md`.

- **The fleet is known BEFORE any worker dispatches, so pools are sized right the first time - there is no
  async grace window.** Reading the registry needs open connections, so `Startup` opens the shards at a small
  **bootstrap** pool (`startupBootstrapConns`, 4 - enough to register the row, probe the RTT and read the fleet,
  which is all any pre-dispatch work needs), joins the fleet ("Startup announces before it consumes", under
  §"Peer discovery"), and only then resizes each pool to its derived share and computes `workersDispatch` - all
  before `initRuntime` spawns a worker.

  **The bootstrap pool is deliberately tiny** because a cold-starting fleet's only connections during that window
  are these (roughly one per shard: everything in the window runs sequentially on one goroutine per shard), so
  even N replicas starting together stay far under any server's `max_connections`.

  **`lastAppliedSlots` starts EMPTY (`"nothing derived yet"` per shard), and Startup records each shard's role**
  after sizing its pool directly, so the first reconcile `recomputePools` dedupes against the values the pools
  actually hold.

- **The derived budget is per DATABASE, so the shard's DISPATCHERS split it**: each of the `X` replicas
  that dispatch a shard takes `max(2, round(budget/(X+D)))`, where `D` counts the replicas draining a share
  from outside the cut (see "Dispatchers"), and every other replica holds the reader pool (1 idle, 2 open).
  The knee belongs to the shard's server, not to one replica. Which replicas dispatch is
  never declared: the engine reads it from the shared `dwarf_peers` registry (see "Dispatchers"), and every
  role change pushes recomputed pools to the open shards immediately.
- **Nothing detects a wrong `MaxConnections`** - a declared lever is trusted exactly like the shard set.
  The asymmetry is what makes the derived default safe to leave alone: under-connecting costs throughput but
  stays healthy (excess load queues client-side), while the half clamp keeps the default off the server's
  limit.
- Heterogeneous fleets get heterogeneous pools: sizing is per shard (`database.ShardConfig`), resolved at
  `Startup` from each spec.

**Do not add adaptive/AIMD budgeting.** Discovering each shard's knee online (TCP-style probe-up/back-off)
would chase a curve that has no knee - throughput rises slowly past the budget (group commit) - and a control
loop keyed on what the engine can see is keyed on the wrong axis (see "Backpressure is the task's or host's
job"). The remaining exposure is honest and documented: a *wrong*
`MaxConnections`, or a deployment that isolates each replica's databases from the others (each then reads a
registry containing only itself, sees a fleet of one, and over-connects). Both are declared-fact failures,
the same contract the shard set already carries. Do not add a controller without a much stronger reason
than tidiness.

The idle-drain / lifetime-recycle connection timers (`ConnMaxIdleTime` / `ConnMaxLifetime`, server-drivers only)
are a database-layer mechanism — see `internal/database/CLAUDE.md`.

**Live re-sizing.** `recomputePools` re-derives every pool-derived quantity - each shard's pool
(`ShardSet.SetShardPool`), the candidate cache, the worker ceiling, the turnstiles and the refill cadences - on every
reconcile tick that finds a shard's dispatcher slots moved (the rules are under "Configuration" and "Dispatchers"). A
new pool-derived quantity must be wired into it, not merely computed once at `Startup`.

### Peer discovery (`peers.go` + `internal/peers`)

Everything the engine knows about its fleet comes from the shared **`dwarf_peers`** registry, NOT from the host transport, and it comes **per shard**: one
`peers.Sonar` per open shard owns this replica's row in that shard's registry, reads the whole registry on
its own cadence, and publishes what the reading implies. The mechanism - the two timestamps, the two windows
and their opposite postures, the blindness rules, the id-list prune - lives in `internal/peers/CLAUDE.md`.
What belongs here is the engine's side of it.

**Two decisions, from one reading, with opposite risk profiles.** `replicasOn(shard)` and the Sonar's rank
choose which replicas **dispatch** the shard and so how its connection budget divides (see "Dispatchers"
below). `partitionOn(shard)` divides that shard's **work** - the residue class of `step_id` each replica
selects - across the replicas that demonstrably serve it (see §"Candidate de-duplication"). The Sonar publishes
it on the shard's `database.Shard` after each reading, valid for its blindness grace, and the piston, the janitor
and `partitionOn` read it there. Getting the first
wrong toward too many dispatchers over-connects the database by a share each; toward too few, it leaves a
shard short of dispatchers. Over-counting the second hands a residue class to a replica that never selects it
and strands the work in it. They are therefore never the same number: a registered replica that does not
dispatch a shard idles its piston there, stops stamping its dispatch evidence, and drops out of the partition
with no rule of its own.

**PER SHARD is the point, and a fleet-global count cannot express it.** A peer whose piston wedges on shard 3
drops out of shard 3's work divisor and stays in every other shard's; a peer whose beats to shard 3 fail
stops dispatching only shard 3. It also retires cross-shard comparison entirely - every timestamp in the
registry is stamped by the shard holding it, so ages are comparable within a shard and timestamps are
comparable nowhere. Consequently **every derivation that consumes a replica count does so per shard**:
`recomputePools`, `recomputeWorkerCeiling` (worst shard wins, since a storm drains through the tightest
pool) and `recomputeRefillIntervals` (the period is measured against the pool that shard drains through).
`lastAppliedSlots` is a per-shard map under `poolsLock` for the same reason: one shard's change must not re-push
another's unchanged sizes, and one shard's stillness must not mask a change elsewhere.

**The two halves meet through the shard and the engine**, so neither package imports the other: the Sonar
publishes the residue class on its `database.Shard` (`SetResidency`, with an expiry), the piston reads it there at
every query, and the engine wires `sonar.SetEvidence(p.Liveness)`. Both are reads of live state, so neither
captures anything that can go stale. The piston publishes nothing about
this replica anywhere - it only reports whether it is turning - which is what keeps how often that fact
reaches the registry independent of how long a cycle takes.

**The engine PULLS; nothing calls back.** `runReconcileLoop` ticks at an eighth of the Sonars' read cadence
and calls `recomputePools`, which early-returns when no shard's count moved. Its invariant - the applied pool sizes
match the currently observed fleet - also absorbs a push that errored or a count that moved mid-push (why a reconcile
loop and no edge notification: `internal/peers/CLAUDE.md`, "No callback to the owner"). **The tick must stay a small fraction of the read cadence,
and half is not small enough** - the apply spends part of the same budget `Join`'s two-cadence wait is
already spending (detection alone costs a cadence plus a pass), so at half a cadence a loaded rollout
(four replicas, budget 48) priced the fleet at 56 connections against a 52 bound, two survivors still holding the pre-join
share while the joiner had already grown. Slower than the read cadence discards detection the reads have
already paid for; anything faster than an eighth is pure loss on a loop that early-returns.

**Startup announces before it consumes, and that ordering is the guarantee.** `buildSonars`, then `joinFleet`
(parallel across shards), and only then are the pools sized: `Join` blocks two read cadences so peers have
DETECTED this replica's row before it consumes (why two, and why it buys peers having stopped acquiring rather
than connections closed: `internal/peers/CLAUDE.md`, "`Join` — announce before you consume"). **`joinFleet` adds a grace for them
to APPLY what they read** - a peer shrinks its pool on its reconcile tick, up to a tick after the reading
that told it to. Skipping that grace put a rollout over budget on every step (measured: a
budget+bootstrap bound failed 10 of 10 rollouts under `-race`).

**The grace SHRINKS the window and cannot close it.** A peer's apply is local to its process, so nothing
here can prove it happened, which leaves one reachable worst case at any grace: every survivor still on the
pre-join split - summing to the whole budget - while the joiner has grown into its post-join share. So the
fleet's guarantee is **budget + one post-join share**, not budget + bootstrap - pinned at that bound by
`TestPeerRollingRestart_FleetNeverExceedsTheShardBudget` (two replicas at a 48 budget: a bound of 72), which
still catches an ordering regression because that prices the joiner on its R-1 share too (96).

**Shutdown drains the Sonars LAST**, after the pistons - see "Shutdown ordering".

**A shard with no Sonar** (one that failed to build, or any lookup before Startup) sizes for a solo replica -
the pool-safe direction - and declines to partition, as the Sonar's own uncertain cases do (see "Everything
fails open" under "Candidate de-duplication"); `internal/piston` validates the pair a third time. Three guards,
deliberately: each package answers for what it knows.

**Under test the cadence is shortened** (`testPeerCadence`, `buildSonars`), because every engine pays
`Join`'s two cadences on the way up and a suite standing one up per test would spend most of its time there.
It must not be shortened too far: the blindness grace is TWO cadences, and a Sonar that reads as blind
declines to partition, so a grace inside ordinary goroutine-scheduling jitter disables partitioning at random
under a parallel suite - the same cliff a slow pass produces in production, reached through the test knob.

**Tests share the registry by name**: engines given the same `NewEngineUnderTest` name share one `dwarf_peers` and
count each other (`fixtures/CLAUDE.md`), so a test asserting several independent engines' solo pool sizes
(`TestPoolSizing_DerivedWorkers`) builds them with `newSolo`. The sizing tests drive fleet size with fake peer rows
(`addPeerRow`/`delPeerRow`, which wait for the Sonars to observe the change).

Design posture: a **lookup, not a control loop** (the counts are exact and discrete and
independent of the actuation - a shrunk pool still beats), and they are **tuning** numbers (a wrong count
mis-sizes pools, corrupts nothing).

**Every APPLICATION of a pool size is serialized under `poolsLock`** (`recomputePools`, driven by the reconcile
loop). The `lastAppliedSlots` dedupe skips a no-op recompute but does **not order two live
ones**: two readings microseconds apart during a rolling deploy each derive a different split, and with nothing
serializing read through push, the **half-budget sizes can land AFTER the third-budget sizes** - every replica
then holds a pool sized for a fleet smaller than the one it is in, over-connecting the shard's server, and it is
*sticky* (the next recompute sees the role unchanged and skips). With the lock spanning read through push, the
second recompute sees a settled world. Lock order:
`poolsLock` -> `shardsLock` (the counts are lock-free reads of the Sonars' published state, so they drop out of the
order). Pinned by `TestPoolSizing_ConcurrentRecomputeAppliesLatestR`, which drives the interleaving with the
`slowPoolPush` seam rather than racing for it - staging the two counts through the registry itself and waiting for
each to be OBSERVED before the recompute that must read it; without the lock it measures 48 instead of 24.

### `SetEngineID` - a stable replica identity

`engine_id` (a `BIGINT`, minted `rand.Uint64()>>1` per instance in `NewEngine`) is the `dwarf_peers` PK, and is
also **stamped on every flow/step INSERT** (creator) **and overwritten by the claim CAS** (claimer) - forensic
provenance, deliberately unindexed. Random is correct for the common case, *including several engines in one
process* (each counts as a distinct peer); its only cost is stale rows, since a crash-restart mints a new id and a
fast crashloop accumulates orphans faster than the fresh window ages them out, inflating R.
**`SetEngineID(id int64)`** lets a host pin a value stable across restarts (a StatefulSet ordinal, `os.Hostname()`),
so a restart re-upserts its one row. Construction-time only; rejects `id <= 0` (0 is the no-engine sentinel). The
host owns uniqueness among live replicas - a collision counts two replicas as one (under-count -> over-size, the
dangerous direction) - so it is opt-in, and a wrong stable id is worse than the random default. A host bundling
several engines in one process keeps the random default on purpose, and clears its leftover rows with a clean
`Shutdown` (which deletes the row) and a fresh database per run, not with a pinned identity.

### Dispatchers: a shard's budget divides by a bounded count, not by the fleet (`poolsize.go`)

Dividing the budget across every registered replica has a floor, and the floor is what breaks: once `budget/R` drops below
two, each further replica adds its minimum pool to a budget that does not grow - a budget of 48 at `R=100`
becomes 200, **4.2x over** - and even a large budget split a hundred ways gives every replica a pool too
small to dispatch from. The realistic fleet that reaches it is not a large dwarf deployment but a host scaled wide
for its own traffic, every instance paying for connections to shards it barely uses. So each shard has
`X = dispatcherSlots(C)` **dispatchers** that split the budget, and every other replica holds a
**reader pool** (1 idle, 2 open) and runs no step there - except a demoted one still finishing the steps
it claimed, which holds a share until they are done (below). Connections per shard become `budget + ~R` held,
most of the `R` idle, instead of `max(budget, 2R)` active.

- **Two budgets, and they must not be conflated.** The **budget** (`shardBudget`) bounds *active*
  connections and is what dispatchers divide. **`max_connections`** bounds *held* connections, idle
  included, and is what readers count against. Subtracting the readers from the budget
  (`(budget - 2(R-X))/X`) goes negative on a small budget at `R=10`, and shrinks the active pool to make room
  for connections that are not active.
- **`X = min(maxDispatchers, C)`, where `C` is the CANDIDATES** - the fresh replicas registered `working`,
  from `Sonar.Rank`, not `Replicas`. Dividing by every registered replica would split the budget among
  dispatchers that do not exist: one worker beside await-only frontends would run on a fraction of its shard
  (pinned by `TestDispatchers_ZeroWorkersPeersDoNotDivideTheBudget`). **`X` must agree across the fleet**
  (it is the width of every shard's cut: two replicas disagreeing would both claim, or both leave, one slot), and it does
  because `C` is read from the one registry every replica reads. **Give it no input a replica derives for
  itself** - its probed RTT, its read of the server's limit - or replicas in different zones split the cut.
- **`maxDispatchers` is 2: the availability floor, and the most a shard should pay for.** Two means one
  replica dying leaves the other dispatching while the slot passes; each further dispatcher's piston walks the
  shard's whole band (the residue predicate cannot seek), so refill cost grows with `X` (measured on the
  constant in `poolsize.go`). The TALLY loop is paced by the slot count for the same reason
  (`recomputeRefillIntervalsWith`); the supply loop is not, since a fetch walks rows in proportion to what it
  takes.
  **Consequence: two SLOW dispatchers on one shard are not compensated for, and that is accepted.** A slow
  replica keeps beating and turning its piston, so it keeps its slot, and a reader scans nothing there. With
  one slow dispatcher the other steals its class; with both slow, nobody healthy looks at the shard and it
  runs at their pace until one leaves the cut. A restart does that only if it is GRACEFUL (`leaveFleet`
  deletes the row; a crash under a pinned `SetEngineID` keeps it) AND a third working replica exists to
  take the slot - a restart takes back the oldest `ordering_seq` its rows still hold, so with exactly two
  candidates the restarted one ranks straight back in. Replacing the slow host is the general fix. It is degraded, not
  stranded - each still serves its own class - and it takes two independent replica faults on the same
  pair, while a third dispatcher's refill cost is paid on every shard, all the time. A shared cause (a slow
  database, a bad build) slows every replica and no dispatcher count helps. **Do not demote a replica from
  the cut on a measured slowness:** throughput or steal counts move with the load placed on it, so a control
  steered by them measures its own actuation.
- **Which replicas: a window over one shared order** (`inWindow`, handed to each Sonar as its cut in
  `buildSonars`; the window math, the join/leave behaviour and why entering a cut takes two agreeing readings
  while leaving takes one are in `internal/peers/CLAUDE.md`, "Who dispatches"). A mid-order leave demotes a
  live replica on each later shard, and a handoff errs a dispatcher short.
- **The role flags are PUBLISHED, not assigned** (`roles` is an `atomic.Pointer` to a per-run map): a
  host already serving reads them from `Create` while `Startup` builds the run's set, and a map assigned in
  place under that read is a fatal throw. Pinned under `-race` by
  `TestDispatchers_RoleFlagsSurviveAStartupUnderLoad`.
- **The role changes in a fixed order** (`applyRole` under `poolsLock`): a replica leaving a shard idles its
  piston and closes its doorbell *before* its pool shrinks; one joining grows its pool *before* it
  dispatches. Idling the piston is `piston.SetIdle`, which withdraws the shard from the planner and empties
  its cache partition; its evidence then goes idle and it leaves the work partition on its own.
- **THE DOORBELL IS GATED BY ROLE, and without that the design is wrong.** `cache.Offer` admits a step for
  any shard, and the worker that pops it offers every successor back into the same cache - so a replica that
  rang its own bell for a shard it does not dispatch would run the entire chain through its two-connection
  reader pool. `enqueueStep`/`enqueueStepDue` return early unless `dispatchesOn(shard)`; the step is committed
  and due, so a dispatcher's scan takes it and the chain then stays on that dispatcher. The cost is one scan
  cycle once per `Create`/`Resume`/`Fork`/`Continue` issued on a replica that does not dispatch the shard, not
  once per hop. Pinned by `TestDispatchers_ReaderReplicaHoldsTheReaderPoolAndRunsNothing`.
- **`pickShard` places among dispatched shards when there are any**, by `Weight`, so a new flow's first
  step rings a bell that is answered. A replica dispatching nothing places across every non-cordoned shard.
  **Any declared weight other than 1 drops the preference** and places by weight over every non-cordoned
  shard: when each replica dispatches a subset, preferring its own would hand each shard its dispatchers'
  creates whatever the weights say. The cost is a scan's wait before the first step of a flow placed on a
  shard this replica does not dispatch. Pinned by `TestDispatchers_WeightsOverrideTheOwnShardPreference`.
- **Only dispatched shards feed the workers.** `workersDispatch`, the cache resize, the worker ceiling (worst
  *dispatched* shard) and the refill share all skip reader shards: a reader pool runs no step, and a 2-connection
  pool entering the ceiling's `min` would cap the whole crew.
- **Readers hold ONE, not zero.** A reader beats the registry every second per shard and polls it every 50 ms
  for a parked `Await`, so `MaxIdleConns=0` would reconnect for each - a new server process per beat on
  Postgres, twenty a second per parked caller. Going to zero needs, as a package, a solution for the beat, an
  enforced zero-hold invariant, a promotion out of ephemeral mode for a reader holding parked keys, and a host
  routing API that makes both rare. None of it is built; the one held connection is what makes all of it
  unnecessary. The burst to two keeps a `Create` transaction from queueing behind an `Await` poll, and is
  safe because no code path holds one pooled connection while acquiring a second from the same pool.
- **`recomputePools`' derivations all take its one role reading** rather than re-read the roles, so a reading
  landing mid-pass cannot give the cache, the refill periods and the worker ceiling different answers.
- **An await-only replica (`SetMaxWorkers(0)`) registers `working=0`**, so it is counted in the fleet (its reader
  pools are real connections, and the fleet check prices them) but takes no rank. Registered as working, it
  could win a slot it will never serve - leaving a shard with fewer working dispatchers than `X`, or none.
  **`working` is intent, not evidence of serving**, and the registry must never carry a claim to be serving (a
  replica claiming it and then wedging would keep its residue class forever): it feeds only the ranking, and
  the partition divides on `dispatched_at` evidence alone. A dispatcher
  that wedges still holds its slot until its row goes stale - the residual below - but it strands no class.
- **Background sweeps run only on dispatched shards.** The janitors' jobs - the recovery repairs (expired leases,
  wedged parks, orphaned children, orphan detection) among them - skip a shard this replica only reads, whose
  janitor is paused. Each is idempotent, so one sweeper per shard suffices, and every shard always has a dispatcher;
  a reader running them would put heavy scans through its two-connection pool once per replica in the fleet. Pinned
  by `TestDispatchers_SweepsSkipShardsThisReplicaOnlyReads` and `TestDispatchers_RecoverySweepSkipsShardsThisReplicaOnlyReads`.
- **`dwarf_shard_dispatching{shard}`** reports the role (1/0) per replica; summed across the fleet it is the
  shard's dispatcher count, and zero means the shard runs nothing. Replica identity is the host's OTel
  resource (`service.instance.id`), never an engine attribute - engine ids are random per restart, so an
  attribute would open a new series on every deploy.
- **The fleet check is advisory and edge-triggered** (`checkFleetFits`, every reconcile tick, since a reader
  joining moves no pool and so would never reach the deduped push). It warns when `budget + 2(R-X-D)` passes 80%
  (`R` every registered replica, await-only included)
  of `max_connections`, read once per shard at Startup (`pg_settings`, `@@max_connections`,
  `@@MAX_CONNECTIONS`; SQLite and a failed read give 0 and skip). SQL Server reports 32767 unless "user
  connections" is configured - always, on Azure SQL - so there the check effectively never fires. It never resizes
  anything: shrinking
  dispatchers to make room for idle readers is the wrong trade, and a fleet that size wants a pooler.
- **A draining replica withdraws if its drain outlasts one registry read cadence** (`stopTakingWork`, a timer
  armed before `crew.Drain` and joined after it): `Sonar.Withdraw` sets its rows' `working=0`, so its peers
  re-rank without it on their next reading while it finishes its in-flight tasks. Without it the row stays
  fresh - and keeps its rank - for the whole drain, which can be minutes, and a small shard whose dispatchers
  all drained at once (a scale-in, a rollout with `maxUnavailable >= 2`) would run nothing until the slowest
  task finished. **The withdrawal has a cost, which is why it waits:** the peers grow into the freed share
  while the drainer still holds it. `Withdraw` therefore also states `draining` on every shard where the
  replica holds a dispatcher's share, and peers add the draining count to the divisor - the slot passes,
  but the share is divided around rather than grown into (the drainer keeps the pool it had, so the shard
  is over by the difference between that share and the narrower one, not by a whole share). A drain that
  ends at once pays even that for nothing (`leaveFleet` hands the slot on as fast), and in a rolling restart
  the overlap stacks
  with the replacement's bootstrap pool - withdrawing unconditionally measured 71 connections against a 67
  bound on Postgres, in `TestPeerRollingRestart_FleetNeverExceedsTheShardBudget` rolling four replicas. **Do not gate it on a count of
  tasks in flight instead:** read at the instant the drain starts, it misses a worker that has claimed a step
  and not yet entered the task. Pinned by `TestDispatchers_DrainGivesUpTheSlotBeforeWaiting` and
  `TestDispatchers_DrainingDispatcherHandsItsSlotToAPeer`.
- **A DEMOTED dispatcher keeps a dispatcher's share until the steps it claimed have finished**
  (`recomputePools`, `heldDivisors`). Demotion is routine: a mid-order leave demotes one live replica on each
  shard whose window lies after it (and a join does too once the fleet is small enough for the windows to wrap,
  `C < S*X`), and the replacement - or the same replica back under a pinned `SetEngineID` - displaces whoever took its
  place. Shrunk straight to the reader pool, the in-flight completions queue on two
  connections: about 12,000 of them at ~5 ms each take 30 s, stalling every flow behind them.
  - It stops claiming at once (`applyRole(false)`), but its pool and turnstile are sized at the held
    divisor (`roleReading.held`, remembered per shard in `heldDivisors`) - the dispatcher count plus every
    draining replica, itself included - and it states
    `draining` so its peers divide by the same count. Once every peer has read it the shard is back on
    budget (the window before that is in `internal/peers/CLAUDE.md` under `Draining`); the dispatchers lose
    a slice of their pool for the length of the drain, which is the trade being made.
  - **The count is `shardRole.inFlight`, incremented in the crew callback after `TryClaim` and decremented
    when `processStep` returns** - claim through transition, nothing asynchronous after it. A worker that
    popped a candidate and has not reached the callback is not counted; it is one step through a narrower
    pool, not a backlog.
  - **Released when the count reaches ZERO**, checked on each reconcile tick (`recomputePools` re-pushes when
    a held shard drained or the draining count moved, even with no role change). **All at once, by
    decision:** one long task holds the share - and keeps every dispatcher on the shard a slice smaller - for
    its whole duration, and holds stack across a rolling deploy. A release threshold (shrink once the reader
    pool could clear the rest within N seconds) would end holds sooner, but it is a fixed constant, a
    tunable, and a stall bounded by it; the simple rule was chosen over it. Revisit with a measurement of
    hold durations under a long-task workload, not by argument. Do not hold the full pre-demotion pool
    instead of dividing: that leaves the shard a share over budget for as long as the slowest task.
  - **Ordering:** the pool is pushed first and `SetDraining` follows it, both ways, so the statement never
    lowers a peer's divisor while this replica still holds a share from outside the cut. It cannot make the
    handoff instantaneous: until every peer has read the statement the shard runs over by about the held
    share, for up to about two scan intervals - an accepted residual whose bound, and the alternative not to
    build, are in `internal/peers/CLAUDE.md` under `Draining`.
  - A re-promotion while held clears the hold and takes the dispatcher pool directly.
  Pinned by `TestDispatchers_DemotedReplicaHoldsItsPoolUntilInFlightStepsFinish`,
  `TestDispatchers_PromotionWhileHeldClearsTheHold` and `TestDispatchers_DrainingReplicasDivideTheBudget`.
- **Known residual: a crashed dispatcher holds its slot for the fresh window (40s).** The rank is drawn from
  rows still counted by `Replicas`, so a dispatcher that dies without shutting down keeps its rank until its
  row ages out, and the shard runs on `X-1` meanwhile. With `X >= 2` that is slower, not stopped; **all `X`
  crashing together stops the shard for up to the window**. Ranking only rows with fresh dispatch evidence would
  shorten it, but a reader never
  stamps that evidence, so it could never be promoted - the fix is not free. **On top of the window, the
  promotion waits a beat per stale row ahead of the promoted replica** (the cut-entry stagger,
  `internal/peers/CLAUDE.md`), so a zone loss or a kill-style roll that leaves k stale rows makes each handoff
  take about k beats until the prune removes them - up to about five minutes.

### Worker sizing: the completion-storm ceiling, with a grow-on-demand crew (`poolsize.go`, `engine.go`)

The worker count is split into two numbers, because they answer different questions:

- **`workersDispatch` (half the candidate cache's size: the cache holds `2 x min(workers, workersDispatch)`)** =
  `max(64, 8 x sum(per-shard open))`
  (`workersPerConnBudget`). Dispatch is DATABASE-bound, so the connection budget is what sizes it; the 8
  is a generous `T/db` allowance (measured ~3 for no-op tasks).
- **`workersResident` (eagerly spawned, and the floor the crew never shrinks below)** = `max(64, 2 x sum(per-shard
  open))` (`residentWorkersPerConn`), capped by the maximum. A floor, not a target: under saturation the crew grows to
  the turn count whatever the floor is (below), so the floor only sets the idle crew. **The cache - and therefore the
  refiller's selection, which fills at most the cache capacity of candidates and fetches per fairness key capped by it
  (see "Selection") - must never be sized from the maximum below**: a worker parked in a long `ExecuteTask` holds no
  connection and dispatches nothing, so a ceiling-sized cache would select far more of the backlog than the replica
  can ever claim. **The CACHE follows the pool split; the RESIDENT WORKER COUNT does not, and that asymmetry is
  deliberate.** Both are computed once in `Startup`, from the pools already sized for the R **discovered there** (for
  a solo start that is R=1, so `sum(per-shard open)` is the full per-database budget). Every later fleet change
  re-divides the pools among the shard's dispatchers (`recomputePools`), which **also re-derives the dispatch count
  from the post-split budget and `cache.Resize`s to it** - the same "every path that changes a pool must re-derive
  what depends on it" rule the worker ceiling obeys - but does **not** re-spawn the resident worker set.
  - The **cache** had to follow, because it was the half that costs throughput. The refiller selects up to the
    cache's capacity of candidates and wholesale-replaces it, so a dispatcher holding a cache sized for the
    whole budget while a second dispatcher shares the shard is handed twice the candidates it can claim: stale
    hints whose claim CAS loses to a peer, and wasted round-trips, exactly when the fleet is busiest. It is the same "never size the
    cache from more than the replica can claim" rule that keeps it away from the worker *ceiling*, reached
    through a different door. Pinned by `TestPoolSizing_CacheFollowsTheReplicaSplit` (a 48-connection shard: a 768
    capacity solo, 384 once seven peers register and the budget splits between two dispatchers).
    `Cache.Resize` trims the tail; a trimmed candidate stays `pending` and is re-selected by a later cycle.
  - The **resident worker set is not re-derived, and it does not need to be**: the crew shrinks itself on its
    busy-fraction rule, never below the resident set `Start` was given (`internal/workers/CLAUDE.md`), so the
    surplus after a fleet change retires on its own. **Do not add a resident-count push to `recomputePools`** - it
    would be a second, coarser actuator on a quantity that already self-corrects, and would have to serialize
    against a shrink in flight; `recomputePools` re-derives the cache and the ceiling, which do NOT self-correct.
    The floor stays at its Startup value (derived at R=1), so a large-R fleet keeps an over-provisioned floor - the
    safe direction: surplus workers queue on the pool and the shrink rule collects them.
- **`workers` (the MAXIMUM the crew may grow to)** = `workerCeiling` = `M x stormDrain / txTime x safety`,
  the largest pool whose **synchronized completion storm** drains within `stormDrain` (30 s): every in-flight
  task released at once (a downstream outage ending), N completions draining through M connections, and any that
  out-waits its lease re-executes after a peer re-claims - duplicating the most expensive work at the worst
  moment. **Do not size it from `leaseMargin`:** the margin (10 min) is for a dispatch's slowest database calls,
  and a crew twenty times larger costs its stacks' GC scan every cycle (`residentWorkersPerConn`). `txTime` is counted from `completionRoundTrips` (a subset of the ceiling equation's `k`;
  recount it when the post-task phase changes) times the RTT probed at Startup; the fleet takes the worst
  shard's number. The derivation and per-driver counts are at `workerCeiling`/`completionRoundTrips` in
  `poolsize.go`. Every input is engine-visible - **no task duration T anywhere**, which is exactly what makes
  this derivable where `N = M x T/db` is not.
- **`turnstiles` (how many database calls may be admitted on a shard at once)** = `turnstilePassesPerConn x
  open`, two turns per connection - deliberately MORE than the pool, so a queue forms in front of it (see
  "Turn-taking on the database"; sizing it to the pool measured a 6x collapse). It lets the crew grow freely for
  long tasks without the growth turning into pool contention.

- **The crew grows on demand** (`internal/workers`): a worker that takes a candidate and finds **nobody
  idle** adds one, keeping a standing reserve of one - safe only because the gate's turn blocks first (see "THE
  GATE'S TURN IS THE CREW'S GROWTH BRAKE"), and, for the one wait after a claim that is not a turn and that a
  workload of quick tasks reaches, because a cohort's claims are paced to its fan-in (the fan-in hold, under
  "Fan-Out and Fan-In"). Two traps not to re-introduce, each with its measurement: gating growth on
  every worker being inside `ExecuteTask`, which grows only logarithmically (`internal/workers/CLAUDE.md`), and
  a caller-maintained idleness counter, which reads saturation as idleness (the `idle` field in
  `internal/workers/crew.go`). Both directions are pinned:
  `TestPoolSizing_PoolGrowsForLongTasks` and `TestPoolSizing_SaturationDoesNotGrowThePool`. Shutdown is the
  crew's two-phase `Drain`, and the engine's half is closing the CACHE **and the TURNSTILES** first: a worker
  with nothing to run is parked on one of them, and closing the cache alone leaves `Drain` waiting forever.
- **`SetMaxWorkers` sets the maximum, and only the maximum** (deterministic tests use `SetMaxWorkers(1)`, which also
  disables growth, as any number up to the resident floor does; benchmark sweeps; hosts wanting a smaller global
  bound, e.g. for memory - the in-flight state maps are a cost the engine cannot see). **Do not spawn an explicit
  number in full:** the eager set is also the floor the crew never shrinks below, so a large memory bound would be
  paid in stacks for the whole run. It has no upper limit of its own: the ceiling is linear in the connections,
  which `ShardSpec.MaxConnections` sets freely, so a fixed limit would refuse numbers the engine derives itself.
  Setting it ABOVE the ceiling is allowed and warned about at Startup: an
  operator may consciously trade storm-re-execution risk for long-task throughput. `SetMaxWorkers(0)` is the
  await-only replica.

The worker count is deliberately **not** a backpressure knob: a global cap cannot express "64 concurrent
LLM calls, 1000 concurrent DB lookups, 200 Jira writes", and a per-task-URL cap is the rate valve's
wrong axis all over again (see "Backpressure is the task's or host's job"). Per-downstream concurrency
belongs in the host's `ExecuteTask` (a semaphore keyed on the real provider/account): the host redelivers with
`flow.Redeliver` when its own semaphore refuses before the task runs, and a task the downstream refuses retries with
`flow.Retry`. The engine sizes workers for throughput, bounded only by what it can see:
how fast its completions drain.

### Turn-taking on the database (`internal/database`, `internal/turnstile`) — order the wait, do not remove it

**Every database call a step makes takes a turn at its shard's turnstile, and turns are served by band and
then by how long the JOB asking has been at the database.** The claim is stamped once, when the candidate is
picked up (`database.Gate`), and rides the context so every later call of that step (`database.WaitTurn`)
presents the same age - except that the host call does not count: when it returns, the stamp is moved
forward by its duration (`database.Away`). The turns are the shard's: `internal/database` holds each shard's
turnstile and sizes it with the pool (`SetShardPool`), and the engine reaches turns only through it. A step already under way therefore outranks work that arrived
after its own work began, and finishing work stays ahead of starting work under saturation. Do not carry the
pickup stamp across the host call unmoved (once tasks outlast the queue every exit outranks every entry: strict
precedence, measured as the long-task regime's `Create` p99 of seconds), and do not re-stamp it fresh (the
finished step waits behind work not yet started). `internal/turnstile/CLAUDE.md` owns the sizing (two turns
per connection; one per connection measured a 6x collapse, and past the first queued caller the multiple buys
queue depth and a bigger saturated crew, not throughput), the enclosure rule, the fail-open posture, `Resize`
by delta, and why entering and completing work must not get separate reservations or bands.

```
park for work                       <- holding NOTHING
  -> peek: which shard has work?
  -> Gate.Acquire: stamp the claim, take the FIRST turn (blocking)
  -> TryPopFrom that partition       (empty? return the turn, retry)
  -> claim CAS                       <- the turn covers exactly this
  -> return the turn
  -> flow/graph load                 <- its own turn, on the same claim
  -> ExecuteTask                     <- unbounded, holds nothing, takes no turn
  -> Away(host call's duration)      <- the task's time does not age the claim
  -> persist / transitions           <- its own turn, on the pickup claim moved forward
```

**A pass must ENCLOSE the connection, AND NOTHING ELSE** (`internal/turnstile/CLAUDE.md`): a cursor's turn is held
until the reading is done, and a transaction takes one turn for the whole `Transact`. Every engine wait that is not
the database hands the turn back: `yieldTurn` around the persist retry backoff and the cohort stripe lock (whose whole
point is that a losing sibling holds no connection), and `yieldTurnAway` around the subgraph `LoadGraph`, which as a
host call also moves the claim forward like `ExecuteTask`'s. Nothing wraps `sequel.DB`: only the call site knows
when the connection is released.

**Two bands, and the priority band holds only the piston and its shard's peer Sonar.** A shard's priority turns
(`WaitPriorityTurn`, and `ContextWithPriority` for the piston's once-per-cycle stamp) are served before its common
ones (`WaitTurn`), and bands are strict — a band is exhausted before the next is looked at
(`internal/database/CLAUDE.md`). The piston has it because it is bounded by construction (a derived period, and two loops
each holding at most one turn at a time - two statements per scan, one per fetch - against a turn count of 2x
the connections), so it cannot starve what sits below it; and it needs it so a cycle runs on its derived period rather than at the depth of the pool queue -
pool wait otherwise rate-limits the refiller (see "What the instruments measured, as rules" under Metrics).
The Sonar is there because a Sonar that cannot beat reads as BLIND and its replica stops partitioning, so
throttling the registry would let load reshape the fleet; it beats on a fixed cadence, so it cannot flood
the band either. The priority band rather than an exemption: a bypasser ranks above every band and drops out of
the population the turn count bounds (`dbturn.go`).

**Everything else shares one band and is separated by age alone - a decision, not an unfinished state.**
Age ordering cannot starve, while a second band for any caller that can arrive faster than it is served starves
the band below (completions given precedence measured a 3x short-task collapse). So if completions are
measurably waiting, the shard's connections are saturated by work at least as old, which no split can fix.

**THE GATE'S TURN IS THE CREW'S GROWTH BRAKE.** A worker blocked in `Gate.Acquire` has not popped, so it counts
**idle** and `considerGrowth` declines; the crew overshoots a saturated shard by exactly one worker. **Do NOT
move the turn after the pop:** a worker that pops and then blocks holds a candidate and counts busy, so every
take spawns a peer up to the (huge) `workerCeiling` (measured 64 -> 398), and the candidate is stranded in a
worker that cannot proceed. Pinned by `TestPoolSizing_SaturationDoesNotGrowThePool` and
`TestCrew_SaturationDoesNotGrowThePool`.

**Per shard, resolved by peek-then-acquire.** Connections are per shard, so turnstiles must be — but the pop
is what chooses the partition, so the shard is not known until after a pop, which is the ordering above
rules out. Hence: peek the shard, acquire, then pop **from that partition only**, returning the turn and
retrying on a lost race. **Do NOT make the turnstiles GLOBAL** — that is a control keyed on the wrong
resource: one shard's work would consume every turn and deepen exactly the pool
queue this exists to keep empty.

**Everything that takes a connection takes a turn.** A bypasser competes for connections without
having queued for the right to, so it is served ahead of turn-holders that are older than it - which is
precisely the ordering this exists to impose. It also puts the contending population back above the turn
count. The rule is positional (`dbturn.go`): an operation takes its turn at its entry point (`opTurn`), a
background loop (the recovery sweeps, the backlog gauge loop, the latch poll, the archive's catalog refresh) takes one
per shard per pass, a janitor job one per batch, and the worker path takes one per database call between the phases it has already released. Take
it at the OUTERMOST database operation of a path, never inside a shared helper - a turn taken while one is
held is the nesting the enclosure rule forbids. The shard set's probes as each shard opens are the one exemption: they
run before anything else uses the shard.

**Fail open** (`internal/turnstile/CLAUDE.md`), so a sizing mistake is **silent**, visible only as ordering that is
not happening. **A pool and its turns change together**:
`ShardSet.SetShardPool` resizes the shard's turns with the pool (`Config.TurnsPerConn`, set from
`turnstilePassesPerConn`), so no path can change one without the other.

**Head-of-line blocking across shards is closed in two steps, and a replica dispatching several shards
needs both.** Left alone, every worker that peeks at once routes to the same shard and queues at its gate
while another shard sits with work and free turns - and a worker queued at a gate counts *idle*, so
`considerGrowth` declines to spawn for the other shard either. The two steps:

- **Routing reserves a candidate** (`internal/candidates`): workers spread across shards by the work no
  routed worker is already on its way to take, rather than all choosing the deepest.
- **A full shard is passed over** (`internal/workers`): the take loop tries the routed shard's gate without
  waiting (`Gate.TryAcquire`), and on a miss moves its reservation to the next shard with work
  (`Cache.Reroute`), waiting only when every shard it tried is full. Routing by candidates cannot see that
  one shard's turns are all taken.

The signature of either step missing is a shard's turnstile reporting free turns and waiters in the same
window: workers are queued on one shard while another's turns sit unused.

### Flow Scheduling (priority / fairness)

The schema carries `priority`, `fairness_key`, `fairness_weight` on **both** `dwarf_flows` (authoritative) and
`dwarf_steps` (denormalized), so the two-level selection never joins `dwarf_flows` on the hot path - the same
split used for `time_budget_ms`/`baggage`.

`resolveFlowOptions` resolves a caller's `*workflow.FlowOptions` against the engine defaults: priority falls back to
the midpoint of `1..max` (`SetMaxPriority`), the fairness key to `""`, the weight to `1000` (`defaultFairnessWeight`),
and the time budget to `SetTimeBudget` (no ceiling; see "Time Budgets"). These values are immutable for the flow's
life (switching a flow's fairness key mid-run would be a self-promotion abuse vector). This is the **genesis** path
(`Create`/`Run`); the **derived** operations inherit instead - `createSubgraphFlow` from the parent (so a
high-priority parent never silently spawns default-priority descendants), `Continue` from the flow it continues,
`Fork` from the origin, the latter two but for what their options set. See "Policy is set once" under Engine
Operations.

Propagation onto step rows: where the resolved values are in hand (the entry step), they are literal bind parameters;
in the deep `processStep` paths (fan-out and the two fan-in inserts), the values - including the flow's frozen
`time_budget_ms` - are read once per step execution with the flow row (the claim's join on PostgreSQL, the
flow-row read elsewhere) and threaded through the call chain into the INSERTs as bind parameters. **Do not read
them by a scalar subquery on `dwarf_flows` per inserted row** - that is 3N PK lookups per N-way fan-out. `Fork` resolves scheduling once for the whole fork and binds it on every copied flow and step
(see "Fork").

**Why the scheduling design is shaped this way:**

- **Priority is a property of the flow, not the task or workflow type.** Step order *within* a flow is dictated by the
  graph, not urgency; priority only arbitrates *between* flows competing for workers, so it is resolved once at
  `Create` and immutable (`workflow.FlowOptions` is flow-level for the same reason).
- **Workers default to the completion-storm ceiling with a grow-on-demand crew** (see "Worker sizing"); an
  explicit `SetMaxWorkers` pins the maximum. A worker blocked on an `ExecuteTask` call is just a goroutine
  stack plus a socket, so the derivation errs generous - and the crew only grows into it when work is
  actually parked.
- **Fairness weight is denormalized at `Create`, never resolved on the selection path** (a resolver hook would put
  synchronous I/O on the hot critical section). When a key's steps carry inconsistent weights, the lowest due step's
  weight is used, for as long as that step is due; keeping weights consistent for a key is the caller's
  responsibility.

### Step Parking (`parked` column)

`dwarf_steps.parked SMALLINT NOT NULL DEFAULT 0` takes a step out of the selection band without changing its
`status`. The selection index `idx_dwarf_steps_selection` `(status, parked, priority, fairness_key, created_at,
step_id)` and the due index `idx_dwarf_steps_due` `(parked, priority, not_before)` (`status`-led on SQL Server and
MySQL) lead with the partitioning columns, so parked rows are physically excluded from every hot-path scan - no in-memory filter at
refill time. (The selection index's trailing `(created_at, step_id)` serves
the refiller's per-key oldest-first ordering; see `internal/migrations/CLAUDE.md`.) The `parked` value labels *why*
the step is held:

- `parked=0` (`parkedNone`, default) - active. Selection sees it; `recoverExpiredLeases` recovers it if its lease
  expires. (Also the precondition the claim CAS requires.)
- `parked=1` (`parkedSubgraph`) - the step called `flow.Subgraph` and is waiting for the child. `status='running'`
  (logically running, blocked on its child) but excluded from selection AND lease-expiry recovery. No
  lease deadline - the row sits until its child's completion or failure flips it back to `(pending, parked=0)`. **Do not
  model a park as a far-future lease** (`lease_expires = NOW + 7 days`): it breaks for any subgraph running longer
  than the lease - the lease lapses, the parent is recovered, the task re-runs, launching a duplicate child.
- `parked=2` (`parkedAsleep`) - the step is `pending` and waits out a sleep or a backoff longer than the park lead.
  Excluded from selection and refused by the claim until the wake job unparks it, a lead before it is due. See "A long
  wait is parked" below.

**Terminal status implies `parked=parkedNone`.** The park value is meaningful only while a step is actively waiting.
Once terminal (`completed`/`failed`/`terminated`/`cancelled`), the park slot is gone, and the column must read
`parkedNone`. Every
terminal-transition code path resets `parked` in the same UPDATE (the `failStep` write, the `terminateSubtree`
cascade, the `processStep` terminal-flow guard). Without this, a step that was parked
when its flow reached a terminal status would sit terminal with non-zero `parked` - invisible to the selection index but never
re-leased. A `Fork` writes its chain steps' `parked` explicitly (the re-parked ancestor callers to `parkedSubgraph`,
the cut step to `parkedNone`); every other row it copies is terminal or a spawn, whose `parked` is already
`parkedNone`.

### A long wait is parked (`sleepwake.go`)

**Why.** The lateral fetch (PostgreSQL, SQL Server) reads each planned key's pending steps oldest first through
`idx_dwarf_steps_selection` and tests `not_before` after the seek, so every sleeper older than its key's due work is
walked by every fetch of the key, on every dispatcher, several times a second. `now()` cannot be a partial index's
predicate, so no index leaves out "not due yet" by itself; a stored bit can. Parked, the sleeper is outside the
`parked=0` seek that the fetch, the band scan, the backlog aggregate and the claim already state, so none of them
changes. The band scan and the MySQL, MariaDB and SQLite fetches never read a sleeper anyway: they seek `not_before`
on the due index.

**A park value, not a status and not a column of its own.** A `sleeping` status would have to join every
`status IN` list, and a missed one fails silently: Cancel's would leave a cancelled flow's sleepers to wake and run. A
missed `parked` check fails safe, since a parked step that is selected is refused at the claim. A column of its own
would reshape both hot indexes, whose column order is measured (`internal/migrations/CLAUDE.md`). A subgraph park is
`running` and a sleeper `pending`, so the two never meet on one row.

**One constant, `parkLead` (a minute), sets both ends.** The write that arms a wait parks it when the wait is longer
than the lead (`parkFor`): a Sleep's successor (`successorsOf`), a fan-in a Sleep arms (`fanin.go`), a Retry's and a
Redeliver's backoff. A payload deferral (`deferNewerPayload`) passes its backoff through `parkFor` too, but caps it at
the lead, so it is never parked. The wake job unparks a sleeper once it is due within the lead, so the tally
and the refiller find it due on time; `not_before` is untouched, and with it its meaning of "due since". A shorter
wait is never parked: a park costs one write, the wake. The lead has a price: a cohort armed together wakes
together, and sits in the fetch's range, not yet due, for up to the lead. It is a constant, not a setting, and the
tests run at it.

**The wake job is on the path of every long wait**, the janitor's `wake` (`internal/janitor/CLAUDE.md`, "Wake"): a
parked step comes due only through it. Its pass (`wakePass`) reads a batch of the sleepers due within the lead,
earliest first, off `idx_dwarf_steps_sleepers` (`wakeBatchSQL`), and unparks them by id list, `makeDue`'s pattern.
**Do not make it one unbounded statement**:
a cohort of a million waking together would run past the batch's deadline, roll back and retry the same statement
every round, waking nothing. One batch a round keeps ahead of dispatch, since an unpark is one write where
dispatching a step is several. **Accepted (user):** a cohort enters the tally a batch at a time, so its keys' tallied
demand trails their due count while it wakes, which bends the fairness split for that long.
- **Each row it writes is rechecked against what picked it** - parked asleep, due within the lead (`unparkSQL`) -
  since the row can move between the read and the write. A step claimed and parked on a subgraph since keeps its park,
  and one a peer woke, claimed and parked again for a new long wait stays parked: rechecked on its park alone, a step
  three hours out was unparked. Pinned by `TestSleepPark_AStaleWakeLeavesANewParkAlone`.
- **The unpark states no status, and must not.** Parked asleep is always pending (the invariant checker's "asleep
  park on a step that is not pending"), and every partial index that holds a sleeper - `idx_dwarf_steps_selection`,
  `_due`, `_sleepers` - requires the status, so without it the update can be planned onto none of them under any
  statistics. With it, PostgreSQL takes one whenever its statistics predate a burst of parks, and reads every due
  sleeper - through the selection index, every sleeper - for each list of ids: measured on PostgreSQL 18 through the
  sleeper index, 4.3 s and a million sleepers read to unpark 2,000. A `step_id<>0` gate, as the due index carries,
  would not keep the update off: under a custom plan a list of up to 100 ids implies it. Pinned by
  `TestSleepPark_TheUnparkCannotUseAPartialIndex`.
- **Do not fold the read into the update** (`UPDATE ... WHERE step_id IN (subquery)`) to save its round trips. On
  PostgreSQL a prepared statement may switch to a generic plan after five runs, planned without the limit, and that
  plan hashed the batch and scanned the whole table for it (measured on PostgreSQL 18 with 1M parked sleepers: 343 ms
  to wake 4,000, against 55 ms as a custom plan); MySQL refuses the subquery. By id list, stating no status, the update is primary-key
  lookups on every dialect under any plan, at three statements a batch of 4,000 (`database.MaxListIDs` ids a
  statement), and a poll that finds nothing due is the read alone.

**`dwarf_steps_wake_lag_seconds` is the job's alarm, and it is read apart from the job.** The band scan's lag and the
backlog aggregate read `parked=0` only, so a step left parked past its time shows nowhere else. The shard's leader
reads it on the backlog's loop, so a stalled job shows: one probe of the sleeper index's first entry
(`readWakeLag`), under a turn and a short deadline of its own, and kept on its own failure. **Do
not chain it after the backlog aggregate**: that aggregate times out against a deep backlog, the one time the alarm
must still be read (`TestSleepPark_TheWakeLagIsReadWhenTheBacklogCountFails`). Past the lead, a step already due is
still parked.

**Every write that makes a pending step due unparks it**: `makeDue`, Cancel's and Terminate's walk, sets
`parked=0` beside `not_before`. Every other write that stamps `not_before=NOW_UTC()` returns a `running`,
`completed` or `interrupted` step to `pending`, never one parked asleep, and a terminal write resets `parked` as it
does a subgraph park. `FlowStep.Parked` reports both parks: the step's dispatch is held (user).
- **The stop walk takes a parked sleeper for asleep whatever its time** (`stoppingSteps`' `sleeping`, `makeDue`'s
  guard): past its time and still parked, it is not dispatched until the wake job reaches it, and the job may be
  behind or stopped. Read as due by its time alone, it waits on the job, and the stop with it
  (`TestSleepPark_AStopReachesAnOverdueParkedSleeper`, with the job stopped).

Pinned by `TestSleepPark_*`, `internal/janitor`'s `TestWake_*`, `internal/piston`'s
`TestFetchQuery_AParkedSleeperIsNotWalked` (PostgreSQL: every older sleeper walked unparked, none parked), and, for
`makeDue`, `TestTerminateDrain_ATreeWaitingEverywhereCloses` and the Cancel tests, whose hour-long sleeps are parked.

## Metrics (`engine/metrics.go`)

The engine emits 54 `dwarf_*` instruments through the **OTEL metric API** (not the SDK). `SetMeterProvider`
injects the provider; it defaults to the global `otel.GetMeterProvider()` - no-op unless the host configures the
SDK, so unconfigured/standalone/test use pays nothing. Instruments are built once in `initMetrics` (from
`initRuntime`, so every `Startup` gets them) from `mp.Meter("github.com/microbus-io/dwarf")` - that
scope distinguishes dwarf's metrics; **service identity lives in the provider's Resource, not in per-metric
attributes** (no `service.name` on data points - cardinality explosion, off-spec). The only attributes attached are
the metric-specific labels: `status`, `priority` (on the
flow lifecycle counters and the per-band backlog gauges), `park_type`, `role` (on the db-phase pair), `op` (on
`dwarf_shard_operation_seconds`, `dwarf_ingress_operations` and `dwarf_flows_removed`), `status_code` (on
`dwarf_ingress_operations`), `shard`, `column` (on the byte counters), `reason` (on `dwarf_flows_reaped` and
`dwarf_steps_recovered`) and `side` (on `dwarf_flows_removed`). `priority` is a fixed set (`priorityLabel`): 1 to 5
as they are, any other as `other`. **Never `fairness_key`, `task_name` or the workflow URL** (unbounded cardinality:
a tenant per key, a host may build a graph per flow, and the host chooses its workflow URLs - on the close counter
21 URLs on 4 shards reach the SDK's limit below): per-priority backlog and age are aggregate-only gauges, and a flow
or step a counter needs to name - one lease recovery takes back, one whose outcome could not be stored, an orphaned
flow - is named in the line logged beside the count, by task name or workflow URL and the flow's correlation id. The
logs, the spans (`workflow.name`) and the lists' `WorkflowURL` filter are where a flow's workflow shows. Pinned by
`TestMetrics_EmittedOnRun` (no data point carries a `workflow` attribute).

**Every instrument's attribute sets stay under the OpenTelemetry Go SDK's limit**: 2,000 per instrument and reader by
default (`sdk/metric`'s `defaultCardinalityLimit`), one of them the overflow set, counted in each replica. A set past
it is folded into `otel.metric.overflow=true`: totals stay right, its labels are lost, and nothing errors. The host
can raise the limit (`OTEL_GO_X_CARDINALITY_LIMIT`, `sdkmetric.WithCardinalityLimit`), and the engine, on the metric
API alone, cannot read it, so the engine is designed to the default.
- **The bound is the product of an instrument's attributes**, so a new attribute, or a new value of one, is checked
  against the product, not alone: `dwarf_flows_closed` is 4 statuses x shards x 6 priority labels, and
  `dwarf_janitor_batch_seconds` up to 19 job names (18 while flow expiration is off) x 2 parts x shards. A replica
  that dispatches every shard reaches the limit on the second at 53 shards (56 with expiration off), and on the first
  at 84.
- **A counter or histogram never releases a set** under cumulative export (the Prometheus reader's): its count is
  every set the replica has recorded since it started, so a shard it dispatched once stays. An observable gauge reports
  only what its last callback observed.
- **A new label's values are the engine's own enumeration, or a fixed set.** A value a caller or host chooses is folded
  to a fixed set, as `status_code` is (`ingressStatusLabel`), or not recorded, and so is a configured range that can
  outgrow the limit: `priority` (`priorityLabel`), since `SetMaxPriority` allows 100 levels, where 4 statuses x 100
  levels reach the limit at 5 shards.
- **A gauge folds its readings before it observes them**, summing the counts and taking the oldest age
  (`queryBacklog`'s bands past 5). A gauge observed twice under one attribute set in a callback keeps the last
  observation, so folding at the observe silently reports one band of the several it folds. Pinned by
  `TestMetrics_PriorityLabel` and `TestMetrics_APriorityPastFiveIsOther` (fails with the bands' readings kept per
  band).

**8 counters, incremented inline** at their logical event sites: `dwarf_flows_started`
(start path), `dwarf_flows_closed` (completeFlow), `dwarf_steps_executed` (every terminal step
disposition - completed/failed/interrupted/subgraph/retried/deferred/error_routed/handed_back). A completed step is counted in
`complete`, right after its completion write, before its worker leaves for the transition; a replay is not counted,
the task having run once. **Do not move the count into the transition**: a count past `CheckpointBeforeTransitionTx`
is lost with a worker lost there (`TestMetrics_AStepIsCountedBeforeItsTransition`). The other counters: `dwarf_steps_recovered{reason,shard}`
(`lease_recovery` for recoverExpiredLeases, which also logs each step it takes back at warn, and `orphan_repair` for the
orphan sweep's rewinds - the janitor jobs' names), `dwarf_steps_unwedged{park_type}` (the parked-step wedge sweep; a
nonzero value flags a latent bug), `dwarf_flows_orphaned` (a stranded flow the orphan sweep could NOT repair
because no step carries the `advancing` flag - the flow-level sibling of `dwarf_steps_unwedged`, counted at the
same site as its error log; the flows it does repair count in `dwarf_steps_recovered`),
and the two persist alarms `dwarf_steps_write_retried` / `dwarf_steps_write_failed` (detailed under "Persisting
a step's outcome"). The inline helpers no-op when `e.metrics == nil` (before Startup).

**Archive instruments read what the jobs read anyway, but for three statements of their own:** each fast archiving
job's lag probe and large-tree archiving's oldest-attempt probe, each at most once a second while busy and once a round while
idle, and live retention's count of the flows of the trees it stamps (a `GROUP BY` over the batch's roots, before its
transaction). Counters record completed work and gauges read job state. `dwarf_flows_archived` and
`dwarf_flows_reaped{reason}` count flow rows only after a successful transaction result. Reasons are `deleted`,
`no_retention`, and `archive_failed` - the flows of an unarchived tree past its retention, counted when live retention
**stamps** it, the moment its records are given up. Its deletion then counts the same flows again under `deleted`, so
for these trees the two reasons overlap and the reasons do not sum to the flows removed (user; the janitor's
`CLAUDE.md`, "Live retention").
`dwarf_archive_lag_seconds` is a series per fast archiving job (`job`), each its probe of the oldest due closed root
of its share; the shard's lag is their max (`internal/janitor/CLAUDE.md`). A failed archive attempt is seen through `dwarf_archive_failing_seconds` and the logs,
not counted.

A sweep publishes `dwarf_archive_held_roots{shard,kind,job}` as the maximum of the running and last completed sweep's
failed-single count. Kind is the janitor job's: `closed` sweep archiving, `deleted` sweep deletion, `retention` live
retention, each job registering its own series (`internal/janitor/CLAUDE.md`, "The sweeps"). These are per-replica
observations: a replica's jobs of one kind hold disjoint roots, but two replicas can hold the same one, so aggregate
replicas with max, never sum. Collection does not query the database. Running
failure counts are published between attempts, so a long sweep does not hide accumulated failures until completion.

`dwarf_archive_failing_seconds` is a series per archiving job (`job`; aggregate with max), each the job's own
episode (`internal/janitor/CLAUDE.md`): a fast archiving job's begins at a scan, day or move failure and ends at a
later move that archives something or a probe finding nothing of its share due at the failure still live; sweep archiving's begins at
any of its failures and ends at a sweep that completes failing nothing; large-tree archiving's begins at a failed chunk
and ends at a lap over the started archives that fails none. Janitor readings appear only on dispatchers and are forgotten on handoff or
restart. Shutdown is not failure. Individual repair failures log the token-free correlation ID, never a flow key.
`dwarf_flows_removed` counts roots at a requested stamp or archive deletion; the archive's day gauges read its
catalog cache on all replicas. **Do not add exact live or archive counts by status, or the database's own statistics**: a
`GROUP BY` linear in the tables on every collection, and a privileged read (`VIEW DATABASE STATE` on SQL Server) in
four dialect shapes, which a least-privileged role may lack and the server's exporter reports anyway.

**3 refiller counters + 1 refiller histogram**, built by the PISTONS (`internal/piston`) from the meter
this engine resolves once and hands each of them - one instrumentation scope per engine, whoever records
into it. `initMetrics` deliberately does NOT build them: registering the same names twice on one meter
is a duplicate-instrument conflict, and two copies drift apart in description and bucket boundaries. They are
`dwarf_refill_candidates_selected` / `_discarded`, `dwarf_steps_stolen` and
`dwarf_refill_query_duration_seconds` {shard,phase}, where `phase` is four values - `band_keys`,
`fetch_steps`, and the two non-query phases `planning` and `pushing`. Recording planning matters because it
is the one cost that scales with fairness-key CARDINALITY (the lottery re-rolls per slot over every key).

**There is deliberately no end-to-end `dwarf_refill_duration_seconds`.** An end-to-end figure is only
informative against a MERGED pass, whose straggler tax is its gap over the per-shard query max; with no
barrier there is no such gap, and an end-to-end timer is a coarse duplicate of the four phases, which say
WHICH part was slow. Do not add it without a question it answers that the phase split does not.

**Do not sum the four phases** - they come from two loops on independent cadences (`bench/CLAUDE.md` has the
trap). These exist because without them the refiller is the one hot-path subsystem with no timing instrument at all,
and "what binds at the ceiling" cannot be asked of it - without them a flat shard arm cannot be told from a
load-generator-bound one. They discriminate three hypotheses that look identical from outside
(the rules below record how each resolved):

- **One shard is slow** - `refill_query_duration{shard}` diverges *between* shards. Recorded per shard
  around each shard's own scan, timing query + row scan.
- **The cross-shard fan-out wait is the cost** - true of a barriered design (see "Execution Model"), which is why there is no barrier and no merged pass to time (see above). A shard's own cycle
  time - which sets
  its partition's supply rate, `capacity_slice/max(supply period, floor)` - is set by the SUPPLY loop alone
  and has nothing to do with the band scan. Summing the four phases overstates it by the scan, which is the
  larger term by one to two orders of magnitude at depth (measured: a 1.6-2.1s scan against a 20-67ms supply
  period), so the sum answers ~0.5 steps/s per shard where the real figure is ~50.
- **The refiller oversupplies** - `discarded/selected` approaches 1. Every supply cycle wholesale-replaces
  its shard's partition, so whenever it turns faster than the workers drain it throws away a batch it just paid to fetch. `Cache.Refill` returns the
  discarded count for this. It is the cheap readout that catches the regime changing, and the gauge to
  re-tune the cycle interval against: oversupply is live with the loops split (a fused loop hid it), so a high
  `discarded/selected` names a supply loop running ahead of the workers, a cadence-derivation question
  (`deriveRefillInterval`'s worker term).

The `phase` label (`band_keys` / `fetch_steps`) separates phase 1 from phase 3, which matters for a reason
found while writing the degradation harness: the band scan's plan flips between an index scan and a
**sequential** scan on Postgres statistics freshness - **0.29ms vs 99.8ms on identical data minutes apart**.
That is indistinguishable from a slow shard without the phase split, and phase 1 is where the measured cost
concentrates, so the split is what makes the band scan's backlog dependence visible at all.

Explicit second-valued bucket boundaries (`refillBuckets`, in `internal/piston`) are mandatory, and their low
end is load-bearing (`internal/piston/CLAUDE.md`).

**What the instruments measured, as rules** - each one makes a future change WRONG if unknown:

- **The band scan's client-observed "fixed floor" is connection-pool wait, not query work** - shown by
  decomposing the client clock against `pg_stat_statements`, and by two independent removals (a reserved refill
  connection, a 4x smaller crew) each collapsing it to server time. No query-shaped change can touch it.
- **Pool wait silently rate-limits the refiller**, so anything that reduces pool contention (a reserved
  connection, more connections, a faster database) must arrive with the cycle interval re-derived against it,
  or the refiller spends server work producing candidates nobody consumes (measured: discards 0.7% -> 43%).
  Neither removal bought throughput or latency.
- **A queue at the pool is needed, and its depth is not free at scale** - size it by turns per connection,
  and never derive the crew from a measured `M x T/db`, which reintroduces the task-duration dependence
  `workerCeiling` exists to avoid.
- **Do not chase a phase-3 win with a tighter `rn <=` cap on the window-shaped fetch** (mysql, sqlite): it
  filters after the window function, so it cuts rows returned, not processed (measured unchanged twice).
- **CAP the count, never APPROXIMATE it.** `count` sets both a key's batch share and its fetch cap, so an
  approximation is wrong in either direction and breaks fairness; `min(count, capacity)` is exact below the cap
  and lossless above it. Sub-linear phase 1 needs distinct-key enumeration AND a proof the contract survives.
- **Keep phase 1 a single `GROUP BY` with no per-key lookup.** Reading the oldest step's columns per key (a
  `LATERAL`, or a correlated subquery on `created_at = MIN(created_at)`) lost to the aggregate every time it was
  tried, and a fan-out's same-millisecond siblings make the lookup match thousands of rows per key. Re-derive the
  cost split after any change that moves the baseline.
- **Supply is not what binds at saturation, and a slow Tallier does not make it so.** Under a deep backlog the
  band scan inflates ~25x and the tally loop collapses, while the supply loop keeps its cadence and runs ahead
  of consumption with the cache full. The scan is a **resource tax, not a supply chokepoint**: tripling its
  cost by deepening the backlog moved throughput -1% (noise). Do not narrow the selection index or revive
  skip-scans on throughput grounds; they need another justification (server CPU headroom).

**26 counters** in total: the 8 event counters above, plus `dwarf_steps_offered` /
`dwarf_steps_claim_preempted` / `dwarf_steps_claim_lost` / `dwarf_peer_changes` / `dwarf_placement_skipped`, plus
`dwarf_ingress_operations` (below), plus the archive's five (below), plus `dwarf_flows_expired` / `dwarf_flows_expire_failed`, plus the three the pistons
own (`dwarf_refill_candidates_selected` / `_discarded`, `dwarf_steps_stolen`), plus the two byte counters,
`dwarf_state_write_bytes` / `dwarf_state_read_bytes` (label `column`, unit `By`) - payload
bytes the engine writes to / reads from **step rows on the execution path**. The `column` label is the
dwarf_steps column the bytes moved through (`state` snapshots, `changes` task-output deltas,
`resume_data`, `interrupt_payload`, `subgraph_result`, on writes `state_refs` - the refs written beside each
snapshot, where a field under `append` is stored as a list, so it grows with a loop's length while `state` stays
flat - and on reads `state_ref` - the anchor rows a state-refs resolve scans; bounded cardinality; sum across it
for totals),
so a chart can split task data from engine snapshots from human-in-the-loop payloads. Counted: the claim
read (state+changes+resume_data+subgraph_result), completion/retry/park/interrupt `changes` writes, the
interrupt payload write, successor/fan-in `state` snapshot and `state_refs` writes, the entry `state` write, and the fan-in merge's cohort
reads. Deliberately NOT counted: introspection reads (the lists/`History`/`Snapshot`), flow-row payloads
(`final_state`, `baggage`, `graph` - per-flow context, not per-step data), Fork's copies (a DB-side
`INSERT…SELECT`; the bytes never pass through the engine - though the refs it resolves, the cut step's among them,
do count, as `state_ref` reads), and the `Resume`/surgraph-revive *writes* of
`resume_data`/`subgraph_result` (those bytes are counted on the claim *read* at the re-dispatch they trigger, so
every payload is counted in at least one direction). An introspection read resolves its refs through
`inspectStateRefs`, which counts nothing; every other resolve counts its anchor reads as `state_ref`. The metric exists to track against the database's byte-throughput ceiling (disk/WAL), which
binds separately from its steps ceiling ([Cloud Benchmarks](https://docs.dwarf.run/performance/benchmark-cloud/)). Transition-tx byte counts are accumulated in the closure
(`stateByteCount`) and emitted only after commit - a contention retry re-runs the closure, so counting
inline would double on every rollback. Unit-denominated instrument names end with the unit (`_bytes`),
per the Prometheus naming convention.

**`dwarf_ingress_operations{op, status_code}` counts calls and `dwarf_shard_operation_seconds{op, shard}` times shards;
keep them two instruments.** The histogram is recorded at each turn's release (`opTurn`), so a call that takes no
turn - a bad request, a failed graph load - leaves no sample, a call across shards leaves one per shard, and nothing
records how a call ended. The counter is recorded once per call, by the `release` `admitIngress` hands every exported
operation, deferred over its named error result. Folding the outcome into the histogram instead would still miss the
calls that take no turn and still count per shard.

- **One count per call holds because no exported operation calls another**, and nothing in the engine calls one:
  internal paths call the lower-case half (`create`, `snapshot`, `awaitStopped`). A new exported operation adds its
  own record.
- **Only an admitted call is counted**, so a call to an engine that is not running is not. Admission is what makes
  the read of `e.metrics` safe: `initRuntime` writes it before storing `started`, so a call that saw `started` sees the
  instruments, and `release` records before the call counts out, so the next `Startup` writes them only after (see
  "Every public operation is admitted"). A refused call may run beside a `Startup` that is writing them. Little is
  lost: before the first `Startup` there is no meter, and after `Shutdown` the replica is leaving. A call `Shutdown`
  ended counts as the 503 it returns.
- **`status_code` is read from the caller's context before the error** (`ingressStatus`): cancelled is 499, a passed
  deadline 408, whatever error giving up produced; otherwise `errors.StatusCode`, 500 when the error carries none.
  What a caller's timeout produces varies - a driver's error, the turnstile's, Await's 408 - so classified by the
  error alone, a caller timing out mid-query counts as the server's 500.
- **`status_code` is a fixed set** (`ingressStatusLabel`): the statuses the engine itself answers with as they are
  (`ingressStatusLabels`), any other from 0 to 999 as its class (`4xx`), anything else as `other`. A host's own status
  reaches the caller through `LoadGraph`'s error, so recorded as it is the label would take as many values as hosts
  return. A status the engine starts answering with joins `ingressStatusLabels`, or it is counted as its class. Pinned
  by `TestMetrics_IngressStatusLabel` and `TestMetrics_IngressOperations` (a host's 401 counted as `4xx`; it fails with
  the fold removed).
- **No `shard` label:** a cross-shard call, and one that fails before placement, has none, so the label would cover
  some calls and not others and a sum by shard would mislead. A shard in trouble shows in
  `dwarf_peer_blind_seconds{shard}`, `dwarf_placement_skipped{shard}` and `dwarf_shard_operation_seconds{shard}`.

Pinned by `TestMetrics_IngressOperations` (every operation once, then each failure shape; the collected points must
equal the calls made).

**Counter instrument names carry no `_total` suffix.** `_total` is a Prometheus naming convention, not an
OpenTelemetry one: a Prometheus exporter appends it to every counter at the scrape boundary (and
de-duplicates, so a name already ending in `_total` is not doubled), while the OTLP push path uses the
instrument name verbatim. So the instruments are named `dwarf_flows_started` etc., and a Prometheus query
references them as `dwarf_flows_started_total`. Do not bake `_total` into a counter's instrument name.

**20 gauges, observable (async)** via a single `RegisterCallback`. The callback runs at metric-collection
time and reads engine state from memory only - **it makes no query, and must not.** A collector may scrape at
any rate and every replica runs the callback, so a query here costs `R x shards x scrape rate`: an O(backlog)
aggregate at the bench's 50 ms collection is 20 aggregates a second per replica per shard, against the database
being measured. The gauges that need the database get it another way (`backlog.go`):

- **`dwarf_steps_pending` / `dwarf_steps_oldest_pending_age_seconds` {shard, priority}** come from one
  `GROUP BY priority` per shard, its bands folded by `priorityLabel` as the rows are read, run every `backlogInterval` (30s, fixed) by the shard's LEADER - the first
  replica in its dispatcher window (`leadsBacklog`) - and cached. One aggregate per shard every 30s is small
  against a band scan reading the same rows several times a second. The loop runs nothing until a collection
  has set `backlogWanted`, so an engine with no meter provider pays nothing. A band reported once and now empty
  is cached as ZERO, not dropped: an absent series holds its last value on a chart until it goes stale. A failed
  or timed-out refresh keeps the previous reading, but only for `backlogStaleIntervals` (three); past that the
  series goes absent rather than holding a count that froze while the backlog grew. Each replica decides
  leadership from its own registry reading on its own tick, so a handoff can leave two reporters for up to an
  interval (the documented `max` absorbs it) or none (the series is absent for up to an interval).
- **`dwarf_steps_wake_lag_seconds` {shard}** comes from the same refresh: one probe of `idx_dwarf_steps_sleepers`'
  first entry (`readWakeLag`), zero when no sleeper is parked, under its own short deadline and kept and aged on its
  own, so a failed aggregate leaves it read. Read apart from the wake job, so a stalled job shows ("A long wait is
  parked").
- **`dwarf_steps_dispatch_lag_seconds` {shard}** rides the band scan as a passenger (`Piston.DispatchLag`: how it
  is computed, why it grows between scans and stops at the plan's reach, in `internal/piston/CLAUDE.md`, "The band
  scan also publishes the dispatch lag"). Each dispatcher of the shard reports it, and the max across them covers
  the shard, because a class its owner is not serving enters a peer's scan past the steal grace. A healthy shard
  reads up to one tally period, not zero.
- **Both ages are measured from `not_before`, not `created_at`.** A step that slept or backed off has been
  waiting only since it came due; from `created_at` an hour-long sleep reads as an hour of backlog the moment
  it wakes. `created_at` stays the fairness ordering key in the scan. This holds only because every write that
  returns a step to `pending` stamps `not_before` (`internal/migrations/CLAUDE.md`).

**Two gauges are deliberately absent and should not be added without a new argument.**
`dwarf_task_concurrency_running` {task_url} costs another per-shard aggregate, carries the least bounded
label in the set, and asks a
question that belongs to the host: per-downstream concurrency turns on the account/tenant identity the
engine structurally cannot see, which is the same rule that keeps backpressure out of the engine (see
"Backpressure is the task's or host's job"). `dwarf_steps_fairness_keys` would be a per-replica sample of the
LAST plan's distinct-key count, read from `planner.LastBand()`; it drives no decision and alarms on nothing.
`LastBand` itself exists because the piston's and the planner's own tests assert on it.

**`dwarf_state_in_flight_bytes` / `_steps` are the HELD-STATE pair, and three things about them are
load-bearing.** Two atomics on the Engine, bracketed in `processStep` around the `ExecuteTask` call.

- **The window is the HOST CALL, not `processStep`.** The carrier is live for the whole function, but only
  across the host call is a worker parked on something unbounded while holding no connection - which is what
  makes held state a memory question rather than a throughput one. The bracket is explicit rather than
  deferred, for the same reason the gate's turn is returned explicitly: a function-scoped defer would span
  the persist half. It
  is safe unbracketed by a defer because `errors.CatchPanic` converts a host panic into a return rather than
  unwinding past it. Pinned by `TestMetrics_InFlightStateGauges`, whose after-release assertion fails against
  a missing subtraction (measured: 8,204 bytes still held).
- **The ref bytes come from the dispatch resolve's return (`resolveDispatchRefs`, over
  `Linker.ResolveShared`), NOT from `dwarf_state_read_bytes`.** The two counts
  answer different questions and disagree in both directions: the read metric counts whole anchor ROWS (the
  database's byte throughput) and is ZERO on a resolve-cache hit, while this needs the bytes that ended up in
  the carrier. A fan-out resolves the same anchor for every branch - one miss, N-1 hits - so using the read
  count would report a large carried document as nothing on all but the first branch, in the one measurement
  the gauge exists to make. This is why the Linker's `Resolve`/`ResolveShared` return a materialized-bytes count
  at all; every caller but the dispatch path discards it.
- **It measures the WIRE form, and that is the point, not a limitation.** The decoded maps are what occupy
  the heap, and their size cannot be had cheaply (re-marshalling costs a full encode per dispatch and still
  reports wire size; walking the structure is expensive and approximate). Measuring the input bytes makes the
  gauge *invariant to how state is represented in memory*, so read against the Go heap it yields the decode
  expansion factor - and a change to that representation shows up as **gauge flat, heap down**, which is
  strictly stronger evidence than a single number moving. A gauge that fell along with the heap could not
  distinguish "we removed the expansion" from "we did less work".

They also close a blind spot: `SetMaxWorkers`' godoc concedes that each in-flight step holds its state map, a
bound the engine cannot see, and the turnstile lets the crew grow to thousands of
goroutines for long tasks - so held state x crew size is a memory ceiling nothing else reports.

**The gauges are of two kinds and they aggregate differently - do not paper over this.** `queue_depth`,
the db-phase count and the two `state_in_flight` gauges are genuinely **per-replica** (read from this
replica's memory): sum them. The three backlog gauges are **per-shard**: a fact about a shard's database,
reported only by the replicas responsible for that shard, and possibly by more than one of them (two
dispatchers; an old and a new leader mid-handoff). Summing them double-counts a shard, so they aggregate with
`max` per shard - and `dwarf_steps_pending` is then summed across shards. Each instrument's *description*
states its kind, because that is what an operator building a panel actually reads. The callback is
`Unregister`ed first thing in `drainRuntime`, and the backlog loop is cancelled right after it, so neither
touches a closing database.

**There is no `_peak` companion to `dwarf_db_phase_workers`; do not add one.** A
high-water mark held since process start goes CONSTANT within hours on a long-lived replica, answering
nothing about now, while `max_over_time` on the plain gauge gives a WINDOWED peak the backend computes for
free. It also carried a footgun the gauge does not: the two roles peak at different moments, so summing
them reported a mark that never occurred.

**Fidelity choices:** `dwarf_flows_closed` counts every terminal status it is called with - completed
(`completeFlow`), failed (`failStep`, and the cohort-resolution path in `processStep` that fails a flow
without going through it), and terminated (those same paths and `completeFlow` under the terminate mark, each counting
the status it closed the flow with, and `terminateSubtree`, per flow of the tree it terminalized). Do not
narrow it to `completed`: that breaks it in two ways at once - the `status` attribute has a single value, so
`sum by (status)` silently answers a completed/failed/terminated question with completions alone, and the
in-flight panel this metric exists for - `flows_started` minus this - drifts upward permanently by every flow
that did not finish cleanly. Both halves are pinned by `TestMetrics_ClosedCountsEveryTerminalStatus`, which
fails on all three of its assertions against a completions-only counter (it exercises the
completed/failed/terminated shape). `terminateSubtree` counts only the flows whose own UPDATE matched (the
batch reads each flow's `RowsAffected`), so a flow that completed between the tree scan and the lock is counted
once, by its own path (`TestMetrics_TerminateCountsOnlyTheFlowsItClosed`).
`cancelled` (a graceful `Cancel` whose every loss was a cancellation) is tallied the same way, from both
`failStep` and the cohort-fail path. **Every path that starts a flow must call
`metricFlowStarted`** - `Create`, `Continue`, AND `Fork` (which builds its new root through its own
writes, not `insertFlowTx`, and so is the easy one to miss): a fork's completion runs through the same `completeFlow`
that increments `dwarf_flows_closed`, so a missing start makes the standard in-flight panel
(`started - closed`) drift negative by one per fork. **Fork counts every flow it copies** - the new root
AND each subgraph flow on the path down to a fork step inside a subgraph, since each of them ends through
`completeFlow` (`TestMetrics_StartedAndClosedBalanceAcrossTrees`). Subgraph flows are counted too - the start
path and `completeFlow` run for them - so no `surgraph_flow_id` filter. `TestMetrics_EmittedOnRun` pins emission with an in-memory SDK `ManualReader`.
Both lifecycle counters carry the flow's `priority`, which is immutable for the flow's life, so the panel
subtracts per band. **Every end path must label with it too**, and each reads it from a flow-row read it
already makes rather than a query of its own: `completeFlow`'s lock grab, `dynamicSubgraphParent` (failStep),
`allSubgraphFlows`' tree scan (`terminateSubtree`), and `processStep`'s flow read (the cohort-fail path). An end counted
under a different priority than its start leaves both bands drifting.

## Tracing (`engine/tracing.go`)

The engine is OTEL-native for tracing, symmetric with metrics: `SetTracerProvider(tp)` overrides the global
`otel.GetTracerProvider()` (no-op unless the host configures the SDK), and the engine creates spans from
`tp.Tracer("github.com/microbus-io/dwarf")` (same scope as metrics; service identity lives in the provider's
Resource, not span attributes). The host injects **only** the provider - no span code, no `trace_parent` handling.

**Resolved once per Startup, before the shards open, and the same provider goes to sequel** (`initProviders` ->
`resolveTracerProvider`). The injected provider wins, else the global; **OTel's untouched stand-in - what
`otel.GetTracerProvider()` returns before any SDK is installed - is replaced by `noop.NewTracerProvider()`,
wherever it came from** (the README's `SetTracerProvider(otel.GetTracerProvider())` passes it explicitly).
- **Why:** the stand-in can start forwarding to a provider installed later, so it builds a span per call while
  nothing records - 3 allocations per span against at most 1 for the no-op (`TestTracing_ResolveTracerProvider`),
  and sequel opens one per query, transaction and batch, which is most of the cost.
- **A stand-in injected before the host installed its SDK forwards to it by Startup,** so the resolve reads the
  global for it as well, and an installed SDK wins.
- **The cost:** a tracer installed after Startup is never reached (the stand-in would have forwarded to it). The
  public docs tell hosts to install it first; a host that truly needs late binding wraps the global in its own type.
- **The stand-in is matched by OTel's internal type name, which fails safe.** Do not match it by a pointer
  captured at package init: a tracer another package's `init` installed before this one's would be captured as
  "the default" and replaced by the no-op, silently. A renamed type only fails to match, keeping the stand-in.
  `TestTracing_OTelStandInIsRecognized` catches a rename at upgrade; it reads the process-global provider, so no
  engine-package test may install one.

Under the no-op tracer every site below is free.

**Two span sites, persisted across replicas via the `trace_parent` column.** A flow's trace context is
minted once and reconstructed on every step dispatch (which may land on any replica), so it must survive
in the database - hence `trace_parent` is a **first-class dwarf-owned column** (the honest asymmetry vs.
metrics: spans need cross-replica continuity, metrics don't).

- **Root "workflow" span at `Create`** (`mintWorkflowSpan`, called from `createWithGraph`, and by `Fork` for
  its new root flow). The span is created, `End()`ed immediately, and its W3C context serialized into the
  flow's `trace_parent` column (`extractTraceParent`). Top-level `Create`/`Continue` and `Fork` mint it
  **detached** (`trace.ContextWithSpan(ctx, nil)` strips any ambient request span) so each flow - each
  `Continue` turn and each fork - roots its own fresh trace rather than nesting under the request that created it.
- **Per-step span in `processStep`**, named by the task. The stored `trace_parent` is reconstructed
  (`injectTraceParent`) as the parent, the span is started with `workflow.id` and `workflow.name`
  attributes, and the span's context is **placed on the `ExecuteTask`'s ctx** so the task's own
  downstream spans nest under it automatically. The span records the dispatch error
  (`recordSpanError` → `RecordError`+`SetStatus(codes.Error)`) when the executor returns one.

**Telemetry carries the token-free correlation id, never the flowKey.** `workflow.id` is
`keys.CorrelationID(shard, hour, flowID)` = `"{shard}-{hour}-{flowID}"`, the flowKey with its token omitted.
The flowKey's last segment is a random token that is a *bearer write-capability* (`Resume`/`Terminate`/`Fork`/… gate only on
`flow_id`+`flow_token`+`created_hour`), and a trace backend is typically readable far more broadly than the workflow
data - so stamping the key onto every span would hand a write capability for every traced flow to every
trace reader. The correlation id uniquely identifies the flow ({shard} disambiguates the per-shard
sequential id) for grouping/pivoting/log-join, but grants nothing. The same rule governs logs and metric
labels: the token appears only on the task carrier (`flow.SetFlowKey`, trusted task code) and as an
in-memory waiter-match key (`signalStop`, never leaves the process). No log line emits a
flow key at all. Any new span/log/metric that names a flow must use `keys.CorrelationID`, never the raw key.
Pinned by `TestTelemetry_CarriesNoKeyToken`, which runs the main paths at debug level with a recording tracer and
meter and fails on any flow or step token in them.

**The lists surface the flow's trace id.** `FlowSummary.TraceID` is the 32-hex W3C trace-id parsed from the
`trace_parent` column (`traceIDFromParent`), empty when no tracer was configured. It is a **token-free
correlation value** (like `keys.CorrelationID`, not a capability), safe to surface so an operator can pivot from
a listed flow to its trace backend - consistent with the trace-read < data-read privilege boundary above. It is
*not* the OTEL span attribute (`workflow.id` stays the `{shard}-{hour}-{flowID}` correlation id); it is a distinct,
read-only observability field on the list projection.

**No correlationID→key lookup operation, by design.** The correlation id is deliberately *not* a valid engine
key (no operation accepts it), and the engine offers **no** operation dedicated to resolving it back to a key -
one reachable by less than list access would be a capability-minting oracle, re-leaking through the back door
exactly what dropping the token from telemetry closes (a trace reader, or any service that can reach the engine,
could turn the id into write access). The one route from a correlation id to its key is the lists: the id is a
prefix of the key, so `Query.Search` finds the flow (the recipe and why it matches no other flow are in
`internal/keys/CLAUDE.md`). That grants nothing, because the lists already return every key they match to
whoever may call them - which is why a host gates them as write access - so the trace-read < data-read <
DB-read privilege boundary holds: a trace reader without list access still gains no key. Outside the engine, the
host's own store of the keys it minted at `Create`, or database break-glass (`SELECT flow_token …`, already the
top privilege tier), also resolve it. Do not add an operation that accepts a correlation id: it would be gated on
less than the lists, or it would be the lists again.

**Subgraphs nest, they don't flatten.** A subgraph gets its **own** "workflow" span parented to the
**caller step's span**, not the parent flow's root - so the trace reads
`workflow → caller-step → workflow(subgraph) → subgraph-steps`, mirroring the call structure. The
mechanism: when a task arms `flow.Subgraph` and `processStep` creates the child flow, the caller step's
span is still live on `taskCtx`, so the engine extracts its context (`extractTraceParent(taskCtx)`) and
hands it to `createSubgraphFlow` → `createWithGraph` as the `parentTraceParent`; `mintWorkflowSpan` then
parents the subgraph's "workflow" span under it (rather than minting detached). Span IDs are fixed at
`Start`, so it does not matter that the caller span (and the subgraph "workflow" span) have already ended
by the time the subgraph's steps dispatch later - the children simply reference the recorded parent span
ID. `createSubgraphFlow` does not read the parent flow's `trace_parent` column (it uses the live caller span
instead); the parent's baggage is passed into the child's INSERT.

**Reentrancy → one span per dispatch.** The per-step span is created inside each `processStep` call, so a
step that yields (`flow.Subgraph`/`flow.Interrupt`) and later re-dispatches produces **two** spans - one
per real execution attempt, each capturing that attempt's queue wait and body. This is intentional.

`TestTracing_SpansEmittedOnRun` pins all of the above (root detached, steps parented to root, subgraph
"workflow" parented to the caller step, subgraph step parented to the subgraph span, two `runInner` spans
for the yield+resume) using the trace SDK's in-memory `tracetest.SpanRecorder`. Test-only caveat: the
**last** step of the awaited flow is the one whose completion wakes `Await`, and its span ends in a
`defer` that fires just after that wake on the worker goroutine - so a synchronous `sr.Ended()` read right
after `Run` returns may miss it. The fixture keeps a trailing task last and asserts only on spans that
are deterministically flushed by then. Not an engine concern: a real exporter keeps flushing after
`Await` returns.

## Data Retention

**A closed root leaves the live tables about a minute after it closes** (`archiveGrace`, a minimum; fast archiving's
1 s idle wait adds up to that on top): the janitor moves its whole tree into today's archive day tables, and retention drops
whole days (see "The archive" below). A flow that has not closed - running, sleeping, interrupted for a human - stays
in the live tables for as long as it takes, so nothing reaps a row a `Resume` could still revive. The read API reads an
archived flow as it read it live ("Reading an archived flow" below), and `Fork` clones an archived source; `ListClosed`
lists it. **Retention counts from archiving, not from the
end**: a tree archived late - after an outage, say - is kept its full retention from then. A tree still live when
its hypothetical filing day (close plus archive grace) passes retention is instead eligible for deletion.

**Do not shorten `archiveGrace` to cut the archive's WAL**: a shorter grace logs less, but the janitor then deletes from
pages the hot path still writes, at a cost in CPU, and 1 min measured best on both CPU and throughput
(`internal/janitor/CLAUDE.md`, "Fast archiving"). The grace is also the window in which a disposable flow's outcome stays readable.

Deleting without archiving is either operator-driven (`Delete`, `Purge`) or an explicit author opt-in
(`DeleteOnCompletion`): a flow whose output and history are not needed. `Delete` reaches both sides; `Purge` reads
only the archive (`purge.go`). **Neither deletes a row in the call, on either side: each only marks** (user). A live
root is stamped; an archived root is marked in its day (`markArchived`: `unpark_after_ms=1` on the day's root, a
statement per `purgeChunk` roots), which hides the whole tree from every read at once and counts it removed, and the
janitor's archive deletion sweep deletes it (`internal/janitor/CLAUDE.md`). So a call sizes nothing, takes no lock
past its statement, and has no deadline of its own; the cost is that the storage is released when the sweep comes to
it - after the marked trees before it, a large one deleted one at a time. `dwarf_archive_deletions_pending` counts the
marked trees a sweep found and could not delete; a retained day it could not read is logged.

**On the live side, deletion is deferred: mark, then reap.** No path deletes live rows inline. `DeleteOnCompletion`,
`Delete` and expiration **stamp `unpark_after_ms`** on the target **root** flow (`0`=keep; `>0`, with no stop bit in
`parked`, = reap at `updated_at + unpark_after_ms`); the janitor's deletion jobs later remove the whole tree, keyed
on `root_flow_id`: fast deletion in one transaction with other small trees, or sweep deletion, for a tree larger than
a batch, in chunks with the root last (`internal/janitor/CLAUDE.md`). A retention of 0 and live retention stamp such a tree before its first chunk.
Only a closed root is ever stamped, so no rows are deleted where a lifecycle op could interleave
(see "Deletion race gate" below), and a disposable flow's **outcome is observable** during its grace window.

- **`FlowOptions.DeleteOnCompletion`** - the author declares a flow fire-and-forget (durable-execution jobs whose
  output and history are not needed). On success `completeFlow` stamps `unpark_after_ms = deletionGrace` (hardcoded
  **1 min**; a per-flow duration would be retention policy, out of scope) **in the same transaction** that marks the
  flow `completed`. An *event* trigger on success, not a clock: `failed`/`terminated`/`cancelled`/`interrupted` flows
  are **never**
  scheduled (a failed disposable job is exactly the one to keep as a `Fork` source). Root-only (`surgraph_flow_id=0`),
  not inherited by children (the deletion sweeps descendants via `root_flow_id`). During the grace window the flow stays
  `completed` and its **outcome is observable**: `Snapshot`/`Await`/`Run` return the completed `FlowOutcome` - this is
  how a caller learns a disposable flow's result, since there is no stop callback. It is nonetheless *logically*
  gone: excluded from the lists, and `History` 404s (the full step detail is what the flow is discarding). After the
  window the janitor removes it and reads 404. (`Snapshot`/`Await` deliberately serve the outcome rather than 404 - a
  hard-immediate-404 for a redaction-critical `Delete` is a deferred sub-decision.)

For operator-driven removal:

Both remove **only closed flows**. An open flow is the caller's to `Terminate` first: deleting it would hide a
terminate inside a delete, and nothing either operation does can then race a `Resume`.

- **A `Delete` of a root being terminated asks for its deletion once it closes** (`deleteFlow`): the
  delete-once-stopped bit beside its terminate bit, guarded on the bit it adds, so a repeat matches no row and is a
  nil no-op, and a root that closed meanwhile takes a closed root's deletion below. The root's closing write stamps it
  (`closedUnpark`), so a terminating tree is deleted, not archived, once it stops. Any other open root is a 409: a
  flow that is only cancelling may recover and never close. Pinned by `TestTerminating_TheOperationsOnAStoppingRoot`
  and `TestTerminateDrain_StepsClosingAfterTheMark`'s `deleted_once_stopped`.
- **`Delete(flowKey)`** authenticates the key and rejects a child (400) or an open root not being terminated (409). It
  then locks the live
  root (`lockFlowRows`, waiting rather than skipping a held root) and **decides on the locked row**, since a
  publication or the live copy's cleanup can run between the checks and the lock: an unstamped root is stamped
  (`unpark_after_ms=1`) with its archive attempt cleared, abandoning a staged copy in progress; a root in
  DeleteOnCompletion's grace is made due at once; a stamped root with no attempt is being deleted already; a published
  root - stamped with its attempt - has its archive copy marked on the attempt's day and its attempt cleared, live root
  then archive root, publication's order. A dropped day ends that transaction, and a guarded follow-up clears the
  attempt: a dropped day is never made again. The counts feed `dwarf_flows_removed` for the appropriate side.
  A root not locked has left the live tables, so the archive lookup (`deleteArchivedFlow`) authenticates the archived
  row and rejects a child's key before marking the root. A missing, hidden or already marked archived tree is a 404.
  Root locking serializes these operations with Fork; the attempt's rule is in `internal/janitor/CLAUDE.md`. The API
  race tests are `TestArchiving_DeleteOfATreeArchivedMeanwhileDeletesItThere` and `TestPublished_ADeleteRacing*`.
- **`Purge(Query)`** (`purge.go`) needs `Limit` (at most `maxListLimit`) and both window bounds, and removes what
  `ListClosed` lists for the query, oldest archived first, at most `Limit` roots: the internal ascending
  `listArchived` (so its window is on `archived_at`, cut and capped as there), each root marked in the day its branch
  read it from, at most `purgeChunk` (2,000, `database.MaxListIDs`) roots a statement, one bound list.
  **It reads only the archive**, as `ListClosed` does: a root closed in the last minute
  is left for a later call, and `Delete` removes one by key. It returns `(removed, done)`: `done` when the archive
  had fewer than `Limit` and every root taken was removed - one a racing `Delete` took first was not. A
  `Query.Status` that is not closed, and `IncludeSubgraphs`, are a 400. Its turns record `op=purge` once per stage
  per shard (the read, the marks), not once per shard: one turn across the stages would hold a shard's turn while
  the call merges the other shards. Pinned by `TestPurge_OldestArchivedFirstAndOnlyTheArchive`.

**Removing closed trees is the janitors'** (below; the mechanics in `internal/janitor/CLAUDE.md`). Three things stay
the engine's:

- **`dwarf_flows_removed`**, recorded once per shard per Purge call from the roots its statements marked, what
  committed before a failure included (`TestJanitorContract_APartialPurgeCountsWhatItRemoved`), and per Delete.
- **Two invariants cross the boundary.** Fork's `lockRows` must keep conflicting with the janitor's root lock (see
  `lockRows`), and `maxListLimit` must stay above a janitor batch (`TestList_TheLimitIsAboveAJanitorBatch`).
- **The `TestJanitorContract_*` tests** pin what the engine relies on: the readings forgotten at a restart and a failed
  Startup, every sweep kind reported from the start, and no turn taken on a shard this replica only reads.

**The janitors** are `internal/janitor`, one per shard for the run, each running its jobs on goroutines of their own
while this replica dispatches the shard; their mechanics are in `internal/janitor/CLAUDE.md`. The engine holds the
wiring (`janitor.go`):

- **Built with the shard's actors** (`buildActors`) **and started in `initRuntime`** (`startJanitors`, before
  Startup returns, so a dispatched shard's janitor - and the archive gauges its job reports - is active from the
  start), and active where this replica dispatches. **`applyRole` resumes and pauses them** with the doorbell's gate and the piston's idle mode. Each
  reads its residue class from its `database.Shard`, where the shard's Sonar publishes it, as the piston does.
  The drain cancels them all before the workers (see "Shutdown ordering").
- **A batch's turn is a common turn** (`WaitTurn`), dispatch's band, taken fresh on its shard for each batch.
- **The jobs are built from the engine's fields** (`addJanitorJobs`: archive retention; the fast archiving jobs, each
  with sweep archiving behind it, and the large-tree archiving jobs into the shard's archive; the fast deletion jobs,
  each with sweep deletion behind it; live retention; the archive deletion sweep; the stops job; the wake job), at Startup. Archive retention is added first because a drain runs the jobs in
  the order they were added: fast archiving archives only once tomorrow is whole, and in a test of short days with
  Manual janitors, nothing else makes the days ahead. Tests change those fields on a running engine, so a drain
  (`drainEach`, behind `drainJanitors` and `drainJanitorKinds`) rebuilds the jobs - adding new ones under the same
  names, which replace the old - when the settings differ from the ones they were built with (`janitorJobsBuilt`).
  The archive grace is one of them: a test that lists or purges what it just closed sets it to 0, before Startup from
  outside package engine (`accessors.SetArchiveGrace`), and a drain takes it up
  (`TestJanitor_ASettingChangedMidRunReachesTheJobs`).
- **The recovery repairs are three more of its jobs** (`addRecoveryJobs`, `wedge.go`: `lease_recovery`,
  `orphan_repair`, `wedge_sweep`, each a `janitor.NewRecovery` running the engine's pass on the shard; see "Background
  Recovery"). They are added once, with the shard's actors, and the rebuild above leaves them alone.
- **Two fast jobs of each kind and two large-tree archiving jobs, one of each on SQLite** (`fastArchivingJobs`,
  `fastDeletionJobs`, `largeArchivingJobs`, `fastJobs`; user): each takes its share of the shard's roots, a fast job
  with a sweep of its own, all named by the share (`janitor.ShareName`: `fast_archiving_1`, `sweep_archiving_1`,
  `large_archiving_1`). A shard has at most two dispatchers, so the jobs, not the replicas, sustain its archiving, and
  one replica alone must keep up. SQLite's single writer gains nothing from a second job. How the share divides the
  roots is the janitor's (`internal/janitor/CLAUDE.md`, "Shares"). A test reading a gauge that has a series per job
  reads them all (`gaugeOver`). Pinned by `TestJanitor_TheJobsOfEachKind`.
- **The engine reads only `JobAges`** (`dwarf_janitor_progress_age_seconds`), gated on dispatching like every
  janitor gauge. The archive lag is the fast archiving jobs' own, the attempt gauge the large-tree archiving jobs', the
  held-root and sweep gauges the sweep jobs', each under its `kind`, and each archiving job reports its series of the failing gauge;
  each job's series is labelled by job; the archive deletion gauges are the archive deletion sweep's. **Every walk of the live tables is the
  janitor's**, and expiration is the janitor's expiration job, running the engine's pass (`expirePass`). `sweepOverdue` (30 s) is the
  window of every sweep behind a fast job: a test that wants a sweep to take what its fast job passed sets it to 0
  before its first drain, since a change rebuilds the jobs and starts the fast jobs over.
- **Tests:** `drainJanitors` runs the janitors' jobs until they make no progress, expiration
  included when the engine's `flowExpiration` is on (the settings carry it, so a test turning it on mid-run gets the job
  at its next drain); a test of the pass alone calls `expirePass` with the position it wants. The drain runs the
  recovery jobs too, each at most once an interval: a completed pass is progress, so the drain that runs them takes
  every job round once more, and a test reading what one failing round left (a failure episode) drains once before it
  arms its fault. **Do not shorten `recoveryInterval` below a drain's round in a test that drains**: every round then
  finds the interval passed, every recovery pass is progress, and the drain never returns. A test of one repair runs its pass on the shard it forged - `recoverOrphanedFlows`,
  `alarmStrandedFlows`, a park detector, or `recoverLeases`, lease recovery's pass on every dispatched shard.
  **A test that pins what some jobs do drains those alone** (`drainJanitorKinds`, the janitor's job kinds, every share
  of one included; `enginetest.AwaitDrainedKinds` from outside the package): a Terminate's drain with `JobStops`, so a
  repair job running in the same drain cannot close a tree the stops job left, and a drain that must delete without
  archiving with the deletion jobs and archive retention (`drainHoldingArchiving`). A drain of some kinds settles
  among them only: a job outside them that would feed them runs no round.
  `janitorManual` starts no job goroutine, so a test decides when the jobs run: **test mode's default**
  (`NewEngineUnderTest`), since jobs polling every second from Startup race any test that holds a due tree in the
  live tables for a moment (a Delete then a Fork expecting 409, a root backdated past the grace); the suite was
  written against background removal whose first pass came 15 s in. It holds the recovery jobs too, so no background
  pass races a test that forges a shape a repair would take. A test of the background running sets it false
  (`shortenDeletion` with a short interval, the `TestJanitor_*` lifecycle tests), and `janitorIdle` shortens the
  idle wait. A test blocks a real batch, holding its turn, at `diagnostics.CheckpointJanitorBatchTurn` - bare, or one job's by its name - and one inside
  its transaction, holding a connection, at `diagnostics.CheckpointReapBatchLocked`.

**The tree delete is unconditional on descendant status, deliberately** - do not 409 on a `running` subgraph
descendant. The deferred path stamps only the root (whose own status is 409-guarded, so an open root is never
stamped) and the janitor deletes the whole `root_flow_id` tree; why the one open descendant such a tree can hold, an
orphaned child, is safe to delete is in `internal/janitor/CLAUDE.md`, "Fast deletion". The stamped roots are walked
through `idx_dwarf_flows_unpark` (`internal/migrations/CLAUDE.md`). (`deletionGrace` is an Engine field, not a constant,
only so a test can shorten it. In test mode the janitors are Manual, so engine-package tests force the deletion with a
drain (`drainJanitors`), and a test of the background removal sets `janitorManual` false with a short `janitorIdle`
(`shortenDeletion`); fixtures verify the observable public contract via the lists/`History`/`Snapshot`.)

**Deletion race gate.** Because deletion is an *orthogonal column*, not a status, the invariant that keeps a
deletion from racing a lifecycle op is **a deletion stamp ⟹ terminal status** (`unpark_after_ms > 0` with no stop
bit in `parked`: on an open root asked to stop, the column is when the janitor's work on it is due), and the janitor
reaps only terminal-rooted trees. Every stamp holds it by stamping only a closed root: DeleteOnCompletion stamps the
root it completes, the closing write of a root asked to delete once stopped (by expiration, or a Delete of a
terminating root) stamps it as it closes, and `Delete` stamps no open root. A closed
flow never changes status again, so a live deletion stamp never coexists with a resumable flow.

**`Resume` tests the terminate bit under the root's lock, against `Terminate`.** Terminate's mark leaves an interrupted
root `interrupted`, so a status gate alone would resume a tree being terminated: Resume's read 409s a root already
marked ("flow is being terminated"), and a mark landing between that read and the transaction is caught by the
wake's root lock (`wakeChain`'s `rootWhere`: `status='interrupted'` and the bit clear), whose zero-row match rolls the
transaction back with a 409, its step writes with it. The lock is taken after the chain's step writes, keeping
Resume's steps-first order (shared with `handleInterrupt`). The same lock catches a tree a closing write ended since
the read. This gate is distinct from the `→running` chain-flow update, which legitimately matches 0 rows when a
*sibling* interrupt still holds the flow (fan-out resume-one-at-a-time), so it cannot serve as the race gate. Pinned
by `TestResumeLosesToTerminate_Deterministic` (Resume held between its read and its transaction while the mark lands)
and `TestTerminating_TheOperationsOnAStoppingRoot`.

**Reads/derivations of a flow stamped for deletion.** `Snapshot`/`Await` serve the outcome (the observability win);
The lists and `History` exclude it; `Continue` and `Fork` **409** (each names a specific doomed flow); `Resume` 409s and `Terminate` is a nil no-op
(terminal); `Delete` is idempotent-success.

Both share filter clauses with the lists. The `Query.StoppedTaskName` filter joins `dwarf_steps` and matches the `task_name`
of the step the flow stopped at, so it matches no running flow. `Query.FromTime`/`ToTime` filter `f.updated_at` on the live side and `f.archived_at` on the archive's,
bound as text (`timeConditions`). `Query.FairnessKey` filters on the
engine-native `f.fairness_key` (the host typically sets it to the tenant, so "list tenant X" is "list
`fairness_key = X`"); `Query.Priority` narrows to one scheduling band. Empty key / zero priority disable their
filters. The engine models no tenant concept of its own.

### The archive (`archive.go`, `internal/archiver`)

Each shard keeps a pair of archive tables per UTC day (the mechanism and its traps are in
`internal/archiver/CLAUDE.md`). The engine's side:

- **`SetRetention(days)`, construction-time, default 30.** A day is dropped once it ended `days` days ago. **0 keeps
  no archive**: closed roots are deleted rather than archived, and every day before today is dropped, but the tables of
  today and the days ahead are still made - nothing writes them - so the shape of a shard does not depend on the setting. Keeping it indefinitely is a large number of days,
  never a sentinel. Any replica's pass may drop a day, so the smallest retention in the fleet wins.
- **Staged archival is on past 256k rows or 128 MiB of payload** (`reapStageRows`, `reapStageBytes`, no setter;
  user): such a tree is copied into the archive a batch at a time (the protocol is `internal/janitor/CLAUDE.md`'s),
  and a smaller one moves whole. **A batch is 500 roots, 4,000 rows or 16 MiB** (`reapBatch`, `reapBatchRows`,
  `reapBatchBytes`; why that size: `internal/janitor/CLAUDE.md`, "The batch"); a tree past a batch but
  under the staging threshold moves alone, in one longer transaction - on PostgreSQL and SQLite only: SQL Server,
  MySQL and MariaDB stage every tree past a batch, since a whole move there locks the live tables
  (`addJanitorJobs`; `internal/janitor/CLAUDE.md`, "The move"). `setStageRows`/`setStageBytes` replace the
  thresholds for the rig and the staging-on suites (below). The reads around a copy need nothing of their own: it is
  invisible until published, and a published tree is read from the archive
  (`TestStaged_ATreeArchivedInStagesReadsAsOne`).
- **`SetFlowExpiration(d)`, construction-time, default off** (`expiration.go`): a root still `running` or `interrupted`
  `d` after its creation is asked to terminate and to be deleted once it closes, with a fixed reason
  (`expirationReason`): its terminate and delete-once-stopped bits set together (`expireRoot`), so the tree drains as
  a Terminate's does and is **deleted, not archived** (user) - its closing write stamps it for deletion, due at once,
  and the deletion jobs delete the tree, mostly sweep deletion, within its window: an expired root is old, so it is
  behind its fast deletion job's position once any newer root of its share has been stamped since the resume, as well
  as when it is larger than a batch. **The delete bit goes on with the terminate bit, never in a write after the
  close:** a closed root left unstamped for a moment - a crash between the two, or fast archiving at a short grace -
  would be archived instead. A root a caller already terminated takes the delete bit too, and keeps the caller's
  reason (the mark's `CASE`, assigned before `parked`: MySQL evaluates `SET` left to right). Until the deletion,
  `Snapshot` and `Await` report the terminated outcome; the lists and `History` leave the tree out once it is stamped,
as for any marked tree. **The pass reads no index of its own: it walks the primary key oldest first** and stops at
  the first row that has not expired, which works because `flow_id` follows creation order and every flow row's
  `created_at` is the column default - Fork writes none on a flow (it lists its columns), and `Continue` is a Create.
  Keep it so: a flow insert that copied an older `created_at` would sit past a young row and never expire. **Do not
  add a `(status, created_at)` index for it**: one more index entry, and its WAL, on every flow insert and every
  flow-row update (none is HOT, since nearly every one sets the indexed `updated_at`). The walk passes over closed flows waiting for archiving and subgraph children (ended with their
  root), a page (`expirePage`, 256) at a time. It is the janitor's expiration job's pass (`internal/janitor/CLAUDE.md`),
  every hour or every half of the expiration when that is shorter, at least a minute apart (user), per shard on its
  dispatchers, on the job's turn;
  **its time budget** (`expireBudget`, 30 s, checked before every page after the first and every mark after
  the first, so a pass always progresses) is what keeps a first-time backlog - expiration turned on over months of
  abandoned flows, thousands of marks - from holding the turn unbounded: the rest waits for the next pass,
  which logs once per pass that hits it, and reports progress, so the job runs the next at once on a turn of its own.
  **The budget binds a pass that marks nothing**, and **each pass resumes where the shard's
  last one stopped** (the job's position, in memory, forgotten on a restart or a resume): a prefix of closed flows held
  in the live tables (an archive outage) longer than one budget would otherwise either hold the turn unbounded
  or, walked from the oldest every pass, cost each pass its whole budget and never reach an expired root behind it. A
  stop before a root leaves the position just short of it, never past the rest of its page. A walk that reaches a row
  that has not expired, or a short page, has swept the shard; the next pass starts from the oldest again. `dwarf_flows_expired` counts
  the roots whose mark set a bit (`marked`), so two dispatchers meeting on a root count it once; every
  dispatcher of a shard walks the same rows, which a duplicate mark makes harmless (the later one matches nothing),
  and the budget counts attempts, so a dispatcher losing every race to a peer is still cut off. **A root already
  carrying both bits is passed over by the page read** (`expiredPage`): marked by an earlier pass and still draining,
  its mark would match nothing, for a transaction of its own, every sweep until it closes. **A root that fails to be
  marked is logged, counted (`dwarf_flows_expire_failed`, attempts, not under a cancelled ctx) and passed over**,
  never ends the pass, and is retried by the next sweep: a root failing every time would otherwise stop expiration on
  the shard for good. **The first pass runs as the janitor resumes**, not an
  interval in, for archive retention's reason: a replica living shorter than the interval would never expire anything.
  Pinned by `engine/expiration_test.go` (the marked roots, their drain and their deletion in
  `TestExpiration_TerminatesTheOldOpenRoots`, a root counted once in `TestExpiration_TheMarkCountsARootOnce`, the pass
  at a resume in `TestExpiration_TheJobPassesAsItsJanitorResumes`).
- **Startup does not serve before today's tables exist on every shard**, whatever the retention (`startArchives`, right after the shards
  open and before the fleet join, so a failure has only the shards to close), and those of the days ahead. It
  takes no turn: no worker exists yet. The same pass brings the retained days up to the archive migrations
  (`MigrateDays`; why, and a failing day failing Startup: `internal/archiver/CLAUDE.md`). Startup costs one `Migrate`
  per retained day per shard, which is what keeps the default retention at 30 days.
- **The janitor's archive retention keeps the days of a shard this replica dispatches** - today's and the days
  ahead made, the expired ones dropped - as its janitor resumes and then every pass interval (`janitor.PassInterval`;
  the pace, the first pass and the turn it holds are in `internal/janitor/CLAUDE.md`, "Archive retention"). The
  engine's loop (`archiveLoop`, `refreshArchives`) makes one catalog read (`Refresh`) per pass interval on each shard
  this replica only reads, since the locates there need the days that exist, and a reader's record would otherwise
  date from its Startup.
- **A drain can wait up to 15 seconds for a day being made.** sequel's `Migrate` stops on its context, but marking a
  file complete and giving up its lock are not stopped by it, so a `Shutdown` landing in archive retention's `ensure`
  waits that long, plus whatever the driver takes to give up the statement in flight (on MySQL and SQL Server it need
  not stop at once, `internal/database/CLAUDE.md`). The wait falls in the janitors' stop, before the workers drain, so the workers keep
  dispatching through it. Accepted: a day is made once a day per shard, in milliseconds. The cancel stops the pass
  between statements everywhere else. The `Shutdown` godoc says so; do not wrap the migration in a goroutine to escape
  the wait, since the abandoned migration would then run against a pool the drain is closing.
- **`PurgeBefore(t)` drops every day before t's on every shard, whatever the retention**, through one operation turn
  per shard; a 503 for a shard with no archive in the run its set came from (a call straddling a restart that
  changed the shards), and a 400 for a t after today: a dropped day is never made again (`internal/archiver/CLAUDE.md`),
  and only the oldest days go, so it leaves no gaps.
- **The archive's day, grace and staging thresholds have construction-time setters, for the benchmark and tests
  only** (`setArchiveDay`, `setArchiveGrace`, `setStageRows`, `setStageBytes`, each a 400 on a bad value and a 409
  after Startup). The bench reaches them through `internal/accessors`, since the engine's test seams are inert in a
  bench binary, and sets them from its `DWARF_TESTING_*` environment (`bench/CLAUDE.md`); **the engine reads no
  environment.** A day of minutes (whole seconds, at least 1s) is the only way to see rollover and retention under
  load in one run; the grace (at least 0) lets a run archive within its window or hold closed flows live longer; the
  staging thresholds (whole rows and payload bytes, at least 0; rows start staging, bytes add a threshold beside
  them) stage large trees, and `NewEngineUnderTest` reads `DWARF_TESTING_STAGE_ROWS`/`_BYTES` for the suites run
  with staging on. Engine tests set `archiveDayOverride`, `archiveGrace`, `reapStageRows` and `reapStageBytes`.
- **Reading an archived flow** (`queryLiveOrArchive`, `archive.go`). Only the read API reads the archive - `Snapshot`,
  `Fingerprint` (and so `Await`/`Poll`/`Run`, which build their outcome with `Snapshot`), `History`, `Step` and
  `Continue`'s source; dispatch and every write path never do, a moved tree being answered there by the zero-row
  guards they already have. Beside them, `Fork` clones an archived source (below), `Delete` and `Purge` delete there
  (`purge.go`), and `Resume`, `Terminate` and `Cancel`, when their live read misses, read the flow's status from its
  day (`archivedFlowRow`) and give the answer any closed flow gets - 409, nil, nil - a subgraph child's key still a
  400 (`TestLifecycle_AnArchivedFlowAnswersAsAClosedOne`). Every read is written once against a `flowTables` pair, run on the live tables and then,
  when the flow is not there, on the day `LocateFlow` names.
  - **A read of several statements closes with a primary-key read of the flow's row** (`queryLiveOrArchive`'s `readClosing`). A tree moves
    in one transaction and each plain statement sees only what had committed when it began, so the row still there
    means every statement saw the tree on that side; the row gone discards the pass, an error included - an anchor
    read after the move is unresolvable, which is the move and not a fault. A read of one statement (`Snapshot`,
    `Continue`) needs none. Do not detect the straddle per operation (a step count, a re-read of the step): the one
    closing read is what keeps it out of every read.
  - **A read that must not return part of a tree closes on its root too** (`closeTree`, `liveFlowStanding`: `History`,
    `Step`): on the live side the pass is discarded when the root is gone, or stamped and due. A large tree is deleted
    in chunks, and a chunk starts only once the stamp is due, so a read overlapping one fails the check, misses on the
    archive, and is a 404 rather than part of a tree. A DeleteOnCompletion root inside its grace is not due, so `Step`
    serves its steps through the grace. **`Fingerprint` closes on its own row** (`closeFlow`): it tracks change, a
    deletion is one, and it must answer as `Snapshot` does, which serves the root until it goes. Pinned by
    `TestChunkedDeletion_APartlyDeletedTreeReadsAsDeleted` and `TestChunkedDeletion_StepServesThroughTheGrace`.
  - **`Summary` and the lists test the tree's stamp, the root's, not the flow's** (`treeUnstamped`): a child of a
    stamped tree, or of a root that is gone, is not shown, so a tree under deletion leaves every list in the commit
    that stamps it.
  - **Neither pass runs in a transaction.** On MySQL a transaction's plain reads share its first read's snapshot,
    which breaks the argument above, and on SQLite's shared cache a read transaction keeps each table's lock until it
    ends, which cycles with the janitor's move. A read must have no side effect and tolerate rows vanishing, since it
    may run on both sides.
  - **Every read of the archive closes on the visibility rule** (`archiveFlowVisible`, `archiver.VisibleSQL`), one of
    one statement included: an archived flow is there only if its root is in the same day and unmarked. A staged copy
    not published, or one a Delete abandoned, has children in a day without their root; a tree marked for deletion is
    hidden from the mark on. So a tree removed from its day mid-read is a 404 rather than what the read gathered by
    then: `Delete` and `Purge` remove or mark single trees in a day, and retention drops whole days. A missing table
    there (`sequel.IsUndefinedTableError`: a day dropped since the locate, or a directory row outliving its day, which
    the locate returns unchecked) is a 404. Any other error is returned. Fork of a marked tree is a 404 too: it is
    deleted. Pinned by `TestArchiveVisibility_*`.
  - **A live root stamped with an archive attempt is published** (`publicationColumn`): every stamp but a publication
    clears the attempt (`internal/janitor/CLAUDE.md`). Its live copy is being deleted, so Step, Summary, History and the
    lists read the archive's copy, Snapshot serves the live root until it goes, and Fork and Continue take the
    archive's copy as their source. Continue and Fork read this disposition with the status/stamp in one statement;
    a follow-up lookup can lose the live row to cleanup and misclassify a published source as deleted. `Delete` uses
    the locked mutation described above. Pinned by `TestPublished_*`.
  - **An archived flow that has not closed is a 500 from `Snapshot`**: only a bug leaves one, and reported as running
    it would hold an `Await` until its deadline. An interrupted flow is never archived, so `Snapshot`'s interrupted
    branch reads the live tables only.
  - **The latch detector reads only the live tables.** It settles a key naming no row as unresolved, and the woken
    caller's `Snapshot` finds the outcome in the archive. Do not add the archive to the sweep.
  - **State refs resolve from the table the step was read from** (`inspectStateRefs`): an anchor never crosses a
    flow, so it is in the same day. The ref cache is keyed by step id, which the move keeps, so a cached anchor stays
    right.
  - **Fork reads its source from either side and writes the fork into the live tables** (`forkFrom`, once per
    side). Each pass is one transaction that opens by locking the source root - named by the step key's flow, in
    that side's flows table - and reads the source only under the lock (`forkSource`). The janitor locks a root
    before it moves its tree, so a root the live pass locked stays live for the whole fork; a live pass that locks
    nothing (`errForkSourceNotHere`) means the tree is archived or never existed, and the archive pass forks from
    the day. An archived root is locked in its day's table: a `touch` flip on SQLite and SQL Server, and on
    PostgreSQL a `FOR NO KEY UPDATE` that marks the row too, clearing its page's all-frozen bit in a table set to
    freeze early - a small cost a Fork of an archived source pays. **The lock tests the root's status and deletion
    mark itself** (`AND status IN (terminal) AND unpark_after_ms=0` on the locked row): on MySQL a plain read after
    it sees the snapshot taken when the lock statement began, before a Delete that committed while it waited, so a
    post-lock check would miss it. A root that has not closed is never locked, so a refused Fork crosses no lock order
    with a Terminate's mark. The fork's root span is minted once across the two passes. Fork does not use
    `queryLiveOrArchive`: its read is under a lock, so it cannot straddle the move, and it is a write.
  Pinned by `archivedreads_test.go`: every read the same before and after the move, for every way a flow ends and for
  a subgraph child's key; `Fingerprint`, `History` and `Step` straddling the move reading one side; a parked `Await`
  getting its outcome from the archive; `Continue` from an archived flow; an open archived flow an error; a day
  dropped mid-read, a directory day dropped and a tree removed mid-read each a 404; a Fork of an archived source at
  every step (a root's, a subgraph's, through a ref, a failed branch repaired) running as it did live, one whose
  source is archived meanwhile, one reading the archived graph on a cold replica, and the janitor held off a source
  Fork has locked. And by `archivereach_test.go`: every read running continuously while trees move one at a time,
  whole and staged, with faults before and after each move's commit, trees closing meanwhile and a Delete racing the
  moves; every read returns what it did before its tree moved, or a 404 only for a deleted tree, and never finds a
  tree again once it found nothing. With two-second days it also covers trees filed far from their creation day.
- **The run's archives are published whole** (`archives`, an `atomic.Pointer`), like the role flags: a `PurgeBefore`
  straddling a Shutdown/Startup restart must read one run's set, never a map being assigned.

## Concurrency and Crash Recovery

The engine uses SQL transactions for multi-statement operations and `lease_expires` for crash recovery.

### Host-call panic isolation

The host runs **in-process**, so a panic in host code propagates straight into the engine's own goroutines - and
that is the reason to defend: with no process boundary, one buggy task handler would otherwise take down every flow
sharing the replica. Both `Host` calls are wrapped in `errors.CatchPanic` at their **call boundary** (not
only at the worker loop):

- **`ExecuteTask`** (`dispatch.go`) - the panic becomes the call's `error` and flows through the **normal
  disposition**: routed via `onError` if one exists, else `failStep`. This is the load-bearing case. The crew's
  worker loop *already* wraps its callback (and so `processStep`) in `CatchPanic` (`internal/workers/crew.go`), so
  the process never died - but that catch is too coarse: a panic there unwinds the whole `processStep` stack *past* the error routing, leaving the leased step stuck
  `running` until lease expiry (`budget + leaseMargin`), which re-dispatches and re-panics - a slow crash-loop that
  also skips the author's `onError`. Catching at the boundary turns a panic into a clean, immediate step failure
  (lease released), identical to a returned error. `errors.CatchPanic` captures the stack trace into the error for
  diagnosis.
- **`LoadGraph`** (`operations.go` at `Create`, `dispatch.go` at subgraph spawn) - converted to an error
  return. The subgraph-spawn site runs inside `processStep`, so without this it would wedge the caller step
  exactly like `ExecuteTask`; the `Create` site fails the `Create` call cleanly instead of unwinding into the
  host's own frame.

The crew's worker-loop `CatchPanic` stays as **defense-in-depth** for panics in *engine* code on the worker
path (transition evaluation, fan-in, etc.) outside any host call. **Nothing else contains a panic**: the
piston and its pipeline loops, the planner, the peer Sonars, and the engine's background loops (reconcile,
archive, janitors, recovery sweeps, backlog gauge, latch poll) run without a recover, so a panic in any of them takes down the
replica. **That is deliberate; do not add a catch there.** Those loops call no `Host` method - the only `Host` code
the engine runs is the three wrapped call sites above - so a panic in them is an engine bug, and a crash is what
gets it found and fixed; a caught-and-logged panic in a loop that retries every cycle would hide it. The one
exception is the injected observability providers: the logger's `slog.Handler` and the meter and tracer providers
are host code, and they run on those goroutines too (a Sonar's log line, a piston's histogram record, a recovery
sweep's span). A panic there is not caught either - a host that injects a panicking handler owns that crash.
`fixtures/panicflow_test.go` pins both task-panic
outcomes (no `onError` → flow `failed`; with `onError` → routed to the handler and `completed`), using a bounded
`Await` that would time out if the panic had wedged the step instead of failing it.

### Worker context (the engine lifetime)

The engine's lifetime context (`e.lifetimeCtx`) is created at Startup and cancelled only after `Shutdown` has drained
everything. The workers run on a non-cancelable copy of it, so shutdown never interrupts a step's writes; only their own
deadlines can. The backlog refresh, the archive loop, the janitors, the latch detector, the pistons and the Sonars each
run on a child of it that the drain cancels when it stops that goroutine (see "Shutdown ordering"). The cancellable,
time-bounded contexts on a worker are the `ExecuteTask` call's - `startTask` derives it from the worker's ctx, its
deadline the claim's time plus the step's `time_budget_ms`, and the crew's interrupt can cancel it (below) - and each
database call's own deadline (`internal/database/CLAUDE.md`, "A database call's
deadline"), each derived from the worker's ctx for that one call, so none is shared and none registers on anything
shared.

**The crew runs on `context.WithoutCancel(e.lifetimeCtx)`, and it must stay non-cancelable.** Since no worker
can observe the lifetime ctx's cancellation, cancelability buys the crew nothing - and it costs per QUERY: pgx
registers a `context.AfterFunc` watch on a cancelable ctx for every query, and `database/sql` gives every `Rows`
its own `WithCancel` plus an `awaitDone` goroutine (a `Tx` gets both regardless). On one shared cancelable parent
every one of those registrations, from every worker, takes that parent's mutex: a per-process serial point that
gets SLOWER with more cores. Measured on that per-step pattern (6 queries, one Tx, one task timeout; M1 Pro, 10
procs): a shared parent ran 80-92k steps/s, 2.3x slower than at 1 proc, with 44 allocs and 7 goroutines per
step; a per-worker child parent 330-450k at the same allocations; non-cancelable 1.2-2.7M at 8 allocs and 1
goroutine. On a c4a-48 at 4 shards this lock was ~10% of CPU and 74% of mutex time, at ~0.9M registrations/s
against a ~1.5M/s ceiling - inside the connection hold, since pgx watches during the query. **Do not give the
crew a cancelable ctx (per-worker children included) to "let shutdown reach the workers"**: the drain's stop
signals are the cache, the gate and `drainStop`, and a per-step deadline belongs on a per-step ctx.

**What reaches a host call in flight is the crew's interrupt** (`workers.Crew.Interrupt`, `internal/workers/CLAUDE.md`),
never a shared parent: `execute` registers the call's own cancel (`d.cancelTask`, which `startTask` always makes) with
`Job.Interruptible` just before the call, and `Settled` after it says whether the interrupt took it. Only the host
call registers - a replay and a preempted step make none - and the spawn's graph load runs on the call's deadline
alone (`context.WithoutCancel`, re-bounded): a task that answered the interrupt with `flow.Subgraph` asked for its
child, and a load the interrupt cancelled would resolve it as a failed spawn. What the interrupt leaves:
- **No call made** - the registration refused, the crew interrupting: the step goes back due at once (`releaseLease`),
  since nothing can overlap. The budget is checked before registering, so a context ended there is the budget's (a
  408), never an interrupt's; and a call registered as the interrupt lands starts on an ended context and is cut like
  any interrupted call.
- **An interrupted call that returned any error**: handed back (`handStepBack`) at its rerun time (`rerunAfterSQL`),
  counting nothing - attempt, redeliveries and changes as claimed. A host reports a cancellation in its own words,
  which the engine cannot recognise, so every error is read as one. The cost: a genuine failure landing with the
  interrupt runs again once instead of failing.
- **An interrupted call its host redelivered**: redelivered as any `Redeliver` is - counted, the run's changes kept -
  but due at the later of its backoff and its rerun time (`d.interrupted`, `redeliverAfterRerunSQL`). So a
  `Redeliver` means one thing everywhere, and the wait is only ever lengthened. **Do not hand it back uncounted**:
  that ignores the host's backoff and its count, a `Redeliver` behaving differently only at a Shutdown - which a host
  reading its own `Redeliveries()` cannot see. Pinned by `TestHandback_ARedeliverOfAnInterruptedCall` (a backoff
  shorter and one longer than the rerun time; fails with either one alone, and with the hand-back).
- **A success, or a request the task's code armed** (Retry, Goto, Sleep, Interrupt, Subgraph): recorded as without
  the interrupt.

**The hand-back never reaches `outcome` and never returns an error**: the failure classifier must not see a
cancellation, and `recoverStep` resets with no rerun time. A hand-back that does not land is lease recovery's. It is
counted in `dwarf_steps_executed` as `handed_back`. Pinned by `engine/handback_test.go`: the two handed-back errors
and a success (each fails with no hand-back, or with one due at once), the context checked after admission (fails
with it read as a spent budget), a refused registration, a Subgraph answer that is spawned (fails with the load on the
call's context), a Terminate's take-back winning over the hand-back, and contention on its write - retried until it
lands, and once the retries are spent the step left running for lease recovery (fails with the error returned, which
`recoverStep` resets due at once).

**Every database call runs under its own deadline, and a deadline firing is transient by assumption: it never fails a
step or a flow.** The call is one of a shard's three kinds - `Shard.DeadlineShort` (30 s) for a fixed amount of database
work, `Shard.DeadlineMedium` (5 min) for work that grows with one flow, `Shard.DeadlineLong` (10 min) for work that
spans flows - made from the caller's own context just before the call and cancelled as soon as it returns, the call's
error passed through `database.Deadlined` (`internal/database/CLAUDE.md`, "A database call's deadline", for the
mechanics and the cost). **The kind follows the whole transaction's work, and naming one flow by its key bounds
nothing:** a flow can be any width, depth or length. On the dispatch path the medium calls are a transition that arrives
at a fan-in (it may resolve the cohort and fold every member) or spawns a forEach (a row a branch), the arrival batch,
the direct fan-in of an empty forEach (a reduced field's list ref resolves every anchor), Retry's delete of the step's
child tree, every `failStep` (a failed flow's final state can fold a cohort or materialize a list with an anchor a
step), flow completion's final-state merge, and a ref load past one chunk of ids; classed short, each would run past
30 s at some size and be handed back forever. The interrupt chain is short: nesting is bounded, so a chain is at most 65
flows. **Every call after the claim also runs on the step's lease** (`processStep`'s lease context, its deadline
`leaseDeadline`, the cause `errLeaseLapsed`), so none outlives it: past the lease the step is lease recovery's or the
orphan repair's, and every write to it is fenced anyway. A call the lease ends is not counted as a deadline - its cause
is the lease's - and the step goes back to recovery. **The margin (`defaultLeaseMargin`, 10 min) is sized so the lease
does not depend on which calls are fixed work:** a medium call before the task (a ref load) and another after it fit
inside it, so no call renews the lease to cover itself. Do not add a renewal sized to a call's deadline: it stretched a
300 ms test lease to ten minutes and a dead worker's step waited it out (`TestFault_InterruptStaleWriteRollback`).
The cost is a crash's: a dead worker's step waits out the margin before lease recovery takes it back. Pinned by
`TestDeadline_ACallEndsWithTheLease`. A deadline means a lock
held too long, a slow or hung server, or a severed connection, all of which pass, so every path that can meet one
retries: `recoverStep` hands a running step back on a deadline as on lock contention, so a claim or a read before the
host call is offered again at the next refill (a claim cut off before it returned its generation waits out its lease
instead); a step's write goes through `persist`, which retries it in place and in the bracket, and hands the step back
once those are spent; a failure the worker has decided is written again in place (`failStepRetrying`) until the lease
runs out, so its task does not run again before the failure is stored
(`TestDeadline_AFailureWriteCutOffIsWrittenAgain`); a background job
meets it again at its next round, and an API call returns it to its caller. **Never let a deadline reach the failure
classifier:** a write that keeps hitting its deadline while the probes land is not its payload's fault, since a
probe proves only the step's own row writable and the write may wait on another - a Retry's delete of a completed
child's steps did, behind a lock the probes never met, and the healthy caller was failed
(`TestPersist_ADeadlineEveryTimeIsLeftForRecovery`). **Never let a handed-back step reopen a closed flow:**
`recoverStep`, and `releaseLease` on a drain, reset a `completed` step only while it is still advancing, since a cleared
flag means its transition or its flow's completion committed, and a later failure in the same dispatch - a commit whose
reply was lost, its retries then failing - would otherwise send a closed flow's step back to `pending`
(`TestDeadline_ALostCompletionReplyLeavesTheClosedStepClosed` for `recoverStep`, `TestPersist_ReleaseKeepsAClosedStepClosed`
for `releaseLease`). A child's completion cut off at its caller's row commits nothing, so its
step is handed back still advancing and replayed (`TestDeadline_ACompletionCutOffAtItsCallerLeavesTheChildOpen`). A ref resolution's read fails the step only for a ref the stored rows
cannot satisfy (`TestDeadline_AStateRefsDeadlineSendsTheStepBack`). The cost accepted: a payload too large to send
within its deadline is handed back and run again each time, which `dwarf_db_deadlines_exceeded` shows. A scan that keeps
running past its deadline is not transient either: it has outgrown the database, and is split into batches rather than
given longer.

### Shutdown ordering: stop taking work, then the calls in flight, then janitors, workers, archive/latch, pistons, Sonars

**Shutdown starts the stop and waits for it, bounded by its own context; the stop runs on a goroutine of its own.**
`stopRequested` is set by the first call, whose CAS starts `stop`; every call then waits on `stopped` or its ctx, and
returns ctx's error with the stop going on. Nothing bounds the stop itself: a host call that ignores its interrupt, a
`LoadGraph` that ignores its ctx or a janitor unwinding holds it, and each caller's wait still keeps its deadline. A
process that exits mid-stop has crashed, which the rerun time makes safe; one that does not finds the stop finishing on
its own, a late call's outcome recorded on shards still open. **No caller takes `lifecycleMu`**, so nothing waits
before its own bounded wait.
- **An engine starts once.** Startup refuses a started engine and one whose `stopRequested` is set (409); a failed
  Startup unwinds and can be called again. Do not support a restart in place: the per-run state Startup assigns
  (`e.metrics`, the cache, the actors) would be read by calls of the previous run, and a host restarts by building
  a new engine. Startup's per-run resets remain for a failed Startup's retry.
- **Startup holds `lifecycleMu` for its whole run, and the stop takes it only to wait Startup out**, so the stop never
  meets a half-built runtime. Holding it through the stop protects nothing: a Startup that takes it after reads
  `stopRequested` and refuses. A Startup during a stop is refused before it takes the lock: the answer is a 409 either
  way, and behind a stop a hung call holds it would wait with no deadline. **`started` is published just before the
  crew starts**, after everything that can fail, so a failed Startup admitted no call; a task that calls back into the
  engine is admitted.
- **Startup reads `stopRequested` once more just before it launches anything** (`CheckpointBeforeLaunch`): set, it
  unwinds and returns 503. A Shutdown landing after that read does not stop Startup: it finishes, and the stop runs as
  soon as it lets go of the lock. **Nothing is claimed meanwhile**: the crew's callback reads `stopRequested` before
  `TryClaim` and lets the candidate go - a candidate cached before the crew existed included.
- **Each Shutdown call has its own cutoff, in its own wait**: a timer case at `shutdownCutoff` (0.8) of the time to
  its ctx's deadline, and the `ctx.Done` case, which interrupts before the call returns. So a later call with a deadline
  interrupts after an earlier one with none. **Do not arm the ctx's end with `context.AfterFunc` and disarm it as the
  call returns**: the call returns on `ctx.Done` too, and the disarm can stop the AfterFunc before it starts -
  measured, the cutoff was lost in 62-64 calls of 64. `e.interrupt` is the crew's `Interrupt` (`e.crew`, an atomic
  pointer), which returns at once, its cancels on goroutines of their own (`internal/workers/CLAUDE.md`), so a task
  context whose cleanup blocks holds no Shutdown caller (`TestLifecycle_ACancellationThatBlocksDoesNotHoldShutdown`).
  **The engine keeps no cutoff state of its own**: the crew is published before any worker starts, so a Shutdown that
  finds none has no call to interrupt, and the claim gate keeps every later worker from claiming. What the interrupt
  leaves is under "Worker context".
- **No call is admitted once Shutdown has been called** (`admitIngress` reads `stopRequested` beside `started`, under
  `ingressMu`): `started` stays true until the stop reaches `closeIngress`, so a call arriving during a Startup's
  tail, or while the stop waits on the lock, would otherwise run.
- **The construction-time setters refuse once Shutdown has been called** (`configFrozen`), on an engine never
  started too.

Pinned by `engine/lifecycle_test.go`: a Startup during a stop refused at once; a failed Startup retried; a
Shutdown before the launch (Startup 503, Shutdown keeping its deadline) and during it, with no deadline (fails with the
claim gate off) and on a cancelled ctx; a later Shutdown's cutoff at 80% of its time (fails with only the first call
arming one, and with no timer); a call that ignores its interrupt; the setters; and a standby
running a handed-back step only at its rerun time.

There is no timer goroutine and no wake channel to close (see "A cycle is UNCONDITIONAL"), so no send can
race a close and panic a worker mid-`processStep`. The stop first **stops taking work, as one block, before anything
that can wait** (`stopTakingWork`): a hung ingress call holds `closeIngress`, and idle pistons with no withdrawal would
keep this replica's dispatcher slots meanwhile, so a standby outside the cut could not take them
(`TestDispatchers_StopHeldByAnAPICallHandsItsSlotToAPeer`, fails with `closeIngress` first). Then `closeIngress`
- every call to an exported operation it admitted is cancelled and returned (see "Every public operation is admitted")
- and then `drainRuntime`:

```
close(drainStop)                             // a worker asleep in a persist backoff releases its lease and exits
close(reconcileStop); reconcileWorker.Wait() // in-memory only: nothing in flight to wait for
SetIdle(true) on every piston                // stops the dispatch evidence, so peers take this replica's residue class
arm withdrawal timer                         // gives up dispatcher slots if the drain outlasts a read cadence
cache.Close()                                // releases the parked workers; nothing new is taken
--- closeIngress, then drainRuntime:
closeMetrics()                               // no collection may run against a closing engine
backlogCancel(); backlogWorker.Wait()        // nor the backlog refresh against a closing database
janitorCancel(); stopJanitors()             // a job's statement would hold a connection a worker needs to finish
db.CloseTurns()                             // with the cache closed above, BOTH: a worker parks on one or waits on the other
crew.Drain(); withdrawal.Wait()
archiveCancel();     archiveWorker.Wait()  // abandons a catalog refresh in flight
latchCancel();       latchWorker.Wait()    // the detectors stop before the boards close
pistonCancel();      pistonPool.Wait()   // ctx is the pistons' only stop signal
sonarCancel();       sonarPool.Wait()    // ditto - and they must outlive the pistons
leaveFleet()                             // only now is the last possible beat behind us
every latch board Close(); lifetimeCancel()   // no Await is parked by now: closeIngress ended them
```

**The janitors stop BEFORE the workers drain, and that ordering is load-bearing.** A janitor's statement has no
deadline and holds its connection while it runs - a transaction, until it ends - so a worker in flight that needs one
to record its step could wait on it, and the drain on the worker, for as long as the statement takes - forever, for a
job blocked on a held lock. The recovery repairs are janitor jobs and stop with them, before the crew, which needs none
of them: a stopping replica's leases are its peers' to recover. The archive loop can stop after the crew only because
every attempt of its is bounded. Pinned by `TestJanitor_ShutdownCancelsTheJobsBeforeTheWorkersDrain`, which holds a batch inside
its transaction and hangs with the cancellation after `crew.Drain`.

**The Sonars drain LAST, after the pistons, and that ordering is load-bearing.** This replica must stay
registered while its workers are still executing steps, because every one of them drains against pools each
peer sized for a fleet that still includes us. Only once the Sonars' loops have returned is the last
possible beat behind us, which is what makes `leaveFleet`'s delete final: a beat only ever UPDATEs, so
nothing can resurrect a row deleted after its loop stopped.

Both run on **children** of the lifetime ctx (`pistonCancel`, `sonarCancel`), not the lifetime ctx itself:
that one is deliberately left live until every goroutine has drained, while `piston.Run` and `Sonar.Run` end
on ctx alone. Neither needs a second signal - a cycle is a pure read and a beat is one idempotent UPDATE, so
abandoning either mid-flight strands nothing.

**Every background pass is stopped by cancelling its context** - a janitor job's by the janitors' stop, the archive
loop's and the latch detector's each on a child of its own - so the drain stops waiting for the statement a pass has
in flight. Do not stop them with a signal while
they run on the lifetime ctx: the drain then waits out the slowest background statement (measured: a stop held
9+ minutes by the orphan, lease-recovery and live-table removal statements on a bloated `dwarf_steps`), and `Shutdown` is
bounded by a sweep rather than by the steps in flight, as its godoc promises.
- **Abandoning a pass strands nothing.** Each write a pass makes is one statement or one transaction - a lease
  reset, an orphan rewind, a subtree terminate, a caller revive or re-arm, a reap batch - so an abandoned one
  lands whole or not at all, and every repair is idempotent and redone by a peer or the next start. A commit the
  cancel races can land and still report an error; the cost is a skipped signal, doorbell or counter on a
  replica that is stopping. The detector only reads, and a chunk it could not finish settles nothing.
- **The cancel stops the CLIENT, not necessarily the server.** On SQL Server and SQLite it interrupts the
  statement. The PostgreSQL and MySQL drivers close the connection instead and send no cancel, so the server can
  run an abandoned statement to its end: a long sweep read keeps its snapshot (and the vacuum horizon) for the
  rest of its run, a lock-waiting reset can still be granted and commit, and a reap batch runs before it rolls
  back. All of that is safe - each statement repeats its own guard - but it outlives `Shutdown`, so a rolling
  restart can overlap it with the replacement's entry sweep.
- **A cancelled pass is not a failure.** It stops at the next hit, and the failures the cancellation causes are not
  logged (`logSweepError`, and the detector's own `ctx.Err()` check), so a routine stop raises no error lines.
- **This is cancellation on stop, not a deadline**, so the decision against deadlines on background reads ("A long
  read holds back vacuum") does not reach it: a deadline fails a pass the running engine depends on, whereas
  nothing after the stop depends on it.

Pinned by `TestShutdown_AbandonsASweepInFlight`: the lease recovery job's pass held at a checkpoint between its two
statements, and (on the row-locking dialects) its reset blocked on a row lock the test holds.

`leaveFleet` runs on `context.Background()` rather than the lifetime ctx, which is cancelled moments later.

**The pistons idle at the top of the drain, and are cancelled only near its end.** Their output goes nowhere
once the cache closes, and a turning piston keeps the beat stamping `dispatched_at`, which keeps this replica in
every peer's work divisor: its residue class would reach a worker only through a peer's steal, after the steal
grace, for as long as an in-flight task holds the drain open. Idle, its `Liveness` stops the stamp and the class
passes within the dispatch window. Idling must follow the reconcile loop's stop, which is the only thing that
re-derives the mode. Pinned by `TestDispatchers_DrainStopsClaimingDispatch`, from the peer's side with its steal
switched off by `TestDispatchers_DrainingReplicasClassPassesToAPeer`, and with a recompute held across the stop by
`TestDispatchers_ReconcileDuringTheStopLeavesThePistonIdle` (fails with the idling ahead of the loop's wait).

A `cache.Refill` into an already-closed cache is a no-op. Dedicated stop signals, and no wake channels at all,
keep the drain free of ordering hazards.

### An unchecked `tx.ExecContext` inside `Transact` is SAFE - do not "fix" it

Many statements inside `db.Transact` closures discard their error (`tx.ExecContext(ctx, "UPDATE ...", ...)` with no
`if err != nil`). This looks like a bug, has been filed as one twice, and is not: **`sequel.Transact` latches it.**

In `Transact` mode the `Tx` carries `autoErr: true`, so (1) every `Exec`/`Query` records the **first** statement error,
(2) every statement after it **short-circuits** - returning that error without touching the database, so no later write
in the closure can land, (3) when the closure returns `nil`, `transactOnce` sees `tx.err != nil`, returns it, and the
deferred `Rollback` fires, and (4) `Transact` **retries** the whole closure if it was lock contention. SQL Server also
gets `SET XACT_ABORT ON`. Sequel's `Tx` doc states the intent outright: a transaction *cannot* commit partial state
when a caller forgets to check a statement error, and a deadlock is surfaced rather than masked so `Transact` can
retry. Dwarf never calls `BeginTx` directly, so `autoErr` is always on.

The trap for anyone re-deriving this: raw `database/sql` behaves differently, and **that** is what makes the code look
broken. On MySQL and SQLite a failed statement does *not* poison a plain `sql.Tx` - the commit succeeds with that write
silently missing (measured). It is `sequel.Tx`, not the driver, that closes the hole. Any analysis that reasons about
driver semantics without accounting for the `autoErr` latch will "discover" a partial-commit bug that does not exist -
in `terminateSubtree`, in the `cohort_arrivals` bump, in the resume leaf reset, in the janitor's deletes.

What is **not** delegated to the latch, and is still checked explicitly at each site: **`RowsAffected()==0`** - a
zero-row match is a *semantic* outcome (a lost CAS, a terminal-status guard, the resume race gate), not an error, and
the latch says nothing about it.

### Transactions

Each transaction's starting state, guard, post-commit backstop and lost-reply test is in the mutation inventory in
`internal/enginetest/CLAUDE.md`; a new transaction or state transition updates it there.

The multi-statement write paths each run under one `db.Transact`. **There is no single engine-wide row-lock
order** - two disciplines coexist deliberately; do not describe or "restore" a uniform "steps-first-then-flow"
ordering:

- **Flow-row-first (write-first).** Every flow-*advancing* / flow-*terminating* transaction takes the
  `dwarf_flows` row's write lock as its **first** statement, before touching steps: `processStep`'s transition
  transaction (insert next steps, `dispatch.go`), `completeFlow`, and
  `fireFanInDirect`. The one exception is a **pure cohort arrival** (no successor): its first
  write is the cohort bump on the spawn step row, and only the arrival that resolves the cohort grabs the flow row,
  after the bump - still write-first, and grabbing for every arrival would serialize the whole cohort on one row
  (the rationale is at `pureArrival` in `dispatch.go`). Mandatory - the failure modes are under "Write-ordering &
  lock contention" above. Do not reorder these to read-first.
- **Steps-first.** The lifecycle mutations update `dwarf_steps` before `dwarf_flows`: `Resume`, `terminateSubtree`
  (the orphan sweep's), `failStep` and `handleInterrupt`. (The janitor locks a batch's roots first, then moves their
  steps before their flows.) Terminate's mark is in neither: it writes the root's row alone, so it waits behind
  either kind on that row and cycles with none.
  `handleInterrupt` belongs here despite advancing the flow (running→interrupted): interrupt is
  **non-terminating** and marks no step `completed` in a prior standalone UPDATE, so it carries **no** orphan-strand
  obligation - its only write-first requirement is that the *first* statement be a write (the `UPDATE dwarf_steps`
  satisfies it, keeping the SQLite deadlock closed). It is deliberately steps-first to match `Resume`/`terminateSubtree`,
  which walk the *same* surgraph chain, so the two never lock that chain's flow+step rows in opposite order (a
  flow-first `handleInterrupt` forms a deadlock cycle with `Resume` - see below).

`Create` inserts the flow row (already `running`), then the entry step, then - off PostgreSQL - fixes a new root's
root id - flow-row-first in statement order, but into a **brand-new** flow whose rows no concurrent transaction can reach until commit, so it
honors no existing-row lock order and cannot cycle. `Fork` writes its whole fork in one transaction, into brand-new
flows the same way, so a crash mid-fork rolls back and no half-built fork is ever visible.
**Fork's transaction opens by locking the origin root (`lockRows`), because the fork reads before it writes.** On
SQLite a read-first transaction cannot upgrade against a concurrent writer and gets `SQLITE_BUSY` (`SQLITE_LOCKED`
under a shared cache, as in the test suite) at once on every `Transact` retry - measured as ~1 Fork in 8 failing under the bench soak. Pinned by
`TestFork_TransactionOpensWithAWrite`, which reads each attempt's first statement off the database spans; the soak
in `fixtures/forkconcurrentflow_test.go` catches a read-first Fork only now and then. Do not try to make that race
deterministic with a checkpoint inside the fork: modernc waits on a shared-cache lock with `sqlite3_unlock_notify`,
which cannot be interrupted, so a probing writer blocks rather than being refused, and blocked cannot be told from
held without a timer. Every other `Transact` in the engine already opens with a write; a new one
that reads first needs the same. Fork reads its origin only under that lock, so a Delete that stamped the
origin after Fork was called is a 409, and an origin the janitor removed is a 404 (`TestFork_DeletedBeforeItsLock`).

**The two disciplines still cross on row-locking engines, and each cross is tolerated, not eliminated.**
On MySQL `REPEATABLE READ` and SQL Server without RCSI, a flow-row-first transaction and a steps-first one can
acquire the same flow and step rows in opposite orders and form a genuine lock cycle - the surviving case is
`terminateSubtree` (steps + gap locks, then the flow row) vs the transition tx (flow row, then step
insert/`successor_id`) on one flow. It is **recoverable**: both paths run under `db.Transact`, whose lock-contention retry rolls the
loser back and re-runs the closure, so the cycle degrades to a transient rollback visible only on retry
exhaustion - and the transition side is further backstopped by the `processStep` lock-contention defer (rewinds
the leased step and re-polls) and, last-resort, lease recovery. The recommended `READ COMMITTED` (MySQL) / `RCSI`
(SQL Server) settings drop the gap locks and remove it outright. This last cross is *not* cheaply reconcilable:
forcing the flow-terminating transactions steps-first would reintroduce the SQLite deadlock and the orphan-strand,
and forcing `terminateSubtree` flow-first buys nothing on SQLite (it serializes writes, so its only exposed deadlock
is the read-first-upgrade one the write-first rule already closes) while giving it a wider flow-row lock hold.
Its flow-row lock (below) widens this same cross: on MySQL at `REPEATABLE READ` a transition holding the
flow row and waiting on its gap lock cycles with it waiting on that flow row - observed in
`TestTerminateVsSubgraphSpawn_Deterministic`, retry-recovered like the rest.

**`terminateSubtree` takes steps, then flows, then steps AGAIN** (why, under the orphaned-child rules in "Background
Recovery"), **and two writes after the flow rows are the exceptions to steps-first.** The second step pass can only reach a step created after the first one - every older step is already locked by it - so it crosses
only a transaction that took such a just-created step first and then wants the flow row: a worker that claimed it
and is already in `failStep` or `handleInterrupt` (both steps, then flows). That needs the step inserted, claimed,
executed and failed or interrupted inside the termination's own transaction; the cycle is retry-recovered by
`db.Transact` like the cross above. Do not drop the second pass to remove it - it is what keeps a step created
mid-termination from running on, and spawning, under a terminated flow.

The other is the lease-generation bump on the tree's `completed` steps still `advancing` (see "Lease fencing"),
which the first pass never touched. It crosses, on every row-locking engine at any isolation, the two steps-first
writers of such a step: the arrival that resolves a cohort (its bump locks its own row and the spawn's, then its
deferred grab wants the flow row) and failStep (its own row, then the flow or the spawn row). Tolerated, and
retried by `db.Transact` either way: a late writer that loses is fenced on its retry, and a termination that loses
re-runs after the late writer committed, or finds the tree closed. On PostgreSQL a cycle costs `deadlock_timeout`
(1s by default) before either side moves. **Do not move the bump before the flow-row locks**: it would then cycle
with every ordinary transition (flow row, then its own row), the hot path, instead of these two.

**A subgraph child's completion crosses `terminateSubtree`'s first step pass, on every row-locking engine at any
isolation.** `completeFlow` revives the parked caller after it locks the child's flow row, and `failFlowTx` delivers a
failed child's error to it in the same place, while `terminateSubtree` locks the caller's step before the tree's flow
rows.
Tolerated, and retried by `db.Transact`; the outcomes, the cost and the pinning tests are under "Back to the parent".

**Do not make `handleInterrupt` flow-first.** A flow-first `handleInterrupt` against steps-first `Resume` on a
shared interrupt chain is the more dangerous cross, because it locks *two* overlapping resources (chain flow rows
**and** chain step rows) in opposite order. With `handleInterrupt`, `Resume`, and `terminateSubtree` all acquiring that
chain's existing steps before its flows, none can cycle against another over them (`terminateSubtree`'s second step
pass, above, reaches only steps created after its first). Steps-first is safe for `handleInterrupt`
precisely because interrupt is non-terminating (no orphan-strand obligation), and it shares only the *single* flow
row with the flow-first cluster (whose step writes - its own row, new successors, a cohort's spawn and exit rows -
land on completed or new steps, and a child's completion's revive on a caller no interrupt chain holds then, since
nothing below a caller whose child is completing is interrupted), which cannot form a cycle - the same reason steps-first `Resume` already coexisted with them.

Orthogonal to that tolerated cross (the deadlock stays retry-recovered; the lock order is **unchanged** - the
transition tx still takes the flow row write-first), the transition must not *extend* a flow already closed - by
`terminateSubtree`, or by a loss or completion that committed first. Whenever the race resolves against it - or the
transition simply re-runs after a contention rollback against a since-closed flow - its opening flow-row lock grab (`lockFlowRows`) is **guarded on
non-terminal status** (`AND status NOT IN (completed, failed, terminated, cancelled)`) and bails on zero rows. Without the
guard it would insert `pending` successors (and bump `cohort_arrivals` / write a fan-in step) into the terminal
flow - orphan work reaped only later by the claim-time closed-flow check. The already-`completed` step is left
as a harmless tail on the final flow. The guard passes `interrupted` (a sibling interrupt must not stop a
completing sibling's transition), so it short-circuits only genuinely-closed flows.

### Lease-Based Crash Recovery

A worker that crashes inside `ExecuteTask` is outside any transaction; its step's lease (`budget + leaseMargin`,
sized in the claim CAS - see "Time Budgets") lapses, and `recoverExpiredLeases` resets it to `pending` (item 1 below).

### Background Recovery

1. **`recoverExpiredLeases`** (`wedge.go`) - resets `running` steps whose lease expired to `pending`: a plain SELECT
   of the expired ids per shard, then a by-id UPDATE that repeats the predicate. It rings no doorbell: a reset step is due and `pending`, so its shard's next piston cycle selects it
   like any other. It is the janitor's `lease_recovery` job, a pass every `recoveryInterval`, with no trigger and no
   early wake.

   **Its pass is cheap while vacuum keeps up, and is not what dips a shard near saturation.** The SELECT walks the
   selection index's `running` range, visiting every dead entry steps left there since vacuum last removed them, so
   its cost is that backlog. On the archive build vacuum keeps up: at 95% of a saturated 0 B 32 vCPU PG16 shard a pass
   ran ~150 ms, flat, and ~126 ms at a 5-minute interval. The dips such a shard shows are PostgreSQL's: the deepest
   (~14% for 10 s, ~4,000 flows queued, ~20 s to clear) is a checkpoint's burst of page images, and small ones (~4%)
   follow some `dwarf_steps` autovacuum ends. With vacuum behind, the same pass grew to seconds and lined up with the
   dips: look for a vacuum backlog before blaming the scan.

   **Do not put the recovery jobs on signals with a slow backstop tick** (user, 2026-11-20). Built once and measured
   twice: a signal - startup, a promotion, a peer leaving, a step left for recovery, a task outliving its lease, a
   shutdown - only returns the shard to this 1-minute cadence for a while, so a signalled loss recovers no sooner and
   one no signal announces waits for the backstop, to save passes that cost ~150 ms a minute. Before the archive a
   5-minute pass grew to seconds and dipped the shard; on the archive build it cost no more than a 1-minute pass, but
   its arm ran a p50 of 177 ms against 114-116 for the 1-minute arms around it, which nothing measured explained.
   What bounds recovery after a crash is the lease (`budget + leaseMargin`); the interval adds at most one pass.
2. **Closed flow check** in `processStep` - after loading flow data, if the flow is `terminated`/`cancelled`/`failed`/
   `completed`, sets the step to that status and returns. Catches races where the flow went terminal before the step
   was updated.
3. **Orphan flow repair** (`recoverOrphanedFlows`, `wedge.go`; the janitor's `orphan_repair` job) - rewinds to `pending` every `completed` step of a
   `running` or `interrupted` flow still carrying **`advancing=1`** whose lease has lapsed. That is the shape a
   worker leaves when it dies between the completion write and the transition transaction (see "processStep -
   Normal Completion" below) - the only shape lease recovery cannot reach, since the step is `completed`. Dispatch
   then **replays** it (see *A rewound step is REPLAYED* below): the task does not run again.

   **The repair is per step: do not gate it on the rest of the flow being terminal.** A fan-out branch whose
   transition was lost would then wait out its live siblings (a 24h retry backoff, a parked subgraph, a human on an
   interrupt elsewhere in the flow) instead of its own lease. Interrupted flows are repaired for the same reason:
   the other branches of an interrupted flow run on, and their transitions commit into it. Pinned by
   `TestOrphanSweep_RecoversLostTransitionBesideLiveSibling`.

   *The `advancing` flag is what makes this safe, and it costs no round trip.* The completion write sets it in the
   statement it already runs; every transition transaction that commits while the flow stays open clears it in a
   statement that already writes the dispatched row (see "Lease fencing"), and the transaction that terminalizes
   the flow leaves it - harmless, since the sweep only rewinds an open flow and a closed flow never reopens. So
   `advancing=1` on a completed step of a running or interrupted flow means exactly "this transition never
   committed" (the invariant checker's "completed step still advancing on an open flow" holds it), and the sweep re-derives nothing: it never decides which transition should have been taken, and a
   flow with no flagged step is never touched, so a false positive cannot double-advance it. **Do not re-drive a
   stranded flow from the sweep by evaluating its transitions** - that duplicates `processStep`'s transition logic
   and, without the flag, cannot tell a lost transition from a committed one (a counted cohort arrival is also
   `completed` with `successor_id=0` on a running flow).

   *A rewound step is REPLAYED, not re-run.* The transition is a pure function of the frozen graph, the step's
   `state`, its `changes`, and three control facts the task's return carried only in memory: its `Goto` target, its
   `Sleep`, and whether it was error-routed. The completion write records those three in `advance_goto`,
   `advance_sleep_until` and `advance_on_error`, in the statement that sets the flag (the Cancel-covered reroute's
   follow-up write records the route). The claim returns the flag and the three columns; when the flag is set,
   `processStep` builds the carrier as usual - the claim reads `changes` as the prior changes, so the recorded
   output is already in it - sets the recorded `Goto`/`Sleep` on it, skips the host call and the claim-time Cancel
   preempt, and resumes at the completion write. Everything from there is the ordinary path, so the replay commits
   exactly what the dead worker would have. Three consequences hold the design up:
   - **The task's side effects fire once**, and the outcome cannot mix a decision from one run with state from
     another.
   - **The task's own output is not merged into its input a second time.** A re-run would see its previous
     `changes` as `priorChanges`, so a task computing `x = state.x + 1` would apply twice.
   - **A Cancel that covers the rewound step lands at the completion write**, as for a step that was running when
     Cancel landed: its changes stand and it routes to its `onError` handler, or is cancelled without one.
     Preempting it at the claim would treat a step that ran as one that never did. A step already error-routed
     needs nothing more, the same as on the live path.

   The recovery defer's `completed`->`pending` reset and `releaseLease` on drain leave the flag set too, so they
   replay as well. A replay is not counted in `dwarf_steps_executed` (the task ran once), its span carries
   `workflow.replay=true`, and the claim keeps the step's `started_at` (as it does for a retry or a resumed park),
   so its recorded duration and wait are the task's. The `Sleep` is recorded as a DEADLINE (`DATE_ADD_MILLIS(NOW_UTC(), ?)`, on the database
   clock like every timestamp), and the claim returns what remains of it, so a replay keeps the original wake time
   rather than restarting the sleep; one that has already passed applies none. Routing reads the engine's fold
   of the recorded changes (`successorBase`) on a live run and a replay alike, so both route on the same state.

   *A slow worker is excluded, then fenced.* The repair skips each flagged step whose lease has not expired;
   another expired step in that flow can still be repaired. The rewind bumps `lease_seq`, so a worker that outlived
   its lease rolls its transition back at its fenced step-row write. The rewind runs behind a write-first flow-row
   lock guarded on `running` or `interrupted`, so a close between the scan and the rewind wins. Rewinds count
   in `dwarf_steps_recovered` (a dead worker's step, like lease recovery). A stranded flow with **no** flagged step is a bug signal: logged at
   error level, naming the flow and its workflow URL, and counted by `dwarf_flows_orphaned`, the flow-level sibling of `dwarf_steps_unwedged`,
   and not repaired. That verdict is re-taken under the flow-row lock - still running, every step terminal, none
   flagged - so a flow that went terminal, was repaired by a peer's sweep (every dispatcher of a shard sweeps it), or
   moved on after the unlocked scan is not miscounted. Pinned by
   `TestOrphanSweep_RecoversLostTransition` (a simulated dead worker, repaired by a surviving replica),
   `TestOrphanSweep_ReplaysSlowWorkersStep` (plain, `Goto`, error-routed and `Sleep` replays) and
   `..._OtherTransitions` (`fireFanInDirect`, flow completion) - the task runs once in each -
   `TestFaultSite_RecoveryResetErr` (the defer's own reset failing, then the sweep's repair),
   `TestBumpCohortArrivals_Fence`, and `enginetest.AssertInvariants`' check that no quiesced open flow holds a
   `completed` step still flagged - the signature of a transition path that forgot to clear it.

   **The lease is the repair's only wait, and it runs every `recoveryInterval`**, so the worst case is
   `budget + leaseMargin + recoveryInterval` - the bound lease recovery gives a claimed step. **Do not put an age
   guard on step activity in front of the repair.** A step mid-transition still holds its lease, so the scan
   already skips it, and a live worker that keeps its step past its lease is fenced and its step replayed - one
   transition redone, never the task. Reaching that takes a task that overran its budget or a transition stalled
   past `leaseMargin`: the completion write leaves the lease as the claim set it, so a task finishing within its
   budget reaches its transition with the whole margin, and persist's backoff and the cohort stripe extend the
   lease before waiting.

   **A stranded flow is an alarm, not a repair:** `running`, every step terminal, and no step flagged - some other
   path stranded it, and nothing can safely advance it. The all-terminal check excludes every legitimate long-wait
   from the alarm (a `running` task - even a 10-minute one with no DB activity - a `pending` sleep/retry, a
   `running`+parked subgraph caller, an `interrupted` human wait, a live fan-out sibling).
   **The alarm keeps an age guard** (`orphanFlowThreshold`, 5m): a stranded flow with no flagged step is counted
   only once no step of it has been touched for that long, so a transient all-terminal state nobody has named is
   not reported as a bug. It is the wedge sweep's (`alarmStrandedFlows`), so an unrepairable flow is counted every 5
   minutes per dispatcher, not with every minute's repair. **Anchor that guard on `dwarf_steps.updated_at`, never on the flow row**: no
   per-step write moves `dwarf_flows.updated_at`, which stays at go-`running` time, so it tracks no per-step progress and is
   permanently satisfied for any flow running past 5m.

   The scan lists the open (`running` and `interrupted`) flows and checks them `inListChunk` at a time. The cost
   depends on **the retained steps in those flows**, not just the number of flows: proving no completed step is
   still advancing can read an open flow's whole history. Sleeping/retrying and subgraph-parked flows are running,
   and a human wait is interrupted, so all are checked on every pass. `inListChunk` bounds candidate flow IDs; it
   does not cap step rows examined or force indexed probes. If those flows account for much of `dwarf_steps`, the
   planner may prefer a sequential scan. **Do not check every open flow in one statement**, which makes that the
   likely plan: PostgreSQL then hashes them and reads all of `dwarf_steps` once per `EXISTS` (the measurements are at
   `recoverOrphanedFlows`). The repair is a job apart from lease recovery so that its runtime delays no lease reset
   (`TestRecoveryJobs_AHeldOrphanRepairDelaysNoLeaseReset`). The alarm runs a scan of its own through the same code
   (`sweepOpenFlows`), so each dispatcher scans the open flows six times every five minutes. The alarm's own test reads
   each flow newest first (`strandedFlowSQL`, whose comment gives what that costs).
   `advancing` remains deliberately unindexed because it is set and cleared on every step; indexing it trades
   scan work for two index changes per step. The flow row offers no shortcut to the flagged step:
   `stopped_step_id` is 0 while a flow runs.
4. **Parked-step wedge sweep** (`recoverWedgedSubgraphParks` + `recoverOrphanedSubgraphChildren`, `wedge.go`,
   the janitor's `wedge_sweep` job with the stranded-flow alarm, `wedgeSweep`) - defense in depth for the
   `parkedSubgraph` park, whose releasing condition could in principle never fire (a parked step is invisible to
   selection, and `parkedSubgraph` is invisible to lease recovery too). A pass every `wedgeSweepEvery` recovery
   intervals, 5m; it stops with the janitors, before the pistons, since a recovered park can re-offer a step. The
   detector carries a `parkWedgeThreshold` (5m) age guard so steady-state operation never trips a false positive.
   Like the orphan-flow repair,
   this auto-recovers because each recovery re-invokes a *normal, status-guarded* mechanism (the
   `parkedSubgraph` revive CAS, or a subtree termination guarded by `status NOT IN (terminal)`) rather than duplicating
   transition logic, so it is idempotent and harmless under a concurrent resolution, a false positive, or a peer
   replica sweeping the same shard. It runs **two mirror-image detectors** - a wedged caller (child gone) and an
   orphaned child (caller/parent gone):
   - **`parkedSubgraph`** (`recoverWedgedSubgraphParks`): a caller step `running`+`parkedSubgraph` with **no
     non-terminal child** (`surgraph_step_id = step_id`, status running/interrupted) is wedged - the child
     closed without settling it, or the child was deleted. The sweep re-drives the release on the child the
     caller's `parked_child_flow_id` names: `completeSurgraphFlow` for a completed child, `deliverSubgraphError`
     for a failed/terminated/cancelled/absent one. `deliverSubgraphError` only re-arms the caller with the error,
     and its one statement is that write, so it is write-first. It is never handed an open child: the sweep skips
     a latest child that is non-terminal again (a spawn that landed after its scan), so there is no child to
     terminalize. **Neither case can be reached by a crash** - the park and the child's insert commit in one
     transaction, and so do a child's close and its caller's settling ("Back to the parent") - so the detector is
     defense against a bug or a hand-deleted row; a parked caller carries no lease, so nothing else would recover
     it. In the absent-child case the recovery IS failing the caller. Pinned by
     `TestWedgeSweep_SubgraphCallerWithNoChildFails`. (A fan-out has several caller steps, each its own `surgraph_step_id`, checked
     independently; `flow.Retry` leaves older terminal children whose latest sibling is still active - handled by
     the `NOT EXISTS` + latest-child logic.)
   - **orphaned subgraph child** (`recoverOrphanedSubgraphChildren`) - the **mirror image** of the above: a
     non-terminal child flow (`running`/`interrupted`) whose *parent flow* is already terminal
     (`completed`/`failed`/`terminated`/`cancelled`). Where the `parkedSubgraph` case is a live caller whose child
     vanished,
     this is an open child whose caller/parent vanished. **Nothing in the engine leaves one, and the sweep is
     defense in depth for a bug that would.** A Terminate racing a subgraph spawn cannot: a child spawned under the
     root's mark is preempted at its first claim, and closes into its caller as any child does. The sweep's own
     termination (`terminateSubtree`) racing a spawn cannot either, and four rules hold that up:
     - **The spawn parks its caller in the transaction that inserts the child.** A park committed on its own
       leaves a window in which the child is inserted under a parent the teardown already finished.
     - **`terminateSubtree` terminates the steps, locks the flow rows, then terminates the steps AGAIN.** A
       transition locks its flow row before inserting a step, so once the rows are held no step can be added -
       but one that committed between the first step UPDATE and the lock was not covered by it, and left running
       it can still spawn (measured on Postgres, SQL Server and MySQL at READ COMMITTED; at REPEATABLE READ
       MySQL's gap locks block the insert instead).
     - **It scans for children inside the transaction, after those writes.** Every live step of the tree is then
       locked, so a spawn has either committed (the scan sees its child) or will find its caller terminated.
     - **ONE scan per transaction; new flows mean roll back and re-run.** On MySQL's REPEATABLE READ the first
       plain read fixes the transaction's snapshot, so a second scan in the same transaction misses a grandchild
       spawned in between - measured as an open grandchild under a terminated child on MySQL and MariaDB. The
       re-run's first write covers the new flows before its own scan takes a fresh snapshot.
     `TestTerminateVsSubgraphSpawn_Deterministic` has a subtest that fails with each rule removed. (A fan-out sibling's
     `failStep` does not produce an orphan either: a subgraph child fails via cohort accounting after every branch
     settles, never eagerly while a sibling is live - see "Failure back to the parent".) The orphan has no path out on its
     own: the closed root 409s `Resume` and makes `Terminate` a no-op - its mark is guarded on the root open - the
     child's own key is read-only (400), and
     `recoverWedgedSubgraphParks` is blind because the caller step is *terminal*, not `running`+`parkedSubgraph`.
     The sweep terminates the orphan's whole subtree (`terminateOrphanedSubtree`, through `terminateSubtree` - no
     surgraph up-walk is wanted or exists, since the ancestor chain is already terminal; a zero-row flow UPDATE is a
     benign no-op), sharing the parent's terminal fate. An **`interrupted`** parent is deliberately *excluded* (not
     terminal - a `Resume` of the root
     revives that branch and a sibling child under it is healthy); the `parkWedgeThreshold` age guard excludes the
     sub-second window where a just-terminalized parent's sibling child is still being cleaned up by the normal
     completion/error path. It counts under `park_type="orphaned_child"`.
   Each unwedge increments `dwarf_steps_unwedged{park_type}` (the always-on alarm; a nonzero value means a
   latent bug let a step wedge) and logs at error level (silent under the default discard logger, surfaced once a
   host injects one), but only when its write settled the park or ended the orphan.

### A long read holds back vacuum, and on `dwarf_steps` the slowdown feeds itself

A trap to recognize, not a mechanism: the engine's background reads take only the Long deadline (10 min), a backstop
against a hang, and the loop below runs well inside it. The one shorter bound is the backlog-gauge aggregate
(`backlogQueryTimeout`, 10s): it feeds a gauge, not dispatch, so a refresh that times out only keeps the previous
reading.

**What happens:**
- **Every claim leaves an index entry behind.** The `pending -> running -> terminal` updates change `status`, an
  indexed column, so none is HOT, and each step leaves an entry in the selection index's pending range and its
  running range.
- **An entry becomes removable only once it is dead to EVERY open snapshot.** That holds for marking it LP_DEAD
  during a scan (nbtree README) and for vacuum. So while any statement in the database holds an old snapshot -
  a long read counts, not only an open write transaction - the entries for steps that moved on pile up at the
  HEAD of each fairness key's range, ahead of the live rows.
- **Every background read then slows down, and each one holds back cleanup in turn.** The band scan, the fetch
  and the sweeps all step over those entries with a heap visit each, and each visit grows more expensive as the
  hint bits and commit-log pages it needs go cold. The slow reads then hold their own snapshots, so the loop can
  outlive whatever started it.
- **When it ends, the WAL floods.** Pruning, vacuum and hint-bit setting dirty a backlog of pages, each the first
  touch since a checkpoint, so each writes a full-page image. Checkpoints balloon, WAL segments run out of
  recycled files, and commits queue behind segment creation.
- **Many fairness keys are hit hardest.** The fetch's per-key cap is the HEAVIEST key's demand, so a light key
  never reaches its `LIMIT` and the fetch walks every planned key's whole range. A smaller `LIMIT` does not help,
  since the dead entries come first, and neither does a `created_at <= now` bound, which trims only the tail.

**The engine recovers on its own** once the long statement ends, losing throughput meanwhile and nothing else.

**Why the background reads' deadline is the Long one and no shorter (decided):** the piston's tally, scan and
fetch, and every janitor batch - the orphan sweep among them - run under `DeadlineLong`.
- Every value is an assumption about database size. The band scan costs O(due rows at the band) and the orphan
  sweep O(running flows), so a bound that fits one deployment fails every attempt on a larger one.
- A failed tally clears the shard from planning, so a scan that can never finish within its deadline stops that
  shard's supply and the backlog never drains - a wedge where without the deadline there is a slowdown. So the value
  sits far above any healthy run, and **a scan that grows toward it is split into batches, never given longer**: a
  timeout that grows after each expiry only postpones the next (`internal/database/CLAUDE.md`).
- Even the fetch, normally bounded by keys x per-key cap, fails every attempt while something outside the engine
  holds the horizon long enough; `dwarf_db_deadlines_exceeded{kind="long"}` on one shard is that sign.
- A fuse (bound only N attempts in a row) removes the wedge but turns a too-small bound into permanent wasted
  work.
- Shorten it only with evidence of what starts the loop.

**To diagnose:** read the oldest snapshot holder in `pg_stat_activity` - `backend_xmin` age, `xact_start`,
`query_start`, the query - and the "dead but not yet removable" counts in autovacuum's log. A long read of the
engine's own, an operator session, a host query or a replication slot can each start it.

**Server-side bounds: an idle-in-transaction timeout, and nothing else.**
- **`statement_timeout` and `transaction_timeout` (MySQL's `max_execution_time`) the docs warn against.** On the
  engine's database, role or DSN they are a deadline set out of the engine's sight: no value anticipates how deep
  the backlog grows, so one reproduces the tally wedge above; the engine's own deadlines already bound its calls, and
  on PostgreSQL cancel the server's statement; and they bound the schema migrations, which run with no deadline on
  purpose (`internal/database/CLAUDE.md`).
- **`idle_in_transaction_session_timeout` (MariaDB's `idle_transaction_timeout`), about a minute, the docs
  recommend.** It ends the one transaction no client deadline can: one left open by a replica that died, froze or was
  partitioned mid-transaction, which otherwise holds its flow-row and spawn-row locks, and on PostgreSQL the
  horizon above, until TCP keepalive gives up (over two hours at Linux's defaults) or, for a frozen host whose kernel
  still answers, never. It cannot end a healthy one, because **no transaction waits on anything outside the database
  once it begins**: turns, the cohort stripe and host calls all come before `Transact`, so a transaction's idle gaps
  are the engine's own Go work between statements: milliseconds, longest at a wide fan-in's fold (a 150,000-branch
  fan-in lands 2.3 s after its last branch on PostgreSQL 16, the fold within that). **Do not add a wait inside a
  transaction** - a turn, a Go lock, a host call, a sleep, a channel: beyond the hold-and-wait it risks, it lets the
  recommended timeout end transactions that would have committed. MySQL and SQL Server have no such setting.

### Per-Function Crash Analysis

- **Create** - one transaction: insert flow (`running`) -> insert entry step (`pending`) -> off PostgreSQL, set
  a new root's own-id `root_flow_id`, then ring the doorbell. A pre-commit crash rolls back entirely (no partial flow); after a
  post-commit crash before the doorbell, the committed `pending` entry step is due, so its shard's next piston cycle
  selects it.
  There is no separate `Start`, so no flow waits between its insert and its start. Self-healing.
- **Resume** - one transaction (steps -> `pending`, flow -> `running`). A crash after commit but before the
  doorbell leaves a due `pending` leaf for the next piston cycle. Self-healing.
- **Fork** - one transaction writes the whole fork (the chain's flows, their frames' copied rows, the re-parked
  callers and the `pending` cut step), then enqueue. A pre-commit crash rolls back entirely (no partial fork); after a
  post-commit crash before the doorbell, the next piston cycle selects the `pending` leaf, and the orphan repair
  re-pends any copied step left to replay its transition. The original flow is
  read-only throughout, so it is never at risk. Self-healing.
- **Terminate** - one statement on the root's row. A crash before it commits leaves the tree untouched; after it, the
  mark is durable and the drain is dispatch's and the stops job's, both of which start over from the rows after a
  restart (the job's walk positions are memory only). Self-healing.
- **failStep / terminateSubtree** - one transaction over the whole surgraph chain. A pre-commit crash rolls back; a
  post-commit crash leaves correct terminal state, `Await` callers discover it on the next poll. Self-healing.
- **processStep - Interrupt** - one transaction. A pre-commit crash rolls back and re-execution produces the interrupt
  again (interrupt-producing tasks should be idempotent). Self-healing.
- **processStep - Normal Completion (with next steps)** - step -> `completed` (a standalone UPDATE), then a separate
  transaction inserts the successors / bumps `cohort_arrivals`, then the doorbell. The gap is a
  wedge window: a `completed` step with no successor is invisible to lease recovery (`running`-only), the parked-step
  wedge sweep (`parkedSubgraph`-only), and the lock-contention reset (`status='running'`-guarded), so the flow would
  strand `running` forever. Not only a ~microsecond crash window - the follow-up transaction can fail *persistently*
  (Transact exhausting contention retries under load, or a non-retryable DB error). The **`processStep` recovery
  defer** closes it: on any error return after the step was marked `completed`, it rolls the step back
  `completed` -> `pending` (guarded `WHERE status='completed'`, retried via Transact) so the normal re-dispatch
  machinery replays the step from its recorded completion and re-evaluates transitions (the failed transaction
  already rolled back its partial writes, so the replay starts clean) - the task does not run again. Same reset
  idiom the defer applies to the `running` -> `pending` lock-contention case, generalized to post-completion. The
  defer runs only on an error return, so a worker that DIES in the window (or whose reset UPDATE loses to a
  contention storm) leaves the step `completed` with `advancing=1`; the orphan sweep (#3) rewinds it on its first
  pass after its lease lapses, and it is replayed the same way.
- **processStep - Flow Completion (no next steps)** - step -> `completed` (the completion write, which sets
  `advancing=1`), then `completeFlow`'s transaction sets the flow `completed`. A crash between leaves a completed,
  flagged step on a `running` flow; the orphan sweep (#3) rewinds it and the replay completes the flow. Self-healing.
  For a subgraph child the same transaction revives the parked caller, then the caller's doorbell rings: a crash
  before the commit rolls both back and is replayed as above, and a crash after it leaves a due `pending` caller for
  the next piston cycle. Self-healing.

**Pinned with a real process death by `processkill_test.go`.** The test re-runs its own binary as a child
(`TestProcessKill_Child`) on a database the parent made - a SQLite file, or a PostgreSQL database of its own,
outside test mode, which salts each process's database name - holds it at a durable boundary and kills it with
SIGKILL: a task running (the claim), a completion written before its transition, an arrival committed, inside a
spawn's transaction, a child's completion committed with its caller's revive, before the caller's doorbell. Its siblings rest asleep, backing off
a retry, interrupted and parked on a running child. A replacement engine on the database finishes the flow with its
own recovery jobs, and the test requires every branch to arrive once, no waiting step to run before its deadline,
the interrupted step not to run before its Resume, one child, every outcome at the kill unchanged and the
invariants. The killed replica's peer row stays behind, as it would in production, so the replacement recovers
under the stale-peer conditions too.

### Database Sharding

`SetShard(ShardSpec)` (default: one shard) distributes flows across databases to scale write throughput and reduce
index contention. Indices are sparse (unique, >= 1, not necessarily contiguous - so arbitrary DSNs like cloud RDS
hostnames map cleanly, and a future drained shard's index could retire without renumbering). The sharding
*mechanics* — the sparse index->DB map, the always-parallel `OnEach` cross-shard fan-out,
the not-shard-fault-tolerant contract, and the DSN/test-mode resolution — live in
`internal/database/CLAUDE.md`. This section is the engine-side *semantics*.

**Shard routing & encoding:** external flow IDs encode the shard (`{shard}-{hour}-{flowID}-{token}`); every operation parses
it and routes via `e.db.Shard(n)`. Indices are the declared ones (`>= 1`, sparse); `0` is the "no shard / all
shards" sentinel used by `Query.Shard`.

**A shard's actors are one entry of one map per run** (`actors.go`): its Sonar, piston, janitor, archive, latch board
and state-ref linker, and this replica's role there (`shardActors`). The engine's per-shard paths - `applyRole`,
Startup, the drain - touch several actors of one shard together, so the grouping is by shard. **Do not give each
actor's package a set type of its own**: it would only index. What every shard shares - the
planner, the graph and state caches - stays on the engine.
- **Built whole, then published once** (`buildActors`, right after the shards open): a host still serving through a
  Shutdown/Startup restart reads the run's map from its operations, so the map goes out through one atomic pointer,
  whole - a map assigned in place under that read is a fatal throw. The planner and the state cache are built fresh
  with it.
- **No field is written after the map is published**: a field written later races every reader. A new per-shard
  actor is built in `buildActors`; what it learns from the fleet join (an idle mode, a period) is set through its own
  methods, and starting it is `initRuntime`'s.
- **A Startup that fails after `buildActors` stops the janitors** (`stopJanitors`): adding a job registers its
  gauges, and only a stop releases them.

**Shard affinity:** subgraph flows are created on the parent's shard (avoids cross-shard references during
subgraph completion and history reconstruction). Only top-level flow creation picks a shard - a
weighted random pick over the non-cordoned shards this replica dispatches, when there are any (below, and
"Dispatchers").

**New-flow placement is weighted by `ShardSpec.Weight` (`pickShard`, default 1).** Placement is the engine's
only load-balancing moment - flows are shard-pinned for life (subgraph affinity, continuations, forks)
- so a heterogeneous fleet must be weighted or the smallest shard saturates first while larger ones idle. The
weight is DECLARED, not inferred from the server's size: capacity is not proportional to vCPUs (16 -> 32 vCPU
measured x2.46, 32 -> 64 x1.2), so a vCPU-derived weight would misplace exactly the mixed fleets that need
one. **Do not steer placement by observed shard load** (the planner's tallies, a "power of two choices"
pick). Built and measured locally on two shards weighted 3:1: comparing due-step counts per unit of weight
placed 94/6 instead of 75/25 and starved the lighter shard (p99 3x), because a tally count is capped at the
cache capacity, so a deep shard reads shallow; and any load-steered pick shifts load in the direction that
changes its own reading, so it oscillates. **Steering by `Create` latency fails the same way, fuse or
not.** Latency cannot say why a shard is slow - a fault, more load than its peers, or a pinned backlog it is
working through - and demoting it is right for only the first. And the harm it would prevent (a slow shard
holding a bounded caller's slots) exists only for callers with bounded concurrency, which the engine cannot
see, so no threshold, step or hold time has a derivation. Near saturation a 20% speed gap reads as ~3x
latency, and one 10-point shift between two shards flips which one reads slow. A slow shard is the
operator's to weight down; `dwarf_shard_operation_seconds{op,shard}` is what lets them see it. A shard that is down is
the database tier's to restore - replication, a hot-cold swap - not placement's: its flows are pinned to it and wait
for it. `Cordoned` shards are excluded from
placement entirely (everything resident proceeds - execution, subgraph children, `Continue`, `Fork`); all
shards cordoned is a loud 503 at `Create`. Pinned by `engine/poolsizing_test.go`.

**A shard this replica cannot read is left out of placement while its Sonar is blind** (`blindOn`, the Sonar's own
`Blind`: no good registry read for two cadences). It is back on the first good read, and when every candidate is blind
the pick ignores blindness rather than fail, so a fault on this replica's own side still finds somewhere to place.
Each placement that left a blind shard out counts against it in `dwarf_placement_skipped{shard}`.
- **What it is for: a refused or hung shard**, which reads blind within two cadences (about half a second at the
  production 250 ms) and stays blind until it answers. The `Create` calls placed on it before then still fail or wait.
- **Blindness outranks the dispatched-shard preference** (Dispatchers, above). A replica whose own shards read blind
  places on shards it does not dispatch, through their two-connection reader pools, and each such flow's first step
  waits a dispatcher's scan.
- **For a slow shard it is a latency fuse, which the rule against steering by latency above warns about.** A pass's
  duration includes this replica's own wait for a turn and a connection, so a shard reads blind briefly whenever one
  pass outlasts the cadence (a lone slow pass) or 1.75 cadences in a row (sustained; `internal/peers/CLAUDE.md`, "Two
  cadences"). At the production cadence that is a pass slower than about 250 ms, which a beat pass of two round trips
  reaches at a round trip of about 125 ms. Exclusion of such a shard is partial - only while each slow pass is in
  flight - and can flap at the read cadence. Accepted to be watched rather than designed around (user, 2026-11-14):
  short, frequent bursts in `dwarf_placement_skipped` are its signature. The impaired-shard test's slow arm reads
  blind at the test cadence (50 ms); that proxy's delay would not trip the production one.
- **Read the Sonar's `Blind`, never a threshold of the engine's own:** blindness also switches the shard's partition
  off, and two thresholds would disagree about one shard.
- **A retry on `Create`'s connection error** would cover the first half-second, but only with proof that the error
  came before `COMMIT`: sequel's `Transact` reports a lost `COMMIT` like any other failure, and a retry after one
  places a second flow.

Pinned by `TestPeerFault_PlacementLeavesOutABlindShard` and `impairedshard_test.go`.

**The lists are cross-shard top-Ns, named by a flow's state, each reading one side of where flows are kept**
(`query.go`). Each table they read on each shard returns its own first `Limit` in the list's order, and the engine
merges the shards in Go (`mergeByTime`) and keeps the first `Limit`. Both are strict: any shard error fails the whole
call (the per-shard debug path is `ShardInfo` + `Query.Shard`). `Limit` is required, at most `maxListLimit` (65,536).
- **`ListOpen`** reads the live tables only, the open statuses only. Ordered by `updated_at DESC`, ties by shard,
  then `flow_id DESC`. Its window, optional (one table per shard however wide), filters `updated_at`.
- **Every list's row joins three things beside the flow row** (`summaryJoins`): the step it stopped at, its caller
  step (`ParentStepKey`) and its root flow (`RootFlowKey`), each a primary-key lookup in the same table set, since a
  tree is created on one shard and archived in one move. They are left joins, so they never drop a row, and the
  caller and root joins key on `NULLIF` so a root looks neither up: a list without `IncludeSubgraphs` reads what it
  read before them (the measurement is at `summaryJoins`). Per shard it is
  one `UNION ALL` branch per open status (`listLive`), each a range of `(status, updated_at)` that stops at `Limit`:
  one scan over both statuses has no index order and would sort every open flow of the shard on every call. The
  same code with every status serves the tests (`accessors.ListLive`).
- **`ListRecentlyClosed`** is the same `listLive` over the closed statuses: the flows that closed and are not archived
  yet. A closed flow's last write is the one that closed it, so `updated_at` is its close time.
- **`ListClosed`** reads the archive's day tables only, never the live ones, ordered by `archived_at DESC`, ties
  likewise. Per shard it is one `UNION ALL` over every day the window reaches, each branch a derived table carrying
  its own `ORDER BY` and `LIMIT_OFFSET` (SQLite allows neither on a compound member; SQL Server allows an `ORDER BY`
  in a derived table only with `OFFSET/FETCH`), under an outer `ORDER BY ... LIMIT`, so only `Limit` rows per shard
  cross the wire. A day a peer dropped since the last catalog read fails the statement on its missing table: the
  shard reads the catalog (`Refresh`) and runs it once more. A status that is not closed is a 400.
- **Do not mix the two sides in one list, and do not make `ListClosed` read the live tables for the last minute.**
  It puts two time axes in one window - `updated_at` for the unarchived, `archived_at` for the rest - and each way of
  placing the unarchived flows breaks a caller: counted as archived after now, a window ending at now misses the last
  minute; windowed by their end, a forward poll sees each flow twice. The unarchived closed flows are
  `ListRecentlyClosed`'s instead, on its own axis. A caller combining the two calls `ListRecentlyClosed` first: a
  flow archived between the calls then shows in both (deduped by key), where the other order loses it.
- **`ListClosed`'s window is required and clamped, not refused**: both ends are required, since the window decides
  how many tables a statement reads. Its days are cut to the retention's first day and to today (plus one day past
  today when the window reaches it, for a database clock ahead of this process's), and the days a shard's record
  lacks are not read. **After the cut it may reach at most `maxArchiveWindowDays` (31) days**, today and the 30 the
  default retention keeps, or the call is a 400 - checked before the extra day past today, so a statement can read
  32. The bound is PostgreSQL's lock table: a statement locks every index of each table it plans, about 11 locks a
  day (the day's flows table and its 7 indexes counting the key, its steps table and its 2), so 31 days are about
  340 - some 5% of the default shared lock table (`max_locks_per_transaction` 64 x `max_connections`). A 30-day
  locate walk touched about 160 relations and exhausted that table only with about 40% of connections running it at
  once.
- **The time bounds are bound as text** (`database.SQLTime`, `timeConditions`): `FromTime`/`ToTime` rounded UP to the
  columns' unit, milliseconds on every dialect (`TIMESTAMP(3)` on PostgreSQL), which is exact
  for an inclusive lower and an exclusive upper bound alike (truncating drops the values just below an exclusive
  bound), formatted in UTC and cast to the column's type, never a `time.Time`, so no session time zone is involved; the
  relative bounds read the database clock. Pinned by `internal/database`'s `TestSQLTime_*` (every dialect, and a
  PostgreSQL session in Tokyo) and by `TestListClosed_TheWindowRoundsUpToTheColumnsPrecision`.
- **Do not divide `Limit` across shards to read less.** A per-shard share drops a shard's flows that are newer than
  everything another shard returned. The cost is shards x tables x `Limit` rows read on the servers, shards x
  `Limit` on the wire.
- **The merge compares two servers' clocks**, so flows within the skew of each other can swap, or swap across the
  cut; the godocs say so. And `ListClosed`'s days are cut by this process's clock while its bounds compare the
  database's, so a tree archived in the skew at the window's newer edge can be missed. **A tie is a janitor batch**
  (`archived_at` is the move's transaction start), which is why `maxListLimit` must stay above `reapBatchRows`
  (`TestList_TheLimitIsAboveAJanitorBatch`): a caller paging by window cannot page across a tie larger than its
  `Limit`. That bounds a roots-only list (`reapBatch`, 500 roots); with `IncludeSubgraphs` a batch's one tree, which it
  takes however large, can be a tie of more flows than any `Limit`. On the dialects storing milliseconds (all but PostgreSQL) batches on different shards can share one, so a
  tie can reach shards x a batch's flow cap (`janitor.MaxBatchFlows`, 4,096): at 16 shards, the whole maximum. And **commit order is not stamp order** - a
  long batch stamped earlier can commit after a later one - so the godoc tells a walk to keep its newest bound a few
  seconds behind now. Neither list has a cursor or a promise of a stable walk.
- **`Purge` takes the exact oldest `Limit` across shards from the archive only**, through the same merge (ascending),
  so it removes what `ListClosed` lists, and inherits the 31-day cap: a retention purge goes a month at a time, as the godoc and [Driving Flows](https://docs.dwarf.run/building-workflows/flows/) say, rather than `Purge`
  walking a longer window itself - the cap bounds what one call touches.

Pinned by `fixtures/listorder_test.go` (`ListOpen`: globally descending, and a smaller `Limit` returns exactly the
prefix) and `engine/list_test.go` (each list reading its own tables, `ListOpen`'s order across its status branches,
`ListClosed`'s order, window, clamp and cap, the stale day, the merge across shards, and the 400s of both).

**The shard set is immutable at runtime.** `SetShard` is construction-time only: it records index->DSN pairs before
`Startup` (which opens+migrates exactly those shards) and is **rejected** on a running engine, so the set never
changes after `Startup`. Callers therefore size per-shard state from `e.db.Indices()`/`NumShards()` with no
concurrency concern - the sparse indices cannot index a slice directly, so per-shard scratch under `OnEach` uses
`shardOrdinals()` (index -> ordinal position) and writes distinct slice elements, race-free. Changing the set
takes **two rolling restarts** of every replica and no maintenance window: a shard is added cordoned, so that every
replica can route to it, before any replica places a flow on it, and retired cordoned until none of its flows is needed
([Resharding](https://docs.dwarf.run/operating/resharding/)). One restart is not enough: a flow key
encodes its shard (`{shard}-{hour}-{id}-{token}`), so a flow created on a shard unknown to a peer replica is unroutable
(404) there - and there is no cross-replica agreement on the set nor any rebalancing of existing flows (they stay on
their original shard). Doing dynamic growth *correctly* - cross-replica agreement plus rollout sequencing - was
designed but deliberately deferred; until then the set is fixed per process.

**What one impaired shard costs the others** (`impairedshard_test.go`, PostgreSQL behind a TCP proxy that refuses,
slows or stops answering one of two shards). The healthy shard's dispatch, Create, Await, Snapshot and History keep
their pace, and the replica's goroutines and crew stay where they were: each shard's piston, janitor and turnstile
are its own, and an impaired shard's piston stops refilling its partition, so the workers it can tie up are bounded by
what was cached. New flows route around a refused or hung shard once this replica's Sonar reads it as blind
(placement, above), and around a slow one only while a slow pass makes it read blind. Three things still couple the
shards, each open rather than settled:
- **The lists read every shard:** `ListOpen` fails whole when one shard does, waiting out its ctx on a hung one.
  `ShardInfo` reports each shard on its own.
- **Startup opens and migrates every shard:** it fails at once against a refused shard and waits without bound on a
  hung one, so a replica cannot start to serve the healthy shard while another is down.
- **Shutdown waits for every step in flight:** a step blocked on a hung shard's statement holds it until the shard
  answers.

## Test-only instrumentation seams (`engine/engineundertest.go`)

Fault injection and execution checkpoints, inert in production: the rules for consulting, naming and waiting on
them live in `internal/diagnostics/CLAUDE.md`, and the accessors a test reaches the engine through in
`internal/accessors`.
