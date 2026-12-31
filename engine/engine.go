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
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"log/slog"

	"github.com/microbus-io/dv8"
	"github.com/microbus-io/dwarf/internal/candidates"
	"github.com/microbus-io/dwarf/internal/claimstracker"
	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/graphcache"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/internal/peers"
	"github.com/microbus-io/dwarf/internal/piston"
	"github.com/microbus-io/dwarf/internal/planner"
	"github.com/microbus-io/dwarf/internal/staterefs"
	"github.com/microbus-io/dwarf/internal/workers"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/seamster"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// ShardSummary is the health of a single database shard, as ShardInfo found it: whether it answers, and how fast.
type ShardSummary struct {
	// Index is the shard's index, as declared in its ShardSpec.
	Index int `json:"index,omitzero"`
	// Error is the failure of a trivial query to the shard, empty when the shard answered.
	Error string `json:"error,omitzero"`
	// Latency is how long a trivial query to the shard took, the wait for a free connection included. For a shard that
	// failed, it is how long the failure took. In JSON it is "latencyMillis", an integer number of milliseconds rounded
	// to the nearest one, and left out if that is 0.
	Latency time.Duration `json:"-"`
}

// shardSummaryJSON is ShardSummary's JSON form: its fields but Latency, which goes as whole milliseconds.
type shardSummaryJSON struct {
	*shardSummaryFields
	LatencyMillis *int64 `json:"latencyMillis,omitzero"`
}

// shardSummaryFields is ShardSummary without its methods, so the JSON form can embed it without recursing.
type shardSummaryFields ShardSummary

// MarshalJSON encodes the summary, Latency as "latencyMillis".
func (s ShardSummary) MarshalJSON() ([]byte, error) {
	return jsonv1.Marshal(s)
}

// MarshalJSONTo writes the summary as MarshalJSON describes.
func (s ShardSummary) MarshalJSONTo(enc *jsontext.Encoder) error {
	w := shardSummaryJSON{shardSummaryFields: (*shardSummaryFields)(&s)}
	if ms := s.Latency.Round(time.Millisecond).Milliseconds(); ms != 0 {
		w.LatencyMillis = &ms
	}
	return json.MarshalEncode(enc, w, json.StringifyNumbers(false), json.WithMarshalers(new(json.Marshalers)))
}

// UnmarshalJSON decodes the summary, Latency from "latencyMillis". An absent field leaves the value as it was.
func (s *ShardSummary) UnmarshalJSON(data []byte) error {
	return json.Unmarshal(data, s)
}

// UnmarshalJSONFrom reads the summary as UnmarshalJSON does.
func (s *ShardSummary) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	w := shardSummaryJSON{shardSummaryFields: (*shardSummaryFields)(s)}
	// Read whole and decoded on its own: with options of its own on the caller's decoder, encoding/json loses the error.
	data, err := dec.ReadValue()
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, &w); err != nil {
		return err
	}
	if w.LatencyMillis != nil {
		s.Latency = time.Duration(*w.LatencyMillis) * time.Millisecond
	}
	return nil
}

// The values of a step's parked column: why its dispatch is held. A step at parkedSubgraph is running and waits on a
// subflow; one at parkedAsleep is pending and waits out a sleep or a backoff longer than the park lead, until the
// wake job unparks it shortly before it is due.
const (
	parkedNone     = 0
	parkedSubgraph = 1
	parkedAsleep   = 2
)

// The bounds of the two parsed-graph cache layers. Memory is bounded by graphCacheGraphs parses, since the
// per-flow layer holds only weak pointers (~150 bytes an entry).
const (
	graphCacheFlows  = 1 << 16
	graphCacheGraphs = 4096
)

// Engine runs workflows against a set of SQL databases, the shards. Make one with [NewEngine], or in a test with
// [NewEngineUnderTest], configure it with its Set methods, and then call Startup.
//
// Finish the configuration before you call Startup. Once Startup has returned nil, every operation is safe for
// concurrent use.
type Engine struct {
	// Dependencies (set before Startup)
	host Host
	// meterProvider and tracerProvider are the configured providers, nil for the global ones; Startup resolves
	// them into diags.
	meterProvider  metric.MeterProvider
	tracerProvider trace.TracerProvider
	metrics        *engineMetrics
	// diags is what this engine and every component it builds report through: the logger, the seams, and the
	// providers, meter and tracer Startup resolves - the meter held so every component records into one
	// instrumentation scope rather than deriving its own from the provider.
	diags *diagnostics.Diags

	// Shard registry (construction-time only): shard index -> spec. Sparse - indices must be unique and
	// >= 1 but need not be contiguous. Guarded by shardsLock; empty means one default shard at Startup.
	shardsLock sync.Mutex
	shardSpecs map[int]ShardSpec

	// Configuration. Only timeBudgetMs is set by a caller after Startup; the engine itself moves workers.
	workers                atomic.Int32
	workersSet             atomic.Bool // SetMaxWorkers was called: skip the derived default
	timeBudgetMs           atomic.Int64
	maxPriority            int           // construction-time only, see SetMaxPriority
	retentionDays          int           // construction-time only, see SetRetention
	flowExpiration         time.Duration // construction-time only, see SetFlowExpiration; 0 is off
	refillIntervalOverride atomic.Int64  // bench override (nanoseconds): pins every piston's cycle period; <=0 = derive

	// engineID is a random positive identifier minted per engine instance (fresh on every restart). It is
	// this replica's identity in the shared dwarf_peers registry - the primary key its Sonars own a row
	// under - and it is stamped on every flow/step INSERT (creator) and overwritten by the claim CAS
	// (claimer). Deliberately unindexed: lease recovery reads a claimer to tell a gone owner's steps
	// (recoverLostOwners) and a previous run's of this id (previousRun), over the running steps it scans anyway.
	engineID int64
	// runID names this run - one Startup to its Shutdown - minted by each Startup: positive, and never 0, which a step
	// no run has claimed holds. The claim stamps it beside engineID, and the Sonar writes it on this replica's registry
	// row, so a pinned engineID's restart is a new run: a step whose run no fresh row names is a gone owner's
	// (recoverLostOwners), and one claimed under engineID by another run a previous run's (previousRun). Compared as
	// an identity, never through a clock.
	runID int64

	// stateCacheBytes is the SetStateCacheSize override of the budget of the replica's one resolve cache,
	// which every shard's Linker reads through; 0 derives it from the process's memory limit (stateCacheBudget).
	stateCacheBytes int64

	// flowsStartedCount / flowsClosedCount count this replica's flow starts and closes beside the
	// dwarf_flows_started / dwarf_flows_closed counters, readable with no meter configured. They are per
	// replica - a flow started on one is closed by whichever dispatches its last step - so only a sum over
	// every engine in a process means anything: the load generator sums FlowsClosed (accessors) over its
	// in-process engines to bound outstanding flows, and a test with one engine compares the two.
	flowsStartedCount atomic.Int64
	flowsClosedCount  atomic.Int64

	// cohortLocks serializes a fan-out cohort's arrivals THROUGH THIS PEER, so its siblings queue on a Go
	// lock holding no database connection instead of on the spawn step's row lock each holding one. The
	// arrival bump takes that row's write lock and holds it to COMMIT (processStep's transition tx, and the
	// failure-side twin in failStep), so without this every sibling of a wide cohort ties up a connection in
	// lock-wait - measured at fan-out width 64 as ~85% of the pool trapped and throughput inverting past
	// width 16. Taking the stripe before the tx opens (the spawn id is known from the claim) drops the pool's
	// exposure to one in-flight arrival per peer, R across the fleet; the row stays the cross-peer source of
	// truth, so the count and the fan-in trigger are unchanged. A fixed striped array, never resized - see
	// cohortLockStripe. Only the DIRECT (bottom) cohort level is taken here; propagateCohortFailure's ancestor
	// bumps walk UP and stay DB-serialized, which is why one leaf-level stripe per worker cannot form a cycle.
	// Each stripe is a FIFO lock whose waiters wait no longer than their leases - see cohortStripe.
	cohortLocks [cohortLockStripes]cohortStripe
	// fanInHoldAt is how many of this replica's workers may wait at one cohort's fan-in before the cache holds the
	// cohort's lineage (enterFanIn): half the cache's capacity, re-set wherever the cache is sized. Zero holds
	// nothing.
	fanInHoldAt atomic.Int64

	// claims holds the steps this replica has a claim CAS in flight on - the intra-peer half of candidate
	// de-duplication, whose cross-peer half is the step_id partition (see partitionPredicate).
	//
	// It exists because the selection predicate filters COMMITTED state: a claim that has been issued but
	// not committed still reads `pending` with a free lease, so the refiller's next pass legitimately
	// re-selects it and a second worker pays a full round trip to lose the CAS. No SQL filter can see an
	// uncommitted write; only this process knows. Measured at R=1 (no peers at all): 7.3% of claims wasted
	// when scanning flat-out, and 0% once passes are spaced past the in-flight window - so the whole
	// baseline is this one effect.
	//
	// Same move as cohortLocks: keep the database row as the source of truth and use a Go structure to
	// avoid paying a round trip to rediscover what this process already knows. Strictly ADVISORY - the CAS
	// remains the only thing that grants a step, so a missed entry costs one wasted round trip and a stale
	// one costs a skipped candidate the next pass re-selects; neither is a correctness question, which is
	// what keeps this consistent with the cache's hints-not-ownership rule. The two-generation window holds
	// a reservation 2-4s (over the max scan floor between refill passes, so a step is never re-selected
	// while its own claim is still in flight) and expires it with no per-entry sweep - see the package doc.
	claims *claimstracker.Tracker

	// actors is the run's actors by shard (actors.go): Startup builds and publishes a fresh map, so a host already
	// serving while it runs reads none or the whole of it - a map assigned in place under that read is a fatal throw. Each published map is read-only. runDayLength is the run's archive day, in
	// nanoseconds, stored with it.
	actors       atomic.Pointer[map[int]*shardActors]
	runDayLength atomic.Int64

	// Peer discovery: each shard's Sonar (shardActors.sonar) owns this replica's row in that shard's dwarf_peers
	// registry and publishes what reading it implies - how many replicas hold connections to the shard (its pool
	// divisor) and which residue class of step_id this replica selects there (its work divisor). sonarCancel stops
	// their loops. See peers.go and internal/peers.
	sonarCancel context.CancelFunc
	sonarPool   sync.WaitGroup
	// reconcileStop ends the loop that keeps the derived pool sizes in step with what the Sonars observe.
	reconcileStop   chan struct{}
	reconcileWorker sync.WaitGroup
	// lastAppliedSlots is the per-shard role (slotsOn) the pools were last derived with, to skip no-op
	// recomputes. Written and read only under poolsLock, so a plain map needs no synchronization of its
	// own. Per shard because the roles are: a fleet change on one shard must not re-push every other
	// shard's unchanged sizes, and an unchanged one must not mask a change elsewhere.
	lastAppliedSlots map[int]int
	// heldDivisors is, for each shard this replica stopped dispatching while its workers still had steps in
	// flight there, the divisor its held pool was last sized with: the pool and turnstile keep a share until
	// those steps finish. Owned by poolsLock.
	heldDivisors map[int]int
	// fleetOverLimit is whether checkFleetFits last found the fleet over a shard's server connection limit.
	// Owned by poolsLock.
	fleetOverLimit map[int]bool
	// poolsLock serializes every APPLICATION of a pool size (recomputePools). Deduping the recompute on
	// lastAppliedSlots is not enough: two registry readings microseconds apart during a rolling deploy each
	// derive a different split, and nothing orders their pushes, so the wider-share sizes can land AFTER the
	// narrower ones and leave every replica over-connecting the shard - sticky until the next fleet change.
	// Holding this across read-of-roles + push makes the last writer win with the value it actually read.
	// Lock order: poolsLock -> shardsLock (the Sonars' readings are lock-free loads).
	poolsLock sync.Mutex

	// Database
	db database.ShardSet
	// testConnCap caps each shard's pool (and reserves that much global connection budget) in test mode,
	// so parallel per-test engines against one server stay under its max_connections. Seeded from
	// defaultTestConnCap; 0 disables it. Only ever consulted when testHashedID != "".
	testConnCap int
	// testHashedID is the hashed test database id when the engine is in test mode (NewEngineUnderTest,
	// keyed by the test name it was given), empty in production. It becomes Config.TestID at Open, wrapping
	// each shard in an isolated test database. Written once at construction, read only after
	// started.Load()==true, so the atomic started flag is the happens-before barrier.
	testHashedID string

	// Candidate cache and worker pool. `workers` is the pool's MAXIMUM (the completion-storm ceiling, or an
	// explicit SetMaxWorkers); the pool is grow-on-demand: initRuntime spawns `workersResident` (2 x conns,
	// floored at 64), and a worker that takes a candidate and leaves nobody idle spawns one more, up to the
	// max. The candidate cache and its refill scan are sized from `workersDispatch` (8 x conns), never from
	// the max: a worker blocked in a long ExecuteTask holds no connection, so the ceiling can be large
	// without the cache paying for it.
	cache candidates.Cache
	// crew runs processStep on the candidates it pops, once initRuntime has published it; nil before. The engine
	// supplies both sizing numbers. Atomic: the metrics callback and a Shutdown's cutoff read it from goroutines of
	// their own.
	crew atomic.Pointer[workers.Crew]
	// drainStop is closed first in stopTakingWork, before anything waits on the crew.
	drainStop chan struct{}
	// workersDispatch is the candidate cache's sizing input, and workersResident the eagerly spawned worker
	// count the crew never shrinks below; both resolved at Startup.
	workersDispatch int
	workersResident int
	// dbPhaseWorkers counts how many workers are inside a metered DATABASE PHASE right now, indexed
	// 0=enter 1=exit. See enterDBPhase for why it is not derivable from anything that already existed.
	// There is deliberately no high-water companion: a lifetime peak is a constant within hours of
	// startup, while max_over_time on this gauge gives a WINDOWED peak, which is the useful form.
	dbPhaseWorkers [2]atomic.Int64

	// inFlightStateBytes / inFlightStateSteps are the state payload this replica is holding across host
	// calls RIGHT NOW, and how many carriers hold it - the two halves of dwarf_state_in_flight_bytes and
	// _steps. Maintained by execute around the ExecuteTask call only.
	//
	// They measure the JSON the carrier was built FROM, not the decoded maps that actually occupy the
	// heap - the decoded size cannot be had cheaply (re-marshalling costs a full encode per dispatch and
	// still reports wire size; walking the structure is expensive and approximate). That is the right
	// proxy precisely BECAUSE it is invariant to how state is represented in memory: read against the Go
	// heap it yields the decode expansion factor, which is the quantity every held-state decision turns on
	// and which no instrument currently reports.
	inFlightStateBytes atomic.Int64
	inFlightStateSteps atomic.Int64

	// Candidate supply: one piston per shard (shardActors.piston), each cycling its own database on its own clock
	// with no barrier against its peers. They share the planner (each shard's tally retained, so every shard plans
	// against the merged picture without waiting for the slowest) and the candidate cache. The planner is built
	// fresh per run with the actors.
	//
	// pistonCancel stops them: piston.Run ends on ctx alone, and the lifetime ctx is deliberately not
	// cancelled until every other goroutine has drained, so the pistons need a cancellable child of it.
	planner      *planner.Planner
	pistonCancel context.CancelFunc
	pistonPool   sync.WaitGroup

	// Per-band backlog gauges: the shard's leader refreshes them in the background (backlogLoop) and the
	// metrics callback reads the cache. backlogBands remembers every band reported per shard, so one that
	// empties reads zero rather than vanishing. backlogWanted is set by the first collection; the loop
	// queries nothing before it.
	backlogMu      sync.Mutex
	backlogByShard map[int]shardBacklog
	backlogBands   map[int]map[string]bool
	backlogWanted  atomic.Bool
	backlogCancel  context.CancelFunc
	backlogWorker  sync.WaitGroup

	// Janitors: one per shard for the run (shardActors.janitor), active where this replica dispatches the shard -
	// applyRole resumes and pauses them. janitorJobsBuilt, under janitorMu, is the settings their jobs were built
	// with. janitorCancel ends their run. janitorIdle replaces every job's idle wait for a test; janitorManual starts
	// no job goroutine, for a test that runs the jobs through drainJanitors.
	janitorMu        sync.Mutex
	janitorJobsBuilt janitorSettings
	janitorCancel    context.CancelFunc
	janitorIdle      time.Duration
	janitorManual    bool

	// Archive goroutine: refreshes the catalog of each shard's archive days (shardActors.archive) where this replica
	// does not dispatch; the janitor's archive retention keeps the days elsewhere. archiveDayOverride, when set,
	// replaces the day's length for a test or a benchmark (setArchiveDay). noReapQuiet, set in test mode, lets the janitor's archiving jobs
	// archive into their day however late they run (their quiet margin off), so a test's round near midnight, or on a
	// day of seconds, does what it does at noon. archiveCancel stops the loop between its statements.
	archiveDayOverride time.Duration
	noReapQuiet        bool
	archiveCancel      context.CancelFunc
	archiveWorker      sync.WaitGroup

	// Await latch: one board per shard for callers to park on (shardActors.latch), each with a detector goroutine
	// that asks its shard which of those flows have settled. A stop this replica commits reaches its board instantly
	// through signalStop; the detector is what makes a PEER's stop observable. latchCancel stops the detectors,
	// abandoning a sweep in flight.
	latchCancel context.CancelFunc
	latchWorker sync.WaitGroup

	// Parsed graphs, so a dispatch reads no graph column. The graph JSON is frozen at flow creation, so an entry
	// never goes stale.
	graphs *graphcache.Cache
	// State-ref linkers, one per shard (shardActors.linker): they decide which state fields a successor step stores
	// by reference rather than by value, and resolve those references back. Per shard because a step id is only
	// unique within one. They share stateCache, one budget of resolved bytes for the whole replica, so it goes to
	// the shards this replica dispatches rather than being split among shards it may never run.
	stateCache *staterefs.Cache

	// Lifecycle
	started        atomic.Bool
	lifetimeCtx    context.Context
	lifetimeCancel context.CancelFunc
	// lifecycleMu is held by Startup and by the stop Shutdown starts, for the whole of each, so neither runs while the
	// other is under way. started cannot say so: it is false throughout a stop, and true inside a Startup that can
	// still fail. No Shutdown caller takes it: each waits on stopped instead, bounded by its own context.
	lifecycleMu sync.Mutex
	// stopRequested is set by the first Shutdown and never cleared. From then on nothing is claimed, Startup refuses,
	// and the construction-time setters refuse. stopped is closed when the stop that Shutdown started has finished.
	stopRequested atomic.Bool
	stopped       chan struct{}
	// The calls to exported operations in flight (admitIngress), each by the cancel of the context it runs on, so
	// Shutdown can end them and wait for them (closeIngress). ingressDrained's lock is ingressMu; it wakes Shutdown as
	// the last call returns. Owned by ingressMu, which also orders the check of started with the count-in.
	ingressMu      sync.Mutex
	ingress        map[uint64]context.CancelCauseFunc
	ingressNext    uint64
	ingressDrained sync.Cond

	// Recovery/await/reap timing. Effectively constants in production (defaulted in NewEngine, then
	// read-only); a white-box test shortens one directly, before Startup for the one read once at Startup
	// (recoveryInterval), so an otherwise minutes-long path is observable.
	leaseMargin         time.Duration // added to a step's budget when sizing the crash-recovery lease (defaultLeaseMargin)
	rerunMargin         time.Duration // added to an abandoned host call's deadline before its step runs again (defaultRerunMargin); held to leaseMargin (rerunAfterArgs)
	latchSweepInterval  time.Duration // Await latch detector cadence - the bound on cross-replica wake (50ms)
	awaitDefaultBudget  time.Duration // how long Await blocks when the caller's ctx carries no deadline (15m)
	recoveryInterval    time.Duration // lease recovery's and orphan repair's interval; the wedge sweep's is wedgeSweepEvery of them; read once at Startup (1m)
	parkWedgeThreshold  time.Duration // min age before a parked step is treated as wedged (5m)
	orphanFlowThreshold time.Duration // quiet time before a stranded flow with no step to replay is reported orphaned (5m)
	peerLossPatience    time.Duration // how long a shard's registry must have been healthy before the recovery passes take back a gone owner's live lease (peers.PruneHealthyFor)
	peerLossClaimAge    time.Duration // how long ago a gone owner's step must have been written before the recovery passes take it back early (peers.StragglerAge)
	deletionGrace       time.Duration // DeleteOnCompletion linger window before reap (1m)
	archiveGrace        time.Duration // how long a closed root stays in the live tables before it is archived (1m)
	sweepOverdue        time.Duration // how long past due a root waits before a sweep takes it (30s)
	stopBackstop        time.Duration // how long after a stopping tree's walk ends it is walked again (stopBackstop)
	reapBatch           int           // due roots one janitor batch considers (500)
	reapBatchRows       int           // about how many rows one janitor batch moves, at least one tree (4000)
	reapBatchBytes      int           // about how many payload bytes one janitor batch moves, at least one tree (16 MiB)
	reapStageRows       int           // the tree size above which archival is staged (256k); 0, never
	reapStageBytes      int           // the tree payload above which archival is staged (128 MiB); 0, no byte threshold
	maxFanOutWidth      int           // the most branches one fan-out spawns (maxFanOutWidth); lower only in a test
	// purgeChunk is how many roots one Purge statement marks, at most database.MaxListIDs, the most one bound list
	// holds; a field so a test can drive several chunks.
	purgeChunk int
	// The expiration pass (expiration.go), which the janitor's expiration job runs: how long one pass may keep reading
	// and starting terminations (30s), and how many rows one page of its walk reads (256).
	expireBudget       time.Duration
	expirePage         int
	leaseRecoveryBatch int // ids per lease-recovery reset, at most database.MaxListIDs (2000)
	maxPayloadBytes    int // largest JSON value written into one payload column (maxPayloadBytes)
	// persistBackoff is the outcome-write retry schedule (1s doubling to 32s, a minute in all), exponential
	// because the errors it exists for - a dropped connection, a failover - clear in seconds to tens of seconds. A
	// longer ladder would be slow to report a permanent failure. A per-engine field (not a package var) so a test
	// shortens it on its own engine without racing a parallel peer.
	persistBackoff []time.Duration
}

// defaultTestConnCap seeds every engine's test-mode per-shard connection cap (see the testConnCap field).
// A test that must observe the real derived pool sizes (the pool-sizing tests) sets e.testConnCap = 0 on
// its own engine before Startup. Inert outside test mode (only consulted when testHashedID != "").
const defaultTestConnCap = 4

// NewEngine creates an engine that is not started. Register a host with SetHost and at least one shard with SetShard,
// and then call Startup.
//
// Unless a Set method changes it, a task has a time budget of 2 minutes, there are 5 priorities, closed flows are
// archived for 30 days, open flows never expire, and nothing is logged.
func NewEngine() *Engine {
	e := &Engine{
		claims:      claimstracker.New(),
		testConnCap: defaultTestConnCap,
		stopped:     make(chan struct{}),
	}
	e.workers.Store(64)
	e.timeBudgetMs.Store(int64(2 * time.Minute / time.Millisecond))
	e.maxPriority = piston.DefaultMaxPriority
	e.SetEngineID(int64(rand.Uint64() >> 1)) // positive, 63 bits of entropy
	// Empty, not seeded: "nothing derived yet" per shard. Startup reads each shard's count, sizes its pool
	// directly, and records it here; the reconcile loop then dedupes against that.
	e.lastAppliedSlots = map[int]int{}
	e.fleetOverLimit = map[int]bool{}
	e.heldDivisors = map[int]int{}
	e.ingress = map[uint64]context.CancelCauseFunc{}
	e.ingressDrained.L = &e.ingressMu
	e.leaseMargin = defaultLeaseMargin
	e.rerunMargin = defaultRerunMargin
	// The detector's cost scales with concurrent AWAITERS, not with step throughput - one small indexed
	// IN-lookup per shard holding one, and nothing at all when nobody is waiting - so the cadence is picked
	// from what a synchronous caller wants rather than from what the engine can afford. 50ms puts a
	// cross-replica Run at +25ms on average, which is under the noise of the work it is waiting for.
	e.latchSweepInterval = 50 * time.Millisecond
	// Applied only when the caller names no deadline of its own. Long by design: a parked caller costs no
	// query (it rides the detector's existing per-shard lookup), so the only thing a short budget would buy
	// is cutting short a wait somebody legitimately asked for.
	e.awaitDefaultBudget = 15 * time.Minute
	e.persistBackoff = []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second}
	e.recoveryInterval = time.Minute
	e.parkWedgeThreshold = 5 * time.Minute
	e.orphanFlowThreshold = 5 * time.Minute
	e.peerLossPatience = peers.PruneHealthyFor
	e.peerLossClaimAge = peers.StragglerAge
	e.deletionGrace = 1 * time.Minute
	e.archiveGrace = 1 * time.Minute
	e.sweepOverdue = janitor.DefaultSweepOverdue
	e.stopBackstop = stopBackstop
	// A batch under about 0.25 s on a 32 vCPU PostgreSQL under a saturated bench, where a transaction moved about
	// 13 us a small row and 7.8 ms a MB of payload: 4,000 rows and 16 MiB together take ~0.18 s. The roots are one
	// bound list of a length database.IDList pads to (500), and a large tree's chunk deletes or copies its step ids in
	// two lists of database.MaxListIDs. A tree past the staging threshold is copied a batch at a time; one below it
	// moves whole, alone in its batch if it must - up to ~3.4 s at 256k small rows, ~1 s at 128 MB, neither of which
	// moved the bench's commit latency.
	e.reapBatch = 500
	e.reapBatchRows = 4000
	e.reapBatchBytes = 16 << 20
	e.reapStageRows = 256 << 10
	e.reapStageBytes = 128 << 20
	e.maxFanOutWidth = maxFanOutWidth
	e.purgeChunk = database.MaxListIDs
	e.expireBudget = 30 * time.Second
	e.expirePage = 256
	e.retentionDays = defaultRetentionDays
	e.leaseRecoveryBatch = database.MaxListIDs
	e.maxPayloadBytes = maxPayloadBytes
	// Test-only instrumentation seams (see engineundertest.go), enabled under testing.Testing(). Every consult is a
	// lock-free bool read in production. The per-flow flow-row-write counter is a counting checkpoint on these same
	// seams (Visits); it holds no engine-side state.
	e.diags = diagnostics.New()
	e.diags.SetSeams(seamster.New(testing.Testing()))
	return e
}

// --- Configuration setters ---
//
// Setters split into Live (callable any time) and construction-time-only (rejected after Startup, and after Shutdown).

// configFrozen reports whether the construction-time-only setters refuse: once the engine has started, and for good
// once Shutdown has been called, since an engine does not start again.
func (e *Engine) configFrozen() bool {
	return e.started.Load() || e.stopRequested.Load()
}

// errSetAfterStartup is the error the construction-time-only setters return on an engine that is not new.
func errSetAfterStartup(what string) error {
	return errors.New("%s cannot be changed after Startup", what, http.StatusConflict)
}

// ShardSpec declares one database shard: what the engine cannot find out about it by itself. [Engine.SetShard]
// registers it. Declare the same shards, with the same values, on every replica.
type ShardSpec struct {
	// Index identifies the shard. It must be at least 1 and unique, but the indices need not be contiguous: shards 1
	// and 99 are fine. The key of every flow holds the index of its shard, and leads to the flow's database by it. An
	// index must therefore stand for the same database on every replica and after every restart.
	Index int `json:"index,omitzero" dv8:"val>=1"`
	// DSN is the connection string of the shard's database. Its form tells the engine the type of the database. It is
	// not a template, so a percent-encoded credential, such as "p%40ss" for the password "p@ss", works as it is. The
	// engine reads and writes all times in UTC, so on MySQL and MariaDB it replaces the loc parameter with UTC. An
	// empty DSN fails Startup.
	//
	// Under NewEngineUnderTest the DSN is a template instead: a "%d" in it is replaced with the shard's index, which
	// gives each shard a test database of its own. An empty DSN then stands for the one in the SEQUEL_TESTING_DSN
	// environment variable, or for a SQLite database in memory if that is not set.
	DSN string `json:"dsn,omitzero"`
	// MaxConnections is the shard's connection budget. The replicas that run the shard's tasks, at most two at a time,
	// split it between them. Every other replica holds one or two connections of its own outside the budget, and each
	// of the two takes at least two, so the total can be a little higher.
	//
	// At 0, the engine derives the budget at Startup: 250 connections, rising to 500 as the round trip to the database
	// grows from 0.25 ms to 1 ms, but at most half of the server's own connection limit. If the limit cannot be read,
	// that cap does not apply, and the engine logs a warning. On SQLite the derived budget is always 8.
	//
	// A value above 0 is used as it is, even if it is over the server's limit. Set it to give a large database more, or
	// a shared one less: a 64-vCPU server gains throughput up to about 500 connections even when it is close. If
	// several shards are databases on one server, each derives its budget as if it had the server to itself, so set the
	// budgets explicitly. A negative value is refused. Declare the same value on every replica.
	MaxConnections int `json:"maxConnections,omitzero" dv8:"val>=0"`
	// Weight is the shard's share of the new flows, relative to the other shards. 0 means 1, so to give a shard no new
	// flows, set Cordoned instead. A negative weight and one above 1,048,576 (2^20) are refused. For a smaller share,
	// use a fraction. Give a larger database a larger weight.
	//
	// While every shard that is not cordoned has a weight of 1, a replica creates a flow on one of the shards whose
	// tasks it runs itself, if there are any. The flows then spread by where the Create calls arrive, and a single
	// replica that creates every flow fills only its own shards. If any of these weights is not 1, every replica
	// creates flows on all shards that are not cordoned, in proportion to their weights. The first task of a flow can
	// then start a little later, once a replica that runs the shard's tasks finds it.
	//
	// A replica leaves out a shard that has not answered it for about half a second, whatever the shard's weight, until
	// it answers again. If none answers, it chooses among all of them. The metric dwarf_placement_skipped counts the
	// flows that were created elsewhere for this reason, by the shard that was left out.
	Weight float64 `json:"weight,omitzero" dv8:"val>=0,val<=1048576"`
	// Cordoned keeps new flows off the shard, for one that is overloaded or about to be retired. The flows already on
	// it run on, and their subgraphs, and what Continue and Fork make from them, are still created there. While every
	// shard is cordoned, Create and Run return a 503.
	Cordoned bool `json:"cordoned,omitzero"`
}

// maxWeight bounds a shard's placement weight. It feeds a weighted pick over a running sum, and finite weights can
// still sum to infinity (two at 1e308), which sends every placement draw to whichever shard comes last in map
// order. A share needs a ratio, not a magnitude, so the bound costs nothing; a fraction expresses a smaller share.
// The tag on ShardSpec.Weight enforces it, and refuses a NaN; the tests pin the tag to this value.
const maxWeight = 1 << 20

// SetShard registers a database shard. Call it once for each shard, before Startup, which opens and migrates them all.
// At least one is required, except under [NewEngineUnderTest], where the default is a single shard 1 in a test
// database.
//
// It returns a 400 for a spec with a value out of range, and a 409 for an index that is already registered, which
// cannot be replaced. Once the engine has started, or Shutdown has been called, it returns a 409. The connection string
// is checked only at Startup, which fails if it is empty, or with a 400 if two shards have the same one. Never point
// two shards at one database.
//
// To change the shards of a running deployment without a maintenance window, restart every replica twice, since a
// replica that does not know a shard answers a 404 for the flows on it:
//
//   - To add a shard, restart every replica with the shard Cordoned, and then again with it not Cordoned.
//   - To retire a shard, restart every replica with it Cordoned. Once none of its flows is needed any more, archived
//     ones included, restart them without it.
func (e *Engine) SetShard(spec ShardSpec) error {
	if e.configFrozen() {
		return errSetAfterStartup("shards")
	}
	if err := dv8.Validate(context.Background(), &spec); err != nil {
		return errors.Trace(err)
	}
	e.shardsLock.Lock()
	defer e.shardsLock.Unlock()
	if _, ok := e.shardSpecs[spec.Index]; ok {
		return errors.New("shard %d is already set", spec.Index, http.StatusConflict)
	}
	if e.shardSpecs == nil {
		e.shardSpecs = map[int]ShardSpec{}
	}
	e.shardSpecs[spec.Index] = spec
	return nil
}

// SetMaxWorkers sets the most tasks that this engine runs at once, in place of the maximum that it derives. Most
// deployments do not need it. Reasons to set it are memory, since each running task holds its flow's state, a
// deliberately lower concurrency, and tests: with SetMaxWorkers(1) an engine runs one task at a time.
//
// n is only a maximum. The engine starts with a small number of workers, never more than n, and adds more when tasks
// wait. The derived maximum can be hundreds of thousands. It is the number of tasks that could all finish at the same
// moment, as when a service that they all wait for recovers, and still be recorded within 30 seconds. It follows from
// the connections that the engine has to each shard and the round trip that Startup measures, not from how long tasks
// take. You may set a higher n, for more long tasks at once. The engine then logs a warning, since in such a moment
// some tasks may run twice.
//
// With SetMaxWorkers(0) the engine runs no tasks: it only creates, awaits and reads flows, which other replicas have to
// run. It holds up to two connections to each shard.
//
// It returns a 400 if n is negative or over 2,147,483,647. Call it before Startup: once the engine has started, or
// Shutdown has been called, it returns a 409.
func (e *Engine) SetMaxWorkers(n int) error {
	if e.configFrozen() {
		return errSetAfterStartup("workers")
	}
	if n < 0 {
		return errors.New("workers must be >= 0", http.StatusBadRequest)
	}
	if n > math.MaxInt32 {
		return errors.New("workers must fit in an int32", http.StatusBadRequest)
	}
	e.workers.Store(int32(n))
	e.workersSet.Store(true)
	return nil
}

// SetEngineID gives this replica an identity that stays the same across its restarts, in place of the random one that
// each new engine gets. The replicas that share a database agree by these identities on which of them run each shard's
// tasks.
//
// The random identity is right for most deployments, also for several engines in one process. Its cost is that a
// replica that crashed still counts for a while beside the one that replaces it, and keeps its place if it ran a
// shard's tasks. With a stable identity, the restarted replica takes over that place at once. It also takes back the
// tasks that the crash interrupted, on the shards whose tasks it runs, soon after the restart rather than when their
// time limits run out. Such a task still waits until 30 seconds after its own deadline before it runs again, as the
// first run may still be going on where the host sent it.
//
// The id must be positive, or SetEngineID returns a 400, and unique among the replicas that share a database at the
// same time. Two live replicas with the same id count as one, so they open too many connections, and each takes the
// other's running tasks for those of its own crashed run and has them run again. Start a replica under an id only once
// the previous one with that id has stopped: its process is gone, or its Shutdown returned nil. If you do not have a
// value that is certain to be stable and unique, such as the ordinal of a stateful set, keep the random default.
//
// Call it before Startup: once the engine has started, or Shutdown has been called, it returns a 409.
func (e *Engine) SetEngineID(id int64) error {
	if e.configFrozen() {
		return errSetAfterStartup("engine id")
	}
	if id <= 0 {
		return errors.New("engine id must be positive", http.StatusBadRequest)
	}
	e.engineID = id
	return nil
}

// SetStateCacheSize sets how much memory, in bytes, the engine may use to keep large state fields that it has written
// or read, so that the steps that need them next do not read them from the database. A smaller size costs more reads
// and changes nothing else.
//
// One cache serves all shards of the engine. Each field counts as its size plus a few hundred bytes, and a field that
// is larger than the whole cache is not kept. The cache holds at most 1,048,576 fields. A field that is not read for 5
// minutes expires, but its memory is released only by a later use of the cache.
//
// The default is a tenth of the memory that the process may use. That is GOMEMLIMIT if it is set, and otherwise, on
// Linux, the lowest of the cgroup limits and the physical memory. If neither is known, as on other systems without
// GOMEMLIMIT, the default is 1 GiB. Several engines in one process each take that much, so set the size explicitly
// there.
//
// Go lets the heap grow to about twice what is in use before it collects garbage, so a full cache can take up to twice
// its size. Set GOMEMLIMIT to bound the whole process.
//
// It returns a 400 if bytes is not positive. Call it before Startup: once the engine has started, or Shutdown has been
// called, it returns a 409.
func (e *Engine) SetStateCacheSize(bytes int64) error {
	if e.configFrozen() {
		return errSetAfterStartup("state cache size")
	}
	if bytes <= 0 {
		return errors.New("state cache size must be positive", http.StatusBadRequest)
	}
	e.stateCacheBytes = bytes
	return nil
}

// SetTimeBudget sets how long each execution of a task may take, for the flows whose FlowOptions.TimeBudget does not
// say. The default is 2 minutes. You can also call it on a running engine: it applies to the flows that this engine
// creates from then on, while existing flows keep the budget they were created with.
//
// The budget is the deadline of the context that the host's ExecuteTask receives. It starts when the engine takes up
// the step, so the time it needs to load the step counts too. If that uses up the budget, the task fails with a timeout
// without being called.
//
// The budget must be from 1 millisecond to 24 days, or SetTimeBudget returns a 400. Any fraction of a millisecond is
// dropped. A long budget delays the recovery from a crash. If the crash of a replica is noticed, the tasks it was
// running wait until 30 seconds after their deadline before they run again, as they may still be running where the host
// sent them. If it is not noticed, they wait about 10 minutes past their deadline. For a task that waits for days, use
// Flow.Sleep or Flow.Interrupt rather than one long call.
func (e *Engine) SetTimeBudget(d time.Duration) error {
	if d < time.Millisecond {
		return errors.New("time budget must be at least 1ms (it is stored in milliseconds)", http.StatusBadRequest)
	}
	if d > maxTimeBudget {
		return errors.New("time budget must be at most %v", maxTimeBudget, http.StatusBadRequest)
	}
	e.timeBudgetMs.Store(int64(d / time.Millisecond))
	return nil
}

// maxTimeBudget is the longest time budget a flow can carry, a round 24 days. time_budget_ms is a 32-bit column, and
// the claim adds the lease margin to it in SQL (time_budget_ms + ?), which Postgres computes as a 32-bit integer: a
// budget within the margin of 2^31-1 ms is stored and then fails every claim with "integer out of range", the step
// retried forever. Do not derive it from the margin: 24 days leaves about 0.85 days below 2^31-1 ms, so the margin can
// grow without moving a limit flows already carry. maxTimeBudgetFits fails the build when it no longer fits.
// The tag on FlowOptions.TimeBudget holds a flow's own budget to it; the tests pin the tag to this value.
const maxTimeBudget = 24 * 24 * time.Hour

// maxTimeBudgetFits does not compile when the longest budget, the margin and a minute more overflow the 32-bit sum.
const maxTimeBudgetFits = uint64(time.Duration(math.MaxInt32)*time.Millisecond - maxTimeBudget - defaultLeaseMargin - time.Minute)

// defaultLeaseMargin is what a step's lease adds to its time budget: the time the step's database work after the task
// - its completion, its transition, a failure's final state - has before lease recovery or the orphan repair takes the
// step back. It bounds every database call of a dispatch (processStep's leaseDeadline), so it is long enough for the
// slowest of them: a medium call before the task and another after it. It is also what a crash costs: a step whose
// worker died is taken back at most this long after its budget ran out.
const defaultLeaseMargin = 10 * time.Minute

// defaultRerunMargin is how long past a host call's deadline its step waits before it can run again, when the engine
// takes it back while the call may still be running (rerunAfterSQL). The call's deadline is on this process's clock
// and the remote's own starts later - transport, queueing at the remote - and the remote takes a moment to act on it,
// so the margin covers both.
const defaultRerunMargin = 30 * time.Second

// maxPriorityCeiling is the largest maximum SetMaxPriority accepts. Every band up to the maximum costs the
// selection scan an index probe on every cycle, whether or not anything uses it.
const maxPriorityCeiling = 100

// SetMaxPriority sets the range of priorities that flows may use: from 1, which is served first, to max. The default is
// 5. A flow created without a priority gets the midpoint of the range, rounded down, which is 3 by default. Create
// returns a 400 for a priority above max.
//
// Use the same value on every replica that shares a database. If you lower it, or a replica with a higher one creates
// flows, the flows with a priority above max still run, after all others.
//
// It returns a 400 if max is not from 1 to 100. Call it before Startup: once the engine has started, or Shutdown has
// been called, it returns a 409.
func (e *Engine) SetMaxPriority(max int) error {
	if e.configFrozen() {
		return errSetAfterStartup("max priority")
	}
	if max < 1 || max > maxPriorityCeiling {
		return errors.New("max priority must be between 1 and %d", maxPriorityCeiling, http.StatusBadRequest)
	}
	e.maxPriority = max
	return nil
}

// defaultPriority is the priority a flow with none gets: the midpoint of the range.
func (e *Engine) defaultPriority() int {
	return (1 + e.maxPriority) / 2
}

// setRefillInterval is the benchmark override that PINS every piston's cycle period to d, replacing the
// value the engine derives from the cache capacity and the pool (deriveRefillInterval); d <= 0 restores derivation. Reached
// from the bench through internal/accessors, never by a host.
//
// The override exists for scan-rate sweeps: the period is measured, not tuned, so finding its optimum needs
// to hold it at a series of fixed values - INCLUDING values below the 20ms minimum gap, since the
// unlimited-scanning arm is one of the measured reference points (it costs 8% candidate churn and a 77% worse
// p99 while buying no throughput, and that number has to stay reproducible). So a pinned interval also lowers
// the pipeline's MinGap to match when it is the tighter of the two; restoring derivation restores the default
// gap. Without that the fuse would silently clamp every sub-20ms arm of a sweep to 20ms.
//
// Live, under poolsLock: recomputePools reads the override and then pushes cadences, so a store landing
// between the two would be overwritten by derived cadences and stay lost until the next role change.
func (e *Engine) setRefillInterval(d time.Duration) error {
	e.poolsLock.Lock()
	defer e.poolsLock.Unlock()
	e.refillIntervalOverride.Store(int64(d))
	if e.started.Load() {
		e.recomputeRefillIntervals()
	}
	return nil
}

// setClaimsTrackerEnabled turns this replica's in-flight claim tracker on or off, live. For a test that puts a step
// back to pending within its last claim's window - a backdated lease, a lost reply that skipped the re-offer - and
// would otherwise wait out the window before claiming it again. Off changes no outcome: the tracker only spares
// claim round trips, and the claim CAS decides.
func (e *Engine) setClaimsTrackerEnabled(enabled bool) {
	e.claims.SetEnabled(enabled)
}

// SetHost registers the host, through which the engine loads graphs and runs tasks. It is required: without one, or
// with nil, Startup returns a 400.
//
// Call SetHost before Startup: once the engine has started, or Shutdown has been called, it returns a 409.
func (e *Engine) SetHost(h Host) error {
	if e.configFrozen() {
		return errSetAfterStartup("host")
	}
	e.host = h
	return nil
}

// SetMeterProvider sets the OpenTelemetry MeterProvider that receives the engine's metrics, named dwarf_*, under the
// scope "github.com/microbus-io/dwarf", and those of its database layer. The provider's Resource identifies your
// service. The default, also for nil, is the global provider that otel.GetMeterProvider returns, which records nothing
// until your application installs one.
//
// Call it before Startup: once the engine has started, or Shutdown has been called, it returns a 409.
func (e *Engine) SetMeterProvider(mp metric.MeterProvider) error {
	if e.configFrozen() {
		return errSetAfterStartup("meter provider")
	}
	e.meterProvider = mp
	return nil
}

// SetTracerProvider sets the OpenTelemetry TracerProvider that receives the engine's spans: one for each flow and one
// for each execution of a task, nested as they call each other, under the scope "github.com/microbus-io/dwarf". The
// engine's database layer adds one for each query. The context that ExecuteTask receives carries the task's span, so
// the spans of the host nest under it. The provider's Resource identifies your service.
//
// The default, also for nil, is the global provider that otel.GetTracerProvider returns. Install your OpenTelemetry SDK
// before Startup: if there is none by then, the engine does not trace, even if you install one later.
//
// Call it before Startup: once the engine has started, or Shutdown has been called, it returns a 409.
func (e *Engine) SetTracerProvider(tp trace.TracerProvider) error {
	if e.configFrozen() {
		return errSetAfterStartup("tracer provider")
	}
	e.tracerProvider = tp
	return nil
}

// SetLogger sets the logger of the engine and its database layer. By default, and for nil, nothing is logged, not even
// through slog.Default.
//
// What the engine logs while it runs a task carries a context with the task's span. A handler that reads the context,
// such as OpenTelemetry's otelslog bridge, can therefore link the record to the trace.
//
// Call it before Startup: once the engine has started, or Shutdown has been called, it returns a 409.
func (e *Engine) SetLogger(l *slog.Logger) error {
	if e.configFrozen() {
		return errSetAfterStartup("logger")
	}
	e.diags.SetLogger(l)
	return nil
}

// SetDebugLogger makes the engine log as text to stderr, from the debug level up. It is for development and tests, and
// is the same as this call of SetLogger:
//
//	eng.SetLogger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug})))
//
// Call it before Startup: once the engine has started, or Shutdown has been called, it returns a 409.
func (e *Engine) SetDebugLogger() error {
	return e.SetLogger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug})))
}

// --- Lifecycle ---

// Startup connects to every shard, applies the schema migrations that each one is missing, and starts running tasks.
// Until it has returned nil, every operation returns a 503.
//
// Startup fails if any shard does. It returns a 400 without a host, or if two shards have the same connection string.
// On PostgreSQL, it fails unless it connects as the role that owns the dwarf tables. After a failure you can call
// Startup again. The migrations that completed stay, and the shards that you registered cannot be replaced: to correct
// one, create a new engine.
//
// ctx bounds Startup only, not the engine that it starts. If ctx ends during a migration, Startup fails, and the
// migration runs again at the next one. A release can bring a migration that takes long on your data, so give Startup a
// context with no deadline, or with one that outlasts it. Without a deadline, a database server that hangs holds
// Startup for as long as it hangs.
//
// An engine starts once. On a started engine, or once Shutdown has been called, Startup returns a 409: create a new
// engine. A Startup called while another runs waits for it first. If Shutdown is called while Startup runs, Startup
// returns a 503 if it has not started any work, and otherwise finishes, and the engine then stops.
func (e *Engine) Startup(ctx context.Context) error {
	// Before the lock, so a Startup on a stopping engine is refused at once rather than behind the stop.
	if e.stopRequested.Load() {
		return errors.New("engine has been shut down; create a new engine", http.StatusConflict)
	}
	e.lifecycleMu.Lock()
	defer e.lifecycleMu.Unlock()
	if e.started.Load() {
		return errors.New("engine is already started", http.StatusConflict)
	}
	if e.stopRequested.Load() {
		return errors.New("engine has been shut down; create a new engine", http.StatusConflict)
	}
	if e.host == nil {
		return errors.New("host is required", http.StatusBadRequest)
	}
	e.runID = 0
	for e.runID == 0 {
		e.runID = int64(rand.Uint64() >> 1) // positive, 63 bits of entropy
	}
	// Per-shard pool sizes: each shard's budget derives from its own spec, distance and server limit
	// (shardBudget), split across the replicas that DISPATCH that shard, while every other replica holds a small reader pool there. Which
	// replicas dispatch comes from the shared dwarf_peers registry, which needs open connections to read -
	// so the shards first open at a small BOOTSTRAP pool (enough to register + probe + read the fleet,
	// which is all any pre-dispatch work needs), then, once the roles are known, every pool is resized to
	// its derived share BEFORE a single worker dispatches. There is no async grace window: R is
	// known before the replica takes on work, so a cold-starting fleet's rows settle in the registry and
	// one read yields the converged count - no partial-count over-connect. Lazy fill means the bootstrap
	// ceiling barely materializes (a handful of connections), so the whole fleet's startup stays well
	// under any server's connection limit.
	e.shardsLock.Lock()
	shards := make(map[int]database.ShardConfig, len(e.shardSpecs))
	for idx, spec := range e.shardSpecs {
		shards[idx] = database.ShardConfig{DSN: spec.DSN, MaxIdleConns: startupBootstrapConns, MaxOpenConns: startupBootstrapConns}
	}
	e.shardsLock.Unlock()
	if len(shards) == 0 {
		// No shard registered: the single default shard, opened at the same bootstrap size.
		shards[1] = database.ShardConfig{MaxIdleConns: startupBootstrapConns, MaxOpenConns: startupBootstrapConns}
	}

	// TestConnCap engages only in test mode (TestID != ""): it caps each shard's pool and reserves a
	// per-driver global connection budget so many parallel per-test engines against one server stay under
	// its max_connections. Passed only when in test mode so a production Open never carries it.
	testConnCap := 0
	if e.testHashedID != "" {
		testConnCap = e.testConnCap
	}
	dayLength := e.archiveDayLength()
	var err error
	// Resolved before the shards open, so the migrations trace through the same provider as everything after.
	e.initProviders()
	err = e.db.Open(ctx, database.Config{
		Shards:      shards,
		TestID:      e.testHashedID,
		TestConnCap: testConnCap,
		// Turns order access to each shard's connections by band and then by how long the job asking has been
		// at the database, so that work already under way finishes ahead of work arriving after it.
		TurnsPerConn: turnstilePassesPerConn,
		Diags:        e.diags,
	})
	if err != nil {
		return errors.Trace(err)
	}
	// Every shard's actors, built and published before anything reads them; none runs yet.
	err = e.buildActors(ctx, dayLength)
	if err != nil {
		e.db.Close()
		return errors.Trace(err)
	}
	// The archive tables of today and the days ahead exist before this replica serves anything.
	err = e.startArchives(ctx)
	if err != nil {
		e.stopJanitors()
		e.db.Close()
		return errors.Trace(err)
	}

	// Each shard's RTT and server connection limit were measured as it opened, and the sizing derives from them
	// (shardFacts). Report what they came to.
	sizing, rtts := e.shardFacts()
	for _, idx := range e.db.Indices() {
		sh, dbErr := e.db.Shard(idx)
		if dbErr != nil {
			continue
		}
		if sh.MaxConnections() == 0 && sh.DB().DriverName() != "sqlite" {
			// Fails open to the unclamped budget, which on a server configured small over-connects it.
			e.diags.Logger().WarnContext(ctx, "Reading the server's connection limit failed; the shard's connection budget is not clamped to it",
				"shard", idx)
		}
		e.diags.Logger().DebugContext(ctx, "Shard sized", "shard", idx, "rttMs", rtts[idx], "maxConnections", sh.MaxConnections(),
			"budget", sizing[idx].budget)
	}
	// Forget a failed Startup's verdicts, so a fleet still over the limit when it is retried is warned about again
	// rather than taken as already reported.
	e.poolsLock.Lock()
	e.fleetOverLimit = map[int]bool{}
	e.heldDivisors = map[int]int{}
	e.poolsLock.Unlock()
	// Announce this replica on every shard, wait for peers to notice, and read each shard's fleet back -
	// then size every pool from the derived budget split by THAT shard's count. Those are the real sizes,
	// taken before any worker dispatches, so the replica takes on work with pools already correct for the
	// fleet it is in: no async grace window and no partial-count over-connect.
	//
	// The announce-then-wait ordering is what keeps the join from exceeding a shard's connection budget even
	// momentarily - peers hold pools sized for the fleet WITHOUT this replica until they read again, so it
	// shrinks them first and grows into the space afterward. It costs one wait for the whole fleet, since the
	// shards join in parallel. Each shard's role is filled in by the sizing loop below, before anything that could
	// ring a doorbell is running.
	e.joinFleet(ctx)
	totalConns := 0
	for _, idx := range e.db.Indices() {
		if _, dbErr := e.db.Shard(idx); dbErr != nil {
			continue
		}
		// This replica's role on the shard, from the ranking Join just read. A shard it does not dispatch
		// gets the reader pool and a piston that initRuntime starts idle.
		slots := e.slotsOn(idx)
		e.dispatchFlag(idx).Store(slots > 0)
		idle, open := shardPool(sizing[idx].budget, slots)
		// Through the shard set, which applies the test-mode cap - a push onto the shard's own handle would
		// not - and sizes the shard's turns with the pool. Here rather than later because the workers
		// initRuntime starts must never see an unsized shard, whose turns would let them through unordered.
		e.db.SetShardPool(idx, idle, open)
		if e.diags.Seams().Enabled() { // Enabled gates the assembled name and the boxed value in production
			e.diags.Seams().Variable(diagnostics.Join(diagnostics.VariablePoolIdle, strconv.Itoa(idx)), idle)
		}
		e.lastAppliedSlots[idx] = slots
		if slots > 0 {
			// Only a dispatched shard's pool feeds the workers; a reader pool runs no step.
			totalConns += open
		}
	}
	// The candidate cache (and every refill scan) is sized from the aggregate connection budget: dispatch is
	// database-bound, so 8 x conns keeps the pool supplied for short tasks. The resident set is a smaller
	// floor the crew grows from on demand. Both are floored at 64 for the zero-config case.
	e.workersDispatch = max(64, workersPerConnBudget*totalConns)
	e.workersResident = max(64, residentWorkersPerConn*totalConns)
	e.recomputeWorkerCeiling(ctx)

	e.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointBeforeLaunch)
	// The last moment a Shutdown keeps Startup from launching anything. One landing after it lets Startup finish, and
	// the stop runs as soon as Startup lets go of the lock; nothing is claimed meanwhile (the crew's callback).
	if e.stopRequested.Load() {
		err = errors.New("engine is shutting down", http.StatusServiceUnavailable)
	} else {
		err = e.initRuntime()
	}
	if err != nil {
		// initRuntime fails only before it spawns anything, so what remains to undo is Startup's own work: the
		// registry rows joinFleet wrote, which peers would otherwise count for the fresh window, the janitors'
		// gauges, and the open shards. Shutdown cannot do it - the engine never reported itself started.
		e.leaveFleet(context.Background())
		e.stopJanitors()
		e.db.Close()
		return errors.Trace(err)
	}
	return nil
}

// Shutdown stops the engine. From the call on, the engine takes no new work and refuses new calls to its operations. It
// ends the calls in progress, waits for the running tasks, and closes its database connections. Shutdown returns nil
// once the engine has stopped, or ctx's error if ctx ends first. The engine then goes on stopping, and you can call
// Shutdown again to wait for it. You can defer Shutdown, and call it more than once, at the same time too, and on an
// engine that never started. An engine that was shut down does not start again: create a new one.
//
// Give ctx a deadline inside the time that the platform allows the process to stop. At 80% of the time from the call to
// the deadline, or when ctx ends, if that is sooner, the engine cancels the tasks that still run. A context that has
// already ended, such as that of a signal handler, therefore cancels them all at once. Without a deadline, Shutdown
// waits for every task to finish. A task's own time budget limits that, unless the task ignores its context.
//
// If a task returns an error once it is cancelled, or its host redelivers it, the task runs again, on another replica
// or after the next start. It may still be running where the host sent it, so it waits until 30 seconds after the
// deadline that its time budget gave it. If the task completes, its result is recorded as usual. Host.ExecuteTask says
// what the host must do for this.
//
// Calls to the operations that are still in progress, such as an Await, a Run or a Create that waits for LoadGraph,
// return a 503. They may have taken effect all the same: a Create can have made its flow, and an Await can return the
// 503 although its flow has just stopped. If LoadGraph ignores its context, the engine cannot stop until it returns. If
// you call Shutdown from inside LoadGraph or ExecuteTask, it returns only when its ctx ends, since the engine waits for
// that call.
//
// Background work, such as crash recovery, deleting flows and dropping expired days of the archive, is abandoned.
// Another replica, or the next start, completes it. Creating the tables of an archive day can hold the stop for about
// 15 seconds more. If you use SetEngineID, start the replacement only once Shutdown has returned nil or the process is
// gone.
func (e *Engine) Shutdown(ctx context.Context) error {
	if e.stopRequested.CompareAndSwap(false, true) {
		go e.stop()
	}
	// Each call has its own cutoff, so a later Shutdown with a deadline interrupts after an earlier one with none: at
	// shutdownCutoff of the time to ctx's deadline, and when ctx ends, before the call returns.
	var cutoff <-chan time.Time
	if deadline, ok := ctx.Deadline(); ok {
		timer := time.NewTimer(max(time.Duration(float64(time.Until(deadline))*shutdownCutoff), 0))
		defer timer.Stop()
		cutoff = timer.C
	}
	for {
		select {
		case <-e.stopped:
			return nil
		case <-cutoff:
			e.interrupt()
			cutoff = nil
		case <-ctx.Done():
			select {
			case <-e.stopped:
				return nil
			default:
			}
			e.interrupt()
			return errors.Trace(ctx.Err())
		}
	}
}

// shutdownCutoff is the share of the time from a Shutdown call to its context's deadline after which the host calls
// still running are interrupted. The rest is for the interrupted calls to return and their steps to be handed back.
const shutdownCutoff = 0.8

// stop stops the engine, once, on its own goroutine, and closes stopped when it is done. Its waits are
// unbounded: each Shutdown caller bounds only its own wait, and the stop goes on after the last of them has returned.
// A task that ignores its interrupt holds it until the task returns, and then records its outcome on shards still
// open; a process that exits first has crashed, which the rerun time makes safe.
func (e *Engine) stop() {
	defer close(e.stopped)
	// The lock only waits out a Startup under way, so the stop never meets a half-built runtime. A Startup that takes
	// it after reads stopRequested and refuses, so nothing is gained by holding it through the stop.
	e.lifecycleMu.Lock()
	started := e.started.Load()
	e.lifecycleMu.Unlock()
	if !started {
		return
	}
	// Before anything that can wait: a hung ingress call holds closeIngress, and an engine that kept its dispatcher
	// slots meanwhile would keep a standby from taking them.
	drained, withdrawal := e.stopTakingWork()
	e.closeIngress()
	e.drainRuntime(drained, withdrawal)
	e.db.Close()
}

// interrupt is a Shutdown's cutoff: the crew's interrupt, which returns at once - the cancels run on goroutines of
// their own. No crew yet means no call to interrupt: the crew is published before any worker starts, and no worker
// claims once Shutdown was called.
func (e *Engine) interrupt() {
	if c := e.crew.Load(); c != nil {
		c.Interrupt()
	}
}

// initRuntime starts all goroutines and initializes runtime state. It returns an error only for a
// failure that would leave the engine half-supplied - see the piston build below.
func (e *Engine) initRuntime() error {
	e.lifetimeCtx, e.lifetimeCancel = context.WithCancel(context.Background())
	// How many workers to spawn eagerly: the connection-derived floor, capped by the maximum. Growth fills the
	// rest on demand. An explicit SetMaxWorkers is a maximum like the derived one and is NOT spawned in full: the
	// eager set is also the floor the crew never shrinks below, so a large number given as a memory bound would
	// cost its stacks, and their scan on every GC cycle, for the engine's whole run.
	maxWorkers := int(e.workers.Load())
	resident := min(e.workersResident, maxWorkers)
	// The cache (and every refill scan, which reads up to its capacity) is sized from the DISPATCH count,
	// never from the worker maximum: a worker parked in a long ExecuteTask holds no connection and
	// dispatches nothing, so letting the ceiling size the cache would scan a backlog orders of magnitude
	// larger than the engine can ever claim. workersDispatch is always resolved here - Startup computes it
	// (max(64, ...), so never zero) before it calls initRuntime, which is its only caller - so there is no
	// unresolved-dispatch case to fall back from. It is capped by the worker maximum, not the resident set:
	// the resident set is only a floor, and the crew grows past it.
	e.cache.Init(min(maxWorkers, e.workersDispatch))
	e.fanInHoldAt.Store(int64(min(maxWorkers, e.workersDispatch)))
	e.drainStop = make(chan struct{})
	e.backlogMu.Lock()
	e.backlogByShard = map[int]shardBacklog{}
	e.backlogBands = map[int]map[string]bool{}
	e.backlogMu.Unlock()
	e.backlogWanted.Store(false)
	// The background loops' contexts exist before the engine reports itself started, as their stop signals must:
	// a drain that found one missing would not stop its loop.
	var archiveCtx, latchCtx context.Context
	archiveCtx, e.archiveCancel = context.WithCancel(e.lifetimeCtx)
	latchCtx, e.latchCancel = context.WithCancel(e.lifetimeCtx)
	var janitorCtx context.Context
	janitorCtx, e.janitorCancel = context.WithCancel(e.lifetimeCtx)
	e.graphs = graphcache.New(graphCacheFlows, graphCacheGraphs)

	// Create the dwarf_* instruments and register the observable-gauge callback before the engine reports itself
	// started: an operation records into them once admitIngress admits it, and the started flag is what orders
	// that read after this write. Falls back to the global (no-op) provider when none was injected.
	err := e.initMetrics()
	if err != nil {
		e.diags.Logger().ErrorContext(e.lifetimeCtx, "Initializing metrics", "error", err)
	}
	// A piston idles on a shard this replica does not dispatch, and on every shard of an await-only replica
	// (SetMaxWorkers(0)): it claims no work, and its idling reports as much, which is what keeps the replica out of
	// that shard's candidate partition.
	idle := e.zeroWorkers()
	for idx, a := range e.allActors() {
		a.piston.SetIdle(idle || !e.dispatchesOn(idx))
	}

	// Derive each piston's cycle period now that the cache is sized and the roles are known. recomputePools
	// re-derives it on every later role change.
	e.recomputeRefillIntervals()

	// The worker pool. Its callback is the claim skip plus processStep - NOT the host's ExecuteTask, which
	// runs deep inside processStep and would drag the whole execution core into the pool if it were the
	// boundary. The skip is checked HERE rather than inside processStep so it does not pay for that setup:
	// a sibling worker in this replica reserved the step within the last few seconds, its claim CAS may still
	// be in flight, and the piston re-selected it because an uncommitted claim still reads `pending`, so
	// issuing our own claim would cost a round trip to be told we lost.
	crew, perr := workers.New(&e.cache, e.db.Gate(), func(ctx context.Context, j *workers.Job) error {
		// Nothing is claimed once Shutdown has been called, whether or not its stop has begun - a Startup's tail
		// included. The candidate is let go unclaimed.
		if e.stopRequested.Load() {
			j.Release()
			return nil
		}
		if !e.claims.TryClaim(j.Shard, j.StepID) {
			e.metricStepClaimPreempted(ctx)
			// Release explicitly rather than leaving it to the crew's backstop: a preempted candidate does
			// no database work at all, so holding its turn until the callback returns would bound admission
			// on a step nobody is running.
			j.Release()
			return nil
		}
		// Counted from before the claim to after the transition, so a demotion landing anywhere in between
		// sees the step and keeps the pool its completion will write through.
		if r := e.roleOn(j.Shard); r != nil {
			r.inFlight.Add(1)
			defer r.inFlight.Add(-1)
		}
		return e.processStep(ctx, j)
	})
	if perr != nil {
		e.closeMetrics()
		return errors.Trace(perr)
	}
	// Published before any worker starts, so a Shutdown that finds no crew has no call to interrupt: every worker
	// starts after it, and claims nothing once Shutdown was called.
	e.crew.Store(crew)
	// The crew measures how long entry blocked; the instrument is named here, because instrument names are
	// a public surface and belong with the owner rather than with a package that gates anything.
	crew.SetGateWaitObserver(func(shard int, waited time.Duration) {
		e.metrics.gateWait.Record(e.lifetimeCtx, waited.Seconds(), e.metrics.shardAttrOpts(shard).rec...)
	})
	crew.SetLogger(e.diags.Logger())
	crew.SetMax(maxWorkers)
	// Start the resident set; the rest of the ceiling is spawned on demand whenever a worker's take of a
	// candidate leaves nobody idle - the long-task case, where the resident set alone would cap throughput
	// because nobody is left to dispatch.
	//
	// NOT cancelable, deliberately: no worker can observe the lifetime ctx's cancellation (it lands after
	// Drain), and a cancelable parent makes every query of every worker register on its one mutex.
	//
	if e.diags.Seams().IsFault(diagnostics.FaultInitRuntime) {
		e.closeMetrics()
		return errors.New("injected fault: " + diagnostics.FaultInitRuntime)
	}
	// The engine reports itself started here, after everything that can fail and before the first worker, so a task
	// that calls back into the engine is admitted, and a failed Startup never admitted a call it would have to end.
	e.started.Store(true)
	e.diags.Seams().Checkpoint(e.lifetimeCtx, diagnostics.CheckpointRuntimeStarted)
	crew.Start(context.WithoutCancel(e.lifetimeCtx), resident)
	// The pistons run on a CHILD of the lifetime ctx, because they must stop before it does: the lifetime
	// ctx is deliberately left live until every other goroutine has drained, while piston.Run ends on ctx
	// alone and has no second signal - both of its queries are read-only, so abandoning one mid-flight
	// strands nothing.
	pistonCtx, pistonCancel := context.WithCancel(e.lifetimeCtx)
	e.pistonCancel = pistonCancel
	for _, a := range e.allActors() {
		e.pistonPool.Go(func() {
			a.piston.Run(pistonCtx)
		})
	}
	// Before Startup returns, so a shard this replica dispatches has its janitor active - and its gauges their
	// readings - from the start.
	e.startJanitors(janitorCtx)
	// The archive loop and the latch detector each run on their own child of the lifetime ctx, so the drain stops
	// waiting for a statement in flight rather than waiting it out: on a bloated table one statement runs for minutes,
	// and the stop must stay bounded by the steps in flight. Abandoning one strands nothing: every write they make is
	// a single statement or a single transaction, which lands whole or not at all.
	e.archiveWorker.Go(func() {
		e.archiveLoop(archiveCtx)
	})
	for shard, a := range e.allActors() {
		e.latchWorker.Go(func() {
			e.latchLoop(latchCtx, shard, a.latch)
		})
	}
	// On a child of the lifetime ctx, so the drain can abandon an aggregate in flight rather than wait out its
	// timeout: the query is a pure read.
	backlogCtx, backlogCancel := context.WithCancel(e.lifetimeCtx)
	e.backlogCancel = backlogCancel
	e.backlogWorker.Go(func() {
		e.backlogLoop(backlogCtx)
	})
	// Peer discovery. This replica has already joined every shard's registry and the pools are sized for
	// what it read there (Startup); from here the Sonars keep their rows fresh and re-read on their own
	// cadence, while the reconcile loop keeps what the engine DERIVES in step with what they observe.
	//
	// The Sonars run on their OWN child of the lifetime ctx rather than the pistons', because they must
	// outlive them: a replica has to stay registered while its workers are still executing steps, since
	// every peer sized its pools for a fleet that includes us.
	sonarCtx, sonarCancel := context.WithCancel(e.lifetimeCtx)
	e.sonarCancel = sonarCancel
	for _, a := range e.allActors() {
		if a.sonar == nil {
			continue
		}
		e.sonarPool.Go(func() {
			a.sonar.Run(sonarCtx)
		})
	}
	e.reconcileStop = make(chan struct{})
	e.reconcileWorker.Go(func() {
		e.runReconcileLoop()
	})
	return nil
}

// stopTakingWork is the stop's first block: nothing in it waits on a task, an admitted call or the database, so it
// runs before anything that can. It returns what drainRuntime needs to end the withdrawal it arms.
func (e *Engine) stopTakingWork() (drained chan struct{}, withdrawal *sync.WaitGroup) {
	// Tell the workers a shutdown started, before anything waits on them. A worker sleeping out a persistence
	// backoff wakes here, hands its step back (fenced), and exits, rather than making the drain wait out a
	// window nobody is watching.
	if e.drainStop != nil {
		close(e.drainStop)
	}
	// Stop deriving pool sizes from the fleet. Pure in-memory work, so it can stop first and there is
	// nothing in flight to wait for beyond the tick itself.
	if e.reconcileStop != nil {
		close(e.reconcileStop)
	}
	e.reconcileWorker.Wait()
	// Idle every piston. Nothing it pushes can reach a worker from here on (the cache closes below), and an idle
	// piston's Liveness stops the beat stamping dispatched_at, so peers drop this replica from the work divisor
	// within the dispatch window and select its residue class themselves, instead of leaving those steps to the
	// steal grace for as long as an in-flight task holds the drain open. The reconcile loop that re-derives the
	// mode has stopped, so it holds.
	for _, a := range e.allActors() {
		a.piston.SetIdle(true)
	}
	// Give up every dispatcher slot if the drain turns out to be LONG. A draining replica takes on no new
	// work, but its row stays fresh until it leaves the fleet at the very end, and a fresh row keeps its rank
	// - so a drain waiting on a long task would leave each shard it dispatched one dispatcher short for the
	// whole wait, and a small shard whose dispatchers all drain at once would run nothing until the slowest
	// task finished. Withdrawn, it stays counted for the connections it still holds while its peers re-rank
	// without it.
	//
	// NOT UNCONDITIONALLY, and not on a count of tasks in flight. Withdrawing costs an overlap: the peers grow
	// into the freed share while this replica still holds it, until the drain ends and its pool closes. A
	// drain that ends at once pays that for nothing - leaveFleet hands the slot on just as fast - and in a
	// rolling restart the overlap stacks with the replacement's bootstrap pool (measured on Postgres with a
	// four-replica rolling restart over a 48-connection budget: 71 connections against a 67 bound). A count read at this
	// instant misses a worker that has claimed a step and not yet entered the task. So the withdrawal waits
	// one registry read cadence, and fires only if the drain is still going by then.
	drained = make(chan struct{})
	withdrawal = &sync.WaitGroup{}
	withdrawal.Go(func() {
		t := time.NewTimer(e.peerCadence())
		defer t.Stop()
		select {
		case <-drained:
		case <-t.C:
			e.withdrawFromFleet(e.lifetimeCtx)
		}
	})
	// Release the workers parked waiting for work: from here a worker finishes what it holds and takes nothing new.
	e.cache.Close()
	return drained, withdrawal
}

// drainRuntime stops all goroutines in order, after stopTakingWork. The caller (stop) has already ended every admitted
// call and flipped e.started to false (closeIngress).
func (e *Engine) drainRuntime(drained chan struct{}, withdrawal *sync.WaitGroup) {
	// Unregister the observable-gauge callback first, then stop the backlog refresh that feeds it - nothing
	// reads that cache any more, and its aggregate must not run against a closing database.
	e.closeMetrics()
	if e.backlogCancel != nil {
		e.backlogCancel()
	}
	e.backlogWorker.Wait()
	// The janitors stop before the workers drain, and are joined. A job's statement holds its connection - a
	// transaction, until it ends - with no deadline, so a worker that needs a connection to finish its step could
	// otherwise wait on it for as long as the statement took, with the drain waiting on the worker.
	if e.janitorCancel != nil {
		e.janitorCancel()
	}
	e.stopJanitors()
	// The cache, closed in stopTakingWork, released the workers parked waiting for work; closing the turnstiles
	// releases those waiting for a turn; Drain then closes the crew to new goroutines and waits. All three halves
	// are the crew's contract - see internal/workers. BOTH closes are required: a worker waiting for a turn is not
	// blocked on the cache, so closing only the cache would leave the drain waiting forever.
	e.db.CloseTurns()
	e.crew.Load().Drain()
	close(drained)
	withdrawal.Wait() // before anything below can close what a late withdrawal writes through
	// Then the background loops, each by cancelling its ctx, so the drain stops waiting for a statement in flight:
	// the stop stays bounded by the steps in flight, not by the slowest statement.
	if e.archiveCancel != nil {
		e.archiveCancel()
	}
	e.archiveWorker.Wait()
	// The detector stops before the board closes, since Close does not interrupt a sweep in flight.
	if e.latchCancel != nil {
		e.latchCancel()
	}
	e.latchWorker.Wait()
	// Then the pistons: their cycles are pure reads, so cancelling mid-flight strands nothing.
	if e.pistonCancel != nil {
		e.pistonCancel()
	}
	e.pistonPool.Wait()
	// The Sonars LAST, because this replica must stay registered while its workers are still executing
	// steps - every one of them was draining against pools each peer sized for a fleet that still included
	// us. Only once their loops have returned is the last possible beat behind us, which is what makes the
	// delete final: a beat only ever UPDATEs, so nothing can resurrect a row deleted after its loop stopped.
	// Peers then regrow their shares immediately rather than waiting out the freshness window. Best-effort
	// on a still-open shard set, and on a context of its own since the lifetime one is about to be cancelled.
	if e.sonarCancel != nil {
		e.sonarCancel()
	}
	e.sonarPool.Wait()
	e.leaveFleet(context.Background())
	// Close the latch boards, which nothing releases any more - every goroutine that could have is drained above. No
	// Await is parked on one: closeIngress ended every admitted call before the drain began. A board refuses a park
	// once closed.
	for _, a := range e.allActors() {
		a.latch.Close()
	}
	if e.lifetimeCancel != nil {
		e.lifetimeCancel()
	}
}

// shardOrdinals returns the open shard indices in ascending order plus a map from shard index to its
// ordinal position. Per-shard scratch under OnEach is sized len(indices) and written at pos[shard], so
// concurrent shard goroutines write distinct elements (race-free without a lock) even though the sparse
// shard indices cannot themselves index a slice.
func (e *Engine) shardOrdinals() (indices []int, pos map[int]int) {
	indices = e.db.Indices()
	pos = make(map[int]int, len(indices))
	for i, idx := range indices {
		pos[idx] = i
	}
	return indices, pos
}

// taskTimeBudget returns the current time budget for task dispatch.
func (e *Engine) taskTimeBudget() time.Duration {
	return time.Duration(e.timeBudgetMs.Load()) * time.Millisecond
}

// resolveFlowOptions applies defaults to caller-supplied options. TimeBudget falls back to the engine
// default and is frozen onto the returned options.
func (e *Engine) resolveFlowOptions(opts *workflow.FlowOptions) *workflow.FlowOptions {
	resolved := &workflow.FlowOptions{
		Priority:       e.defaultPriority(),
		FairnessWeight: defaultFairnessWeight,
		TimeBudget:     e.taskTimeBudget(),
	}
	if opts != nil {
		if opts.Priority > 0 {
			resolved.Priority = opts.Priority
		}
		if opts.FairnessWeight > 0 {
			resolved.FairnessWeight = opts.FairnessWeight
		}
		resolved.FairnessKey = opts.FairnessKey
		resolved.Baggage = opts.Baggage
		resolved.DeleteOnCompletion = opts.DeleteOnCompletion
		if opts.TimeBudget > 0 {
			resolved.TimeBudget = opts.TimeBudget
		}
	}
	return resolved
}

// --- Public API ---

// Create creates a new flow for a workflow and starts it, returning the running flow's key. It does not wait for the
// flow, which runs on whatever becomes of ctx: [Engine.Await] or [Engine.Poll] returns its outcome.
//
// initialState is a struct or a map, whose JSON is the state the flow starts with. nil starts it with an empty state.
// opts carries the flow's policy (scheduling, DeleteOnCompletion, Baggage), and nil uses the defaults. For a flow that
// must wait for an external trigger, have the entry task call flow.Interrupt and answer it with Resume, which can also
// deliver data.
//
// An error from the host's LoadGraph is returned with its own status code, so a 503 (the service that holds the graph
// is unreachable) tells the caller to try again. No flow is created then. Create returns a 404 if LoadGraph returns no
// graph. It returns a 400 for a workflowURL that is not valid ([workflow.IsValidURL]), an option out of range, or
// Baggage that is not a JSON object, and does not call the host for these. It also returns a 400 for a graph that is
// not valid ([workflow.Graph.Validate]), and for an initial state that is not a JSON object, has an invalid field name
// ([workflow.IsValidFieldName]) or holds text the database cannot store. An initial state or Baggage over 256 MB is a
// 413.
//
// Create is not idempotent. A 504 means that the database did not confirm the commit in time: the flow may exist, and a
// retry may create a second. The outcome is as uncertain if, while Create commits, ctx ends or the connection to the
// database is lost, which is a 500, or Shutdown cancels the call, which is a 503.
func (e *Engine) Create(ctx context.Context, workflowURL string, initialState any, opts *workflow.FlowOptions) (flowKey string, err error) {
	ctx, release, err := e.admitIngress(ctx, "create")
	if err != nil {
		return "", errors.Trace(err)
	}
	defer release(&err)
	return e.create(ctx, workflowURL, initialState, opts)
}

// Snapshot returns a flow's outcome as it stands, without waiting for the flow to stop.
//
// For a closed flow that is its status, its final state, and its error or reason. A terminated flow has no final state,
// so its State is empty, and so is that of a failed flow whose final state could not be stored, for example because it
// was over 256 MB. The State of an open flow, running or interrupted, is empty too: Interrupts lists what an
// interrupted flow waits on, and Step returns the state of a single step. An open flow whose tree is being terminated
// reports Terminating, and one whose tree a Cancel is still reaching reports Cancelling.
//
// Any flow key works, a subflow's included, and so does an archived flow's. If you delete a flow before it is archived,
// Snapshot still returns its outcome until the flow is removed, shortly after. Returns 404 for an unknown key,
// including a removed flow's, and 400 for a malformed one.
func (e *Engine) Snapshot(ctx context.Context, flowKey string) (outcome *workflow.FlowOutcome, err error) {
	ctx, release, err := e.admitIngress(ctx, "snapshot")
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer release(&err)
	return e.snapshot(ctx, flowKey)
}

// Fingerprint returns a digest of a flow's progress, and the flow's status, for a caller that polls for change: compare
// the fingerprint with the last one, and read Snapshot or History only when it differs.
//
// The fingerprint differs when the flow's status does, when its tree is asked to terminate, when its Cancelling
// changes, and when a step of the flow or of any subflow beneath it is created or changes. It stays the same while
// nothing does, also when the flow is archived. Changes to steps are told apart by their time, to the millisecond, so
// one in the same millisecond as the latest change already counted can go unnoticed until the next change.
//
// Any flow key works, a subflow's included, and so does an archived flow's. If you delete a flow before it is archived,
// Fingerprint still answers for it until the flow is removed, shortly after. Returns 404 for an unknown key, including
// a removed flow's, and 400 for a malformed one.
func (e *Engine) Fingerprint(ctx context.Context, flowKey string) (fingerprint string, status string, err error) {
	ctx, release, err := e.admitIngress(ctx, "fingerprint")
	if err != nil {
		return "", "", errors.Trace(err)
	}
	defer release(&err)
	return e.fingerprint(ctx, flowKey)
}

// Resume answers an interrupt: the one that the flow waits on under name, which is the name its task passed to
// flow.Interrupt, or the generated one that Interrupts lists. flowKey is the key of the flow whose task asks, so for a
// task inside a subgraph it is the subflow's, as Interrupts gives it and as flow.FlowKey returns in the task. The task
// runs again. The flow goes back to running once nothing in it waits any more, and so does each flow above it.
//
// Resume acts on that flow alone, and never looks in its subflows. If the task that asks is in a subflow and you pass
// the root's key, your answer goes to the root: to its own interrupt of that name if it waits on one, and otherwise it
// is stored as an answer that came first (below). Either way Resume returns nil, and the subflow goes on waiting.
//
// resumeData goes to the interrupted task, as what its flow.Interrupt call returns when the task runs again; it is not
// written to the flow's state, so a task that needs it there sets it. nil is an empty answer.
//
// The answer can come before the interrupt. Resume then stores it, and the task's flow.Interrupt under that name takes
// it without waiting, so whatever calls back need not know whether the flow has got that far. The engine cannot tell a
// misspelled name from one not asked under yet, so it stores that answer too: the flow stays interrupted, and
// Interrupts lists the name it waits on. The engine deletes an answer that nobody took some minutes after its flow has
// closed.
//
// If the flow is cancelled before the task gets your answer, Resume can still return nil, but the task does not run:
// the step receives the cancellation, and the answer is not used. An interrupt that a handler of the cancellation
// raises takes its answer as usual.
//
// An interrupt is answered once. Returns 409 if the interrupt has been answered or its step has ended, if an answer is
// already stored under its name, and if the flow has closed or is being terminated. Returns 404 for an unknown key, 400
// for a malformed key, a name that is not valid ([workflow.IsValidName]), or resume data that is not a JSON object or
// holds text the database cannot store, and 413 for resume data over 256 MB.
//
// You can retry a 503, or a call whose response was lost: if the first call did land, the second is a 409, unless the
// task has called flow.Retry since. What a repeated call does then depends on the name the task asks under the second
// time. Under the same name, the repeated call can answer the second asking, since the name does not tell the two
// apart. Under another, a generated one included, nobody asks under the old name any more: the call returns nil, its
// answer is stored and never taken, and the second asking still waits. A task that must not take the first answer for
// the second passes an empty name, or one that changes with each attempt.
func (e *Engine) Resume(ctx context.Context, flowKey string, name string, resumeData any) (err error) {
	ctx, release, err := e.admitIngress(ctx, "resume")
	if err != nil {
		return errors.Trace(err)
	}
	defer release(&err)
	return e.resume(ctx, flowKey, name, resumeData)
}

// Terminate forcefully, unconditionally stops a flow and every subflow beneath it, addressed by the root's key. It
// returns once the request is recorded, not when the flow stops; use [Engine.Await] for that.
//
// From then on the steps of the tree do not run their tasks. Each is closed "terminated" instead, and no onError
// transition is taken. Only a task that is just starting as Terminate is called can still run. A step that is sleeping,
// backing off or interrupted is stopped the same way, within about a second, or later when many flows are being stopped
// at once.
//
// A task already running when Terminate is called either finishes first, its result recorded and every step after it
// stopped, or loses its step. It is not interrupted then, and runs on until it returns or its time budget ends, but
// nothing it writes is recorded. Either way, what the task did outside the engine stands.
//
// The flows close from the bottom of the tree up, the root last, each "terminated" with the reason given and no final
// state. A subflow already closing as Terminate is called keeps the outcome it reached, and the root still closes
// terminated. Until the root closes, the flow reports Terminating, and an interrupted one waits for no Resume.
//
// Terminating a flow already being terminated, or one that has already closed, is a no-op that returns nil: the first
// reason stands, and a closed flow's outcome is left as it was, archived or not. So a Terminate whose response was lost
// is safe to retry. An unknown or deleted flow is a 404, though a flow deleted before it was archived is still a no-op
// until it is removed, shortly after. A malformed key and a subflow's key are a 400. The reason is a human-readable
// note of at most 4,096 bytes of UTF-8 text with no NUL, and can be empty; any other reason is refused with a 400.
func (e *Engine) Terminate(ctx context.Context, flowKey string, reason string) (err error) {
	ctx, release, err := e.admitIngress(ctx, "terminate")
	if err != nil {
		return errors.Trace(err)
	}
	defer release(&err)
	return e.terminate(ctx, flowKey, reason)
}

// Cancel requests graceful cancellation of a flow and every subflow beneath it, addressed by the root's key. It returns
// once the request is recorded, not when the flow stops; use [Engine.Await] for that.
//
// Cancel stops the flow from progressing. It covers every step of the tree that starts after the call: one that is
// pending, sleeping, backing off or interrupted when Cancel is called, and the step after one still running. A covered
// step does not run its task: it receives the cancellation as an error on its onError transition, where
// [workflow.IsCancelled] reports true. A handler that catches it runs and carries the flow on, and neither the handler
// nor the steps after it are covered. With no onError transition the step is lost. The flow ends cancelled when every
// loss that no handler caught was a cancellation, and failed if a real error is mixed in.
//
// A step already running finishes, its changes and its result kept, and the step after it is covered; a flow whose last
// step is running completes. If a running task returns an error of its own, that error routes to its onError handler,
// which is covered like any next step: the handler's own onError receives the cancellation, and the error stays on the
// failing step, as Step shows it.
//
// A step that is sleeping, backing off or interrupted when Cancel is called is woken and covered the same way, within
// about a second, or later when many flows are being stopped at once. An interrupted step's prompt is withdrawn. A
// prompt raised by a task that was running when Cancel was called can still wait for its human: when it is answered,
// the step receives the cancellation, and the answer is not used. A fan-in whose branches were under way is covered,
// whichever branch arrives last, unless every branch reached it through a handler of the cancellation.
//
// If a task that was running when Cancel was called then asks for a subgraph, the subgraph is not started: the task
// runs once more, flow.Subgraph returns the cancellation, and the step's onError receives it. A task waiting on a
// subgraph runs once more when its subflow returns, so it sees what the subflow did. Its onError then receives the
// cancellation whatever the task returns, and an error of its own is kept on its step. In a subgraph, a step started in
// the moments Cancel is called can run on until its flow returns to its caller, which receives the cancellation then.
//
// While the engine is still waking the waiting steps the cancellation covers, the flow reports Cancelling, and Await
// does not return it interrupted. Cancelling false does not mean nothing more will receive the cancellation. The step
// after a task still running receives it when that task finishes, and a sleep or backoff begun after the engine woke
// the waiting steps receives it when it ends.
//
// A flow is cancelled once. Calling Cancel again on a flow already cancelled, or on one that has closed, is a no-op
// that returns nil: the first reason stands, and a flow whose handler caught the first cancellation and carried on is
// left alone. So a Cancel whose response was lost is safe to retry. To stop a flow that recovered from its
// cancellation, Terminate it. Terminate wins over a Cancel: a Cancel of a flow being terminated is a no-op that returns
// nil, and a flow terminated after a Cancel ends terminated, with Terminate's reason.
//
// An unknown or deleted flow is a 404, though a flow deleted before it was archived is still a no-op until it is
// removed, shortly after. A malformed key and a subflow's key are a 400. The reason is a human-readable note of at most
// 4,096 bytes of UTF-8 text with no NUL, and can be empty; any other reason is refused with a 400.
func (e *Engine) Cancel(ctx context.Context, flowKey string, reason string) (err error) {
	ctx, release, err := e.admitIngress(ctx, "cancel")
	if err != nil {
		return errors.Trace(err)
	}
	defer release(&err)
	return e.cancel(ctx, flowKey, reason)
}

// Fork starts a new, self-contained running flow that re-executes the given step of a closed flow, and returns the new
// flow's key. The step may be any recorded step, in the flow or inside one of its subgraphs, archived or not. The
// original flow is never modified. stateOverrides is a struct or a map applied to the step's input: an override
// replaces the field it names, whatever the field's reducer, and a nil one deletes it. Pass nil to change nothing.
//
// The fork inherits the original's policy: nil opts, or an option left unset, keeps the original's value, and one that
// is set replaces it in the whole fork, the subgraphs the step runs inside included. There are two exceptions.
// DeleteOnCompletion is never inherited, and setting another FairnessKey without a FairnessWeight takes the default
// weight. A nil Baggage keeps the original's, so the fork runs with the identity of the original's caller: pass an
// empty object to clear it. The fork runs the graphs stored with the original, so LoadGraph is not called for them with
// new Baggage: a host that authorizes in LoadGraph checks the caller before it calls Fork.
//
// The fork holds only what re-executing the step needs: the step, the subgraph calls it runs inside, and the fan-outs
// it runs inside, each with every other branch as the original ended it. Its History starts there; the steps before,
// and subgraphs called off that path, stay in the original. Inside a fan-out, a branch that failed, was cancelled or
// was terminated in the original is still lost in the fork, so the fork fails, or is cancelled, at the fan-in: fork the
// fork at that branch to re-run it as well, or fork at the fan-out step to re-run every branch. An override at a step
// inside a branch counts as that branch's own write at the fan-in.
//
// The fork can run a task while the original's call to it is still going. A flow can close, after Terminate for
// example, before a task it was running returns, and that task runs on until it returns or its time budget ends. Fork
// does not wait for it. The fork's steps have keys of their own, so an idempotency key taken from Flow.StepKey does not
// match the original's. If an effect must not happen twice, have the task take its idempotency key from the flow's
// state, which the fork keeps, and have the system that receives it enforce the key. If the two runs must not overlap
// at all, check that the original's work has stopped before you fork it. Waiting out the step's time budget is enough
// only if the host and the task honor the deadline.
//
// Returns 404 for an unknown key, and 409 while the root of the step's tree is open, even if the step's own subflow has
// closed. A step of a deleted flow is a 404 too, or a 409 if the flow was deleted before it was archived and is not
// removed yet. A step of a flow with DeleteOnCompletion is a 409 from the moment the flow completes. A malformed key,
// an option out of range, Baggage that is not a JSON object, and stateOverrides that are not a JSON object, have an
// invalid field name ([workflow.IsValidFieldName]) or hold text the database cannot store are a 400. Baggage, or a
// state with the overrides applied, over 256 MB is a 413.
//
// Fork is not idempotent: each call makes another fork. A 504 means the database did not confirm the commit in time:
// the fork may exist, and a retry may make a second. The outcome is as uncertain if, while Fork commits, ctx ends or
// the connection to the database is lost, which is a 500, or Shutdown cancels the call, which is a 503.
func (e *Engine) Fork(ctx context.Context, stepKey string, stateOverrides any, opts *workflow.FlowOptions) (flowKey string, err error) {
	ctx, release, err := e.admitIngress(ctx, "fork")
	if err != nil {
		return "", errors.Trace(err)
	}
	defer release(&err)
	return e.forkFlow(ctx, stepKey, stateOverrides, opts)
}

// History returns a flow's steps, ordered by depth, each with its key, task, status, error, timing and links to the
// steps before and after it. A step that ran a subgraph carries the subflow's key and steps in SubgraphKey and
// SubHistory; if it ran the subgraph again after a Retry, they are those of the latest run. The steps carry no State or
// Changes: Step returns one step's.
//
// Any flow key works, a subflow's included, and so does an archived flow's. The result is not paged: a flow with a very
// wide fan-out, or a large tree of subflows, returns every step at once. Returns 404 for an unknown key, including a
// flow deleted or marked for deletion, as a DeleteOnCompletion flow is from the moment it completes, and 400 for a
// malformed one.
func (e *Engine) History(ctx context.Context, flowKey string) (steps []workflow.FlowStep, err error) {
	ctx, release, err := e.admitIngress(ctx, "history")
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer release(&err)
	return e.history(ctx, flowKey)
}

// Summary returns one flow's summary by its key, as the lists return it: open or closed, archived or not.
// FlowSummary.Subgraph tells a subflow from a root. RootFlowKey names the root, whose key Terminate, Cancel, Delete and
// Continue take, and ParentStepKey the step that called the subflow. Any flow key works, a subflow's included.
//
// Returns 404 for an unknown key, including a flow deleted or marked for deletion, as a DeleteOnCompletion flow is from
// the moment it completes, and 400 for a malformed one.
func (e *Engine) Summary(ctx context.Context, flowKey string) (summary *workflow.FlowSummary, err error) {
	ctx, release, err := e.admitIngress(ctx, "summary")
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer release(&err)
	return e.summary(ctx, flowKey)
}

// Interrupts returns the prompts that a flow waits on: the interrupts, in the flow and in every subflow beneath it,
// that have not been answered, in the order in which their steps were created. A flow is interrupted from its first
// prompt on, while its other branches still run, so more may follow. A step that called a subgraph is not listed; the
// subflow's own prompts are.
//
// Any flow key works, a subflow's included. The list is empty for a flow that waits on nothing, a closed one included,
// and for one that is being terminated, which takes no Resume. While a flow is Cancelling, the list can hold prompts
// that are about to be withdrawn. It is not paged: a flow with a very wide fan-out that waits in every branch returns
// all of them, each with its payload, at once.
//
// Returns 404 for an unknown key, including a removed flow's, and 400 for a malformed one.
func (e *Engine) Interrupts(ctx context.Context, flowKey string) (interrupts []workflow.Interrupt, err error) {
	ctx, release, err := e.admitIngress(ctx, "interrupts")
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer release(&err)
	return e.interrupts(ctx, flowKey)
}

// Step returns one step by its key, with its State, the input it ran on, and its Changes, what it wrote. It also
// returns the payload of the step's interrupt, and PrevKey and NextKey, to walk the flow a step at a time. StartedAt,
// EngineID, Parked and the subgraph fields are empty: History returns those.
//
// Step keys come from History, from Interrupts, from FlowSummary.ParentStepKey, and from a task's own flow.StepKey. A
// step of an archived flow works too. Returns 404 for an unknown key, and for a step of a flow marked for deletion once
// its deletion is due: at once after Delete, and about a minute after a DeleteOnCompletion flow completes. Returns 400
// for a malformed key.
func (e *Engine) Step(ctx context.Context, stepKey string) (step *workflow.FlowStep, err error) {
	ctx, release, err := e.admitIngress(ctx, "step")
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer release(&err)
	return e.step(ctx, stepKey)
}

// ListOpen returns the open flows, running or interrupted, that match query's filters, and its window on when each last
// changed status (FlowSummary.UpdatedAt) if it sets one: at most Query.Limit of them, the most recently updated first,
// ties broken by shard and then newest flow. Only root flows are listed, unless Query.IncludeSubgraphs is set.
// Query.Limit is required, at most 65,536; the window's bounds are not. A Query.Status that is not open is a 400.
//
// It shows the latest flows as of now, and is not for paging: a flow that changes moves to the front, so a second call
// for older flows could miss it. To see more of them, raise the Limit or narrow the filters. The order across shards
// compares the times recorded by each shard's own database, so flows updated within the clock skew between two shard
// servers may be listed out of order.
//
// A flow that closes leaves this list at once for ListRecentlyClosed, and moves on to ListClosed when it is archived,
// about a minute later, or longer while archiving lags or fails. A flow deleted without archiving is never in
// ListClosed: at a retention of 0 no flow is, and a flow with DeleteOnCompletion that completes is in neither list.
//
// The list is whole or an error: if one shard does not answer, the call fails. Set Query.Shard to list the others one
// at a time.
func (e *Engine) ListOpen(ctx context.Context, query workflow.Query) (summaries []workflow.FlowSummary, err error) {
	ctx, release, err := e.admitIngress(ctx, "list_open")
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer release(&err)
	return e.listOpen(ctx, query)
}

// ListClosed returns the closed flows (completed, failed, terminated or cancelled) that match query's filters within
// its window on when each was archived (FlowSummary.ArchivedAt): the most recently archived first, ties broken by shard
// and then newest flow. Only root flows are listed, unless Query.IncludeSubgraphs is set. It returns the first
// Query.Limit of them and every other one archived in the same millisecond as the last, so it can return more than
// Query.Limit. Flows are archived in batches that share a time, so on a busy system that is often a few hundred more;
// with IncludeSubgraphs, a flow with a very large tree can add the whole tree.
//
// A flow is archived, and so listed here, about a minute after it closes, or longer while archiving lags or fails;
// until then it is in ListRecentlyClosed. Query.Limit, at most 65,536, and both of the window's bounds are required,
// and a Query.Status that is not closed is a 400.
//
// A window is cut to what the archive can hold: nothing before the retention's first day ([Engine.SetRetention]),
// nothing archived after now; a window outside both returns no flows. What is left may reach at most 31 days of the
// archive (today and the 30 before it, as much as the default retention keeps), or the call is a 400; split a longer
// range into windows. Each day the window reaches is read on every shard, so a search over many days wants a low Limit.
// Times compare to the millisecond. At a retention of 0 nothing is archived, so nothing new is listed.
//
// An archived flow never changes, so you can walk a time range: while a call returns Query.Limit flows or more, call
// again with ToTime set to the ArchivedAt of the last one. ToTime is exclusive and no call splits a millisecond, so the
// walk returns each flow once.
//
// If you poll forward instead, from the last check up to now, keep the newest bound behind now by more than archiving a
// tree takes, and you see each flow once. Flows archived together are stamped with the time their batch began, so they
// can appear after a later stamp has. That is seconds, but a tree too large for one batch is copied over many and
// listed once the copy is done, stamped with the time it began: minutes, or hours for the very largest. Archive times
// come from each shard's database and the window is cut by this process's clock, so flows within the skew between them
// may be listed out of order, or, at a window's edge, missed.
//
// The list is whole or an error: if one shard does not answer, the call fails. Set Query.Shard to list the others one
// at a time.
func (e *Engine) ListClosed(ctx context.Context, query workflow.Query) (summaries []workflow.FlowSummary, err error) {
	ctx, release, err := e.admitIngress(ctx, "list_closed")
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer release(&err)
	limit, err := listLimit(query)
	if err != nil {
		return nil, errors.Trace(err)
	}
	rows, err := e.listArchived(ctx, query, limit, false, "list_closed")
	if err != nil {
		return nil, errors.Trace(err)
	}
	return summariesOf(rows), nil
}

// ListRecentlyClosed returns the closed flows (completed, failed, terminated or cancelled) that are not archived yet
// and match query's filters, and its window on when each closed (FlowSummary.UpdatedAt) if it sets one: at most
// Query.Limit of them, the most recently closed first, ties broken by shard and then newest flow. Only root flows are
// listed, unless Query.IncludeSubgraphs is set. Query.Limit is required, at most 65,536; the window's bounds are not. A
// Query.Status that is not closed is a 400.
//
// A flow is listed here from when it closes until it is archived, about a minute later, or longer while archiving lags
// or fails, and then in ListClosed. To combine the two lists, call ListRecentlyClosed and then ListClosed, and drop
// duplicates by FlowKey: a flow archived between the two calls is in both, while in the other order it could be in
// neither. Together they are not every flow that ever closed: each call is held to its Limit, ListClosed covers only
// its window, and a flow deleted without archiving is never in it.
//
// A flow marked for deletion is not listed, which includes a flow with DeleteOnCompletion from the moment it completes.
// At a retention of 0 nothing is archived: a closed flow is listed here until it is deleted, about a minute after it
// closes. Like ListOpen it shows the latest flows as of now and is not for paging, and flows closed within the clock
// skew between two shard servers may be listed out of order.
//
// The list is whole or an error: if one shard does not answer, the call fails. Set Query.Shard to list the others one
// at a time.
func (e *Engine) ListRecentlyClosed(ctx context.Context, query workflow.Query) (summaries []workflow.FlowSummary, err error) {
	ctx, release, err := e.admitIngress(ctx, "list_recently_closed")
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer release(&err)
	return e.listRecentlyClosed(ctx, query)
}

// Delete removes a closed flow and every subflow beneath it, addressed by the root's key. It marks the flow for
// deletion and returns, and the database rows are deleted in the background.
//
// An archived flow is gone from every read when Delete returns. A flow not archived yet, normally one that closed
// within the last minute, is removed shortly after, without archiving it. Until then the lists, History, Summary and
// Step already leave it out, while Snapshot, Fingerprint, Await and Poll still report its outcome. The same holds for a
// flow archived so recently that the engine is still cleaning up after the move.
//
// An open flow is a 409: Terminate it first. A flow being terminated is deleted once it closes, not archived: Delete
// records that and returns.
//
// Returns 404 for an unknown key, including that of a flow already removed or deleted from the archive, and 400 for a
// malformed key or a subflow's. Calling Delete again while the flow is still to be removed is success, so if you retry
// a Delete whose response was lost, take both nil and a 404 as done.
//
// Each flow deleted costs the database writes in proportion to its rows, and dead rows to vacuum. To remove many flows,
// a shorter retention ([Engine.SetRetention]) or PurgeBefore drops whole days at once.
func (e *Engine) Delete(ctx context.Context, flowKey string) (err error) {
	ctx, release, err := e.admitIngress(ctx, "delete")
	if err != nil {
		return errors.Trace(err)
	}
	defer release(&err)
	return e.deleteFlow(ctx, flowKey)
}

// Purge removes the closed flows ListClosed would list for a query, and every subflow beneath them, oldest archived
// first: at most Query.Limit root flows in a call. Query.Limit (at most 65,536) and both bounds of the window are
// required. The window is on when a flow was archived, and may reach at most 31 days of the archive, or the call is a
// 400: purge a longer range a month at a time. A Query.Status that is not closed is a 400, as is IncludeSubgraphs,
// since a subflow is removed with its root.
//
// Purge returns how many root flows it removed, and whether it is done: call it again until done is true. done is true
// when the call found fewer matching flows than its limit and removed every one. If a shard does not answer, Purge
// returns an error, and removed still counts the flows that the call did remove: call it again for the rest.
//
// Purge covers only what is archived, and never touches an open flow. A flow that closed about a minute ago or less is
// still on its way to the archive, and stays there longer if archiving fails. For an erasure that must take those too,
// confirm that they have reached the archive and call Purge again, or Delete them by key: ListRecentlyClosed lists
// them.
//
// A removed flow is gone from every list, and from every read of the archive, when the call returns. For one archived
// so recently that the engine is still cleaning up after the move, Snapshot, Fingerprint, Await and Poll keep reporting
// the outcome until that is done. The rows of a removed flow are deleted in the background, so its storage is released
// later, or when its day drops. The metric dwarf_archive_deletions_pending counts the flows that the background
// deletion found and could not delete yet, because another transaction holds them or the deletion fails.
//
// Deleting rows writes in proportion to them and leaves dead rows for the database to vacuum. That vacuum competes with
// the work in flight, so run a large purge in off-peak hours. Purge is for removing specific records: for bulk removal,
// the retention ([Engine.SetRetention]) and PurgeBefore drop whole days.
func (e *Engine) Purge(ctx context.Context, query workflow.Query) (removed int, done bool, err error) {
	ctx, release, err := e.admitIngress(ctx, "purge")
	if err != nil {
		return 0, false, errors.Trace(err)
	}
	defer release(&err)
	return e.purge(ctx, query)
}

// ShardInfo reports, for every shard, whether it answers a trivial query and how fast. It returns a row per shard, in
// the order of their indexes, even when some are down, with the failure recorded on that shard's row, so it is the call
// to make when a shard is suspect. It reads no table, so it costs the same however large the shards grow.
//
// Pass a ctx with a deadline, since a shard that hangs holds the call until ctx ends, or for about 30 seconds. When ctx
// ends, the shards that have not answered carry its error on their rows, and ShardInfo itself returns no error. So a
// ctx that is cancelled early makes healthy shards look down.
func (e *Engine) ShardInfo(ctx context.Context) (shards []ShardSummary, err error) {
	ctx, release, err := e.admitIngress(ctx, "shard_info")
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer release(&err)
	shards, err = e.shardInfo(ctx)
	// A probe's failure is recorded on its row, not returned, so a probe Shutdown cancelled would read as a shard down.
	if shutErr := shutdownErr(ctx); shutErr != nil {
		return nil, shutErr
	}
	return shards, err
}

// Await blocks until a flow stops, then returns its outcome: it closes, or it is interrupted and waits for a Resume
// ([workflow.FlowOutcome.Stopped]). A flow that failed, or was terminated or cancelled, is an outcome and not an error,
// so check FlowOutcome.Status. An interrupted flow being terminated waits for no Resume, so Await waits for it to
// close; one that is Cancelling may have its prompt withdrawn, so Await waits until it is not. Any flow key works, a
// subflow's included, and so does an archived flow's.
//
// Pass a ctx with a deadline. It is the only bound on the wait, since a flow can run for as long as its work takes. A
// ctx without one times out after 15 minutes, which is a guard against blocking forever, not a wait to design around.
// If your deadline is shorter than the flow, use Poll instead.
//
// A wait that runs out, at ctx's deadline or after those 15 minutes, returns a 408 error that satisfies errors.Is(err,
// context.DeadlineExceeded). If ctx is cancelled, the 408 satisfies errors.Is(err, context.Canceled) instead. The flow
// is unaffected and keeps running, and you still hold the key to Await, Snapshot or Terminate it later. Returns 404 for
// an unknown key, including a removed flow's, and 400 for a malformed one.
func (e *Engine) Await(ctx context.Context, flowKey string) (outcome *workflow.FlowOutcome, err error) {
	ctx, release, err := e.admitIngress(ctx, "await")
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer release(&err)
	return e.awaitStopped(ctx, flowKey)
}

// Poll returns a flow's current outcome, blocking up to the ctx deadline for the flow to stop. Unlike Await, it does
// not take a ctx that ends for an error: it returns the outcome it last read, which has not stopped
// ([workflow.FlowOutcome.Stopped] reports false), so a caller that bridges a long-running flow to a bounded request,
// such as an HTTP poll, can answer within its budget and poll again. If ctx ends before Poll has read the flow at all,
// it reports the flow as running. An interrupted flow being terminated, or one that is Cancelling, has not stopped
// either.
//
// The ctx deadline is the budget, so pass one. Without it Poll blocks for up to 15 minutes before it answers, which is
// rarely what a polling caller wants.
//
// A real failure still returns an error: a 404 for an unknown key, including a removed flow's, and a 400 for a
// malformed one. A flow that failed, or was terminated or cancelled, is an outcome and not an error.
func (e *Engine) Poll(ctx context.Context, flowKey string) (outcome *workflow.FlowOutcome, err error) {
	ctx, release, err := e.admitIngress(ctx, "poll")
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer release(&err)
	outcome, err = e.await(ctx, flowKey)
	if err == nil && !outcome.Stopped() {
		// Not stopped means the caller's budget ran out; a wait Shutdown ended is a 503.
		if shutErr := shutdownErr(ctx); shutErr != nil {
			return nil, shutErr
		}
	}
	return outcome, err
}

// Run creates, starts, and awaits a flow in one call, returning the new flow's key alongside its outcome. The flow has
// stopped then: it has closed, or it is interrupted and waits for a Resume. A flow that failed, or was terminated or
// cancelled, is an outcome and not an error, so check FlowOutcome.Status. initialState and opts are Create's: a struct
// or a map, or nil for an empty state, and the flow's policy, with nil for the defaults.
//
// Pass a ctx with a deadline. It bounds the wait, and without one the wait times out after 15 minutes.
//
// If Run returns an error, look at flowKey. With a key, the flow exists and only the wait failed, most commonly because
// ctx ended first. The flow keeps running, as it is durable and not bound to this call, and you can Await, Snapshot or
// Terminate it by the key. Do not run it again, which would create a second flow, whatever the status code. Run never
// terminates the flow on your behalf, so call Terminate if you want it torn down on a timeout. A wait that runs out is
// a 408 that satisfies errors.Is(err, context.DeadlineExceeded), or errors.Is(err, context.Canceled) if ctx was
// cancelled. A database that did not answer the wait in time is a 504, and a Shutdown during the wait is a 503.
//
// An empty flowKey means that the create was not confirmed, and usually no flow exists. An error from the host's
// LoadGraph is such a failure, and is returned with its own status code. An invalid argument is a 400, and an initial
// state or Baggage over 256 MB a 413. But a flow can exist, with no key to name it, if the call was cut short as the
// create committed. That is a 504 if the database did not confirm the commit in time, a 500 if ctx ended or the
// connection to the database was lost, and a 503 if Shutdown cancelled the call. Running again after one of these may
// create a second flow.
func (e *Engine) Run(ctx context.Context, workflowURL string, initialState any, opts *workflow.FlowOptions) (flowKey string, outcome *workflow.FlowOutcome, err error) {
	ctx, release, err := e.admitIngress(ctx, "run")
	if err != nil {
		return "", nil, errors.Trace(err)
	}
	defer release(&err)
	return e.run(ctx, workflowURL, initialState, opts)
}

// Continue creates and runs a new flow from the completed root flow that flowKey names, archived or not, and returns
// the new flow's key. The new flow runs the same graph and starts from the final state of the flow it continues, with
// additionalState, a struct or a map, combined into it. A field that has a reducer in the graph combines the two
// values, the final state's first; if additionalState leaves the field out or sets it to nil, the field keeps its
// value. A field without a reducer takes the value from additionalState, and nil deletes it.
//
// The new flow inherits the policy of the one it continues: nil opts, or an option left unset, keeps that flow's value,
// and one that is set replaces it. There are two exceptions. DeleteOnCompletion is never inherited, and setting another
// FairnessKey without a FairnessWeight takes the default weight. A nil Baggage keeps that flow's, so the new flow runs
// with the identity of its caller: pass an empty object to clear it. The graph is the one stored with that flow, so
// LoadGraph is not called for it with new Baggage: a host that authorizes in LoadGraph checks the caller before it
// calls Continue.
//
// Continue builds on the flow it is given, so continuing one flow twice makes two successors; a caller that chains
// flows continues the key each Continue returns. Like Create, it is not idempotent: a Continue retried after a lost
// response makes a second flow. A 504 means the database did not confirm its commit in time, so the flow may exist. The
// outcome is as uncertain if, while Continue commits, ctx ends or the connection to the database is lost, which is a
// 500, or Shutdown cancels the call, which is a 503.
//
// It returns 404 for an unknown key, and 409 for a flow that is not completed. A deleted flow is a 404 too, or a 409 if
// it was deleted before it was archived and is not removed yet. A flow with DeleteOnCompletion is a 409 from the moment
// it completes. A malformed key, a subflow's key, an option out of range, and Baggage that is not a JSON object are a
// 400. So is an additionalState that is not a JSON object, has an invalid field name ([workflow.IsValidFieldName]),
// holds text the database cannot store, or gives a field a value that its reducer cannot combine. A combined state or
// Baggage over 256 MB is a 413.
func (e *Engine) Continue(ctx context.Context, flowKey string, additionalState any, opts *workflow.FlowOptions) (nextKey string, err error) {
	ctx, release, err := e.admitIngress(ctx, "continue")
	if err != nil {
		return "", errors.Trace(err)
	}
	defer release(&err)
	return e.continueFlow(ctx, flowKey, additionalState, opts)
}
