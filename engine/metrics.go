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
	"maps"
	"math"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/microbus-io/errors"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// metricScope is the OpenTelemetry instrumentation scope for the engine's instruments. Its Resource
// (service identity) comes from the injected MeterProvider, not from here - the engine never stamps
// service.name/instance attributes (those are resource-level, owned by the host's OTEL pipeline).
const metricScope = "github.com/microbus-io/dwarf"

// Attribute cardinality and PII are the host's to bound via a metric View.

// engineMetrics holds the engine's OpenTelemetry instruments. The counters are incremented inline at
// their event sites; the gauges are observable (async) and pulled by observeGauges at collection time.
type engineMetrics struct {
	flowsStarted          metric.Int64Counter
	flowsClosed           metric.Int64Counter
	stepsExecuted         metric.Int64Counter
	stepsRecovered        metric.Int64Counter
	stepsUnwedged         metric.Int64Counter
	stepsWriteRetried     metric.Int64Counter
	stepsWriteFailed      metric.Int64Counter
	flowsOrphaned         metric.Int64Counter
	stateWriteBytes       metric.Int64Counter
	stateReadBytes        metric.Int64Counter
	stepsClaimLost        metric.Int64Counter
	stepsClaimPreempted   metric.Int64Counter
	stepsOffered          metric.Int64Counter
	turnWait              metric.Float64Histogram
	gateWait              metric.Float64Histogram
	dbPhaseSeconds        metric.Float64Histogram
	shardOperationSeconds metric.Float64Histogram
	ingressOperations     metric.Int64Counter
	peerChanges           metric.Int64Counter
	placementSkipped      metric.Int64Counter
	flowsRemoved          metric.Int64Counter
	flowsExpired          metric.Int64Counter
	expireFailed          metric.Int64Counter

	reg metric.Registration // the observable-gauge callback registration, unregistered at Shutdown

	// Memoized attribute options for the hot-path recorders, one memo per attribute shape.
	dbPhaseOpts        [2]*attrOpts // by enterDBPhase's role index
	shardOpts          measureOpts[int]
	stateOpts          measureOpts[string]
	stepExecOpts       measureOpts[stepExecKey]
	flowStartOpts      measureOpts[flowKeyAttrs]
	flowEndOpts        measureOpts[flowKeyAttrs]
	shardOperationOpts measureOpts[shardOperationKey]
	ingressOpts        measureOpts[ingressKey]
}

// attrOpts is one attribute set, prebuilt as the option slices the instruments take. Passing a stored slice
// rather than building metric.WithAttributes per call avoids both the attribute.Set (copied and sorted on
// every call) and the variadic option slice, which escapes through the instrument interface.
type attrOpts struct {
	add []metric.AddOption
	rec []metric.RecordOption
}

func newAttrOpts(attrs ...attribute.KeyValue) *attrOpts {
	opt := metric.WithAttributeSet(attribute.NewSet(attrs...))
	return &attrOpts{add: []metric.AddOption{opt}, rec: []metric.RecordOption{opt}}
}

// measureOptsCap bounds each memo: past it a tuple is built per call rather than memoized. Every attribute value
// is the engine's own, so a memo stays far below it; the cap guards against one that is not.
const measureOptsCap = 4096

// measureOpts memoizes attrOpts per attribute tuple, so the hot-path recorders allocate nothing per call:
// garbage per step is what sets the collector's cadence. Reads are one atomic load of an immutable map, so no
// recorder takes a lock; a miss clones the map under the mutex, once per tuple, and a full memo is not locked
// at all.
type measureOpts[K comparable] struct {
	mutex sync.Mutex
	known atomic.Pointer[map[K]*attrOpts]
}

// get returns k's options, building them with build on a miss. build must not capture, so passing it costs
// no allocation.
func (c *measureOpts[K]) get(k K, build func(K) *attrOpts) *attrOpts {
	m := c.known.Load()
	if m != nil {
		if o, ok := (*m)[k]; ok {
			return o
		}
	}
	o := build(k)
	if m != nil && len(*m) >= measureOptsCap {
		return o
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	m = c.known.Load()
	if m == nil {
		fresh := map[K]*attrOpts{k: o}
		c.known.Store(&fresh)
		return o
	}
	if existing, ok := (*m)[k]; ok {
		return existing
	}
	if len(*m) >= measureOptsCap {
		return o
	}
	grown := maps.Clone(*m)
	grown[k] = o
	c.known.Store(&grown)
	return o
}

type stepExecKey struct {
	status string
	shard  int
}

type shardOperationKey struct {
	op    string
	shard int
}

type ingressKey struct {
	op, status string
}

type flowKeyAttrs struct {
	status, priority string
	shard            int
}

// shardAttrOpts returns the options carrying only the shard attribute.
func (m *engineMetrics) shardAttrOpts(shard int) *attrOpts {
	return m.shardOpts.get(shard, func(shard int) *attrOpts {
		return newAttrOpts(shardAttr(shard))
	})
}

// initMetrics creates the engine's instruments from the resolved MeterProvider and registers the
// observable-gauge callback. Called from initRuntime. With no provider injected it falls back to the
// global otel.GetMeterProvider(), which is the no-op provider unless the host configures the SDK - so
// in unit tests (and unconfigured standalone use) the instruments are no-ops and the callback is never
// invoked, which also keeps the background backlog refresh from ever querying (see backlogLoop).
func (e *Engine) initMetrics() error {
	meter := e.diags.Meter()
	m := &engineMetrics{}

	var errs []error
	ctr := func(name, desc string) metric.Int64Counter {
		c, err := meter.Int64Counter(name, metric.WithDescription(desc))
		if err != nil {
			errs = append(errs, errors.Trace(err))
		}
		return c
	}
	// Counter instrument names carry no _total suffix; the Prometheus exporter appends it at scrape time.
	// Unit-denominated counters end with the unit (…_bytes), per the Prometheus naming convention.
	m.flowsStarted = ctr("dwarf_flows_started", "Counts flows that have been started, by the shard they were placed on, and by priority (1 to 5, any other as other). The shard attribute measures PLACEMENT: a replica places a new flow on a shard it dispatches, or by each shard's declared Weight once any weight other than 1 is set, so a skew here means the fleet's work is not spread the way the Create calls or the weights intended, and one shard's steps carry more than their share. The increase of this minus that of dwarf_flows_closed over a window is how many open flows were gained or lost in it, per shard and per priority; read it as a rate, since each replica's counters restart from zero with the replica. Note a closed-loop caller makes starts and terminations equal by construction - only an open-loop arrival rate lets a shortfall here indict the CALLER rather than the engine.")
	m.flowsClosed = ctr("dwarf_flows_closed", "Counts flows that have closed - reached a terminal status - by the shard holding them, by priority (1 to 5, any other as other), and BY WHICH terminal status - completed, failed, terminated, or cancelled. All four are counted, so dwarf_flows_started minus this does not drift upward by every flow that did not finish cleanly. Subgraph children are counted here and as starts, so a tree nets to zero. Split by status for the failure/termination/cancellation rates; dwarf_steps_executed{status} is the step-level view of the same thing.")
	m.stepsExecuted = ctr("dwarf_steps_executed", "Counts steps that have been executed, by disposition (status) and by the shard holding them. The shard attribute is what turns this into per-shard dispatch throughput - the quantity a per-shard piston, pool and partition all separately govern, and the one a fleet-wide total hides.")
	m.stepsRecovered = ctr("dwarf_steps_recovered", "Counts steps reset to pending because their worker is gone - the crash-recovery path - by the shard holding them and by reason: lease_recovery for a running step whose lease expired (its task runs again), peer_lost for a step whose replica stopped refreshing its registry row before the lease ran out (a running step's task runs again; a completed one is replayed), previous_run for a step a replica restarted under the same pinned engine id found its previous run still holding (a running step's task runs again; a completed one is replayed), orphan_repair for a completed step whose transition never committed (it is replayed from its recorded completion; its task does not run again). A nonzero lease_recovery or peer_lost rate means workers are dying or overrunning their lease; each step they take back is logged at warn with its task name and its flow's correlation id.")
	m.stepsUnwedged = ctr("dwarf_steps_unwedged", "Counts parked steps recovered by the wedge sweep, labelled by park type. A nonzero value signals a latent bug whose effect the sweep papered over.")
	m.stepsWriteRetried = ctr("dwarf_steps_write_retried", "Counts in-place retries of a step's persistence write after a non-contention database error. The task is NOT re-executed; only the write is retried. A rising count tracks database flakiness, not workflow failure.")
	m.stepsWriteFailed = ctr("dwarf_steps_write_failed", "Counts steps terminalized because their outcome could not be persisted while the database was reachable - i.e. the payload, not the database, was the problem. A nonzero value signals a latent bug (an unstorable value, a column/packet limit, a constraint violation), like dwarf_steps_unwedged.")
	m.flowsOrphaned = ctr("dwarf_flows_orphaned", "Counts running flows the orphan sweep found stranded and could not repair - every step terminal, none touched within the threshold, and no step whose transition never committed. A nonzero value signals a latent bug, like dwarf_steps_unwedged; the sweep does not re-drive such a flow.")
	bytesCtr := func(name, desc string) metric.Int64Counter {
		c, err := meter.Int64Counter(name, metric.WithDescription(desc), metric.WithUnit("By"))
		if err != nil {
			errs = append(errs, errors.Trace(err))
		}
		return c
	}
	// State byte throughput on the dispatch hot path only: rates here track against the database's
	// byte-throughput ceiling (disk/WAL), which binds separately from its steps ceiling. Reads/writes by
	// the introspection APIs (the lists, History, Snapshot) and flow-row writes (final_state) are not counted.
	m.stateWriteBytes = bytesCtr("dwarf_state_write_bytes", "Counts payload bytes written to step rows on the execution path, by column (state, state_refs, changes, interrupt_payload).")
	m.stateReadBytes = bytesCtr("dwarf_state_read_bytes", "Counts payload bytes read from step rows on the execution path, by column (state, changes, resume_data, subgraph_result, and state_ref for a large field stored once and read back from the step holding it).")

	// The piston-owned instruments (the three dwarf_refill_* plus dwarf_steps_stolen) are NOT built here.
	// They belong to the pistons, which own the cycle they measure, and are resolved from the meter this
	// engine hands each of them (initRuntime) - one instrumentation scope for the whole engine, whoever
	// records into it. Building them here as well would register each name twice on one meter, with
	// descriptions and bucket boundaries that had already drifted apart. Their `shard` attribute must stay
	// a STRING to match the ones below; see internal/piston for what a type split silently breaks.
	// Buckets span sub-millisecond (uncontended) to seconds (the exit side saturated): the whole question
	// this answers is which of those a deployment is in.
	gateWait, err := meter.Float64Histogram("dwarf_turnstile_gate_wait_seconds",
		metric.WithUnit("s"),
		metric.WithDescription("Time a worker spent waiting for its FIRST turn - the one taken before it picks a candidate up, per shard. It is the queue in front of dispatch, and the only turn a worker waits for while holding no work, which is also what stops the crew growing into a saturated shard. A worker that finds its shard's turns all taken tries other shards with work first, so a sample is recorded against the shard that gave the turn and includes that search; a shard passed over records nothing. Observed on every successful acquire, INCLUDING the ones whose pop then lost the race and took nothing, so count is admissions rather than dispatches and sum/count is the mean wait. Read against dwarf_turnstile_wait_seconds: this one rising alone means work is being ADMITTED more slowly, both rising means the shard's connections are the constraint."),
		metric.WithExplicitBucketBoundaries(0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5))
	if err != nil {
		errs = append(errs, errors.Trace(err))
	}
	turnWait, err := meter.Float64Histogram("dwarf_turnstile_wait_seconds",
		metric.WithUnit("s"),
		metric.WithDescription("Time a worker spent waiting for the turn that RECORDS a finished step, per shard. A step that has run is ranked by its time at the database, its host call not counted, so it is served ahead of work that arrived after its own began - a sustained wait here means the shard's connections are saturated by work at least as old, not that completions are queued behind dispatch. Observed on every completion, so count is completions and sum/count is the mean; near-zero throughout is the healthy state."),
		metric.WithExplicitBucketBoundaries(0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5))
	if err != nil {
		errs = append(errs, errors.Trace(err))
	}
	dbPhaseSeconds, err := meter.Float64Histogram("dwarf_db_phase_seconds",
		metric.WithUnit("s"),
		metric.WithDescription("Wall-clock time a worker spent INSIDE a database phase, by role (enter/exit): admission to the host call for enter, the host call to the end of the step for exit. It is the phase's true residence, and it is measured rather than inferred because nothing else can supply it - the turnstile wait covers only the queue in FRONT of each call, and summing a step's individual query times misses the connection wait and the Go-side work between them. Read it against dwarf_turnstile_gate_wait_seconds to tell a phase that is slow from one that is merely queued, and against the turn count to see whether that count is anywhere near the concurrency this workload actually needs."),
		metric.WithExplicitBucketBoundaries(0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10))
	if err != nil {
		errs = append(errs, errors.Trace(err))
	}
	// Timed from the request for the operation's turn to its release, never the whole call: what falls outside
	// the turn - Create's graph load, Await's park - is the host's time or the flow's, and recording it would
	// make every shard look slow together, which is the one comparison this instrument is for.
	shardOperationSeconds, err := meter.Float64Histogram("dwarf_shard_operation_seconds",
		metric.WithUnit("s"),
		metric.WithDescription("Time an API operation spent on a shard, by operation (op) and shard: the wait for its turn at the shard's turnstile plus its database work, from requesting the turn to releasing it. Work outside the shard is not counted - Create's graph load is the host's, and Await, Poll and Run's wait for the flow to stop is the flow's; their reads of the flow are recorded as snapshot. An operation that spans every shard (ListOpen, ListRecentlyClosed, ListClosed, PurgeBefore, ShardInfo) records one sample per shard it touched, and Purge one per stage it runs on a shard (reading the archive, deleting there). This is the latency a caller pays on each shard, so it is the instrument that finds a SLOW SHARD: compare one op's p90 across shards. A caller with bounded concurrency stalls on that shard's calls and then has fewer left for the others, so one slow shard slows the whole fleet. To tell why, read the slow shard's turnstile: free turns (dwarf_turnstile_available) while the operation is slow rule out queueing, so its database is slow per query; no free turns means calls are queueing, which a slow database causes as surely as extra load does, so read dwarf_turnstile_waiting and dwarf_turnstile_wait_seconds against the shard's own history and the server's own metrics to tell which."),
		metric.WithExplicitBucketBoundaries(0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10))
	if err != nil {
		errs = append(errs, errors.Trace(err))
	}
	m.dbPhaseSeconds = dbPhaseSeconds
	m.shardOperationSeconds = shardOperationSeconds
	// One count per call, recorded on the way out of each exported operation, never in opTurn: a call that fails
	// before its turn - a bad request, a failed graph load - takes none, and a call across shards takes one per shard.
	m.ingressOperations = ctr("dwarf_ingress_operations", "Counts calls to the engine's API, by operation (op) and by how each ended (status_code): 200 for success, else the status code of the error the caller got - 4xx for the caller's request (malformed, unknown, in conflict with the flow's state), 5xx for the database or the engine, 500 for an error that carries no status, such as a lost connection. A status the engine itself does not answer with - a host's own, carried by its graph load's error - counts as its class (4xx, 5xx), and one outside 0-999 as other, so the values stay a fixed set. A call whose caller cancelled its context counts as 499, and one whose caller's deadline passed as 408, whatever error that produced, so a caller giving up never counts as a server error. A call made while the engine is not running - before Startup, after Shutdown - is not counted, and one Shutdown ends counts as 503. One count per call however many shards it touched, so this is the call rate, where dwarf_shard_operation_seconds is the time spent on each shard. A Create whose flow was committed but whose reply was lost counts as the error the caller saw. Await and Run return a 408 when their wait runs out, which is normal for a long flow, so split by op before alerting on errors.")
	m.turnWait = turnWait
	m.gateWait = gateWait
	m.stepsOffered = ctr("dwarf_steps_offered", "Counts steps admitted to this replica's candidate cache by the DOORBELL rather than selected by a refill cycle - a step whose predecessor just completed, taking the slot it vacated. Read against dwarf_refill_candidates_selected it is the share of dispatch that came from step origination instead of from the weighted fairness plan; a high share is normal under load (a partition that drains to empty between cycles admits the next step at once) and is what keeps a sequential chain from paying a cycle per hop.")
	m.stepsClaimPreempted = ctr("dwarf_steps_claim_preempted", "Counts popped candidates skipped without a claim attempt because a sibling worker in this replica already had one in flight for that step - round trips SAVED, the counterpart to dwarf_steps_claim_lost. The refiller re-selects a step whose claim is uncommitted (the selection predicate reads committed state), so this rises with the scan rate rather than with the replica count. Compare the two: a healthy engine converts what would have been lost claims into skips.")
	m.peerChanges = ctr("dwarf_peer_changes", "Counts times a shard's observed replica count MOVED, by shard. In a settled fleet this must be ZERO for the whole run: every increment past the initial join re-divides that shard's connection pool and re-seats every replica's residue class of step ids, so a nonzero rate means the fleet is churning and the two divisors are chasing it. The usual cause is not a real join or departure but a stale registry row - a replica that died without deleting its row inflates the count until it ages out, and a crash-loop with random ids accumulates them faster than that.")
	m.placementSkipped = ctr("dwarf_placement_skipped", "Counts new flows placed on another shard because this replica could not read this one - its peer registry reads had stopped landing for two read cadences (dwarf_peer_blind_seconds) - by the shard left out. Zero in a healthy fleet. It rises steadily while a shard is down or hung. Short, frequent bursts mean a shard whose registry reads take about as long as the read cadence: it reads blind and readable in turn, so placement keeps leaving it out and taking it back.")
	m.stepsClaimLost = ctr("dwarf_steps_claim_lost", "Counts claim attempts whose CAS matched no row - the step was already claimed by a peer, or left the claimable state (terminated, cancelled, resumed, parked) between selection and claim. The lease-contention signal: measured against dwarf_steps_executed it is the share of dispatch round trips that produced no work, and it rises with the replica count when replicas select overlapping candidates. Not an error - the step is simply someone else's - but a high ratio means the fleet is paying for round trips it cannot use.")

	// The archive's instruments count work the janitors and the removals do anyway: none costs
	// a statement. Exact counts of the live or archive tables by status (a GROUP BY linear in the tables) and the
	// database's own statistics (a privileged read in four dialect shapes) are left to the server's exporter.
	m.flowsRemoved = ctr("dwarf_flows_removed", "Counts root flows Delete and Purge removed, by shard, by operation (op: delete, purge) and by side: archive for an archived tree marked for deletion, which a background job then deletes (dwarf_archive_deletions_pending counts those it cannot yet), live for a closed tree not archived yet that Delete scheduled for deletion, which is then deleted within seconds and counted as dwarf_flows_reaped{reason=\"deleted\"}. Purge reads only the archive, so it counts on the archive side only.")
	m.flowsExpired = ctr("dwarf_flows_expired", "Counts root flows asked to terminate because they were still open after the flow expiration (SetFlowExpiration), by shard, each once, when the pass marks it. Each is also counted in dwarf_flows_closed{status=\"terminated\"} once it closes, with its subgraph flows. Zero while the expiration is off.")
	m.expireFailed = ctr("dwarf_flows_expire_failed", "Counts attempts to mark an expired root flow for termination that failed, by shard - attempts, not flows: a root that fails again is counted on every pass, up to an hour apart, until it is marked. Expect zero: the database failing the mark. The error log names the flow and the cause.")

	gauge := func(name, desc, unit string) metric.Int64ObservableGauge {
		g, err := meter.Int64ObservableGauge(name, metric.WithDescription(desc), metric.WithUnit(unit))
		if err != nil {
			errs = append(errs, errors.Trace(err))
		}
		return g
	}
	// A duration gauge is float64 SECONDS, not integer milliseconds. Seconds is the OTEL convention for a
	// duration, and float64 is what keeps the convention affordable: this quantity is a cycle interval, ~0.067s
	// in a healthy fleet, so an integer-seconds gauge would read 0 both there AND for a shard three cycles
	// behind - the entire range that matters collapsed into one bucket.
	gaugeF := func(name, desc, unit string) metric.Float64ObservableGauge {
		g, err := meter.Float64ObservableGauge(name, metric.WithDescription(desc), metric.WithUnit(unit))
		if err != nil {
			errs = append(errs, errors.Trace(err))
		}
		return g
	}
	// The gauges split into two kinds, and the difference is NOT cosmetic - it decides how a dashboard
	// must aggregate them across replicas:
	//   - PER-REPLICA (this replica's own state): queueDepth and most of the rest. Sum across replicas.
	//   - PER-SHARD (a fact about the shared shard database, reported by the replicas responsible for it):
	//     stepsPending, oldestAge and wakeLag from the shard's leader, dispatchLag from each of its dispatchers.
	//     More than one replica can report the same shard - two dispatchers, or an old and a new leader
	//     mid-handoff - so take the max per shard, never the sum.
	// Each description says so, because that is where an operator building a panel actually reads it.
	//
	// No gauge costs a query at collection time. The per-band pair is computed by the shard's leader in the
	// background (backlogLoop) and read here from a cache; the lag rides the band scan the piston runs
	// anyway. Keep it that way: a collector may scrape at any rate, and every replica runs this callback. Do
	// not add per-task running concurrency either: it is another per-shard GROUP BY, carries the least bounded
	// label in the set (task_url), and per-downstream concurrency belongs to the host, which owns the account
	// and tenant identity the engine cannot see - the same rule that keeps backpressure out of the engine.
	queueDepth := gauge("dwarf_steps_queue_depth", "Per-replica: steps waiting in this replica's local worker cache. Sum across replicas.", "")
	stepsPending := gauge("dwarf_steps_pending", "Per-shard: due pending steps in each priority band of that shard (1 to 5, every other band summed as other), refreshed every 30s by the one replica leading the shard. Take the max per shard and priority (two replicas can briefly both report one shard while the lead passes), then sum across shards.", "")
	oldestAge := gauge("dwarf_steps_oldest_pending_age_seconds", "Per-shard: how long the longest-due pending step in each priority band of that shard (1 to 5, every other band as other) has been due, refreshed every 30s by the one replica leading the shard. It covers every band, including those strict priority is holding back; dwarf_steps_dispatch_lag_seconds is the live reading for the band being served. Aggregate with max.", "s")
	wakeLag := gaugeF("dwarf_steps_wake_lag_seconds", "Per-shard: how long the parked step first to wake on that shard has waited past its wake time, refreshed every 30s by the one replica leading the shard. A step that sleeps or backs off for longer than a minute is parked, out of dispatch, and a background job on the shard's dispatchers unparks it a minute before it is due. Zero while that job keeps up; past 60 s a step already due is still parked, and nothing dispatches it until the job reaches it. Aggregate with max.", "s")
	dispatchLag := gaugeF("dwarf_steps_dispatch_lag_seconds", "Per-shard: how long the most overdue step in the priority bands being served has been due on that shard, as seen by each replica dispatching the shard. It is read from the selection scan the replica runs several times a second, so it is current to within a cycle and costs no query. Under a second in a fleet that keeps up; rising means dispatch is falling behind. A band that better-priority work leaves no capacity for is left out, since strict priority, not dispatch, is holding that work. Aggregate with max - the max across a shard's dispatchers covers the whole shard. It sees the bands being served only; dwarf_steps_oldest_pending_age_seconds covers the others.", "s")
	// The two peer gauges are PER-REPLICA readings of a per-shard fact, and both are pulled from the Sonars
	// rather than emitted by them - internal/peers deliberately owns no meter, so this is the one scope that
	// has to stay in step. Neither queries anything: both are atomic reads of what the last reading published.
	peerReplicas := gauge("dwarf_peer_replicas", "Per-replica, per-shard: how many replicas this one currently sees holding connections to that shard - the fleet that shard's dispatchers are picked from. Replicas should AGREE on it, so a spread across the fleet is itself the signal: one replica reading 3 while its peers read 4 is sizing its pool for a fleet that does not exist. It is deliberately slow to fall (a reading that did not happen is not evidence anybody left), so a drop lags a real departure by a reading or two.", "")
	shardDispatching := gauge("dwarf_shard_dispatching", "Per-replica, per-shard: 1 when this replica is one of that shard's dispatchers - holding a share of its connection budget and running its steps - and 0 when it does not dispatch there - holding a two-connection reader pool, or a share of the budget only until steps it already claimed there finish. Summed across the fleet it is how many replicas dispatch each shard; a shard summing to zero is running nothing.", "")
	tallyAge := gaugeF("dwarf_refill_tally_age_seconds", "Per-replica: how long ago the STALEST shard still in this replica's planner reported. Every shard plans from a merged view of every shard's LAST report, so a piston cycling slowly holds its peers' plans on a picture that old - the global priority band and the per-key slice rule are both computed from those mixed-freshness tallies. Expect roughly one cycle interval in a healthy fleet; sustained multiples name a shard whose piston has fallen behind its peers, which no throughput number can distinguish from a slow database. Single-shard deployments always read ~one interval and can ignore it.", "s")
	// Instantaneous, so a turnstile saturated all window without being sampled empty looks idle -
	// dwarf_turnstile_wait_seconds is the durable half of that pair.
	turnstileAvail := gauge("dwarf_turnstile_available", "Per-replica, per-shard: turns currently free at the shard's turnstile. Turns are a fixed multiple of that shard's connection pool, so this is how much of the admission budget is unspoken for right now. It is deliberately LARGER than the pool: a turn admits a caller to compete for a connection rather than reserving one, and with only as many turns as connections the pool runs below capacity for want of anyone queued for it (measured: a 6x throughput collapse). Sustained zero means the shard's connections are the binding constraint; read the wait histograms for how long callers are actually queueing, since an instantaneous sample cannot tell a turnstile saturated all window from an idle one. A NEGATIVE value is only ever a live resize that shrank the ceiling below what is currently held; it self-corrects as those holders return.", "")
	turnstileWaiting := gauge("dwarf_turnstile_waiting", "Per-replica, per-shard: callers queued at the shard's turnstile right now. Unlike the free-turn count this has no ceiling, so it is the one that shows how deep a queue has become rather than merely that it is non-empty - and because a caller queues once per database call rather than once per step, it counts calls in flight, not workers. Read with dwarf_turnstile_available: available at zero with this climbing is a shard falling behind, while both near zero is an idle one.", "")
	// No high-water companion, deliberately: a peak held since process start is a constant within hours of
	// startup, and a WINDOWED peak - which is the one an operator actually wants - is max_over_time on this
	// gauge, computed by the metrics backend for free. An instrument cannot do that better than the query can.
	dbPhaseWorkers := gauge("dwarf_db_phase_workers", "Per-replica, BY ROLE (enter/exit): worker goroutines inside a metered database phase right now. This is the quantity that sets connection-pool pressure, and nothing else reports it - dwarf_workers_resident is the whole crew, and a worker parked in the host call still holds its candidate, so the crew's idle count cannot be differenced to get it. Read against dwarf_turnstile_available: a phase count far above the turns a shard has means most of those workers are queued rather than working. For the pressure a phase actually reached rather than what the collection tick caught, take max_over_time of this - the two roles peak at different moments, so do not sum them.", "")
	workersResident := gauge("dwarf_workers_resident", "Per-replica: worker goroutines that exist. It grows on demand up to the completion-storm ceiling and falls again as workers measure themselves surplus and retire, never below the connection-derived floor. Read against dwarf_turnstile_available to tell the two long-task regimes apart: a crew far above the turn count with turns free is serving long tasks correctly, while a crew pinned at the ceiling is the one to alarm on. Rising under load and settling back afterwards is the shrink rule working; wide oscillation at steady load is not. Sum across replicas.", "")
	peerBlind := gauge("dwarf_peer_blind_seconds", "Per-replica, per-shard: how long since that shard's registry was last read successfully. Zero on a healthy Sonar. Past two read cadences the replica is BLIND there - it holds its last known fleet (the safe direction for pools) and stops partitioning that shard's candidates (the safe direction for work), so a nonzero value explains both at once and is the first thing to check when a shard's counts look frozen.", "s")
	// The two in-flight state gauges are ONE reading and are near-useless apart: the quotient is the mean
	// state a task carries, and that is what says which of the two multipliers is loading this replica -
	// a few carriers each holding a large document, or a wide fan-out of carriers each holding a little.
	// They point at different work, and no single number distinguishes them.
	inFlightBytes := gauge("dwarf_state_in_flight_bytes", "Per-replica: state payload this replica is holding across host calls right now - the JSON each in-flight task's carrier was built from, summed over the tasks currently inside ExecuteTask. Divide by dwarf_state_in_flight_steps for the mean state a task carries: a large mean says state SIZE is what loads this replica, a small mean against a large count says fan-out WIDTH is. It measures the wire form, not the decoded maps that occupy the heap - read against Go heap to get the decode expansion factor, which is the number that says whether holding state in decoded form is worth what it costs. This is the one instrument for a cost the engine otherwise cannot see at all: workers hold no connection during a host call, so the crew grows freely for long tasks, and held state times crew size is the memory ceiling nothing else reports. Sum across replicas.", "By")
	inFlightSteps := gauge("dwarf_state_in_flight_steps", "Per-replica: tasks currently inside a host call - the denominator for dwarf_state_in_flight_bytes. It is NOT dwarf_workers_resident (workers that EXIST, most of which are idle or in a database phase) and NOT dwarf_db_phase_workers (workers in a database phase, which is the opposite population - a task inside a host call holds no connection); neither can serve as this denominator. Sum across replicas.", "")

	// Archive gauges are per-shard facts, aggregated with max. Janitor readings come from dispatching replicas;
	// archive-day readings come from every replica, using its latest catalog observation. The archive lag, failing,
	// attempt, sweep and archive deletion gauges are the janitor's jobs' own (internal/janitor).
	janitorProgress := gaugeF("dwarf_janitor_progress_age_seconds", "Per shard and job: how long since the job last made progress - work done that moved it forward - or since its janitor started, on each replica dispatching the shard. A job with work makes progress batch after batch, so this stays near zero while there is work and grows while there is none; growing while the job's work waits means the job is blocked or failing, and the logs say why. A recovery job (lease_recovery, orphan_repair, wedge_sweep) makes progress with every pass that runs to its end, so it stays under the job's interval - a minute, five for wedge_sweep - plus the length of a pass while the job is well. Aggregate with max.", "s")
	archiveOldest := gaugeF("dwarf_archive_oldest_day_age_seconds", "Per-shard: how long ago the oldest archive day on that shard began, by each replica's last reading of the days. About the retention plus a day once maintenance keeps up, and up to two hours more, since days drop on hourly passes; beyond that, expired days are not being dropped. Aggregate with max.", "s")

	// A counter, but observed: the shard counts the deadlines its calls ran past (internal/database), and this reads
	// the count, as the peer gauges read the Sonars.
	dbDeadlines, err := meter.Int64ObservableCounter("dwarf_db_deadlines_exceeded", metric.WithDescription("Per-replica, per-shard: database calls this replica gave up on because they ran past their deadline, by kind: short for a call with a fixed amount of database work (a claim, a step's own writes), medium for one whose work grows with one flow (a fan-in, a failed flow's final state, a subgraph chain), long for one that spans flows. Zero on a healthy shard. A steady rise on one shard means its database is hung or stuck on a lock - the calls return to their callers instead of holding their workers - and the logs name the calls. Sum across replicas."))
	if err != nil {
		errs = append(errs, errors.Trace(err))
	}

	stateCacheBytes := gauge("dwarf_state_cache_bytes", "Per-replica: memory the state cache is charged for right now - the large state fields this replica keeps for the steps that read them next, each counted at its size plus a per-entry overhead of a few hundred bytes. It is bounded by SetStateCacheSize (a tenth of the memory limit by default) and by 1,048,576 fields, so the cache is full - evicting its least recently used fields - when this is pinned at that size, OR below it once 1,048,576 small fields are held. A field unread for 5 minutes expires, but it is counted until a later store or a lookup of it removes it, so on a replica that has gone quiet the reading holds at its last level rather than falling with the working set. Sum across replicas.", "By")

	reg, err := meter.RegisterCallback(
		func(ctx context.Context, o metric.Observer) error {
			return e.observeGauges(ctx, o, observableGauges{
				queueDepth:       queueDepth,
				stepsPending:     stepsPending,
				oldestAge:        oldestAge,
				wakeLag:          wakeLag,
				dispatchLag:      dispatchLag,
				peerReplicas:     peerReplicas,
				shardDispatching: shardDispatching,
				peerBlind:        peerBlind,
				tallyAge:         tallyAge,
				turnstileAvail:   turnstileAvail,
				turnstileWaiting: turnstileWaiting,
				workersRes:       workersResident,
				dbPhase:          dbPhaseWorkers,
				inFlightBytes:    inFlightBytes,
				inFlightSteps:    inFlightSteps,
				stateCacheBytes:  stateCacheBytes,
				archiveOldest:    archiveOldest,
				janitorProgress:  janitorProgress,
				dbDeadlines:      dbDeadlines,
			})
		},
		queueDepth, stepsPending, oldestAge, wakeLag, dispatchLag, peerReplicas, shardDispatching, peerBlind, tallyAge,
		turnstileAvail, turnstileWaiting, workersResident, inFlightBytes, inFlightSteps, stateCacheBytes,
		dbPhaseWorkers, archiveOldest,
		janitorProgress, dbDeadlines,
	)
	if err != nil {
		errs = append(errs, errors.Trace(err))
	}
	m.reg = reg
	m.dbPhaseOpts[0] = newAttrOpts(attribute.String("role", phaseEnter))
	m.dbPhaseOpts[1] = newAttrOpts(attribute.String("role", phaseExit))

	e.metrics = m
	return errors.Join(errs...)
}

// closeMetrics unregisters the observable-gauge callback so it is not invoked after the databases are
// closed. Safe to call when metrics were never initialized.
func (e *Engine) closeMetrics() {
	if e.metrics != nil && e.metrics.reg != nil {
		_ = e.metrics.reg.Unregister()
	}
}

// observableGauges bundles the gauge instruments handed to the collection callback.
type observableGauges struct {
	queueDepth       metric.Int64ObservableGauge
	stepsPending     metric.Int64ObservableGauge
	oldestAge        metric.Int64ObservableGauge
	wakeLag          metric.Float64ObservableGauge
	dispatchLag      metric.Float64ObservableGauge
	peerReplicas     metric.Int64ObservableGauge
	shardDispatching metric.Int64ObservableGauge
	peerBlind        metric.Int64ObservableGauge
	tallyAge         metric.Float64ObservableGauge
	turnstileAvail   metric.Int64ObservableGauge
	turnstileWaiting metric.Int64ObservableGauge
	dbPhase          metric.Int64ObservableGauge
	workersRes       metric.Int64ObservableGauge
	// The two in-flight state gauges are one reading; see their descriptions for why the quotient, not
	// either alone, is what an operator reads.
	inFlightBytes   metric.Int64ObservableGauge
	inFlightSteps   metric.Int64ObservableGauge
	stateCacheBytes metric.Int64ObservableGauge
	archiveOldest   metric.Float64ObservableGauge
	janitorProgress metric.Float64ObservableGauge
	dbDeadlines     metric.Int64ObservableCounter
}

// observeGauges is the observable-gauge callback. Every reading is from memory: it makes no query, so a
// scrape is never load. The per-replica gauges sum across replicas; the per-shard ones aggregate with max.
func (e *Engine) observeGauges(ctx context.Context, o metric.Observer, g observableGauges) error {
	// Local in-memory gauges - no DB.
	o.ObserveInt64(g.queueDepth, int64(e.cache.Len()))

	if c := e.crew.Load(); c != nil {
		o.ObserveInt64(g.workersRes, int64(c.Resident()))
	}

	// Read as a pair, in this order, so a collection landing mid-dispatch cannot report bytes against a
	// count that already includes the carrier those bytes belong to - the quotient is the whole point, and
	// it is only ever read down (a low mean), never up. Neither is a query.
	o.ObserveInt64(g.inFlightBytes, e.inFlightStateBytes.Load())
	o.ObserveInt64(g.inFlightSteps, e.inFlightStateSteps.Load())
	o.ObserveInt64(g.stateCacheBytes, e.stateCache.Bytes())

	// The turn counts, taken as ONE snapshot rather than a read per shard: they are the quantity a storm
	// moves fastest, and per-shard reads would report different instants as a mixed picture.
	availBy, waitingBy := e.db.Turns()

	for idx, role := range []string{phaseEnter, phaseExit} {
		o.ObserveInt64(g.dbPhase, e.dbPhaseWorkers[idx].Load(),
			metric.WithAttributes(attribute.String("role", role)))
	}

	now := time.Now()
	// Peer readings, per shard: atomic reads of what each Sonar last published, so this costs no round trip
	// and stays honest while a shard is unreadable (the count holds, and blindFor is what says why).
	for _, idx := range e.db.Indices() {
		shard := metric.WithAttributes(shardAttr(idx))
		o.ObserveInt64(g.peerReplicas, int64(e.replicasOn(idx)), shard)
		dispatching := int64(0)
		if e.dispatchesOn(idx) {
			dispatching = 1
		}
		o.ObserveInt64(g.shardDispatching, dispatching, shard)
		if s := e.sonarFor(idx); s != nil {
			o.ObserveInt64(g.peerBlind, int64(s.BlindFor().Seconds()), shard)
		}
		// Free turns and queued callers are one reading in two halves: the first saturates at zero and so
		// cannot show how bad it has got, the second has no ceiling and so can.
		if n, ok := availBy[idx]; ok {
			o.ObserveInt64(g.turnstileAvail, int64(n), shard)
		}
		if n, ok := waitingBy[idx]; ok {
			o.ObserveInt64(g.turnstileWaiting, int64(n), shard)
		}
		// The janitor's readings only while dispatching, for the same reason as the dispatch lag below: only a
		// dispatcher runs the janitor, and a replica that stopped must not keep reporting a shard it no longer cleans.
		if dispatching == 1 {
			if j := e.janitorOn(idx); j != nil {
				for job, age := range j.JobAges(now) {
					o.ObserveFloat64(g.janitorProgress, age.Seconds(),
						metric.WithAttributes(shardAttr(idx), attribute.String("job", job)))
				}
			}
		}
		if sh, err := e.db.Shard(idx); err == nil {
			shortCalls, mediumCalls, longCalls := sh.Deadlines()
			o.ObserveInt64(g.dbDeadlines, shortCalls, metric.WithAttributes(shardAttr(idx), attribute.String("kind", "short")))
			o.ObserveInt64(g.dbDeadlines, mediumCalls, metric.WithAttributes(shardAttr(idx), attribute.String("kind", "medium")))
			o.ObserveInt64(g.dbDeadlines, longCalls, metric.WithAttributes(shardAttr(idx), attribute.String("kind", "long")))
		}
		actors := e.actorsOn(idx)
		if actors != nil {
			a := actors.archive
			days := a.DaysIn(math.MinInt, math.MaxInt)
			if len(days) > 0 {
				// A day begins where the one before it ends.
				o.ObserveFloat64(g.archiveOldest, max(now.Sub(a.DayEnds(days[0]-1)), 0).Seconds(), shard)
			}
		}
		// Only while dispatching: a reader's piston is idle and has no reading, and a replica that just
		// stopped dispatching must not keep reporting the lag of a shard it no longer looks at.
		if dispatching == 1 && actors != nil {
			if lag, ok := actors.piston.DispatchLag(); ok {
				o.ObserveFloat64(g.dispatchLag, lag.Seconds(), shard)
			}
		}
	}

	// Tally age: an in-memory read of the planner's own map, unconditional because zero (no shard has
	// reported yet) is a meaningful reading rather than an absent one.
	o.ObserveFloat64(g.tallyAge, e.planner.TallyAge().Seconds())

	// The per-band backlog, from the cache the shard's leader refreshes in the background. Asking for it is
	// also what starts that refresh: nothing is queried for gauges nobody collects.
	e.backlogWanted.Store(true)
	e.backlogMu.Lock()
	defer e.backlogMu.Unlock()
	for shard, b := range e.backlogByShard {
		if time.Since(b.at) <= backlogStaleIntervals*backlogInterval {
			for priority, n := range b.pending {
				attrs := metric.WithAttributes(shardAttr(shard), attribute.String("priority", priority))
				o.ObserveInt64(g.stepsPending, n, attrs)
				o.ObserveInt64(g.oldestAge, b.oldestS[priority], attrs)
			}
		}
		if time.Since(b.wakeAt) <= backlogStaleIntervals*backlogInterval {
			o.ObserveFloat64(g.wakeLag, b.wakeLag.Seconds(), metric.WithAttributes(shardAttr(shard)))
		}
	}
	return nil
}

// --- Inline counter helpers (no-op until initMetrics has run). ---

// metricFlowStarted counts a flow start against the shard it was PLACED on. Every start path must call it
// (Create, Continue and Fork), or the standard in-flight panel - started minus ended - drifts by one
// per uncounted flow.
//
// priority is recorded through priorityLabel, so it takes at most six values whatever SetMaxPriority allows.
func (e *Engine) metricFlowStarted(ctx context.Context, priority, shardNum int) {
	e.flowsStartedCount.Add(1)
	if e.metrics == nil {
		return
	}
	opts := e.metrics.flowStartOpts.get(flowKeyAttrs{shard: shardNum, priority: priorityLabel(priority)}, func(k flowKeyAttrs) *attrOpts {
		return newAttrOpts(shardAttr(k.shard), attribute.String("priority", k.priority))
	})
	e.metrics.flowsStarted.Add(ctx, 1, opts.add...)
}

// metricFlowClosed counts a flow reaching a terminal status, with the same shard and priority its start was
// counted under, so the two subtract per attribute.
func (e *Engine) metricFlowClosed(ctx context.Context, status string, priority, shardNum int) {
	e.flowsClosedCount.Add(1)
	if e.metrics == nil {
		return
	}
	opts := e.metrics.flowEndOpts.get(flowKeyAttrs{status: status, shard: shardNum, priority: priorityLabel(priority)}, func(k flowKeyAttrs) *attrOpts {
		return newAttrOpts(attribute.String("status", k.status), shardAttr(k.shard), attribute.String("priority", k.priority))
	})
	e.metrics.flowsClosed.Add(ctx, 1, opts.add...)
}

// The `column` attribute on the byte counters is the dwarf_steps column the bytes moved through -
// "state" (snapshots), "changes" (task output deltas), "resume_data", "interrupt_payload",
// "subgraph_result", and on reads "state_ref" (the anchor rows a state-refs resolve scans) - bounded
// cardinality, and lets a chart split task data from engine snapshots from human-in-the-loop payloads. Sum
// across the attribute for the total.

func (e *Engine) metricStateWriteBytes(ctx context.Context, column string, n int) {
	if e.metrics == nil || n <= 0 {
		return
	}
	e.metrics.stateWriteBytes.Add(ctx, int64(n), e.metrics.stateBytesAttrOpts(column).add...)
}

// stateBytesAttrOpts returns the options shared by the two byte counters.
func (m *engineMetrics) stateBytesAttrOpts(column string) *attrOpts {
	return m.stateOpts.get(column, func(column string) *attrOpts {
		return newAttrOpts(attribute.String("column", column))
	})
}

func (e *Engine) metricStateReadBytes(ctx context.Context, column string, n int) {
	if e.metrics == nil || n <= 0 {
		return
	}
	e.metrics.stateReadBytes.Add(ctx, int64(n), e.metrics.stateBytesAttrOpts(column).add...)
}

// metricStepOffered counts a candidate the doorbell admitted to the local cache.
func (e *Engine) metricStepOffered(ctx context.Context) {
	if e.metrics == nil {
		return
	}
	e.metrics.stepsOffered.Add(ctx, 1)
}

func (e *Engine) metricStepExecuted(ctx context.Context, status string, shardNum int) {
	if e.metrics == nil {
		return
	}
	// Step dispositions are counted by status and shard, never by task name: a host may build a graph per flow, so
	// task names are unbounded. The shard makes per-shard dispatch rate readable: a piston, a pool and a residue class
	// are all per shard, so a fleet-wide total cannot show one shard falling behind the others.
	opts := e.metrics.stepExecOpts.get(stepExecKey{status: status, shard: shardNum}, func(k stepExecKey) *attrOpts {
		return newAttrOpts(attribute.String("status", k.status), shardAttr(k.shard))
	})
	e.metrics.stepsExecuted.Add(ctx, 1, opts.add...)
}

// metricShardOperation records one API operation's time on a shard (dwarf_shard_operation_seconds). opTurn is its only
// caller, and passes the caller's ctx so an exemplar links to the caller's trace.
func (e *Engine) metricShardOperation(ctx context.Context, op string, shardNum int, d time.Duration) {
	if e.metrics == nil || e.metrics.shardOperationSeconds == nil {
		return
	}
	opts := e.metrics.shardOperationOpts.get(shardOperationKey{op: op, shard: shardNum}, func(k shardOperationKey) *attrOpts {
		return newAttrOpts(attribute.String("op", k.op), shardAttr(k.shard))
	})
	e.metrics.shardOperationSeconds.Record(ctx, d.Seconds(), opts.rec...)
}

// metricIngressOperation counts one call to an exported operation by how it ended (dwarf_ingress_operations). The release
// that admitIngress hands each exported operation calls it while the call is still admitted, which orders the read of
// e.metrics after initMetrics wrote it and before a Startup retrying a failed one writes it; no operation calls another, so every call
// counts once.
func (e *Engine) metricIngressOperation(ctx context.Context, op string, err *error) {
	if e.metrics == nil {
		return
	}
	opts := e.metrics.ingressOpts.get(ingressKey{op: op, status: ingressStatusLabel(ingressStatus(ctx, *err))}, func(k ingressKey) *attrOpts {
		return newAttrOpts(attribute.String("op", k.op), attribute.String("status_code", k.status))
	})
	e.metrics.ingressOperations.Add(ctx, 1, opts.add...)
}

// statusClientClosedRequest is the status of a call whose caller went away: not in net/http, but the code a proxy
// logs for it.
const statusClientClosedRequest = 499

// ingressStatus is how a call ended, for dwarf_ingress_operations. A caller that gave up is told by its own context,
// not by the error: what giving up produces varies - a driver's error, a turnstile's, a wait's own 408 - and is
// never the server's failure.
func ingressStatus(ctx context.Context, err error) int {
	switch {
	case err == nil:
		return http.StatusOK
	case errors.Is(ctx.Err(), context.Canceled):
		return statusClientClosedRequest
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return http.StatusRequestTimeout
	}
	return errors.StatusCode(err)
}

// ingressStatusLabels are the statuses the engine itself answers an API call with, each recorded as it is.
var ingressStatusLabels = func() map[int]string {
	labels := map[int]string{}
	for _, code := range []int{
		http.StatusOK, http.StatusBadRequest, http.StatusNotFound, http.StatusRequestTimeout, http.StatusConflict,
		http.StatusRequestEntityTooLarge, statusClientClosedRequest, http.StatusInternalServerError,
		http.StatusNotImplemented, http.StatusServiceUnavailable, http.StatusGatewayTimeout,
	} {
		labels[code] = strconv.Itoa(code)
	}
	return labels
}()

// ingressClassLabels are the classes a status from 0 to 999 outside ingressStatusLabels is recorded as.
var ingressClassLabels = [10]string{"0xx", "1xx", "2xx", "3xx", "4xx", "5xx", "6xx", "7xx", "8xx", "9xx"}

// ingressStatusLabel is dwarf_ingress_operations' status_code for a call that ended with code: the engine's own
// statuses as they are, any other from 0 to 999 as its class, and anything else as other. A host's code reaches a
// caller through LoadGraph's error, so recorded as it is the label would take as many values as hosts return.
// Every label is a constant, so the memo's key costs no allocation.
func ingressStatusLabel(code int) string {
	if label, ok := ingressStatusLabels[code]; ok {
		return label
	}
	if code < 0 || code > 999 {
		return "other"
	}
	return ingressClassLabels[code/100]
}

// priorityLabels are the priorities recorded as they are, each at its own index.
var priorityLabels = [...]string{1: "1", 2: "2", 3: "3", 4: "4", 5: "5"}

// priorityLabel is the priority attribute's value for a flow or band at priority p: 1 to 5 as they are, and any
// other as other. SetMaxPriority allows up to maxPriorityCeiling levels, and the attribute multiplies shard (and
// status) on its instruments, so recorded as it is it would take each instrument past the SDK's limit
// on attribute sets at a few shards. Every label is a constant, so the memo's key costs no allocation.
func priorityLabel(p int) string {
	if p >= 1 && p < len(priorityLabels) {
		return priorityLabels[p]
	}
	return "other"
}

// metricPeerCountChanged records that one shard's observed replica count moved. Deliberately driven from
// the reconcile loop rather than from recomputePools: that one returns early whenever no shard's dispatcher
// slots moved, and a replica-count change need not move them (a reader or await-only replica joining, say)
// - and a churn counter that reads zero because nobody looked is worse than none at all.
func (e *Engine) metricPeerCountChanged(ctx context.Context, shardNum, from, to int) {
	e.diags.Logger().InfoContext(ctx, "Fleet size changed", "shard", shardNum, "from", from, "to", to)
	if e.metrics == nil {
		return
	}
	e.metrics.peerChanges.Add(ctx, 1, metric.WithAttributes(shardAttr(shardNum)))
}

// metricPlacementSkipped counts one new flow placed elsewhere because this replica read the shard as blind.
func (e *Engine) metricPlacementSkipped(ctx context.Context, shardNum int) {
	if e.metrics == nil {
		return
	}
	e.metrics.placementSkipped.Add(ctx, 1, metric.WithAttributes(shardAttr(shardNum)))
}

// recoveredPeerLost is dwarf_steps_recovered's reason for a step taken back because its owner is gone from the registry
// before its lease ran out (recoverLostOwners, and the orphan repair's rewind of a gone owner's step).
const recoveredPeerLost = "peer_lost"

// recoveredPreviousRun is dwarf_steps_recovered's reason for a step a previous run of this engine id still held
// (previousRun), taken back by lease recovery or the orphan repair.
const recoveredPreviousRun = "previous_run"

// metricStepsRecovered counts n steps a recovery job took back on a shard; the reason is the job's name.
func (e *Engine) metricStepsRecovered(ctx context.Context, reason string, shardNum, n int) {
	if e.metrics == nil || n <= 0 {
		return
	}
	e.metrics.stepsRecovered.Add(ctx, int64(n), metric.WithAttributes(attribute.String("reason", reason), shardAttr(shardNum)))
}

// metricStepWriteRetried counts a retry of the WRITE, never of the task. It is the signal that the database is
// flaky; it does not imply anything went wrong with the workflow, and a run in which it rises but
// dwarf_steps_write_failed stays zero is one where every blip was absorbed with no re-execution.
func (e *Engine) metricStepWriteRetried(ctx context.Context, shardNum int) {
	if e.metrics == nil {
		return
	}
	// STRING, not Int - see shardAttr's note in internal/piston. Every `shard` attribute the engine emits
	// must be the same OTLP type or a backend that distinguishes them cannot group across them.
	e.metrics.stepsWriteRetried.Add(ctx, 1, metric.WithAttributes(shardAttr(shardNum)))
}

// metricStepWriteFailed is an alarm, not a statistic: the engine could reach the database and still could not
// store the step's outcome, so the payload is at fault and the failure is permanent. It carries no task name, which is
// unbounded; the error logged beside it names the task.
func (e *Engine) metricStepWriteFailed(ctx context.Context) {
	if e.metrics == nil {
		return
	}
	e.metrics.stepsWriteFailed.Add(ctx, 1)
}

// metricStepClaimLost records a claim CAS that matched no row. Unlabelled: a lost claim knows only the
// step id it failed on - the task name lives in the row it did not get to read - and the useful reading
// is fleet-wide anyway (the ratio against dwarf_steps_executed).
func (e *Engine) metricStepClaimLost(ctx context.Context) {
	if e.metrics == nil {
		return
	}
	e.metrics.stepsClaimLost.Add(ctx, 1)
}

// metricStepClaimPreempted records a candidate dropped before its claim, the saving that pairs with
// metricStepClaimLost. Unlabelled for the same reason: the useful reading is the fleet-wide rate.
func (e *Engine) metricStepClaimPreempted(ctx context.Context) {
	if e.metrics == nil {
		return
	}
	e.metrics.stepsClaimPreempted.Add(ctx, 1)
}

func (e *Engine) metricStepUnwedged(ctx context.Context, parkType string) {
	if e.metrics == nil {
		return
	}
	e.metrics.stepsUnwedged.Add(ctx, 1, metric.WithAttributes(attribute.String("park_type", parkType)))
}

// metricOrphanedFlow is an alarm, not a statistic: it counts a stranded flow the orphan sweep could NOT repair,
// because no step carries the advancing flag that marks a lost transition. The sweep never re-drives such a flow
// (that would duplicate transition-evaluation logic, and a false positive could double-advance it), so a nonzero
// value is a residual bug, surfaced for an operator alongside the error log, which names the flow and its workflow.
func (e *Engine) metricOrphanedFlow(ctx context.Context) {
	if e.metrics == nil {
		return
	}
	e.metrics.flowsOrphaned.Add(ctx, 1)
}

// shardAttr is the shard attribute every engine instrument carries. It is a string, as the piston's and the janitor's
// are: a backend that distinguishes attribute types would read an int beside it as a different attribute.
func shardAttr(shardNum int) attribute.KeyValue {
	return attribute.String("shard", strconv.Itoa(shardNum))
}

// The sides a Delete or Purge removes from (dwarf_flows_removed).
const (
	removedFromLive    = "live"
	removedFromArchive = "archive"
)

// metricFlowsRemoved counts roots newly removed or marked by Delete or Purge, by storage side.
func (e *Engine) metricFlowsRemoved(ctx context.Context, shardNum int, side, op string, n int) {
	if e.metrics == nil || n <= 0 {
		return
	}
	e.metrics.flowsRemoved.Add(ctx, int64(n), metric.WithAttributes(shardAttr(shardNum),
		attribute.String("side", side), attribute.String("op", op)))
}

// metricFlowsExpired counts the roots one expiration pass terminated on a shard.
func (e *Engine) metricFlowsExpired(ctx context.Context, shardNum, n int) {
	if e.metrics == nil || n <= 0 {
		return
	}
	e.metrics.flowsExpired.Add(ctx, int64(n), metric.WithAttributes(shardAttr(shardNum)))
}

// metricExpireFailed counts one failed attempt to terminate an expired root.
func (e *Engine) metricExpireFailed(ctx context.Context, shardNum int) {
	if e.metrics == nil {
		return
	}
	e.metrics.expireFailed.Add(ctx, 1, metric.WithAttributes(shardAttr(shardNum)))
}
