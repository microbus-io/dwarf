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

// Package peers reports the fleet sharing one shard's database, from that shard's replica registry.
//
// One Sonar works one shard: it owns this replica's registry row there - creating it, refreshing it,
// deleting it - reads the whole registry on its own clock, and publishes what the reading implies. An owner
// with N shards runs N of them, and nothing here spans shards: every timestamp in the registry belongs to
// the shard that stamped it, so a fleet view assembled from two shards would be comparing two clocks.
//
// A Sonar is a CONSUMER of its shard. The shard arrives already open and is closed by whoever opened it, so
// there is no Open, no Close, and no say over pool sizes. Each pass takes a priority turn on the shard, and the
// work partition it reads is published on the shard for the shard's other actors.
//
// # Driving one
//
//	s, err := peers.New(engineID, runID, shard, diags) // a *database.Shard, a *diagnostics.Diags
//	s.SetProfile(peers.Profile{RTT: rtt, Working: true, OrderingSeq: seq}) // optional; what this replica states in its row
//	s.SetEvidence(dispatcher.Liveness) // optional; without it this replica never claims to dispatch
//	s.Join(ctx)                        // announce, wait for peers to notice, then read
//	go s.Run(ctx)                      // ... and keep reading until ctx ends
//	<-runReturned
//	s.Leave(liveCtx)                   // with a context that still works
//
// Join and Run must be driven by a SINGLE goroutine and must not overlap. Every getter is safe to call from
// any goroutine at any time.
//
// Join BLOCKS for a fraction of a second by design - see its own doc. It returns with every getter seeded,
// so an owner that sizes anything from this Sonar can do so immediately afterward and never against an
// unknown fleet.
//
// Leave needs a live context, so the owner calls it after Run has returned rather than relying on Run to
// clean up on the way out. Run having returned is also what makes the delete stick: no beat can follow it,
// and a beat never creates a row.
//
// # What it publishes
//
// Replicas is how many replicas are registered on this shard, and Rank is this replica's place among those
// that may dispatch, in an order every replica computes the same way and every shard shares. InCut is whether
// the owner's cut for this shard (SetCut) puts this replica among its dispatchers - a decision the whole
// fleet agrees on with no coordination, since every replica applies the same cut to the same order. Partition is the (replicas, ordinal) pair that splits candidate selection across the replicas that
// actually serve this shard, in the shape a dispatcher consumes: ok=false means "select everything".
// Draining is how many other replicas state that they hold a dispatcher-sized share of the shard's budget
// from outside the cut, which an owner dividing that budget adds to its dispatcher count; SetDraining and
// Withdraw make the same statement for this replica. BlindFor is how long it has been since the registry
// was last read successfully, which an owner should surface: a Sonar that cannot read holds every one of its
// published values frozen.
//
// A failed read publishes NOTHING - every getter keeps reporting the last good reading - because a read
// that did not happen is not evidence that anybody left.
package peers

import (
	"context"
	"database/sql"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// The cadences and windows. Only the read cadence is settable (SetCadence), because only it prices
// something the owner can see; the rest are this package's policy, derived from the asymmetry below rather
// than from anything an owner knows better. Tests in this package assign the fields directly.
//
// The two windows are deliberately far apart, and it is not a cost decision. Over-counting the replicas
// over-sizes pools and can collapse a database, so the fresh window is generous. Over-counting the
// DISPATCHERS hands a residue class of step ids to a replica that never selects them, and work in that
// class is then run by nobody, so the dispatch window is tight. The two errors point in opposite
// directions, so THE TWO WINDOWS MUST NOT BE DERIVED FROM ONE NUMBER.

// Cadence is how often a Sonar reads the registry, and so how often every value it publishes can change.
//
// An owner that polls those values should not tick slower than this, or it discards detection it has already
// paid for. It is also what Join blocks for, twice over.
const Cadence = 250 * time.Millisecond

const (
	// scanInterval is the read cadence a Sonar is built with. It is Cadence, named separately only because
	// this is the field's default and Cadence is the owner-facing name for the same number.
	//
	// It is the more frequent of the two round trips, so it carries the cost argument the beat is held to,
	// four times over. THREE loads outvote that, and lengthening it trades against all three at once:
	//
	//   - Join. Every replica in the fleet waits TWICE this on the way up, before it may open a connection,
	//     so a second here is two seconds added to every start and to every step of a rolling deploy.
	//   - Convergence. There is no nudge entry point - deliberately, since polling this often converges
	//     faster than a fleet-membership broadcast would, which is what lets an owner do without one. Slow
	//     this down and that stops being true.
	//   - Detection, which is the load it is least sized by: both consumers respond to deployment events.
	//
	// Read the two constants together: this one is sized by startup latency and convergence, the beat by the
	// windows.
	scanInterval = Cadence
	// beatInterval is how often this replica's own row is refreshed. It only has to sit well inside the
	// tightest window a reader applies (five beats fit in the dispatch window); beating faster buys no
	// detection at all and costs a round trip on the pool the owner's dispatcher is competing for.
	beatInterval = time.Second
	// freshWindow is how long a row counts toward Replicas - some 40 beats, so a live replica has to go badly
	// wrong to be declared gone. The beat is itself a pooled write, so under heavy load it can starve for a
	// connection, which is exactly when growing pools would be most harmful.
	freshWindow = 40 * time.Second
	// dispatchWindow is how recently a replica must have proved it serves this shard to own a residue class -
	// five beats. Safe to keep this tight only because the evidence keeps arriving while a turn is still in
	// flight; without that, one slow scan would drop every healthy replica in a loaded fleet out of the
	// divisor at once, disabling partitioning precisely when overlapping selection costs the most.
	dispatchWindow = 5 * time.Second
	// stragglerAge is when a row becomes eligible for the hygiene delete - well past the point it stopped
	// counting toward anything.
	stragglerAge = 80 * time.Second
	// StragglerAge is how long since its row was refreshed a replica must be before LiveRuns leaves its run out:
	// stragglerAge, exported for an owner that also holds a gone replica's work to that age.
	StragglerAge = stragglerAge
	// PruneHealthyFor is how long the registry must have been continuously readable, this replica's own row fresh,
	// before a stale row is taken for a replica that is gone: the patience the prune waits for, exported for an owner
	// that acts on HealthyFor with the same patience.
	PruneHealthyFor = pruneHealthyFor
	// pruneHealthyFor is how long the registry must have been continuously readable before anything is
	// deleted from it. See prune: the most conservative of the three thresholds, because deleting is the only
	// irreversible thing here.
	pruneHealthyFor = 5 * time.Minute
	// maxPruneBatch bounds one hygiene delete. A crash-looping replica that mints a fresh identity per
	// restart leaves one stale row per restart, so the list is bounded by the crash rate rather than by anything
	// here; deleting a bounded slice per pass keeps the statement one shape and its parameter count trivially
	// inside every driver's ceiling.
	maxPruneBatch = 64
)

// EvidenceFunc reports whether the owner's dispatcher for this shard is turning - see SetEvidence.
type EvidenceFunc func() (turns uint64, busy, idle bool)

// partition is the pair Partition reports: how many replicas serve this shard, and which of them this one
// is. Immutable once published, so a reader always holds a pair that was true together.
type partition struct {
	dispatchers int
	// ordinal is this replica's 0-based position among the dispatchers, or -1 when it is not among them.
	ordinal int
}

// standing is what Rank, InCut and Draining report. Immutable once published.
type standing struct {
	rank       int
	candidates int
	draining   int
	// replicas is the reading's replica count. It is published through Replicas, not read from here; it is
	// kept so a gapped reading can be held against the previous raw one, as the rest of the standing is.
	replicas int
	// inCut is whether the owner's cut puts this replica among the shard's dispatchers.
	inCut bool
}

// CutFunc decides from a replica's rank and the candidate count whether that replica dispatches the shard.
// It must be pure and the same on every replica, since every replica applies it to the same order.
type CutFunc func(rank, candidates int) bool

// Profile is what a replica states about itself in its registry row, written when the row is created or
// repaired and never by the beat: facts that hold for the life of the process.
type Profile struct {
	// RTT is the round-trip time this replica measured to the shard, recorded in whole microseconds for
	// operators to query; nothing here reads it.
	RTT time.Duration
	// Working says this replica has workers and is taking on work. One that is not stays in Replicas, since
	// it still holds connections, but takes no rank: a rank is a claim on a dispatcher slot, and a replica
	// that will not dispatch would hold that slot empty.
	Working bool
	// OrderingSeq places this replica in the shared order, lowest first, ties to the lower engine id. An owner
	// with several shards must give every shard's Sonar the SAME value, so every shard orders its replicas the
	// same way: a cut that staggers across shards only balances over one order. Zero takes the wall clock in
	// Unix milliseconds when the row is first written.
	OrderingSeq int64
}

// Sonar owns this replica's row in one shard's peer registry and everything derived from reading it.
//
// Join and Run must be driven by a single goroutine. Every getter is safe to call from another one, at any
// time.
type Sonar struct {
	// engineID identifies this replica in the registry. Immutable: it is the registry's primary key, and a
	// replica that changed it mid-life would leave a stale row behind.
	engineID int64
	// runID is the run this replica's row speaks for, written with every beat: a replica restarting under its id writes
	// a new one, so the rows say which runs are alive (LiveRuns).
	runID int64
	sh    *database.Shard
	shard int
	db    *sequel.DB

	// Cadences and windows, seeded from the constants above. Immutable once anything is driven, which is what
	// lets the getters read them without synchronizing; a test assigns them between New and its first call.
	scan       time.Duration
	beat       time.Duration
	fresh      time.Duration
	dispatch   time.Duration
	straggler  time.Duration
	pruneAfter time.Duration

	evidence atomic.Pointer[EvidenceFunc]
	// cut is the owner's rule for which ranks dispatch - see SetCut.
	cut atomic.Pointer[CutFunc]
	// diags is what the Sonar reports through: its logger, and the seams it consults.
	diags *diagnostics.Diags

	// Published state: written only by the driving goroutine, read by the owner from anywhere.
	replicas atomic.Int32
	// standing is this replica's rank and the count it ranks among, published as ONE value for the same
	// reason part is: a rank only means anything against the count it was derived from - see Rank.
	standing atomic.Pointer[standing]
	// profile is what this replica states about itself in its row - see SetProfile.
	profile atomic.Pointer[Profile]
	// draining is what this replica states in its row about a share of the budget it holds from outside the
	// dispatcher cut - see SetDraining. Unlike the profile it moves during the life of the process, so the
	// beat carries it.
	draining atomic.Bool
	// rowMu serializes the writes that decide what the row states: register (run by Join and by the repair
	// on the driving goroutine), the beat (which carries the draining statement), and Withdraw (run by the
	// owner, from any goroutine). Interleaved, a repair that loaded the profile just before Withdraw flipped
	// it would INSERT the row after Withdraw's UPDATE had matched nothing, and the replica would stay ranked
	// for the drain it withdrew from; a beat would put back the draining value Withdraw replaced.
	rowMu sync.Mutex
	// part is the dispatcher count and this replica's ordinal in it, published as ONE value. They are two
	// halves of a single decision - an ordinal only means anything against the count it was derived from -
	// so a reader that caught one half of a fleet change would partition on a pair that never existed. As
	// two atomics, no store order avoids that: on a shrink (3,2)->(2,1) an ordinal-first reader sees (3,1),
	// a class this replica never owned, and on a grow a count-first reader sees the mirror of it. Both are
	// advisory - the claim CAS arbitrates and the window is one getter call wide - but the fix is cheaper
	// than the argument, and a pointer swap once per reading costs nothing.
	part atomic.Pointer[partition]
	// lastGood is the time of the last successful read, by the Sonar's clock. Seeded at construction so a
	// fresh Sonar reports no blindness and then accrues it until its first read lands. The time itself and not
	// its UnixNano, so an age taken from it is monotonic: a wall-clock step back would otherwise read a Sonar
	// that stopped reading as fresh for as long as the step, and a step forward would read a healthy one blind.
	lastGood atomic.Pointer[time.Time]

	// Driving-goroutine state, deliberately unsynchronized - nothing outside Join and Run touches it, and
	// those two are contractually one goroutine.
	//
	// lastTurns is the dispatcher's turn count as of the last beat that PUBLISHED it. Only a beat advances
	// it, so a pass that merely looks at the evidence cannot swallow a turn.
	lastTurns      uint64
	beatDispatched bool
	beatDraining   bool
	nextBeat       time.Time
	// healthySince is when the current unbroken run of successful reads began; zero before the first one.
	// Reset whenever a sustained gap interrupts the run, which is what stops blind time from counting toward
	// the prune's patience.
	healthySince time.Time
	// health is what HealthyFor reads, published as one value by each successful reading: when it was read, and when
	// the healthy run it belongs to began. Two values published apart let a reader pair a reading that ended a gap with
	// the run from before the gap.
	health      atomic.Pointer[healthRun]
	blindLogged bool
	// beatFailing reports whether the last beat failed, so a run of failures is logged once.
	beatFailing bool
	// lastRaw is the standing the previous successful reading computed, before any withholding. A gapped
	// reading is held against THIS, not against what was published, so a promotion waits one reading rather
	// than for the gaps to stop - see observe.
	lastRaw standing
	// eligible counts the consecutive readings that have put this replica in a cut it is not yet in. Entry waits
	// on it - see observe.
	eligible int
	// staleLogged reports whether this replica's own row read stale on the last reading, so the step-down is
	// logged once.
	staleLogged bool
	// lastPass is when the last pass STARTED, which is what the next one is paced from - see untilNextPass.
	lastPass time.Time
	// lastErr is the most recent read's error, kept so Join can report synchronously what the loop only logs.
	lastErr error

	// now is the clock and sleep the wait, both indirected for tests only.
	now   func() time.Time
	sleep func(ctx context.Context, d time.Duration) bool
}

// New returns a Sonar for one already-open shard, reporting through d: its logger and its seams.
//
// engineID leads because it is required rather than optional: it is the registry's PRIMARY KEY, so an unset
// one is not a harmless default - every unconfigured replica in the fleet would collide on id 0 and fight
// over a single row. A setter would make that state reachable; a constructor argument does not. runID is the run the
// replica's row speaks for, fresh at each start, and positive for the same reason.
func New(engineID, runID int64, sh *database.Shard, d *diagnostics.Diags) (*Sonar, error) {
	if engineID <= 0 {
		return nil, errors.New("engine id must be positive, got %d", engineID)
	}
	if runID <= 0 {
		return nil, errors.New("run id must be positive, got %d", runID)
	}
	if sh == nil {
		return nil, errors.New("shard is required")
	}
	shard, db := sh.Index(), sh.DB()
	if shard < 1 {
		return nil, errors.New("shard must be positive, got %d", shard)
	}
	if db == nil {
		return nil, errors.New("db is required")
	}
	s := &Sonar{
		engineID: engineID, runID: runID, sh: sh, shard: shard, db: db, now: time.Now, sleep: sleep,
		scan: scanInterval, beat: beatInterval, fresh: freshWindow,
		dispatch: dispatchWindow, straggler: stragglerAge, pruneAfter: pruneHealthyFor,
	}
	s.diags = d
	seeded := s.now()
	s.lastGood.Store(&seeded)
	s.replicas.Store(1)
	s.standing.Store(&standing{rank: 0, candidates: 1, replicas: 1, inCut: true})
	s.lastRaw = standing{rank: 0, candidates: 1, replicas: 1, inCut: true}
	s.profile.Store(&Profile{Working: true})
	s.part.Store(&partition{ordinal: -1})
	return s, nil
}

// SetEvidence supplies the one fact a Sonar cannot observe for itself: whether the owner's dispatcher for
// this shard is turning. It decides whether a beat also stamps this replica as SERVING the shard, which is
// what earns it a residue class of step ids.
//
// The three returns are read together and interpreted as: turns advanced since the last beat, or a turn has
// been running long enough to count on its own, and the dispatcher is not idling. The second term is for a
// scan that legitimately runs far longer than the dispatch window on a deep backlog - but it must mean a
// LONG turn rather than merely one in flight, because a turn that fails instantly is briefly in flight too,
// and a reader sampling on a cadence catches that often enough to keep a dispatcher that serves nothing
// looking alive for good.
//
// It is a PURE READ and may be called any number of times - the "since the last beat" part is this
// package's business, held against the turn count it last published. A consuming getter would make any
// second caller (a metric, a test) silently clear the evidence and leave a healthy dispatcher looking
// stalled.
//
// Without it a Sonar keeps its row alive and never claims to dispatch, which is exactly right for a replica
// that holds connections but claims no work: it counts toward Replicas and toward nobody's partition.
// Absence of evidence must never read as evidence.
func (s *Sonar) SetEvidence(fn EvidenceFunc) {
	if fn == nil {
		s.evidence.Store(nil)
		return
	}
	s.evidence.Store(&fn)
}

// SetCadence overrides how often this Sonar reads the registry, for an owner whose whole fleet is
// ephemeral - a test suite standing engines up and tearing them down, where the default's two-cadence Join
// would dominate every startup. Zero or negative restores Cadence. It is the only timing an owner can set;
// the windows and the beat are fixed.
//
// Shortening it shortens what derives from it - Join's wait and the blindness grace - and nothing else, so
// a short-cadence Sonar still applies the same windows to the same rows. The cut-entry stagger, counted in
// readings, takes more of them (beat/scan per stale row ahead), so it still waits a beat per row. Not safe to
// call once anything is being driven; set it before Join.
func (s *Sonar) SetCadence(d time.Duration) {
	if d <= 0 {
		d = scanInterval
	}
	s.scan = d
}

// faulted reports whether a fault is armed for this Sonar, either fleet-wide or for this shard alone.
func (s *Sonar) faulted(name string) bool {
	sm := s.diags.Seams()
	if !sm.Enabled() { // gates the assembled per-shard name in production
		return false
	}
	return sm.IsFault(name) || sm.IsFault(diagnostics.Join(name, strconv.Itoa(s.shard)))
}

// Replicas is how many replicas hold connections to this shard, self included, never below one. It
// withholds a fall on the reading that ended a blind spell, and believes a rise at once, so an owner that
// sizes anything per replica from it errs toward smaller shares.
func (s *Sonar) Replicas() int { return max(1, int(s.replicas.Load())) }

// Rank is this replica's 0-based place in the fleet's shared order on this shard, and the number of candidates
// it ranks among:
// the replicas counted by Replicas that are not await-only. Every replica computes both from the same rows
// with no coordination, so a cut applied to them (SetCut) yields a set of dispatchers they all agree on.
//
// Like Replicas, it counts this replica even when its own row is missing (unless its Profile says it is
// await-only). On the reading that ended a blind spell the candidate count is held at the larger of its old and
// new value, so there are no fewer candidates to divide by; the rank is published as read, and entering the cut
// still takes two agreeing readings (see InCut).
func (s *Sonar) Rank() (rank, candidates int) {
	st := s.standing.Load()
	return st.rank, max(1, st.candidates)
}

// Standing is one reading of this replica's place on the shard: its Rank among Candidates, InCut and Draining
// as those methods report them, taken together. An owner deriving several quantities from them reads Standing once, so a reading published
// between two getter calls cannot give those quantities different answers.
type Standing struct {
	Rank, Candidates, Draining int
	InCut                      bool
}

// Standing returns Rank, InCut and Draining from the same reading.
func (s *Sonar) Standing() Standing {
	st := s.standing.Load()
	return Standing{Rank: st.rank, Candidates: max(1, st.candidates), Draining: st.draining, InCut: st.inCut}
}

// InCut reports whether the owner's cut (SetCut) puts this replica among the shard's dispatchers on the
// latest reading. It is false for a replica that is not working, and true only if the previous reading also
// put the replica in the cut: leaving is believed at once, entering waits a reading - so a handoff between two
// replicas goes leave-then-enter, and no replica enters on the reading that ends a blind spell, which every
// peer may have seen as a fleet of one. Entering also waits a beat for each peer ahead of this replica whose
// row reads stale, counted in successful readings (a failed read earns nothing). It is false while this replica's
// own row is not fresh. The first reading after New is the one exception to the wait: it keeps the cut New seeds.
func (s *Sonar) InCut() bool {
	return s.standing.Load().inCut
}

// SetCut sets the rule for which ranks dispatch this shard. Call it before Join; it is applied to every
// reading from the next one on. Without one, only rank 0 dispatches.
func (s *Sonar) SetCut(cut CutFunc) {
	s.cut.Store(&cut)
}

// inCut applies the owner's cut, or the rank-0 default when none was set.
func (s *Sonar) inCut(rank, candidates int) bool {
	if f := s.cut.Load(); f != nil && *f != nil {
		return (*f)(rank, candidates)
	}
	return rank == 0
}

// Draining is how many OTHER replicas state they are draining a dispatcher-sized share of this shard's
// budget from outside the dispatcher cut - see SetDraining. An owner dividing the budget among dispatchers
// adds it to the dispatcher count. Held across the reading that ended a blind spell like Replicas, so a
// fall is believed a reading late and a rise at once.
func (s *Sonar) Draining() int {
	return s.standing.Load().draining
}

// SetDraining states whether this replica holds a dispatcher-sized share of the shard's connection budget
// while outside the dispatcher cut, for peers to count in Draining. Published by the next pass rather than
// the next beat.
//
// Raise it after resizing into the draining share and lower it after resizing out of it, so peers never
// divide by fewer shares than are held.
func (s *Sonar) SetDraining(draining bool) {
	s.draining.Store(draining)
}

// SetProfile states the facts this replica writes into its registry row. Call it before Join: the row is
// written at registration and at a repair, never by the beat, so a later change reaches the registry only
// if the row is ever re-created.
//
// It replaces the whole profile, and a zero Profile states a replica that is NOT working. A Sonar that is
// never given one registers as working - the default New seeds - so set Working explicitly whenever this is
// called.
func (s *Sonar) SetProfile(p Profile) {
	s.profile.Store(&p)
}

// Partition is the (replicas, ordinal) pair that splits candidate selection across the replicas serving
// this shard, or ok=false when selection must not be partitioned at all.
//
// It reports the DISPATCHER count, not Replicas: the pool divisor counts every replica holding connections,
// while this divides work, and handing a residue class to a replica that claims none would leave those steps
// selected by nobody.
//
// ok=false whenever the answer cannot be justified - a solo dispatcher, this replica absent from the roster,
// an ordinal outside the divisor, or a Sonar gone blind. Every one of those fails OPEN: not partitioning
// means replicas select overlapping candidates, which costs a lost claim round trip, while partitioning on a
// stale pair means a class of steps nobody selects.
//
// Blindness is evaluated HERE rather than published by the loop, so a shard that stops answering stops being
// partitioned within a round trip rather than within a cadence.
func (s *Sonar) Partition() (replicas, ordinal int, ok bool) {
	p := s.part.Load()
	if s.blind(s.now()) || !p.divides() {
		return p.dispatchers, 0, false
	}
	return p.dispatchers, p.ordinal, true
}

// divides reports whether the pair splits work: two dispatchers or more, and this replica's ordinal among them.
// Partition and the pair published on the shard both apply it, so the two cannot disagree on a reading.
func (p *partition) divides() bool {
	return p.dispatchers >= 2 && p.ordinal >= 0 && p.ordinal < p.dispatchers
}

// BlindFor is how long it has been since the registry was last read successfully. Zero on a healthy Sonar.
func (s *Sonar) BlindFor() time.Duration {
	return max(0, s.now().Sub(*s.lastGood.Load()))
}

// Blind reports whether the registry has gone unread for longer than the blindness grace, the test Partition
// applies. It is evaluated at the call, so it turns true while a read is still hanging.
func (s *Sonar) Blind() bool {
	return s.blind(s.now())
}

// healthRun is one successful reading's account of the registry's health: when it was read, and since when the
// readings have been healthy without a break (healthySince).
type healthRun struct {
	readAt, since time.Time
}

// HealthyFor is how long the registry has been continuously readable with this replica's own row fresh: the run the
// prune waits PruneHealthyFor of before it takes a stale row for a replica that is gone. It is zero while blind and
// before the first such reading, and it starts over after a gap or a reading with this replica's own row not fresh.
func (s *Sonar) HealthyFor() time.Duration {
	now := s.now()
	h := s.health.Load()
	if h == nil || now.Sub(h.readAt) > 2*s.scan {
		return 0
	}
	return max(0, now.Sub(h.since))
}

// LiveRuns reads the registry now and returns the runs whose rows were refreshed within the straggler age - a run
// missing from them is gone, or has stopped proving it is alive: its replica crashed, or restarted under its id as a
// new run. Read it only once HealthyFor has run long enough to trust a stale row, and check HealthyFor again after
// it: the run may have broken during the read. ok is false, and live nil, when this replica's own row is not fresh in
// the same read, or does not yet name this run - its own beats are not landing, so every other row's age says
// nothing about its replica. It takes no turn; the caller holds the one it runs under.
func (s *Sonar) LiveRuns(ctx context.Context) (live map[int64]bool, ok bool, err error) {
	rows, err := s.read(ctx)
	if err != nil {
		return nil, false, errors.Trace(err)
	}
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	live = map[int64]bool{}
	for _, p := range rows {
		if p.engineID == s.engineID {
			ok = p.runID == s.runID && p.seenAgeMs <= ms(s.fresh)
		}
		if p.seenAgeMs <= ms(s.straggler) {
			live[p.runID] = true
		}
	}
	if !ok {
		return nil, false, nil
	}
	return live, true, nil
}

// Join announces this replica and returns with every getter seeded. It BLOCKS for two scan intervals, and
// that wait is the point rather than an implementation detail: it is what keeps a join from exceeding the
// shard's connection budget even momentarily.
//
// A joining replica sizes its own pool for the fleet it is joining, but its peers go on holding pools sized
// for the fleet WITHOUT it until they read the registry again, so consuming immediately puts the shard's
// server over budget by roughly one replica's share until they catch up. Announcing first inverts that:
// peers shrink, then the newcomer grows. What it buys is peers having STOPPED ACQUIRING beyond their new cap
// - lowering a pool's limit closes nothing, so any surplus drains as connections are returned.
//
// TWO intervals, not one: a peer's read may have begun just before this replica's row was committed, so
// that read proves nothing and only the one after it must see the row. It also gives a simultaneously
// starting fleet's rows time to land, so the reading that follows is of a settled roster rather than a
// partial one - and a partial one would UNDER-count, which over-sizes pools.
//
// The whole sequence runs even if part of it fails, so a transient error still leaves the getters as well
// seeded as they can be; the first error is returned for the owner to log.
func (s *Sonar) Join(ctx context.Context) error {
	err := s.register(ctx)
	if err != nil {
		s.diags.Logger().ErrorContext(ctx, "Registering peer", "shard", s.shard, "error", err)
	}
	s.sleep(ctx, 2*s.scan)
	s.pass(ctx)
	if err == nil {
		err = s.lastErr
	}
	return errors.Trace(err)
}

// Run beats, reads and publishes until ctx ends. It blocks; the owner puts it in a goroutine.
//
// A cancelled context is the only stop signal it needs, and no second one is wanted: the read is a pure read
// and the beat is one idempotent UPDATE, so abandoning either mid-flight commits nothing and strands
// nothing.
func (s *Sonar) Run(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		if !s.sleep(ctx, s.untilNextPass()) {
			return
		}
		s.pass(ctx)
	}
}

// untilNextPass is what remains of the scan interval since the last pass STARTED.
//
// Measuring start to start is what makes the period actually be the scan interval, and everything derived
// from that interval depends on it. Sleeping the interval AFTER each pass instead makes the real period
// `scan + pass`, which leaves the blindness grace - two intervals - with only one pass of margin. A pass is
// one or two round trips on the pool the owner's dispatcher is competing for, so under contention it can
// approach the interval, and at that point EVERY reading looks like it ended a gap: the replica count can
// never fall, the prune's healthy run never accumulates, and partitioning switches off. All three fail in
// the safe direction, but all three fail silently and at once. So a slow pass pays for itself instead of
// stacking on top of the interval.
//
// The floor keeps a pass slower than the whole interval from turning the loop into back-to-back readings
// against a database that is evidently already struggling.
//
// Zero before the first pass, so a Sonar that was never joined reads immediately - and, since Join ends
// with a pass, so that Run does not repeat it microseconds later.
func (s *Sonar) untilNextPass() time.Duration {
	if s.lastPass.IsZero() {
		return 0
	}
	return max(s.scan-s.now().Sub(s.lastPass), s.scan/4)
}

// Withdraw marks this replica's row as running no steps, so every peer re-ranks without it on its next
// reading while still counting it. The owner calls it when it stops taking on work but is not yet gone -
// a shutdown draining tasks already in flight - so that another replica takes over its dispatcher slots
// for the length of the drain rather than after it. It also sticks: a later registration repair writes
// the same flag.
//
// draining raises the SetDraining statement in the same write; a statement already raised stays raised.
func (s *Sonar) Withdraw(ctx context.Context, draining bool) error {
	s.rowMu.Lock()
	defer s.rowMu.Unlock()
	p := *s.profile.Load()
	p.Working = false
	s.profile.Store(&p)
	draining = draining || s.draining.Load()
	s.draining.Store(draining)
	flag := 0
	if draining {
		flag = 1
	}
	dbCtx, cancel := s.sh.DeadlineShort(ctx)
	_, err := s.db.ExecContext(dbCtx, "UPDATE dwarf_peers SET working=0, draining=? WHERE engine_id=?", flag, s.engineID)
	err = database.Deadlined(dbCtx, err)
	cancel()
	return errors.Trace(err)
}

// StoredOrderingSeq reads the ordering sequence this replica's row already holds on this shard, if it has one: a
// replica restarting under a pinned engine id finds the value it ran with, where its row outlived it. An owner
// with several shards reads every shard's before setting any profile and gives them all one value, since a row
// may have been pruned on some shards and not others. Registration writes the profile's value either way, so
// the read decides only which place the replica returns to, never whether its shards agree.
func (s *Sonar) StoredOrderingSeq(ctx context.Context) (seq int64, found bool, err error) {
	dbCtx, cancel := s.sh.DeadlineShort(ctx)
	err = s.db.QueryRowContext(dbCtx, "SELECT ordering_seq FROM dwarf_peers WHERE engine_id=?", s.engineID).Scan(&seq)
	err = database.Deadlined(dbCtx, err)
	cancel()
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, errors.Trace(err)
	}
	return seq, true, nil
}

// Leave deletes this replica's row, so peers recount without waiting out the freshness window.
//
// Call it with a LIVE context after Run has returned. Run cannot do it on the way out - its context is
// already cancelled by then - and Run having returned is what makes the delete stick, since no beat can
// follow it and a beat never creates a row.
func (s *Sonar) Leave(ctx context.Context) error {
	dbCtx, cancel := s.sh.DeadlineShort(ctx)
	_, err := s.db.ExecContext(dbCtx, "DELETE FROM dwarf_peers WHERE engine_id=?", s.engineID)
	err = database.Deadlined(dbCtx, err)
	cancel()
	return errors.Trace(err)
}

// register creates this replica's row: an UPDATE by id, falling back to an INSERT when no row matched. Two
// statements rather than a per-dialect upsert, so it stays dialect-agnostic.
//
// It deliberately does NOT stamp the dispatch timestamp. That column is evidence that this replica served
// the shard, and registering is pure intent, so a replica starts out counted toward the pool divisor and
// toward nobody's partition, and earns the rest on its first turn.
//
// The RowsAffected test is safe on MySQL, which counts CHANGED rather than matched rows, because both
// callers are clear of the one case that would trip it - an existing row whose seen_at already holds this
// millisecond. Join runs before anything has beaten, and the repair path has just OBSERVED the row absent.
// This replica is the only writer of its own row, and rowMu orders this against its other writes (the beat
// and Withdraw), so that observation cannot be raced.
func (s *Sonar) register(ctx context.Context) (err error) {
	// diagnostics.FaultPeerBeatErr covers this as well as the beat, and the reason is the repair below: a Sonar that observes
	// itself absent re-registers, so gating only the beat would let a replica which cannot prove its liveness
	// resurrect its own row - with a FRESH seen_at - the moment a peer pruned it. The fault's premise is that
	// no write of this replica's proves anything, and there are two such writes.
	if s.faulted(diagnostics.FaultPeerBeatErr) {
		return nil
	}
	s.rowMu.Lock()
	defer s.rowMu.Unlock()
	// One deadline for the UPDATE and its fallback, a fixed amount of work on one row.
	dbCtx, cancel := s.sh.DeadlineShort(ctx)
	defer func() {
		err = database.Deadlined(dbCtx, err)
		cancel()
	}()
	prof := s.profile.Load()
	working := 0
	if prof.Working {
		working = 1
	}
	draining := 0
	if s.draining.Load() {
		draining = 1
	}
	// The UPDATE writes the profile's ordering_seq too: a row that outlived this replica's last run holds that
	// run's value, which a shard that lost the row and gets an INSERT does not, and two values for one replica
	// rank it differently on different shards. Keeping a restarted replica's place is the owner's choice of
	// value (StoredOrderingSeq), not the row's. A zero profile value leaves the row's as it is.
	update, args := "UPDATE dwarf_peers SET seen_at=NOW_UTC(), run_id=?, working=?, draining=?, rtt_us=? WHERE engine_id=?",
		[]any{s.runID, working, draining, prof.RTT.Microseconds(), s.engineID}
	if prof.OrderingSeq != 0 {
		update, args = "UPDATE dwarf_peers SET seen_at=NOW_UTC(), run_id=?, working=?, draining=?, rtt_us=?, ordering_seq=? WHERE engine_id=?",
			[]any{s.runID, working, draining, prof.RTT.Microseconds(), prof.OrderingSeq, s.engineID}
	}
	res, err := s.db.ExecContext(dbCtx, update, args...)
	if err != nil {
		return errors.Trace(err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return errors.Trace(err)
	}
	if n > 0 {
		return nil
	}
	// Zero rows does not mean no row on MySQL and MariaDB, which count the rows an UPDATE CHANGED: one that already
	// holds these values, its seen_at stamped in this same millisecond, reports zero. Confirm the row is absent
	// before inserting, or the INSERT collides with it. Measured: two registrations back to back collided in 70 of
	// 200 runs on MariaDB.
	var present int
	if err := s.db.QueryRowContext(dbCtx, "SELECT COUNT(*) FROM dwarf_peers WHERE engine_id=?", s.engineID).Scan(&present); err != nil {
		return errors.Trace(err)
	}
	if present > 0 {
		return nil
	}
	seq := prof.OrderingSeq
	if seq == 0 {
		seq = time.Now().UnixMilli()
	}
	_, err = s.db.ExecContext(dbCtx,
		"INSERT INTO dwarf_peers (engine_id, run_id, seen_at, ordering_seq, working, draining, rtt_us) VALUES (?, ?, NOW_UTC(), ?, ?, ?, ?)",
		s.engineID, s.runID, seq, working, draining, prof.RTT.Microseconds())
	return errors.Trace(err)
}

// pass is one cycle: beat if a beat is due or the dispatch evidence has changed, then read and publish.
//
// A beat that fails is due again on the next pass. After an outage past the fresh window, the first pass that
// reaches the database then refreshes this replica's row before reading it, so the replica does not read its
// own row stale and step down until the next scheduled beat.
//
// The beat rides the READ's cadence when the evidence bit flips, which is what keeps a starting replica out
// of its own fleet's dispatcher count for at most a scan interval rather than a whole beat interval - its
// first turn lands milliseconds after Run starts, long before the next beat would. The same early publish
// applies when a replica STOPS serving, which is the direction that strands work.
func (s *Sonar) pass(ctx context.Context) {
	if sm := s.diags.Seams(); sm.Enabled() { // Enabled gates the assembled name in production
		sm.Checkpoint(ctx, diagnostics.Join(diagnostics.CheckpointPeerPass, strconv.Itoa(s.shard)))
	}
	// One priority turn, held for the whole pass: the beat and the read that follows it are one unit of work, and
	// the read hands back rows that keep a connection until they are scanned. A pass must not queue behind
	// ordinary work: a Sonar that cannot beat reads as blind, and a blind Sonar makes its replica stop
	// partitioning and hold its last fleet count, so a pass throttled by load would let load reshape the fleet.
	// It cannot flood the band either, since it runs on a fixed cadence.
	ctx, turn := s.sh.WaitPriorityTurn(ctx)
	defer turn.Return()
	now := s.now()
	s.lastPass = now
	turns, dispatched := s.dispatchEvidence()
	// rowMu spans the read of the draining statement and the write that carries it: Withdraw writes the
	// same column, and a beat that loaded the statement before Withdraw and wrote after it would put back
	// the value Withdraw replaced.
	s.rowMu.Lock()
	draining := s.draining.Load()
	beat := !now.Before(s.nextBeat) || dispatched != s.beatDispatched || draining != s.beatDraining
	landed := false
	if beat {
		landed = s.publishBeat(ctx, dispatched, draining)
	}
	s.rowMu.Unlock()
	if landed {
		// Only a beat that landed may advance the published turn count: a pass that looked at the evidence
		// without publishing it, or whose beat failed, must leave it for the next beat to carry.
		s.lastTurns = turns
		s.beatDispatched = dispatched
		s.beatDraining = draining
		s.nextBeat = now.Add(s.beat)
	}
	rows, err := s.read(ctx)
	s.observe(ctx, rows, err)
}

// dispatchEvidence reads the injected evidence and reduces it to "this replica is serving the shard".
// Non-consuming: the turn count is returned for a beat to publish, never cleared here.
//
// The idle term stays explicit even though an idling dispatcher stops advancing its turn count on its own.
// Without it, a turn that completed just before the dispatcher went idle would make the next beat claim
// service for a whole window - and over-counting dispatchers is the direction that strands work.
func (s *Sonar) dispatchEvidence() (turns uint64, dispatched bool) {
	fn := s.evidence.Load()
	if fn == nil {
		return 0, false
	}
	turns, busy, idle := (*fn)()
	return turns, !idle && (turns != s.lastTurns || busy)
}

// publishBeat refreshes this replica's row. Timestamps come from the database clock (NOW_UTC()), never a
// bound Go time, so every freshness comparison on this shard runs on one clock.
//
// It is an UPDATE and NOTHING ELSE - it never creates the row. That is what lets Leave be final: a straggler
// beat matches nothing instead of resurrecting a replica that has gone.
//
// It reports whether the write landed. A failed write is not retried here: the pass that follows tries again,
// so a write that keeps failing is attempted once per read, never in a loop. An immediate retry would turn a
// database blip into a write storm.
func (s *Sonar) publishBeat(ctx context.Context, dispatched, draining bool) bool {
	// diagnostics.FaultPeerBeatErr drops the write, so this replica stops refreshing its own row while everything else about
	// it goes on working. That is what a replica which can no longer prove its liveness looks like from a
	// PEER's side, and a test can occupy that side no other way short of killing a process.
	if s.faulted(diagnostics.FaultPeerBeatErr) {
		return false
	}
	// The dispatch assignment is composed into the statement rather than bound through a CASE: a conditional
	// assignment is two plain statement shapes here, where CASE WHEN ? would lean on how each driver binds a
	// boolean into an expression.
	//
	// The beat writes the run too. A restart under a pinned id whose registration failed is left with the row its
	// last run wrote, which the beat keeps fresh: naming the old run, it would read this run's claims as a gone
	// owner's to every peer. So the first beat that lands names this run, and a replica none of whose beats land goes
	// stale and reads as gone whatever its row names - before a peer takes back any claim, which waits for the
	// straggler age.
	set := "seen_at=NOW_UTC(), run_id=?"
	if dispatched {
		set += ", dispatched_at=NOW_UTC()"
	}
	if draining {
		set += ", draining=1"
	} else {
		set += ", draining=0"
	}
	dbCtx, cancel := s.sh.DeadlineShort(ctx)
	_, err := s.db.ExecContext(dbCtx,
		"UPDATE dwarf_peers SET "+set+" WHERE engine_id=?", s.runID, s.engineID)
	err = database.Deadlined(dbCtx, err)
	cancel()
	// Logged on the edges, as blindness is: a failed beat is retried on every pass, so a line per failure would
	// be four a second per shard, from every replica, in exactly the incident it reports.
	if err != nil {
		if ctx.Err() == nil && !s.beatFailing {
			s.beatFailing = true
			s.diags.Logger().ErrorContext(ctx, "Peer heartbeat", "shard", s.shard, "error", err)
		}
		return false
	}
	if s.beatFailing {
		s.beatFailing = false
		s.diags.Logger().InfoContext(ctx, "Peer heartbeat writing again", "shard", s.shard)
	}
	return true
}

// read returns every row in the shard's registry, engine_id-ascending, with both ages computed by the
// database.
//
// It is deliberately UNFILTERED. A freshness predicate in SQL would save nothing - the table holds one row
// per live replica plus a few stale ones, has no secondary index by design, and is scanned whole either way -
// while costing three things worth having: every window becomes a value this package can change without
// touching SQL, the hygiene delete gets its candidate list from the same reading everything else is derived
// from instead of a second query, and a row that is ABSENT becomes distinguishable from one that is merely
// stale.
//
// ORDER BY in SQL rather than in Go so the ordering is the database's, identical for every replica reading
// the same rows - which is what lets each derive a distinct ordinal with no coordination.
//
// The ages are float64 because DATE_DIFF_MILLIS is fractional on SQLite, where scanning it into an int64
// fails outright.
func (s *Sonar) read(ctx context.Context) ([]peer, error) {
	// diagnostics.FaultPeerReadErr fails the reading without touching the database, which is the only way to reach what
	// being blind implies - the counts held, a fall withheld across the gap, the partition switched off,
	// the prune's patience restarted. All four are policy this package owns and none is reachable from
	// outside without a reading that fails.
	if s.faulted(diagnostics.FaultPeerReadErr) {
		return nil, errors.New("injected fault: " + diagnostics.FaultPeerReadErr)
	}
	// The read's one deadline, for every caller: the pass, and the owner's LiveRuns. A registry of a few rows is a
	// fixed amount of work.
	dbCtx, cancel := s.sh.DeadlineShort(ctx)
	defer cancel() // after the rows close, which a defer below does first
	rows, err := s.db.QueryContext(dbCtx,
		"SELECT engine_id, run_id, DATE_DIFF_MILLIS(NOW_UTC(), seen_at) AS seen_age_ms,"+
			" DATE_DIFF_MILLIS(NOW_UTC(), dispatched_at) AS dispatch_age_ms,"+
			" ordering_seq, working, draining"+
			" FROM dwarf_peers ORDER BY engine_id")
	if err != nil {
		return nil, errors.Trace(database.Deadlined(dbCtx, err))
	}
	defer rows.Close()
	var out []peer
	for rows.Next() {
		var p peer
		var working, draining int
		if err := rows.Scan(&p.engineID, &p.runID, &p.seenAgeMs, &p.dispatchAgeMs, &p.orderingSeq, &working, &draining); err != nil {
			return nil, errors.Trace(database.Deadlined(dbCtx, err))
		}
		p.working = working != 0
		p.draining = draining != 0
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.Trace(database.Deadlined(dbCtx, err))
	}
	return out, nil
}

// observe turns one reading into published state, or holds everything if the reading failed.
//
// A FAILED READ PUBLISHES NOTHING, and that is the one rule the rest depends on: a read that did not happen
// is not an observation that anybody left. Holding the last good values keeps a database blip from
// collapsing the pool divisor - which would grow every pool, against a database that is evidently already
// unwell.
func (s *Sonar) observe(ctx context.Context, rows []peer, err error) {
	s.lastErr = err
	now := s.now()
	if err != nil {
		if !s.blindLogged && s.blind(now) {
			s.blindLogged = true
			s.diags.Logger().ErrorContext(ctx, "Peer registry unreadable; holding last known fleet",
				"shard", s.shard, "blindFor", s.BlindFor().String(), "error", err)
		}
		return
	}
	// Whether this reading ENDS a gap has to be decided before it is recorded as the newest one.
	gapped := s.blind(now)
	if s.blindLogged {
		s.blindLogged = false
		s.diags.Logger().InfoContext(ctx, "Peer registry readable again", "shard", s.shard)
	}
	readAt := now
	s.lastGood.Store(&readAt)

	working := s.profile.Load().Working
	v := classify(rows, s.engineID, working, s.windows())
	// An own row that is not fresh interrupts the healthy run like a gap: with beats failing fleet-wide while
	// reads succeed, every peer ages past the straggler age with no gap at all, and a patience that ran on
	// through that would have every replica delete every other's row.
	if gapped || !v.selfFresh || s.healthySince.IsZero() {
		s.healthySince = now
	}
	s.health.Store(&healthRun{readAt: readAt, since: s.healthySince})
	// The dispatch pair is published as observed, with no hysteresis: under-counting only makes replicas
	// select overlapping candidates, so there is nothing here worth debouncing, and delaying a REMOVAL would
	// keep a residue class assigned to a replica that has stopped serving it.
	p := &partition{dispatchers: v.dispatchers, ordinal: v.ordinal}
	s.part.Store(p)
	// And on the shard, for the shard's other actors, until the blindness grace runs out: a Sonar that stops
	// reading publishes nothing more, so the shard reports none past it, as Partition does. Set from the wall
	// clock, which every reader of the shard compares it with, not from the injected one.
	s.sh.SetResidency(p.dispatchers, p.ordinal, p.divides(), time.Now().Add(2*s.scan))

	// A FALL is not believed on the strength of the reading that ended a blind spell, while a RISE always is.
	// The asymmetry is the whole point: a rise shrinks pools, which is safe, whereas a fall grows every pool
	// derived from the count. A gap that aged no row out is over by the next reading. One that did - a stall
	// past the fresh window - shows a partial roster for a few readings more while peers' beats land, spread
	// over a beat; there, entry is staggered (below), so the replicas sizing for the fallen count are those
	// already in a cut and the few at the top of the order. Held against the previous raw
	// reading, like the cut below and for the same reason; and published before the standing, so a reader
	// that sees the pool divisor fall never sees a replica count from an older reading.
	replicas := v.replicas
	if gapped {
		replicas = max(s.lastRaw.replicas, v.replicas)
	}
	s.replicas.Store(int32(max(1, replicas)))
	// The cut obeys the same asymmetry, for the same storm. After a correlated stall every peer's row reads
	// stale at once, so every replica would find itself among a handful of candidates, land inside some
	// shard's cut, claim a dispatcher slot, and grow its pool to a dispatcher's share - a fleet of dispatchers
	// against a database that is already sick. Leaving the cut shrinks the pool and is always believed;
	// entering it waits for the next reading. The rank itself is published as read: a place in the order is
	// not "closer to dispatching" the lower it is, so holding the larger one would protect nothing.
	//
	// HELD AGAINST THE PREVIOUS RAW READING, NOT THE PUBLISHED VALUE. Holding against what was published
	// ratchets: every gapped reading would require the previous, itself held, value to agree, so a replica
	// could only leave the cut for as long as the readings stay gapped - and a slow enough pass makes every
	// reading gapped. A reader on a sick database would then never be promoted, and a shard whose dispatchers
	// left would run nothing. Against the raw reading, two consecutive readings that agree are believed
	// whether or not either was gapped. Pinned by TestPeers_CutEntryThroughSustainedGaps.
	// A REPLICA WHOSE OWN ROW IS NOT FRESH DOES NOT DISPATCH, entering or staying. Its beats are not landing, so its
	// peers have already dropped it from their order and promoted around it: a slot it held or took would be one
	// nobody counts. While beats fail fleet-wide, every replica reads its own row stale, so nobody dispatches -
	// which is what a full disk or a read-only failover allows anyway, rather than a shard keeping whichever
	// dispatcher its rows' aging happened to leave in the window, sizing for a fleet of one. A replica alone on a
	// shard stops too: it cannot tell itself from a fleet whose beats all fail. It is part of the raw verdict, so
	// coming back takes the two agreeing readings any entry does.
	raw := standing{rank: v.rank, candidates: v.candidates, draining: v.draining, replicas: v.replicas, inCut: working && v.selfFresh && s.inCut(v.rank, v.candidates)}
	if stale := !v.selfFresh; stale != s.staleLogged {
		s.staleLogged = stale
		if stale {
			s.diags.Logger().WarnContext(ctx, "Own peer row stale; not dispatching until its beats land", "shard", s.shard)
		} else {
			s.diags.Logger().InfoContext(ctx, "Own peer row fresh again", "shard", s.shard)
		}
	}
	next := raw
	// ENTERING THE CUT ALWAYS TAKES TWO AGREEING READINGS, not only after a gap. A change in the fleet moves
	// the cut for replicas other than the one that joined or left - a window over a shared order shifts every
	// later place by one - so one replica may be entering a shard's cut while another is leaving it, each on
	// its own reading. Leaving is believed at once and entering waits one reading, so the leaver always goes
	// first: the handoff errs toward a dispatcher too few for a cadence rather than one too many. The one
	// exception is a Sonar's FIRST reading, which enters on its own: New seeds lastRaw in the cut so a
	// joining replica does not lose a cadence, and Join's announce-then-wait already orders that handoff.
	// ENTRY IS STAGGERED BY THE STALE ROWS AHEAD, a beat's worth of readings each. A replica sees itself in a cut
	// it does not belong to whenever rows ahead of it in the order read stale - after a stall, until every peer's
	// beat lands again (spread over a beat or more) - and then most of a fleet would claim a dispatcher's share at
	// once. The stale rows are still in the registry (the prune waits a healthy run), so their count is large
	// exactly when the verdict is suspect and zero in the steady state. As peers beat again, rows ahead turn
	// fresh and the replica falls out of the cut before its wait runs out. The wait is counted in READINGS, not
	// time: a failed read earns nothing, so blind time does not count, while a database merely slow to read -
	// every reading gapped - still makes progress a reading at a time and never freezes the cut. Leaving is
	// never delayed.
	next.inCut = raw.inCut && s.lastRaw.inCut
	if !next.inCut || s.standing.Load().inCut {
		s.eligible = 0
	} else {
		s.eligible++
		next.inCut = s.eligible > v.staleAhead*max(1, int(s.beat/s.scan))
	}
	if gapped {
		next.candidates = max(s.lastRaw.candidates, raw.candidates)
		next.draining = max(s.lastRaw.draining, raw.draining)
		next.replicas = replicas
	}
	s.lastRaw = raw
	s.standing.Store(&next)

	if !v.selfSeen {
		// Nothing else can fix this: the beat only UPDATEs, so a row that has gone missing is refreshed by
		// nobody and stays missing. Left alone, peers under-count the fleet and over-size their pools - the
		// direction that collapses a database - while this replica declines to partition and overlaps every
		// peer. Repaired promptly rather than on the hygiene cadence for exactly that reason.
		//
		// An EMPTY registry lands here too, and must: it is always wrong, since this process is in it by
		// definition, so reading it as "no peers" and stopping there would leave a whole fleet unregistered.
		s.diags.Logger().WarnContext(ctx, "Peer registry row missing; re-registering", "shard", s.shard)
		if err := s.register(ctx); err != nil && ctx.Err() == nil {
			s.diags.Logger().ErrorContext(ctx, "Re-registering peer", "shard", s.shard, "error", err)
		}
	} else if seq := s.profile.Load().OrderingSeq; seq != 0 && v.selfSeq != seq {
		// The row is there but holds another run's place in the order: a registration that failed on a row the
		// last run left behind. The beat never writes the profile, so nothing else would correct it, and this
		// shard would rank the replica differently from the shards where registration landed.
		s.diags.Logger().WarnContext(ctx, "Peer registry row holds another ordering; re-registering", "shard", s.shard,
			"held", v.selfSeq, "want", seq)
		if err := s.register(ctx); err != nil && ctx.Err() == nil {
			s.diags.Logger().ErrorContext(ctx, "Re-registering peer", "shard", s.shard, "error", err)
		}
	} else if working := s.profile.Load().Working; v.selfRowWorking != working {
		// The row says otherwise of whether this replica works: a registration that failed on a row the last run
		// left behind - an await-only run, under a pinned id. The beat never writes the profile, so nothing else
		// would correct it, and a row that says it does not work keeps the replica out of every cut: the shard's
		// only replica with workers would leave it with no dispatcher. Withdraw clears the profile's Working with
		// the row, so a drain is no difference here, and a reading taken before a Withdraw only writes what the
		// Withdraw wrote.
		s.diags.Logger().WarnContext(ctx, "Peer registry row holds another working flag; re-registering", "shard", s.shard,
			"held", v.selfRowWorking, "want", working)
		if err := s.register(ctx); err != nil && ctx.Err() == nil {
			s.diags.Logger().ErrorContext(ctx, "Re-registering peer", "shard", s.shard, "error", err)
		}
	}
	s.prune(ctx, v.dead)
}

// prune deletes rows that have been stale long enough to be abandoned, by PRIMARY KEY, from the list the same
// reading produced.
//
// It waits for the registry to have been continuously readable for pruneHealthyFor, and that patience is the
// most conservative of the three thresholds on purpose. Every other decision here is reversible - a wrongly
// dropped peer comes back on the next reading - while a deleted row is refreshed by nobody afterward. The
// case it guards is a stall longer than the straggler age: it clears, every row in the table is stale at
// once including the pruner's own, and a now-anchored delete would empty the registry for the whole fleet.
// Waiting costs nothing at all, because the freshness windows already exclude these rows from every count;
// hygiene deferred is hygiene.
//
// Deleting by an explicit id list, rather than by a range predicate on the timestamp, is what keeps the
// decision in the hands of the reading it came from: the server never re-evaluates a clock this process did
// not observe, there are no gap locks to contend over, and a fleet-wide wipe is not expressible.
func (s *Sonar) prune(ctx context.Context, dead []int64) {
	if len(dead) == 0 || s.healthySince.IsZero() {
		return
	}
	if s.now().Sub(s.healthySince) < s.pruneAfter {
		return
	}
	if len(dead) > maxPruneBatch {
		dead = dead[:maxPruneBatch]
	}
	args := make([]any, len(dead))
	for i, id := range dead {
		args[i] = id
	}
	dbCtx, cancel := s.sh.DeadlineShort(ctx)
	_, err := s.db.ExecContext(dbCtx,
		"DELETE FROM dwarf_peers WHERE engine_id IN ("+strings.Repeat("?,", len(dead)-1)+"?)", args...)
	err = database.Deadlined(dbCtx, err)
	cancel()
	if err != nil && ctx.Err() == nil {
		s.diags.Logger().ErrorContext(ctx, "Pruning peer registry", "shard", s.shard, "error", err)
	}
}

// windows snapshots the three thresholds in the milliseconds the database's ages are measured in.
func (s *Sonar) windows() windows {
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	return windows{fresh: ms(s.fresh), dispatch: ms(s.dispatch), straggler: ms(s.straggler)}
}

// blind reports whether the last successful read is old enough that this Sonar's published view can no
// longer be justified.
//
// The grace is two scan intervals, derived rather than configured: one interval is a single missed reading,
// which a healthy Sonar meets on any transient error, while two means the readings have actually stopped. It
// is the same threshold that interrupts the prune's healthy run and that withholds a fall in the replica
// count, so a gap either counts against all three or against none.
func (s *Sonar) blind(now time.Time) bool {
	return now.Sub(*s.lastGood.Load()) > 2*s.scan
}

// sleep waits d or until ctx is done, reporting false if the context ended.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
