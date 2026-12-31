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

package database

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/microbus-io/sequel"

	"github.com/microbus-io/dwarf/internal/turnstile"
)

// Shard is one open shard: its index, its database, the turns that order access to its connections, the share of the
// shard's rows that this replica takes, and what was measured of its server when it opened. A [ShardSet] makes one per
// shard at Open, and it is valid until the set closes. It is safe for concurrent use.
//
// Take a turn before every database call, and hold it until the call is done with its connection: for a query, until
// its rows are closed, and for a transaction, until it commits or rolls back.
//
//	ctx, pass := sh.WaitTurn(ctx) // or WaitPriorityTurn
//	defer pass.Return()
//	dbCtx, cancel := sh.DeadlineShort(ctx)
//	defer cancel()
//	err := sh.DB().QueryRowContext(dbCtx, ...).Scan(...)
//	err = database.Deadlined(dbCtx, err)
//
// Never wait for a turn while you hold one on the same shard: once every turn is held by a caller that waits for a
// second one, nobody proceeds.
type Shard struct {
	index     int
	db        *sequel.DB
	turns     *turnstile.Set
	residency atomic.Pointer[residency]
	// rtt and serverMax are measured when the shard opens, and fixed for its life.
	rtt       time.Duration
	serverMax int
	// openedOnServer and openedLocal are when the shard opened, read on its server's clock and on this process's.
	openedOnServer, openedLocal time.Time
	// timeouts holds each kind's SetTimeout, zero for its default; deadlines counts the calls that ran past one.
	timeouts  [numKinds]atomic.Int64
	deadlines [numKinds]atomic.Int64
}

// residency is the residue class Residency reports, published as one value so a reader never sees an ordinal
// against the wrong count.
type residency struct {
	count   int
	ordinal int
	ok      bool
	until   time.Time
}

// NewShard returns a shard over db that belongs to no [ShardSet], for a test. Its turns let every caller through
// unordered until SetTurnLimit bounds them, Residency reports none until SetResidency sets one, and RTT, MaxConnections
// and Opened return zeros, since nothing is measured. The caller closes db.
func NewShard(index int, db *sequel.DB) *Shard {
	return &Shard{index: index, db: db, turns: turnstile.NewSet()}
}

// Index is the shard's index.
func (s *Shard) Index() int {
	return s.index
}

// DB is the shard's database. Take a turn before each call on it, with [Shard.WaitTurn]. The [ShardSet] closes it, and
// sizes its pool with [ShardSet.SetShardPool].
func (s *Shard) DB() *sequel.DB {
	return s.db
}

// RTT is the round-trip time to the shard's server, the shortest of a few trivial queries when the shard opened. It is
// 0 if the measurement failed.
func (s *Shard) RTT() time.Duration {
	return s.rtt
}

// MaxConnections is the connection limit of the shard's server, read when the shard opened. It is 0 on SQLite, which
// has none, and if the read failed. SQL Server reports 32,767 unless it is configured lower.
func (s *Shard) MaxConnections() int {
	return s.serverMax
}

// Opened returns the time at which the shard opened, by two clocks: onServer is its server's, in UTC and to the
// millisecond, or the zero time if the read failed. local is this process's, taken halfway through that read, so the
// two can be compared to within half a round trip.
func (s *Shard) Opened() (onServer, local time.Time) {
	return s.openedOnServer, s.openedLocal
}

// The two bands. Lower is served first, and STRICTLY: a band is exhausted before the next is looked at, so the
// priority band holds only callers that cannot flood it. Within a band, order is by how long the job asking has
// been at the database.
const (
	bandPriority = 0
	bandCommon   = 10
)

// WaitTurn waits for a turn on this shard, and returns it with the context to run the database calls on. Return the
// pass when they are done with their connection. The job that has been at the database longest goes first. The returned
// context carries the job's age, so take the job's later turns on it, on other shards too, and it keeps its place
// rather than counting as a new arrival.
//
// WaitTurn always lets the caller proceed, but without a turn if ctx ends during the wait or the turns have closed.
// Check ctx before starting work that should not run once it has ended.
func (s *Shard) WaitTurn(ctx context.Context) (context.Context, Pass) {
	ctx = s.stamp(ctx, bandCommon)
	return ctx, WaitTurn(ctx)
}

// WaitPriorityTurn is [Shard.WaitTurn] for a turn that is served before every common one. Use it only for a caller that
// runs at a fixed or derived pace, such as a heartbeat. A caller that can arrive faster than it is served would keep
// the common turns from ever being served.
func (s *Shard) WaitPriorityTurn(ctx context.Context) (context.Context, Pass) {
	ctx = s.stamp(ctx, bandPriority)
	return ctx, WaitTurn(ctx)
}

// ContextWithPriority returns a context for priority turns on this shard without taking one, for a job that takes
// several. Call it once when the job begins, then take each turn with the package's [WaitTurn], which ranks them all by
// the age of the job. As for [Shard.WaitPriorityTurn], the job must run at a pace of its own.
func (s *Shard) ContextWithPriority(ctx context.Context) context.Context {
	return s.stamp(ctx, bandPriority)
}

// stamp stamps ctx for turns on this shard in band.
func (s *Shard) stamp(ctx context.Context, band int) context.Context {
	if s.turns == nil {
		return ctx
	}
	return s.turns.ContextWithPriority(ctx, s.index, band)
}

// TurnLimit is how many turns the shard admits at once: the open connections last passed to [ShardSet.SetShardPool]
// times Config.TurnsPerConn, or what SetTurnLimit set since. It is 0 before either, while the turns let every caller
// through.
func (s *Shard) TurnLimit() int {
	if s.turns == nil {
		return 0
	}
	if t := s.turns.Turnstile(s.index); t != nil {
		return t.Size()
	}
	return 0
}

// Turns returns how many turns are free and how many callers wait for one. The number of free turns is negative while
// more are held than the shard admits, after its limit was lowered.
func (s *Shard) Turns() (available, waiting int) {
	if s.turns == nil {
		return 0, 0
	}
	if t := s.turns.Turnstile(s.index); t != nil {
		return t.Snapshot()
	}
	return 0, 0
}

// SetTurnLimit sets how many turns the shard admits at once until the next [ShardSet.SetShardPool], for a test. At 0 or
// less every caller waits. Turns already held stay held. It does nothing once the turns have closed.
func (s *Shard) SetTurnLimit(limit int) {
	if s.turns != nil {
		s.turns.Resize(s.index, limit)
	}
}

// Residency returns the share of the shard's rows that this replica takes, among the replicas that dispatch the shard.
// If ok, take the rows whose id modulo count is ordinal. Otherwise take every row. count and ordinal are then 0
// whatever the reason, so that two such readings compare equal: no share was set, it was set without ok or has expired,
// the count is under 2, or the ordinal is out of range.
func (s *Shard) Residency() (count, ordinal int, ok bool) {
	r := s.residency.Load()
	if r == nil || !r.ok || r.count < 2 || r.ordinal < 0 || r.ordinal >= r.count || time.Now().After(r.until) {
		return 0, 0, false
	}
	return r.count, r.ordinal, true
}

// SetResidency sets the share of the shard's rows that this replica takes, as [Shard.Residency] returns it, until the
// time until by this process's clock. After that Residency reports no share and the replica takes every row, so set it
// again before then. Overlapping with other replicas is harmless, whereas an outdated share could leave rows that
// nobody takes.
func (s *Shard) SetResidency(count, ordinal int, ok bool, until time.Time) {
	s.residency.Store(&residency{count: count, ordinal: ordinal, ok: ok, until: until})
}

// Pass is one turn on a shard. Return it when the calls that it covers are done with their connection: a pass that is
// never returned is lost to the shard. The zero Pass holds no turn.
type Pass struct {
	pass turnstile.Pass
}

// Return gives the turn back, to the caller next in line. Returning a pass twice, or returning the zero Pass, does
// nothing.
func (p Pass) Return() {
	p.pass.Return()
}

// WaitTurn waits for another turn for the job of ctx, on the shard that ctx last named: a context returned by
// [Shard.WaitTurn], [Shard.WaitPriorityTurn], [Shard.ContextWithPriority] or a [Gate]. The turn has the same priority,
// and ranks by the job's age. Return the pass when the calls that it covers are done with their connection.
//
// It always lets the caller proceed, but without a turn if ctx names no shard, if ctx ends during the wait, or if the
// shard's turns are closed or not sized yet.
func WaitTurn(ctx context.Context) Pass {
	return Pass{pass: turnstile.WaitTurn(ctx)}
}

// Away returns ctx with d taken off the age of its job, for the time that the job just spent on something other than
// the database, such as a call to the host. Its next turns then rank by its time at the database alone. If ctx carries
// no job or d is not positive, Away returns ctx as it is.
func Away(ctx context.Context, d time.Duration) context.Context {
	return turnstile.Away(ctx, d)
}

// HasClaim reports whether ctx carries a job's place in line, from a turn taken before or from
// [Shard.ContextWithPriority].
func HasClaim(ctx context.Context) bool {
	_, ok := turnstile.ClaimFrom(ctx)
	return ok
}

// Gate takes a job's first turn on a shard before the job is picked up, so that a worker waiting for a turn holds no
// work yet. [ShardSet.Gate] returns one, and it is safe for concurrent use. Its turns are common ones, as with
// [Shard.WaitTurn].
type Gate struct {
	gate *turnstile.Gate
}

// Acquire waits for a turn on the shard. It returns the context to take the job's later turns on, and the release to
// call when the calls that the turn covers are done with their connection. ok is false once the turns have closed,
// which tells the caller to stop. If ctx ends during the wait, ok is still true, but the caller proceeds without a
// turn. release is never nil, and calling it twice, or without a turn, does nothing.
func (g *Gate) Acquire(ctx context.Context, shard int) (gated context.Context, release func(), ok bool) {
	return g.gate.Acquire(ctx, shard)
}

// TryAcquire is [Gate.Acquire] without the wait. It takes a turn only if one is free and nobody waits for it, or if the
// shard is not sized yet. Otherwise it returns at once with acquired false, and holds nothing. ok is false once the
// turns have closed.
func (g *Gate) TryAcquire(ctx context.Context, shard int) (gated context.Context, release func(), acquired, ok bool) {
	return g.gate.TryAcquire(ctx, shard)
}
