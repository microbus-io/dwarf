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
	"database/sql"
	"time"

	"github.com/microbus-io/errors"
)

// How long a call of each kind may run, unless SetTimeoutShort, SetTimeoutMedium or SetTimeoutLong changed it for the
// shard.
const (
	ShortTimeout  = 30 * time.Second
	MediumTimeout = 5 * time.Minute
	LongTimeout   = 10 * time.Minute
)

// kind is a call's kind, which sets its timeout.
type kind int

const (
	short kind = iota
	medium
	long

	numKinds
)

// errDeadline is the cause of a context that a deadline ended.
var errDeadline = errors.New("database call ran past its deadline")

// DeadlineShort returns ctx bounded by the short timeout, and the cancel to call as soon as the call is done with the
// database - after its Scan, after its rows close, after its Transact returns. Every statement of a transaction runs
// on the returned context, and the call's error goes through Deadlined.
//
//	dbCtx, cancel := sh.DeadlineShort(ctx)
//	err := sh.DB().QueryRowContext(dbCtx, ...).Scan(...)
//	err = database.Deadlined(dbCtx, err)
//	cancel()
//
// Pick the kind by the call's whole work - a transaction or a traversal, not its first statement:
//   - Short: a fixed amount of database work, reads and writes alike - a claim, a step's own writes, a batch of a fixed
//     size, a walk of a bounded chain.
//   - Medium (DeadlineMedium): work that grows with one flow - a fan-out's width, a list's length - though it names
//     that flow by its key.
//   - Long (DeadlineLong): work that spans flows - a scan of a shard's due steps, or of its closed roots.
//
// Pass a context that cannot be cancelled, or one this caller alone derives from: every call on a cancellable
// context registers with it, so concurrent callers deriving deadlines from one shared cancellable context all take
// its lock. A call that runs past its deadline fails with an error IsDeadline matches, and is counted (Deadlines). A
// ctx whose own deadline comes sooner keeps it. On MySQL, MariaDB and SQL Server the driver can finish a transaction,
// or write to the socket, past the deadline, so there the deadline does not bound everything.
func (s *Shard) DeadlineShort(ctx context.Context) (context.Context, context.CancelFunc) {
	return s.deadline(ctx, short)
}

// DeadlineMedium is DeadlineShort for work that grows with one flow.
func (s *Shard) DeadlineMedium(ctx context.Context) (context.Context, context.CancelFunc) {
	return s.deadline(ctx, medium)
}

// DeadlineLong is DeadlineShort for work that spans flows.
func (s *Shard) DeadlineLong(ctx context.Context) (context.Context, context.CancelFunc) {
	return s.deadline(ctx, long)
}

func (s *Shard) deadline(ctx context.Context, k kind) (context.Context, context.CancelFunc) {
	dbCtx, cancel := context.WithTimeoutCause(ctx, s.timeout(k), errDeadline)
	return dbCtx, func() {
		if context.Cause(dbCtx) == errDeadline {
			s.deadlines[k].Add(1)
		}
		cancel()
	}
}

// timeout is how long a call of the kind may run on this shard.
func (s *Shard) timeout(k kind) time.Duration {
	if d := time.Duration(s.timeouts[k].Load()); d > 0 {
		return d
	}
	switch k {
	case medium:
		return MediumTimeout
	case long:
		return LongTimeout
	}
	return ShortTimeout
}

// Timeouts is how long a call of each kind may run on this shard.
func (s *Shard) Timeouts() (shortTimeout, mediumTimeout, longTimeout time.Duration) {
	return s.timeout(short), s.timeout(medium), s.timeout(long)
}

// SetTimeoutShort changes how long a short call may run on this shard, for a test; zero restores ShortTimeout. Safe to
// call while calls run: each reads it when it starts.
func (s *Shard) SetTimeoutShort(d time.Duration) {
	s.timeouts[short].Store(int64(d))
}

// SetTimeoutMedium changes how long a medium call may run on this shard, for a test; zero restores MediumTimeout.
func (s *Shard) SetTimeoutMedium(d time.Duration) {
	s.timeouts[medium].Store(int64(d))
}

// SetTimeoutLong changes how long a long call may run on this shard, for a test; zero restores LongTimeout.
func (s *Shard) SetTimeoutLong(d time.Duration) {
	s.timeouts[long].Store(int64(d))
}

// Deadlines is how many short, medium and long calls have run past their deadline on this shard since it opened.
func (s *Shard) Deadlines() (shortCalls, mediumCalls, longCalls int64) {
	return s.deadlines[short].Load(), s.deadlines[medium].Load(), s.deadlines[long].Load()
}

// IsDeadline reports whether err is a call's context deadline passing - one this package set, or one its caller's
// context carried.
func IsDeadline(err error) bool {
	return errors.Is(err, context.DeadlineExceeded)
}

// Deadlined returns err marked as a deadline when ctx's deadline has passed, so IsDeadline matches it. Pass every
// call's error through it with the call's context: a deadline does not always surface as one - a transaction rolled
// back as its deadline passed reports sql.ErrTxDone from its Commit, and a driver may report a cancellation it never
// had acknowledged as a stream error. A no-row result is the database's answer, not a failure, and is left as it is.
//
//	err = sh.DB().Transact(dbCtx, func(tx *sequel.Tx) error { ... })
//	err = database.Deadlined(dbCtx, err)
func Deadlined(ctx context.Context, err error) error {
	if err == nil || err == sql.ErrNoRows || IsDeadline(err) || !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return err
	}
	return errors.Join(err, context.DeadlineExceeded)
}
