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
	"net/http"
	"sync"
	"time"

	"github.com/microbus-io/errors"
)

const (
	// ShortTimeout is how long a call under Shard.DeadlineShort may run, unless SetTimeoutShort changed it for the
	// shard.
	ShortTimeout = 30 * time.Second
	// MediumTimeout is how long a call under Shard.DeadlineMedium may run, unless SetTimeoutMedium changed it for the
	// shard.
	MediumTimeout = 5 * time.Minute
	// LongTimeout is how long a call under Shard.DeadlineLong may run, unless SetTimeoutLong changed it for the shard.
	LongTimeout = 10 * time.Minute
)

// kind is a call's kind, which sets its timeout.
type kind int

const (
	short kind = iota
	medium
	long

	numKinds
)

// deadlineError is the cause of a context one of this package's deadlines ended, one per kind. It unwraps to
// context.DeadlineExceeded, so IsDeadline matches an error Deadlined marks with it.
type deadlineError struct {
	kind kind
}

func (e *deadlineError) Error() string { return "database call ran past its deadline" }

func (e *deadlineError) Unwrap() error { return context.DeadlineExceeded }

// causes are the kinds' causes. One per kind, so a deadline nested in one of another kind is told apart from it.
var causes = [numKinds]*deadlineError{{kind: short}, {kind: medium}, {kind: long}}

// DeadlineShort returns ctx bounded by the short timeout, 30 seconds by default, and a cancel. The time starts now, so
// call it just before the database call, after waiting for the turn. Call cancel once, as soon as the call is done with
// the database: after its Scan, after its rows close, or after its Transact returns. Run every statement of a
// transaction on the returned context, and pass the call's error through [Deadlined].
//
//	dbCtx, cancel := sh.DeadlineShort(ctx)
//	err := sh.DB().QueryRowContext(dbCtx, ...).Scan(...)
//	err = database.Deadlined(dbCtx, err)
//	cancel()
//
// Pick the kind by the call's whole work, that of the transaction or the traversal and not of its first statement:
//   - Short is for a fixed amount of database work, reads and writes alike: a claim, a step's own writes, a batch of a
//     fixed size, a walk of a bounded chain.
//   - Medium ([Shard.DeadlineMedium]) is for work that grows with one flow, such as with the width of a fan-out or the
//     length of a list, even if the call names that flow by its key.
//   - Long ([Shard.DeadlineLong]) is for work that spans flows: a scan of a shard's due steps, or of its closed roots.
//
// Pass a context that cannot be cancelled, or one that only this caller derives from. Every call on a cancellable
// context registers with it, so callers that share one all contend for its lock. If ctx has a deadline of its own that
// comes sooner, that one holds.
//
// Cancel counts the call in [Shard.Deadlines] if the deadline has passed by then. If one of this package's deadlines is
// inside another, only the one that ended the call counts it. On MySQL, MariaDB and SQL Server the driver can keep
// finishing a transaction past the deadline, and on SQL Server also keep writing to the socket, so a call there can
// return later than its deadline.
func (s *Shard) DeadlineShort(ctx context.Context) (context.Context, context.CancelFunc) {
	return s.deadline(ctx, short)
}

// DeadlineMedium is [Shard.DeadlineShort] with the medium timeout, 5 minutes by default, for work that grows with one
// flow, such as with the width of a fan-out.
func (s *Shard) DeadlineMedium(ctx context.Context) (context.Context, context.CancelFunc) {
	return s.deadline(ctx, medium)
}

// DeadlineLong is [Shard.DeadlineShort] with the long timeout, 10 minutes by default, for work that spans flows.
func (s *Shard) DeadlineLong(ctx context.Context) (context.Context, context.CancelFunc) {
	return s.deadline(ctx, long)
}

func (s *Shard) deadline(ctx context.Context, k kind) (context.Context, context.CancelFunc) {
	cause := causes[k]
	dbCtx, cancel := context.WithTimeoutCause(ctx, s.timeout(k), cause)
	return dbCtx, sync.OnceFunc(func() {
		// An enclosing deadline that ended the call first hands its cause down: of another kind it is not this one's,
		// and of this kind the parent already carries it.
		if context.Cause(dbCtx) == cause && context.Cause(ctx) != cause {
			s.deadlines[k].Add(1)
		}
		cancel()
	})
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

// Timeouts returns how long a call of each kind that starts now may run on this shard.
func (s *Shard) Timeouts() (shortTimeout, mediumTimeout, longTimeout time.Duration) {
	return s.timeout(short), s.timeout(medium), s.timeout(long)
}

// SetTimeoutShort changes how long a short call may run on this shard, for a test. Zero or less restores
// [ShortTimeout]. It is safe to use while calls run, and applies to those that start after it.
func (s *Shard) SetTimeoutShort(d time.Duration) {
	s.timeouts[short].Store(int64(d))
}

// SetTimeoutMedium changes how long a medium call may run on this shard, for a test. Zero or less restores
// [MediumTimeout]. It is safe to use while calls run, and applies to those that start after it.
func (s *Shard) SetTimeoutMedium(d time.Duration) {
	s.timeouts[medium].Store(int64(d))
}

// SetTimeoutLong changes how long a long call may run on this shard, for a test. Zero or less restores [LongTimeout].
// It is safe to use while calls run, and applies to those that start after it.
func (s *Shard) SetTimeoutLong(d time.Duration) {
	s.timeouts[long].Store(int64(d))
}

// Deadlines returns how many short, medium and long calls have run past their deadline on this shard since it opened. A
// call is counted when its cancel is called, and only if this package's deadline ended it, not a sooner one of its
// caller.
func (s *Shard) Deadlines() (shortCalls, mediumCalls, longCalls int64) {
	return s.deadlines[short].Load(), s.deadlines[medium].Load(), s.deadlines[long].Load()
}

// IsDeadline reports whether err says that a context's deadline passed, whether this package set the deadline or the
// caller's context brought it. Pass a database call's error through [Deadlined] first, or some deadlines are missed.
func IsDeadline(err error) bool {
	return errors.Is(err, context.DeadlineExceeded)
}

// IsShardDeadline reports whether err is of a call that one of this package's deadlines cut short. It recognizes only
// an error that has passed through [Deadlined]. It is false when the caller's own deadline ended the call, which only
// [IsDeadline] matches.
func IsShardDeadline(err error) bool {
	var d *deadlineError
	return errors.As(err, &d)
}

// Deadlined returns err marked as a deadline if ctx's deadline has passed, so that [IsDeadline] matches it, and
// [IsShardDeadline] too if the deadline was one of this package's. Pass the error of every database call through it,
// with the context that the call ran on, because a deadline does not always surface as one: a transaction that was
// rolled back as its deadline passed reports [sql.ErrTxDone] from its commit, and a driver may report a stream error.
//
// Three results come back as they are, whether or not the deadline has passed: nil, [sql.ErrNoRows] itself (not an
// error that wraps it), and an error with a status other than 500. The caller's own code chose such a status, as when a
// transaction's callback returns a 409.
//
// A marked error does not say that the work was not done: a transaction whose deadline passes during its commit may
// have committed.
//
//	err = sh.DB().Transact(dbCtx, func(tx *sequel.Tx) error { ... })
//	err = database.Deadlined(dbCtx, err)
func Deadlined(ctx context.Context, err error) error {
	if err == nil || err == sql.ErrNoRows || errors.StatusCode(err) != http.StatusInternalServerError {
		return err
	}
	if cause, ok := context.Cause(ctx).(*deadlineError); ok {
		if IsShardDeadline(err) {
			return err
		}
		return errors.Join(err, cause)
	}
	if IsDeadline(err) || !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return err
	}
	return errors.Join(err, context.DeadlineExceeded)
}
