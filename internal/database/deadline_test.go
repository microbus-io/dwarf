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
	"testing"
	"time"

	"github.com/microbus-io/errors"
	"github.com/microbus-io/testarossa"
)

// TestDeadline_EachKindHasItsTimeout pins each kind's default, a shard's override of it, and that zero restores the
// default.
func TestDeadline_EachKindHasItsTimeout(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	sh := NewShard(1, nil)
	shortTimeout, mediumTimeout, longTimeout := sh.Timeouts()
	assert.Equal(ShortTimeout, shortTimeout)
	assert.Equal(MediumTimeout, mediumTimeout)
	assert.Equal(LongTimeout, longTimeout)

	before := time.Now()
	ctx, cancel := sh.DeadlineLong(context.Background())
	deadline, ok := ctx.Deadline()
	cancel()
	assert.True(ok)
	assert.True(!deadline.Before(before.Add(LongTimeout)), "the deadline is the kind's timeout away")

	sh.SetTimeoutShort(time.Second)
	sh.SetTimeoutMedium(2 * time.Second)
	sh.SetTimeoutLong(3 * time.Second)
	shortTimeout, mediumTimeout, longTimeout = sh.Timeouts()
	assert.Equal(time.Second, shortTimeout)
	assert.Equal(2*time.Second, mediumTimeout)
	assert.Equal(3*time.Second, longTimeout)
	sh.SetTimeoutShort(0)
	shortTimeout, mediumTimeout, _ = sh.Timeouts()
	assert.Equal(ShortTimeout, shortTimeout, "zero restores the default")
	assert.Equal(2*time.Second, mediumTimeout, "the other kinds keep their own")
}

// TestDeadline_OnlyADeadlinePassingIsCounted pins what Deadlines counts: a call that ran past its deadline, by its
// kind - not one cancelled in time, nor one whose caller's own deadline came first.
func TestDeadline_OnlyADeadlinePassingIsCounted(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	sh := NewShard(1, nil)
	sh.SetTimeoutShort(time.Millisecond)
	sh.SetTimeoutMedium(time.Millisecond)

	// Done in time: not counted.
	_, cancel := sh.DeadlineLong(context.Background())
	cancel()
	shortCalls, mediumCalls, longCalls := sh.Deadlines()
	assert.Equal(int64(0), shortCalls+mediumCalls+longCalls)

	// Past its deadline: the call's error is a deadline, and it is counted under its kind.
	ctx, cancel := sh.DeadlineShort(context.Background())
	<-ctx.Done()
	assert.True(IsDeadline(ctx.Err()))
	cancel()
	cancel() // a second call does nothing
	ctx, cancel = sh.DeadlineMedium(context.Background())
	<-ctx.Done()
	cancel()
	shortCalls, mediumCalls, longCalls = sh.Deadlines()
	assert.Equal(int64(1), shortCalls)
	assert.Equal(int64(1), mediumCalls)
	assert.Equal(int64(0), longCalls)

	// The caller's own sooner deadline passing is a deadline, but not the shard's to count.
	parent, cancelParent := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancelParent()
	ctx, cancel = sh.DeadlineLong(parent)
	<-ctx.Done()
	assert.True(IsDeadline(ctx.Err()))
	cancel()
	_, _, longCalls = sh.Deadlines()
	assert.Equal(int64(0), longCalls)

	// A cancellation is not a deadline. The short timeout is the default here, so its timer cannot end the call
	// before the cancellation does.
	sh.SetTimeoutShort(0)
	parent, cancelParent = context.WithCancel(context.Background())
	ctx, cancel = sh.DeadlineShort(parent)
	cancelParent()
	<-ctx.Done()
	assert.False(IsDeadline(ctx.Err()))
	cancel()
	shortCalls, _, _ = sh.Deadlines()
	assert.Equal(int64(1), shortCalls)
}

// TestDeadline_DeadlinedMarksWhatThePassedDeadlineEnded pins Deadlined: a transaction database/sql rolled back as its
// deadline passed reports sql.ErrTxDone, which is marked a deadline only when the context's deadline did pass.
func TestDeadline_DeadlinedMarksWhatThePassedDeadlineEnded(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	expired, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	<-expired.Done()
	marked := Deadlined(expired, sql.ErrTxDone)
	assert.True(IsDeadline(marked))
	assert.True(errors.Is(marked, sql.ErrTxDone), "the original error is kept")
	assert.NoError(Deadlined(expired, nil))
	assert.True(Deadlined(expired, sql.ErrNoRows) == sql.ErrNoRows, "a no-row answer is left as it is")

	assert.False(IsDeadline(Deadlined(context.Background(), sql.ErrTxDone)), "no deadline passed")
	cancelled, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	assert.False(IsDeadline(Deadlined(cancelled, sql.ErrTxDone)), "a cancellation is not a deadline")

	// The caller's own deadline is a deadline, but not the shard's; the shard's is both, whatever the driver returned.
	assert.False(IsShardDeadline(marked))
	sh := NewShard(1, nil)
	sh.SetTimeoutShort(time.Nanosecond)
	dbCtx, dbCancel := sh.DeadlineShort(context.Background())
	defer dbCancel()
	<-dbCtx.Done()
	for _, err := range []error{sql.ErrTxDone, dbCtx.Err(), errors.Trace(dbCtx.Err())} {
		marked = Deadlined(dbCtx, err)
		assert.True(IsDeadline(marked))
		assert.True(IsShardDeadline(marked), "%v", err)
		assert.True(errors.Is(marked, err), "the original error is kept")
	}
	assert.False(IsShardDeadline(Deadlined(context.Background(), errors.Trace(context.DeadlineExceeded))))

	// An error carrying a status its caller chose - a transaction callback's 409 - is the caller's answer, deadline or not.
	conflict := errors.New("source is open", http.StatusConflict)
	kept := Deadlined(dbCtx, conflict)
	assert.False(IsDeadline(kept))
	assert.Equal(http.StatusConflict, errors.StatusCode(kept))
}

// TestDeadline_ANestedDeadlineIsCountedOnce pins that a deadline nested in another of the package's is counted once,
// under the one whose timer ended the call: an enclosing deadline hands its cause down to the call inside it.
func TestDeadline_ANestedDeadlineIsCountedOnce(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)

	// The outer Long fires; the inner Short, still within its own timeout, is not counted.
	sh := NewShard(1, nil)
	sh.SetTimeoutLong(time.Millisecond)
	outer, cancelOuter := sh.DeadlineLong(context.Background())
	inner, cancelInner := sh.DeadlineShort(outer)
	<-inner.Done()
	cancelInner()
	cancelOuter()
	shortCalls, _, longCalls := sh.Deadlines()
	assert.Equal(int64(0), shortCalls)
	assert.Equal(int64(1), longCalls)

	// The inner Short fires; the outer Long, its own timer still running, is not counted.
	sh = NewShard(1, nil)
	sh.SetTimeoutShort(time.Millisecond)
	outer, cancelOuter = sh.DeadlineLong(context.Background())
	inner, cancelInner = sh.DeadlineShort(outer)
	<-inner.Done()
	cancelInner()
	cancelOuter()
	shortCalls, _, longCalls = sh.Deadlines()
	assert.Equal(int64(1), shortCalls)
	assert.Equal(int64(0), longCalls)

	// Of one kind: the outer fires first, and the inner inherits its cause.
	sh = NewShard(1, nil)
	sh.SetTimeoutShort(time.Millisecond)
	outer, cancelOuter = sh.DeadlineShort(context.Background())
	inner, cancelInner = sh.DeadlineShort(outer)
	<-inner.Done()
	cancelInner()
	cancelOuter()
	shortCalls, _, _ = sh.Deadlines()
	assert.Equal(int64(1), shortCalls)
}
