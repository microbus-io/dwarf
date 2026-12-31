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

// Package latch parks callers on a key until something reports that the key is done.
//
// A [Board] is the set of keys that callers are waiting on. A caller parks with Latch, and gets back the status that
// ended its wait. The owner of the board calls Sweep on a ticker of its own. Each sweep hands every latched key to the
// StatusResolver callback, and wakes the callers of the keys that come back as done.
//
//	board, err := latch.New(func(ctx context.Context, keys []string) (map[string]string, error) {
//		// Look up the keys, and report only those whose wait is over.
//		return done, err
//	})
//
//	go func() {
//		for range ticker.C {
//			observe(board.Sweep(ctx))
//		}
//	}()
//
//	status, err := board.Latch(ctx, key) // blocks until the key is reported done
//
// Two things report a key as done: a sweep, and a call to Release by an owner that learns of it in some other way.
// Close ends every wait at shutdown.
//
// The board starts no goroutine, and gives no meaning to a status: the StatusResolver decides which keys are done, and
// the ticker how often it is asked. A key that is already done when Latch is called is reported by the next sweep, so
// it does not matter which comes first. Without sweeps, only a Release that comes after the caller has parked wakes it.
//
// Drive Sweep from one goroutine. All other methods are safe for concurrent use.
package latch

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/microbus-io/errors"
)

// StatusResolver reports which of the given keys are done, and with what status.
//
// Leave out a key to keep its callers waiting. A key that is reported wakes its callers whatever its status is, even an
// empty one. A key in the result that nobody waits on is ignored.
//
// The board calls it with at least one key and no duplicates, in sorted order, from the goroutine that calls Sweep. A
// result returned together with an error still counts: its keys are released, and the others are asked about again in
// the next sweep. No lock is held during the call, so it may use the board, but not call Sweep.
type StatusResolver func(ctx context.Context, keys []string) (map[string]string, error)

// ErrClosed is the error that Latch returns once the board is closed. Check for it with errors.Is. It carries no HTTP
// status code, so a caller that needs one has to add it.
var ErrClosed = errors.New("latch board is closed")

// Result is the outcome of one sweep, for logging and metrics. It needs no action, not even if it holds an error, since
// the next sweep asks again.
type Result struct {
	// Latched is how many distinct keys the sweep asked about.
	Latched int
	// Reported is how many keys the StatusResolver reported as done, including any that nobody waits on.
	Reported int
	// Released is how many callers were parked on the reported keys. One key can hold several, and a caller that an
	// earlier release or Close has just woken, and that has not left the board yet, is counted again.
	Released int

	// Duration is how long the whole sweep took, including the StatusResolver.
	Duration time.Duration

	// Err is the error of the StatusResolver, if any. The keys that it reported along with the error were released.
	Err error
}

// wake is what a parked caller receives. Closing travels the same one-slot channel as a status, which is
// what makes their precedence structural rather than a race: a delivered status leaves no room for the
// close.
type wake struct {
	status string
	closed bool
}

// Board is the set of keys that callers are parked on. Create one with [New]. Drive Sweep from one goroutine, which
// also means that the StatusResolver is never called concurrently. All other methods are safe for concurrent use.
type Board struct {
	resolve StatusResolver
	onPark  atomic.Pointer[func(key string)]

	lock    sync.Mutex
	waiters map[string][]chan wake
	closed  bool
}

// SetOnPark sets a function that [Board.Latch] calls once its caller is on the board and about to block, or removes it
// if fn is nil. It lets a test know that a caller is parked before it settles the key, which nothing else outside this
// package can tell.
//
// The function runs on the goroutine that called Latch and delays only that caller. No lock is held, so it may use the
// board. It is not called for a Latch that a closed board turns away.
func (b *Board) SetOnPark(fn func(key string)) {
	if fn == nil {
		b.onPark.Store(nil)
		return
	}
	b.onPark.Store(&fn)
}

// New returns an empty board that asks resolve which keys are done. It returns an error if resolve is nil.
func New(resolve StatusResolver) (*Board, error) {
	if resolve == nil {
		return nil, errors.New("resolve is required")
	}
	return &Board{
		resolve: resolve,
		waiters: map[string][]chan wake{},
	}, nil
}

// Latch parks the caller on one key, and returns the status with which a sweep or a Release reports the key as done. It
// returns the error of ctx if ctx ends first, and [ErrClosed] if the board is closed, before the call or during the
// wait. An empty key is an error. Match both errors with errors.Is.
//
// A key that is already done when Latch is called is reported by the next sweep. To avoid that wait, check the key
// yourself first. A status can also come from a lookup that began before the caller parked, so if a key's status can
// change, read it again after Latch returns.
func (b *Board) Latch(ctx context.Context, key string) (string, error) {
	if key == "" {
		return "", errors.New("key is required")
	}
	ch := make(chan wake, 1)
	b.lock.Lock()
	// Registering under the same lock Close holds is what leaves no gap between the two: a caller is
	// either on the board in time for Close to wake it, or turned away here. Never neither.
	if b.closed {
		b.lock.Unlock()
		return "", errors.Trace(ErrClosed)
	}
	b.waiters[key] = append(b.waiters[key], ch)
	b.lock.Unlock()
	defer b.unlatch(key, ch)

	// After the registration and outside the lock: the caller is now on the board, so a release from any
	// source will reach it, and an observer told so here cannot be told too early. See SetOnPark.
	if fn := b.onPark.Load(); fn != nil {
		(*fn)(key)
	}

	select {
	case w := <-ch:
		if w.closed {
			return "", errors.Trace(ErrClosed)
		}
		return w.status, nil
	case <-ctx.Done():
		return "", errors.Trace(ctx.Err())
	}
}

// Release wakes every caller parked on one key, with the given status, and returns how many there were. Use it when you
// learn that a key is done in some other way than a sweep. It never blocks, and does nothing for a key that nobody
// waits on, not even for a caller that parks on the key later.
//
// A caller keeps the first status that it was given. One that was already woken and has not left the board yet is
// counted again, without effect.
func (b *Board) Release(key string, status string) int {
	b.lock.Lock()
	parked := slices.Clone(b.waiters[key])
	b.lock.Unlock()
	// Sent outside the lock and never blocking: the channels are buffered, and a caller that has already
	// been released (or has gone home on its ctx) must not hold up the rest.
	for _, ch := range parked {
		select {
		case ch <- wake{status: status}:
		default:
		}
	}
	return len(parked)
}

// Sweep asks the StatusResolver once about every latched key, and releases those that come back as done. If no key is
// latched, it does not call the StatusResolver. A caller that parks during the sweep is asked about in the next one,
// unless its key was already part of this one.
//
// The ctx is only passed on to the StatusResolver. Sweep returns no error of its own: a failed lookup is in the Result,
// and needs no action, because the next sweep asks again. So do not stop sweeping when one fails.
func (b *Board) Sweep(ctx context.Context) Result {
	started := time.Now()
	keys := b.keys()
	r := Result{Latched: len(keys)}
	if len(keys) == 0 {
		r.Duration = time.Since(started)
		return r
	}
	done, err := b.resolve(ctx, keys)
	// Applied before the error is examined, on purpose: a partial answer is still an answer, and a
	// transport that resolved three of four keys should not hold the three back over the fourth.
	for key, status := range done {
		r.Released += b.Release(key, status)
	}
	r.Reported = len(done)
	if err != nil {
		r.Err = errors.Trace(err)
	}
	r.Duration = time.Since(started)
	return r
}

// Latched returns how many distinct keys have at least one caller parked on them.
func (b *Board) Latched() int {
	b.lock.Lock()
	defer b.lock.Unlock()
	return len(b.waiters)
}

// Waiting returns how many callers are parked on one key, including any that were woken and have not left the board
// yet.
func (b *Board) Waiting(key string) int {
	b.lock.Lock()
	defer b.lock.Unlock()
	return len(b.waiters[key])
}

// Close wakes every parked caller with [ErrClosed], and turns away later calls to Latch in the same way. A caller that
// was already given a status keeps it. Close does not wait for the callers to return, and does not stop a sweep in
// progress: stop driving Sweep yourself. Closing a closed board does nothing.
func (b *Board) Close() {
	b.lock.Lock()
	defer b.lock.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	for _, parked := range b.waiters {
		for _, ch := range parked {
			select {
			case ch <- wake{closed: true}:
			default:
			}
		}
	}
}

// keys snapshots what is latched, sorted so that a caller batching them sees stable boundaries from one
// sweep to the next rather than a fresh split of the same keys on every pass.
func (b *Board) keys() []string {
	b.lock.Lock()
	defer b.lock.Unlock()
	keys := make([]string, 0, len(b.waiters))
	for key := range b.waiters {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

// unlatch drops one parked caller's channel, and the key with it once it holds none. Leaving an empty
// key behind would keep asking StatusResolver about something nobody waits for.
func (b *Board) unlatch(key string, ch chan wake) {
	b.lock.Lock()
	defer b.lock.Unlock()
	parked := b.waiters[key]
	for i, c := range parked {
		if c == ch {
			// Order among a key's waiters means nothing - they all get the same status - so the last one
			// fills the hole rather than shifting the rest.
			parked[i] = parked[len(parked)-1]
			b.waiters[key] = parked[:len(parked)-1]
			break
		}
	}
	if len(b.waiters[key]) == 0 {
		delete(b.waiters, key)
	}
}
