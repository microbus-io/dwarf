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

package turnstile

import "context"

// Gate takes a job's first turn before the job is picked up. Use it for a pool of workers that grows when no worker is
// idle: a worker that waits here holds no work yet, so it counts as idle and the pool does not grow, and the work stays
// available to the other workers.
//
// Create one with [Set.Gate]. It is safe for concurrent use.
type Gate struct {
	set      *Set
	priority int
}

// Gate returns a [Gate] that takes turns on the shards of this set, at the given band.
func (s *Set) Gate(priority int) *Gate {
	return &Gate{set: s, priority: priority}
}

// Acquire waits for a turn on the shard. It returns the context to take the job's later turns on, and the release to
// call once the first turn is no longer needed, typically right after the job's first database call. The job's place in
// line starts when you call Acquire, unless ctx already carries one: pass a context without one for each new job.
//
// The bool is false only if the set is closed, before the call or during the wait. Stop then, and do not pick up a job.
// If ctx ends during the wait, or the shard has no turnstile, the bool is still true, but the caller proceeds without a
// turn.
//
// The release is never nil, and calling it twice, or without a turn, does nothing.
func (g *Gate) Acquire(ctx context.Context, shard int) (context.Context, func(), bool) {
	if g.set.Closed() {
		return ctx, func() {}, false
	}
	gated := g.set.ContextWithPriority(ctx, shard, g.priority)
	pass := WaitTurn(gated)
	if g.set.Closed() {
		pass.Return()
		return ctx, func() {}, false
	}
	return gated, pass.Return, true
}

// TryAcquire is [Gate.Acquire] without the wait, for a caller that can work on another shard instead. It takes a turn
// if one is free and nobody is waiting for it, and also returns acquired true, without a turn, if the shard has no
// turnstile. Otherwise acquired is false and the caller holds nothing. ok is false only if the set is closed.
func (g *Gate) TryAcquire(ctx context.Context, shard int) (gated context.Context, release func(), acquired, ok bool) {
	if g.set.Closed() {
		return ctx, func() {}, false, false
	}
	pass := Pass{}
	if ts := g.set.Turnstile(shard); ts != nil {
		var got bool
		if pass, got = ts.TryWaitTurn(); !got {
			return ctx, func() {}, false, !g.set.Closed()
		}
	}
	return g.set.ContextWithPriority(ctx, shard, g.priority), pass.Return, true, true
}
