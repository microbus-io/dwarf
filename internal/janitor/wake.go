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

package janitor

import (
	"context"
	"time"

	"github.com/microbus-io/dwarf/internal/diagnostics"
)

// JobWake is the name the engine adds its wake job under.
const JobWake = "wake"

// WakePass wakes up to limit of the shard's parked sleepers whose wake is due - a lead before they are - restricted by
// where (a SQL fragment that begins with " AND", and its arguments; empty for none), the earliest due first, and returns
// how many it woke. It returns an error only for a statement that failed.
type WakePass func(ctx context.Context, where string, whereArgs []any, limit int) (woken int, err error)

// Wake is the job that unparks the shard's parked sleepers a lead before they are due, through the pass it is given: a
// round is one pass of at most a batch, restricted to this replica's residue class of the shard's dispatchers plus
// every sleeper whose wake is overdue by the steal grace. A pass that woke a sleeper made progress, so the job wakes a
// batch after a batch while sleepers are due and polls every second when none is.
type Wake struct {
	pass  WakePass
	lead  time.Duration
	batch int
	j     *Janitor
}

// NewWake returns a wake job that wakes sleepers lead before they are due through pass, at most batch a round.
func NewWake(pass WakePass, lead time.Duration, batch int) *Wake {
	return &Wake{pass: pass, lead: lead, batch: max(batch, 1)}
}

// attach keeps the janitor, whose shard and seams the job uses.
func (w *Wake) attach(j *Janitor, _ string) { w.j = j }

// detach has nothing to release.
func (w *Wake) detach() {}

// idleWait is a fast job's: a wake that comes due is reached within it.
func (w *Wake) idleWait() time.Duration { return fastIdle }

// reset has nothing to forget: the job keeps no position.
func (w *Wake) reset() {}

// round runs one pass as one batch and reports whether it woke a sleeper.
func (w *Wake) round(ctx context.Context, batch batchFunc) (progress bool) {
	if w.pass == nil {
		return false
	}
	var woken int
	_ = batch(ctx, func(ctx context.Context, _ handle) error { // one that did not run made no progress
		where, args := w.restriction()
		var err error
		woken, err = w.pass(ctx, where, args, w.batch)
		if err != nil && !stopped(ctx) {
			w.j.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointJanitorFailed)
			w.j.diags.Logger().ErrorContext(ctx, "Janitor: waking parked sleepers", "shard", w.j.shard.Index(), "error", err)
		}
		return err
	})
	return woken > 0
}

// restriction is a pass's restriction to this replica's residue class of the shard's sleepers, step_id % count =
// ordinal, plus every sleeper whose wake is overdue by the steal grace, which any dispatcher wakes. A dispatcher that
// stalls keeps its class until its peers stop counting it, and its sleepers would stay parked past due meanwhile; the
// lead absorbs the steal grace when it is the longer, so a stalled peer's sleepers are still woken before they are due.
func (w *Wake) restriction() (where string, args []any) {
	count, ordinal, partitioned := w.j.shard.Residency()
	if !restricts(count, ordinal, partitioned) {
		return "", nil
	}
	return " AND (step_id % ? = ? OR not_before<=DATE_ADD_MILLIS(NOW_UTC(), ?))", []any{count, ordinal, (w.lead - stealGrace).Milliseconds()}
}
