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
	"errors"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/testarossa"
)

// wakeCall is what one pass of a wake job was handed.
type wakeCall struct {
	where string
	args  []any
	limit int
}

// wakeJanitor returns a Manual, active janitor on the rig's shard holding only a wake job of lead and batch, whose
// pass records what it was handed and wakes what woken returns.
func wakeJanitor(t *testing.T, r *rig, lead time.Duration, batch int, woken func() (int, error)) (
	j *Janitor, calls *[]wakeCall,
) {
	t.Helper()
	d := diagnostics.New()
	d.SetSeams(r.seams)
	j = New(r.shard, d)
	calls = &[]wakeCall{}
	j.AddJob(JobWake, NewWake(func(ctx context.Context, where string, whereArgs []any, limit int) (int, error) {
		*calls = append(*calls, wakeCall{where, whereArgs, limit})
		return woken()
	}, lead, batch))
	j.SetManual(true)
	j.Start(t.Context())
	j.Resume()
	t.Cleanup(j.Stop)
	return j, calls
}

// TestWake_ARoundIsOneBatchAndWakingIsProgress pins the pace: a round is one pass of at most the batch, a pass that
// woke a sleeper is progress, so the next round follows at once, and one that woke none or failed is not, so the job
// waits the fast idle wait.
func TestWake_ARoundIsOneBatchAndWakingIsProgress(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	r := newRig(t, 30)
	results := []int{3, 0}
	failed := false
	j, calls := wakeJanitor(t, r, time.Minute, 3, func() (int, error) {
		if failed {
			return 0, errors.New("a statement failed")
		}
		n := results[0]
		results = results[1:]
		return n, nil
	})
	assert.True(j.round(ctx, j.jobs[0]), "a pass that woke sleepers")
	assert.False(j.round(ctx, j.jobs[0]), "a pass that woke none")
	assert.Equal(2, len(*calls))
	assert.Equal(3, (*calls)[0].limit, "a pass takes at most the batch")
	failed = true
	assert.False(j.round(ctx, j.jobs[0]), "a failed pass")
	assert.Equal(fastIdle, j.jobs[0].job.idleWait())
}

// TestWake_TheResidueClassAndTheSteal pins the restriction a pass is handed: none while the class restricts nothing;
// with two dispatchers, this replica's class of step ids plus every sleeper whose wake is overdue by the steal grace -
// due within the lead less the grace.
func TestWake_TheResidueClassAndTheSteal(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()
	r := newRig(t, 30)
	j, calls := wakeJanitor(t, r, time.Minute, 10, func() (int, error) { return 0, nil })

	r.shard.SetResidency(1, 0, true, time.Now().Add(time.Hour))
	j.round(ctx, j.jobs[0])
	r.shard.SetResidency(2, 1, true, time.Now().Add(time.Hour))
	j.round(ctx, j.jobs[0])
	if !assert.Equal(2, len(*calls)) {
		return
	}
	assert.Equal("", (*calls)[0].where, "a lone dispatcher wakes every sleeper")
	assert.Len((*calls)[0].args, 0)
	assert.Equal(" AND (step_id % ? = ? OR not_before<=DATE_ADD_MILLIS(NOW_UTC(), ?))", (*calls)[1].where)
	assert.Equal([]any{2, 1, (time.Minute - stealGrace).Milliseconds()}, (*calls)[1].args)
}
