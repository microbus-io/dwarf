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
	"database/sql"
	"slices"
	"strings"
	"time"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// arrivalBatchMax bounds the arrivals one transaction lands. The transaction holds the spawn row's write lock until it
// commits, so a larger batch holds every other replica's arrivals at that row for longer. Its members' clear binds
// three values a member, padded to the next of database.IDList's lengths (500 at this cap), under SQL Server's 2,100.
const arrivalBatchMax = 256

// arrivalKey names one cohort. A spawn step's id is unique only within its shard, and stripes are shared across
// shards and cohorts.
type arrivalKey struct{ shard, spawn int }

// arrivalOutcome is what an arrival batch did with one member.
type arrivalOutcome uint8

const (
	// arrivalSolo: the member runs its own transaction. The zero value, so a batch that never ran, failed or panicked
	// leaves every member it had not landed to do so.
	arrivalSolo arrivalOutcome = iota
	// arrivalLanded: the member's arrival committed; its dispatch holds what the transaction set.
	arrivalLanded
	// arrivalFenced: the member's step was no longer its worker's; nothing of it was written.
	arrivalFenced
	// arrivalLapsed: the member's lease ran out before the batch landed it; nothing of it was written, and its step is
	// the orphan repair's to replay.
	arrivalLapsed
)

// arrivalBatch is the pure arrivals of one cohort queued on its stripe behind whoever holds it. The first to queue
// leads: it waits its turn on the stripe and then lands every live member's arrival in one transaction. The others
// wait on done and make no database call meanwhile. A member's dispatch is the leader's to read and write until done
// closes; outcomes is written before it closes.
type arrivalBatch struct {
	key      arrivalKey
	members  []*dispatch // members[0] leads
	outcomes []arrivalOutcome
	done     chan struct{}
}

// arriveInBatch lands a pure arrival together with the arrivals of its cohort queued beside it, and reports what
// happened to it. arrivalSolo means it must run its own transaction; holdsStripe then says whether it already holds
// the stripe, which it does when it found the stripe free and so had nothing to join.
//
// Its wait holds no turn, as a stripe waiter's does, and never abandons, because the leader may be using its dispatch -
// not even once its lease has run out. The leader leaves a lapsed member's arrival for the orphan repair
// (arrivalLapsed), and a member the repair took back meanwhile is fenced by the batch's own write.
//
// A member returns holding a turn only when it landed into a flow it lost by resolving its cohort, whose tail can
// re-offer a parked caller with a read. A member handed back (arrivalSolo) does not hold the stripe, so the caller
// queues for it with the turn handed back and takes one after; a landed member has only metrics and the doorbell
// left, and a fenced or lapsed one nothing. The re-take is not deferred as yieldTurn's is: after a panic in the wait nothing
// touches the database (recoverStep does nothing on one).
func (e *Engine) arriveInBatch(ctx context.Context, stripe *cohortStripe, d *dispatch) (outcome arrivalOutcome, holdsStripe bool) {
	b, idx := stripe.join(arrivalKey{shard: d.shard, spawn: d.cohortSpawnID}, d)
	if b == nil {
		return arrivalSolo, true
	}
	if idx > 0 {
		d.pass.Return()
		<-b.done
		outcome = b.outcomes[idx]
		if outcome == arrivalLanded && d.loss.status != "" {
			d.pass = database.WaitTurn(ctx)
		}
		return outcome, false
	}
	e.leadBatch(ctx, stripe, b, d)
	return b.outcomes[0], false
}

// leadBatch waits for the stripe on behalf of a batch and lands its arrivals while its leader d holds the stripe and
// its turn, then releases the stripe and the members. The batch is sealed once served, so an arrival queuing after
// that starts the next one.
//
// Leading and arriving are decided apart. The leader waits for the stripe holding no turn and with no deadline, even
// once its own lease has run out: the members wait on it. But a member arrives only inside its own lease. Past it the
// step is the orphan repair's (arrivalLapsed), and the batch's fence cannot be what leaves it out: the row still
// matches its generation until the repair bumps it. So once the leader holds the stripe it seals the batch and sets
// the lapsed members aside before it waits for anything; with none live it waits for no turn and hands the stripe on
// at once. The turn is taken on the live members' leases - a wait that outlasts them all has nothing left to land -
// and each transaction runs on the leases of the arrivals it lands, ending with the first of them.
//
// Its cleanup covers the wait as well as the work: a leader that panics anywhere still seals the batch, so no arrival
// joins it after, and wakes every member it had not landed to run its own transaction (arrivalSolo), and hands on the
// stripe if it held it.
//
// The transition's test seams are consulted once per member before anything is written, as each member's own
// transaction would; a member whose fault fires leaves the batch and runs its own, which returns the fault first
// (dispatch.firedFault). A chunk that will not commit leaves its members, and every later one, to run their own: their
// transactions classify the failure exactly as an arrival that never batched does.
func (e *Engine) leadBatch(ctx context.Context, stripe *cohortStripe, b *arrivalBatch, d *dispatch) {
	held := false
	defer func() {
		members := stripe.seal(b)
		if b.outcomes == nil {
			b.outcomes = make([]arrivalOutcome, len(members))
		}
		if held {
			stripe.unlock()
		}
		close(b.done)
	}()
	d.pass.Return()
	d.pass = database.Pass{}
	held = stripe.lock(time.Time{})
	if e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.FaultPanicBatchLeader) {
		panic("injected fault: " + diagnostics.FaultPanicBatchLeader)
	}
	members := stripe.seal(b)
	b.outcomes = make([]arrivalOutcome, len(members))
	latest := e.setLapsedAside(b, members)
	if latest.IsZero() {
		return
	}
	turnCtx, cancelTurn := context.WithDeadlineCause(context.WithoutCancel(ctx), latest, errLeaseLapsed)
	defer cancelTurn()
	d.pass = database.WaitTurn(turnCtx)
	leader := members[0]
	batched := make([]int, 0, len(members))
	for i, m := range members {
		if b.outcomes[i] == arrivalLapsed {
			continue
		}
		if err := e.transitionFault(m.row.taskName); err != nil {
			m.firedFault = err
			continue
		}
		batched = append(batched, i)
	}
	group := make([]*dispatch, 0, min(len(batched), arrivalBatchMax))
	landing := make([]int, 0, cap(group))
	fenced := make([]bool, 0, cap(group))
	for chunk := range slices.Chunk(batched, arrivalBatchMax) {
		// A member whose lease ran out while the turn or an earlier chunk was waited for is set aside here.
		group, landing = group[:0], landing[:0]
		var first time.Time
		for _, i := range chunk {
			lease := e.leaseDeadline(members[i])
			if !time.Now().Before(lease) {
				b.outcomes[i] = arrivalLapsed
				continue
			}
			if first.IsZero() || lease.Before(first) {
				first = lease
			}
			group = append(group, members[i])
			landing = append(landing, i)
		}
		if len(group) == 0 {
			continue
		}
		fenced = fenced[:len(group)]
		txCtx, cancelTx := context.WithDeadlineCause(context.WithoutCancel(ctx), first, errLeaseLapsed)
		dbCtx, dbCancel := leader.sh.DeadlineMedium(txCtx)
		err := leader.db.Transact(dbCtx, func(tx *sequel.Tx) error {
			return e.arrivalBatchTx(dbCtx, tx, group, fenced)
		})
		err = database.Deadlined(dbCtx, err)
		dbCancel()
		cancelTx()
		if err == nil && e.diags.Seams().Enabled() && e.diags.Seams().IsFault(diagnostics.Join(diagnostics.FaultArrivalBatchCommitLost, leader.row.taskName)) {
			err = e.commitLostErr(ctx, diagnostics.FaultArrivalBatchCommitLost, leader.row.taskName)
		}
		if err != nil {
			e.diags.Logger().DebugContext(ctx, "Cohort arrival batch did not commit; its members arrive one by one",
				"spawnStep", b.key.spawn, "members", len(group), "error", err)
			return
		}
		for j, i := range landing {
			if fenced[j] {
				b.outcomes[i] = arrivalFenced
			} else {
				b.outcomes[i] = arrivalLanded
			}
		}
	}
}

// setLapsedAside marks every member of a sealed batch whose lease has run out arrivalLapsed, and returns the latest
// lease among the others - zero when none is left.
func (e *Engine) setLapsedAside(b *arrivalBatch, members []*dispatch) (latest time.Time) {
	now := time.Now()
	for i, m := range members {
		lease := e.leaseDeadline(m)
		if !now.Before(lease) {
			b.outcomes[i] = arrivalLapsed
			continue
		}
		if lease.After(latest) {
			latest = lease
		}
	}
	return latest
}

// arrivalBatchTx lands the arrivals of members, all pure arrivals at one cohort, in one transaction: the spawn's
// counter rises by their arrivals, each member's own row records the exit and clears advancing under its lease fence -
// so each arrival still commits with its own row - and the arrival that resolves the cohort, the last member not
// fenced, resolves it as a lone arrival would (resolveCohort). fenced reports the members whose fence matched nothing;
// their arrivals are taken back off the counter before anything reads it. Transact may run it more than once, so it
// starts every member from a clean slate.
//
// The spawn row is written first, as a lone arrival's bump writes it: one statement there locks the spawn and the
// arriving step together.
func (e *Engine) arrivalBatchTx(ctx context.Context, tx *sequel.Tx, members []*dispatch, fenced []bool) error {
	spawnID := members[0].cohortSpawnID
	total := 0
	for i, m := range members {
		fenced[i] = false
		m.firstStepID, m.fanInStepID = 0, 0
		m.fanInLineageID = 0
		m.loss = flowLoss{}
		m.txBytes = stateByteCount{}
		m.flowRowLocked = false
		total += m.fanInArrivals
	}
	batch := newTxBatch(ctx, tx)
	batch.queue(func(res *sequel.BatchResults) error {
		bump, err := res.Exec()
		if err != nil {
			return errors.Trace(err)
		}
		if n, _ := bump.RowsAffected(); n == 0 {
			return errors.Trace(sql.ErrNoRows) // the spawn row is gone, as the lone bump reports it
		}
		return nil
	}, "UPDATE dwarf_steps SET cohort_arrivals=cohort_arrivals+? WHERE step_id=?", total, spawnID)
	// Every member's clear is one statement, each row fenced on a generation, so the transaction holds the spawn row for
	// a few round trips on a driver that does not pipeline, not one per member. A step's arm carries the NEWEST
	// generation among its members: the orphan repair can take a waiting member's step back and its replay arrive at the
	// same open batch, and a CASE takes its first matching arm, so an arm per member would fence both. The CASE pairs
	// are padded as the list is, so the text takes the list's few forms. The ELSE gives the CASE its type: PostgreSQL
	// types a CASE of bound values alone as text, which a BIGINT does not compare to. MySQL counts CHANGED rows, which
	// is honest here: a match flips the flag from 1 to 0.
	ids := make([]int, len(members))
	newest := make(map[int]int, len(members))
	for i, m := range members {
		ids[i] = m.stepID
		newest[m.stepID] = max(newest[m.stepID], m.row.leaseSeq)
	}
	list, listArgs := database.IDList(ids)
	args := slices.Clone(listArgs)
	for k := range listArgs {
		id := ids[min(k, len(ids)-1)]
		args = append(args, id, newest[id])
	}
	var cleared int64
	batch.queue(func(res *sequel.BatchResults) error {
		clear, err := res.Exec()
		if err != nil {
			return errors.Trace(err)
		}
		cleared, _ = clear.RowsAffected()
		return nil
	}, "UPDATE dwarf_steps SET advancing=0, branch_exit=1 SEEK_FROM(dwarf_steps, 1(step_id)) WHERE step_id IN ("+list+") AND advancing=1"+
		" AND lease_seq=CASE step_id"+strings.Repeat(" WHEN ? THEN ?", len(listArgs))+" ELSE lease_seq-1 END", args...)
	var c cohortCounts
	batch.queue(func(res *sequel.BatchResults) error {
		return errors.Trace(res.QueryRow().Scan(&c.arrivals, &c.size, &c.failures, &c.cancellations, &c.spawnLineageID))
	}, "SELECT cohort_arrivals, cohort_size, cohort_failures, cohort_cancellations, lineage_id FROM dwarf_steps WHERE step_id=?", spawnID)
	if err := batch.flush(); err != nil {
		return err
	}
	if int(cleared) < len(members) {
		// Some member was fenced: its step was taken back while it waited. Which ones is read back in the transaction - a
		// member the clear matched now reads advancing=0 at its own generation, which only its own dispatch writes.
		rows, err := tx.QueryContext(ctx, "SELECT step_id, lease_seq FROM dwarf_steps WHERE step_id IN ("+list+") AND advancing=0", listArgs...)
		if err != nil {
			return errors.Trace(err)
		}
		landed := make(map[int]int, len(members))
		for rows.Next() {
			var id, seq int
			if err := rows.Scan(&id, &seq); err != nil {
				rows.Close()
				return errors.Trace(err)
			}
			landed[id] = seq
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return errors.Trace(err)
		}
		for i, m := range members {
			if seq, ok := landed[m.stepID]; !ok || seq != m.row.leaseSeq {
				fenced[i] = true
			}
		}
	}
	var resolver *dispatch
	fencedArrivals := 0
	for i, m := range members {
		if fenced[i] {
			fencedArrivals += m.fanInArrivals
		} else {
			resolver = m
		}
	}
	if fencedArrivals > 0 {
		if _, err := tx.ExecContext(ctx, "UPDATE dwarf_steps SET cohort_arrivals=cohort_arrivals-? WHERE step_id=?", fencedArrivals, spawnID); err != nil {
			return errors.Trace(err)
		}
		c.arrivals -= fencedArrivals
	}
	if resolver == nil {
		return nil
	}
	succ := e.successorsOf(resolver)
	resolve := newTxBatch(ctx, tx)
	if err := e.resolveCohort(ctx, resolver, tx, resolve, &succ, true, c); err != nil {
		return err
	}
	return resolve.flush()
}
