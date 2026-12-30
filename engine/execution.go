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
	"encoding/json/v2"
	"strconv"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

const (
	// cohortLockStripesLog2 sizes e.cohortLocks at 2^13 = 8192 stripes (~320KB of cohortStripe). Fixed, never
	// resized: a stripe array's mutual exclusion rests on a key always mapping to the same lock instance,
	// which any resize would break for a holder in flight. The number is generous rather than tuned because
	// a collision is benign - two live cohorts sharing a stripe cost one arrival a brief connection-free
	// wait, never correctness - so there is no cliff to size against, only a birthday-bound to stay clear
	// of (expected collisions stay < 1 up to ~90 concurrent live cohorts on one peer, well past the pool).
	cohortLockStripesLog2 = 13
	cohortLockStripes     = 1 << cohortLockStripesLog2
)

// cohortLockStripe maps a cohort's spawn step to one of e.cohortLocks. Fibonacci hashing (multiply by the
// golden-ratio constant, keep the high bits) spreads the per-shard, near-sequential step ids so cohorts
// spaced by a constant stride do not cluster onto one stripe; the shard is mixed in because step-id
// sequences are per-shard, not global.
func cohortLockStripe(shard, spawnStepID int) int {
	h := (uint64(spawnStepID) ^ uint64(shard)*0x9E3779B97F4A7C15) * 0x9E3779B97F4A7C15
	return int(h >> (64 - cohortLockStripesLog2))
}

// deliveredError is err as the engine stores it for a task to read: an error-routed step's onErr for its handler,
// and a subgraph child's error for its caller (subgraph_error). The stack frames are stripped - onErr rides into
// changes -> final_state and is readable by any state-bearing reader (Snapshot's final_state, Step's
// state/changes), and internal stack traces are code-structure disclosure - and the message passes
// sanitizeErrorMessage. The task still gets the message, status code, fault code, trace id and properties for
// routing.
//
// Its writers must not fail on what the error holds. Properties are the task's own, unbounded and unchecked, so when
// it does not encode, or checkPayload refuses its JSON, only the message, status code and fault code are kept, the fault
// code only if it is short and storable text - a cancellation marker among the properties is then lost, a smaller
// cost than the alternatives: a refused onErr fails the step as if the task had written it, skipping the handler and
// losing the error, and a refused subgraph_error is a failure write that cannot land, which the classifier reads as
// the database being down. It is a shallow copy, so the shared error keeps its stack for logs and a later failStep.
func (e *Engine) deliveredError(err error) *errors.TracedError {
	delivered := *errors.Convert(err)
	delivered.Stack = nil
	delivered.Err = errors.New("%s", sanitizeErrorMessage(delivered.Error()))
	if encoded, merr := json.Marshal(&delivered); merr != nil || e.checkPayload("error", encoded) != nil {
		faultCode := delivered.FaultCode
		if len(faultCode) > maxFaultCodeBytes || sanitizeErrorMessage(faultCode) != faultCode {
			faultCode = ""
		}
		return &errors.TracedError{
			Err:        delivered.Err,
			StatusCode: delivered.StatusCode,
			FaultCode:  faultCode,
		}
	}
	return &delivered
}

// maxFaultCodeBytes bounds the fault code that deliveredError keeps when it drops the properties.
const maxFaultCodeBytes = 256

// errLeaseLapsed is the cause of a dispatch's context once the step's lease has run out (processStep).
var errLeaseLapsed = errors.New("step lease ran out")

// errLeaseFenced is an in-transaction sentinel: a post-execution write found the dispatch's lease had
// been re-granted to a peer, so the transaction must roll back and the worker must abandon quietly. It is
// never surfaced - callers detect it via a captured `fenced` bool, or persist maps it to errPersistFenced,
// and return nil.
var errLeaseFenced = errors.New("dispatch lease fenced")

// errTransitionFlowTerminal is an in-transaction sentinel: the transition's flow-row lock grab found the flow
// already terminal, after the successor INSERTs batched with it had run. Rolling them back leaves the transition
// the same clean no-op as a bail before any write, so the transaction's caller maps it to nil.
var errTransitionFlowTerminal = errors.New("flow terminal at transition")

// generatedInterruptName is the name of an interrupt whose task chose none: the task's name, cut so that the whole fits
// its column, with the step's id and the generation of its claim. No two steps of a shard share an id, and every claim
// raises the generation, so a step that asks again after a flow.Retry gets a new name. A chosen name could equal one only
// by copying it, so nothing reserves the form, and an interrupt checks every name alike.
func generatedInterruptName(taskName string, stepID, leaseSeq int) string {
	suffix := " [" + strconv.Itoa(stepID) + "-" + strconv.Itoa(leaseSeq) + "]"
	return taskName[:min(len(taskName), maxInterruptName-len(suffix))] + suffix // a task's name is ASCII
}

// maxInterruptName is the width of dwarf_steps.interrupt_name.
const maxInterruptName = 512

// interruptNameTakenSQL finds another step of the flow that interrupted under a name, waiting or answered.
const interruptNameTakenSQL = "SELECT COUNT(*) FROM dwarf_steps WHERE flow_id=? AND interrupt_name=? AND interrupt_name<>'' AND step_id<>?"

// handleInterrupt pauses a flow for external input. An empty interruptName is generated. One that another
// step of the flow has already used fails with a permanentError, nothing written: a bug of the workflow, which a retry
// repeats, so the step fails without its onError, as for competing control signals (outcome). An answer stored for the name
// before it was asked (storeEarlyResume) is taken at once, and the step is pending again rather than interrupted.
func (e *Engine) handleInterrupt(ctx context.Context, d *dispatch, interruptName string, interruptPayload workflow.State) error {
	shardNum, db, stepID, leaseSeq, changesJSON := d.shard, d.db, d.stepID, d.row.leaseSeq, d.changesJSON
	flowID, flowHour, flowToken := d.row.flowID, d.row.createdHour, d.row.flowToken
	if interruptName == "" {
		interruptName = generatedInterruptName(d.row.taskName, stepID, leaseSeq)
	}
	// Short: a chain is at most maxDepth+1 flows, read a query per level and written a statement per kind of row.
	dbCtx, dbCancel := e.deadlineShort(ctx, shardNum)
	chainFlowIDs, chainStepIDs, chainCompositeIDs, err := e.surgraphChain(dbCtx, shardNum, flowID, flowHour, flowToken)
	err = database.Deadlined(dbCtx, err)
	dbCancel()
	if err != nil {
		return errors.Trace(err)
	}

	payloadJSON := emptyJSON
	if interruptPayload.Len() > 0 {
		if payloadJSON, err = e.marshalPayload("interrupt payload", interruptPayload); err != nil {
			return err
		}
	}
	chain, answered := chainOf(chainFlowIDs, chainStepIDs), false
	e.diags.CheckpointBy(ctx, diagnostics.CheckpointBeforeInterruptTx, shardNum, stepID)
	dbCtx, dbCancel = d.sh.DeadlineShort(ctx)
	err = db.Transact(dbCtx, func(tx *sequel.Tx) error {
		answered = false
		// Steps-first-then-flow lock ordering, matching resume and terminateSubtree (which walk this same surgraph
		// chain). Interrupt is non-terminating, so it carries no write-first orphan obligation; the only
		// requirement is that the first statement be a write (satisfied here, keeping SQLite's shared-lock
		// upgrade deadlock closed). Ordering steps before flows removes the cycle with a concurrent
		// resume, which holds the chain step rows and wants the chain flow rows: acquiring in the same order
		// on both sides means one blocks rather than deadlocks. The flow-first transition/completion cluster
		// (the transition transaction, completeFlow) cannot cycle with this path either: the only step rows it
		// locks besides its own are a cohort's spawn and exit rows, and an interrupting leaf is a member that has
		// not arrived, so its cohort cannot be resolving while it interrupts.
		// A chain is at most maxDepth+1 flows, so each chain-wide write is one statement over the whole chain, its
		// ids ascending (lockOrder), its IN list padded to 100 at full depth, far under SQL Server's 2,100-parameter
		// ceiling.
		allStepIDs := lockOrder(append([]any{stepID}, chainStepIDs...))
		// diagnostics.FaultInterruptChainWrite reproduces a deadlock victim dialect-independently: the statement errors and
		// applies NOTHING, so the leaf stays `running` - the shape that must not read back as a genuine fence.
		if e.diags.Seams().IsFault(diagnostics.FaultInterruptChainWrite) {
			tx.ExecContext(dbCtx, "UPDATE dwarf_steps SET no_such_column=1 WHERE step_id=?", stepID)
		} else {
			ph, ids := inList(allStepIDs)
			tx.ExecContext(dbCtx,
				"UPDATE dwarf_steps SET changes=CASE WHEN step_id=? THEN ? ELSE changes END, changes_bytes=CASE WHEN step_id=? THEN ? ELSE changes_bytes END, interrupt_done=CASE WHEN step_id=? THEN 1 ELSE interrupt_done END, interrupt_name=CASE WHEN step_id=? THEN ? ELSE interrupt_name END, interrupt_payload=CASE WHEN step_id=? THEN ? ELSE interrupt_payload END, interrupt_payload_bytes=CASE WHEN step_id=? THEN ? ELSE interrupt_payload_bytes END, status=?, parked=?, lease_expires=NOW_UTC(), updated_at=NOW_UTC(), interrupted_flow_id=flow_id, interrupted_at=NOW_UTC()"+
					" SEEK_FROM(dwarf_steps, 1(step_id)) WHERE step_id IN ("+ph+") AND status IN ('"+workflow.StatusRunning+"', '"+workflow.StatusInterrupted+"')",
				append([]any{stepID, changesJSON, stepID, len(changesJSON), stepID, stepID, interruptName, stepID, payloadJSON, stepID, len(payloadJSON), workflow.StatusInterrupted, parkedNone}, ids...)...,
			)
		}

		// The write leaves a cancelling root's janitor work alone. A step whose claim read the root before the Cancel
		// committed can interrupt after the walk passed: at or under the cutoff, so covered, its prompt waits for its
		// human, and the Resume's claim preempts it. A walk that reaches the prompt after it is raised withdraws it.
		// Neither order lets the step progress, and keeping a walk for it would need the prompt told apart from one
		// that existed at the Cancel.
		ph, ids := inList(lockOrder(chainFlowIDs))
		tx.ExecContext(dbCtx,
			"UPDATE dwarf_flows SET status=?, updated_at=NOW_UTC(), touch=1-touch"+
				" SEEK_FROM(dwarf_flows, 1(flow_id)) WHERE flow_id IN ("+ph+") AND status IN ('"+workflow.StatusRunning+"', '"+workflow.StatusInterrupted+"')",
			append([]any{workflow.StatusInterrupted}, ids...)...,
		)

		// The first plain read of the transaction, and it comes after the flow rows' locks: at REPEATABLE READ, MySQL and
		// MariaDB serve every later plain read from the snapshot this one takes, and a snapshot taken before the lock
		// would hide a name that another branch committed while this one waited for it.
		//
		// Lease fence - on BOTH the generation AND the leaf's own transition. The combined UPDATE above locked
		// and re-parked the whole chain (in PK order, before any flow row - the ordering the comment guards),
		// but its leaf write is conditional on status IN ('running','interrupted'). There are two ways the leaf
		// can fail to be ours, and committing the chain re-park WITHOUT the leaf strands the parent - the ancestor
		// callers are flipped out of parkedSubgraph, so deliverFlowFailureToParent (which needs status='running'
		// AND parked=parkedSubgraph) can no longer reach them:
		//   - a PEER re-claimed the leaf: the combined UPDATE leaves lease_seq untouched, so the re-claim shows up
		//     here as a bumped generation on the leaf;
		//   - lease recovery reset the leaf to `pending`: recovery does NOT bump lease_seq, so the generation
		//     still matches - but the combined UPDATE matched the leaf ZERO rows (pending is not in its status
		//     list), leaving it pending/claimable with no interrupt_done/changes while the chain around it was
		//     re-parked and the chain flows marked interrupted.
		// So require that our UPDATE actually moved the leaf to `interrupted`, not merely that the generation
		// matches. On either failure roll the entire interrupt back (undoing the ancestor re-park) and abandon;
		// the peer that (re-)claims the pending leaf then performs the interrupt in full. The check reads the leaf
		// inside the tx (not a same-table subquery, which MySQL rejects on an UPDATE target) after the lock.
		// The fence read's error check is load-bearing in a way it is nowhere else, because this is the one
		// site that turns a READ into a control decision the caller reports as SUCCESS. A failed chain UPDATE
		// leaves the leaf `running` - EXACTLY what a genuine fence looks like - so a read that returned the
		// pre-UPDATE row instead of the transaction's error would make the fence below trip on a merely-
		// contended write and abandon: a leaf we still own, abandoned with no interrupt, no error and no
		// retry, its flow stuck `running` until the lease lapses (minutes) - permanently if a Resume lands in
		// that window, since the lost branch never marked its caller step interrupted. sequel's QueryRow
		// reports the transaction's error like every other statement method, so the check below catches it and
		// the write is retried. Observed on SQL Server, where two parallel subgraph callers interrupting at once deadlock:
		// moving a step running->interrupted deletes keys from the status-filtered dwarf_steps indexes,
		// so even disjoint row sets cycle. Never let this error go unchecked, and never decide the fence ahead
		// of it.
		var curLeaseSeq int
		var curStatus string
		if serr := tx.QueryRowContext(dbCtx, "SELECT lease_seq, status FROM dwarf_steps WHERE step_id=?", stepID).Scan(&curLeaseSeq, &curStatus); serr != nil {
			return errors.Trace(serr)
		}
		// diagnostics.FaultInterruptStaleWrite forces the generation to look re-granted (as a real zombie would, after a peer
		// re-claimed the leaf), so the fence trips and the WHOLE transaction rolls back - undoing the ancestor
		// re-park - and the worker abandons. The only fence in the engine that rolls back rather than no-ops.
		if e.diags.Seams().IsFault(diagnostics.FaultInterruptStaleWrite) {
			curLeaseSeq = leaseSeq + 1
		}
		if curLeaseSeq != leaseSeq || curStatus != workflow.StatusInterrupted {
			return errLeaseFenced
		}

		// Under the flow row's lock, so of two branches that ask under one name at once the second sees the first.
		var taken int
		if err := tx.QueryRowContext(dbCtx, interruptNameTakenSQL, flowID, interruptName, stepID).Scan(&taken); err != nil {
			return errors.Trace(err)
		}
		if taken != 0 {
			return &permanentError{errors.New("task '%s' interrupted under the name '%s', which another step of the flow has used: an interrupt's name must be unique in its flow, so add what tells them apart, such as the item or the round, or leave the name empty", d.row.taskName, interruptName)}
		}
		// An answer that came first is taken here, in the transaction that would have waited for it, so nobody
		// sees the flow interrupted.
		resumeData, found, err := takeEarlyResume(dbCtx, tx, flowID, interruptName)
		if err != nil {
			return errors.Trace(err)
		}
		if found {
			// The chain above is interrupted and woken again in one transaction, by the routine that knows what a
			// sibling still waiting leaves interrupted. A tree being terminated is no exception: the step's claim
			// preempts it.
			answered = true
			err := e.wakeChain(dbCtx, tx, chain, stepID, leaseSeq, resumeData, "status='"+workflow.StatusInterrupted+"'")
			if errors.Is(err, errResumeLost) {
				return errLeaseFenced // the root closed under a step still running, which only a bug leaves
			}
			return err
		}
		return nil
	})
	err = database.Deadlined(dbCtx, err)
	dbCancel()
	if err != nil {
		// A fence (errLeaseFenced) included: the peer that owns the step re-runs the interrupt, and persist
		// abandons this one quietly, so the caller neither counts nor signals an interrupt that did not land.
		return errors.Trace(err)
	}

	e.metricStateWriteBytes(ctx, "changes", len(changesJSON))
	if interruptPayload.Len() > 0 {
		e.metricStateWriteBytes(ctx, "interrupt_payload", len(payloadJSON))
	}
	if answered {
		e.enqueueStep(ctx, shardNum, stepID)
		return nil
	}
	for _, compositeID := range chainCompositeIDs {
		e.signalStop(ctx, compositeID, workflow.StatusInterrupted)
	}
	return nil
}

// errCallerGone rolls back a subgraph spawn whose caller step is no longer running under this worker's lease -
// terminated, or re-claimed by a peer - so no child is created for it.
var errCallerGone = errors.New("subgraph caller is no longer running")

// errSpawnCancelled rolls back a subgraph spawn whose caller its root's Cancel covers, so no child is created for it.
var errSpawnCancelled = errors.New("subgraph spawn covered by a cancellation")

// dispatchURLOf resolves a task name in the graph to its dispatch URL.
func dispatchURLOf(graph *workflow.Graph, name string) string {
	if name == workflow.End {
		return name
	}
	if u := graph.URLOf(name); u != "" {
		return u
	}
	return name
}
