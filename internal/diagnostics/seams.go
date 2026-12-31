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

package diagnostics

import "strings"

// Join builds the name of a seam that targets one entity, such as a task or a shard: the base name, and then the parts,
// joined with ":". Use it both where the engine consults the seam and in the test that arms it:
//
//	seams.Inject(diagnostics.Join(diagnostics.FaultExecuteTask, "Charge"))
//
// A joined name and the bare one are different seams. Arming one does not arm the other.
//
// Join allocates a string even while the seams are disabled. In production code, call it only after Enabled of the
// seams reported true.
func Join(parts ...string) string {
	return strings.Join(parts, ":")
}

// The faults that a test can arm, with Inject for one matching call or InjectN for several. Each makes one place in the
// engine fail in the way that its comment describes. Where a comment says "joined with", combine the name with that
// entity by [Join]: arming the bare name does nothing there, unless the comment says otherwise. A task's name is its
// name in the graph, and not its URL. The faults whose names end in CommitLost also pass [CheckpointCommitLost], except
// FaultSubgraphSpawnCommitLost.
const (
	// --- Startup and connection pools ---

	// FaultInitRuntime makes Startup fail in its last stage, once the shards are open and this replica has joined the
	// fleet, but before any worker starts.
	FaultInitRuntime = "initRuntime"

	// FaultSlowPoolPush makes one recompute of the connection pools' sizes pass CheckpointPoolPushHeld, after it read
	// which shards it dispatches and before it sets the sizes. It fails nothing by itself: break at the checkpoint to
	// hold that recompute alone.
	FaultSlowPoolPush = "slowPoolPush"

	// --- Host calls ---

	// FaultLoadGraph, joined with a workflow URL, discards a graph that the host loaded and makes the load an error
	// with status 500 instead, for Create and for a subgraph alike. A load that fails by itself does not use it up.
	FaultLoadGraph = "loadGraph"

	// FaultExecuteTask, joined with a task's name, turns a run that succeeded into an error with status 500. The task
	// has already run, so its side effects happened. A run that fails by itself does not use it up.
	FaultExecuteTask = "executeTask"

	// FaultPanicExecuteTask, joined with a task's name, panics in place of the call to the host, as if the host
	// panicked. The task does not run.
	FaultPanicExecuteTask = "panicExecuteTask"

	// --- Dispatch ---

	// FaultDropDoorbell drops one offer of a step that became due to this replica's dispatcher, so the step waits for
	// the next scan of the database.
	FaultDropDoorbell = "dropDoorbell"

	// FaultClaimReadContention makes an attempt to read a step right after its claim fail with lock contention, on
	// MySQL and MariaDB, where that read is a statement of its own. Each attempt uses up one.
	FaultClaimReadContention = "claimReadContention"

	// FaultStateRefsDeadline makes one read of the large state fields that a step's state refers to exceed its
	// database deadline, so the step is handed back for another dispatch.
	FaultStateRefsDeadline = "stateRefsDeadline"

	// FaultProbeLeaseErr makes an attempt of the write that checks whether the database accepts writes return a
	// database error, as during an outage. The engine makes it after a write of a step's outcome failed. Each attempt
	// uses up one.
	FaultProbeLeaseErr = "probeLeaseErr"

	// FaultPanicBatchLeader makes the dispatch that writes the arrivals of several fan-out branches together panic,
	// once it holds the lock over them.
	FaultPanicBatchLeader = "panicBatchLeader"

	// FaultRecoveryResetErr makes the write fail that takes a step back for another run after its execution failed on
	// the database.
	FaultRecoveryResetErr = "recoveryResetErr"

	// --- The step-completion write ---

	// FaultPersistErr, joined with a task's name, makes an attempt of the write that completes a step return a
	// database error that is not lock contention. Each attempt uses up one.
	FaultPersistErr = "persistErr"

	// FaultPersistConnErr, joined with a task's name, makes an attempt of the write that completes a step fail on a
	// lost connection, with an error that sequel.IsConnectionError recognizes. The write does not land. Each attempt
	// uses up one.
	FaultPersistConnErr = "persistConnErr"

	// FaultPersistDeadline, joined with a task's name, makes an attempt of the write that completes a step exceed its
	// database deadline, with an error that database.IsDeadline recognizes. The write does not land. Each attempt uses
	// up one.
	FaultPersistDeadline = "persistDeadline"

	// FaultPersistLandedErr, joined with a task's name, lets an attempt of the write that completes a step land, and
	// then returns a database error that is not lock contention, as when the reply to the write is lost. Each attempt
	// uses up one.
	FaultPersistLandedErr = "persistLandedErr"

	// FaultCompletionContention, joined with a task's name, makes an attempt of the write that completes a step fail
	// with lock contention. Each attempt uses up one.
	FaultCompletionContention = "completionContention"

	// FaultLeaseStaleWrite, joined with a task's name, makes the write that completes a step carry an outdated
	// lease_seq, as that of a worker that lost its lease does, so it changes nothing.
	FaultLeaseStaleWrite = "leaseStaleWrite"

	// FaultRerouteWriteErr, joined with a task's name, makes an attempt of the write that follows the completion of a
	// cancelled step, and sends it to its error handler, return a database error that is not lock contention. Each
	// attempt uses up one.
	FaultRerouteWriteErr = "rerouteWriteErr"

	// FaultRerouteStaleWrite, joined with a task's name, makes the write that follows the completion of a cancelled
	// step, and sends it to its error handler, carry an outdated lease_seq, so it changes nothing.
	FaultRerouteStaleWrite = "rerouteStaleWrite"

	// --- Transitions ---

	// FaultContention, joined with a task's name, makes an attempt of the transaction that moves the flow on after the
	// task's step fail with lock contention, before it writes anything.
	FaultContention = "contention"

	// FaultTransitionCommit, joined with a task's name, makes the transaction that moves the flow on after the task's
	// step fail before it writes anything, with an error that is not retried in place. The step is already completed
	// by then.
	FaultTransitionCommit = "transitionCommit"

	// FaultSkipRefSeed keeps one transition from putting its large state fields in the cache, so the next steps read
	// them from the database.
	FaultSkipRefSeed = "skipRefSeed"

	// FaultRetryRewindErr, joined with a task's name, makes an attempt of the write that starts a step over after
	// flow.Retry return a database error that is not lock contention. Each attempt uses up one.
	FaultRetryRewindErr = "retryRewindErr"

	// --- Interrupts ---

	// FaultInterruptStaleWrite makes the transaction of an interrupt find that another worker has claimed the step
	// since, so it rolls back.
	FaultInterruptStaleWrite = "interruptStaleWrite"

	// FaultInterruptChainWrite makes the statement fail that marks an interrupted step and its callers as interrupted,
	// so the transaction applies nothing, as when a deadlock ends it.
	FaultInterruptChainWrite = "interruptChainWrite"

	// --- Failing and completing a flow ---

	// FaultFailStepErr, joined with a task's name, makes the recording of a step's failure return an error before it
	// writes anything, as if the database were unreachable.
	FaultFailStepErr = "failStepErr"

	// FaultFailFlowFinalState makes the final state of a failing flow impossible to compute, so the flow closes with
	// an empty one.
	FaultFailFlowFinalState = "failFlowFinalState"

	// FaultCompleteFlowCommit makes the transaction that completes a flow fail before it writes anything. The flow's
	// last step is already completed by then.
	FaultCompleteFlowCommit = "completeFlowCommit"

	// FaultDropSignalStop drops one signal that a flow stopped, so an Await returns only once it reads the flow's row.
	// CheckpointFlowStopped is still passed.
	FaultDropSignalStop = "dropSignalStop"

	// --- Subgraphs ---

	// FaultSubgraphSpawnErr, joined with the child's workflow URL, makes the start of a subgraph fail with status 500
	// before its transaction, so the caller's step is not parked and there is no child.
	FaultSubgraphSpawnErr = "subgraphSpawnErr"

	// FaultSubgraphSpawnCommitLost, joined with the child's workflow URL, lets the transaction that starts a subgraph
	// commit, and then reports an error with status 500, as if the reply to the commit were lost.
	FaultSubgraphSpawnCommitLost = "subgraphSpawnCommitLost"

	// FaultSpawnResolveContention, joined with the caller's task name, makes an attempt of the write that hands a
	// caller the error of a subgraph that did not start fail with lock contention. Each attempt uses up one.
	FaultSpawnResolveContention = "spawnResolveContention"

	// FaultHandbackContention, joined with a task's name, makes an attempt of the write that gives back the step of an
	// interrupted call fail with lock contention. Each attempt uses up one.
	FaultHandbackContention = "handbackContention"

	// FaultCompleteSurgraphErr makes an attempt of the write that resumes the parked caller of a completed child
	// return a database error that is not lock contention. The transaction around it rolls back. Each attempt uses up
	// one.
	FaultCompleteSurgraphErr = "completeSurgraphErr"

	// FaultSubgraphReviveLost lets the completion of a child commit without resuming its parked caller, which then
	// waits for crash recovery.
	FaultSubgraphReviveLost = "subgraphReviveLost"

	// FaultDeliverFailureErr lets the failure of a child commit without handing the error to its parked caller, which
	// then waits for crash recovery. Arm the bare name for the next child to fail, or join it with the name of the
	// caller's task to choose the level of a nested subgraph.
	FaultDeliverFailureErr = "deliverFailureErr"

	// --- Cancel, Terminate, Resume and Fork ---

	// FaultTerminateCommit makes the transaction of Terminate fail before it writes anything.
	FaultTerminateCommit = "terminateCommit"

	// FaultExpireTerminate makes the termination of one expired flow fail before it writes anything.
	FaultExpireTerminate = "expireTerminate"

	// FaultResumeCommit makes the transaction of Resume that wakes the interrupted step fail before it writes
	// anything.
	FaultResumeCommit = "resumeCommit"

	// FaultForkCommit makes the transaction of Fork fail before it writes anything.
	FaultForkCommit = "forkCommit"

	// --- Lost replies to a commit ---

	// FaultAdvanceCommitLost, joined with a task's name, lets the transaction that moves the flow on after the task's
	// step commit, and then reports a lost connection, with an error that sequel.IsConnectionError recognizes. Each
	// attempt uses up one.
	FaultAdvanceCommitLost = "advanceCommitLost"

	// FaultArrivalBatchCommitLost, joined with the task's name of the first branch in the batch, lets the transaction
	// that writes the arrivals of several fan-out branches together commit, and then reports a lost connection.
	FaultArrivalBatchCommitLost = "arrivalBatchCommitLost"

	// FaultFanInDirectCommitLost, joined with a task's name, lets the transaction that takes a fan-out source straight
	// to its own fan-in, with no branches, commit, and then reports a lost connection. Each attempt uses up one.
	FaultFanInDirectCommitLost = "fanInDirectCommitLost"

	// FaultCompleteFlowCommitLost, joined with a flow id, lets the transaction that completes the flow commit, and
	// then reports a lost connection. Each attempt uses up one.
	FaultCompleteFlowCommitLost = "completeFlowCommitLost"

	// FaultFailStepCommitLost, joined with a task's name, lets the transaction that fails the task's step commit, with
	// the failure of its flow or the error handed to a parked caller, and then reports a lost connection.
	FaultFailStepCommitLost = "failStepCommitLost"

	// FaultReviveCommitLost, joined with the child's flow id, lets the transaction by which crash recovery hands a
	// completed child's result to its parked caller commit, and then reports a lost connection.
	FaultReviveCommitLost = "reviveCommitLost"

	// FaultDeliverErrorCommitLost, joined with the child's flow id, lets the transaction by which crash recovery hands
	// a closed child's error to its parked caller commit, and then reports a lost connection.
	FaultDeliverErrorCommitLost = "deliverErrorCommitLost"

	// FaultCreateCommitLost, joined with a workflow URL, lets the transaction that inserts a flow and its first step
	// commit, and then reports a lost connection. It applies to Create, Run and a subgraph alike.
	FaultCreateCommitLost = "createCommitLost"

	// FaultResumeCommitLost, joined with the root's flow id, also where the interrupted step is in a subgraph, lets
	// the transaction of Resume commit, and then reports a lost connection.
	FaultResumeCommitLost = "resumeCommitLost"

	// FaultTerminateCommitLost, joined with a flow id, lets a termination commit, and then reports a lost connection.
	// The id is the root's for Terminate, and the topmost flow's for crash recovery that terminates a child left open
	// under a closed parent.
	FaultTerminateCommitLost = "terminateCommitLost"

	// FaultForkCommitLost, joined with the id of the flow that holds the fork's step, lets the transaction of Fork
	// commit, and then reports a lost connection.
	FaultForkCommitLost = "forkCommitLost"

	// CheckpointCommitLost, joined with the name of a fault whose name ends in CommitLost, is passed once that fault
	// has fired, between the commit and the operation learning of the lost connection. Break there to record what the
	// commit left before a retry can touch it. FaultSubgraphSpawnCommitLost does not pass it.
	CheckpointCommitLost = "commitLost"

	// --- Finding due steps ---

	// FaultRefillScanErr makes one scan for a shard's due steps fail without touching the database. The first shard to
	// scan uses it up.
	FaultRefillScanErr = "refillScanErr"

	// FaultRefillFetchErr makes one fetch of the steps chosen from a shard fail without touching the database. The
	// first shard to fetch uses it up.
	FaultRefillFetchErr = "refillFetchErr"

	// --- The backlog gauges ---

	// FaultBacklogQueryErr makes the query behind one shard's backlog metrics fail without touching the database, as
	// when it times out on a deep backlog. The first shard to query uses it up.
	FaultBacklogQueryErr = "backlogQueryErr"

	// --- The peer registry ---

	// FaultPeerReadErr makes a read of a shard's registry of replicas fail, so this replica does not know its peers on
	// that shard. Arm the bare name for the next read of any shard, or join it with the shard's index.
	FaultPeerReadErr = "peerReadErr"

	// FaultPeerBeatErr drops a write by which this replica shows a shard's registry that it is alive, while it goes on
	// running. Arm the bare name for the next such write on any shard, or join it with the shard's index.
	FaultPeerBeatErr = "peerBeatErr"

	// --- Archiving and deletion ---

	// FaultReapSelectErr makes one query for the closed or deleted flows that a janitor job is to remove fail.
	FaultReapSelectErr = "reapSelectErr"

	// FaultReapSizeErr, joined with a root's flow id, makes the read that sizes the root's tree fail.
	FaultReapSizeErr = "reapSizeErr"

	// FaultReapMidTree makes a move to the archive, or a deletion, fail after it deleted steps and before it deletes
	// their flows, so its transaction rolls back. Arm the bare name for the next tree, or join it with a root's flow
	// id.
	FaultReapMidTree = "reapMidTree"

	// FaultReapContention makes an attempt of a move to the archive fail as the victim of a deadlock. Each attempt
	// uses up one.
	FaultReapContention = "reapContention"

	// FaultReapArchiveErr makes a write to the archive fail with an error that is not lock contention, whether a move
	// of whole trees or one chunk of a large tree.
	FaultReapArchiveErr = "reapArchiveErr"

	// FaultReapStageChunk, joined with a root's flow id, makes the copy of one chunk of a large tree to the archive
	// fail before it writes, with the root locked.
	FaultReapStageChunk = "reapStageChunk"

	// FaultReapStageLost, joined with a root's flow id, lets the copy of one chunk of a large tree to the archive
	// commit, and then reports an error, as when the reply is lost.
	FaultReapStageLost = "reapStageLost"

	// FaultJanitorLostResponse, joined with a root's flow id, lets a move to the archive, or one chunk of a deletion,
	// commit, and then reports an error, as when the reply is lost.
	FaultJanitorLostResponse = "janitorLostResponse"

	// FaultArchiveDelete, joined with a root's flow id, makes the deletion of the archived tree fail after its
	// statements ran and before it commits.
	FaultArchiveDelete = "archiveDeleteErr"

	// FaultArchiveMark, joined with a root's flow id, makes the statement of Delete or Purge that marks the archived
	// root for deletion fail before it runs.
	FaultArchiveMark = "archiveMarkErr"

	// FaultArchiveMaintainErr makes one pass over a shard's archive days report an error, after it did its work.
	FaultArchiveMaintainErr = "archiveMaintainErr"

	// FaultJanitorRetentionStamp, joined with a root's flow id, makes the write that marks flows past their retention
	// for deletion fail, with their roots locked.
	FaultJanitorRetentionStamp = "janitorRetentionStamp"

	// FaultJanitorMarkedProbe makes one search of an archive day for the flows marked for deletion fail.
	FaultJanitorMarkedProbe = "janitorMarkedProbe"
)

// The checkpoints that the engine passes, on which a test can wait with Waiter, hold the engine with Break, or count
// with Visits. A comment that says "joined with" gives the entity that [Join] adds to the name: the bare name is not
// passed there, unless the comment says otherwise.
const (
	// --- Flow stops and Await ---

	// CheckpointFlowStopped is passed when a flow has completed, failed, terminated, cancelled or been interrupted.
	// The status is committed by then, so a test can read it right away. Wait on the bare name for the next flow to
	// stop, or join it with a flow key and a status to wait for that flow to reach that status.
	CheckpointFlowStopped = "flowStopped"

	// CheckpointAwaitParked is passed when a call of Await begins to wait for a flow that has not stopped. Wait on it
	// before you stop the flow, to be sure that the test covers an Await that is woken, and not one that finds the
	// flow already stopped. Use the bare name for any flow, or join it with a flow key.
	CheckpointAwaitParked = "awaitParked"

	// CheckpointAwaitReleased, joined with a flow key, is passed when a waiting Await has been woken and is about to
	// read the flow. Break there to let the caller's context end in between.
	CheckpointAwaitReleased = "awaitReleased"

	// --- Running a step ---

	// CheckpointClaimBeforeRead, joined with the shard, the step id and the lease_seq of the claim, is passed on MySQL
	// and MariaDB after a claim committed and before it reads the step.
	CheckpointClaimBeforeRead = "claimBeforeRead"

	// CheckpointClaimRead is passed when a claim has read its step and the step's flow, before anything acts on them.
	// Use the bare name, or join it with the shard and the step id.
	CheckpointClaimRead = "claimRead"

	// CheckpointBeforeCancelRoute is passed after a step that a Cancel covers was completed, before it is sent to its
	// error handler or fails as cancelled.
	CheckpointBeforeCancelRoute = "beforeCancelRoute"

	// CheckpointBeforeTransitionTx is passed after a step was completed, before the transaction that moves its flow
	// on. Use the bare name, or join it with the shard and the step id.
	CheckpointBeforeTransitionTx = "beforeTransitionTx"

	// CheckpointBeforeRetryRewind is passed before the write that starts a step over after flow.Retry. Use the bare
	// name, or join it with the shard and the step id.
	CheckpointBeforeRetryRewind = "beforeRetryRewind"

	// CheckpointBeforeRedeliverRewind is passed before the write that schedules a step again after flow.Redeliver.
	CheckpointBeforeRedeliverRewind = "beforeRedeliverRewind"

	// CheckpointBeforeInterruptTx is passed after an interrupt found the callers of its flow, before its transaction.
	// Use the bare name, or join it with the shard and the step id.
	CheckpointBeforeInterruptTx = "beforeInterruptTx"

	// CheckpointBeforeCompleteFlowWrite is passed before the transaction that completes a flow. The flow's last step
	// is already completed by then.
	CheckpointBeforeCompleteFlowWrite = "beforeCompleteFlowWrite"

	// CheckpointBeforeRecoveryReset is passed before the write that takes a step back for another run after its
	// execution failed on the database.
	CheckpointBeforeRecoveryReset = "beforeRecoveryReset"

	// CheckpointClaimedDispatchDone is passed when a worker is done with a step that it claimed, whatever the outcome.
	// Use the bare name, or join it with the shard and the step id.
	CheckpointClaimedDispatchDone = "claimedDispatchDone"

	// CheckpointTaskRegistered is passed just before the call to the host, from when on an interruption cancels that
	// call. Use the bare name, or join it with the shard and the step id.
	CheckpointTaskRegistered = "taskRegistered"

	// CheckpointBeforeHandback is passed before the step of an interrupted call is given back. Use the bare name, or
	// join it with the shard and the step id.
	CheckpointBeforeHandback = "beforeHandback"

	// --- Counters ---

	// CheckpointFlowRowWrite, joined with a flow id, counts how often the transaction that moves the flow on locks the
	// flow's row. Read it with Visits, to show that a fan-out branch that is not the last to arrive takes no such
	// lock. The count covers the flow's whole life, so compare two readings. A retry of the transaction counts again.
	CheckpointFlowRowWrite = "flowRowWrite"

	// CheckpointGraphRead counts how often a step read its flow's graph from the database, because it was not cached.
	// Read it with Visits.
	CheckpointGraphRead = "graphRead"

	// CheckpointFlowSelfFixup counts how often a new root flow needed an UPDATE after its INSERT to store its own id,
	// which is on every database but PostgreSQL. Read it with Visits.
	CheckpointFlowSelfFixup = "flowSelfFixup"

	// --- Subgraphs ---

	// CheckpointBeforeSubgraphSpawn is passed before the transaction that parks the caller of a subgraph and creates
	// the child.
	CheckpointBeforeSubgraphSpawn = "beforeSubgraphSpawn"

	// CheckpointSubgraphSpawnParked is passed inside the transaction that starts a subgraph, after it parked the
	// caller and before it inserts the child.
	CheckpointSubgraphSpawnParked = "subgraphSpawnParked"

	// CheckpointSubgraphSpawnAbandoned is passed when the start of a subgraph rolled back because its caller's step is
	// no longer running.
	CheckpointSubgraphSpawnAbandoned = "subgraphSpawnAbandoned"

	// CheckpointBeforeSpawnResolve is passed before a caller is handed the error of a subgraph that did not start.
	CheckpointBeforeSpawnResolve = "beforeSpawnResolve"

	// CheckpointBeforeCallerRevive is passed inside the transaction that completes a child, after it wrote the child's
	// flow and before it resumes the caller. On SQLite a break there holds the database's write lock, so make no
	// database call until you release it.
	CheckpointBeforeCallerRevive = "beforeCallerRevive"

	// CheckpointCallerRevived is passed after the completion of a child committed and resumed its caller, before the
	// caller's step is offered to the dispatcher.
	CheckpointCallerRevived = "callerRevived"

	// CheckpointBeforeFailureDelivery is passed inside the transaction that closes a failed or cancelled child, after
	// it wrote the child's flow and before it hands the error to the caller. On SQLite a break there holds the
	// database's write lock, so make no database call until you release it.
	CheckpointBeforeFailureDelivery = "beforeFailureDelivery"

	// CheckpointLossRootRead is passed inside the transaction that closes a failed or cancelled flow, after it read
	// whether the flow's root was cancelled or terminated and before it writes the flow's status.
	CheckpointLossRootRead = "lossRootRead"

	// --- Resume, Cancel, Terminate, Fork, Continue and Delete ---

	// CheckpointResumeBeforeStore is passed when Resume found no interrupt that waits under its name, before it stores
	// the answer for later.
	CheckpointResumeBeforeStore = "resumeBeforeStore"

	// CheckpointResumeLeafSelected is passed when Resume has found the interrupted step, before it reads the step's
	// callers.
	CheckpointResumeLeafSelected = "resumeLeafSelected"

	// CheckpointResumeBeforeFlowWrite is passed before the transaction by which Resume wakes the interrupted step.
	CheckpointResumeBeforeFlowWrite = "resumeBeforeFlowWrite"

	// CheckpointCancelBeforeWatermark is passed when Cancel has read that the root is open, before its transaction.
	CheckpointCancelBeforeWatermark = "cancelBeforeWatermark"

	// CheckpointTerminateAfterScan is passed when crash recovery that terminates a child left open under a closed
	// parent has found the flows beneath the child, before its transaction. Terminate itself does not pass it.
	CheckpointTerminateAfterScan = "terminateAfterScan"

	// CheckpointTerminateAfterStepsLocked is passed inside the transaction by which crash recovery terminates a child
	// left open under a closed parent, after it terminated the steps and before it locks the flows. Terminate itself
	// does not pass it.
	CheckpointTerminateAfterStepsLocked = "terminateAfterStepsLocked"

	// CheckpointTerminateAfterRescan is passed inside the transaction by which crash recovery terminates a child left
	// open under a closed parent, after it looked for children that started since the first search. Terminate itself
	// does not pass it.
	CheckpointTerminateAfterRescan = "terminateAfterRescan"

	// CheckpointForkBeforeClone is passed when Fork has checked its arguments, before its first transaction.
	CheckpointForkBeforeClone = "forkBeforeClone"

	// CheckpointForkRootLocked is passed inside the transaction of Fork, after it locked the source's root and before
	// it reads the source.
	CheckpointForkRootLocked = "forkRootLocked"

	// CheckpointForkPublished is passed when Fork finds that its source, still in the live tables, has been archived,
	// before it looks in the archive.
	CheckpointForkPublished = "forkPublished"

	// CheckpointContinuePublished is passed when Continue finds that its source, still in the live tables, has been
	// archived, before it looks in the archive.
	CheckpointContinuePublished = "continuePublished"

	// CheckpointBeforeDeleteStamp is passed when Delete has read that the root is closed, before it acts on that.
	CheckpointBeforeDeleteStamp = "beforeDeleteStamp"

	// --- Reads ---

	// CheckpointFingerprintFlowRead is passed when Fingerprint has read the flow, before it reads the steps. A read of
	// the archive passes it too.
	CheckpointFingerprintFlowRead = "fingerprintFlowRead"

	// CheckpointHistoryFlowRead is passed when History has read the flow, before it reads the steps and subgraphs. A
	// read of the archive passes it too.
	CheckpointHistoryFlowRead = "historyFlowRead"

	// CheckpointListClosedPage is passed when ListClosed has read a page of a shard, before it reads the rest of the
	// flows with the page's last archive time.
	CheckpointListClosedPage = "listClosedPage"

	// CheckpointPurgeBeforeDrop is passed when PurgeBefore has asked every shard for its day, before any shard drops one.
	CheckpointPurgeBeforeDrop = "purgeBeforeDrop"

	// CheckpointInterruptsSelected is passed when Interrupts has found the waiting steps, before it reads their
	// prompts.
	CheckpointInterruptsSelected = "interruptsSelected"

	// CheckpointStepRead is passed when Step has read the step, before it reads its large state fields and its
	// neighbors. A read of the archive passes it too.
	CheckpointStepRead = "stepRead"

	// --- Crash recovery ---

	// CheckpointLeaseRecoverySelected is passed when crash recovery has found running steps whose lease expired or
	// whose replica may be gone, before it takes any back. A pass that finds none does not pass it.
	CheckpointLeaseRecoverySelected = "leaseRecoverySelected"

	// CheckpointWedgeSweepSelected is passed when crash recovery has found parked callers without an open child,
	// before it reads the child of each. A pass that finds none does not pass it.
	CheckpointWedgeSweepSelected = "wedgeSweepSelected"

	// CheckpointRecoveryPassDone, joined with the name of a recovery job and the shard, is passed at the end of each
	// pass of the job, also of one that failed or was cancelled.
	CheckpointRecoveryPassDone = "recoveryPassDone"

	// --- Startup and connection pools ---

	// CheckpointRuntimeStarted is passed inside Startup, when the engine accepts operations but no worker has started.
	CheckpointRuntimeStarted = "runtimeStarted"

	// CheckpointBeforeLaunch is passed inside Startup, when the shards are open, before Startup checks for the last
	// time whether Shutdown was called.
	CheckpointBeforeLaunch = "beforeLaunch"

	// CheckpointPoolPushHeld is passed by a recompute of the connection pools' sizes, after it read which shards it
	// dispatches and before it sets the sizes. Only a recompute that FaultSlowPoolPush picks passes it, and it holds
	// the lock that every other recompute waits for.
	CheckpointPoolPushHeld = "poolPushHeld"

	// --- Finding due steps ---

	// CheckpointRefillCycleDone is passed when a shard's cached steps have been replaced by the ones just chosen. Use
	// the bare name for any shard, or join it with a shard's index. Until it is passed, a shard's cache can hold a step
	// that was added as it became due, so a test of the order in which steps run must first wait for it on every shard,
	// and not for an amount of time.
	CheckpointRefillCycleDone = "refillCycleDone"

	// CheckpointRefillTallyDone is passed when a scan for a shard's due steps succeeded. Use the bare name for any
	// shard, or join it with a shard's index.
	CheckpointRefillTallyDone = "refillTallyDone"

	// CheckpointRefillStole is passed when this replica fetched steps from another replica's part of a shard. Use the
	// bare name for any shard, or join it with a shard's index.
	CheckpointRefillStole = "refillStole"

	// CheckpointRefillTallyBegin is passed before each scan for a shard's due steps, by a replica that dispatches the
	// shard. Use the bare name for any shard, or join it with a shard's index.
	CheckpointRefillTallyBegin = "refillTallyBegin"

	// CheckpointRefillSupplyBegin is passed before each choice and fetch of a shard's due steps, by a replica that
	// dispatches the shard. Use the bare name for any shard, or join it with a shard's index.
	CheckpointRefillSupplyBegin = "refillSupplyBegin"

	// --- The peer registry ---

	// CheckpointPeerPass, joined with a shard's index, is passed at the start of each pass over the shard's registry
	// of replicas, which writes this replica's row and reads all. Passes do not overlap, so once a test has counted
	// two more, a whole pass has run since it began to count, even if its read failed.
	CheckpointPeerPass = "peerPass"

	// --- Archiving and deletion ---

	// CheckpointReapBatchLocked is passed inside the transaction of a move to the archive or of a deletion of whole
	// trees, after it locked the roots.
	CheckpointReapBatchLocked = "reapBatchLocked"

	// CheckpointReapDeleted is passed inside the transaction of a move to the archive or of a deletion, after its
	// statements ran and before it commits.
	CheckpointReapDeleted = "reapDeleted"

	// CheckpointReapBeforeRootDelete is passed inside the last transaction of a deletion in chunks, before it checks
	// that the tree is empty and deletes the root.
	CheckpointReapBeforeRootDelete = "reapBeforeRootDelete"

	// CheckpointReapChunkDone is passed when one chunk of a deletion in chunks has committed.
	CheckpointReapChunkDone = "reapChunkDone"

	// CheckpointReapStageChunkDone is passed when a chunk of a large tree has been copied to the archive, or the
	// finished copy has been published there, and committed.
	CheckpointReapStageChunkDone = "reapStageChunkDone"

	// CheckpointReapArchiveDeleted is passed when a transaction that deletes archived trees has committed.
	CheckpointReapArchiveDeleted = "reapArchiveDeleted"

	// CheckpointArchivePassDone is passed when this replica has read which archive days exist on the shards that it
	// does not dispatch.
	CheckpointArchivePassDone = "archivePassDone"

	// CheckpointArchiveMaintained is passed at the end of each pass that makes and drops a shard's archive days, also
	// of one that failed.
	CheckpointArchiveMaintained = "archiveMaintained"

	// CheckpointJanitorBatchTurn is passed when a janitor job may use the database for its next batch, before the
	// batch's first statement. Use the bare name for any job, or join it with a job's name.
	CheckpointJanitorBatchTurn = "janitorBatchTurn"

	// CheckpointJanitorFailed marks job failures reported through this seam, including repeated failures
	// that exceed the log limit. A stop does not fire it.
	CheckpointJanitorFailed = "janitorFailed"
)

// VariablePoolIdle, joined with a shard's index, records how many idle connections the engine chose to keep open to the
// shard, as an int. Read it with Capture. It is recorded each time the engine sets the size of the shard's pool, and is
// the chosen number, before a test engine's limit on connections reduces it.
const VariablePoolIdle = "poolIdle"

// VariableLockOrder, joined with "terminate", records the flow ids that the last termination of an orphaned subgraph by
// crash recovery locked, in the order in which it locked them, as a slice of any that holds ints. Read it with Capture.
const VariableLockOrder = "lockOrder"
