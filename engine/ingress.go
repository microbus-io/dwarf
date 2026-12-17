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
	"net/http"
	"sync/atomic"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/errors"
)

// errIngressShutdown is the cause closeIngress cancels an admitted call's context with, which is how release tells
// that cancellation from the caller's own.
var errIngressShutdown = errors.New("engine is shutting down")

// ingressCall is what an admitted call's work reports to its release, through the call's context: the outcomes a
// retry could repeat. Whether the shard's deadline cut the call short is the error's to say (opDeadline,
// database.IsShardDeadline), since only the error knows which call failed.
type ingressCall struct {
	// uncertain is set when the shard's deadline ended the commit of a transaction a retry would not repeat
	// harmlessly - one that creates a flow, or a Resume's (noteUncertainCommit): it may have landed.
	uncertain atomic.Bool
	// created is set once Run's flow exists (noteCreated): a deadline in its wait leaves a flow a retry would make
	// again.
	created atomic.Bool
}

// ingressCallKey carries an admitted call's ingressCall.
type ingressCallKey struct{}

// noteUncertainCommit records on ctx's admitted call that a transaction a retry would not repeat harmlessly - one that
// creates a flow, or a Resume's - failed after its work was done, at its commit, with the shard's deadline the cause:
// the commit may have landed. reachedCommit is whether the transaction's closure ran to its end with its context alive;
// a context already ended there means database/sql refuses the COMMIT, a confirmed rollback, as is its ErrTxDone. A ctx
// with no admitted call, the dispatch path's, records nothing.
func noteUncertainCommit(ctx context.Context, err error, reachedCommit bool) {
	if err == nil || !reachedCommit || !database.IsShardDeadline(err) || errors.Is(err, sql.ErrTxDone) {
		return
	}
	if call, ok := ctx.Value(ingressCallKey{}).(*ingressCall); ok {
		call.uncertain.Store(true)
	}
}

// noteCreated records on ctx's admitted call that its flow exists, so a deadline in the wait that follows - Run's - is
// not answered as a call a retry repeats.
func noteCreated(ctx context.Context) {
	if call, ok := ctx.Value(ingressCallKey{}).(*ingressCall); ok {
		call.created.Store(true)
	}
}

// repeatable reports whether a retry of the call could do its work twice: its commit may have landed, or its flow
// exists.
func (c *ingressCall) repeatable() bool {
	return c.uncertain.Load() || c.created.Load()
}

// deadlineErr is the error an admitted call answers when one of the shard's deadlines cut its work short while the
// caller was still waiting: a 503, which a caller retries - the work did not land, or repeating it changes nothing -
// or a 504 when a retry could do it twice: a commit that may have landed (noteUncertainCommit), or Run's flow,
// which exists and is awaited by its key (noteCreated).
func (c *ingressCall) deadlineErr(err error) error {
	switch {
	case c.created.Load():
		return errors.New("the flow was created, and the database did not answer the wait in time; await its key: %w", err, http.StatusGatewayTimeout)
	case c.uncertain.Load():
		return errors.New("the database did not confirm the commit in time; it may have landed: %w", err, http.StatusGatewayTimeout)
	}
	return errors.New("the database did not finish the call in time: %w", err, http.StatusServiceUnavailable)
}

// admitIngress admits one call to an exported operation, or refuses it with a 503 when the engine is not running -
// never started, or shut down. The call runs on ingressCtx, which Shutdown cancels, and defers release over its named
// error result. op names the call in dwarf_ingress_operations; an empty op records nothing.
//
// The check and the count-in share ingressMu with closeIngress. Checked outside it, a call could pass the check while
// closeIngress finds nothing in flight, and run on against closing shards.
func (e *Engine) admitIngress(ctx context.Context, op string) (ingressCtx context.Context, release func(opErr *error), err error) {
	ingressCtx, cancel := context.WithCancelCause(ctx)
	e.ingressMu.Lock()
	// A call arriving once Shutdown has been called is refused at once, as one after the stop: started stays true until
	// the stop reaches closeIngress, which ends the calls admitted before.
	if !e.started.Load() || e.stopRequested.Load() {
		e.ingressMu.Unlock()
		cancel(nil)
		return nil, nil, errors.New("engine is not started", http.StatusServiceUnavailable)
	}
	id := e.ingressNext
	e.ingressNext++
	e.ingress[id] = cancel
	e.ingressMu.Unlock()
	call := &ingressCall{}
	ingressCtx = context.WithValue(ingressCtx, ingressCallKey{}, call)
	release = func(opErr *error) {
		// Counted out in a defer, so a panic in the host's meter cannot leave Shutdown waiting for the call forever.
		defer func() {
			e.ingressMu.Lock()
			delete(e.ingress, id)
			if len(e.ingress) == 0 {
				e.ingressDrained.Broadcast()
			}
			e.ingressMu.Unlock()
			cancel(nil)
		}()
		if *opErr != nil {
			// The shard's deadline cut the failed call short while the caller was still waiting. A 504 it established - a
			// retry could do the work twice - stands over a Shutdown that cancelled the call after, whose 503 would
			// invite that retry.
			deadline := ctx.Err() == nil && database.IsShardDeadline(*opErr)
			if shutErr := shutdownErr(ingressCtx); shutErr != nil && !(deadline && call.repeatable()) {
				*opErr = shutErr
			} else if deadline {
				*opErr = call.deadlineErr(*opErr)
			}
		}
		// Before the call counts out: past that, a Startup may be assigning e.metrics.
		if op != "" {
			e.metricIngressOperation(ctx, op, opErr)
		}
	}
	return ingressCtx, release, nil
}

// closeIngress stops admitting calls, cancels every call admitted, and waits for each to return. It reports whether it
// stopped a running engine.
func (e *Engine) closeIngress() bool {
	e.ingressMu.Lock()
	if !e.started.CompareAndSwap(true, false) {
		e.ingressMu.Unlock()
		return false
	}
	cancels := make([]context.CancelCauseFunc, 0, len(e.ingress))
	for _, cancel := range e.ingress {
		cancels = append(cancels, cancel)
	}
	e.ingressMu.Unlock()
	// Outside the lock: a cancel detaches the call's context from the caller's, which runs the caller's own context
	// code when it is not a standard one - code that may call the engine.
	for _, cancel := range cancels {
		cancel(errIngressShutdown)
	}
	e.ingressMu.Lock()
	for len(e.ingress) > 0 {
		e.ingressDrained.Wait()
	}
	e.ingressMu.Unlock()
	return true
}

// shutdownErr is the 503 a call answers when Shutdown ended it, and nil when ctx was not ended by Shutdown. It reads
// the context's cause, not the call's error: what a cancelled statement or wait returns varies.
func shutdownErr(ctx context.Context) error {
	if !errors.Is(context.Cause(ctx), errIngressShutdown) {
		return nil
	}
	return errors.New("engine is shutting down", http.StatusServiceUnavailable)
}
