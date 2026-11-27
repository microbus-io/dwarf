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
	"log/slog"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/dwarf/internal/enginetest"
	"github.com/microbus-io/dwarf/internal/janitor"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/testarossa"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// recoveredCount reads dwarf_steps_recovered from the reader the engine's meter provider writes to.
func recoveredCount(t *testing.T, reader *sdkmetric.ManualReader) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	n, _ := sumCounter(rm, "dwarf_steps_recovered", "", "")
	return n
}

// TestLeaseRecovery_StepCompletedBetweenSelectAndResetIsLeftAlone pins that lease recovery's by-id reset repeats
// the expired predicate. A step it selected can complete before the reset runs; without the predicate the reset
// turns that completed step back to pending, so the flow advances twice and the task runs again.
func TestLeaseRecovery_StepCompletedBetweenSelectAndResetIsLeftAlone(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	var aCalls, bCalls atomic.Int32
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	mux := hosts.NewMux()
	g := workflow.NewGraph("LeaseGap")
	g.SetURL("A", "leasegap/a")
	g.SetURL("B", "leasegap/b")
	g.AddTransition("A", "B")
	g.AddTransition("B", workflow.End)
	mux.HandleGraph("leasegap/g", g)
	mux.HandleTask("leasegap/a", func(ctx context.Context, f *workflow.Flow) error {
		aCalls.Add(1)
		started <- struct{}{}
		<-release
		return nil
	})
	mux.HandleTask("leasegap/b", func(ctx context.Context, f *workflow.Flow) error { bCalls.Add(1); return nil })
	reader := sdkmetric.NewManualReader()

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	e.SetHost(mux)
	assert.NoError(e.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	assert.Must(assert.NoError(e.Startup(t.Context())))

	fk, err := e.Create(ctx, "leasegap/g", nil, nil)
	assert.NoError(err)
	select {
	case <-started:
	case <-time.After(15 * time.Second * enginetest.TimeoutScale()):
		t.Fatal("A never started")
	}
	shard, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.NoError(err)
	sh, err := e.db.Shard(shard)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	var aStepID int
	assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name='A'", flowID).Scan(&aStepID))
	_, err = db.ExecContext(ctx, "UPDATE dwarf_steps SET lease_expires=DATE_ADD_MILLIS(NOW_UTC(), -60000) WHERE step_id=?", aStepID)
	assert.NoError(err)

	// Hold the sweep after it has selected A, then let A complete and the flow finish in the gap.
	e.diags.Seams().Break(diagnostics.CheckpointLeaseRecoverySelected)
	swept := make(chan struct{})
	go func() {
		defer close(swept)
		e.recoverLeases(ctx)
	}()
	assert.True(e.diags.Seams().WaitTimeout(ctx, diagnostics.CheckpointLeaseRecoverySelected, 15*time.Second), "the sweep never selected A")
	unblock()
	out, err := enginetest.BoundedAwait(t, e, fk)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}
	e.diags.Seams().Resume(diagnostics.CheckpointLeaseRecoverySelected)
	<-swept

	var aStatus string
	assert.NoError(db.QueryRowContext(ctx, "SELECT status FROM dwarf_steps WHERE step_id=?", aStepID).Scan(&aStatus))
	assert.Equal(workflow.StatusCompleted, aStatus, "the reset rewound a step that completed after the sweep selected it")
	assert.Equal(int64(0), recoveredCount(t, reader))
	assert.Equal(int32(1), aCalls.Load())
	assert.Equal(int32(1), bCalls.Load())
}

// TestLeaseRecovery_RecoversAStepNeitherWriteCouldRecord pins the path the persist classifier leaves to lease
// recovery: the outcome write fails, and so does the clean failure write, as when the database is unreachable.
// The step must stay running under its lease, recording nothing, until the lease lapses and the sweep resets it;
// then the task runs again and the flow completes.
func TestLeaseRecovery_RecoversAStepNeitherWriteCouldRecord(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	var aCalls atomic.Int32
	mux := hosts.NewMux()
	g := workflow.NewGraph("LeaseUnwritable")
	g.SetURL("A", "leaseunwritable/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph("leaseunwritable/g", g)
	mux.HandleTask("leaseunwritable/a", func(ctx context.Context, f *workflow.Flow) error { aCalls.Add(1); return nil })
	reader := sdkmetric.NewManualReader()

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	e.setClaimsTrackerEnabled(false)
	e.SetHost(mux)
	e.persistBackoff = shortPersistBackoff
	assert.NoError(e.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	assert.Must(assert.NoError(e.Startup(t.Context())))
	e.diags.Seams().InjectN(diagnostics.Join(diagnostics.FaultPersistErr, "A"), math.MaxInt)
	e.diags.Seams().Inject(diagnostics.Join(diagnostics.FaultFailStepErr, "A"))

	fk, err := e.Create(ctx, "leaseunwritable/g", nil, nil)
	assert.NoError(err)
	shard, _, flowID, _, err := keys.ParseFlowKey(fk)
	assert.NoError(err)
	sh, err := e.db.Shard(shard)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	var aStepID int
	assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name='A'", flowID).Scan(&aStepID))
	enginetest.AwaitVisitCount(t, e.diags.Seams(), 1, 15*time.Second,
		diagnostics.Join(diagnostics.CheckpointClaimedDispatchDone, strconv.Itoa(shard), strconv.Itoa(aStepID)))

	held := enginetest.CountRows(t, e, shard, "SELECT COUNT(*) FROM dwarf_steps WHERE step_id=? AND status='"+
		workflow.StatusRunning+"' AND lease_expires>NOW_UTC()", aStepID)
	assert.Equal(1, held, "with neither write landing, the step must stay running under its lease")
	assert.Equal(int32(1), aCalls.Load())

	// The database is back: let the lease lapse and sweep.
	e.diags.Seams().Withdraw(diagnostics.Join(diagnostics.FaultPersistErr, "A"))
	_, err = db.ExecContext(ctx, "UPDATE dwarf_steps SET lease_expires=DATE_ADD_MILLIS(NOW_UTC(), -60000) WHERE step_id=?", aStepID)
	assert.NoError(err)
	e.recoverLeases(ctx)
	assert.Equal(int64(1), recoveredCount(t, reader))

	out, err := enginetest.BoundedAwait(t, e, fk)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}
	assert.Equal(int32(2), aCalls.Load(), "from the database's view the first run never happened, so the task runs again")
}

// TestLeaseRecovery_ResetsPastOneBatch pins that lease recovery resets every expired step when they span more
// than one reset batch, and counts each one.
func TestLeaseRecovery_ResetsPastOneBatch(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	const flows = 5
	started := make(chan struct{}, 2*flows)
	release := make(chan struct{})
	mux := hosts.NewMux()
	g := workflow.NewGraph("LeaseBatch")
	g.SetURL("A", "leasebatch/a")
	g.AddTransition("A", workflow.End)
	mux.HandleGraph("leasebatch/g", g)
	mux.HandleTask("leasebatch/a", func(ctx context.Context, f *workflow.Flow) error {
		started <- struct{}{}
		<-release
		return nil
	})
	reader := sdkmetric.NewManualReader()

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	e.SetHost(mux)
	e.leaseRecoveryBatch = 2 // three batches for five steps
	assert.NoError(e.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	assert.Must(assert.NoError(e.Startup(t.Context())))

	var fks []string
	for range flows {
		fk, err := e.Create(ctx, "leasebatch/g", nil, nil)
		assert.NoError(err)
		fks = append(fks, fk)
	}
	for range flows {
		select {
		case <-started:
		case <-time.After(15 * time.Second * enginetest.TimeoutScale()):
			t.Fatal("a step never started")
		}
	}
	shard, _, _, _, err := keys.ParseFlowKey(fks[0])
	assert.NoError(err)
	sh, err := e.db.Shard(shard)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	res, err := db.ExecContext(ctx, "UPDATE dwarf_steps SET lease_expires=DATE_ADD_MILLIS(NOW_UTC(), -60000) WHERE status='"+workflow.StatusRunning+"'")
	assert.NoError(err)
	if n, _ := res.RowsAffected(); !assert.Equal(int64(flows), n) {
		return
	}

	e.recoverLeases(ctx)
	assert.Equal(int64(flows), recoveredCount(t, reader), "every expired step is reset and counted, across batches")

	unblock()
	for _, fk := range fks {
		out, err := enginetest.BoundedAwait(t, e, fk)
		if assert.NoError(err) {
			assert.Equal(workflow.StatusCompleted, out.Status)
		}
	}
}

// warnLog records the warnings and errors an engine logs, each with its attributes as text.
type warnLog struct {
	mu      sync.Mutex
	records []loggedRecord
}

type loggedRecord struct {
	msg   string
	attrs map[string]string
}

func (l *warnLog) Enabled(_ context.Context, level slog.Level) bool { return level >= slog.LevelWarn }
func (l *warnLog) WithAttrs([]slog.Attr) slog.Handler                { return l }
func (l *warnLog) WithGroup(string) slog.Handler                     { return l }
func (l *warnLog) Handle(_ context.Context, r slog.Record) error {
	rec := loggedRecord{msg: r.Message, attrs: map[string]string{}}
	r.Attrs(func(a slog.Attr) bool {
		rec.attrs[a.Key] = a.Value.String()
		return true
	})
	l.mu.Lock()
	l.records = append(l.records, rec)
	l.mu.Unlock()
	return nil
}

// logged returns the records whose message starts with prefix.
func (l *warnLog) logged(prefix string) []loggedRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []loggedRecord
	for _, r := range l.records {
		if strings.HasPrefix(r.msg, prefix) {
			out = append(out, r)
		}
	}
	return out
}

// TestRecovery_CountsByReasonAndNamesTheStep pins what an operator has to go on after a crash. dwarf_steps_recovered
// counts a lease recovery and a replayed transition apart, by reason and shard, and carries no task name; lease
// recovery logs each step it takes back by its task name and its flow's correlation id, never the flow key.
func TestRecovery_CountsByReasonAndNamesTheStep(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := context.Background()

	var holdRuns, aRuns atomic.Int32
	holdStarted, aStarted := make(chan struct{}, 1), make(chan struct{}, 1)
	holdRelease, aRelease := make(chan struct{}), make(chan struct{})
	mux := hosts.NewMux()
	lease := workflow.NewGraph("RecoverLease")
	lease.SetURL("Hold", "recoverreason/hold")
	lease.AddTransition("Hold", workflow.End)
	mux.HandleGraph("recoverreason/lease", lease)
	mux.HandleTask("recoverreason/hold", func(ctx context.Context, f *workflow.Flow) error {
		if holdRuns.Add(1) == 1 {
			holdStarted <- struct{}{}
			<-holdRelease
		}
		return nil
	})
	strand := workflow.NewGraph("RecoverStrand")
	strand.SetURL("A", "recoverreason/a")
	strand.SetURL("B", "recoverreason/b")
	strand.AddTransition("A", "B")
	strand.AddTransition("B", workflow.End)
	mux.HandleGraph("recoverreason/strand", strand)
	mux.HandleTask("recoverreason/a", func(ctx context.Context, f *workflow.Flow) error {
		if aRuns.Add(1) == 1 {
			aStarted <- struct{}{}
			<-aRelease
		}
		return nil
	})
	mux.HandleTask("recoverreason/b", func(ctx context.Context, f *workflow.Flow) error { return nil })
	reader := sdkmetric.NewManualReader()
	log := &warnLog{}

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(ctx)
	releaseHold, releaseA := sync.OnceFunc(func() { close(holdRelease) }), sync.OnceFunc(func() { close(aRelease) })
	defer releaseHold()
	defer releaseA()
	e.SetHost(mux)
	assert.NoError(e.SetLogger(slog.New(log)))
	assert.NoError(e.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	assert.Must(assert.NoError(e.Startup(t.Context())))
	recovered := func(key, value string) int64 {
		var rm metricdata.ResourceMetrics
		assert.Must(assert.NoError(reader.Collect(ctx, &rm)))
		n, _ := sumCounter(rm, "dwarf_steps_recovered", key, value)
		return n
	}
	started := func(ch chan struct{}, name string) {
		select {
		case <-ch:
		case <-time.After(15 * time.Second * enginetest.TimeoutScale()):
			t.Fatalf("%s never started", name)
		}
	}

	// A step whose lease lapsed while its task ran.
	fk, err := e.Create(ctx, "recoverreason/lease", nil, nil)
	assert.Must(assert.NoError(err))
	started(holdStarted, "Hold")
	shard, hour, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	sh, err := e.db.Shard(shard)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	var holdStepID int
	assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name='Hold'", flowID).Scan(&holdStepID))
	_, err = db.ExecContext(ctx, "UPDATE dwarf_steps SET lease_expires=DATE_ADD_MILLIS(NOW_UTC(), -60000) WHERE step_id=?", holdStepID)
	assert.NoError(err)
	e.recoverLeases(ctx)

	assert.Equal(int64(1), recovered("reason", janitor.JobLeaseRecovery))
	assert.Equal(int64(1), recovered("shard", strconv.Itoa(shard)))
	assert.Zero(recovered("task_name", "Hold"))
	if lines := log.logged("Lease recovery: "); assert.Len(lines, 1) {
		assert.Equal("Hold", lines[0].attrs["task"])
		assert.Equal(strconv.Itoa(holdStepID), lines[0].attrs["step"])
		assert.Equal(keys.CorrelationID(shard, hour, flowID), lines[0].attrs["flow"])
	}
	releaseHold()
	out, err := enginetest.BoundedAwait(t, e, fk)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}

	// A step that completed and lost its transition: the worker is held in A while the test writes the completion a
	// dying worker would have, and moves the generation so the worker's own writes are fenced off.
	fk2, err := e.Create(ctx, "recoverreason/strand", nil, nil)
	assert.Must(assert.NoError(err))
	started(aStarted, "A")
	_, _, flowID2, _, err := keys.ParseFlowKey(fk2)
	assert.Must(assert.NoError(err))
	var aStepID int
	assert.NoError(db.QueryRowContext(ctx, "SELECT step_id FROM dwarf_steps WHERE flow_id=? AND task_name='A'", flowID2).Scan(&aStepID))
	_, err = db.ExecContext(ctx,
		"UPDATE dwarf_steps SET status='"+workflow.StatusCompleted+"', changes=?, advancing=1, lease_seq=lease_seq+1,"+
			" lease_expires=DATE_ADD_MILLIS(NOW_UTC(), -60000), updated_at=NOW_UTC() WHERE step_id=?", []byte(`{}`), aStepID)
	assert.NoError(err)
	aDone := diagnostics.Join(diagnostics.CheckpointClaimedDispatchDone, strconv.Itoa(shard), strconv.Itoa(aStepID))
	aDoneBase := e.diags.Seams().Visits(aDone)
	releaseA()
	enginetest.AwaitVisitCount(t, e.diags.Seams(), aDoneBase+1, 15*time.Second, aDone)
	assert.NoError(e.recoverOrphanedFlows(ctx, db, shard))

	assert.Equal(int64(1), recovered("reason", janitor.JobOrphanRepair))
	assert.Equal(int64(1), recovered("reason", janitor.JobLeaseRecovery))
	assert.Equal(int64(2), recovered("shard", strconv.Itoa(shard)))
	out, err = enginetest.BoundedAwait(t, e, fk2)
	if assert.NoError(err) {
		assert.Equal(workflow.StatusCompleted, out.Status)
	}
	assert.Equal(int32(1), aRuns.Load(), "a replayed transition does not run its task again")

	// No line the engine logged carries a flow key, which is a write capability.
	log.mu.Lock()
	for _, r := range log.records {
		for k, v := range r.attrs {
			assert.False(strings.Contains(v, fk) || strings.Contains(v, fk2), "%q logged a flow key under %q", r.msg, k)
		}
	}
	log.mu.Unlock()
	enginetest.AssertInvariants(t, e)
}
