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
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microbus-io/dwarf/hosts"
	"github.com/microbus-io/dwarf/internal/keys"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/sequel"
	"github.com/microbus-io/testarossa"
)

// TestHighestID_AnIDAllocatedAfterTheReadIsAboveIt pins what a cutoff read by highestID relies on: step ids are
// allocated in increasing order across sessions, so an insert begun after the read gets an id above everything the
// read returned. Writers insert steps concurrently, each in a transaction held open a moment, some across the read;
// every id an insert begun after the read allocated is above it.
func TestHighestID_AnIDAllocatedAfterTheReadIsAboveIt(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	mux := hosts.NewMux()
	g := workflow.NewGraph("HighestID")
	g.SetURL("Wait", "highestid/wait")
	g.AddTransition("Wait", workflow.End)
	assert.Must(assert.NoError(g.Validate()))
	mux.HandleGraph("highestid/wf", g)
	mux.HandleTask("highestid/wait", func(ctx context.Context, f *workflow.Flow) error {
		_, err := f.Interrupt(nil, nil)
		return err
	})
	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(mux)
	assert.Must(assert.NoError(e.Startup(ctx)))
	fk, out, err := e.Run(ctx, "highestid/wf", nil, nil)
	assert.Must(assert.NoError(err))
	assert.Must(assert.Equal(workflow.StatusInterrupted, out.Status))
	_, flowHour, flowID, _, err := keys.ParseFlowKey(fk)
	assert.Must(assert.NoError(err))
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()

	const writers, afterRead = 6, 5
	var read atomic.Bool
	var mu sync.Mutex
	var after []int
	var wg sync.WaitGroup
	warm := make(chan struct{}, writers)
	failed := make(chan error, writers)
	for w := range writers {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(w), 1))
			counted := 0
			for i := 0; counted < afterRead; i++ {
				begunAfter := read.Load()
				var id int64
				err := db.Transact(ctx, func(tx *sequel.Tx) error {
					b := newTxBatch(ctx, tx)
					queueInsertID(b, "step_id", func(v int64) { id = v },
						"INSERT INTO dwarf_steps (flow_id, step_depth, step_token, task_name, task_url, status, time_budget_ms, flow_created_hour)"+
							" VALUES (?, 1, ?, 'Wait', 'highestid/wait', '"+workflow.StatusCompleted+"', 1, ?)",
						flowID, keys.RandomIdentifier(16), flowHour)
					if err := b.flush(); err != nil {
						return err
					}
					time.Sleep(time.Duration(rnd.IntN(3)) * time.Millisecond) // held open, across the read for some
					return nil
				})
				if err != nil {
					failed <- err
					return
				}
				if i == 2 {
					warm <- struct{}{}
				}
				if begunAfter {
					mu.Lock()
					after = append(after, int(id))
					mu.Unlock()
					counted++
				}
			}
		})
	}
	for range writers {
		select {
		case <-warm:
		case err := <-failed:
			t.Fatal(err)
		}
	}
	cutoff, err := highestID(ctx, db, "dwarf_steps", "step_id")
	assert.Must(assert.NoError(err))
	read.Store(true)
	wg.Wait()
	close(failed)
	for err := range failed {
		t.Fatal(err)
	}
	assert.Len(after, writers*afterRead)
	for _, id := range after {
		assert.True(id > cutoff, "an id allocated after the read is above it", id, cutoff)
	}
}

// TestHighestID_AnOpenInsertDoesNotHoldTheRead pins that the read waits on no insert: a step inserted in a transaction
// held open until the read returns does not hold it, where a locking MAX on SQL Server without
// READ_COMMITTED_SNAPSHOT waits on the newest row until its insert commits. On SQL Server the read sees the
// uncommitted id, which only a read past locks does. SQLite has one writer, and a reader of its in-memory test database
// waits on it, by design: a Cancel's read there runs inside its own write transaction, with no insert open beside it.
func TestHighestID_AnOpenInsertDoesNotHoldTheRead(t *testing.T) {
	t.Parallel()
	assert := testarossa.For(t)
	ctx := t.Context()

	e := NewEngineUnderTest(t.Name())
	defer e.Shutdown(context.Background())
	e.SetHost(hosts.NewMux())
	assert.Must(assert.NoError(e.Startup(ctx)))
	sh, err := e.db.Shard(1)
	assert.Must(assert.NoError(err))
	db := sh.DB()
	if db.DriverName() == "sqlite" {
		t.Skip("one writer: a reader waits on it")
	}

	tx, err := db.Begin()
	assert.Must(assert.NoError(err))
	defer tx.Rollback()
	var open int64
	b := newTxBatch(ctx, tx)
	queueInsertID(b, "step_id", func(v int64) { open = v },
		"INSERT INTO dwarf_steps (flow_id, step_depth, step_token, task_name, task_url, status, time_budget_ms, flow_created_hour)"+
			" VALUES (0, 1, ?, 'Open', 'highestid/open', '"+workflow.StatusCompleted+"', 1, 0)", keys.RandomIdentifier(16))
	assert.Must(assert.NoError(b.flush()))

	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	highest, err := highestID(readCtx, db, "dwarf_steps", "step_id")
	assert.Must(assert.NoError(err, "the read must not wait on the open insert"))
	if db.DriverName() == "mssql" {
		assert.True(highest >= int(open), "the read sees the uncommitted insert", highest, open)
	}
}
