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
	"database/sql"
	"slices"
	"time"

	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/errors"
	"github.com/microbus-io/sequel"
)

// JobStops is the name the engine adds its stops job under.
const JobStops = "stops"

// StoppingRoot is an open root asked to stop, as the stops job found it: its key's parts, the stops asked of it (its
// parked bits), its cancel_watermark and its work generation (unpark_seq), carried for the pass.
type StoppingRoot struct {
	FlowID, CreatedHour, Parked int
	Token                       string
	Cutoff                      int
	Seq                         int64
}

// StopWalk is where the walk of a stopping tree stands: the flow it is in and the last step done there, both 0 before
// the walk begins, and when it last reached the tree's end, zero while it goes on. Parked and Seq are the root's stops
// and work generation as the job listed them when the walk began, which a walk reaching its end keeps until the next
// begins: a walk under way starts over when the stops change, and one at its end is walked again at once when either
// does. EndFlow and EndStep are the pass's own.
type StopWalk struct {
	Flow, Step       int
	Done             time.Time
	Parked           int
	Seq              int64
	EndFlow, EndStep int
}

// StopPass is the work on one stopping tree, from where walk stands: it walks at most budget of the tree's steps, does
// what each needs, moves walk past them - setting walk.Done when it reaches the tree's end - and returns how many it
// read. It returns an error only for a statement that failed; the walk stays where it last moved to.
type StopPass func(ctx context.Context, root StoppingRoot, walk *StopWalk, budget int) (read int, err error)

// Stops is the job that does the janitor's work on the roots asked to stop: a round finds stopping roots of this
// replica's residue class, then walks their trees through the pass it is given, a budget of steps a round between them.
// The roots take turns, a lap at a time: a lap's end is the highest stopping root when it begins, a round goes on
// after the last root the previous one gave a turn, a page of roots at a time, and the next lap begins from the oldest
// once this one reaches its end. So no root waits behind more than a lap, a root marked meanwhile waits for the next,
// and no tree's walk holds the others to a round's end. Reading the roots costs the round's budget too. The positions are kept in memory, a walk per tree: the root's mark is the durable record, so a position lost
// costs a walk from the start. A tree walked to its end is walked again from the start once the backstop has passed
// since, for as long as its root is listed - the walk is not a complete record, since a step behind the position can
// change - and at once when its root's stops or work generation differ from those its walk began with: a stop asked
// since, or work re-armed.
type Stops struct {
	pass     StopPass
	backstop time.Duration
	batch    int
	j        *Janitor

	// walks are the positions, by root; after is the last root a round gave a turn, 0 to begin with the oldest;
	// lapEnd is the lap's last root, 0 between laps; lap is the roots the lap listed, which its end keeps the walks of.
	// Only the round and reset touch them.
	walks  map[int]*StopWalk
	after  int
	lapEnd int
	lap    map[int]bool
}

// NewStops returns a stops job that walks each stopping tree through pass, again from the start every backstop after
// it reached the end, and reads at most batch steps a round.
func NewStops(pass StopPass, backstop time.Duration, batch int) *Stops {
	return &Stops{pass: pass, backstop: backstop, batch: max(batch, 1), walks: map[int]*StopWalk{}, lap: map[int]bool{}}
}

// attach keeps the janitor, whose shard and seams the job uses.
func (s *Stops) attach(j *Janitor, _ string) { s.j = j }

// detach has nothing to release.
func (s *Stops) detach() {}

// idleWait is a fast job's: a new mark is found within it.
func (s *Stops) idleWait() time.Duration { return fastIdle }

// reset forgets every position.
func (s *Stops) reset() {
	s.walks, s.after, s.lapEnd, s.lap = map[int]*StopWalk{}, 0, 0, map[int]bool{}
}

// stopPagesPerRound bounds a round's reads of the stopping roots: with every root waiting out its backstop, a round
// reads this many pages and no more, and the next goes on from where it stopped.
const stopPagesPerRound = 4

// round runs one batch: pages of the stopping roots after the position, up to the lap's end, and their walks in
// flow_id order, until the round's budget is spent, its pages are read, or the lap ends. Each root read costs the
// budget a row, as each step a walk reads does. It made progress when a walk read a step.
func (s *Stops) round(ctx context.Context, batch batchFunc) (progress bool) {
	_ = batch(ctx, func(ctx context.Context, h handle) error { // one that did not run made no progress
		budget := s.batch
		walked := false
		where, args := s.restriction()
		for page := 0; page < stopPagesPerRound && budget > 0 && ctx.Err() == nil; page++ {
			if s.lapEnd == 0 {
				// A lap begins, its end fixed now: roots marked after it wait for the next, so a run of them cannot
				// hold off a root behind the position, or one due its backstop, for ever.
				end, err := lastStopping(ctx, h, where, args)
				if err != nil {
					s.logError(ctx, "Janitor: selecting stopping roots", "error", err)
					return nil
				}
				if end == 0 {
					clear(s.walks) // nothing is stopping
					return nil
				}
				s.lapEnd = end
			}
			// A page leaves the budget a row for a walk, and the round's first root is walked whatever is left, so a page
			// as large as the budget - a batch of one included - still moves the job on.
			limit := min(stoppingRootsLimit, max(budget-1, 1))
			roots, err := scanStopping(ctx, h, where+" AND flow_id>? AND flow_id<=?", append(slices.Clone(args), s.after, s.lapEnd), limit)
			if err != nil {
				s.logError(ctx, "Janitor: selecting stopping roots", "error", err)
				return nil
			}
			budget -= max(len(roots), 1)
			for _, r := range roots {
				// The batch's context ends at a stop or at its deadline: a walk that ran the deadline out leaves the
				// rest of the page untouched, so the next round goes on after it rather than passing them over.
				if (budget <= 0 && walked) || ctx.Err() != nil {
					return nil
				}
				s.lap[r.FlowID] = true
				s.after = r.FlowID
				w := s.walks[r.FlowID]
				if w == nil {
					w = &StopWalk{}
					s.walks[r.FlowID] = w
				}
				if !w.Done.IsZero() {
					if time.Since(w.Done) < s.backstop && w.Parked == r.Parked && w.Seq == r.Seq {
						continue
					}
					*w = StopWalk{}
				} else if w.Flow != 0 && w.Parked != r.Parked {
					// A stop asked since the walk began - a Terminate under way on a Cancel's walk - starts it over for
					// its own work, behind the old position too. Work re-armed does not: it is walked again once this
					// walk ends, and restarting at every re-arm could keep a busy tree's walk from ever reaching its end.
					*w = StopWalk{}
				}
				if w.Flow == 0 {
					w.Parked, w.Seq = r.Parked, r.Seq // the walk begins
				}
				read, err := s.pass(ctx, r, w, max(budget, 1))
				walked = true
				budget -= read
				progress = progress || read > 0
				if err != nil {
					s.logError(ctx, "Janitor: walking a stopping tree", "root", r.FlowID, "error", err)
				}
			}
			if len(roots) == limit && s.after < s.lapEnd {
				continue // more of the lap after this page
			}
			// The lap ends: a walk whose root it did not list - closed, or another class's - is forgotten, and the next
			// round begins the next lap.
			for id := range s.walks {
				if !s.lap[id] {
					delete(s.walks, id)
				}
			}
			s.after, s.lapEnd, s.lap = 0, 0, map[int]bool{}
			return nil
		}
		return nil
	})
	return progress
}

// restriction is a round's restriction of its probe: this replica's residue class of the shard's roots, as the shard
// reports it. There is no steal grace: a dispatcher that left is replaced by the class's next reading, and the walks'
// writes are guarded on what they read, so two dispatchers on one tree, as when a class fails open, change nothing
// twice.
func (s *Stops) restriction() (where string, args []any) {
	count, ordinal, partitioned := s.j.shard.Residency()
	if !restricts(count, ordinal, partitioned) {
		return "", nil
	}
	return " AND flow_id % ? = ?", []any{count, ordinal}
}

// logError logs a failed statement - unless ctx ended, which means the job was stopped on purpose.
func (s *Stops) logError(ctx context.Context, msg string, args ...any) {
	if stopped(ctx) {
		return
	}
	s.j.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointJanitorFailed)
	s.j.diags.Logger().ErrorContext(ctx, msg, append([]any{"shard", s.j.shard.Index()}, args...)...)
}

// stoppingRootsLimit is a page of the stopping roots, at most.
const stoppingRootsLimit = 64

// lastStopping returns the highest open root asked to stop whose work is due, restricted by where, or 0 for none.
func lastStopping(ctx context.Context, q sequel.Executor, where string, whereArgs []any) (last int, err error) {
	var id sql.NullInt64
	err = q.QueryRowContext(ctx, "SELECT MAX(flow_id) FROM "+stoppingFrom(q.DriverName())+" WHERE "+stoppingDueSQL+where, whereArgs...).Scan(&id)
	if err != nil {
		return 0, errors.Trace(err)
	}
	return int(id.Int64), nil
}

// stoppingDueSQL is the condition, on a live flows row, that it is an open root asked to stop whose work is due.
const stoppingDueSQL = "unpark_after_ms>0 AND parked>0 AND surgraph_flow_id=0 AND DATE_ADD_MILLIS(updated_at, unpark_after_ms)<=NOW_UTC()"

// stoppingFrom is the table the probes read, the index named on MySQL and MariaDB. There it is the full
// (unpark_after_ms, parked), whose range is every root with janitor work, stamped for deletion or asked to stop, and
// which gives no flow_id order: a probe reads that range and sorts what matches, bounded by what is stamped, as the
// deletion scan's is, and a round reads at most stopPagesPerRound of them.
func stoppingFrom(driver string) string {
	if driver == "mysql" || driver == "mariadb" {
		return "dwarf_flows FORCE INDEX (idx_dwarf_flows_unpark)"
	}
	return "dwarf_flows"
}

// scanStopping selects up to limit open roots asked to stop whose work is due, restricted by where, in flow_id order. It walks
// idx_dwarf_flows_unpark, whose bits lead its key: the range above parked=0, among the roots with janitor work
// (stoppingFrom).
func scanStopping(ctx context.Context, q sequel.Executor, where string, whereArgs []any, limit int) (roots []StoppingRoot, err error) {
	rows, err := q.QueryContext(ctx, "SELECT flow_id, created_hour, flow_token, parked, cancel_watermark, unpark_seq FROM "+stoppingFrom(q.DriverName())+
		" WHERE "+stoppingDueSQL+where+" ORDER BY flow_id LIMIT_OFFSET(?, 0)", append(slices.Clone(whereArgs), limit)...)
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer rows.Close()
	for rows.Next() {
		var r StoppingRoot
		if err := rows.Scan(&r.FlowID, &r.CreatedHour, &r.Token, &r.Parked, &r.Cutoff, &r.Seq); err != nil {
			return nil, errors.Trace(err)
		}
		roots = append(roots, r)
	}
	return roots, errors.Trace(rows.Err())
}
