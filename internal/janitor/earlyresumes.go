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

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/internal/diagnostics"
	"github.com/microbus-io/errors"
)

// JobEarlyResumes is the name that the engine adds its early-resumes job under.
const JobEarlyResumes = "early_resumes"

// earlyResumesIdle is how long the job waits between passes. What it deletes is in nobody's way: the table is small, and
// no read finds a row whose flow has closed.
const earlyResumesIdle = 5 * time.Minute

// earlyResumesBatch is how many rows a batch reads, and so the most it deletes: well under the ~5,000 row locks at which
// SQL Server takes the whole table.
const earlyResumesBatch = 1000

// EarlyResumes is the job that deletes the answers that no interrupt took: the rows of dwarf_early_resumes whose flow
// has closed or has left the live tables. A round is one pass over the table. A pass that deleted something is followed
// at once by another, even if it then failed, and any other pass by a wait of 5 minutes.
type EarlyResumes struct {
	j         *Janitor
	batchRows int
}

// NewEarlyResumes returns an early-resumes job. It has no settings.
func NewEarlyResumes() *EarlyResumes {
	return &EarlyResumes{batchRows: earlyResumesBatch}
}

// attach has no instruments to create.
func (r *EarlyResumes) attach(j *Janitor, _ string) { r.j = j }

// detach has nothing to release.
func (r *EarlyResumes) detach() {}

// idleWait is how long the job waits after a pass that deleted nothing.
func (r *EarlyResumes) idleWait() time.Duration { return earlyResumesIdle }

// reset has nothing to forget: each round starts from the first row.
func (r *EarlyResumes) reset() {}

// round passes over the table once, a batch at a time in id order, and reports whether it deleted anything. A pass that
// fails ends, and the next starts over: at once if it deleted rows first, and it runs out of those.
func (r *EarlyResumes) round(ctx context.Context, batch batchFunc) (progress bool) {
	after, more := 0, true
	for more {
		err := batch(ctx, func(ctx context.Context, h handle) error {
			ids, last, err := r.leftover(ctx, h, after)
			if err != nil {
				return errors.Trace(err)
			}
			if len(ids) > 0 {
				ph, args := database.IDList(ids)
				if _, err := h.ExecContext(ctx, "DELETE FROM dwarf_early_resumes SEEK_FROM(dwarf_early_resumes, 1(early_resume_id)) WHERE early_resume_id IN ("+ph+")", args...); err != nil {
					return errors.Trace(err)
				}
				progress = true
			}
			after, more = last, last != 0
			return nil
		})
		if err != nil {
			if !stopped(ctx) {
				r.j.diags.Logger().ErrorContext(ctx, "Janitor: deleting the early resumes of closed flows; the next pass retries",
					"shard", r.j.shard.Index(), "error", err)
				r.j.diags.Seams().Checkpoint(ctx, diagnostics.CheckpointJanitorFailed)
			}
			return progress
		}
	}
	return progress
}

// leftover reads the next batch of rows after an id and returns the ids of those whose flow is closed or gone, and the id
// to go on after, 0 at the end of the table. It bounds the rows read, not those found: a search for the first so many
// leftovers would read every answer of an open flow that comes before them, again on every batch. The flow's status is
// judged here once: a closed flow takes no more answers, so none is stored behind the read.
func (r *EarlyResumes) leftover(ctx context.Context, h handle, after int) (ids []int, last int, err error) {
	rows, err := h.QueryContext(ctx,
		"SELECT r.early_resume_id, CASE WHEN f.status IS NULL OR f.status IN ("+database.TerminalStatusesSQL+") THEN 1 ELSE 0 END"+
			" FROM dwarf_early_resumes r LEFT JOIN dwarf_flows f ON f.flow_id=r.flow_id"+
			" WHERE r.early_resume_id>? ORDER BY r.early_resume_id LIMIT_OFFSET(?, 0)", after, r.batchRows)
	if err != nil {
		return nil, 0, errors.Trace(err)
	}
	defer rows.Close()
	read := 0
	for rows.Next() {
		var over int
		if err := rows.Scan(&last, &over); err != nil {
			return nil, 0, errors.Trace(err)
		}
		if over != 0 {
			ids = append(ids, last)
		}
		read++
	}
	if read < r.batchRows {
		last = 0
	}
	return ids, last, errors.Trace(rows.Err())
}
