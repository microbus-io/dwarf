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

package database

import (
	"strconv"
	"strings"

	"github.com/microbus-io/dwarf/workflow"
)

// TerminalStatuses are the statuses of a closed flow or step, those for which [workflow.IsTerminalStatus] is true. Do
// not modify the slice.
var TerminalStatuses = []string{
	workflow.StatusCompleted, workflow.StatusFailed, workflow.StatusTerminated, workflow.StatusCancelled,
}

// TerminalStatusesSQL is [TerminalStatuses] as a list of quoted literals, to write into a WHERE clause:
//
//	"status IN (" + database.TerminalStatusesSQL + ")"
//
// Do not bind the statuses there instead: SQL Server and SQLite do not use a filtered index for a bound status.
const TerminalStatusesSQL = "'" + workflow.StatusCompleted + "', '" + workflow.StatusFailed + "', '" +
	workflow.StatusTerminated + "', '" + workflow.StatusCancelled + "'"

// MaxListIDs is the most ids that one [IDList] holds. Split a longer list into chunks, one statement each. SQL Server
// takes at most 2,100 parameters a statement, so if a statement binds more than 100 values beside its list, or binds
// the list twice, use smaller chunks: 500, 100, 20 or 4 ids, the other lengths that IDList pads to.
const MaxListIDs = 2000

// listArities are the lengths a bound list takes, shortest first: a list is padded up to the first that holds it.
var listArities = [...]int{4, 20, 100, 500, MaxListIDs}

// IDList returns the placeholders and the arguments to bind a list of ids in an IN (...) or NOT IN (...). It panics
// unless there are 1 to [MaxListIDs] ids, so handle an empty list before the call.
//
//	in, args := database.IDList(stepIDs)
//	rows, err := db.QueryContext(ctx, "SELECT step_id FROM dwarf_steps WHERE step_id IN ("+in+")", args...)
//
// The list is padded to 4, 20, 100, 500 or 2,000 by repeating the last id, so there can be more arguments than ids.
// Never write ids into the statement's text: databases and drivers cache every distinct text.
func IDList[T any](ids []T) (placeholders string, args []any) {
	if len(ids) == 0 || len(ids) > MaxListIDs {
		panic("database.IDList: " + strconv.Itoa(len(ids)) + " ids, not 1 to " + strconv.Itoa(MaxListIDs))
	}
	arity := MaxListIDs
	for _, a := range listArities {
		if len(ids) <= a {
			arity = a
			break
		}
	}
	args = make([]any, arity)
	for i := range args {
		args[i] = ids[min(i, len(ids)-1)]
	}
	return strings.Repeat("?,", arity-1) + "?", args
}
