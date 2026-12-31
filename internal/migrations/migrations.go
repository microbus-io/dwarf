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

// Package migrations holds the engine's SQL schema as migrations for sequel's DB.Migrate: those of the live tables, and
// those that make and alter the two archive tables of one day. Package database runs the live ones as it opens a shard.
// This makes the tables of an archive day, or brings them up to date, and names one of them in a query:
//
//	dayFS, err := migrations.ArchiveDay(migrations.Archive(), day)
//	err = db.Migrate(ctx, migrations.SequenceName(day), dayFS)
//	query := "SELECT COUNT(*) FROM " + migrations.StepsTable(day)
//
// A day is identified by the number of days since 2000-01-01 UTC. The caller decides how long a day is, and must use
// the same length throughout for one database.
package migrations

import (
	"embed"
	"io/fs"
	"strconv"
	"strings"
	"testing/fstest"
)

//go:embed live/*.sql
var liveFiles embed.FS

//go:embed archive/*.sql
var archiveFiles embed.FS

const (
	// flowsName and stepsName stand for a day's tables in the archive migrations. No table of either name exists.
	flowsName = "dwarf_flows_archive"
	stepsName = "dwarf_steps_archive"
	// sequencePrefix starts every day's migration sequence name.
	sequencePrefix = "github.com/microbus-io/dwarf/archive/"
)

var (
	live    = mustSub(liveFiles, "live")
	archive = mustSub(archiveFiles, "archive")
)

// Live returns the migrations of the live tables, numbered 1.sql, 2.sql and so on. Always run them under the same
// sequence name: under a new one they would all run again, against tables that exist.
func Live() fs.FS {
	return live
}

// Archive returns the migrations that make and alter a day's archive tables, numbered 1.sql, 2.sql and so on. Do not
// run them as they are: they name the tables dwarf_flows_archive and dwarf_steps_archive, which stand for those of a
// day, and [ArchiveDay] puts in the names of one. Every statement in them can run again, so a run that failed partway
// is completed by the next.
func Archive() fs.FS {
	return archive
}

// ArchiveDay returns the archive migrations for one day, to run under the sequence name [SequenceName] gives for it.
// They are the files of fsys, which is [Archive] outside tests, with the tables and their indexes named for the day.
// The error is one of reading fsys, which Archive does not cause.
func ArchiveDay(fsys fs.FS, day int) (fs.FS, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, err
	}
	out := fstest.MapFS{}
	for _, entry := range entries {
		data, err := fs.ReadFile(fsys, entry.Name())
		if err != nil {
			return nil, err
		}
		text := strings.ReplaceAll(string(data), flowsName, FlowsTable(day))
		text = strings.ReplaceAll(text, stepsName, StepsTable(day))
		out[entry.Name()] = &fstest.MapFile{Data: []byte(text)}
	}
	return out, nil
}

// FlowsTable returns the name of a day's archive table of flows. The table may not exist.
func FlowsTable(day int) string { return flowsName + "_" + strconv.Itoa(day) }

// StepsTable returns the name of a day's archive table of steps. The table may not exist.
func StepsTable(day int) string { return stepsName + "_" + strconv.Itoa(day) }

// SequenceName returns the name of the migration sequence of a day's archive tables. Each day has its own.
func SequenceName(day int) string { return sequencePrefix + strconv.Itoa(day) }

// DayOfTable returns the day that an archive table of flows or steps belongs to, by the name of the table. It returns
// false for the name of any other table, one that only resembles an archive table's included.
func DayOfTable(name string) (int, bool) {
	for _, prefix := range []string{flowsName, stepsName} {
		digits, ok := strings.CutPrefix(name, prefix+"_")
		if !ok {
			continue
		}
		day, err := strconv.Atoi(digits)
		if err == nil && strconv.Itoa(day) == digits {
			return day, true
		}
	}
	return 0, false
}

func mustSub(fsys fs.FS, dir string) fs.FS {
	sub, err := fs.Sub(fsys, dir)
	if err != nil {
		panic(err)
	}
	return sub
}
