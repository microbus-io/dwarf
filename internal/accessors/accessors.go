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

// Package accessors reaches into an engine for the tests and benchmarks of this module that are outside package engine.
// Its functions inspect the engine's databases, inject faults, run its background jobs on demand, and override settings
// that the engine does not expose:
//
//	accessors.Seams(eng).Inject(diagnostics.Join(diagnostics.FaultExecuteTask, "Charge"))
//
// Every accessor but ShardBudget takes the engine as an any, because this package cannot import package engine, which
// imports it. Pass an *engine.Engine: an accessor panics on anything else. The accessors are nil unless the program
// imports package engine, whose initialization sets them. Do not assign to them.
package accessors

import (
	"context"
	"time"

	"github.com/microbus-io/dwarf/internal/database"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/seamster"
)

// DB returns the engine's shard set, for a test to inspect flow and step rows directly. The set has no shards before
// Startup and after Shutdown.
var DB func(eng any) *database.ShardSet

// Seams returns the points in the engine's code where a test can inject a fault, or hold the engine at a checkpoint and
// wait for it to get there. Their names are constants of package diagnostics. They do nothing outside a test binary.
var Seams func(eng any) *seamster.Seamster

// ListLive lists the flows that are not archived yet, for a test that must see a flow that it just closed: the open
// flows, as Engine.ListOpen returns them, together with the closed ones. query works as for ListOpen, its required
// Limit included, but its Status can be any status.
var ListLive func(eng any, ctx context.Context, query workflow.Query) ([]workflow.FlowSummary, error)

// DrainJanitors runs the engine's background jobs, such as archiving, deletion and crash recovery, on each shard in
// turn until they make no more progress. An engine from NewEngineUnderTest runs them only then. A closed flow is still
// archived only a minute after it closed, so a test that lists or purges what it just closed first sets that wait to 0
// with [SetArchiveGrace].
//
// The jobs run only on the shards that this replica dispatches. DrainJanitors returns early if ctx ends, and reports no
// errors.
var DrainJanitors func(eng any, ctx context.Context)

// DrainJanitorKinds is [DrainJanitors] for the jobs of the given kinds alone, for a test of what those jobs do. A kind
// is one of the job names of package janitor, such as janitor.JobStops. Where a kind's work is split over several jobs,
// all of them run. With no kinds it does nothing.
var DrainJanitorKinds func(eng any, ctx context.Context, kinds ...string)

// ArchiveDays returns the days that have archive tables on a shard, in ascending order, for a benchmark that counts or
// sizes the archive. Each is a number of days since 2000-01-01 UTC, in days of the length that [SetArchiveDay] sets.
// Before Startup, or for a shard that the engine does not have, there are none, and no error.
var ArchiveDays func(eng any, ctx context.Context, shard int) ([]int, error)

// FlowsClosed returns how many flows this engine has closed, whether completed, failed, terminated or cancelled, for a
// benchmark that has no meter. Any replica can be the one that closes a flow, so with several of them add up the counts
// of all.
var FlowsClosed func(eng any) int64

// SetRefillInterval sets how often the engine looks for due steps on every shard, which it otherwise derives, for a
// benchmark that compares fixed periods, or a test in which the derived one is too short under -race. Zero or less
// restores the derived period. Call it before or after Startup.
var SetRefillInterval func(eng any, d time.Duration) error

// SetArchiveDay replaces the length of the archive's day, 24 hours by default, for a benchmark that shows days begin
// and expire within one run. d must be a whole number of seconds, at least one. Call it before Startup: afterwards it
// is an error.
var SetArchiveDay func(eng any, d time.Duration) error

// SetArchiveGrace sets how long a flow stays in the live tables after it closes before it is due for archiving, a
// minute by default, for a test or a benchmark that needs closed flows archived sooner, or held longer. d must not be
// negative. Call it before Startup: afterwards it is an error.
var SetArchiveGrace func(eng any, d time.Duration) error

// SetMaxFanOutWidth sets the most branches that one fan-out can have, 1,000,000 by default, for a test of the limit. A
// step that fans out wider fails. n must be at least 1. Call it before Startup: afterwards it is an error.
var SetMaxFanOutWidth func(eng any, n int) error

// SetStageRows sets how many rows a closed flow and its subgraphs can have before they are archived in several
// transactions rather than in one, 262,144 by default. At 0 they always go in one, whatever SetStageBytes says. On SQL
// Server, MySQL and MariaDB a tree larger than one of the archiving's batches goes in several even if n is higher. n
// must not be negative. Call it before Startup: afterwards it is an error.
var SetStageRows func(eng any, n int) error

// SetStageBytes sets how many bytes of payload a closed flow and its subgraphs can have before they are archived in
// several transactions rather than in one, 128 MiB by default. At 0 only the rows count, as [SetStageRows] sets. n must
// not be negative. Call it before Startup: afterwards it is an error.
var SetStageBytes func(eng any, n int) error

// ShardBudget returns the connection budget that the engine derives for a PostgreSQL shard whose ShardSpec sets no
// MaxConnections, which is the pool that a lone replica opens there. rttMs is the round-trip time to the server in
// milliseconds, and serverMax is its max_connections, or 0 if unknown. A benchmark uses it to pin the pool of a run,
// since the round-trip time that the engine measures at Startup varies from run to run.
var ShardBudget func(rttMs float64, serverMax int) int
