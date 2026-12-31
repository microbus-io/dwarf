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

// Package engine is the Dwarf engine, which runs workflows and keeps their state in a SQL database.
//
// The engine executes the graph of a workflow one step at a time in each branch. It saves the state after each step,
// and handles fan-out and fan-in, retries, sleeps, subgraphs and interrupts. It has no transport of its own: your
// application implements the [Host] interface, through which the engine loads graphs and runs tasks, and calls the
// engine's operations.
//
// # Lifecycle
//
// Make an engine with [NewEngine], configure it with its Set methods, and call [Engine.Startup], which connects to the
// databases, migrates their schema and starts running tasks. A host and at least one shard are required.
// [Engine.Shutdown] stops the engine, and an engine that was shut down does not start again.
//
//	eng := engine.NewEngine()
//	eng.SetShard(engine.ShardSpec{Index: 1, DSN: "postgres://user:pass@host:5432/dwarf"})
//	eng.SetHost(host)
//	err := eng.Startup(ctx)
//	if err != nil {
//		return err
//	}
//	defer func() {
//		stopCtx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
//		defer cancel()
//		eng.Shutdown(stopCtx)
//	}()
//
// Shutdown waits for the running tasks until shortly before its context's deadline, and then cancels them. Give it a
// context of its own, with a deadline inside the time that the platform allows the process to stop. A context that has
// already ended, such as that of a signal handler, cancels every running task at once.
//
// In a test, [NewEngineUnderTest] makes an engine with databases of its own, which are dropped when it shuts down.
//
// # Configuration
//
// Every Set method returns an error: a 400 for a value that is not valid, and a 409 if you call it too late. Only
// SetTimeBudget works on a running engine. Call all others before Startup.
//
// Replicas that share a database find each other through it. You do not declare how many there are, and they send each
// other nothing. They have to agree on some of the configuration, so give every replica the same shards, maximum
// priority, retention and flow expiration.
//
// The engine derives its tuning from what it measures at Startup. The number of connections to a shard follows from the
// round trip to its database and the server's connection limit, unless ShardSpec.MaxConnections sets it. At most two
// replicas at a time run the tasks of a shard, and they split these connections between them. Every other replica holds
// at most two connections to it. ShardSpec.Weight sets a shard's share of the new flows. The number of tasks that an
// engine runs at once grows on demand, up to a maximum that it derives or that SetMaxWorkers sets.
//
// # Host
//
// The engine reaches your application only through the two methods of [Host]:
//
//   - LoadGraph returns the graph of a workflow by its URL, the key passed to Create, to Run, or by a task to
//     flow.Subgraph. The engine calls it when a flow or a subgraph starts, and stores the graph with the flow.
//   - ExecuteTask runs one task. It gets the task's URL and a workflow.Flow that holds the state.
//
// The context of both carries the flow's baggage: what your application set in workflow.FlowOptions, such as the
// identity of the caller or the tenant. Read it with workflow.BaggageFrom. The engine does not interpret it.
//
// # Operations
//
// Create makes a flow and runs it. Await blocks until the flow stops, Poll waits no longer than the caller's budget,
// and Run is Create and Await in one call. Snapshot, Summary, History, Step, Interrupts and Fingerprint read one flow,
// and ListOpen, ListRecentlyClosed and ListClosed find flows. Resume answers an interrupt. Cancel requests a graceful
// stop that a workflow can catch, and Terminate a forceful one. Continue starts a new flow from a completed one, and
// Fork starts one from a chosen step of a closed flow, for recovery that leaves the original as it was. Delete, Purge
// and PurgeBefore remove closed flows ahead of the retention. ShardInfo reports the health of each shard. See
// https://docs.dwarf.run for guides.
//
// The errors of the operations carry an HTTP status code, which StatusCode of the package github.com/microbus-io/errors
// returns. Before Startup, and from Shutdown on, operations return a 503. If ctx ends during a database call, most
// operations return the resulting error, typically a 500. Await and the wait in Run return a 408 if the caller's
// context ends first. Poll returns the last outcome it read, and ShardInfo reports the shards that have not
// answered as failed.
//
// Each operation's work on a database is bounded by a deadline the engine sets, apart from any on ctx: between 30
// seconds and 10 minutes, depending on the operation. It does not cover the time that Create spends in LoadGraph, nor
// that Await spends waiting for the flow. On MySQL, MariaDB and SQL Server, a database that stops answering as a
// transaction commits or rolls back, or on SQL Server as a statement is sent, holds the operation past its deadline
// until its connection fails.
//
// An operation the database did not finish in time returns a 503: try again. It returns a 504 instead where trying
// again could do the work twice. That is Create, Continue and Fork when the deadline ended their commit, whose outcome
// is then unknown, and Run once its flow exists. Whenever Run returns a key with its error, await that key rather than
// run again. A commit is as uncertain when ctx ends or the connection to the database is lost during it, which is a
// 500. A repeated Create, Run, Continue or Fork then may make a second flow.
//
// # Root flows and subflows
//
// A task that calls a subgraph starts a subflow: a flow of its own, with its own key, in the tree of the flow that
// called. Which key an operation takes follows one rule. Reading takes any flow's key, and answers for that flow and
// what is beneath it: Snapshot, Summary, Fingerprint, History, Interrupts, Await and Poll. Ending, deleting or
// continuing acts on a whole tree, so it takes the root's key, and returns a 400 for a subflow's: Terminate, Cancel,
// Delete and Continue. Resume takes the key of the flow whose task asked, root or subflow. Step and Fork take the key
// of a step in any of them. FlowSummary.RootFlowKey, which Summary returns, leads from a subflow to its root.
//
// # Security model
//
// Flow keys ("{shard}-{hour}-{flowID}-{token}") and step keys ("{shard}-{hour}-{flowID}-{stepID}-{token}") are
// unguessable bearer capabilities, not authorization. Whoever holds a flow's key can act on the flow with no further
// check: Resume, Cancel, Terminate, Continue, Delete, and every operation that reads it, and Fork with the key of any
// of its steps. The sole gate is the key: its numeric id and creation hour, plus its random token. The engine performs
// no authentication, authorization, or rate limiting and has no notion of caller identity. It knows only the flow and
// the task URLs, so ownership and tenancy are invisible to it. Authorizing an operation is therefore the host's
// responsibility: before calling the engine, verify that the authenticated principal may act on the flow, typically
// from the baggage the host set at Create (see workflow.FlowOptions.Baggage), or from the host's own record mapping a
// principal to the keys it was issued.
//
// The token defends only against reference forgery and id enumeration: flow ids are sequential, so without the token a
// caller cannot fabricate a key for a flow it was never handed. That is defense in depth, not access control. A leaked,
// logged, or shared key grants its bearer full write access to the flow, so treat a key like a password. The engine
// does not emit keys to traces or logs: telemetry carries only a token-free "{shard}-{hour}-{flowID}" correlation id,
// the flow key without its token. No operation accepts a correlation id. A caller with access to the lists finds its
// flow by searching for it followed by "-" with Query.Shard set, which returns nothing those lists do not already
// return; a log reader without that access gains no key.
//
// ListOpen, ListRecentlyClosed and ListClosed return the keys of flows that their caller did not name, tokens included.
// Exposing them to a principal is equivalent to granting the write capability for every flow they return, so a host
// must gate them by ownership and never surface them to less-than-fully-trusted callers.
//
// Any one key reaches the whole tree that its flow is in. Summary returns the root's key, Interrupts those of subflows,
// and History and Step return the keys of neighboring steps, across the boundary to parent flows and subflows. Each
// step key discloses that step's state and can seed a Fork. Authorizing introspection by one flow's ownership is
// therefore insufficient: treat the tree (its root) as the authorization unit, or restrict these operations to
// fully-trusted operators. Operations on an unknown or mismatched key return a uniform not-found (no existence oracle),
// but that is a hardening detail, not a substitute for host authorization.
//
// Do not put passwords, API keys or other credentials in a flow. The engine does not encrypt what it stores: the state
// after every step, interrupt payloads and resume data, baggage, errors, and the workflow and task URLs stay in the
// database until the flow is deleted, and whoever holds a key of the flow can read its state. Keep a reference to the
// secret in the state, such as its name in a secret manager, and have the task fetch the secret when it needs it.
// Workflow URLs also appear in errors, logs and traces, so authenticate the calls to a graph server or a task server in
// the host, and not with credentials in a URL.
//
// # Resource limits
//
// No single JSON value the engine writes may exceed 256 MB (256,000,000 bytes). The limit is the same on every
// database. That bounds a task's changes in one step, initial state, baggage, resume data, an interrupt payload, and a
// flow's whole state when it ends (its final state holds every field at once). Mid-flow, a large field is stored once
// and carried by reference, so a running flow's state may exceed the limit;
// https://docs.dwarf.run/operating/data-handling/ says which fields still count toward it. Create, Run, Continue,
// Resume and Fork return a 413 for an oversized value. A step that produces one fails at once, and its task is not run
// again. A flow whose final state is over the limit fails, and its State is empty.
//
// A value must also be valid JSON, read strictly: a string that is not valid UTF-8, an escape of half a surrogate pair,
// or an object that names a member twice is refused. A NUL character is stored, as the escape \u0000. Create, Run,
// Continue, Resume and Fork return a 400 for such a value; in a task, Set returns an error that names the field, and a
// step whose changes still hold one fails at once, and its task is not run again. Carry binary data base64-encoded, as
// a []byte is.
//
// Two limits hold the shape of a flow. Subgraphs nest at most 64 levels deep: past that, flow.Subgraph returns a 508
// error to the task. One fan-out spawns at most 1,000,000 branches: a wider one fails its step, or takes the step's
// onError transition if it has one. Split a wider job into chunks that each fan out in turn.
//
// Otherwise the engine does not limit sizes or counts: not the initial state, baggage, a graph's JSON, or the payloads
// of interrupts and resumes below 256 MB, nor how many flows are created. This is deliberate: state size is defined by
// the workload (a document-processing workflow may legitimately carry tens of megabytes per flow), and no single cap
// fits both that and a small control flow. Bounding resource use is therefore the host's job, since it holds the caller
// identity and tenancy that the engine cannot see. A host enforces quotas where it has that context: reject an
// over-large initial state or Baggage before Create, cap the arrays that a forEach fans out over in the workflow
// itself, and set the retention (SetRetention). For a pass-through host that adds no policy of its own, this obligation
// flows through to the application using that host.
package engine
