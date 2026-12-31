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

// Package graphcache holds parsed workflow graphs in two layers, so a dispatch need not read or parse a flow's
// stored graph JSON.
//
// The shared layer owns one Entry per distinct graph, keyed by the flow's workflow URL and graph hash. The
// per-flow layer maps a flow to its graph's Entry, so a flow that this replica has seen is found by its key alone.
// Nothing invalidates an entry, because the graph stored for a flow never changes. A typical dispatch:
//
//	entry, perFlow := c.Flow(key)
//	if !perFlow {
//		entry, ok = c.Shared(workflowURL, graphHash)
//		if !ok {
//			// read the graph column
//			entry, err = c.Intern(graphJSON, workflowURL, graphHash)
//			if err != nil {
//				return err
//			}
//		}
//		c.Point(key, entry)
//	}
//
// Every flow of a graph and every concurrent dispatch shares one Entry, so never modify it. All methods are safe for
// concurrent use.
package graphcache

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"time"
	"weak"

	"github.com/microbus-io/boolexp"
	"github.com/microbus-io/dwarf/internal/faninmap"
	"github.com/microbus-io/dwarf/internal/lru"
	"github.com/microbus-io/dwarf/workflow"
	"github.com/microbus-io/errors"
)

// flowTTL is how long a per-flow entry lives after it was stored.
const flowTTL = 15 * time.Minute

// Key names a flow in the per-flow layer: its shard, its ID within the shard, and its token. The token keeps a flow
// that was given the ID of a lost one, after a restore, from finding the lost flow's graph.
type Key struct {
	Shard  int
	FlowID int
	Token  string
}

// Entry is a parsed graph with its fan-in map and its parsed conditions. Entries are shared, so do not modify one or
// anything that it points to.
type Entry struct {
	Graph      *workflow.Graph
	FanIn      *faninmap.Map
	Conditions Conditions
}

// Conditions holds the when expressions of a graph, parsed, by their text. An expression that does not parse is left
// out. A nil Conditions is valid: Eval then parses each expression as it evaluates it.
type Conditions map[string]*boolexp.Expr

// parseConditions parses each distinct when expression of a graph. One that does not parse is left out.
func parseConditions(g *workflow.Graph) Conditions {
	conditions := Conditions{}
	for _, tr := range g.Transitions() {
		if tr.When == "" || conditions[tr.When] != nil {
			continue
		}
		if parsed, err := boolexp.Parse(tr.When); err == nil {
			conditions[tr.When] = parsed
		}
	}
	return conditions
}

// Eval evaluates a when expression against the symbols, which must be normalized with boolexp.Normalize. An expression
// that the Conditions do not hold is parsed on each call, so an expression of the graph that does not parse is an error
// here, when it is evaluated, and not when the graph is interned.
func (c Conditions) Eval(when string, symbols map[string]any) (bool, error) {
	parsed := c[when]
	if parsed == nil {
		var err error
		if parsed, err = boolexp.Parse(when); err != nil {
			return false, errors.Trace(err)
		}
	}
	match, err := parsed.Eval(symbols)
	return match, errors.Trace(err)
}

// sharedKey names a parsed graph in the shared layer.
type sharedKey struct {
	workflowURL string
	graphHash   string
}

// Cache is the two-layer cache of parsed graphs. Create one with [New]. It is safe for concurrent use.
type Cache struct {
	flows  *lru.Cache[Key, weak.Pointer[Entry]]
	graphs *lru.Cache[sharedKey, *Entry]
}

// New returns a cache whose per-flow layer holds up to flows entries, and whose shared layer holds up to graphs parsed
// graphs. Each layer evicts its least recently used entry when it is full, and a limit that is not positive means no
// limit. The graphs limit is the one that bounds memory, since a flow's entry does not keep its graph in memory. A
// flow's entry expires 15 minutes after [Cache.Point] stored it, however often it is used, while a graph never expires.
func New(flows, graphs int) *Cache {
	return &Cache{
		flows:  lru.New[Key, weak.Pointer[Entry]](flows, flowTTL),
		graphs: lru.New[sharedKey, *Entry](graphs, 0),
	}
}

// Flow returns the entry that the flow was pointed at. It reports false if the flow was never pointed at one, if that
// was evicted or expired, or if the shared layer evicted the graph and nothing else holds it any more.
func (c *Cache) Flow(k Key) (*Entry, bool) {
	wp, ok := c.flows.Load(k)
	if !ok {
		return nil, false
	}
	e := wp.Value()
	return e, e != nil
}

// Point maps the flow to an entry that Shared or Intern returned, and restarts its 15 minutes. The mapping does not
// keep the entry in memory.
func (c *Cache) Point(k Key, e *Entry) {
	c.flows.Store(k, weak.Make(e))
}

// Shared returns the entry of the graph with the given workflow URL and hash, and reports false if the shared layer
// does not hold it. An empty hash is never found.
func (c *Cache) Shared(workflowURL, graphHash string) (*Entry, bool) {
	if graphHash == "" {
		return nil, false
	}
	return c.graphs.Load(sharedKey{workflowURL: workflowURL, graphHash: graphHash})
}

// Intern returns the shared entry of a flow's stored graph JSON, and parses the JSON only if the shared layer does not
// hold the graph. If several goroutines intern a graph for the first time at once, each parses it, and they may get
// different entries with the same content.
//
// The graphJSON must be the bytes stored for the flow, and not an encoding of a graph that the caller can still change.
// The graphHash must be [HashOf] of those bytes, which Intern does not check. If it is empty, Intern computes it. A
// graph that cannot be parsed is an error, and is not cached. The graph is not validated.
func (c *Cache) Intern(graphJSON []byte, workflowURL, graphHash string) (*Entry, error) {
	if graphHash == "" {
		graphHash = HashOf(graphJSON)
	}
	key := sharedKey{workflowURL: workflowURL, graphHash: graphHash}
	if e, ok := c.graphs.Load(key); ok {
		return e, nil
	}
	parsed := &workflow.Graph{}
	if err := json.Unmarshal(graphJSON, parsed); err != nil {
		return nil, errors.New("stored graph of %s: %v", workflowURL, err)
	}
	e := &Entry{Graph: parsed, FanIn: faninmap.New(parsed), Conditions: parseConditions(parsed)}
	c.graphs.Store(key, e)
	return e, nil
}

// Flows returns how many entries the per-flow layer holds, including those that have expired, or whose graph is gone,
// and were not removed yet.
func (c *Cache) Flows() int {
	return c.flows.Len()
}

// HashOf returns the graph hash of a graph's stored JSON: the SHA-256 of the bytes, in hexadecimal. The same graph
// encoded differently has another hash.
func HashOf(graphJSON []byte) string {
	sum := sha256.Sum256(graphJSON)
	return hex.EncodeToString(sum[:])
}
