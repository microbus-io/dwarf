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

// Package lru provides a small LRU cache whose entries expire. It is safe for concurrent use.
//
// A cache made with [New] holds up to a number of entries, and each expires a fixed time after it was stored:
//
//	graphs := lru.New[string, *Graph](4096, 15*time.Minute)
//	graphs.Store(key, g)
//	g, ok := graphs.Load(key)
//
// A cache made with [NewWeighted] is bounded by the total of the weights that the caller gives the entries, such as
// their size in bytes, and by their number. Each entry expires once it has not been used for the idle time:
//
//	payloads := lru.NewWeighted[int, []byte](1<<30, 65536, 5*time.Minute)
//	data, _ = payloads.LoadOrStoreWeighted(id, data, int64(len(data)))
//
// The cache has no goroutine of its own. An expired entry is never returned, but it can stay in memory, and count
// toward the bounds, until it is loaded or evicted.
package lru

import (
	"container/list"
	"sync"
	"time"
)

// Cache is an LRU cache whose entries expire. Create one with [New] or [NewWeighted]: the zero value is not usable. It
// is safe for concurrent use. Values are not copied, so all callers that load a key share its value.
type Cache[K comparable, V any] struct {
	mu         sync.Mutex
	maxWeight  int64 // total weight allowed; non-positive = no bound by weight
	maxEntries int   // entries allowed; non-positive = no bound by count
	weight     int64 // total weight held
	ttl        time.Duration
	idle       bool       // the TTL runs from an entry's last load, not from its store
	ll         *list.List // front = most-recently-used
	items      map[K]*list.Element
	now        func() time.Time // time.Now; a same-package test replaces it before use, to move time itself
}

type entry[K comparable, V any] struct {
	key      K
	value    V
	weight   int64
	lastUsed time.Time // when stored, or, for an idle TTL, last loaded
}

// New creates a cache of up to maxEntries entries, in which an entry expires once ttl has passed since it was stored,
// however often it is loaded. Storing the key again starts its time over. If maxEntries is not positive, there is no
// limit on the number of entries, and if ttl is not positive, entries do not expire.
func New[K comparable, V any](maxEntries int, ttl time.Duration) *Cache[K, V] {
	return &Cache[K, V]{
		maxEntries: maxEntries,
		ttl:        ttl,
		ll:         list.New(),
		items:      make(map[K]*list.Element),
		now:        time.Now,
	}
}

// NewWeighted creates a cache of up to maxEntries entries with a total weight of up to maxWeight, in which an entry
// expires once it has not been used for the idle time. Loading an entry, storing it and adding to its weight all count
// as a use. If either bound is not positive, that bound does not apply, and if idle is not positive, entries do not
// expire.
//
// Store each entry with StoreWeighted or LoadOrStoreWeighted, which take its weight. In a cache with an idle time, each
// call that stores an entry or adds weight also removes the expired ones.
func NewWeighted[K comparable, V any](maxWeight int64, maxEntries int, idle time.Duration) *Cache[K, V] {
	return &Cache[K, V]{
		maxWeight:  maxWeight,
		maxEntries: maxEntries,
		ttl:        idle,
		idle:       true,
		ll:         list.New(),
		items:      make(map[K]*list.Element),
		now:        time.Now,
	}
}

// Load returns the value under key and marks it as the most recently used. It reports false if the key is absent or
// expired.
func (c *Cache[K, V]) Load(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.live(key); ok {
		return el.Value.(*entry[K, V]).value, true
	}
	var zero V
	return zero, false
}

// Store stores value under key with a weight of one, replacing any value there, and evicts the least recently used
// entries until the cache fits its bounds.
func (c *Cache[K, V]) Store(key K, value V) {
	c.StoreWeighted(key, value, 1)
}

// StoreWeighted stores value under key with the given weight, replacing any value there, and evicts the least recently
// used entries until the cache fits its bounds. A value heavier than the cache's whole weight bound is not stored, and
// the entry that was under key is removed. A weight below one counts as one.
func (c *Cache[K, V]) StoreWeighted(key K, value V, weight int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	weight = max(weight, 1)
	el, ok := c.items[key]
	if c.tooHeavy(weight) {
		if ok {
			c.remove(el)
		}
		return
	}
	if ok {
		ent := el.Value.(*entry[K, V])
		c.weight += weight - ent.weight
		ent.value = value
		ent.weight = weight
		ent.lastUsed = c.now()
		c.ll.MoveToFront(el)
	} else {
		c.insert(key, value, weight)
	}
	c.evict()
}

// LoadOrStoreWeighted returns the value under key and true, and marks it as the most recently used, if the key is
// present and not expired. The value and weight given are then ignored. Otherwise it stores the given value, as
// StoreWeighted does, and returns that value and false, even if the value was too heavy to be stored.
func (c *Cache[K, V]) LoadOrStoreWeighted(key K, value V, weight int64) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.live(key); ok {
		return el.Value.(*entry[K, V]).value, true
	}
	weight = max(weight, 1)
	if !c.tooHeavy(weight) {
		c.insert(key, value, weight)
		c.evict()
	}
	return value, false
}

// AddWeight adds delta to the weight of the entry under key, which counts as a use of the entry, and evicts the least
// recently used entries until the cache fits its bounds. If the entry becomes heavier than the cache's whole weight
// bound, it is removed. AddWeight does nothing if the key is absent.
//
// An entry that has expired and was not removed yet is still present here. In a cache with an idle time, adding to its
// weight makes it available again.
func (c *Cache[K, V]) AddWeight(key K, delta int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[key]
	if !ok {
		return
	}
	ent := el.Value.(*entry[K, V])
	if c.tooHeavy(ent.weight + delta) {
		c.remove(el)
		return
	}
	ent.weight += delta
	c.weight += delta
	if c.idle {
		ent.lastUsed = c.now()
	}
	c.ll.MoveToFront(el)
	c.evict()
}

// Weight returns the total weight of the entries held, including expired ones that were not removed yet.
func (c *Cache[K, V]) Weight() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.weight
}

// Len returns the number of entries held, including expired ones that were not removed yet.
func (c *Cache[K, V]) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}

// live returns key's element if present and not expired, marking it most-recently-used and, for an idle
// TTL, used now. An expired one is removed. Must hold c.mu.
func (c *Cache[K, V]) live(key K) (*list.Element, bool) {
	el, ok := c.items[key]
	if !ok {
		return nil, false
	}
	ent := el.Value.(*entry[K, V])
	now := c.now()
	if c.ttl > 0 && now.Sub(ent.lastUsed) > c.ttl {
		c.remove(el)
		return nil, false
	}
	if c.idle {
		ent.lastUsed = now
	}
	c.ll.MoveToFront(el)
	return el, true
}

// tooHeavy reports whether a single entry of this weight exceeds the weight bound. Must hold c.mu.
func (c *Cache[K, V]) tooHeavy(weight int64) bool {
	return c.maxWeight > 0 && weight > c.maxWeight
}

// insert adds a new entry at the front. Must hold c.mu.
func (c *Cache[K, V]) insert(key K, value V, weight int64) {
	c.items[key] = c.ll.PushFront(&entry[K, V]{key: key, value: value, weight: weight, lastUsed: c.now()})
	c.weight += weight
}

// evict removes least-recently-used entries until the cache fits its bounds. With an idle TTL the list is
// also in order of last use, so expired entries collect at the back and are removed here too. Must hold c.mu.
func (c *Cache[K, V]) evict() {
	now := c.now()
	for {
		oldest := c.ll.Back()
		if oldest == nil {
			return
		}
		over := (c.maxWeight > 0 && c.weight > c.maxWeight) || (c.maxEntries > 0 && c.ll.Len() > c.maxEntries)
		expired := c.idle && c.ttl > 0 && now.Sub(oldest.Value.(*entry[K, V]).lastUsed) > c.ttl
		if !over && !expired {
			return
		}
		c.remove(oldest)
	}
}

// remove drops one entry. Must hold c.mu.
func (c *Cache[K, V]) remove(el *list.Element) {
	ent := el.Value.(*entry[K, V])
	c.ll.Remove(el)
	delete(c.items, ent.key)
	c.weight -= ent.weight
}
