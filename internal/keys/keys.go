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

// Package keys composes and parses the engine's flow keys and step keys. A flow key is
// "{shard}-{hour}-{flowID}-{token}" and a step key is "{shard}-{hour}-{flowID}-{stepID}-{token}":
//   - The shard is the index of the shard that holds the flow, at least 1.
//   - The hour is when the flow was created, in whole hours since 2000-01-01 00:00 UTC. A step key carries the hour of
//     its flow, not of the step.
//   - The ids are those of the rows, and are unique only within the shard.
//   - The token is random, and is what makes the key a secret: whoever holds the key can act on the flow. A step has a
//     token of its own.
//
// Parsing a key checks only its form. Whether the flow or step exists, and has that hour and token, is for the caller
// to check in the database. Never put a key into logs, spans or metrics: use [CorrelationID] there.
package keys

import (
	"crypto/rand"
	"encoding/hex"
	"math"
	"net/http"
	"strconv"
	"strings"

	"github.com/microbus-io/errors"
)

// NewFlowKey composes the flow key "{shard}-{hour}-{flowID}-{token}". It does not check the parts. [ParseFlowKey]
// parses the key back to them if the shard is at least 1, the hour is 0 to 2^31-1, the flow ID is not negative, and the
// token is one that RandomIdentifier(16) returned.
func NewFlowKey(shardNum, hour, flowID int, token string) string {
	return strconv.Itoa(shardNum) + "-" + strconv.Itoa(hour) + "-" + strconv.Itoa(flowID) + "-" + token
}

// NewStepKey composes the step key "{shard}-{hour}-{flowID}-{stepID}-{token}". The hour is the one that the step's flow
// was created in, and the token is the step's own. It does not check the parts. [ParseStepKey] parses the key back to
// them if the shard is at least 1, the hour is 0 to 2^31-1, the ids are not negative, and the token is one that
// RandomIdentifier(16) returned.
func NewStepKey(shardNum, hour, flowID, stepID int, token string) string {
	return strconv.Itoa(shardNum) + "-" + strconv.Itoa(hour) + "-" + strconv.Itoa(flowID) + "-" + strconv.Itoa(stepID) +
		"-" + token
}

// ParseFlowKey returns the parts of the flow key "{shard}-{hour}-{flowID}-{token}". A malformed key, a step key
// included, is a 400. Only the exact form that [NewFlowKey] composes is accepted: a sign, a leading zero, a space or an
// uppercase digit in the token makes the key malformed, so no two keys that parse name the same parts. The flow may not
// exist, nor its shard.
func ParseFlowKey(flowKey string) (shardNum int, hour int, flowID int, flowToken string, err error) {
	ids, token, err := parseKey(flowKey, 1, "invalid flow key")
	if err != nil {
		return 0, 0, 0, "", errors.Trace(err)
	}
	return ids[0], ids[1], ids[2], token, nil
}

// ParseStepKey returns the parts of the step key "{shard}-{hour}-{flowID}-{stepID}-{token}", where the hour is the one
// that the step's flow was created in. A malformed key, a flow key included, is a 400. Only the exact form that
// [NewStepKey] composes is accepted: a sign, a leading zero, a space or an uppercase digit in the token makes the key
// malformed, so no two keys that parse name the same parts. The step may not exist, nor its shard.
func ParseStepKey(stepKey string) (shardNum int, hour int, flowID int, stepID int, stepToken string, err error) {
	ids, token, err := parseKey(stepKey, 2, "invalid step key")
	if err != nil {
		return 0, 0, 0, 0, "", errors.Trace(err)
	}
	return ids[0], ids[1], ids[2], ids[3], token, nil
}

// parseKey splits a "{shard}-{hour}-{id}...-{token}" key with idCount ids, and returns the shard, the hour and the ids
// in that order, then the token; invalid names the key kind in the 400 it returns. It accepts only the canonical
// spelling the constructors produce: ParseInt also takes a '+' or leading zeros, and a key spelled that way names the
// same row under a different string, which anything keying on the key - a parked Await - never matches.
func parseKey(key string, idCount int, invalid string) ([]int, string, error) {
	parts := strings.SplitN(key, "-", idCount+3)
	if len(parts) != idCount+3 {
		return nil, "", errors.New("%s", invalid, http.StatusBadRequest)
	}
	nums := make([]int, idCount+2)
	for i, part := range parts[:idCount+2] {
		n, ok := canonicalInt(part)
		switch {
		case !ok:
			return nil, "", errors.New("%s", invalid, http.StatusBadRequest)
		case i == 0 && n < 1:
			return nil, "", errors.New("%s", invalid, http.StatusBadRequest)
		case i == 1 && n > math.MaxInt32: // the hour columns are INT: a larger value names no row, and PostgreSQL refuses to bind it
			return nil, "", errors.New("%s", invalid, http.StatusBadRequest)
		}
		nums[i] = int(n)
	}
	token := parts[idCount+2]
	if !canonicalToken(token) {
		return nil, "", errors.New("%s", invalid, http.StatusBadRequest)
	}
	return nums, token, nil
}

// canonicalToken reports whether s is spelled as RandomIdentifier(16) spells a token: 16 lowercase hex digits. A
// database comparing case-insensitively, or ignoring trailing spaces (MySQL's and SQL Server's default collations),
// matches the token's row under another spelling too, which anything keying on the key - a parked Await - never
// matches.
func canonicalToken(s string) bool {
	if len(s) != 16 {
		return false
	}
	for i := range len(s) {
		if c := s[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// canonicalInt parses s as a base-10 integer spelled exactly as strconv formats it. A segment never holds a sign:
// '-' is the separator, and a '+' is a second spelling.
func canonicalInt(s string) (int64, bool) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || strconv.FormatInt(n, 10) != s {
		return 0, false
	}
	return n, true
}

// CorrelationID returns the identifier of a flow for logs, spans and metrics: "{shard}-{hour}-{flowID}", the flow key
// without its token. Use it wherever a flow is named in telemetry, never the key, which would let a reader of the logs
// act on the flow. The correlation ID identifies the flow uniquely but grants nothing: no operation accepts it as a
// key.
//
// It is a prefix of the flow key, so someone who may list flows finds the flow by searching for the ID followed by "-",
// within its shard.
func CorrelationID(shardNum, hour, flowID int) string {
	return strconv.Itoa(shardNum) + "-" + strconv.Itoa(hour) + "-" + strconv.Itoa(flowID)
}

// RandomIdentifier returns n random lowercase hex digits, 4 bits of entropy each, from a cryptographic source. The
// token of a flow key or a step key takes an n of 16, the only length that the parsers accept. It panics if n is
// negative.
func RandomIdentifier(n int) string {
	b := make([]byte, n/2+1)
	rand.Read(b)
	return hex.EncodeToString(b)[:n]
}
