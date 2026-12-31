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

// Package memlimit reports how much memory this process may use, for sizing caches as a share of it.
//
//	limit, source := memlimit.Detect()
//	if limit == 0 {
//		// nothing could be detected; fall back to a fixed size
//	}
//
// The Go runtime's soft memory limit (GOMEMLIMIT or debug.SetMemoryLimit) comes first. If it is set, it is the answer,
// even where a container's limit or the physical memory is smaller. Otherwise, on Linux, the answer is the smallest of
// the physical memory and the memory limits on this process's cgroup and on its ancestors, with the cgroup filesystem
// mounted at /sys/fs/cgroup. On other systems, nothing else is looked at.
package memlimit

import (
	"math"
	"runtime/debug"
)

// SourceGoMemLimit, SourceCgroup, SourcePhysical and SourceNone name where a detected limit came from. SourceGoMemLimit
// also stands for a limit set with debug.SetMemoryLimit.
const (
	SourceGoMemLimit = "GOMEMLIMIT"
	SourceCgroup     = "cgroup"
	SourcePhysical   = "physical"
	SourceNone       = "none"
)

// Detect returns the memory that this process may use, in bytes, and the source that it came from. It returns 0 and
// SourceNone if nothing could be detected, which is always so outside Linux when the Go runtime has no memory limit. A
// GOMEMLIMIT of "off" or 0 counts as no limit.
//
// Detect reads the limits anew on each call, so call it once and keep the result if the size must not change.
func Detect() (int64, string) {
	if limit := debug.SetMemoryLimit(-1); limit > 0 && limit < math.MaxInt64 {
		return limit, SourceGoMemLimit
	}
	return detectSystem()
}
