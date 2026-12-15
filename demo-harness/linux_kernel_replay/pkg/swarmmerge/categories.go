// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package swarmmerge replays the real pull branches of a Linux merge window in
// category lanes, merges the lane tips in a K-ary tournament, and scores the
// result against the tree Linus produced.
package swarmmerge

import (
	"fmt"
	"path"
	"slices"
	"strings"
)

const (
	// MinCategories is the smallest accepted --categories value.
	MinCategories = 5
	// MaxCategories is the largest accepted --categories value.
	MaxCategories = 8
	// DefaultCategories is the default --categories value.
	DefaultCategories = 8
	// MinActiveLanes is the smallest number of non-empty lanes a plan may have.
	MinActiveLanes = 2

	// FallbackCategory receives pulls whose files match no active prefix.
	FallbackCategory = "uapi-build"

	// ConflictTextual marks a conflicted file that no replayed branch renamed away.
	ConflictTextual = "textual"
	// ConflictDeleteModify marks a conflicted file that a replayed branch renamed away.
	ConflictDeleteModify = "delete-modify"
	// ConflictTable marks a conflicted build or table file such as Kconfig or MAINTAINERS.
	ConflictTable = "table"
)

// CategorySpec defines one category lane and the paths that select it.
type CategorySpec struct {
	Index    int      `json:"index"`
	Name     string   `json:"name"`
	Prefixes []string `json:"prefixes"`
	// Exact lists whole paths, for headers and root files whose name is a prefix of unrelated files.
	Exact       []string `json:"exact,omitempty"`
	Description string   `json:"description"`
}

var canonicalCategories = []CategorySpec{
	{Index: 1, Name: "sched", Prefixes: []string{"kernel/sched/", "include/linux/sched"}, Description: "Scheduler"},
	{Index: 2, Name: "mm", Prefixes: []string{"mm/", "include/linux/mm_", "include/linux/mmu_"}, Exact: []string{"include/linux/mm.h", "include/linux/mmzone.h"}, Description: "Memory management"},
	{Index: 3, Name: "fs", Prefixes: []string{"fs/", "include/linux/fs_", "include/linux/fs/"}, Exact: []string{"include/linux/fs.h"}, Description: "Filesystems"},
	{Index: 4, Name: "net", Prefixes: []string{"net/", "include/net/", "include/linux/skbuff.h", "drivers/net/"}, Description: "Networking stack and network drivers"},
	{Index: 5, Name: FallbackCategory, Prefixes: []string{"include/uapi/", "tools/", "scripts/", "Documentation/", "lib/", "rust/", "samples/", "init/", "io_uring/", "ipc/", "include/"}, Exact: []string{"Kconfig", "Makefile"}, Description: "UAPI, build files, tools, documentation, and shared headers"},
	{Index: 6, Name: "trace-bpf", Prefixes: []string{"kernel/trace/", "kernel/bpf/", "security/", "kernel/"}, Description: "Tracing, BPF, security, and core kernel"},
	{Index: 7, Name: "arch-refactor", Prefixes: []string{"arch/", "drivers/base/", "virt/"}, Description: "Architectures, driver core, and virtualization"},
	{Index: 8, Name: "drivers-hotspots", Prefixes: []string{"drivers/", "sound/", "block/", "crypto/", "MAINTAINERS"}, Description: "Drivers, sound, block, crypto, and MAINTAINERS"},
}

// CategoriesForCount returns the first count canonical categories for count in [5, 8].
func CategoriesForCount(count int) ([]CategorySpec, error) {
	if count < MinCategories || count > MaxCategories {
		return nil, fmt.Errorf("categories must be in [%d, %d], got %d", MinCategories, MaxCategories, count)
	}
	out := make([]CategorySpec, count)
	for i := range count {
		spec := canonicalCategories[i]
		spec.Prefixes = slices.Clone(spec.Prefixes)
		spec.Exact = slices.Clone(spec.Exact)
		out[i] = spec
	}
	return out, nil
}

// MatchPathCategory returns the active category with the longest matching entry
// for repoPath, with equal-length matches going to the earlier category.
func MatchPathCategory(repoPath string, active []CategorySpec) (string, bool) {
	best, bestLen := "", 0
	for _, cat := range active {
		for _, prefix := range cat.Prefixes {
			if len(prefix) > bestLen && strings.HasPrefix(repoPath, prefix) {
				best, bestLen = cat.Name, len(prefix)
			}
		}
		for _, exact := range cat.Exact {
			if len(exact) > bestLen && repoPath == exact {
				best, bestLen = cat.Name, len(exact)
			}
		}
	}
	return best, bestLen > 0
}

// CategorizePull returns the active category that owns the most of files, with
// ties going to the earlier category. A file that matches no active category
// counts for FallbackCategory, so every pull lands in a lane for any --categories.
func CategorizePull(files []string, active []CategorySpec) string {
	counts := make(map[string]int, len(active))
	top := 0
	for _, f := range files {
		name, ok := MatchPathCategory(f, active)
		if !ok {
			name = FallbackCategory
		}
		counts[name]++
		top = max(top, counts[name])
	}
	if top == 0 {
		return FallbackCategory
	}
	for _, cat := range active {
		if counts[cat.Name] == top {
			return cat.Name
		}
	}
	return FallbackCategory
}

// IsTablePath reports whether repoPath is a build or table file that many branches append to.
func IsTablePath(repoPath string) bool {
	base := path.Base(repoPath)
	switch base {
	case "Kconfig", "Makefile", "Kbuild", "MAINTAINERS":
		return true
	}
	return strings.HasPrefix(base, "Kconfig.") || strings.HasSuffix(base, ".tbl")
}

// ClassifyConflict names the kind of one conflicted path. jj-server status lists
// only paths, so a deleted side is known only when the unit found the file under
// its new name in its own tree; renamedAway reports that.
func ClassifyConflict(repoPath string, renamedAway bool) string {
	if renamedAway {
		return ConflictDeleteModify
	}
	if IsTablePath(repoPath) {
		return ConflictTable
	}
	return ConflictTextual
}
