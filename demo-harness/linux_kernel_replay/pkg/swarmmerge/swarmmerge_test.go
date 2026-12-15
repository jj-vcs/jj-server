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

package swarmmerge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/grpcwire"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/livewindow"
)

// hermeticGitEnv keeps host and user git configuration out of the fixture and
// forces safe.bareRepository=explicit, the setting that breaks `git -C <bare>`.
func hermeticGitEnv() []string {
	return append(os.Environ(),
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_CONFIG_SYSTEM=/dev/null",
		"GIT_CONFIG_COUNT=1",
		"GIT_CONFIG_KEY_0=safe.bareRepository",
		"GIT_CONFIG_VALUE_0=explicit",
		"GIT_AUTHOR_NAME=Kernel Dev",
		"GIT_AUTHOR_EMAIL=dev@kernel.example",
		"GIT_COMMITTER_NAME=Kernel Dev",
		"GIT_COMMITTER_EMAIL=dev@kernel.example",
	)
}

// useHermeticGit applies hermeticGitEnv to the code under test too.
func useHermeticGit(t *testing.T) {
	t.Helper()
	t.Setenv("GIT_CONFIG_GLOBAL", "/dev/null")
	t.Setenv("GIT_CONFIG_SYSTEM", "/dev/null")
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "safe.bareRepository")
	t.Setenv("GIT_CONFIG_VALUE_0", "explicit")
}

// gitIn runs git in a worktree and fails the test on a non-zero exit.
func gitIn(t *testing.T, dir string, args ...string) string {
	t.Helper()
	out, err := gitTry(t, dir, args...)
	if err != nil {
		t.Fatalf("git -C %q %v failed: %v\n%s", dir, args, err, out)
	}
	return out
}

func gitTry(t *testing.T, dir string, args ...string) (string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", append([]string{"-C", dir}, args...)...)
	cmd.Env = hermeticGitEnv()
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func writeFile(t *testing.T, root, rel, content string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("os.MkdirAll(%q) failed: %v", filepath.Dir(full), err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatalf("os.WriteFile(%q) failed: %v", full, err)
	}
}

func numberedLines(prefix string, n int) string {
	var b strings.Builder
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&b, "%s line %d\n", prefix, i)
	}
	return b.String()
}

// windowFixture is a real Git history shaped like a small merge window.
type windowFixture struct {
	dir         string
	bare        string
	since       string
	end         string
	sharedTopic string
	tips        map[string]string
	merges      map[string]string
}

// newWindowFixture builds the history with git commands only:
//
//	v9.0-rc7 -- v9.0 -- M(sched-a) -- M(mm-topic) -- M(fs-topic, conflict resolved by hand)
//	  -- direct commit -- M(fs-rename) -- M(fs-edit-old) -- M(net-mid) -- M(drv-a, drv-b)
//	  -- M(arch-a) -- M(trace-b) [v9.1-rc1] -- one later commit
//
// Every topic branch forks from v9.0 except net-mid, which forks from mainline
// after the first window merge. arch-a and trace-b both sit on shared-topic.
func newWindowFixture(t *testing.T) *windowFixture {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "linux")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("os.MkdirAll(%q) failed: %v", dir, err)
	}
	fx := &windowFixture{dir: dir, tips: map[string]string{}, merges: map[string]string{}}
	commit := func(msg string) {
		gitIn(t, dir, "add", "-A")
		gitIn(t, dir, "commit", "-q", "-m", msg)
	}
	branch := func(name, from string, edit func()) {
		gitIn(t, dir, "checkout", "-q", "-b", name, from)
		edit()
		commit(name + ": change")
		fx.tips[name] = gitIn(t, dir, "rev-parse", "HEAD")
		gitIn(t, dir, "checkout", "-q", "main")
	}
	pull := func(name string, branches ...string) {
		args := append([]string{"merge", "-q", "--no-ff", "-m", "Merge tag '" + name + "'"}, branches...)
		gitIn(t, dir, args...)
		fx.merges[name] = gitIn(t, dir, "rev-parse", "HEAD")
	}

	gitIn(t, dir, "init", "-q", "-b", "main")
	writeFile(t, dir, "kernel/sched/core.c", numberedLines("sched", 8))
	writeFile(t, dir, "mm/slab.c", numberedLines("slab", 8))
	writeFile(t, dir, "fs/inode.c", numberedLines("inode", 8))
	writeFile(t, dir, "fs/old_name.c", numberedLines("old name", 12))
	writeFile(t, dir, "net/core/dev.c", numberedLines("dev", 8))
	writeFile(t, dir, "drivers/gpu/a.c", numberedLines("gpu a", 8))
	writeFile(t, dir, "arch/x86/boot.c", numberedLines("boot", 8))
	writeFile(t, dir, "include/linux/shared.h", "shared line 1\nshared line 2\nshared line 3\n")
	writeFile(t, dir, "Makefile", "VERSION = 9\n")
	writeFile(t, dir, "MAINTAINERS", "KERNEL\n")
	commit("base")
	gitIn(t, dir, "tag", "v9.0-rc7")
	writeFile(t, dir, "Makefile", "VERSION = 9\nPATCHLEVEL = 0\n")
	commit("Linux 9.0")
	gitIn(t, dir, "tag", "v9.0")
	fx.since = gitIn(t, dir, "rev-parse", "HEAD")

	branch("sched-a", "v9.0", func() { writeFile(t, dir, "kernel/sched/core.c", numberedLines("sched", 8)+"sched-a\n") })
	branch("mm-topic", "v9.0", func() {
		writeFile(t, dir, "mm/slab.c", numberedLines("slab", 8)+"mm-topic\n")
		writeFile(t, dir, "mm/page.c", "page\n")
		writeFile(t, dir, "include/linux/shared.h", "shared line 1\nshared line 2 from mm\nshared line 3\n")
	})
	branch("fs-topic", "v9.0", func() {
		writeFile(t, dir, "fs/inode.c", numberedLines("inode", 8)+"fs-topic\n")
		writeFile(t, dir, "fs/super.c", "super\n")
		writeFile(t, dir, "include/linux/shared.h", "shared line 1\nshared line 2 from fs\nshared line 3\n")
	})
	branch("fs-rename", "v9.0", func() { gitIn(t, dir, "mv", "fs/old_name.c", "fs/new_name.c") })
	branch("fs-edit-old", "v9.0", func() {
		writeFile(t, dir, "fs/old_name.c", numberedLines("old name", 12)+"edited under the old name\n")
	})
	branch("drv-a", "v9.0", func() { writeFile(t, dir, "drivers/gpu/a.c", numberedLines("gpu a", 8)+"drv-a\n") })
	branch("drv-b", "v9.0", func() { writeFile(t, dir, "drivers/gpu/b.c", "gpu b\n") })
	branch("shared-topic", "v9.0", func() { writeFile(t, dir, "include/linux/topic.h", "topic\n") })
	fx.sharedTopic = fx.tips["shared-topic"]
	branch("arch-a", "shared-topic", func() {
		writeFile(t, dir, "arch/x86/boot.c", numberedLines("boot", 8)+"arch-a\n")
		writeFile(t, dir, "arch/x86/extra.c", "extra\n")
	})
	branch("trace-b", "shared-topic", func() {
		writeFile(t, dir, "kernel/trace/t.c", "t\n")
		writeFile(t, dir, "kernel/trace/u.c", "u\n")
	})

	pull("sched-a", "sched-a")
	branch("net-mid", "main", func() { writeFile(t, dir, "net/core/dev.c", numberedLines("dev", 8)+"net-mid\n") })
	pull("mm-topic", "mm-topic")
	if out, err := gitTry(t, dir, "merge", "-q", "--no-ff", "-m", "Merge tag 'fs-topic'", "fs-topic"); err == nil {
		t.Fatalf("git merge fs-topic succeeded, want a real conflict in include/linux/shared.h:\n%s", out)
	}
	writeFile(t, dir, "include/linux/shared.h", "shared line 1\nshared line 2 from mm and fs\nshared line 3\n")
	gitIn(t, dir, "add", "-A")
	gitIn(t, dir, "commit", "-q", "--no-edit")
	fx.merges["fs-topic"] = gitIn(t, dir, "rev-parse", "HEAD")
	writeFile(t, dir, "Makefile", "VERSION = 9\nPATCHLEVEL = 1\n")
	commit("direct mainline fix")
	pull("fs-rename", "fs-rename")
	pull("fs-edit-old", "fs-edit-old")
	pull("net-mid", "net-mid")
	pull("drivers", "drv-a", "drv-b")
	pull("arch-a", "arch-a")
	pull("trace-b", "trace-b")
	gitIn(t, dir, "tag", "v9.1-rc1")
	fx.end = gitIn(t, dir, "rev-parse", "HEAD")
	writeFile(t, dir, "Makefile", "VERSION = 9\nPATCHLEVEL = 1\nEXTRAVERSION = -rc1+\n")
	commit("after rc1")

	fx.bare = filepath.Join(t.TempDir(), "linux.git")
	cmd := exec.CommandContext(t.Context(), "git", "clone", "-q", "--bare", dir, fx.bare)
	cmd.Env = hermeticGitEnv()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git clone --bare failed: %v\n%s", err, out)
	}
	return fx
}

func (fx *windowFixture) extract(t *testing.T, mutate func(*ExtractOptions)) (*SwarmPlan, error) {
	t.Helper()
	opts := ExtractOptions{GitBin: "git", RepoDir: fx.dir, Categories: 8, MergeArity: 4, RebaseTurbulencePct: 25}
	if mutate != nil {
		mutate(&opts)
	}
	return ExtractSwarmPlan(t.Context(), opts)
}

func (fx *windowFixture) mustExtract(t *testing.T, mutate func(*ExtractOptions)) *SwarmPlan {
	t.Helper()
	plan, err := fx.extract(t, mutate)
	if err != nil {
		t.Fatalf("ExtractSwarmPlan() unexpected error: %v", err)
	}
	return plan
}

func lanePullNames(t *testing.T, fx *windowFixture, plan *SwarmPlan) map[string][]string {
	t.Helper()
	nameByMerge := make(map[string]string, len(fx.merges))
	for name, oid := range fx.merges {
		nameByMerge[oid] = name
	}
	out := make(map[string][]string, len(plan.Lanes))
	for _, lane := range plan.Lanes {
		for _, pull := range lane.Pulls {
			out[lane.Category] = append(out[lane.Category], nameByMerge[pull.MergeOID])
		}
	}
	return out
}

func findPull(t *testing.T, plan *SwarmPlan, mergeOID string) PullRecord {
	t.Helper()
	for _, lane := range plan.Lanes {
		for _, pull := range lane.Pulls {
			if pull.MergeOID == mergeOID {
				return pull
			}
		}
	}
	t.Fatalf("plan has no pull with merge OID %s", mergeOID)
	return PullRecord{}
}

// listRepoFiles returns every file under the git directory with its size, to prove that
// extraction creates, removes, and resizes no file. Modification times are left out,
// because git refreshes the time of an existing object that a merge preview produces again.
func listRepoFiles(t *testing.T, gitDir string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(gitDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			info, iErr := d.Info()
			if iErr != nil {
				return iErr
			}
			out = append(out, fmt.Sprintf("%s %d", p, info.Size()))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("filepath.WalkDir(%q) failed: %v", gitDir, err)
	}
	slices.Sort(out)
	return out
}

func TestExtractSwarmPlanFromRealMergeTopology(t *testing.T) {
	useHermeticGit(t)
	fx := newWindowFixture(t)
	before := listRepoFiles(t, filepath.Join(fx.dir, ".git"))
	plan := fx.mustExtract(t, nil)
	if after := listRepoFiles(t, filepath.Join(fx.dir, ".git")); !slices.Equal(before, after) {
		t.Errorf("ExtractSwarmPlan() changed files under .git; before %d entries, after %d entries", len(before), len(after))
	}

	// The window flags are empty, so the window must come from the v*-rc1 tag and the release before it.
	if plan.SinceRef != "v9.0" || plan.EndRef != "v9.1-rc1" || plan.SinceOID != fx.since || plan.EndOID != fx.end {
		t.Errorf("default window = %s (%s) .. %s (%s), want v9.0 (%s) .. v9.1-rc1 (%s)",
			plan.SinceRef, plan.SinceOID, plan.EndRef, plan.EndOID, fx.since, fx.end)
	}

	counts := map[string]int{
		"pulls_total": plan.PullsTotal, "pulls_included": plan.PullsIncluded, "pulls_excluded": plan.PullsExcluded,
		"pulls_dropped_by_lane_cap": plan.PullsDroppedByCap, "commits_included": plan.CommitsIncluded, "commits_excluded": plan.CommitsExcluded,
		"direct_commits_skipped": plan.DirectCommitsSkipped, "pulls_linus_conflicted": plan.PullsLinusConflicted, "octopus_pulls": plan.OctopusPulls,
	}
	wantCounts := map[string]int{
		"pulls_total": 9, "pulls_included": 8, "pulls_excluded": 1, "pulls_dropped_by_lane_cap": 0, "commits_included": 10, "commits_excluded": 1,
		"direct_commits_skipped": 1, "pulls_linus_conflicted": 1, "octopus_pulls": 1,
	}
	if !reflect.DeepEqual(counts, wantCounts) {
		t.Errorf("plan counts = %v, want %v", counts, wantCounts)
	}

	// net-mid contains window mainline and must be absent; trace-b only shares a topic branch with arch-a and must be present.
	wantLanes := map[string][]string{
		"sched":            {"sched-a"},
		"mm":               {"mm-topic"},
		"fs":               {"fs-topic", "fs-rename", "fs-edit-old"},
		"trace-bpf":        {"trace-b"},
		"arch-refactor":    {"arch-a"},
		"drivers-hotspots": {"drivers"},
	}
	if got := lanePullNames(t, fx, plan); !reflect.DeepEqual(got, wantLanes) {
		t.Errorf("lanes = %v, want %v", got, wantLanes)
	}

	fsTopic := findPull(t, plan, fx.merges["fs-topic"])
	if !fsTopic.LinusConflict || !slices.Equal(fsTopic.LinusConflictPaths, []string{"include/linux/shared.h"}) {
		t.Errorf("fs-topic pull linus_conflict = (%t, %v), want (true, [include/linux/shared.h])", fsTopic.LinusConflict, fsTopic.LinusConflictPaths)
	}
	if mm := findPull(t, plan, fx.merges["mm-topic"]); mm.LinusConflict {
		t.Errorf("mm-topic pull linus_conflict = true, want false")
	}
	traceB := findPull(t, plan, fx.merges["trace-b"])
	if !slices.Equal(traceB.MergeBases, []string{fx.sharedTopic}) || traceB.CommitsBrought != 1 {
		t.Errorf("trace-b pull = (merge_bases %v, commits_brought %d), want ([%s], 1)", traceB.MergeBases, traceB.CommitsBrought, fx.sharedTopic)
	}
	octopus := findPull(t, plan, fx.merges["drivers"])
	if !slices.Equal(octopus.Tips, []string{fx.tips["drv-a"], fx.tips["drv-b"]}) {
		t.Errorf("octopus pull tips = %v, want [%s %s]", octopus.Tips, fx.tips["drv-a"], fx.tips["drv-b"])
	}

	wantRenames := map[string]string{"fs/old_name.c": "fs/new_name.c"}
	if !reflect.DeepEqual(plan.RenameMap, wantRenames) {
		t.Errorf("rename_map = %v, want %v", plan.RenameMap, wantRenames)
	}
	if got := findPull(t, plan, fx.merges["fs-rename"]).Renames; !reflect.DeepEqual(got, wantRenames) {
		t.Errorf("fs-rename pull renames = %v, want %v", got, wantRenames)
	}

	// The closure is since, every replayed tip, and the shared topic commit that
	// becomes the common ancestor when the arch and trace lanes meet in a merge node.
	wantClosure := []string{fx.since, fx.sharedTopic}
	for _, name := range []string{"sched-a", "mm-topic", "fs-topic", "fs-rename", "fs-edit-old", "drv-a", "drv-b", "arch-a", "trace-b"} {
		wantClosure = append(wantClosure, fx.tips[name])
	}
	slices.Sort(wantClosure)
	if !slices.Equal(plan.ClosureOIDs, wantClosure) {
		t.Errorf("closure_oids = %v, want %v", plan.ClosureOIDs, wantClosure)
	}
	if plan.ClosureDepthBoundHit {
		t.Errorf("closure_depth_bound_hit = true, want false")
	}
	for _, oid := range plan.ClosureOIDs {
		if _, err := gitTry(t, fx.dir, "cat-file", "-e", oid+"^{commit}"); err != nil {
			t.Errorf("closure OID %s is not a commit of the repository: %v", oid, err)
		}
	}

	// 6 lanes at 25%: the two lanes after the largest rebase, each onto a lane that does not.
	wantOps := []RebaseTurbulenceOp{
		{SourceCategory: "mm", TargetCategory: "trace-bpf", AfterPullIndex: 1},
		{SourceCategory: "sched", TargetCategory: "fs", AfterPullIndex: 1},
	}
	if len(plan.RebaseOps) != len(wantOps) {
		t.Fatalf("len(rebase_ops) = %d, want %d: %+v", len(plan.RebaseOps), len(wantOps), plan.RebaseOps)
	}
	for i, want := range wantOps {
		got := plan.RebaseOps[i]
		if got.SourceCategory != want.SourceCategory || got.TargetCategory != want.TargetCategory || got.AfterPullIndex != want.AfterPullIndex {
			t.Errorf("rebase_ops[%d] = %+v, want source %s target %s after %d", i, got, want.SourceCategory, want.TargetCategory, want.AfterPullIndex)
		}
	}
	if plan.Reduction.InputCount != 6 || plan.Reduction.TotalRounds != 2 || plan.Reduction.RootNodeID != "r2_m0" {
		t.Errorf("reduction = (inputs %d, rounds %d, root %s), want (6, 2, r2_m0)", plan.Reduction.InputCount, plan.Reduction.TotalRounds, plan.Reduction.RootNodeID)
	}

	raw, err := json.Marshal(plan)
	if err != nil {
		t.Fatalf("json.Marshal(plan) failed: %v", err)
	}
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(raw, &keys); err != nil {
		t.Fatalf("json.Unmarshal(plan) failed: %v", err)
	}
	for _, key := range []string{"since_oid", "end_oid", "since_ref", "end_ref", "pulls_total", "pulls_included", "pulls_excluded", "commits_included",
		"commits_excluded", "direct_commits_skipped", "pulls_linus_conflicted", "octopus_pulls", "lanes", "rename_map", "closure_oids", "reduction", "rebase_ops"} {
		if _, ok := keys[key]; !ok {
			t.Errorf("plan JSON is missing key %q", key)
		}
	}
}

func TestExtractSwarmPlanFromBareCloneMatchesWorktree(t *testing.T) {
	useHermeticGit(t)
	fx := newWindowFixture(t)
	// With safe.bareRepository=explicit, discovery with -C must fail, or this test proves nothing.
	if out, err := gitTry(t, fx.bare, "rev-parse", "--git-dir"); err == nil {
		t.Fatalf("git -C <bare> rev-parse --git-dir = %q, want a safe.bareRepository failure", out)
	}
	if err := ValidateRepoDir(t.Context(), "git", fx.bare); err != nil {
		t.Fatalf("ValidateRepoDir(bare clone) = %v, want nil", err)
	}
	wantGitDir, err := filepath.EvalSymlinks(fx.bare)
	if err != nil {
		t.Fatalf("filepath.EvalSymlinks(%q) failed: %v", fx.bare, err)
	}
	if repo, err := openGitRepo(t.Context(), "git", fx.bare); err != nil || repo.gitDir != wantGitDir {
		t.Errorf("openGitRepo(bare clone) = (%+v, %v), want git dir %q", repo, err, wantGitDir)
	}
	before := listRepoFiles(t, fx.bare)
	fromBare := fx.mustExtract(t, func(o *ExtractOptions) { o.RepoDir = fx.bare })
	if after := listRepoFiles(t, fx.bare); !slices.Equal(before, after) {
		t.Errorf("ExtractSwarmPlan(bare clone) changed files in the repository; before %d entries, after %d entries", len(before), len(after))
	}
	fromWorktree := fx.mustExtract(t, nil)
	if !reflect.DeepEqual(fromBare, fromWorktree) {
		t.Errorf("plan from bare clone differs from plan from worktree:\nbare:     %+v\nworktree: %+v", fromBare, fromWorktree)
	}
}

func TestExtractSwarmPlanWindowAndLaneOptions(t *testing.T) {
	useHermeticGit(t)
	fx := newWindowFixture(t)

	t.Run("explicit_refs_are_used_as_given", func(t *testing.T) {
		plan := fx.mustExtract(t, func(o *ExtractOptions) { o.SinceRef, o.EndRef = "v9.0", "HEAD" })
		if plan.SinceRef != "v9.0" || plan.EndRef != "HEAD" || plan.DirectCommitsSkipped != 2 {
			t.Errorf("window = %s..%s with %d direct commits, want v9.0..HEAD with 2", plan.SinceRef, plan.EndRef, plan.DirectCommitsSkipped)
		}
	})

	t.Run("fewer_categories_send_unmatched_pulls_to_the_fallback_lane", func(t *testing.T) {
		plan := fx.mustExtract(t, func(o *ExtractOptions) { o.Categories = 5 })
		want := map[string][]string{
			"sched":      {"sched-a"},
			"mm":         {"mm-topic"},
			"fs":         {"fs-topic", "fs-rename", "fs-edit-old"},
			"uapi-build": {"drivers", "arch-a", "trace-b"},
		}
		if got := lanePullNames(t, fx, plan); !reflect.DeepEqual(got, want) {
			t.Errorf("lanes with 5 categories = %v, want %v", got, want)
		}
		if plan.PullsIncluded != 8 {
			t.Errorf("pulls_included with 5 categories = %d, want 8", plan.PullsIncluded)
		}
	})

	t.Run("lane_cap_drops_later_pulls", func(t *testing.T) {
		plan := fx.mustExtract(t, func(o *ExtractOptions) { o.MaxPullsPerLane = 1 })
		if plan.PullsIncluded != 6 || plan.PullsDroppedByCap != 2 || plan.PullsExcluded != 1 {
			t.Errorf("capped plan = (included %d, dropped %d, excluded %d), want (6, 2, 1)", plan.PullsIncluded, plan.PullsDroppedByCap, plan.PullsExcluded)
		}
		if got := lanePullNames(t, fx, plan)["fs"]; !slices.Equal(got, []string{"fs-topic"}) {
			t.Errorf("capped fs lane = %v, want [fs-topic]", got)
		}
		if slices.Contains(plan.ClosureOIDs, fx.tips["fs-rename"]) {
			t.Errorf("closure_oids contains the tip of a pull the cap dropped")
		}
	})

	t.Run("no_turbulence_keeps_the_same_closure", func(t *testing.T) {
		calm := fx.mustExtract(t, func(o *ExtractOptions) { o.RebaseTurbulencePct = 0 })
		turbulent := fx.mustExtract(t, nil)
		if len(calm.RebaseOps) != 0 || !slices.Equal(calm.ClosureOIDs, turbulent.ClosureOIDs) {
			t.Errorf("0%% turbulence plan = (%d rebase ops, closure %v), want (0, %v)", len(calm.RebaseOps), calm.ClosureOIDs, turbulent.ClosureOIDs)
		}
	})

	errorCases := []struct {
		name     string
		mutate   func(*ExtractOptions)
		wantText string
	}{
		{name: "window_with_one_lane", mutate: func(o *ExtractOptions) { o.SinceRef, o.EndRef = fx.merges["drivers"], fx.merges["arch-a"] }, wantText: "need at least 2"},
		{name: "window_without_pulls", mutate: func(o *ExtractOptions) { o.SinceRef, o.EndRef = "v9.1-rc1", "HEAD" }, wantText: "no pull merges"},
		{name: "unknown_since_ref", mutate: func(o *ExtractOptions) { o.SinceRef = "v0.0-missing" }, wantText: "v0.0-missing"},
		{name: "since_ref_on_a_side_branch", mutate: func(o *ExtractOptions) { o.SinceRef, o.EndRef = fx.tips["fs-topic"], "v9.1-rc1" },
			wantText: "--since-ref must be on the first-parent chain of --end-ref"},
		{name: "since_ref_newer_than_the_window_start", mutate: func(o *ExtractOptions) { o.SinceRef, o.EndRef = fx.tips["net-mid"], "v9.1-rc1" },
			wantText: "--since-ref must be on the first-parent chain of --end-ref"},
		{name: "categories_below_range", mutate: func(o *ExtractOptions) { o.Categories = 4 }, wantText: "categories must be in"},
		{name: "negative_lane_cap", mutate: func(o *ExtractOptions) { o.MaxPullsPerLane = -1 }, wantText: "swarm-max-pulls-per-lane"},
		{name: "turbulence_above_range", mutate: func(o *ExtractOptions) { o.RebaseTurbulencePct = 51 }, wantText: "rebase-turbulence-pct"},
	}
	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := fx.extract(t, tc.mutate); err == nil || !strings.Contains(err.Error(), tc.wantText) {
				t.Errorf("ExtractSwarmPlan() error = %v, want an error containing %q", err, tc.wantText)
			}
		})
	}

	t.Run("default_window_needs_an_rc1_tag", func(t *testing.T) {
		untagged := filepath.Join(t.TempDir(), "untagged")
		if err := os.MkdirAll(untagged, 0o755); err != nil {
			t.Fatalf("os.MkdirAll(%q) failed: %v", untagged, err)
		}
		gitIn(t, untagged, "init", "-q", "-b", "main")
		writeFile(t, untagged, "Makefile", "VERSION = 1\n")
		gitIn(t, untagged, "add", "-A")
		gitIn(t, untagged, "commit", "-q", "-m", "only commit")
		_, err := ExtractSwarmPlan(t.Context(), ExtractOptions{GitBin: "git", RepoDir: untagged, Categories: 8, MergeArity: 4})
		if err == nil || !strings.Contains(err.Error(), "v*-rc1") {
			t.Errorf("ExtractSwarmPlan(no tags) error = %v, want an error naming the missing v*-rc1 tag", err)
		}
	})
}

func TestValidateRepoDirStrictFailClosed(t *testing.T) {
	useHermeticGit(t)
	fx := newWindowFixture(t)
	nonGitDir := t.TempDir()
	missingDir := filepath.Join(t.TempDir(), "does-not-exist")
	plainFile := filepath.Join(t.TempDir(), "regular.txt")
	if err := os.WriteFile(plainFile, []byte("not a dir"), 0o644); err != nil {
		t.Fatalf("os.WriteFile(%q) failed: %v", plainFile, err)
	}

	linked := filepath.Join(t.TempDir(), "linked-worktree")
	gitIn(t, fx.dir, "worktree", "add", "-q", "-b", "linked", linked)
	if !isRegularFile(filepath.Join(linked, ".git")) {
		t.Fatalf("git worktree add did not create a .git file in %q", linked)
	}
	brokenGitFile := t.TempDir()
	writeFile(t, brokenGitFile, ".git", "not a gitdir line\n")
	danglingGitFile := t.TempDir()
	writeFile(t, danglingGitFile, ".git", "gitdir: ../no-such-git-dir\n")

	tests := []struct {
		name    string
		repoDir string
		wantErr error
	}{
		{name: "linked_worktree_with_git_file", repoDir: linked, wantErr: nil},
		{name: "git_file_without_gitdir_line", repoDir: brokenGitFile, wantErr: ErrInvalidRepoDir},
		{name: "git_file_with_missing_target", repoDir: danglingGitFile, wantErr: ErrInvalidRepoDir},
		{name: "empty_string", repoDir: "", wantErr: ErrEmptyRepoDir},
		{name: "whitespace_only", repoDir: "   \t ", wantErr: ErrEmptyRepoDir},
		{name: "missing_directory", repoDir: missingDir, wantErr: ErrInvalidRepoDir},
		{name: "non_git_directory", repoDir: nonGitDir, wantErr: ErrInvalidRepoDir},
		{name: "regular_file_path", repoDir: plainFile, wantErr: ErrInvalidRepoDir},
		{name: "worktree_clone", repoDir: fx.dir, wantErr: nil},
		{name: "bare_clone", repoDir: fx.bare, wantErr: nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateRepoDir(t.Context(), "git", tc.repoDir)
			if tc.wantErr == nil {
				if err != nil {
					t.Errorf("ValidateRepoDir(%q) = %v, want nil", tc.repoDir, err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("ValidateRepoDir(%q) = %v, want errors.Is(%v)", tc.repoDir, err, tc.wantErr)
			}
		})
	}

	// The linked worktree has the same history, so it must give the same plan as the main worktree.
	fromLinked := fx.mustExtract(t, func(o *ExtractOptions) { o.RepoDir = linked })
	if fromMain := fx.mustExtract(t, nil); !reflect.DeepEqual(fromLinked, fromMain) {
		t.Errorf("plan from linked worktree differs from plan from main worktree:\nlinked: %+v\nmain:   %+v", fromLinked, fromMain)
	}
}

func TestCategorizePaths(t *testing.T) {
	all, err := CategoriesForCount(8)
	if err != nil {
		t.Fatalf("CategoriesForCount(8) error: %v", err)
	}
	five, err := CategoriesForCount(5)
	if err != nil {
		t.Fatalf("CategoriesForCount(5) error: %v", err)
	}
	pathCases := []struct {
		path   string
		active []CategorySpec
		want   string
	}{
		{path: "kernel/sched/core.c", active: all, want: "sched"},
		{path: "include/linux/sched/signal.h", active: all, want: "sched"},
		{path: "include/linux/mm_types.h", active: all, want: "mm"},
		{path: "include/linux/mm.h", active: all, want: "mm"},
		{path: "include/linux/mmzone.h", active: all, want: "mm"},
		{path: "include/linux/mmu_notifier.h", active: all, want: "mm"},
		{path: "include/linux/mmc/host.h", active: all, want: "uapi-build"},
		{path: "include/linux/mman.h", active: all, want: "uapi-build"},
		{path: "fs/ext4/inode.c", active: all, want: "fs"},
		{path: "include/linux/fs.h", active: all, want: "fs"},
		{path: "include/linux/fs_context.h", active: all, want: "fs"},
		{path: "include/linux/fs/super.h", active: all, want: "fs"},
		{path: "include/linux/fsnotify.h", active: all, want: "uapi-build"},
		{path: "include/linux/fsl/mc.h", active: all, want: "uapi-build"},
		{path: "Kconfig", active: all, want: "uapi-build"},
		{path: "Makefile.extra", active: all, want: ""},
		{path: "Kconfig.debug", active: all, want: ""},
		{path: "drivers/net/ethernet/intel/e1000/main.c", active: all, want: "net"},
		{path: "include/net/tcp.h", active: all, want: "net"},
		{path: "include/linux/topic.h", active: all, want: "uapi-build"},
		{path: "Makefile", active: all, want: "uapi-build"},
		{path: "kernel/fork.c", active: all, want: "trace-bpf"},
		{path: "drivers/base/core.c", active: all, want: "arch-refactor"},
		{path: "drivers/gpu/drm/Makefile", active: all, want: "drivers-hotspots"},
		{path: "MAINTAINERS", active: all, want: "drivers-hotspots"},
		{path: "usr/gen_init_cpio.c", active: all, want: ""},
		{path: "drivers/gpu/a.c", active: five, want: ""},
		{path: "kernel/fork.c", active: five, want: ""},
	}
	for _, tc := range pathCases {
		got, ok := MatchPathCategory(tc.path, tc.active)
		if got != tc.want || ok != (tc.want != "") {
			t.Errorf("MatchPathCategory(%q, %d categories) = (%q, %t), want (%q, %t)", tc.path, len(tc.active), got, ok, tc.want, tc.want != "")
		}
	}

	oneMMFiftyDrivers := []string{"mm/slab.c"}
	for i := range 50 {
		oneMMFiftyDrivers = append(oneMMFiftyDrivers, fmt.Sprintf("drivers/gpu/file%d.c", i))
	}
	pullCases := []struct {
		name   string
		files  []string
		active []CategorySpec
		want   string
	}{
		{name: "dominant_category_wins", files: []string{"mm/slab.c", "mm/page.c", "fs/inode.c"}, active: all, want: "mm"},
		{name: "tie_goes_to_the_earlier_category", files: []string{"fs/inode.c", "mm/slab.c"}, active: all, want: "mm"},
		{name: "no_match_falls_back", files: []string{"usr/gen_init_cpio.c"}, active: all, want: "uapi-build"},
		{name: "no_files_falls_back", files: nil, active: all, want: "uapi-build"},
		{name: "unmatched_files_count_for_the_fallback", files: []string{"mm/slab.c", "usr/a.c", "usr/b.c"}, active: all, want: "uapi-build"},
		{name: "drivers_pull_with_8_categories", files: oneMMFiftyDrivers, active: all, want: "drivers-hotspots"},
		{name: "drivers_pull_with_5_categories_goes_to_the_fallback", files: oneMMFiftyDrivers, active: five, want: "uapi-build"},
	}
	for _, tc := range pullCases {
		if got := CategorizePull(tc.files, tc.active); got != tc.want {
			t.Errorf("CategorizePull(%s) = %q, want %q", tc.name, got, tc.want)
		}
	}

	kindCases := []struct {
		path        string
		renamedAway bool
		want        string
	}{
		{path: "fs/inode.c", want: ConflictTextual},
		{path: "fs/old_name.c", renamedAway: true, want: ConflictDeleteModify},
		// Without a hint from the unit, a path is not delete-modify even when another branch renamed it.
		{path: "fs/old_name.c", want: ConflictTextual},
		{path: "drivers/gpu/Kconfig", renamedAway: true, want: ConflictDeleteModify},
		{path: "drivers/gpu/Kconfig", want: ConflictTable},
		{path: "arch/x86/entry/syscalls/syscall_64.tbl", want: ConflictTable},
		{path: "MAINTAINERS", want: ConflictTable},
	}
	for _, tc := range kindCases {
		if got := ClassifyConflict(tc.path, tc.renamedAway); got != tc.want {
			t.Errorf("ClassifyConflict(%q, %t) = %q, want %q", tc.path, tc.renamedAway, got, tc.want)
		}
	}
}

func TestBuildReductionPlanBalancedDAGs(t *testing.T) {
	makeTips := func(n int) []LaneTip {
		tips := make([]LaneTip, n)
		for i := range n {
			tips[i] = LaneTip{Category: fmt.Sprintf("cat-%d", i), CommitOID: fmt.Sprintf("%040x", i+1)}
		}
		return tips
	}

	tests := []struct {
		name            string
		tipCount        int
		arity           int
		wantRounds      int
		wantMaxArity    int
		wantFirstGroups []int
		wantErr         bool
	}{
		{name: "eight_at_k4", tipCount: 8, arity: 4, wantRounds: 2, wantMaxArity: 4, wantFirstGroups: []int{4, 4}},
		{name: "eight_at_k8_octopus", tipCount: 8, arity: 8, wantRounds: 1, wantMaxArity: 8, wantFirstGroups: []int{8}},
		{name: "eight_at_k2_binary", tipCount: 8, arity: 2, wantRounds: 3, wantMaxArity: 2, wantFirstGroups: []int{2, 2, 2, 2}},
		{name: "five_at_k4_balanced", tipCount: 5, arity: 4, wantRounds: 2, wantMaxArity: 3, wantFirstGroups: []int{3, 2}},
		{name: "six_at_k4_balanced", tipCount: 6, arity: 4, wantRounds: 2, wantMaxArity: 3, wantFirstGroups: []int{3, 3}},
		{name: "seven_at_k4_balanced", tipCount: 7, arity: 4, wantRounds: 2, wantMaxArity: 4, wantFirstGroups: []int{4, 3}},
		{name: "five_at_k2_odd_carry", tipCount: 5, arity: 2, wantRounds: 3, wantMaxArity: 2, wantFirstGroups: []int{2, 2}},
		{name: "two_at_k4", tipCount: 2, arity: 4, wantRounds: 1, wantMaxArity: 2, wantFirstGroups: []int{2}},
		{name: "reject_arity_1", tipCount: 8, arity: 1, wantErr: true},
		{name: "reject_arity_9", tipCount: 8, arity: 9, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := BuildReductionPlan(makeTips(tc.tipCount), tc.arity)
			if (err != nil) != tc.wantErr {
				t.Fatalf("BuildReductionPlan(%d, %d) err = %v, wantErr %v", tc.tipCount, tc.arity, err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			if plan.TotalRounds != tc.wantRounds {
				t.Errorf("BuildReductionPlan(%d, %d) TotalRounds = %d, want %d", tc.tipCount, tc.arity, plan.TotalRounds, tc.wantRounds)
			}
			if plan.MaxObservedArity != tc.wantMaxArity {
				t.Errorf("BuildReductionPlan(%d, %d) MaxObservedArity = %d, want %d", tc.tipCount, tc.arity, plan.MaxObservedArity, tc.wantMaxArity)
			}
			gotFirst := make([]int, len(plan.Rounds[0].Nodes))
			for i, n := range plan.Rounds[0].Nodes {
				gotFirst[i] = n.Arity
			}
			if !slices.Equal(gotFirst, tc.wantFirstGroups) {
				t.Errorf("BuildReductionPlan(%d, %d) round 1 arities = %v, want %v", tc.tipCount, tc.arity, gotFirst, tc.wantFirstGroups)
			}
			for _, r := range plan.Rounds {
				for _, n := range r.Nodes {
					if n.Arity < 2 || n.Arity > tc.arity {
						t.Errorf("BuildReductionPlan(%d, %d) node %s arity = %d, want in [2, %d]", tc.tipCount, tc.arity, n.NodeID, n.Arity, tc.arity)
					}
				}
			}
			rootNode := plan.Rounds[len(plan.Rounds)-1].Nodes[0]
			if len(rootNode.Categories) != tc.tipCount {
				t.Errorf("BuildReductionPlan(%d, %d) root categories count = %d, want %d", tc.tipCount, tc.arity, len(rootNode.Categories), tc.tipCount)
			}
		})
	}
}

func TestPlanRebaseTurbulenceAcyclicAndDeterministic(t *testing.T) {
	lanes := make([]CategoryLane, 0, 8)
	for i, name := range []string{"sched", "mm", "fs", "net", "uapi-build", "trace-bpf", "arch-refactor", "drivers-hotspots"} {
		lanes = append(lanes, CategoryLane{Category: name, Pulls: make([]PullRecord, 2*(i+1))})
	}

	if ops, err := PlanRebaseTurbulence(lanes, 0); err != nil || len(ops) != 0 {
		t.Errorf("PlanRebaseTurbulence(8 lanes, 0%%) = (%v, %v), want ([], nil)", ops, err)
	}
	if _, err := PlanRebaseTurbulence(lanes, 51); err == nil {
		t.Errorf("PlanRebaseTurbulence(8 lanes, 51%%) = nil error, want error")
	}
	if ops, err := PlanRebaseTurbulence(lanes[:1], 50); err != nil || len(ops) != 0 {
		t.Errorf("PlanRebaseTurbulence(1 lane, 50%%) = (%v, %v), want ([], nil)", ops, err)
	}

	ops, err := PlanRebaseTurbulence(lanes, 25)
	if err != nil {
		t.Fatalf("PlanRebaseTurbulence(8 lanes, 25%%) unexpected error: %v", err)
	}
	// drivers-hotspots has the most pulls, so the next two lanes by size rebase.
	want := []RebaseTurbulenceOp{
		{SourceCategory: "arch-refactor", TargetCategory: "drivers-hotspots", AfterPullIndex: 7},
		{SourceCategory: "trace-bpf", TargetCategory: "uapi-build", AfterPullIndex: 6},
	}
	if len(ops) != len(want) {
		t.Fatalf("PlanRebaseTurbulence(8 lanes, 25%%) len = %d, want %d: %+v", len(ops), len(want), ops)
	}
	sources := make(map[string]bool, len(ops))
	for i, op := range ops {
		sources[op.SourceCategory] = true
		if op.SourceCategory != want[i].SourceCategory || op.TargetCategory != want[i].TargetCategory || op.AfterPullIndex != want[i].AfterPullIndex {
			t.Errorf("ops[%d] = %+v, want source %s target %s after %d", i, op, want[i].SourceCategory, want[i].TargetCategory, want[i].AfterPullIndex)
		}
	}
	for _, op := range ops {
		if sources[op.TargetCategory] {
			t.Errorf("PlanRebaseTurbulence produced a cycle: target %q is also a rebase source", op.TargetCategory)
		}
	}
	again, err := PlanRebaseTurbulence(lanes, 25)
	if err != nil || !reflect.DeepEqual(ops, again) {
		t.Errorf("PlanRebaseTurbulence is not deterministic: %+v then (%+v, %v)", ops, again, err)
	}
}

func TestSummaryAndReportWritersRejectCitCAndRenderSingleLineTables(t *testing.T) {
	citcWS := t.TempDir()
	if err := os.Mkdir(filepath.Join(citcWS, ".citc"), 0o755); err != nil {
		t.Fatalf("mkdir .citc: %v", err)
	}
	sum := &SwarmSummary{
		RunID: "citc-guard", RepoDir: filepath.Join(citcWS, "linux.git"), Passed: false, Error: "unresolved_conflicts=1",
		AgentMode:            config.AgentModeAgy,
		AgentModel:           config.DefaultSwarmAgyModel,
		ConflictVerify:       config.ConflictVerifySyntax,
		PullsTotal:           10,
		PullsIncluded:        6,
		PullsDroppedByCap:    3,
		WallSeconds:          120.5,
		TotalWallSeconds:     120.5,
		E2EExecWallSeconds:   45.2,
		ProvisionWallSeconds: 60.0,
		TeardownWallSeconds:  15.3,
		ClosureUpload:        ClosureUploadSummary{Skipped: true, SkipReason: "--swarm-skip-closure-upload"},
		ClosureDepthBoundHit: true,
		AgentErrorsTotal:     1,
		CleanupErrorsTotal:   1,
		CategoryResults: []CategoryRunResult{{Category: "fs", Pulls: 3, MergesDone: 3, RebaseTargetCategory: "mm",
			UnitResolution: UnitResolution{ConflictFlag: "unavailable", AgentErrors: []string{"swm-auth-fs-0: state=failed boom"}, CleanupErrors: []string{"DeleteActor(x): gone"},
				ResolvedByDeletion: []string{"fs/gone.c"},
				VerifyDiagnostics:  map[string]string{"fs/inode.c": filepath.Join(citcWS, "fs", "inode.c") + ":12: error: expected ';'\n| bad caret line"}}}},
		ResolvedByDeletion:    1,
		UnexpectedDeletions:   1,
		ExchangeRejectedFiles: 2,
		TournamentRounds:      []TournamentRoundResult{{Round: 1, Nodes: []MergeNodeResult{{NodeID: "r1_m0", Arity: 2}}}},
		ConflictsByKind:       map[string]int{ConflictTextual: 2},
		ConflictsBySides:      map[string]int{sidesNotReported: 2},
		VerifyErrors:          []string{"lane fs: syntax checker could not start: no clang"},
		MetaLineage:           MetaLineageStats{Errors: []string{"RecordMergedInto(a->b): refused"}},
		Truth: TruthReport{Compared: true, CheckedFiles: 3, VerifiableFiles: 2, IdenticalFiles: 1,
			ByKind:    map[string]TruthKindCount{ConflictTextual: {Verifiable: 2, Identical: 1}},
			Differing: []TruthDiff{{Path: "fs/a|b.c", Kind: ConflictTextual}}},
	}
	if _, err := WriteSummaryJSON(filepath.Join(citcWS, "out"), sum); !errors.Is(err, config.ErrCitCPath) {
		t.Errorf("WriteSummaryJSON(.citc dir) err = %v, want errors.Is(ErrCitCPath)", err)
	}
	if _, err := WritePlanJSON(filepath.Join(citcWS, "out"), &SwarmPlan{}); !errors.Is(err, config.ErrCitCPath) {
		t.Errorf("WritePlanJSON(.citc dir) err = %v, want errors.Is(ErrCitCPath)", err)
	}

	md := RenderMarkdown(sum)
	if md != RenderMarkdown(sum) {
		t.Errorf("RenderMarkdown() is not deterministic")
	}
	if strings.Contains(md, citcWS) {
		t.Errorf("RenderMarkdown() leaked a .citc workspace path:\n%s", md)
	}
	for _, want := range []string{
		"- **Pulls replayed:** 6 / 10 (3 dropped by cap)",
		"- **Wall time (full harness, comparable to historical wall_seconds):** 120.50 s",
		"- **E2E execution wall time (exec-only, excludes provision/staging/teardown):** 45.20 s",
		"- **Provision wall time:** 60.00 s",
		"- **Teardown wall time:** 15.30 s",
		"- **Closure upload wall time:** 0.00 s (skipped: --swarm-skip-closure-upload; excludes prior upload time)",
		"## Comparison Parity Metadata",
		"The comparison covers only verifiable files.",
		"Resolver rule compliance (no outside sources) is not measured.",
		"## Compile checks",
		"Compile/syntax verification gates unit and summary pass/fail.",
		"### Verification diagnostics",
		"<redacted-citc>/fs/inode.c:12: error: expected ';'",
		"- Check error: lane fs: syntax checker could not start: no clang",
		"Verifiable files: **2 / 3** (`verifiable_files / checked_files`), with **1** identical.",
		"| `fs/a\\|b.c` | `textual` |",
		"| Conflict flag disagrees with conflict list | 0 mismatches in 0 of 2 units checked | all units checked, 0 mismatches | FAIL |",
		"| `StoreExt.ReconcileOpHeads` | not run | not required without a jj-server data client | not run |",
		"| Closure recursion bound hit (list may be incomplete) | true |",
		"The number of sides per conflict is not reported by `jj-server` status.",
		"| `jj-lite new` client wall time p50 / p95 / p99 (ms) | N/A |",
		"| `lane fs` | unavailable | false | n/a | 1 | 1 |",
		"- Agent error in lane fs: swm-auth-fs-0: state=failed boom",
		"| Conflicted files that no longer exist after the agent step (resolved by deletion) | 1 |",
		"| Exchange paths rejected at copy-back (the unit fails) | 2 |",
		"- Resolved by deletion in lane fs: `fs/gone.c`",
		"- Cleanup error in lane fs: DeleteActor(x): gone",
		"- jj-meta lineage error: RecordMergedInto(a->b): refused",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("RenderMarkdown() is missing %q:\n%s", want, md)
		}
	}
	for lineNo, line := range strings.Split(md, "\n") {
		if strings.HasPrefix(line, "|") && !strings.HasSuffix(line, "|") {
			t.Errorf("RenderMarkdown() line %d is a broken GFM table row: %q", lineNo+1, line)
		}
	}
	for _, banned := range []string{"preservation", "when the status output reports a deleted side"} {
		if strings.Contains(md, banned) {
			t.Errorf("RenderMarkdown() still contains %q:\n%s", banned, md)
		}
	}
	serverFacts := md[strings.Index(md, "## Server-side facts"):]
	if strings.Contains(serverFacts, "jj-lite new") {
		t.Errorf("RenderMarkdown() lists the client-side `jj-lite new` time under server-side facts")
	}

	checked := *sum
	checked.ConflictVerify = config.ConflictVerifyStructural
	checked.AccountingCheckedUnits = 2
	checked.Truth = TruthReport{Compared: true, CheckedFiles: 4, VerifiableFiles: 0, IdenticalFiles: 0, ByKind: map[string]TruthKindCount{}}
	checked.ReconcileOpHeads = ReconcileStats{
		Ran: true, SharedRepoID: "swm-reconcile-citc-guard", ReposTotal: 2, ReposReconciled: 2,
		UnitReposSingleHeadChecked: 2, ReconciledRounds: 1, PreReconcileMaxHeads: 3, MergedHeadTotal: 3, MaxPostReconcileHeads: 1, Passed: true,
	}
	md = RenderMarkdown(&checked)
	for _, want := range []string{
		"| Conflict flag disagrees with conflict list | 0 mismatches in 2 of 2 units checked | all units checked, 0 mismatches | PASS |",
		"| `StoreExt.ReconcileOpHeads` | 1 rounds, pre max 3 heads, 3 merged, post max 1 head, 2/2 unit repos checked | pre > 1, rounds > 0, post 1 head, 0 errors | PASS |",
		"WARNING: verifiable_files=0",
		"> WARNING: `verifiable_files == 0`",
		"## Marker recheck of resolved files",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("RenderMarkdown(checked run) is missing %q:\n%s", want, md)
		}
	}
	if strings.Contains(md, "## Compile checks") {
		t.Errorf("RenderMarkdown(structural verify) calls the marker recheck a compile check")
	}
}

func TestUnitActorNamesStayDistinctWithLongRunID(t *testing.T) {
	runID := strings.Repeat("r", 30) + "-" + strings.Repeat("9", 29)
	units := []string{"auth-sched", "auth-mm", "auth-fs", "auth-net", "auth-uapi-build", "auth-trace-bpf", "auth-arch-refactor", "auth-drivers-hotspots",
		"res-r1_m0", "res-r1_m1", "res-r2_m0"}
	seen := map[string]string{}
	for _, unit := range units {
		name := unitActorName(unit, runID)
		if len(name) > maxActorNameLen || strings.HasSuffix(name, "-") {
			t.Errorf("unitActorName(%q) = %q (%d chars), want at most %d chars and no trailing dash", unit, name, len(name), maxActorNameLen)
		}
		if !strings.HasPrefix(name, "swm-"+strings.ReplaceAll(unit, "_", "-")+"-r") {
			t.Errorf("unitActorName(%q) = %q, want the full unit id before the shortened run id", unit, name)
		}
		if other, dup := seen[name]; dup {
			t.Errorf("unitActorName gives %q for both %q and %q", name, other, unit)
		}
		seen[name] = unit
	}
	if got := unitActorName("auth-fs", "t1"); got != "swm-auth-fs-t1" {
		t.Errorf("unitActorName(auth-fs, t1) = %q, want swm-auth-fs-t1", got)
	}
}

func TestAgyEgressPolicyRepoIDAndExecRequest(t *testing.T) {
	ep := BuildSwarmAgyEgressPolicyDoc(
		"jj-server-agents",
		"jj-server-system",
		config.DefaultDirectGeminiHost,
		config.DefaultDirectGeminiPort,
		"secret://jj-server/gemini-api-key",
		true,
	)
	raw, err := json.Marshal(ep)
	if err != nil {
		t.Fatalf("json.Marshal(BuildSwarmAgyEgressPolicyDoc) error: %v", err)
	}
	text := string(raw)
	for _, want := range []string{
		"jj-server.jj-server-system.svc.cluster.local",
		"jj-meta.jj-server-system.svc.cluster.local",
		"generativelanguage.googleapis.com",
		`"x-goog-api-key"`,
		`"secret://jj-server/gemini-api-key"`,
		"demo-subagent-broker.jj-server-system.svc.cluster.local",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("BuildSwarmAgyEgressPolicyDoc() missing %q: %s", want, text)
		}
	}
	for _, banned := range []string{"model-gateway", "ax-system", "ax-server", "ax-runner"} {
		if strings.Contains(strings.ToLower(text), banned) {
			t.Errorf("BuildSwarmAgyEgressPolicyDoc() must not contain %q: %s", banned, text)
		}
	}

	if got := ActorRepoID("torvalds-linux", "swm-r1-auth-fs"); got != "torvalds-linux-swm-r1-auth-fs" {
		t.Errorf("ActorRepoID() = %q, want torvalds-linux-swm-r1-auth-fs", got)
	}
	if got := ActorRepoID("torvalds-linux-swm-r1-auth-fs", "swm-r1-auth-fs"); got != "torvalds-linux-swm-r1-auth-fs" {
		t.Errorf("ActorRepoID(already suffixed) = %q, want it unchanged", got)
	}

	cfg := config.DefaultConfig(func(string) string { return "" })
	cfg.SystemNamespace = "jj-server-system"
	cfg.SwarmAgentWorkspace = config.AgentWorkspaceExchange
	cfg.SwarmFilesPerSession = 6
	cfg.SwarmSessionParallelism = 2
	cfg.SwarmAgentTimeoutSec = 900
	cfg.SwarmVFSMemCacheBytes = 268435456
	cfg.SwarmVFSTTLSec = 45
	// A workstation run port-forwards the servers; the Actor must still get in-cluster names.
	cfg.ServerAddr = "http://127.0.0.1:15051"
	cfg.MetaServer = "http://127.0.0.1:15053"
	cfg.BrokerURL = "http://127.0.0.1:18095"
	unit := driverUnit{Name: "swm-r1-res-r1-m0", RepoID: ActorRepoID(cfg.RepoID, "swm-r1-res-r1-m0"), BaseOID: strings.Repeat("a", 40)}
	req, err := buildAgyExecRequest(cfg, unit)
	if err != nil {
		t.Fatalf("buildAgyExecRequest() error: %v", err)
	}
	wantEnv := map[string]string{
		"JJ_SERVER_URL":             "http://jj-server.jj-server-system.svc.cluster.local:50051",
		"JJ_SERVER_META_SERVER":     "http://jj-meta.jj-server-system.svc.cluster.local:50053",
		"AGY_LLM_ROUTE":             "direct-gemini",
		"AGY_MODEL":                 config.DefaultSwarmAgyModel,
		"SWARM_AGENT_MODEL":         config.DefaultSwarmAgyModel,
		"SWARM_AGENT_WORKSPACE":     "exchange",
		"SWARM_FILES_PER_SESSION":   "6",
		"SWARM_SESSION_PARALLELISM": "2",
		"SWARM_AGENT_TIMEOUT_SEC":   "900",
		"SWARM_VFS_MEM_CACHE_BYTES": "268435456",
		"SWARM_VFS_TTL_SEC":         "45",
		"DEMO_SUBAGENT_BROKER_URL":  "http://demo-subagent-broker.jj-server-system.svc.cluster.local:8095",
		"JJ_SERVER_REPO":            cfg.RepoID + "-swm-r1-res-r1-m0",
		"JJ_SERVER_BASE":            strings.Repeat("a", 40),
		"SWARM_AGENT_BACKEND":       "agy",
		"SWARM_STAGE_DIR":           agyStageDir,
	}
	for k, want := range wantEnv {
		if got := req.Env[k]; got != want {
			t.Errorf("exec env[%s] = %q, want %q", k, got, want)
		}
	}
	if _, hasGateway := req.Env["MODEL_GATEWAY_URL"]; hasGateway {
		t.Errorf("exec env must not set MODEL_GATEWAY_URL")
	}
	for k, v := range req.Env {
		if strings.Contains(v, "127.0.0.1") || strings.Contains(v, "localhost") {
			t.Errorf("exec env[%s] = %q leaks a loopback address into the Actor", k, v)
		}
	}
}

func TestE2EWallSecondsExcludesActorProvisioningStagingAndTeardown(t *testing.T) {
	useHermeticGit(t)
	fx := newWindowFixture(t)
	plan := fx.mustExtract(t, nil)
	cfg := config.DefaultConfig(func(string) string { return "" })
	cfg.RunID = "e2e-split"
	cfg.AgentMode = config.AgentModeAgy
	cfg.OutDir = filepath.Join(t.TempDir(), "out")

	// Inject synthetic provisioning (12.5s) and teardown (4.0s) overhead far larger than exec (0.3s)
	// so any leakage into e2e_exec_wall_seconds is caught immediately, while wall_seconds remains
	// backwards-compatible full harness wall time (equal to total_wall_seconds).
	transport := func(_ context.Context, unit driverUnit) (unitRun, error) {
		isLane := strings.Contains(unit.Name, "auth-")
		if isLane {
			res := laneDriverResult{
				driverResolution: driverResolution{
					MergedOID:              strings.Repeat("1", 40),
					TipCommitOID:           strings.Repeat("2", 40),
					DirectVFSMountVerified: true,
					ConflictFlag:           "false",
					AccountingChecked:      true,
					AgentWorkspace:         "mount",
					AgentModel:             config.DefaultSwarmAgyModel,
					AgentSessions:          1,
					AgentTurns:             2,
					AgentInputTokens:       500,
					AgentOutputTokens:      120,
					AgentSettings:          AgentSettings{Backend: config.AgentModeAgy, Workspace: "mount", Model: config.DefaultSwarmAgyModel, FilesPerSession: 4, SessionParallelism: 4, TimeoutSec: 1800},
				},
				MergesDone: 1,
			}
			// Match pull count and rebase expectation in unit.Spec so every lane passes.
			var sp laneSpec
			if err := json.Unmarshal(unit.Spec, &sp); err == nil {
				res.MergesDone = len(sp.Pulls)
				res.RebaseApplied = sp.Rebase != nil
			}
			raw, _ := json.Marshal(res)
			return unitRun{
				Stdout:               laneBeginMarker + "\n" + string(raw) + "\n" + laneEndMarker + "\n",
				ProvisionWallSeconds: 12.5,
				ExecWallSeconds:      0.3,
				ExecMeasured:         true,
				LifecycleMeasured:    true,
				TeardownWallSeconds:  4.0,
			}, nil
		}
		res := nodeDriverResult{
			driverResolution: driverResolution{
				MergedOID:              strings.Repeat("3", 40),
				TipCommitOID:           strings.Repeat("4", 40),
				DirectVFSMountVerified: true,
				ConflictFlag:           "false",
				AccountingChecked:      true,
				Conflicts:              []driverConflict{{Path: "include/linux/shared.h", MarkerBlocks: 1}},
				AgentWorkspace:         "mount",
				AgentModel:             config.DefaultSwarmAgyModel,
				AgentSessions:          1,
				AgentTurns:             3,
				AgentInputTokens:       900,
				AgentOutputTokens:      250,
				AgentSettings:          AgentSettings{Backend: config.AgentModeAgy, Workspace: "mount", Model: config.DefaultSwarmAgyModel, FilesPerSession: 4, SessionParallelism: 4, TimeoutSec: 1800},
			},
			MergeLatencyMs: 5.0,
		}
		raw, _ := json.Marshal(res)
		return unitRun{
			Stdout:               nodeBeginMarker + "\n" + string(raw) + "\n" + nodeEndMarker + "\n",
			ProvisionWallSeconds: 10.0,
			ExecWallSeconds:      0.5,
			ExecMeasured:         true,
			LifecycleMeasured:    true,
			TeardownWallSeconds:  3.0,
		}, nil
	}

	sum, err := runSwarm(t.Context(), cfg, plan, runOptions{Transport: transport, TransportName: "split-timer-test"})
	if err != nil {
		t.Fatalf("runSwarm() error: %v", err)
	}
	if !sum.Passed {
		t.Fatalf("runSwarm() passed = false (%s), want true", sum.Error)
	}
	// 2 lane waves (0.3s each) + 2 tournament rounds (0.5s each) = 1.60s E2E exec-only critical path.
	if sum.E2EExecWallSeconds != 1.6 {
		t.Errorf("E2EExecWallSeconds = %.2f, want 1.60", sum.E2EExecWallSeconds)
	}
	// wall_seconds stays backwards-compatible with full harness total_wall_seconds.
	if sum.WallSeconds != sum.TotalWallSeconds {
		t.Errorf("WallSeconds (%.2f) != TotalWallSeconds (%.2f); must remain backwards-compatible", sum.WallSeconds, sum.TotalWallSeconds)
	}
	// Per-unit WallSeconds stays full unit elapsed time (provision + exec + teardown).
	if got := sum.CategoryResults[0]; got.WallSeconds != 16.8 || got.ExecWallSeconds != 0.3 || got.ProvisionWallSeconds != 12.5 || got.TeardownWallSeconds != 4.0 {
		t.Errorf("lane timing = (wall %.2f, exec %.2f, prov %.2f, tear %.2f), want (16.80, 0.30, 12.50, 4.00)",
			got.WallSeconds, got.ExecWallSeconds, got.ProvisionWallSeconds, got.TeardownWallSeconds)
	}
	if got := sum.TournamentRounds[0].Nodes[0]; got.WallSeconds != 13.5 || got.ExecWallSeconds != 0.5 || got.ProvisionWallSeconds != 10.0 || got.TeardownWallSeconds != 3.0 {
		t.Errorf("node timing = (wall %.2f, exec %.2f, prov %.2f, tear %.2f), want (13.50, 0.50, 10.00, 3.00)",
			got.WallSeconds, got.ExecWallSeconds, got.ProvisionWallSeconds, got.TeardownWallSeconds)
	}
	// 2 lane waves (12.5s each) + 2 tournament rounds (10.0s each) = 45.00s provision.
	if sum.ProvisionWallSeconds != 45.0 {
		t.Errorf("ProvisionWallSeconds = %.2f, want 45.00", sum.ProvisionWallSeconds)
	}
	// 2 lane waves (4.0s each) + 2 tournament rounds (3.0s each) = 14.00s teardown.
	if sum.TeardownWallSeconds != 14.0 {
		t.Errorf("TeardownWallSeconds = %.2f, want 14.00", sum.TeardownWallSeconds)
	}
	if sum.AgentTurns == 0 || sum.AgentInputTokens == 0 || sum.AgentOutputTokens == 0 {
		t.Errorf("agent telemetry not aggregated: turns=%d in=%d out=%d", sum.AgentTurns, sum.AgentInputTokens, sum.AgentOutputTokens)
	}
	md := RenderMarkdown(sum)
	for _, want := range []string{
		"- **Wall time (full harness, comparable to historical wall_seconds):**",
		"- **E2E execution wall time (exec-only, excludes provision/staging/teardown):** 1.60 s",
		"- **Provision wall time:** 45.00 s",
		"- **Teardown wall time:** 14.00 s",
		"## Comparison Parity Metadata",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("RenderMarkdown() missing %q:\n%s", want, md)
		}
	}
}

func TestAgyDriverPassesHydrogenModelCapturesTelemetryAndRejectsPro(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Fatalf("python3 required: %v", err)
	}
	binDir := filepath.Join(t.TempDir(), "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	logFile := filepath.Join(t.TempDir(), "agy_args.log")
	fakeAgy := `#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> "` + logFile + `"
printf '{"session_id":"agy-sess-123","turns":2,"usage":{"input_tokens":410,"output_tokens":95}}\n'
`
	if err := os.WriteFile(filepath.Join(binDir, "agy"), []byte(fakeAgy), 0o755); err != nil {
		t.Fatalf("WriteFile(fake agy): %v", err)
	}
	stateDir := filepath.Join(t.TempDir(), "state")
	wsDir := filepath.Join(t.TempDir(), "ws")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(state): %v", err)
	}
	if err := os.MkdirAll(wsDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(ws): %v", err)
	}
	scriptPath := filepath.Join(t.TempDir(), "driver_check.py")
	pyHarness := driverCommonPy + `
out = run_agent(pathlib.Path(os.environ["TEST_WS"]), ["fs"], [
    {"path": "a.c", "marker_blocks": 1},
    {"path": "b.c", "marker_blocks": 1},
], [], "unit-agy")
print(json.dumps({"out": out, "settings": agent_settings()}))
`
	if err := os.WriteFile(scriptPath, []byte(pyHarness), 0o644); err != nil {
		t.Fatalf("WriteFile(driver_check.py): %v", err)
	}

	// 1. Default model = gemini-4-hydrogen, parallel chunk execution (2 chunks of 1 file), JSON telemetry captured.
	cmd := exec.CommandContext(t.Context(), "python3", scriptPath)
	cmd.Env = append(os.Environ(),
		"PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"SWARM_AGENT_BACKEND=agy",
		"SWARM_AGENT_MODEL=",
		"AGY_MODEL=",
		"SWARM_FILES_PER_SESSION=1",
		"SWARM_SESSION_PARALLELISM=2",
		"SWARM_STATE_DIR="+stateDir,
		"TEST_WS="+wsDir,
	)
	outBytes, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("python3 driver_check.py failed: %v\n%s", err, string(outBytes))
	}
	var got struct {
		Out struct {
			AgentSessions        int      `json:"agent_sessions"`
			AgentTurns           int      `json:"agent_turns"`
			AgentInputTokens     int64    `json:"agent_input_tokens"`
			AgentOutputTokens    int64    `json:"agent_output_tokens"`
			AgentConversationIDs []string `json:"agent_conversation_ids"`
			AgentErrors          []string `json:"agent_errors"`
		} `json:"out"`
		Settings AgentSettings `json:"settings"`
	}
	if err := json.Unmarshal(outBytes, &got); err != nil {
		t.Fatalf("Unmarshal driver output: %v\nraw=%s", err, string(outBytes))
	}
	if got.Settings.Model != config.DefaultSwarmAgyModel {
		t.Errorf("default agy model = %q, want %q", got.Settings.Model, config.DefaultSwarmAgyModel)
	}
	if got.Out.AgentSessions != 2 || got.Out.AgentTurns != 4 || got.Out.AgentInputTokens != 820 || got.Out.AgentOutputTokens != 190 {
		t.Errorf("agy telemetry mismatch: %+v", got.Out)
	}
	if len(got.Out.AgentConversationIDs) != 2 || len(got.Out.AgentErrors) != 0 {
		t.Errorf("agy conversation IDs / errors mismatch: %+v", got.Out)
	}
	argsLogged, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("ReadFile(agy_args.log): %v", err)
	}
	if !strings.Contains(string(argsLogged), "--model "+config.DefaultSwarmAgyModel) {
		t.Errorf("agy invocation missing --model %s: %s", config.DefaultSwarmAgyModel, string(argsLogged))
	}
	if _, err := os.Stat(filepath.Join(stateDir, "agent-results", "unit-agy-0.agy.json")); err != nil {
		t.Errorf("expected saved raw agy JSON output file: %v", err)
	}

	// 2. Reject slow *-pro* models in agy mode without executing agy binary.
	if err := os.WriteFile(logFile, nil, 0o644); err != nil {
		t.Fatalf("truncate logFile: %v", err)
	}
	proCmd := exec.CommandContext(t.Context(), "python3", scriptPath)
	proCmd.Env = append(os.Environ(),
		"PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"SWARM_AGENT_BACKEND=agy",
		"SWARM_AGENT_MODEL=gemini-2.5-pro",
		"SWARM_STATE_DIR="+stateDir,
		"TEST_WS="+wsDir,
	)
	proOut, err := proCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("pro guard run failed: %v\n%s", err, string(proOut))
	}
	var gotPro struct {
		Out struct {
			Error       string   `json:"error"`
			AgentErrors []string `json:"agent_errors"`
		} `json:"out"`
	}
	if err := json.Unmarshal(proOut, &gotPro); err != nil {
		t.Fatalf("Unmarshal pro output: %v\n%s", err, string(proOut))
	}
	if len(gotPro.Out.AgentErrors) == 0 || !strings.Contains(gotPro.Out.AgentErrors[0], "*-pro*") || !strings.Contains(gotPro.Out.Error, "*-pro*") {
		t.Errorf("expected *-pro* rejection in both error and agent_errors, got %+v", gotPro.Out)
	}
	if logged, _ := os.ReadFile(logFile); len(logged) != 0 {
		t.Errorf("agy binary must not be invoked for rejected pro model, got args: %s", string(logged))
	}

	// 3. Guard parse_agy_json_telemetry against malformed types, bools, and double-counted turns.
	telScript := filepath.Join(t.TempDir(), "tel_check.py")
	telPy := driverCommonPy + `
bad = '{"type":"assistant","turns":2,"usage":{"input_tokens":true,"output_tokens":"bad"},"stats":{"models":{"m":{"tokens":{"prompt":"NaN","candidates":["x"]}}}}}\n{"type":"assistant"}\n'
print(json.dumps(parse_agy_json_telemetry(bad)))
`
	if err := os.WriteFile(telScript, []byte(telPy), 0o644); err != nil {
		t.Fatalf("WriteFile(tel_check.py): %v", err)
	}
	telOut, err := exec.CommandContext(t.Context(), "python3", telScript).CombinedOutput()
	if err != nil {
		t.Fatalf("tel_check.py failed: %v\n%s", err, string(telOut))
	}
	var gotTel struct {
		Turns        int `json:"turns"`
		InputTokens  int `json:"input_tokens"`
		OutputTokens int `json:"output_tokens"`
	}
	if err := json.Unmarshal(telOut, &gotTel); err != nil {
		t.Fatalf("Unmarshal tel output: %v\n%s", err, string(telOut))
	}
	if gotTel.Turns != 2 || gotTel.InputTokens != 0 || gotTel.OutputTokens != 0 {
		t.Errorf("parse_agy_json_telemetry(malformed/bool) = %+v, want {Turns:2 InputTokens:0 OutputTokens:0}", gotTel)
	}
}

func TestFailedProvisionUnitDoesNotLeakIntoE2EWallSeconds(t *testing.T) {
	useHermeticGit(t)
	fx := newWindowFixture(t)
	plan := fx.mustExtract(t, nil)
	cfg := config.DefaultConfig(func(string) string { return "" })
	cfg.RunID = "prov-fail"
	cfg.AgentMode = config.AgentModeAgy
	cfg.OutDir = filepath.Join(t.TempDir(), "out")

	transport := func(_ context.Context, _ driverUnit) (unitRun, error) {
		return unitRun{
			LifecycleMeasured:    true,
			ProvisionWallSeconds: 42.0,
			ExecWallSeconds:      0,
			ExecMeasured:         false,
			TeardownWallSeconds:  6.0,
		}, errors.New("ResumeActor timed out")
	}
	sum, err := runSwarm(t.Context(), cfg, plan, runOptions{Transport: transport, TransportName: "prov-fail-test"})
	if err != nil {
		t.Fatalf("runSwarm() unexpected error: %v", err)
	}
	if sum.Passed {
		t.Fatalf("expected failed summary when provisioning fails")
	}
	if sum.E2EExecWallSeconds != 0 {
		t.Errorf("failed-provision E2EExecWallSeconds = %.2f, want 0.00", sum.E2EExecWallSeconds)
	}
	if sum.WallSeconds != sum.TotalWallSeconds {
		t.Errorf("WallSeconds (%.2f) != TotalWallSeconds (%.2f)", sum.WallSeconds, sum.TotalWallSeconds)
	}
	if sum.ProvisionWallSeconds == 0 || sum.TeardownWallSeconds == 0 {
		t.Errorf("expected non-zero provision/teardown times, got (%.2f, %.2f)", sum.ProvisionWallSeconds, sum.TeardownWallSeconds)
	}
	var sawFailedProvLane bool
	for _, lane := range sum.CategoryResults {
		if lane.ProvisionWallSeconds > 0 {
			sawFailedProvLane = true
			if lane.WallSeconds != 48.0 || lane.ExecWallSeconds != 0 {
				t.Errorf("failed-provision lane %s wall/exec = (%.2f, %.2f), want (48.00, 0.00)", lane.Category, lane.WallSeconds, lane.ExecWallSeconds)
			}
		}
	}
	if !sawFailedProvLane {
		t.Errorf("expected at least one wave-1 lane with failed provisioning")
	}
}

func TestLikeForLikeAgyAndJetskiWorkspaceAndTelemetryParity(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Fatalf("python3 required: %v", err)
	}

	// 1. agy with SWARM_AGENT_WORKSPACE=exchange uses isolated exchange dir and copy_back.
	t.Run("agy_honors_exchange_workspace", func(t *testing.T) {
		binDir := filepath.Join(t.TempDir(), "bin")
		wsDir := filepath.Join(t.TempDir(), "ws")
		stateDir := filepath.Join(t.TempDir(), "state")
		for _, d := range []string{binDir, wsDir, stateDir} {
			if err := os.MkdirAll(d, 0o755); err != nil {
				t.Fatalf("MkdirAll(%q): %v", d, err)
			}
		}
		writeFile(t, wsDir, "a.c", "<<<<<<< conflict 1 of 1\nold\n>>>>>>> conflict 1 of 1 ends\n")
		cwdLog := filepath.Join(t.TempDir(), "agy_cwd.log")
		fakeAgy := `#!/usr/bin/env bash
set -euo pipefail
pwd > "` + cwdLog + `"
printf 'int resolved = 1;\n' > a.c
printf '{"session_id":"agy-ex-1","model":"gemini-4-hydrogen","turns":3,"usage":{"input_tokens":300,"output_tokens":75}}\n'
`
		if err := os.WriteFile(filepath.Join(binDir, "agy"), []byte(fakeAgy), 0o755); err != nil {
			t.Fatalf("WriteFile(fake agy): %v", err)
		}
		scriptPath := filepath.Join(t.TempDir(), "agy_exchange.py")
		py := driverCommonPy + `
out = run_agent(pathlib.Path(os.environ["TEST_WS"]), ["fs"], [{"path": "a.c", "marker_blocks": 1}], [], "unit-agy-ex")
print(json.dumps({"out": out, "settings": agent_settings()}))
`
		if err := os.WriteFile(scriptPath, []byte(py), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		cmd := exec.CommandContext(t.Context(), "python3", scriptPath)
		cmd.Env = append(os.Environ(),
			"PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"),
			"SWARM_AGENT_BACKEND=agy",
			"SWARM_AGENT_WORKSPACE=exchange",
			"SWARM_STATE_DIR="+stateDir,
			"TEST_WS="+wsDir,
		)
		raw, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("agy exchange run failed: %v\n%s", err, string(raw))
		}
		var got struct {
			Out struct {
				AgentWorkspace    string `json:"agent_workspace"`
				AgentModel        string `json:"agent_model"`
				AgentTurns        int    `json:"agent_turns"`
				AgentInputTokens  int64  `json:"agent_input_tokens"`
				AgentOutputTokens int64  `json:"agent_output_tokens"`
			} `json:"out"`
			Settings AgentSettings `json:"settings"`
		}
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("Unmarshal: %v\n%s", err, string(raw))
		}
		if got.Out.AgentWorkspace != "exchange" || got.Settings.Workspace != "exchange" || got.Out.AgentModel != config.DefaultSwarmAgyModel {
			t.Errorf("agy exchange output = %+v, settings = %+v", got.Out, got.Settings)
		}
		if got.Out.AgentTurns != 3 || got.Out.AgentInputTokens != 300 || got.Out.AgentOutputTokens != 75 {
			t.Errorf("agy exchange telemetry = %+v, want turns=3 in=300 out=75", got.Out)
		}
		loggedCwd, _ := os.ReadFile(cwdLog)
		if !strings.HasSuffix(strings.TrimSpace(string(loggedCwd)), "/exchange") {
			t.Errorf("agy cwd = %q, want .../exchange", strings.TrimSpace(string(loggedCwd)))
		}
		finalFile, _ := os.ReadFile(filepath.Join(wsDir, "a.c"))
		if string(finalFile) != "int resolved = 1;\n" {
			t.Errorf("copy_back did not update ws/a.c, got %q", string(finalFile))
		}
	})

	// 2. jetski honors SWARM_AGENT_WORKSPACE=mount, defaults to gemini-4-hydrogen, captures telemetry, and rejects *-pro*.
	t.Run("jetski_honors_mount_workspace_captures_telemetry_and_rejects_pro", func(t *testing.T) {
		wsDir := filepath.Join(t.TempDir(), "ws")
		stateDir := filepath.Join(t.TempDir(), "state")
		for _, d := range []string{wsDir, stateDir} {
			if err := os.MkdirAll(d, 0o755); err != nil {
				t.Fatalf("MkdirAll(%q): %v", d, err)
			}
		}
		writeFile(t, wsDir, "b.c", "int x;\n")
		var gotModel, gotPrompt string
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			var req struct {
				Tasks []struct {
					Name   string `json:"name"`
					Model  string `json:"model"`
					Prompt string `json:"prompt"`
				} `json:"tasks"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			if len(req.Tasks) > 0 {
				gotModel = req.Tasks[0].Model
				gotPrompt = req.Tasks[0].Prompt
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sessions": []map[string]any{{
					"name":            "unit-jk-0",
					"conversation_id": "conv-jk-1",
					"state":           "idle",
					"done":            true,
					"model":           config.DefaultSwarmAgyModel,
					"metadata": map[string]any{
						"numTurns": 4,
						"usage":    map[string]any{"promptTokens": 1200, "candidatesTokens": 310},
					},
				}},
			})
		}))
		defer srv.Close()

		scriptPath := filepath.Join(t.TempDir(), "jetski_mount.py")
		py := driverCommonPy + `
out = run_agent(pathlib.Path(os.environ["TEST_WS"]), ["mm"], [{"path": "b.c", "marker_blocks": 1}], [], "unit-jk")
print(json.dumps({"out": out, "settings": agent_settings()}))
`
		if err := os.WriteFile(scriptPath, []byte(py), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		cmd := exec.CommandContext(t.Context(), "python3", scriptPath)
		cmd.Env = append(os.Environ(),
			"SWARM_AGENT_BACKEND=jetski",
			"SWARM_AGENT_WORKSPACE=mount",
			"SWARM_AGENT_MODEL=",
			"SWARM_LAUNCHER_URL="+srv.URL,
			"SWARM_STATE_DIR="+stateDir,
			"TEST_WS="+wsDir,
		)
		raw, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("jetski mount run failed: %v\n%s", err, string(raw))
		}
		var got struct {
			Out struct {
				AgentWorkspace    string `json:"agent_workspace"`
				AgentModel        string `json:"agent_model"`
				AgentTurns        int    `json:"agent_turns"`
				AgentInputTokens  int64  `json:"agent_input_tokens"`
				AgentOutputTokens int64  `json:"agent_output_tokens"`
			} `json:"out"`
			Settings AgentSettings `json:"settings"`
		}
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("Unmarshal: %v\n%s", err, string(raw))
		}
		if got.Settings.Model != config.DefaultSwarmAgyModel || gotModel != config.DefaultSwarmAgyModel || got.Out.AgentModel != config.DefaultSwarmAgyModel {
			t.Errorf("jetski default model = (settings %q, req %q, out %q), want %q", got.Settings.Model, gotModel, got.Out.AgentModel, config.DefaultSwarmAgyModel)
		}
		if got.Out.AgentWorkspace != "mount" || !strings.Contains(gotPrompt, wsDir+" is the working tree") {
			t.Errorf("jetski mount workspace = %q, prompt = %q", got.Out.AgentWorkspace, gotPrompt)
		}
		if got.Out.AgentTurns != 4 || got.Out.AgentInputTokens != 1200 || got.Out.AgentOutputTokens != 310 {
			t.Errorf("jetski telemetry = %+v, want turns=4 in=1200 out=310", got.Out)
		}

		// Pro model must be rejected in jetski mode without contacting launcher.
		before := calls.Load()
		proCmd := exec.CommandContext(t.Context(), "python3", scriptPath)
		proCmd.Env = append(os.Environ(),
			"SWARM_AGENT_BACKEND=jetski",
			"SWARM_AGENT_MODEL=gemini-2.5-pro",
			"SWARM_LAUNCHER_URL="+srv.URL,
			"SWARM_STATE_DIR="+stateDir,
			"TEST_WS="+wsDir,
		)
		proRaw, err := proCmd.CombinedOutput()
		if err != nil {
			t.Fatalf("jetski pro guard run failed: %v\n%s", err, string(proRaw))
		}
		var gotPro struct {
			Out struct {
				Error       string   `json:"error"`
				AgentErrors []string `json:"agent_errors"`
			} `json:"out"`
		}
		if err := json.Unmarshal(proRaw, &gotPro); err != nil {
			t.Fatalf("Unmarshal pro: %v\n%s", err, string(proRaw))
		}
		if calls.Load() != before || len(gotPro.Out.AgentErrors) == 0 || !strings.Contains(gotPro.Out.Error, "*-pro*") {
			t.Errorf("expected jetski *-pro* rejection without launcher call, calls=%d->%d out=%+v", before, calls.Load(), gotPro.Out)
		}
	})
}

func TestVerifyDiagnosticsCaptureAndTruncation(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Fatalf("python3 required: %v", err)
	}
	binDir := filepath.Join(t.TempDir(), "bin")
	wsDir := filepath.Join(t.TempDir(), "ws")
	kbuildDir := filepath.Join(t.TempDir(), "kbuild")
	for _, d := range []string{binDir, wsDir, filepath.Join(kbuildDir, "include", "generated")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", d, err)
		}
	}
	writeFile(t, wsDir, "fs/broken.c", "int broken = ;\n")
	writeFile(t, kbuildDir, "include/generated/autoconf.h", "/* prepared */\n")

	// Fake clang emits > 5000 bytes across stdout and stderr and exits 1.
	fakeClang := `#!/usr/bin/env python3
import sys
sys.stderr.write("fs/broken.c:1:14: error: expected expression\n")
sys.stderr.flush()
sys.stdout.write("stdout-context-line\n")
sys.stdout.flush()
sys.stderr.write("X" * 5000 + "\n")
sys.exit(1)
`
	fakeMake := `#!/usr/bin/env python3
import sys
sys.stderr.write("make: *** [scripts/Makefile.build:243: fs/broken.o] Error 1\n")
sys.exit(2)
`
	if err := os.WriteFile(filepath.Join(binDir, "clang"), []byte(fakeClang), 0o755); err != nil {
		t.Fatalf("WriteFile(clang): %v", err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "make"), []byte(fakeMake), 0o755); err != nil {
		t.Fatalf("WriteFile(make): %v", err)
	}

	scriptPath := filepath.Join(t.TempDir(), "verify_diag.py")
	py := driverCommonPy + `
ws = pathlib.Path(os.environ["TEST_WS"])
print(json.dumps({
    "syntax": run_verify(ws, "syntax", ["fs/broken.c"]),
    "kbuild": run_verify(ws, "kbuild", ["fs/broken.c"]),
}))
`
	if err := os.WriteFile(scriptPath, []byte(py), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	cmd := exec.CommandContext(t.Context(), "python3", scriptPath)
	cmd.Env = append(os.Environ(),
		"PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"SWARM_KBUILD_CACHE="+filepath.Join(t.TempDir(), "nocache"),
		"SWARM_KBUILD_DIR="+kbuildDir,
		"TEST_WS="+wsDir,
	)
	raw, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("verify_diag.py failed: %v\n%s", err, string(raw))
	}
	var got struct {
		Syntax struct {
			Checked     int               `json:"verify_checked"`
			Failed      []string          `json:"verify_failed_files"`
			Diagnostics map[string]string `json:"verify_diagnostics"`
		} `json:"syntax"`
		Kbuild struct {
			Checked     int               `json:"verify_checked"`
			Failed      []string          `json:"verify_failed_files"`
			Diagnostics map[string]string `json:"verify_diagnostics"`
		} `json:"kbuild"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("Unmarshal: %v\n%s", err, string(raw))
	}
	synDiag := got.Syntax.Diagnostics["fs/broken.c"]
	if got.Syntax.Checked != 1 || !slices.Equal(got.Syntax.Failed, []string{"fs/broken.c"}) {
		t.Errorf("syntax verify = %+v, want checked=1 failed=[fs/broken.c]", got.Syntax)
	}
	if !strings.Contains(synDiag, "expected expression") || !strings.Contains(synDiag, "stdout-context-line") || len(synDiag) > 4096 {
		t.Errorf("syntax diagnostic missing combined output or exceeded 4096 bytes (len=%d): %q", len(synDiag), synDiag[:min(len(synDiag), 200)])
	}
	kbDiag := got.Kbuild.Diagnostics["fs/broken.c"]
	if got.Kbuild.Checked != 1 || !slices.Equal(got.Kbuild.Failed, []string{"fs/broken.c"}) || !strings.Contains(kbDiag, "fs/broken.o") {
		t.Errorf("kbuild verify = %+v, want checked=1 failed=[fs/broken.c] with diagnostic", got.Kbuild)
	}
}

func TestGRPCStoreReconcilerMultiHeadDivergenceWireContract(t *testing.T) {
	var (
		mu          sync.Mutex
		heads       = map[string][][]byte{}
		opParents   = map[string][][]byte{}
		nextCommit  byte
		nextView    byte
		nextOp      byte
		reconcileIn []string
	)
	writeGRPC := func(w http.ResponseWriter, payload []byte) {
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(grpcwire.FrameGRPC(payload))
		w.Header().Set("Grpc-Status", "0")
	}

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body []byte
		if r.Body != nil {
			defer r.Body.Close()
			buf := make([]byte, 0, 1024)
			tmp := make([]byte, 4096)
			for {
				n, err := r.Body.Read(tmp)
				if n > 0 {
					buf = append(buf, tmp[:n]...)
				}
				if err != nil {
					break
				}
			}
			body = buf
		}
		msgs, err := grpcwire.UnframeGRPC(body)
		if err != nil || len(msgs) != 1 {
			http.Error(w, "bad grpc frame", http.StatusBadRequest)
			return
		}
		fields, err := grpcwire.DecodeFields(msgs[0])
		if err != nil {
			http.Error(w, "bad protobuf", http.StatusBadRequest)
			return
		}

		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/jjserver.v1.StoreExt/EnsureRepository":
			var proj, repo string
			for _, f := range fields {
				if f.Number == 1 {
					proj = string(f.Bytes)
				} else if f.Number == 2 {
					repo = string(f.Bytes)
				}
			}
			enc := grpcwire.NewEncoder(64)
			enc.AppendString(1, proj, false)
			enc.AppendString(2, repo, false)
			enc.AppendVarint(3, grpcwire.ObjectFormatSHA1, false)
			enc.AppendBool(4, true, true)
			writeGRPC(w, enc.Bytes())
		case "/jjserver.v1.StoreExt/BatchWrite":
			resp := grpcwire.NewEncoder(256)
			for _, f := range fields {
				if f.Number != 3 {
					continue
				}
				nextCommit++
				id := make([]byte, 20)
				id[19] = nextCommit
				itemFields, _ := grpcwire.DecodeFields(f.Bytes)
				resItem := grpcwire.NewEncoder(32)
				if len(itemFields) > 0 && itemFields[0].Number == 3 {
					resItem.AppendBytes(3, id, true)
				} else {
					resItem.AppendBytes(4, id, true)
				}
				resp.AppendBytes(1, resItem.Bytes(), true)
			}
			writeGRPC(w, resp.Bytes())
		case "/commit_store.op_store.OpStoreService/GetOpHeads":
			var repo string
			for _, f := range fields {
				if f.Number == 1 {
					repo = string(f.Bytes)
				}
			}
			cur := heads[repo]
			if len(cur) == 0 {
				cur = [][]byte{make([]byte, opStoreIDLen)}
			}
			resp := grpcwire.NewEncoder(128)
			for _, h := range cur {
				resp.AppendBytes(1, h, true)
			}
			writeGRPC(w, resp.Bytes())
		case "/commit_store.op_store.OpStoreService/WriteView":
			nextView++
			vid := make([]byte, opStoreIDLen)
			vid[15] = nextView
			resp := grpcwire.NewEncoder(32)
			resp.AppendBytes(1, vid, true)
			writeGRPC(w, resp.Bytes())
		case "/commit_store.op_store.OpStoreService/WriteOperation":
			var opRaw []byte
			for _, f := range fields {
				if f.Number == 2 {
					opRaw = f.Bytes
				}
			}
			opFields, _ := grpcwire.DecodeFields(opRaw)
			var parents [][]byte
			for _, f := range opFields {
				if f.Number == 2 {
					parents = append(parents, append([]byte(nil), f.Bytes...))
				}
			}
			nextOp++
			oid := make([]byte, opStoreIDLen)
			oid[15] = nextOp
			opParents[string(oid)] = parents
			resp := grpcwire.NewEncoder(32)
			resp.AppendBytes(1, oid, true)
			writeGRPC(w, resp.Bytes())
		case "/commit_store.op_store.OpStoreService/UpdateOpHeads":
			var repo string
			var oldIDs [][]byte
			var newID []byte
			for _, f := range fields {
				switch f.Number {
				case 1:
					repo = string(f.Bytes)
				case 2:
					oldIDs = append(oldIDs, append([]byte(nil), f.Bytes...))
				case 3:
					newID = append([]byte(nil), f.Bytes...)
				}
			}
			cur := heads[repo]
			var next [][]byte
			for _, h := range cur {
				removed := false
				for _, old := range oldIDs {
					if string(h) == string(old) {
						removed = true
						break
					}
				}
				if !removed && string(h) != string(newID) {
					next = append(next, h)
				}
			}
			next = append(next, newID)
			heads[repo] = next
			resp := grpcwire.NewEncoder(128)
			for _, h := range next {
				resp.AppendBytes(1, h, true)
			}
			writeGRPC(w, resp.Bytes())
		case "/jjserver.v1.StoreExt/ReconcileOpHeads":
			var repo string
			for _, f := range fields {
				if f.Number == 2 {
					repo = string(f.Bytes)
				}
			}
			reconcileIn = append(reconcileIn, repo)
			cur := heads[repo]
			resp := grpcwire.NewEncoder(64)
			if len(cur) > 1 {
				nextOp++
				merged := make([]byte, opStoreIDLen)
				merged[15] = nextOp
				heads[repo] = [][]byte{merged}
				resp.AppendBytes(1, merged, true)
				resp.AppendBool(2, true, true)
				resp.AppendVarint(3, uint64(len(cur)), true)
			} else {
				var single []byte
				if len(cur) == 1 {
					single = cur[0]
				} else {
					single = make([]byte, opStoreIDLen)
				}
				resp.AppendBytes(1, single, true)
				resp.AppendBool(2, false, true)
				resp.AppendVarint(3, 1, true)
			}
			writeGRPC(w, resp.Bytes())
		default:
			http.NotFound(w, r)
		}
	}))
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	srv.Config.Protocols = protocols
	srv.Start()
	defer srv.Close()

	cli, err := grpcwire.NewClient(grpcwire.ClientOptions{
		BaseURL:     srv.URL,
		PoolSize:    1,
		MaxRetries:  1,
		CallTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("grpcwire.NewClient: %v", err)
	}
	defer cli.Close()

	rec := &grpcStoreReconciler{client: cli}
	unitRepos := []string{"torvalds-linux-swm-auth-fs-r1", "torvalds-linux-swm-auth-mm-r1"}
	stats := runSwarmReconcile(t.Context(), "linux-kernel-replay", "r1", unitRepos, rec)
	if !stats.Ran || !stats.Passed {
		t.Fatalf("runSwarmReconcile(real gRPC) = %+v, want ran=true passed=true", stats)
	}
	if stats.PreReconcileMaxHeads != defaultReconcileDivergentHeads || stats.ReconciledRounds != 1 || stats.MergedHeadTotal != defaultReconcileDivergentHeads || stats.MaxPostReconcileHeads != 1 || stats.UnitReposSingleHeadChecked != 2 {
		t.Errorf("reconcile stats = %+v, want pre=%d rounds=1 merged=%d post=1 unit_checked=2",
			stats, defaultReconcileDivergentHeads, defaultReconcileDivergentHeads)
	}
	if !slices.Equal(reconcileIn, []string{stats.SharedRepoID}) {
		t.Errorf("ReconcileOpHeads called on %v, want only shared repo %q (never no-op single-head unit repos)", reconcileIn, stats.SharedRepoID)
	}
	// Verify all 3 sibling ops shared the exact same common base parent op.
	baseOpID := make([]byte, opStoreIDLen)
	baseOpID[15] = 1
	for i := byte(2); i <= 4; i++ {
		oid := make([]byte, opStoreIDLen)
		oid[15] = i
		ps := opParents[string(oid)]
		if len(ps) != 1 || string(ps[0]) != string(baseOpID) {
			t.Errorf("sibling op %d parents = %x, want common base op %x", i, ps, baseOpID)
		}
	}
}

func TestStageRequestsStayWithinDemoAgentdBounds(t *testing.T) {
	// A spec far larger than one request forces chunking; pseudo-random text keeps gzip from shrinking it.
	var big strings.Builder
	for i := 0; big.Len() < 600<<10; i++ {
		fmt.Fprintf(&big, "%x-%d\n", i*2654435761, i)
	}
	files := map[string][]byte{driverScriptName: []byte(laneDriverScript), driverSpecName: []byte(big.String())}
	reqs, err := buildBoundedStageRequests("swm-r1-auth-fs", agyStageDir, driverScriptName, files)
	if err != nil {
		t.Fatalf("buildBoundedStageRequests() error: %v", err)
	}
	if len(reqs) < 3 {
		t.Fatalf("len(stage requests) = %d, want at least 3 for a 600 KiB spec", len(reqs))
	}
	for i, req := range reqs {
		for _, arg := range req.Commands {
			if len(arg) > MaxDemoAgentdArgvBytes {
				t.Errorf("stage request %d argv length = %d, want <= %d", i, len(arg), MaxDemoAgentdArgvBytes)
			}
		}
		raw, err := json.Marshal(req)
		if err != nil {
			t.Fatalf("json.Marshal(stage request %d) error: %v", i, err)
		}
		if len(raw) > MaxDemoAgentdJSONBytes {
			t.Errorf("stage request %d JSON length = %d, want <= %d", i, len(raw), MaxDemoAgentdJSONBytes)
		}
	}
	staged := unpackStagedFiles(t, reqs)
	if string(staged[driverSpecName]) != big.String() || string(staged[driverScriptName]) != laneDriverScript {
		t.Errorf("staged files do not round-trip through the chunked requests")
	}
}

func TestWaitActorRunningAndDemoAgentdHealthz(t *testing.T) {
	t.Run("actor_starting_then_running", func(t *testing.T) {
		states := []string{"ACTOR_STATE_STARTING", "ACTOR_STATE_STARTING", "ACTOR_STATE_RUNNING"}
		var idx atomic.Int32
		err := WaitActorRunning(t.Context(), func(context.Context) (string, error) {
			i := int(idx.Add(1)) - 1
			if i >= len(states) {
				return "ACTOR_STATE_RUNNING", nil
			}
			return states[i], nil
		}, 500*time.Millisecond, 5*time.Millisecond)
		if err != nil {
			t.Errorf("WaitActorRunning(starting->running) = %v, want nil", err)
		}
	})

	t.Run("actor_crashed_fails_fast", func(t *testing.T) {
		err := WaitActorRunning(t.Context(), func(context.Context) (string, error) {
			return "ACTOR_STATE_CRASHED", nil
		}, 500*time.Millisecond, 5*time.Millisecond)
		if err == nil || !strings.Contains(err.Error(), "ACTOR_STATE_CRASHED") {
			t.Errorf("WaitActorRunning(crashed) = %v, want error containing ACTOR_STATE_CRASHED", err)
		}
	})

	t.Run("actor_deleting_fails_fast", func(t *testing.T) {
		err := WaitActorRunning(t.Context(), func(context.Context) (string, error) {
			return "ACTOR_STATE_DELETING", nil
		}, 500*time.Millisecond, 5*time.Millisecond)
		if err == nil || !strings.Contains(err.Error(), "ACTOR_STATE_DELETING") {
			t.Errorf("WaitActorRunning(deleting) = %v, want error containing ACTOR_STATE_DELETING", err)
		}
	})

	t.Run("actor_timeout", func(t *testing.T) {
		err := WaitActorRunning(t.Context(), func(context.Context) (string, error) {
			return "ACTOR_STATE_STARTING", nil
		}, 30*time.Millisecond, 5*time.Millisecond)
		if err == nil || !strings.Contains(err.Error(), "timed out") {
			t.Errorf("WaitActorRunning(timeout) = %v, want timeout error", err)
		}
	})

	t.Run("demo_agentd_healthz_retries_transient_503", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/healthz" {
				http.NotFound(w, r)
				return
			}
			if attempts.Add(1) <= 2 {
				http.Error(w, "starting", http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(livewindow.DemoAgentdHealthResponse{Status: "ok", ClientMode: "jj-lite"})
		}))
		defer srv.Close()

		cli, err := livewindow.NewDemoAgentdClient(srv.URL, "", "", 8090)
		if err != nil {
			t.Fatalf("NewDemoAgentdClient() error: %v", err)
		}
		if err := waitDemoAgentdHealthz(t.Context(), cli, "jj-server-agents", "swm-test-actor", 500*time.Millisecond, 5*time.Millisecond); err != nil {
			t.Errorf("waitDemoAgentdHealthz(transient 503) = %v, want nil", err)
		}
		if got := attempts.Load(); got != 3 {
			t.Errorf("healthz attempt count = %d, want 3", got)
		}
	})
}
