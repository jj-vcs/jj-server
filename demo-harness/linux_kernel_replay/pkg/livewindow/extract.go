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

// Package livewindow extracts the trailing real Linux release-window commits,
// partitions independent subsystem branches (drivers/, mm/, fs/, net/, arch/,
// kernel/, etc.) plus real Linus merge commits, and replays them concurrently
// using direct-Substrate actors and demo-agentd over atenet-router mTLS (zero AX).
package livewindow

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"slices"
	"strings"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/gitwalk"
)

// WindowCommit captures metadata and real Git diff patch for one real Linux commit.
type WindowCommit struct {
	OID       string   `json:"oid"`
	Parents   []string `json:"parents"`
	Author    string   `json:"author"`
	Subject   string   `json:"subject"`
	Subsystem string   `json:"subsystem"`
	Files     []string `json:"files,omitempty"`
	PatchDiff []byte   `json:"-"`
	IsMerge   bool     `json:"is_merge"`
}

// SubsystemLane groups sequential real non-merge commits belonging to one Linux subsystem
// so independent direct-Substrate actors can apply and commit them concurrently.
type SubsystemLane struct {
	Name         string         `json:"name"`
	ClientFlavor string         `json:"client_flavor"` // "jj-lite" or "jj"
	MountMode    string         `json:"mount_mode"`    // "fuse" or "direct"
	Commits      []WindowCommit `json:"commits"`
}

// WindowPlan holds the partitioned live-window replay workload derived strictly from
// real upstream torvalds/linux commits.
type WindowPlan struct {
	BaseCommitOID     string          `json:"base_commit_oid"`
	HeadCommitOID     string          `json:"head_commit_oid"`
	TotalCommits      int             `json:"total_commits"`
	NonMergeCommits   int             `json:"non_merge_commits"`
	MergeCommitsCount int             `json:"merge_commits_count"`
	Lanes             []SubsystemLane `json:"lanes"`
	Merges            []WindowCommit  `json:"merges"`
}

// ClassifySubsystem maps touched repository-relative file paths to a canonical Linux
// kernel subsystem bucket (drivers, mm, fs, net, arch, kernel, sound, include, tools, other).
func ClassifySubsystem(paths []string) string {
	if len(paths) == 0 {
		return "other"
	}
	counts := make(map[string]int, 4)
	for _, p := range paths {
		cleaned := strings.TrimPrefix(strings.TrimSpace(p), "./")
		top := cleaned
		if slash := strings.IndexByte(cleaned, '/'); slash >= 0 {
			top = cleaned[:slash]
		}
		bucket := normalizeSubsystemBucket(top)
		counts[bucket]++
	}
	bestBucket := "other"
	bestCount := -1
	for _, b := range []string{"drivers", "mm", "fs", "net", "arch", "kernel", "sound", "include", "tools", "security", "crypto", "block", "other"} {
		if c := counts[b]; c > bestCount {
			bestCount = c
			bestBucket = b
		}
	}
	return bestBucket
}

func normalizeSubsystemBucket(top string) string {
	switch top {
	case "drivers", "mm", "fs", "net", "arch", "kernel", "sound", "include", "tools", "security", "crypto", "block":
		return top
	case "Documentation", "scripts", "samples", "rust", "io_uring", "ipc", "lib", "init", "certs", "usr", "virt":
		return "kernel"
	default:
		return "other"
	}
}

// PartitionLanes groups non-merge commits by subsystem and distributes them across up to
// maxActors concurrent lanes using clientMode ("jj-lite" zero-copy FUSE default for ~97k-file
// Linux trees, "mixed" alternating jj-lite and jj, or "jj").
func PartitionLanes(commits []WindowCommit, maxActors int, clientMode string) ([]SubsystemLane, []WindowCommit) {
	if maxActors < 1 {
		maxActors = 2
	}
	if strings.TrimSpace(clientMode) == "" {
		clientMode = "jj-lite"
	}
	bySub := make(map[string][]WindowCommit)
	var merges []WindowCommit
	for _, c := range commits {
		if c.IsMerge || len(c.Parents) > 1 {
			c.IsMerge = true
			merges = append(merges, c)
			continue
		}
		sub := c.Subsystem
		if sub == "" {
			sub = ClassifySubsystem(c.Files)
			c.Subsystem = sub
		}
		bySub[sub] = append(bySub[sub], c)
	}

	// Deterministic ordering by descending commit count, then subsystem name.
	subNames := make([]string, 0, len(bySub))
	for name := range bySub {
		subNames = append(subNames, name)
	}
	slices.SortFunc(subNames, func(a, b string) int {
		if len(bySub[a]) != len(bySub[b]) {
			if len(bySub[a]) > len(bySub[b]) {
				return -1
			}
			return 1
		}
		return strings.Compare(a, b)
	})

	// Fold overflow minor subsystems into the last lane when unique subsystems exceed maxActors.
	if len(subNames) > maxActors {
		keep := subNames[:maxActors]
		overflow := subNames[maxActors:]
		last := keep[len(keep)-1]
		for _, extra := range overflow {
			bySub[last] = append(bySub[last], bySub[extra]...)
			delete(bySub, extra)
		}
		subNames = keep
	}

	lanes := make([]SubsystemLane, 0, len(subNames))
	for i, name := range subNames {
		flavor := "jj-lite"
		mount := "fuse"
		if clientMode == "jj" || (clientMode == "mixed" && i%2 == 1) {
			flavor = "jj"
			mount = "direct"
		}
		lanes = append(lanes, SubsystemLane{
			Name:         name,
			ClientFlavor: flavor,
			MountMode:    mount,
			Commits:      bySub[name],
		})
	}
	return lanes, merges
}

// ExtractWindow inspects the real bare Git repository to extract the trailing windowCount
// commits before endRef, their real git diff patches, and their subsystem lane partition.
func ExtractWindow(ctx context.Context, gitBin, repoDir, sinceRef, endRef string, windowCount, maxActors int, clientMode string) (*WindowPlan, error) {
	if strings.TrimSpace(gitBin) == "" {
		gitBin = "git"
	}
	allCommits, err := gitwalk.ListCommitsTopoReverse(ctx, gitBin, repoDir, sinceRef, endRef)
	if err != nil {
		return nil, fmt.Errorf("listing commits for live window: %v", err)
	}
	if len(allCommits) == 0 {
		return nil, fmt.Errorf("no commits found in %q", repoDir)
	}
	if windowCount <= 0 || windowCount > len(allCommits) {
		windowCount = len(allCommits)
	}
	startIdx := len(allCommits) - windowCount
	windowOIDs := allCommits[startIdx:]

	plan := &WindowPlan{
		HeadCommitOID: windowOIDs[len(windowOIDs)-1].Hex(),
		TotalCommits:  len(windowOIDs),
	}
	if startIdx > 0 {
		plan.BaseCommitOID = allCommits[startIdx-1].Hex()
	}

	windowCommits := make([]WindowCommit, 0, len(windowOIDs))
	for _, oid := range windowOIDs {
		wc, cErr := inspectCommit(ctx, gitBin, repoDir, oid.Hex())
		if cErr != nil {
			return nil, cErr
		}
		if plan.BaseCommitOID == "" && len(wc.Parents) > 0 {
			plan.BaseCommitOID = wc.Parents[0]
		}
		windowCommits = append(windowCommits, wc)
	}

	lanes, merges := PartitionLanes(windowCommits, maxActors, clientMode)
	plan.Lanes = lanes
	plan.Merges = merges
	plan.MergeCommitsCount = len(merges)
	plan.NonMergeCommits = len(windowCommits) - len(merges)
	return plan, nil
}

func inspectCommit(ctx context.Context, gitBin, repoDir, oidHex string) (WindowCommit, error) {
	metaOut, err := execGitBytes(ctx, gitBin, repoDir, "show", "-s", "--format=%H%x00%P%x00%an <%ae>%x00%s", oidHex)
	if err != nil {
		return WindowCommit{}, fmt.Errorf("inspecting commit %s metadata: %v", oidHex, err)
	}
	parts := bytes.Split(bytes.TrimRight(metaOut, "\r\n"), []byte{0})
	if len(parts) < 4 {
		return WindowCommit{}, fmt.Errorf("unexpected git show output for %s", oidHex)
	}
	var parents []string
	if pStr := strings.TrimSpace(string(parts[1])); pStr != "" {
		parents = strings.Fields(pStr)
	}

	filesOut, err := execGitBytes(ctx, gitBin, repoDir, "diff-tree", "--no-commit-id", "--name-only", "-r", "-m", "--first-parent", oidHex)
	if err != nil {
		return WindowCommit{}, fmt.Errorf("listing files for %s: %v", oidHex, err)
	}
	var files []string
	for _, line := range strings.Split(strings.TrimSpace(string(filesOut)), "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			files = append(files, trimmed)
		}
	}

	wc := WindowCommit{
		OID:       string(parts[0]),
		Parents:   parents,
		Author:    string(parts[2]),
		Subject:   string(parts[3]),
		Subsystem: ClassifySubsystem(files),
		Files:     files,
		IsMerge:   len(parents) > 1,
	}

	// Extract real unified binary diff patch for non-merge commits with a parent.
	if !wc.IsMerge && len(parents) == 1 {
		patchBytes, pErr := execGitBytes(ctx, gitBin, repoDir, "diff", "--binary", parents[0], oidHex)
		if pErr != nil {
			return WindowCommit{}, fmt.Errorf("extracting real git diff for %s: %v", oidHex, pErr)
		}
		wc.PatchDiff = patchBytes
	}
	return wc, nil
}

func execGitBytes(ctx context.Context, gitBin, repoDir string, args ...string) ([]byte, error) {
	full := append([]string{"--git-dir=" + repoDir}, args...)
	cmd := exec.CommandContext(ctx, gitBin, full...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git %v: %v (%s)", args, err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}
