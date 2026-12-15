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

package bench

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	backendpb "jjserver.io/jjserver/proto/gen/go/commit_store/backend"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

const (
	w3MaxAutoWalkCommits     = 16384
	w3MaxAutoConflictPaths   = 32
	w3ChunkedUploadThreshold = 4 * 1024 * 1024
	w3UploadChunkBytes       = 1024 * 1024
)

// W3MergeCase describes one real Linux kernel merge conflict case for Marina Capsule Jetski resolution.
type W3MergeCase struct {
	Name              string            `json:"name"`
	MergeOID          string            `json:"merge_oid"`
	Subject           string            `json:"subject"`
	Parents           []string          `json:"parents"`
	MergeBases        []string          `json:"merge_bases,omitempty"`
	ShallowBoundaries []string          `json:"shallow_boundaries,omitempty"`
	IndexWalkCommits  int               `json:"index_walk_commits,omitempty"`
	ConflictedPaths   []string          `json:"conflicted_paths"`
	UpstreamBlobs     map[string]string `json:"upstream_blobs,omitempty"`
}

// W3Config configures Workload W3: Marina Capsule Jetski Multi-Way Merge on jj + jj-vfs --jj-client.
type W3Config struct {
	Track              string
	RunID              string
	ProjectID          string
	RepoIDPrefix       string
	JJServerURL        string
	AuthToken          string
	AuthTokenSource    *TokenSource
	TokenFile          string
	JJBin              string // must be jj client (e.g. jj-client / jj), NEVER jj-lite
	JJVFSBin           string // jj-vfs supporting --jj-client
	GitBin             string
	RepoDir            string // e.g. ~/tmp/jj_server_work/linux-files.git
	SinceRef           string // default v7.3
	EndRef             string // default d06ce6f1eb5eeffd4ebcfde345dc34a98131d106
	MergeOIDs          []string
	MaxCases           int
	Model              string // default gemini-4-hydrogen; *-pro* strictly rejected
	LauncherURL        string // optional running infra/marina/sidecar/launcher.py --serve URL
	LauncherScript     string // optional path to infra/marina/sidecar/launcher.py to auto-launch
	WorkspaceMode      string // "exchange" (default) or "mount" (requires --no-userns)
	NoUserNS           bool
	FilesPerSession    int
	SessionParallelism int
	AgentTimeoutSec    float64
	SyntaxVerifyMode   string // "clang" or "structural" (default "clang" with fallback detail)
	WorkDir            string
	SystemNamespace    string
	AgentNamespace     string
	BuildNamespace     string

	GitRepo   string
	GitSync   *GitSyncClient
	K8s       *K8sClient
	JJClients *JJServerClients
}

// ExtractConflictedLinuxMerges scans real merge commits in sinceRef..endRef of repoDir
// using an isolated temporary GIT_OBJECT_DIRECTORY and `git merge-tree --write-tree`
// (never mutating repoDir) to find real conflicted Linux kernel merge commits.
func ExtractConflictedLinuxMerges(ctx context.Context, gitBin, repoDir, sinceRef, endRef string, explicitOIDs []string, maxCases int) ([]W3MergeCase, error) {
	if strings.TrimSpace(gitBin) == "" {
		gitBin = "git"
	}
	if strings.TrimSpace(repoDir) == "" {
		return nil, errors.New("W3 --repo-dir must not be empty")
	}
	if maxCases <= 0 {
		maxCases = 3
	}
	gitDir, err := resolveGitDir(ctx, gitBin, repoDir)
	if err != nil {
		return nil, err
	}
	baseEnv := sanitizedGitEnv(gitDir)

	var candidates []struct {
		oid     string
		parents []string
		subject string
	}

	if len(explicitOIDs) > 0 {
		for _, oid := range explicitOIDs {
			trimmed := strings.TrimSpace(oid)
			if trimmed == "" {
				continue
			}
			line, err := runGitOut(ctx, gitBin, baseEnv, "log", "-1", "--format=%H\t%P\t%s", trimmed)
			if err != nil {
				return nil, fmt.Errorf("inspecting merge %s: %w", trimmed, err)
			}
			parts := strings.SplitN(strings.TrimSpace(line), "\t", 3)
			if len(parts) < 3 {
				continue
			}
			parents := strings.Fields(parts[1])
			if len(parents) < 2 {
				continue
			}
			candidates = append(candidates, struct {
				oid     string
				parents []string
				subject string
			}{oid: parts[0], parents: parents, subject: parts[2]})
		}
	} else {
		if strings.TrimSpace(endRef) == "" {
			endRef = DefaultLinuxEndRef
		}
		revRange := endRef
		if strings.TrimSpace(sinceRef) != "" {
			revRange = sinceRef + ".." + endRef
		}
		out, err := runGitOut(ctx, gitBin, baseEnv, "log", "--first-parent", "--merges", "-n", "300", "--format=%H\t%P\t%s", revRange)
		if err != nil {
			return nil, fmt.Errorf("enumerating merges in %s: %w", revRange, err)
		}
		for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			parts := strings.SplitN(line, "\t", 3)
			if len(parts) < 3 {
				continue
			}
			parents := strings.Fields(parts[1])
			if len(parents) < 2 {
				continue
			}
			candidates = append(candidates, struct {
				oid     string
				parents []string
				subject string
			}{oid: parts[0], parents: parents, subject: parts[2]})
		}
	}

	// Use isolated temporary GIT_OBJECT_DIRECTORY so merge-tree never mutates repoDir.
	objDir, err := runGitOut(ctx, gitBin, baseEnv, "rev-parse", "--path-format=absolute", "--git-path", "objects")
	if err != nil {
		return nil, err
	}
	tmpObjDir, err := os.MkdirTemp("", "mpb-w3-objs-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpObjDir)
	mtEnv := append(slices.Clone(baseEnv),
		"GIT_OBJECT_DIRECTORY="+tmpObjDir,
		"GIT_ALTERNATE_OBJECT_DIRECTORIES="+strings.TrimSpace(objDir),
	)

	var cases []W3MergeCase
	for _, cand := range candidates {
		if len(cases) >= maxCases {
			break
		}
		conflictPaths, conflicted, err := probeMergeTreeConflicts(ctx, gitBin, mtEnv, cand.parents[0], cand.parents[1])
		if err != nil || !conflicted || len(conflictPaths) == 0 {
			continue
		}
		if len(explicitOIDs) == 0 && len(conflictPaths) > w3MaxAutoConflictPaths {
			continue
		}
		mergeBases := computePairwiseMergeBases(ctx, gitBin, baseEnv, cand.parents)
		if len(mergeBases) == 0 {
			continue
		}
		shallowBoundaries, walkCommits, exactCommon, fErr := computeSealedIndexFrontier(ctx, gitBin, baseEnv, cand.parents, mergeBases)
		if fErr != nil || len(shallowBoundaries) == 0 {
			continue
		}
		if len(explicitOIDs) == 0 && (!exactCommon || walkCommits > w3MaxAutoWalkCommits) {
			continue
		}
		upstream := make(map[string]string, len(conflictPaths))
		for _, rel := range conflictPaths {
			blobOID, bErr := runGitOut(ctx, gitBin, baseEnv, "rev-parse", "--verify", cand.oid+":"+rel)
			if bErr == nil {
				upstream[rel] = strings.TrimSpace(blobOID)
			}
		}
		cases = append(cases, W3MergeCase{
			Name:              fmt.Sprintf("case-%02d-%s", len(cases)+1, shortHex(cand.oid)),
			MergeOID:          cand.oid,
			Subject:           cand.subject,
			Parents:           cand.parents,
			MergeBases:        mergeBases,
			ShallowBoundaries: shallowBoundaries,
			IndexWalkCommits:  walkCommits,
			ConflictedPaths:   conflictPaths,
			UpstreamBlobs:     upstream,
		})
	}
	if len(cases) == 0 {
		return nil, fmt.Errorf("no conflicted real Linux merges found in %s (since=%q end=%q)", repoDir, sinceRef, endRef)
	}
	return cases, nil
}

// computeSealedIndexFrontier computes the exact lower commit frontier sealing off
// S = (::parents[0] | ::parents[1] | ...) \ (::mergeBases[0] | ...).
// Passing all returned boundaries via JJ_SERVER_SHALLOW_BOUNDARIES prevents jj's DefaultIndex
// walk from escaping down ancient side-branch roots and truncating before reaching mergeBases.
func computeSealedIndexFrontier(ctx context.Context, gitBin string, env, parents, mergeBases []string) ([]string, int, bool, error) {
	args := make([]string, 0, 2+len(parents)+len(mergeBases))
	args = append(args, "rev-list", "--parents")
	args = append(args, parents...)
	for _, mb := range mergeBases {
		args = append(args, "^"+mb)
	}
	out, err := runGitOut(ctx, gitBin, env, args...)
	if err != nil {
		return nil, 0, false, err
	}
	inSet := make(map[string]bool)
	parentsOf := make(map[string][]string)
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		cid := fields[0]
		inSet[cid] = true
		if len(fields) > 1 {
			parentsOf[cid] = fields[1:]
		}
	}
	mbSet := make(map[string]bool, len(mergeBases))
	boundarySet := make(map[string]bool, len(mergeBases)+16)
	for _, mb := range mergeBases {
		mbSet[mb] = true
		boundarySet[mb] = true
	}
	for _, ps := range parentsOf {
		for _, p := range ps {
			if !inSet[p] {
				boundarySet[p] = true
			}
		}
	}
	boundaries := make([]string, 0, len(boundarySet))
	for b := range boundarySet {
		boundaries = append(boundaries, b)
	}
	slices.Sort(boundaries)

	// Verify pairwise reachability within S U boundarySet intersects strictly on mergeBases.
	reachSets := make([]map[string]bool, len(parents))
	for i, root := range parents {
		seen := map[string]bool{root: true}
		queue := []string{root}
		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			if !inSet[cur] {
				continue
			}
			for _, p := range parentsOf[cur] {
				if !seen[p] {
					seen[p] = true
					queue = append(queue, p)
				}
			}
		}
		reachSets[i] = seen
	}
	exactCommon := true
	for i := 0; i < len(reachSets) && exactCommon; i++ {
		for j := i + 1; j < len(reachSets) && exactCommon; j++ {
			for node := range reachSets[i] {
				if reachSets[j][node] && boundarySet[node] && !mbSet[node] {
					exactCommon = false
					break
				}
			}
		}
	}
	return boundaries, len(inSet) + len(boundarySet), exactCommon, nil
}

func computePairwiseMergeBases(ctx context.Context, gitBin string, env, parents []string) []string {
	seen := make(map[string]bool)
	var bases []string
	for i := 0; i < len(parents); i++ {
		for j := i + 1; j < len(parents); j++ {
			out, err := runGitOut(ctx, gitBin, env, "merge-base", "--all", parents[i], parents[j])
			if err != nil {
				continue
			}
			for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
				oid := strings.TrimSpace(line)
				if oid != "" && !seen[oid] {
					seen[oid] = true
					bases = append(bases, oid)
				}
			}
		}
	}
	slices.Sort(bases)
	return bases
}

func probeMergeTreeConflicts(ctx context.Context, gitBin string, env []string, p1, p2 string) ([]string, bool, error) {
	cmd := exec.CommandContext(ctx, gitBin, "merge-tree", "--write-tree", "--name-only", p1, p2)
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err == nil {
		return nil, false, nil
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
		return nil, false, fmt.Errorf("git merge-tree %s %s: %v (%s)", shortHex(p1), shortHex(p2), err, strings.TrimSpace(stderr.String()))
	}
	// Exit code 1 means conflicts: line 1 is tree OID, subsequent non-empty lines until blank line are conflicted paths.
	lines := strings.Split(stdout.String(), "\n")
	var paths []string
	seen := make(map[string]bool)
	for i := 1; i < len(lines); i++ {
		line := strings.TrimSpace(lines[i])
		if line == "" {
			break
		}
		if !seen[line] {
			seen[line] = true
			paths = append(paths, line)
		}
	}
	slices.Sort(paths)
	return paths, len(paths) > 0, nil
}

// ValidateJJClientBinary rejects any jj-lite binary so W3 strictly runs on the jj client.
func ValidateJJClientBinary(jjBin string) error {
	base := strings.ToLower(filepath.Base(strings.TrimSpace(jjBin)))
	if base == "" {
		return errors.New("W3 --jj-bin must not be empty")
	}
	if strings.Contains(base, "jj-lite") {
		return fmt.Errorf("W3 forbids jj-lite (%q); must use jj client binary (jj-client / jj)", jjBin)
	}
	return nil
}

// RunW3MarinaJetski executes real Marina Capsule Jetski multi-way merge resolution
// inside a `jj` + `jj-vfs --jj-client` workspace against Track 1 or Track 2 jj-server.
func RunW3MarinaJetski(ctx context.Context, cfg W3Config) (*W3Result, RuntimeVerify) {
	if strings.TrimSpace(cfg.Model) == "" {
		cfg.Model = DefaultJetskiModel
	}
	if strings.TrimSpace(cfg.JJBin) == "" {
		cfg.JJBin = "jj"
	}
	if strings.TrimSpace(cfg.JJVFSBin) == "" {
		cfg.JJVFSBin = "jj-vfs"
	}
	if strings.TrimSpace(cfg.GitBin) == "" {
		cfg.GitBin = "git"
	}
	if cfg.FilesPerSession <= 0 {
		cfg.FilesPerSession = 4
	}
	if cfg.SessionParallelism <= 0 {
		cfg.SessionParallelism = 4
	}
	if cfg.AgentTimeoutSec <= 0 {
		cfg.AgentTimeoutSec = 1800
	}
	if strings.TrimSpace(cfg.WorkspaceMode) == "" {
		if cfg.NoUserNS {
			cfg.WorkspaceMode = "mount"
		} else {
			cfg.WorkspaceMode = "exchange"
		}
	}
	if strings.TrimSpace(cfg.SyntaxVerifyMode) == "" {
		cfg.SyntaxVerifyMode = "clang"
	}
	if strings.TrimSpace(cfg.GitRepo) == "" {
		cfg.GitRepo = "torvalds-linux"
	}
	if strings.TrimSpace(cfg.RepoIDPrefix) == "" {
		cfg.RepoIDPrefix = fmt.Sprintf("w3-%s-%s", sanitizeK8sName(cfg.Track, 4), sanitizeK8sName(cfg.RunID, 12))
	}

	verify := RuntimeVerify{
		ClientMode:                "jj",
		ClientBin:                 cfg.JJBin,
		ZeroKubectlAteInSubstrate: cfg.Track == TrackSubstrate,
	}
	res := &W3Result{
		Track:          cfg.Track,
		RequestedModel: cfg.Model,
	}

	// Hard guard 1: strictly reject any *-pro* model!
	if err := ValidateNonProModel(cfg.Model); err != nil {
		res.Error = err.Error()
		return res, verify
	}
	// Hard guard 2: strictly reject jj-lite!
	if err := ValidateJJClientBinary(cfg.JJBin); err != nil {
		res.Error = err.Error()
		return res, verify
	}
	// Hard guard 3: WorkDir must be outside CitC.
	if err := ValidateNonCitCPath(cfg.WorkDir); err != nil {
		res.Error = err.Error()
		return res, verify
	}
	if cfg.K8s == nil {
		res.Error = "K8sClient is required to verify bazel.enabled=false and track isolation"
		return res, verify
	}
	bOK, bCount, bDetail, bErr := cfg.K8s.VerifyBazelDisabled(ctx, cfg.SystemNamespace, cfg.BuildNamespace)
	verify.BazelDisabledVerified = bErr == nil && bOK
	verify.BazelBuildPodsCount = bCount
	verify.Detail = bDetail
	if bErr != nil || !bOK {
		res.Error = firstNonEmpty(bDetail, fmt.Sprint(bErr))
		return res, verify
	}
	if cfg.Track == TrackK8s {
		zOK, zDetail := cfg.K8s.VerifyZeroAteSystemEvents(ctx, cfg.SystemNamespace, cfg.AgentNamespace)
		verify.ZeroSubstrateInK8s = zOK
		if !zOK {
			res.Error = zDetail
			return res, verify
		}
	}
	if cfg.JJClients == nil || cfg.JJClients.Backend == nil || cfg.JJClients.OpStore == nil || cfg.JJClients.StoreExt == nil {
		res.Error = "JJServerClients is required for W3 ReconcileOpHeads verification"
		return res, verify
	}
	if cfg.GitSync == nil {
		res.Error = "GitSyncClient is required for W3 async 1:1 SHA-1 git-server verification"
		return res, verify
	}
	if err := os.MkdirAll(cfg.WorkDir, 0o755); err != nil {
		res.Error = fmt.Sprintf("creating W3 work dir: %v", err)
		return res, verify
	}

	// Ensure Marina launcher HTTP server is reachable (auto-start launcher.py --serve if needed).
	launcherURL := strings.TrimRight(strings.TrimSpace(cfg.LauncherURL), "/")
	var stopLauncher func()
	if launcherURL == "" {
		if strings.TrimSpace(cfg.LauncherScript) == "" {
			res.Error = "W3 requires --launcher-url or --launcher-script (infra/marina/sidecar/launcher.py)"
			return res, verify
		}
		u, stop, err := startMarinaLauncherServer(ctx, cfg.LauncherScript, cfg.WorkDir)
		if err != nil {
			res.Error = fmt.Sprintf("starting Marina launcher: %v", err)
			return res, verify
		}
		launcherURL = u
		stopLauncher = stop
		defer stopLauncher()
	}

	cases, err := ExtractConflictedLinuxMerges(ctx, cfg.GitBin, cfg.RepoDir, cfg.SinceRef, cfg.EndRef, cfg.MergeOIDs, cfg.MaxCases)
	if err != nil {
		res.Error = err.Error()
		return res, verify
	}

	// Prepare token file (0600 inside private /tmp dir) if AuthTokenSource or AuthToken provided.
	tokenFile := strings.TrimSpace(cfg.TokenFile)
	managedTokenFile := false
	if tokenFile == "" && (cfg.AuthTokenSource != nil || strings.TrimSpace(cfg.AuthToken) != "") {
		td, err := os.MkdirTemp("/tmp", "mpb-w3-tok-")
		if err != nil {
			res.Error = err.Error()
			return res, verify
		}
		defer os.RemoveAll(td)
		tokenFile = filepath.Join(td, "token")
		managedTokenFile = true
		initialTok := strings.TrimSpace(cfg.AuthToken)
		if cfg.AuthTokenSource != nil {
			tVal, tErr := cfg.AuthTokenSource.Token(ctx)
			if tErr != nil {
				res.Error = fmt.Sprintf("minting W3 auth token: %v", tErr)
				return res, verify
			}
			initialTok = tVal
		}
		if err := os.WriteFile(tokenFile, []byte(initialTok), 0o600); err != nil {
			res.Error = err.Error()
			return res, verify
		}
	}

	knownPresentOIDs := make(map[string]bool)
	tAll := time.Now()
	allPassed := true
	allVFS := true
	allWC := true
	for i, mc := range cases {
		if managedTokenFile && cfg.AuthTokenSource != nil {
			if freshTok, tErr := cfg.AuthTokenSource.Token(ctx); tErr == nil && freshTok != "" {
				tmpTok := tokenFile + ".tmp"
				if os.WriteFile(tmpTok, []byte(freshTok), 0o600) == nil {
					_ = os.Rename(tmpTok, tokenFile)
				}
			}
		}
		cRes := runW3Case(ctx, cfg, launcherURL, tokenFile, i, mc, knownPresentOIDs)
		res.Cases = append(res.Cases, cRes)
		res.TotalSessions += cRes.Sessions
		res.TotalTurns += cRes.Turns
		res.TotalInputTokens += cRes.InputTokens
		res.TotalOutputTokens += cRes.OutputTokens
		if !cRes.Passed {
			allPassed = false
		}
		if !cRes.VFSMounted {
			allVFS = false
		}
		if cRes.WorkingCopyType != ExpectedWorkingCopyType {
			allWC = false
		}
	}
	res.TotalWallSec = Round2(time.Since(tAll).Seconds())

	// Multi-head ReconcileOpHeads gated strictly on pre_reconcile_max_heads > 1.
	if len(cases) > 0 && len(cases[0].Parents) > 0 {
		recPrefix := fmt.Sprintf("w3-rec-%s", sanitizeK8sName(cfg.RunID, 12))
		res.Reconcile = RunMultiHeadReconcile(ctx, cfg.JJClients, cfg.AuthToken, cfg.ProjectID, recPrefix, cases[0].Parents[0], 4, 2)
		if !res.Reconcile.Passed {
			allPassed = false
		}
	} else {
		res.Reconcile = ReconcileResult{Error: "no W3 cases available for ReconcileOpHeads"}
		allPassed = false
	}

	verify.EntrypointVerified = len(res.Cases) > 0 && allWC
	verify.VFSMounted = len(res.Cases) > 0 && allVFS
	if len(res.Cases) > 0 && allWC {
		verify.WorkingCopyType = ExpectedWorkingCopyType
	}
	res.Passed = len(res.Cases) > 0 && allPassed
	if !res.Passed && res.Error == "" {
		for _, c := range res.Cases {
			if c.Error != "" {
				res.Error = fmt.Sprintf("%s: %s", c.Name, c.Error)
				break
			}
		}
	}
	return res, verify
}

func runW3Case(ctx context.Context, cfg W3Config, launcherURL, tokenFile string, caseIdx int, mc W3MergeCase, knownPresentOIDs map[string]bool) W3CaseResult {
	out := W3CaseResult{
		Name:             mc.Name,
		MergeOID:         mc.MergeOID,
		Subject:          mc.Subject,
		Parents:          slices.Clone(mc.Parents),
		RequestedModel:   cfg.Model,
		SyntaxVerifyMode: cfg.SyntaxVerifyMode,
	}

	repoID := fmt.Sprintf("%s-c%02d", cfg.RepoIDPrefix, caseIdx)
	// Under --objects=window-closure, merge bases (and parents outside the 501-commit window)
	// may lack tree/blob objects in cc_objects; upload only the missing verbatim Git tree/blob
	// closure for (parents..., merge_bases...) before running `jj new`.
	targetCommits := make([]string, 0, len(mc.Parents)+len(mc.MergeBases))
	targetCommits = append(targetCommits, mc.Parents...)
	targetCommits = append(targetCommits, mc.MergeBases...)
	if err := EnsureW3MergeClosureInJJServer(ctx, cfg.JJClients, cfg.AuthToken, cfg.ProjectID, repoID, cfg.GitBin, cfg.RepoDir, cfg.EndRef, targetCommits, knownPresentOIDs); err != nil {
		out.Error = fmt.Sprintf("ensuring W3 merge tree/blob closure in jj-server: %v", err)
		return out
	}

	caseDir := filepath.Join(cfg.WorkDir, mc.Name)
	mountDir := filepath.Join(caseDir, "mnt")
	stageDir := filepath.Join(caseDir, "stage")
	for _, d := range []string{mountDir, stageDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			out.Error = err.Error()
			return out
		}
	}
	// Keep control socket under /tmp so Unix socket path stays well under 108 bytes.
	stateDir, err := os.MkdirTemp("/tmp", "mpb-w3-st-")
	if err != nil {
		out.Error = err.Error()
		return out
	}
	defer os.RemoveAll(stateDir)

	specBytes, _ := json.Marshal(map[string]any{
		"name":                mc.Name,
		"merge_oid":           mc.MergeOID,
		"subject":             mc.Subject,
		"parents":             mc.Parents,
		"merge_bases":         mc.MergeBases,
		"expected_paths":      mc.ConflictedPaths,
		"upstream_blobs":      mc.UpstreamBlobs,
		"model":               cfg.Model,
		"launcher_url":        launcherURL,
		"workspace_mode":      cfg.WorkspaceMode,
		"files_per_session":   cfg.FilesPerSession,
		"session_parallelism": cfg.SessionParallelism,
		"agent_timeout_sec":   cfg.AgentTimeoutSec,
		"syntax_verify_mode":  cfg.SyntaxVerifyMode,
		"jj_bin":              cfg.JJBin,
	})
	specPath := filepath.Join(stageDir, "spec.json")
	driverPath := filepath.Join(stageDir, "w3_driver.py")
	if err := os.WriteFile(specPath, specBytes, 0o644); err != nil {
		out.Error = err.Error()
		return out
	}
	if err := os.WriteFile(driverPath, []byte(w3JJClientDriverPy), 0o755); err != nil {
		out.Error = err.Error()
		return out
	}

	sockPath := filepath.Join(stateDir, "vfs.sock")
	readyPath := filepath.Join(stateDir, "ready.json")
	vfsArgs := []string{
		"run",
		"--jj-client",
		"--mountpoint", mountDir,
		"--server", cfg.JJServerURL,
		"--project", cfg.ProjectID,
		"--repo", repoID,
		"--base-commit", mc.Parents[0],
		"--state-dir", stateDir,
		"--control-socket", sockPath,
		"--ready-file", readyPath,
	}
	if cfg.NoUserNS {
		vfsArgs = append(vfsArgs, "--no-userns")
	}
	vfsArgs = append(vfsArgs, "--", "python3", driverPath)

	cmd := exec.CommandContext(ctx, cfg.JJVFSBin, vfsArgs...)
	cmd.Dir = caseDir
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
	}
	cmd.WaitDelay = 15 * time.Second

	env := make([]string, 0, len(os.Environ())+14)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "JJ_SERVER_SHALLOW_BOUNDARIES=") || strings.HasPrefix(kv, "JJ_SERVER_INDEX_MAX_COMMITS=") {
			continue
		}
		if tokenFile != "" && (strings.HasPrefix(kv, "JJ_SERVER_TOKEN=") || strings.HasPrefix(kv, "JJ_SERVER_TOKEN_FILE=")) {
			continue
		}
		env = append(env, kv)
	}
	boundaries := mc.ShallowBoundaries
	if len(boundaries) == 0 {
		boundaries = mc.MergeBases
	}
	indexMax := max(8192, mc.IndexWalkCommits+1024)
	env = append(env,
		"JJ_SERVER_URL="+cfg.JJServerURL,
		"JJ_SERVER_PROJECT="+cfg.ProjectID,
		"JJ_SERVER_REPO="+repoID,
		"JJ_SERVER_BASE="+mc.Parents[0],
		"JJ_SERVER_VFS_SOCKET="+sockPath,
		"JJ_SERVER_VFS_JJ_CLIENT=1",
		"JJ_SERVER_SHALLOW_BOUNDARIES="+strings.Join(boundaries, ","),
		"JJ_SERVER_INDEX_MAX_COMMITS="+strconv.Itoa(indexMax),
		"W3_SPEC_FILE="+specPath,
		"W3_MOUNT_DIR="+mountDir,
		"W3_STATE_DIR="+stateDir,
		"W3_READY_FILE="+readyPath,
	)
	if tokenFile != "" {
		env = append(env, "JJ_SERVER_TOKEN_FILE="+tokenFile)
	}
	cmd.Env = env

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	runErr := cmd.Run()
	_ = os.WriteFile(filepath.Join(caseDir, "driver.stderr.log"), stderr.Bytes(), 0o644)

	var parsed W3DriverPayload
	if pErr := ExtractDelimitedJSON(stdout.String(), benchJSONBegin, benchJSONEnd, &parsed); pErr != nil {
		out.Error = fmt.Sprintf("parsing W3 driver JSON: %v (runErr=%v stderr=%q)", pErr, runErr, shortTail(stderr.String(), 300))
		return out
	}

	out.ConflictedPaths = parsed.ConflictedPaths
	out.MarkersVerifiedPaths = parsed.MarkersVerifiedPaths
	out.UnresolvedPaths = parsed.UnresolvedPaths
	out.MarkerLinesLeft = parsed.MarkerLinesLeft
	out.Sessions = parsed.Sessions
	out.ConversationIDs = parsed.ConversationIDs
	out.ObservedModel = parsed.ObservedModel
	out.Turns = parsed.Turns
	out.InputTokens = parsed.InputTokens
	out.OutputTokens = parsed.OutputTokens
	out.AgentWallMs = parsed.AgentWallMs
	out.DriverWallMs = parsed.DriverWallMs
	out.SyntaxChecked = parsed.SyntaxChecked
	out.SyntaxFailedFiles = parsed.SyntaxFailedFiles
	out.SyntaxDiagnostics = parsed.SyntaxDiagnostics
	out.UpstreamVerifiableFiles = parsed.UpstreamVerifiableFiles
	out.UpstreamExactMatches = parsed.UpstreamExactMatches
	out.ResolvedCommitID = parsed.ResolvedCommitID
	out.WorkingCopyType = parsed.WorkingCopyType
	out.VFSMounted = parsed.VFSMounted

	// Re-enforce no-Pro guard against observed model returned by launcher telemetry!
	if parsed.ObservedModel != "" && IsProModel(parsed.ObservedModel) {
		out.Error = fmt.Sprintf("observed disallowed *-pro* model in W3 session telemetry: %q", parsed.ObservedModel)
		return out
	}
	if runErr != nil || parsed.Error != "" {
		out.Error = firstNonEmpty(parsed.Error, fmt.Sprint(runErr))
		return out
	}

	// Verify 1:1 SHA-1 parity on git-server for the resolved jj commit!
	if out.ResolvedCommitID != "" {
		branch := fmt.Sprintf("refs/heads/w3-%s-%s", sanitizeK8sName(cfg.Track, 8), sanitizeK8sName(mc.Name, 24))
		out.GitSync = cfg.GitSync.SyncAndVerify(ctx, cfg.ProjectID, repoID, cfg.GitRepo, branch, []string{out.ResolvedCommitID})
		if !out.GitSync.Passed {
			out.Error = "W3 git-sync 1:1 SHA-1 parity failed: " + out.GitSync.Error
			return out
		}
	} else {
		out.GitSync = GitSyncResult{Error: "missing resolved commit ID for git-sync"}
	}

	out.Passed = out.VFSMounted &&
		out.WorkingCopyType == ExpectedWorkingCopyType &&
		len(out.ConflictedPaths) > 0 &&
		len(out.MarkersVerifiedPaths) > 0 &&
		len(out.UnresolvedPaths) == 0 &&
		out.MarkerLinesLeft == 0 &&
		len(out.SyntaxFailedFiles) == 0 &&
		out.ResolvedCommitID != "" &&
		out.GitSync.Passed
	if !out.Passed && out.Error == "" {
		out.Error = fmt.Sprintf("W3 case %s failed gates (vfs=%v wc=%q conflicts=%d unresolved=%d markers=%d syntax_fail=%d sync=%v)",
			mc.Name, out.VFSMounted, out.WorkingCopyType, len(out.ConflictedPaths),
			len(out.UnresolvedPaths), out.MarkerLinesLeft, len(out.SyntaxFailedFiles), out.GitSync.Passed)
	}
	return out
}

// W3DriverPayload is the structured JSON emitted by w3JJClientDriverPy.
type W3DriverPayload struct {
	ConflictedPaths         []string          `json:"conflicted_paths"`
	MarkersVerifiedPaths    []string          `json:"markers_verified_paths"`
	UnresolvedPaths         []string          `json:"unresolved_paths"`
	MarkerLinesLeft         int               `json:"marker_lines_left"`
	Sessions                int               `json:"sessions"`
	ConversationIDs         []string          `json:"conversation_ids"`
	ObservedModel           string            `json:"observed_model"`
	Turns                   int               `json:"turns"`
	InputTokens             int64             `json:"input_tokens"`
	OutputTokens            int64             `json:"output_tokens"`
	AgentWallMs             float64           `json:"agent_wall_ms"`
	DriverWallMs            float64           `json:"driver_wall_ms"`
	SyntaxChecked           int               `json:"syntax_checked"`
	SyntaxFailedFiles       []string          `json:"syntax_failed_files"`
	SyntaxDiagnostics       map[string]string `json:"syntax_diagnostics"`
	UpstreamVerifiableFiles int               `json:"upstream_verifiable_files"`
	UpstreamExactMatches    int               `json:"upstream_exact_matches"`
	ResolvedCommitID        string            `json:"resolved_commit_id"`
	WorkingCopyType         string            `json:"working_copy_type"`
	VFSMounted              bool              `json:"vfs_mounted"`
	Error                   string            `json:"error,omitempty"`
}

// ParseJetskiSessionTelemetry extracts model, turns, input_tokens, output_tokens, and conversation_ids
// from Marina launcher /spawn JSON response payloads (exported for unit tests).
func ParseJetskiSessionTelemetry(raw []byte) (model string, turns int, inToks, outToks int64, convIDs []string, sessionErrs []string, err error) {
	var resp struct {
		Sessions []map[string]any `json:"sessions"`
	}
	if uErr := json.Unmarshal(raw, &resp); uErr != nil {
		return "", 0, 0, 0, nil, nil, uErr
	}
	for _, s := range resp.Sessions {
		if cid, ok := s["conversation_id"].(string); ok && strings.TrimSpace(cid) != "" {
			convIDs = append(convIDs, strings.TrimSpace(cid))
		}
		objs := []map[string]any{s}
		if m, ok := s["metadata"].(map[string]any); ok {
			objs = append(objs, m)
		}
		if r, ok := s["result"].(map[string]any); ok {
			objs = append(objs, r)
		}
		sm, st, si, so := extractTelemetryFromMaps(objs)
		if sm != "" && model == "" {
			model = sm
		}
		turns += st
		inToks += si
		outToks += so
		state, _ := s["state"].(string)
		errStr, _ := s["error"].(string)
		if errStr != "" || state == "failed" || state == "timeout" {
			name, _ := s["name"].(string)
			sessionErrs = append(sessionErrs, fmt.Sprintf("%s: state=%s %s", name, state, errStr))
		}
	}
	return model, turns, inToks, outToks, convIDs, sessionErrs, nil
}

func extractTelemetryFromMaps(objs []map[string]any) (model string, turns int, inToks, outToks int64) {
	for _, obj := range objs {
		for _, k := range []string{"model", "model_name", "modelName", "agent_model", "agentModel"} {
			if v, ok := obj[k].(string); ok && strings.TrimSpace(v) != "" && model == "" {
				model = strings.TrimSpace(v)
			}
		}
		for _, k := range []string{"turns", "num_turns", "numTurns", "agent_turns", "agentTurns"} {
			if n := asInt64(obj[k]); n > int64(turns) {
				turns = int(n)
			}
		}
		usage := obj
		if u, ok := obj["usage"].(map[string]any); ok {
			usage = u
		}
		for _, k := range []string{"input_tokens", "inputTokens", "prompt_tokens", "promptTokens", "agent_input_tokens"} {
			if n := asInt64(usage[k]); n > inToks {
				inToks = n
			}
		}
		for _, k := range []string{"output_tokens", "outputTokens", "completion_tokens", "completionTokens", "candidates_tokens", "candidatesTokens", "agent_output_tokens"} {
			if n := asInt64(usage[k]); n > outToks {
				outToks = n
			}
		}
	}
	return model, turns, inToks, outToks
}

func asInt64(v any) int64 {
	switch n := v.(type) {
	case float64:
		if n > 0 {
			return int64(n)
		}
	case int64:
		if n > 0 {
			return n
		}
	case int:
		if n > 0 {
			return int64(n)
		}
	}
	return 0
}

func startMarinaLauncherServer(ctx context.Context, scriptPath, workDir string) (string, func(), error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	port := lis.Addr().(*net.TCPAddr).Port
	_ = lis.Close()

	logFile, err := os.Create(filepath.Join(workDir, "marina-launcher.log"))
	if err != nil {
		return "", nil, err
	}
	lCtx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(lCtx, "python3", scriptPath, "--serve", "--host", "127.0.0.1", "--port", fmt.Sprintf("%d", port))
	bindChildToParent(cmd)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		cancel()
		_ = logFile.Close()
		return "", nil, err
	}
	_ = logFile.Close()

	baseURL := fmt.Sprintf("http://127.0.0.1:%d", port)
	stop := func() {
		cancel()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	}

	deadline := time.Now().Add(20 * time.Second)
	client := &http.Client{Timeout: 2 * time.Second}
	for time.Now().Before(deadline) {
		resp, gErr := client.Get(baseURL + "/healthz")
		if gErr == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return baseURL, stop, nil
			}
		}
		select {
		case <-ctx.Done():
			stop()
			return "", nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	stop()
	return "", nil, fmt.Errorf("timed out waiting for Marina launcher at %s/healthz", baseURL)
}

func resolveGitDir(ctx context.Context, gitBin, repoDir string) (string, error) {
	abs, err := filepath.Abs(strings.TrimSpace(repoDir))
	if err != nil {
		return "", err
	}
	cand := abs
	if st, err := os.Stat(filepath.Join(abs, ".git")); err == nil && st.IsDir() {
		cand = filepath.Join(abs, ".git")
	}
	env := sanitizedGitEnv(cand)
	resolved, err := runGitOut(ctx, gitBin, env, "rev-parse", "--absolute-git-dir")
	if err != nil {
		return "", fmt.Errorf("invalid git repo %q: %w", repoDir, err)
	}
	return strings.TrimSpace(resolved), nil
}

func sanitizedGitEnv(gitDir string) []string {
	drop := []string{"GIT_DIR=", "GIT_WORK_TREE=", "GIT_INDEX_FILE=", "GIT_OBJECT_DIRECTORY=", "GIT_ALTERNATE_OBJECT_DIRECTORIES=", "GIT_COMMON_DIR="}
	env := make([]string, 0, len(os.Environ())+1)
	for _, kv := range os.Environ() {
		skip := false
		for _, p := range drop {
			if strings.HasPrefix(kv, p) {
				skip = true
				break
			}
		}
		if !skip {
			env = append(env, kv)
		}
	}
	return append(env, "GIT_DIR="+gitDir)
}

func runGitOut(ctx context.Context, gitBin string, env []string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, gitBin, args...)
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git %s: %v (%s)", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

// ComputeGitBlobSHA1 computes the standard Git SHA-1 blob hash for upstream comparison.
func ComputeGitBlobSHA1(data []byte) string {
	h := sha1.New()
	_, _ = fmt.Fprintf(h, "blob %d\x00", len(data))
	_, _ = h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}

// EnsureW3MergeClosureInJJServer guarantees that every commit in targetCommits (parents and
// merge bases of a W3 merge case) has its verbatim Git tree, blob, symlink, and commit objects
// present in jj-server before `jj new` executes. Trees and blobs already present in
// knownPresentOIDs (seeded from an already-ingested hint commit such as EndRef) are skipped.
func EnsureW3MergeClosureInJJServer(
	ctx context.Context,
	clients *JJServerClients,
	authToken, projectID, repoID, gitBin, repoDir, knownHintCommit string,
	targetCommits []string,
	knownPresentOIDs map[string]bool,
) error {
	if clients == nil || clients.Backend == nil || clients.StoreExt == nil {
		return errors.New("JJServerClients (Backend + StoreExt) required to ensure W3 closure")
	}
	if strings.TrimSpace(gitBin) == "" {
		gitBin = "git"
	}
	if strings.TrimSpace(repoDir) == "" {
		return errors.New("repoDir required to ensure W3 closure")
	}
	if knownPresentOIDs == nil {
		knownPresentOIDs = make(map[string]bool)
	}

	authCtx := withBearerAuth(ctx, authToken)
	if _, err := clients.StoreExt.EnsureRepository(authCtx, &jjserverv1.EnsureRepositoryRequest{
		ProjectId: projectID,
		RepoId:    repoID,
	}); err != nil {
		return fmt.Errorf("EnsureRepository(%s/%s): %w", projectID, repoID, err)
	}

	gitDir, err := resolveGitDir(ctx, gitBin, repoDir)
	if err != nil {
		return err
	}
	baseEnv := sanitizedGitEnv(gitDir)

	// Deduplicate target commits.
	uniqueTargets := make([]string, 0, len(targetCommits))
	seenTarget := make(map[string]bool, len(targetCommits))
	for _, c := range targetCommits {
		c = strings.ToLower(strings.TrimSpace(c))
		if c != "" && !seenTarget[c] {
			seenTarget[c] = true
			uniqueTargets = append(uniqueTargets, c)
		}
	}
	if len(uniqueTargets) == 0 {
		return nil
	}

	checkTreePresent := func(treeHex string) (bool, error) {
		if knownPresentOIDs[treeHex] {
			return true, nil
		}
		raw, dErr := hex.DecodeString(treeHex)
		if dErr != nil {
			return false, fmt.Errorf("invalid tree hex %q: %w", treeHex, dErr)
		}
		_, rErr := clients.Backend.ReadTree(authCtx, &backendpb.ReadTreeRequest{
			RepoId: repoID,
			TreeId: raw,
		})
		if rErr == nil {
			return true, nil
		}
		if status.Code(rErr) == codes.NotFound {
			return false, nil
		}
		return false, fmt.Errorf("ReadTree(%s): %w", shortHex(treeHex), rErr)
	}

	// Probe root trees of targets + hint commit to skip full closures already present in PG17.
	var (
		presentCommitForSeed string
		missingTreeTargets   []string
		targetRootTrees      = make(map[string]string, len(uniqueTargets))
	)
	for _, cid := range uniqueTargets {
		rootHex, rErr := runGitOut(ctx, gitBin, baseEnv, "rev-parse", "--verify", cid+"^{tree}")
		if rErr != nil {
			return fmt.Errorf("resolving tree for %s: %w", shortHex(cid), rErr)
		}
		rootHex = strings.ToLower(strings.TrimSpace(rootHex))
		targetRootTrees[cid] = rootHex
		present, pErr := checkTreePresent(rootHex)
		if pErr != nil {
			return pErr
		}
		if present {
			if presentCommitForSeed == "" {
				presentCommitForSeed = cid
			}
		} else {
			missingTreeTargets = append(missingTreeTargets, cid)
		}
	}

	// Seed knownPresentOIDs from an already-ingested commit (e.g. p1 or EndRef) to avoid
	// re-uploading ~90% of unchanged Linux blobs and subtrees.
	if len(missingTreeTargets) > 0 && len(knownPresentOIDs) == 0 {
		if presentCommitForSeed == "" && strings.TrimSpace(knownHintCommit) != "" {
			hint := strings.ToLower(strings.TrimSpace(knownHintCommit))
			if hintTree, hErr := runGitOut(ctx, gitBin, baseEnv, "rev-parse", "--verify", hint+"^{tree}"); hErr == nil {
				hintTree = strings.ToLower(strings.TrimSpace(hintTree))
				if ok, _ := checkTreePresent(hintTree); ok {
					presentCommitForSeed = hint
					knownPresentOIDs[hintTree] = true
				}
			}
		}
		if presentCommitForSeed != "" {
			if rootHex, ok := targetRootTrees[presentCommitForSeed]; ok {
				knownPresentOIDs[rootHex] = true
			}
			if err := populateKnownTreeOIDs(ctx, gitBin, baseEnv, presentCommitForSeed, knownPresentOIDs); err != nil {
				return fmt.Errorf("indexing present commit %s: %w", shortHex(presentCommitForSeed), err)
			}
		}
	}

	type treeItem struct {
		oid   string
		depth int
	}
	blobSet := make(map[string]bool)
	symlinkSet := make(map[string]bool)
	treeDepth := make(map[string]int)

	for _, cid := range missingTreeTargets {
		rootHex := targetRootTrees[cid]
		if !knownPresentOIDs[rootHex] {
			if d, ok := treeDepth[rootHex]; !ok || 0 > d {
				treeDepth[rootHex] = 0
			}
		}
		if err := collectMissingTreeEntries(ctx, gitBin, baseEnv, cid, knownPresentOIDs, blobSet, symlinkSet, treeDepth); err != nil {
			return fmt.Errorf("listing tree closure for %s: %w", shortHex(cid), err)
		}
	}

	// Also check if any target commit object itself is missing from jj-server.
	var missingCommits []string
	for _, cid := range uniqueTargets {
		raw, dErr := hex.DecodeString(cid)
		if dErr != nil {
			return fmt.Errorf("invalid commit hex %q: %w", cid, dErr)
		}
		_, rErr := clients.Backend.ReadCommit(authCtx, &backendpb.ReadCommitRequest{
			RepoId:   repoID,
			CommitId: raw,
		})
		if rErr == nil {
			continue
		}
		if status.Code(rErr) == codes.NotFound {
			missingCommits = append(missingCommits, cid)
			continue
		}
		return fmt.Errorf("ReadCommit(%s): %w", shortHex(cid), rErr)
	}

	if len(blobSet) == 0 && len(symlinkSet) == 0 && len(treeDepth) == 0 && len(missingCommits) == 0 {
		return nil
	}

	catProc, err := startGitCatFileBatch(ctx, gitBin, baseEnv)
	if err != nil {
		return err
	}
	defer catProc.Close()

	flushBatch := func(items []*jjserverv1.BatchWriteItem, oids []string) error {
		if len(items) == 0 {
			return nil
		}
		if _, bErr := clients.StoreExt.BatchWrite(authCtx, &jjserverv1.BatchWriteRequest{
			ProjectId: projectID,
			RepoId:    repoID,
			Items:     items,
		}); bErr != nil {
			return bErr
		}
		for _, oid := range oids {
			knownPresentOIDs[oid] = true
		}
		return nil
	}

	// Phase 1: Upload missing file blobs (chunked if > 4 MiB, batched otherwise).
	blobOIDs := make([]string, 0, len(blobSet))
	for oid := range blobSet {
		blobOIDs = append(blobOIDs, oid)
	}
	slices.Sort(blobOIDs)
	var (
		batch      []*jjserverv1.BatchWriteItem
		batchOIDs  []string
		batchBytes int
	)
	for _, oid := range blobOIDs {
		objType, raw, rErr := catProc.ReadObject(oid)
		if rErr != nil {
			return fmt.Errorf("cat-file blob %s: %w", shortHex(oid), rErr)
		}
		if objType != "blob" {
			return fmt.Errorf("expected blob for %s, got %q", shortHex(oid), objType)
		}
		oidBytes, _ := hex.DecodeString(oid)
		if len(raw) > w3ChunkedUploadThreshold {
			if err := uploadChunkedBlobToJJServer(authCtx, clients.StoreExt, projectID, repoID, oidBytes, raw); err != nil {
				return fmt.Errorf("chunked upload blob %s (%d bytes): %w", shortHex(oid), len(raw), err)
			}
			knownPresentOIDs[oid] = true
			continue
		}
		if len(batch) >= 128 || (len(batch) > 0 && batchBytes+len(raw) > 8<<20) {
			if err := flushBatch(batch, batchOIDs); err != nil {
				return fmt.Errorf("BatchWrite blobs: %w", err)
			}
			batch = batch[:0]
			batchOIDs = batchOIDs[:0]
			batchBytes = 0
		}
		batch = append(batch, &jjserverv1.BatchWriteItem{
			Item: &jjserverv1.BatchWriteItem_File{
				File: &jjserverv1.BatchWriteFileItem{
					Content:    &jjserverv1.BatchWriteFileItem_RawContent{RawContent: raw},
					ExpectedId: oidBytes,
				},
			},
		})
		batchOIDs = append(batchOIDs, oid)
		batchBytes += len(raw)
	}
	if err := flushBatch(batch, batchOIDs); err != nil {
		return fmt.Errorf("BatchWrite blobs (final): %w", err)
	}
	batch = batch[:0]
	batchOIDs = batchOIDs[:0]
	batchBytes = 0

	// Phase 2: Upload missing symlinks.
	symOIDs := make([]string, 0, len(symlinkSet))
	for oid := range symlinkSet {
		symOIDs = append(symOIDs, oid)
	}
	slices.Sort(symOIDs)
	for _, oid := range symOIDs {
		_, raw, rErr := catProc.ReadObject(oid)
		if rErr != nil {
			return fmt.Errorf("cat-file symlink %s: %w", shortHex(oid), rErr)
		}
		oidBytes, _ := hex.DecodeString(oid)
		if len(batch) >= 128 {
			if err := flushBatch(batch, batchOIDs); err != nil {
				return fmt.Errorf("BatchWrite symlinks: %w", err)
			}
			batch = batch[:0]
			batchOIDs = batchOIDs[:0]
		}
		batch = append(batch, &jjserverv1.BatchWriteItem{
			Item: &jjserverv1.BatchWriteItem_Symlink{
				Symlink: &jjserverv1.BatchWriteSymlinkItem{
					Target:     string(raw),
					ExpectedId: oidBytes,
				},
			},
		})
		batchOIDs = append(batchOIDs, oid)
	}
	if err := flushBatch(batch, batchOIDs); err != nil {
		return fmt.Errorf("BatchWrite symlinks (final): %w", err)
	}
	batch = batch[:0]
	batchOIDs = batchOIDs[:0]
	batchBytes = 0

	// Phase 3: Upload missing trees bottom-up (deepest paths first, root trees last).
	trees := make([]treeItem, 0, len(treeDepth))
	for oid, d := range treeDepth {
		trees = append(trees, treeItem{oid: oid, depth: d})
	}
	slices.SortFunc(trees, func(a, b treeItem) int {
		if a.depth != b.depth {
			return b.depth - a.depth
		}
		return strings.Compare(a.oid, b.oid)
	})
	for _, ti := range trees {
		objType, raw, rErr := catProc.ReadObject(ti.oid)
		if rErr != nil {
			return fmt.Errorf("cat-file tree %s: %w", shortHex(ti.oid), rErr)
		}
		if objType != "tree" {
			return fmt.Errorf("expected tree for %s, got %q", shortHex(ti.oid), objType)
		}
		oidBytes, _ := hex.DecodeString(ti.oid)
		if len(batch) >= 32 || (len(batch) > 0 && batchBytes+len(raw) > 4<<20) {
			if err := flushBatch(batch, batchOIDs); err != nil {
				return fmt.Errorf("BatchWrite trees: %w", err)
			}
			batch = batch[:0]
			batchOIDs = batchOIDs[:0]
			batchBytes = 0
		}
		batch = append(batch, &jjserverv1.BatchWriteItem{
			Item: &jjserverv1.BatchWriteItem_Tree{
				Tree: &jjserverv1.BatchWriteTreeItem{
					RawGitTree: raw,
					ExpectedId: oidBytes,
				},
			},
		})
		batchOIDs = append(batchOIDs, ti.oid)
		batchBytes += len(raw)
	}
	if err := flushBatch(batch, batchOIDs); err != nil {
		return fmt.Errorf("BatchWrite trees (final): %w", err)
	}
	batch = batch[:0]
	batchOIDs = batchOIDs[:0]

	// Phase 4: Upload any missing target commits verbatim.
	for _, cid := range missingCommits {
		objType, raw, rErr := catProc.ReadObject(cid)
		if rErr != nil {
			return fmt.Errorf("cat-file commit %s: %w", shortHex(cid), rErr)
		}
		if objType != "commit" {
			return fmt.Errorf("expected commit for %s, got %q", shortHex(cid), objType)
		}
		oidBytes, _ := hex.DecodeString(cid)
		batch = append(batch, &jjserverv1.BatchWriteItem{
			Item: &jjserverv1.BatchWriteItem_Commit{
				Commit: &jjserverv1.BatchWriteCommitItem{
					RawGitCommit: raw,
					ExpectedId:   oidBytes,
				},
			},
		})
	}
	if err := flushBatch(batch, nil); err != nil {
		return fmt.Errorf("BatchWrite commits: %w", err)
	}
	return nil
}

func populateKnownTreeOIDs(ctx context.Context, gitBin string, env []string, commitOID string, known map[string]bool) error {
	out, err := runGitOut(ctx, gitBin, env, "ls-tree", "-r", "-t", "-z", commitOID)
	if err != nil {
		return err
	}
	for _, rec := range strings.Split(out, "\x00") {
		if rec == "" {
			continue
		}
		header, _, ok := strings.Cut(rec, "\t")
		if !ok {
			continue
		}
		fields := strings.Fields(header)
		if len(fields) == 3 {
			known[strings.ToLower(fields[2])] = true
		}
	}
	return nil
}

func collectMissingTreeEntries(
	ctx context.Context,
	gitBin string,
	env []string,
	commitOID string,
	known, blobs, symlinks map[string]bool,
	treeDepth map[string]int,
) error {
	out, err := runGitOut(ctx, gitBin, env, "ls-tree", "-r", "-t", "-z", commitOID)
	if err != nil {
		return err
	}
	for _, rec := range strings.Split(out, "\x00") {
		if rec == "" {
			continue
		}
		header, relPath, ok := strings.Cut(rec, "\t")
		if !ok {
			continue
		}
		fields := strings.Fields(header)
		if len(fields) != 3 {
			continue
		}
		mode, objType, oid := fields[0], fields[1], strings.ToLower(fields[2])
		if known[oid] || mode == "160000" {
			continue
		}
		switch objType {
		case "tree":
			depth := strings.Count(relPath, "/") + 1
			if prev, exists := treeDepth[oid]; !exists || depth > prev {
				treeDepth[oid] = depth
			}
		case "blob":
			if mode == "120000" {
				symlinks[oid] = true
			} else {
				blobs[oid] = true
			}
		}
	}
	return nil
}

func uploadChunkedBlobToJJServer(ctx context.Context, storeExt jjserverv1.StoreExtClient, projectID, repoID string, oidBytes, raw []byte) error {
	initResp, err := storeExt.InitiateChunkedFileWrite(ctx, &jjserverv1.InitiateChunkedFileWriteRequest{
		ProjectId: projectID,
		RepoId:    repoID,
	})
	if err != nil {
		return err
	}
	key := initResp.GetUploadKey()
	chunkSize := int(initResp.GetMaxChunkBytes())
	if chunkSize <= 0 || chunkSize > w3UploadChunkBytes {
		chunkSize = w3UploadChunkBytes
	}
	for off := 0; off < len(raw); off += chunkSize {
		end := min(off+chunkSize, len(raw))
		if _, err := storeExt.WriteFileChunk(ctx, &jjserverv1.WriteFileChunkRequest{
			ProjectId: projectID,
			RepoId:    repoID,
			UploadKey: key,
			Offset:    uint64(off),
			Content:   raw[off:end],
		}); err != nil {
			_, _ = storeExt.AbortChunkedFileWrite(ctx, &jjserverv1.AbortChunkedFileWriteRequest{
				ProjectId: projectID,
				RepoId:    repoID,
				UploadKey: key,
			})
			return err
		}
	}
	_, err = storeExt.FinalizeChunkedFileWrite(ctx, &jjserverv1.FinalizeChunkedFileWriteRequest{
		ProjectId:      projectID,
		RepoId:         repoID,
		UploadKey:      key,
		ExpectedFileId: oidBytes,
	})
	return err
}

type gitCatFileBatch struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader
}

func startGitCatFileBatch(ctx context.Context, gitBin string, env []string) (*gitCatFileBatch, error) {
	cmd := exec.CommandContext(ctx, gitBin, "cat-file", "--batch")
	cmd.Env = env
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		return nil, err
	}
	return &gitCatFileBatch{
		cmd:    cmd,
		stdin:  stdin,
		stdout: bufio.NewReaderSize(stdoutPipe, 1<<20),
	}, nil
}

func (g *gitCatFileBatch) ReadObject(oid string) (string, []byte, error) {
	if _, err := io.WriteString(g.stdin, oid+"\n"); err != nil {
		return "", nil, err
	}
	headerLine, err := g.stdout.ReadString('\n')
	if err != nil {
		return "", nil, err
	}
	fields := strings.Fields(strings.TrimSpace(headerLine))
	if len(fields) < 2 {
		return "", nil, fmt.Errorf("malformed cat-file header %q", headerLine)
	}
	if fields[1] == "missing" || len(fields) < 3 {
		return "", nil, fmt.Errorf("git object %s missing", oid)
	}
	sz, err := strconv.Atoi(fields[2])
	if err != nil || sz < 0 {
		return "", nil, fmt.Errorf("invalid cat-file size %q", fields[2])
	}
	buf := make([]byte, sz)
	if _, err := io.ReadFull(g.stdout, buf); err != nil {
		return "", nil, err
	}
	if _, err := g.stdout.ReadByte(); err != nil {
		return "", nil, err
	}
	return fields[1], buf, nil
}

func (g *gitCatFileBatch) Close() {
	if g == nil {
		return
	}
	_ = g.stdin.Close()
	_ = g.cmd.Wait()
}

// w3JJClientDriverPy runs INSIDE `jj-vfs run --jj-client` on the Marina capsule:
// initializes `jj` (`jjserver-vfs`), runs `jj new <p1> <p2> ...`, verifies conflict markers,
// dispatches parallel Marina Jetski sessions via launcher.py (strictly non-Pro), verifies syntax/compile
// + upstream comparison, commits via `jj`, and prints delimited JSON.
const w3JJClientDriverPy = `#!/usr/bin/env python3
import hashlib
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import time
import urllib.request

SPEC = json.loads(pathlib.Path(os.environ["W3_SPEC_FILE"]).read_text(encoding="utf-8"))
WS = pathlib.Path(os.environ["W3_MOUNT_DIR"])
STATE = pathlib.Path(os.environ["W3_STATE_DIR"])
READY = pathlib.Path(os.environ["W3_READY_FILE"])
SOCK = os.environ["JJ_SERVER_VFS_SOCKET"]
JJ_BIN = SPEC.get("jj_bin") or "jj"

HEX_RE = re.compile(r"\b([0-9a-f]{40}|[0-9a-f]{64})\b")
MARKER_BEGIN_RE = re.compile(r"^<{7,} [Cc]onflict \d+ of \d+", re.M)
MARKER_END_RE = re.compile(r"^>{7,} [Cc]onflict \d+ of \d+ ends", re.M)
STATUS_HEADER = "There are unresolved conflicts at these paths:"
CONFLICT_DESC_RE = re.compile(r"\s+\d+-sided conflict.*$")

def emit(doc, rc):
    print("===BENCH_JSON_BEGIN===")
    print(json.dumps(doc))
    print("===BENCH_JSON_END===")
    sys.exit(rc)

def is_pro(m):
    s = (m or "").strip().lower()
    return s == "pro" or "-pro" in s or "pro-" in s or "_pro" in s or "pro_" in s

def git_blob_sha1(data):
    return hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()

def parse_conflicts(status_text):
    paths, in_block = [], False
    for line in status_text.splitlines():
        stripped = line.strip()
        if not in_block:
            if STATUS_HEADER in stripped:
                in_block = True
            continue
        if not stripped or stripped.startswith(("Hint:", "Warning:", "Working copy", "Parent commit")):
            break
        # jj 0.43.0 pads paths to max(len(path))+1, so the longest path has a
        # single space before "<N>-sided conflict ...".
        p = CONFLICT_DESC_RE.sub("", stripped)
        p = p.split("    ")[0].strip()
        if p and p not in paths:
            paths.append(p)
    return paths

def count_markers(text):
    return len(MARKER_BEGIN_RE.findall(text)) + len(MARKER_END_RE.findall(text))

def safe_int(v):
    if isinstance(v, bool) or v is None:
        return 0
    try:
        n = int(v)
        return n if n > 0 else 0
    except (TypeError, ValueError):
        return 0

def extract_tel(objs):
    info = {"model": "", "turns": 0, "input_tokens": 0, "output_tokens": 0}
    for obj in objs:
        if not isinstance(obj, dict):
            continue
        for k in ("model", "model_name", "modelName", "agent_model"):
            v = obj.get(k)
            if isinstance(v, str) and v.strip() and not info["model"]:
                info["model"] = v.strip()
        for k in ("turns", "num_turns", "numTurns", "agent_turns"):
            info["turns"] = max(info["turns"], safe_int(obj.get(k)))
        usage = obj.get("usage") if isinstance(obj.get("usage"), dict) else obj
        for k in ("input_tokens", "inputTokens", "prompt_tokens", "promptTokens"):
            info["input_tokens"] = max(info["input_tokens"], safe_int(usage.get(k)))
        for k in ("output_tokens", "outputTokens", "completion_tokens", "completionTokens", "candidates_tokens"):
            info["output_tokens"] = max(info["output_tokens"], safe_int(usage.get(k)))
    return info

t_driver = time.monotonic()
model = SPEC["model"]
if is_pro(model):
    emit({"error": f"disallowed *-pro* model {model!r}", "vfs_mounted": False}, 1)

vfs_mounted = READY.is_file() and os.path.ismount(str(WS))
if not vfs_mounted:
    emit({"error": "jj-vfs not mounted", "vfs_mounted": False}, 1)

parents = SPEC["parents"]
init_cmd = [
    JJ_BIN, "server", "init",
    "--server", os.environ["JJ_SERVER_URL"],
    "--project", os.environ["JJ_SERVER_PROJECT"],
    "--repo", os.environ["JJ_SERVER_REPO"],
    "--base", os.environ["JJ_SERVER_BASE"],
    "--vfs-socket", SOCK,
]
for extra_parent in parents[1:]:
    init_cmd.extend(["--extra-head", extra_parent])
init_cmd.append(str(WS))
init_proc = subprocess.run(init_cmd, capture_output=True, text=True, check=False)
if init_proc.returncode != 0:
    emit({"vfs_mounted": True, "error": f"jj server init failed: {(init_proc.stderr or init_proc.stdout)[-400:]}"}, 1)

wc_type = (WS / ".jj" / "working_copy" / "type").read_text(encoding="utf-8").strip()
if wc_type != "jjserver-vfs":
    emit({"vfs_mounted": True, "working_copy_type": wc_type, "error": f"expected jjserver-vfs, got {wc_type!r}"}, 1)

# Execute jj multi-parent merge: jj new <p1> <p2> ...
mp = subprocess.run([JJ_BIN, "new", *parents, "-m", f"w3 marina jetski merge: {SPEC['subject'][:120]}"],
                    cwd=str(WS), capture_output=True, text=True, check=False)
if mp.returncode != 0:
    emit({"vfs_mounted": True, "working_copy_type": wc_type,
          "error": f"jj new failed: {(mp.stderr or mp.stdout)[-400:]}"}, 1)

# Fail-fast guard 1: assert jj resolved a real non-root merge base matching Git
# (prevents silent fallback to empty root 0000... and hundreds of bogus add/add conflicts!).
expected_mbs = set(SPEC.get("merge_bases") or [])
observed_mbs = set()
for other_parent in parents[1:]:
    mb_proc = subprocess.run(
        [JJ_BIN, "log", "-r", f"heads(::{parents[0]} & ::{other_parent})", "--no-graph", "-T", r'commit_id ++ "\n"'],
        cwd=str(WS), capture_output=True, text=True, check=False,
    )
    if mb_proc.returncode != 0:
        emit({"vfs_mounted": True, "working_copy_type": wc_type,
              "error": f"merge-base revset check failed: {(mb_proc.stderr or mb_proc.stdout)[-300:]}"}, 1)
    found_mbs = []
    for ln in mb_proc.stdout.splitlines():
        m = HEX_RE.search(ln)
        if m:
            found_mbs.append(m.group(1))
    if not found_mbs or any(set(cid) == {"0"} for cid in found_mbs):
        emit({
            "vfs_mounted": True,
            "working_copy_type": wc_type,
            "error": f"root-base fallback detected: heads(::{parents[0]} & ::{other_parent})={found_mbs!r} (expected {sorted(expected_mbs)})",
        }, 1)
    observed_mbs.update(found_mbs)
if expected_mbs and not observed_mbs.issubset(expected_mbs):
    emit({
        "vfs_mounted": True,
        "working_copy_type": wc_type,
        "error": f"merge-base mismatch: jj observed {sorted(observed_mbs)} vs expected {sorted(expected_mbs)}",
    }, 1)

st = subprocess.run([JJ_BIN, "status"], cwd=str(WS), capture_output=True, text=True, check=False)
if st.returncode != 0:
    emit({"vfs_mounted": True, "working_copy_type": wc_type, "error": f"jj status failed: {st.stderr[-300:]}"}, 1)

conflicts = parse_conflicts(st.stdout + "\n" + st.stderr)
if not conflicts:
    emit({"vfs_mounted": True, "working_copy_type": wc_type, "error": "no conflicts materialized by jj new"}, 1)

# Fail-fast guard 2: refuse to spawn Jetski sessions if materialized conflict count explodes
# far beyond expected_paths.
expected_paths = SPEC.get("expected_paths") or []
if expected_paths:
    max_allowed = min(64, max(len(expected_paths) * 3, len(expected_paths) + 8))
    if len(conflicts) > max_allowed:
        emit({
            "vfs_mounted": True,
            "working_copy_type": wc_type,
            "conflicted_paths": conflicts[:50],
            "error": f"conflict explosion guard: jj materialized {len(conflicts)} conflicts vs {len(expected_paths)} expected (max_allowed={max_allowed}, merge_bases={sorted(observed_mbs)})",
        }, 1)

markers_verified = []
for rel in conflicts:
    p = WS / rel
    if p.is_file():
        txt = p.read_text(encoding="utf-8", errors="replace")
        if MARKER_BEGIN_RE.search(txt) and MARKER_END_RE.search(txt):
            markers_verified.append(rel)

workspace_mode = SPEC.get("workspace_mode", "exchange")
agent_dir = WS
copied = None
if workspace_mode == "exchange":
    agent_dir = STATE / "exchange"
    if agent_dir.exists():
        shutil.rmtree(agent_dir)
    agent_dir.mkdir(parents=True)
    copied = {}
    for rel in conflicts:
        src = WS / rel
        if src.is_file() and not src.is_symlink():
            dst = agent_dir / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src, dst)
            copied[rel] = bool(os.stat(src).st_mode & 0o111)

result_dir = STATE / "results"
result_dir.mkdir(parents=True, exist_ok=True)
per_sess = max(1, int(SPEC.get("files_per_session", 4)))
parallel = max(1, int(SPEC.get("session_parallelism", 4)))
timeout_sec = float(SPEC.get("agent_timeout_sec", 1800))

tasks = []
for k in range(0, len(conflicts), per_sess):
    chunk = conflicts[k:k + per_sess]
    name = f"{SPEC['name']}-s{k // per_sess}"
    rfile = str(result_dir / f"{name}.json")
    prompt = (
        f"Resolve real Linux kernel Jujutsu (jj) merge conflicts in directory {agent_dir}.\n"
        f"Merge subject: {SPEC['subject']}\n"
        "Files to resolve:\n" + "\n".join(f"- {p}" for p in chunk) + "\n\n"
        "Rules:\n"
        "1. Preserve the intended changes from every side and remove all conflict marker lines (<<<<<<<, %%%%%%%, +++++++, >>>>>>>).\n"
        "2. Edit only the listed files in place. Do not run jj or git. Do not use network or external clones.\n"
        f"3. Write JSON to {rfile} with keys resolved_files and notes, then stop.\n"
    )
    tasks.append({"name": name, "title": f"W3 resolve {name}", "model": model, "result_file": rfile, "prompt": prompt})

t_agent = time.monotonic()
conv_ids = []
observed_model = ""
total_turns = 0
total_in = 0
total_out = 0
agent_errs = []

url = SPEC["launcher_url"].rstrip("/") + "/spawn?wait=true&archive=true"
for b in range(0, len(tasks), parallel):
    body = json.dumps({
        "tasks": tasks[b:b + parallel],
        "wait": True,
        "archive": True,
        "poll_interval_sec": 3.0,
        "timeout_sec": timeout_sec,
    }).encode("utf-8")
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec + 180) as resp:
            sessions = json.loads(resp.read().decode("utf-8")).get("sessions", [])
        for s in sessions:
            if not isinstance(s, dict):
                continue
            if s.get("conversation_id"):
                conv_ids.append(s["conversation_id"])
            objs = [s]
            if isinstance(s.get("metadata"), dict):
                objs.append(s["metadata"])
            if isinstance(s.get("result"), dict):
                objs.append(s["result"])
            tel = extract_tel(objs)
            if tel["model"] and not observed_model:
                observed_model = tel["model"]
            total_turns += tel["turns"]
            total_in += tel["input_tokens"]
            total_out += tel["output_tokens"]
            if s.get("error") or s.get("state") in ("failed", "timeout"):
                agent_errs.append(f"{s.get('name')}: state={s.get('state')} {s.get('error', '')}"[:300])
    except Exception as exc:
        agent_errs.append(f"launcher batch {b // parallel}: {exc!r}"[:300])

agent_wall_ms = round((time.monotonic() - t_agent) * 1000.0, 2)

# Copy resolved files back from exchange directory with strict path containment.
if copied is not None:
    root_real = os.path.realpath(agent_dir)
    for rel, was_exec in copied.items():
        ex_path = agent_dir / rel
        if not os.path.lexists(ex_path):
            if (WS / rel).exists():
                (WS / rel).unlink()
            continue
        if ex_path.is_symlink():
            agent_errs.append(f"rejected symlink in exchange: {rel}")
            continue
        real_p = os.path.realpath(ex_path)
        if not (real_p == root_real or real_p.startswith(root_real + os.sep)):
            agent_errs.append(f"rejected path traversal in exchange: {rel}")
            continue
        shutil.copyfile(ex_path, WS / rel)
        os.chmod(WS / rel, 0o755 if was_exec else 0o644)

st_after = subprocess.run([JJ_BIN, "status"], cwd=str(WS), capture_output=True, text=True, check=False)
unresolved = parse_conflicts(st_after.stdout + "\n" + st_after.stderr) if st_after.returncode == 0 else ["<status-failed>"]
marker_left = sum(count_markers((WS / r).read_text(encoding="utf-8", errors="replace")) for r in conflicts if (WS / r).is_file())

# Syntax / compile verification (clang -fsyntax-only for C/H when available, structural otherwise).
verify_mode = SPEC.get("syntax_verify_mode", "clang")
syn_checked = 0
syn_failed = []
syn_diag = {}
clang_bin = shutil.which("clang") if verify_mode == "clang" else None
for rel in conflicts:
    p = WS / rel
    if not p.is_file():
        continue
    if clang_bin and rel.endswith((".c", ".h")):
        syn_checked += 1
        cp = subprocess.run(
            [clang_bin, "-fsyntax-only", "-D__KERNEL__", "-Iinclude", "-Iinclude/uapi", "-Iarch/x86/include", "-Iarch/x86/include/uapi", str(p)],
            cwd=str(WS), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace", check=False,
        )
        if cp.returncode != 0:
            out_txt = (cp.stdout or "").strip()
            if "fatal error: 'generated/" in out_txt:
                # Bare kernel tree lacks kbuild generated headers; record diagnostic and fall back to structural marker check.
                syn_diag[rel] = "clang missing generated kbuild headers (structural marker check applied): " + out_txt[:1024]
                left = count_markers(p.read_text(encoding="utf-8", errors="replace"))
                if left > 0:
                    syn_failed.append(rel)
                    syn_diag[rel] = f"leftover conflict marker lines: {left}"
            else:
                syn_failed.append(rel)
                syn_diag[rel] = out_txt[:2048]
    else:
        syn_checked += 1
        left = count_markers(p.read_text(encoding="utf-8", errors="replace"))
        if left > 0:
            syn_failed.append(rel)
            syn_diag[rel] = f"leftover conflict marker lines: {left}"

# Upstream Linux merge commit comparison.
upstream_blobs = SPEC.get("upstream_blobs") or {}
up_verifiable = 0
up_exact = 0
for rel, want_blob in upstream_blobs.items():
    p = WS / rel
    if p.is_file():
        up_verifiable += 1
        if git_blob_sha1(p.read_bytes()) == want_blob:
            up_exact += 1

resolved_cid = ""
commit_err = ""
if not agent_errs and not unresolved and marker_left == 0:
    cp = subprocess.run([JJ_BIN, "commit", "-m", f"w3 resolved {SPEC['name']}"],
                        cwd=str(WS), capture_output=True, text=True, check=False)
    if cp.returncode != 0:
        commit_err = f"jj commit failed: {(cp.stderr or cp.stdout)[-300:]}"
    else:
        lp = subprocess.run([JJ_BIN, "log", "-r", "@-", "--no-graph", "-T", "commit_id"],
                            cwd=str(WS), capture_output=True, text=True, check=False)
        m = HEX_RE.search(lp.stdout)
        if m:
            resolved_cid = m.group(1)
        else:
            commit_err = "could not parse commit_id from jj log @-"

driver_wall_ms = round((time.monotonic() - t_driver) * 1000.0, 2)
err_msg = "; ".join(agent_errs) if agent_errs else commit_err
ok = (err_msg == "" and not unresolved and marker_left == 0 and not syn_failed and resolved_cid != "" and not is_pro(observed_model))

emit({
    "conflicted_paths": conflicts,
    "markers_verified_paths": markers_verified,
    "unresolved_paths": unresolved,
    "marker_lines_left": marker_left,
    "sessions": len(tasks),
    "conversation_ids": conv_ids,
    "observed_model": observed_model,
    "turns": total_turns,
    "input_tokens": total_in,
    "output_tokens": total_out,
    "agent_wall_ms": agent_wall_ms,
    "driver_wall_ms": driver_wall_ms,
    "syntax_checked": syn_checked,
    "syntax_failed_files": syn_failed,
    "syntax_diagnostics": syn_diag,
    "upstream_verifiable_files": up_verifiable,
    "upstream_exact_matches": up_exact,
    "resolved_commit_id": resolved_cid,
    "working_copy_type": wc_type,
    "vfs_mounted": True,
    "error": err_msg,
}, 0 if ok else 1)
`
