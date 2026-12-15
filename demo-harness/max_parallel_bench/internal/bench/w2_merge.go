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
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

// W2Config configures the complicated 16-way and 32-way multi-way octopus merge workload.
type W2Config struct {
	Track           string
	RunID           string
	ProjectID       string
	BaseCommitID    string
	SystemNamespace string
	AgentNamespace  string
	BuildNamespace  string
	JJServerURL     string
	AgentImage      string
	Arities         []int // default [16, 32]
	WorkerTimeout   time.Duration

	GitRepo string
	GitSync *GitSyncClient

	K8s       *K8sClient
	Driver    WorkerDriver
	JJClients *JJServerClients
	AuthToken string
}

// RunW2MultiWayMerge runs the 16-way and 32-way octopus merge workload using real jj + jj-vfs.
func RunW2MultiWayMerge(ctx context.Context, cfg W2Config) (*W2Result, RuntimeVerify) {
	if len(cfg.Arities) == 0 {
		cfg.Arities = []int{16, 32}
	}
	if cfg.WorkerTimeout <= 0 {
		cfg.WorkerTimeout = 10 * time.Minute
	}
	if cfg.BaseCommitID == "" {
		cfg.BaseCommitID = DefaultLinuxEndRef
	}
	if cfg.GitRepo == "" {
		cfg.GitRepo = "torvalds-linux"
	}

	verify := RuntimeVerify{
		ClientMode:                "jj",
		ClientBin:                 "/usr/local/bin/jj-client",
		ZeroKubectlAteInSubstrate: cfg.Track == TrackSubstrate && cfg.Driver != nil && cfg.Driver.ControlPlaneClient() == ControlPlaneDirectGRPC,
	}
	res := &W2Result{Track: cfg.Track}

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
	if cfg.Driver == nil {
		res.Error = "WorkerDriver is required"
		return res, verify
	}
	if cfg.JJClients == nil || cfg.JJClients.Backend == nil || cfg.JJClients.OpStore == nil || cfg.JJClients.StoreExt == nil {
		res.Error = "JJServerClients is required to verify merge parent OIDs and ReconcileOpHeads"
		return res, verify
	}
	if cfg.GitSync == nil {
		res.Error = "GitSyncClient is required for async 1:1 SHA-1 git-server verification"
		return res, verify
	}

	allPassed := true
	allEntrypoint := true
	allVFS := true
	allWC := true

	for _, arity := range cfg.Arities {
		if arity < 6 {
			c := W2MergeCaseResult{
				Arity: arity,
				Error: fmt.Sprintf("W2 arity must be >= 6 to cover overlap+rename+delete+clean edits, got %d", arity),
			}
			res.Cases = append(res.Cases, c)
			allPassed = false
			continue
		}
		c := runW2Arity(ctx, cfg, arity)
		res.Cases = append(res.Cases, c)
		if !c.Passed {
			allPassed = false
		}
		if !c.EntrypointVerified {
			allEntrypoint = false
		}
		if !c.VFSMounted {
			allVFS = false
		}
		if c.WorkingCopyType != ExpectedWorkingCopyType {
			allWC = false
		}
	}

	verify.EntrypointVerified = len(res.Cases) > 0 && allEntrypoint
	verify.VFSMounted = len(res.Cases) > 0 && allVFS
	if len(res.Cases) > 0 && allWC {
		verify.WorkingCopyType = ExpectedWorkingCopyType
	}
	res.Passed = len(res.Cases) > 0 && allPassed
	if !res.Passed && res.Error == "" {
		for _, c := range res.Cases {
			if c.Error != "" {
				res.Error = fmt.Sprintf("arity %d: %s", c.Arity, c.Error)
				break
			}
		}
	}
	return res, verify
}

func runW2Arity(ctx context.Context, cfg W2Config, arity int) W2MergeCaseResult {
	// Use per-worker repo IDs ending with worker/actor name to satisfy jj-server's
	// CallerIdentity::Actor ACL (`repo_id.ends_with(actor_name)`) symmetrically on both tracks.
	// Project-scoped cc_objects allow coordRepoID to index all N branch commits via --extra-head.
	coordName := fmt.Sprintf("w2-%s-a%d-coord-%s", sanitizeK8sName(cfg.Track, 3), arity, sanitizeK8sName(cfg.RunID, 10))
	if len(coordName) > 63 {
		coordName = sanitizeK8sName(coordName, 63)
	}
	coordRepoID := coordName
	out := W2MergeCaseResult{
		Arity:                 arity,
		ProjectID:             cfg.ProjectID,
		RepoID:                coordRepoID,
		BaseCommitID:          cfg.BaseCommitID,
		BranchWorkersLaunched: arity,
		ExpectedConflicts:     slices.Clone(W2ExpectedConflictPaths),
	}

	// Ensure coordinator repo exists before Phase 2.
	if cfg.JJClients != nil && cfg.JJClients.StoreExt != nil {
		if _, err := cfg.JJClients.StoreExt.EnsureRepository(withBearerAuth(ctx, cfg.AuthToken), &jjserverv1.EnsureRepositoryRequest{
			ProjectId: cfg.ProjectID,
			RepoId:    coordRepoID,
		}); err != nil {
			out.Error = fmt.Sprintf("EnsureRepository(%s): %v", coordRepoID, err)
			return out
		}
	}

	// Phase 1: Launch N concurrent branch workers creating overlapping conflicts + renames + deletions + clean edits.
	branchIDs := make([]string, arity)
	var (
		mu            sync.Mutex
		branchErrors  []string
		branchEntryOK = true
		branchVFSOK   = true
		branchWCOK    = true
		wg            sync.WaitGroup
	)
	tBranch := time.Now()
	for i := 0; i < arity; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			name := fmt.Sprintf("w2-%s-a%d-b%02d-%s", sanitizeK8sName(cfg.Track, 3), arity, idx, sanitizeK8sName(cfg.RunID, 10))
			if len(name) > 63 {
				name = sanitizeK8sName(name, 63)
			}
			branchRepoID := name
			outcome := cfg.Driver.Run(ctx, WorkerRequest{
				Name:      name,
				WorkerIdx: idx,
				WaveLabel: fmt.Sprintf("w2-a%d-%s", arity, sanitizeK8sName(cfg.RunID, 14)),
				Script:    BuildW2BranchWorkerScript(arity, idx),
				Env: map[string]string{
					"JJ_SERVER_URL":     cfg.JJServerURL,
					"JJ_SERVER_PROJECT": cfg.ProjectID,
					"JJ_SERVER_REPO":    branchRepoID,
					"JJ_SERVER_BASE":    cfg.BaseCommitID,
				},
				Image:   cfg.AgentImage,
				Timeout: cfg.WorkerTimeout,
			})

			mu.Lock()
			defer mu.Unlock()
			if outcome.Err != nil {
				branchErrors = append(branchErrors, fmt.Sprintf("branch %02d: %v (tail=%q)", idx, outcome.Err, shortTail(outcome.CombinedOutput, 200)))
				return
			}
			var payload W2BranchPayload
			if err := ExtractDelimitedJSON(outcome.CombinedOutput, benchJSONBegin, benchJSONEnd, &payload); err != nil {
				branchErrors = append(branchErrors, fmt.Sprintf("branch %02d JSON parse: %v", idx, err))
				return
			}
			if payload.CommitID == "" || payload.Error != "" {
				branchErrors = append(branchErrors, fmt.Sprintf("branch %02d error: %s", idx, payload.Error))
				return
			}
			if !VerifyEntrypointLog(outcome.CombinedOutput) {
				branchEntryOK = false
			}
			if !payload.VFSMounted {
				branchVFSOK = false
			}
			if payload.WorkingCopyType != ExpectedWorkingCopyType {
				branchWCOK = false
			}
			branchIDs[idx] = payload.CommitID
			out.BranchWorkersSucceeded++
		}(i)
	}
	wg.Wait()
	out.BranchWaveWallSec = Round2(time.Since(tBranch).Seconds())

	if out.BranchWorkersSucceeded != arity || len(branchErrors) > 0 {
		out.Error = fmt.Sprintf("only %d/%d branch workers succeeded: %s", out.BranchWorkersSucceeded, arity, firstNonEmpty(branchErrors...))
		return out
	}
	out.BranchCommitIDs = branchIDs

	// Execute deterministic multi-head StoreExt.ReconcileOpHeads check (arity -> 1, gated on pre > 1).
	if cfg.JJClients != nil && cfg.JJClients.OpStore != nil && cfg.JJClients.StoreExt != nil {
		recPrefix := fmt.Sprintf("w2-rec-a%d-%s", arity, sanitizeK8sName(cfg.RunID, 12))
		out.Reconcile = RunMultiHeadReconcile(ctx, cfg.JJClients, cfg.AuthToken, cfg.ProjectID, recPrefix, cfg.BaseCommitID, arity, 2)
	}

	// Phase 2: Launch coordinator worker executing real `jj new <p0> ... <pN-1>`.
	coordOutcome := cfg.Driver.Run(ctx, WorkerRequest{
		Name:      coordName,
		WorkerIdx: arity,
		WaveLabel: fmt.Sprintf("w2-a%d-%s", arity, sanitizeK8sName(cfg.RunID, 14)),
		Script:    BuildW2CoordinatorMergeScript(arity, branchIDs),
		Env: map[string]string{
			"JJ_SERVER_URL":     cfg.JJServerURL,
			"JJ_SERVER_PROJECT": cfg.ProjectID,
			"JJ_SERVER_REPO":    coordRepoID,
			"JJ_SERVER_BASE":    cfg.BaseCommitID,
		},
		Image:   cfg.AgentImage,
		Timeout: cfg.WorkerTimeout,
	})

	coordEntryOK := VerifyEntrypointLog(coordOutcome.CombinedOutput)
	out.EntrypointVerified = branchEntryOK && coordEntryOK

	var mp W2MergePayload
	if err := ExtractDelimitedJSON(coordOutcome.CombinedOutput, benchJSONBegin, benchJSONEnd, &mp); err != nil {
		out.Error = fmt.Sprintf("coordinator output parse error: %v (runErr=%v tail=%q)", err, coordOutcome.Err, shortTail(coordOutcome.CombinedOutput, 300))
		return out
	}

	out.MergeCommitID = mp.MergeCommitID
	out.DetectedConflicts = mp.DetectedConflicts
	out.MarkersVerifiedPaths = mp.MarkersVerifiedPaths
	out.RemainingConflicts = len(mp.RemainingConflicts)
	out.MarkerLinesLeft = mp.MarkerLinesLeft
	out.ContentChecksPassed = mp.ContentChecksPassed
	out.ContentChecksTotal = mp.ContentChecksTotal
	out.MergeLatencyMs = mp.MergeLatencyMs
	out.ResolveCommitMs = mp.ResolveCommitMs
	out.VFSMounted = branchVFSOK && mp.VFSMounted
	if branchWCOK && mp.WorkingCopyType == ExpectedWorkingCopyType {
		out.WorkingCopyType = ExpectedWorkingCopyType
	} else {
		out.WorkingCopyType = mp.WorkingCopyType
	}

	if coordOutcome.Err != nil || mp.Error != "" {
		out.Error = firstNonEmpty(mp.Error, fmt.Sprint(coordOutcome.Err))
		return out
	}

	// Verify N parent OIDs authoritatively on jj-server BackendService/ReadCommit.
	parents, pErr := VerifyMergeCommitParents(ctx, cfg.JJClients.Backend, cfg.AuthToken, coordRepoID, mp.MergeCommitID, branchIDs)
	out.VerifiedParentIDs = parents
	out.VerifiedParentCount = len(parents)
	if pErr != nil {
		out.Error = fmt.Sprintf("server parent verification failed: %v", pErr)
		return out
	}

	// Verify 1:1 SHA-1 parity of the N-parent octopus merge commit on git-server.
	branch := fmt.Sprintf("refs/heads/w2-%s-octopus-%d", sanitizeK8sName(cfg.Track, 10), arity)
	out.GitSync = cfg.GitSync.SyncAndVerify(ctx, cfg.ProjectID, coordRepoID, cfg.GitRepo, branch, []string{mp.MergeCommitID})
	if !out.GitSync.Passed {
		out.Error = "git-sync 1:1 SHA-1 parity failed for octopus merge: " + out.GitSync.Error
		return out
	}

	out.Passed = out.MergeCommitID != "" &&
		out.VerifiedParentCount == arity &&
		len(out.MarkersVerifiedPaths) >= len(W2ExpectedConflictPaths) &&
		out.RemainingConflicts == 0 &&
		out.MarkerLinesLeft == 0 &&
		out.ContentChecksTotal > 0 &&
		out.ContentChecksPassed == out.ContentChecksTotal &&
		out.EntrypointVerified &&
		out.VFSMounted &&
		out.WorkingCopyType == ExpectedWorkingCopyType &&
		out.Reconcile.Passed &&
		out.GitSync.Passed
	if !out.Passed && out.Error == "" {
		out.Error = fmt.Sprintf("W2 arity=%d gate failed (parents=%d/%d remaining=%d markers=%d checks=%d/%d rec=%v sync=%v)",
			arity, out.VerifiedParentCount, arity, out.RemainingConflicts, out.MarkerLinesLeft,
			out.ContentChecksPassed, out.ContentChecksTotal, out.Reconcile.Passed, out.GitSync.Passed)
	}
	return out
}
