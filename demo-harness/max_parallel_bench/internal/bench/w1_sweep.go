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
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	backendpb "jjserver.io/jjserver/proto/gen/go/commit_store/backend"
)

// W1Config configures the high-scale parallel sweep workload (W1).
type W1Config struct {
	Track               string
	RunID               string
	ProjectID           string
	BaseRepoID          string
	BaseCommitID        string
	EndRef              string
	ExpectedIngestCount int64
	IngestSummaryPath   string // optional path to completed in-cluster ingest_summary.json
	SystemNamespace     string
	AgentNamespace      string
	BuildNamespace      string
	JJServerURL         string
	AdminHTTPURL        string
	KubectlBin          string
	KubeContext         string
	AgentImage          string
	Levels              []int
	CommitsPerWorker    int
	ReconcileRounds     int
	StopOnCeiling       bool
	WorkerTimeout       time.Duration
	LaunchMaxInFlight   int // optional concurrency cap for initial launch calls (0 = unlimited)

	// Git sync configuration (required; fails closed if nil).
	GitRepo            string
	GitUpstreamBaseRef string
	GitUpstreamBaseOID string
	GitSync            *GitSyncClient

	// Live dependencies.
	K8s       *K8sClient
	Driver    WorkerDriver
	JJClients *JJServerClients
	AuthToken string
}

// LoadIngestSummary reads a completed in-cluster 1.51M Linux ingest_summary.json produced by
// `linux_replay --mode=ingest` and populates W1IngestResult.
func LoadIngestSummary(path, projectID, repoID, endRef string, expectedCommits int64) (*W1IngestResult, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading ingest summary %q: %w", path, err)
	}
	var doc struct {
		ProjectID       string  `json:"project_id"`
		RepoID          string  `json:"repo_id"`
		EndCommitOID    string  `json:"end_commit_oid"`
		CommitsIngested int64   `json:"commits_ingested"`
		ObjectsWritten  int64   `json:"objects_written"`
		BytesWritten    int64   `json:"bytes_written"`
		WallSeconds     float64 `json:"wall_seconds"`
		CommitsPerSec   float64 `json:"commits_per_sec"`
		Passed          bool    `json:"passed"`
		Error           string  `json:"error"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("parsing ingest summary %q: %w", path, err)
	}
	res := &W1IngestResult{
		ProjectID:           firstNonEmpty(doc.ProjectID, projectID),
		RepoID:              firstNonEmpty(doc.RepoID, repoID),
		EndRef:              firstNonEmpty(doc.EndCommitOID, endRef),
		ExpectedCommits:     expectedCommits,
		IngestedCommits:     doc.CommitsIngested,
		ObjectsCount:        doc.ObjectsWritten,
		TotalBytes:          doc.BytesWritten,
		IngestWallSec:       Round2(doc.WallSeconds),
		IngestCommitsPerSec: Round2(doc.CommitsPerSec),
		Error:               doc.Error,
	}
	if res.IngestCommitsPerSec == 0 && res.IngestWallSec > 0 {
		res.IngestCommitsPerSec = ComputeRate64(res.IngestedCommits, res.IngestWallSec)
	}
	if doc.Passed && (expectedCommits <= 0 || res.IngestedCommits >= expectedCommits) {
		res.Passed = true
	} else if res.Error == "" {
		res.Error = fmt.Sprintf("ingest summary check failed (passed=%v commits=%d expected=%d)", doc.Passed, res.IngestedCommits, expectedCommits)
	}
	return res, nil
}

// VerifyBaseCommitInServer asserts that endRef is present and readable in jj-server.
func VerifyBaseCommitInServer(ctx context.Context, backend backendpb.BackendServiceClient, token, repoID, commitHex string) error {
	if backend == nil {
		return fmt.Errorf("nil BackendServiceClient")
	}
	raw, err := hex.DecodeString(strings.TrimSpace(commitHex))
	if err != nil || len(raw) == 0 {
		return fmt.Errorf("invalid base commit hex %q: %w", commitHex, err)
	}
	resp, err := backend.ReadCommit(withBearerAuth(ctx, token), &backendpb.ReadCommitRequest{
		RepoId:   repoID,
		CommitId: raw,
	})
	if err != nil {
		return fmt.Errorf("ReadCommit(%s, %s): %w", repoID, shortHex(commitHex), err)
	}
	if resp.GetCommit() == nil {
		return fmt.Errorf("ReadCommit(%s, %s) returned nil commit", repoID, shortHex(commitHex))
	}
	return nil
}

// RunW1Sweep executes W1 Step 1 (1.51M Linux ingest verification + async git-sync) and
// Step 2 (configurable concurrency ramp with strict jj + jj-vfs + zero-lost-commits
// + multi-head ReconcileOpHeads + async git-sync 1:1 SHA-1 verification).
func RunW1Sweep(ctx context.Context, cfg W1Config) (*W1SweepResult, RuntimeVerify) {
	if cfg.CommitsPerWorker <= 0 {
		cfg.CommitsPerWorker = 10
	}
	if cfg.ReconcileRounds <= 0 {
		cfg.ReconcileRounds = 3
	}
	if len(cfg.Levels) == 0 {
		cfg.Levels = []int{50, 100, 250, 500}
	}
	if cfg.WorkerTimeout <= 0 {
		cfg.WorkerTimeout = 10 * time.Minute
	}
	if cfg.EndRef == "" {
		cfg.EndRef = DefaultLinuxEndRef
	}
	if cfg.BaseCommitID == "" {
		cfg.BaseCommitID = cfg.EndRef
	}
	if cfg.ExpectedIngestCount <= 0 {
		cfg.ExpectedIngestCount = DefaultLinuxExpectedCommits
	}
	if cfg.GitRepo == "" {
		cfg.GitRepo = "torvalds-linux"
	}

	verify := RuntimeVerify{
		ClientMode:                "jj",
		ClientBin:                 "/usr/local/bin/jj-client",
		ZeroKubectlAteInSubstrate: cfg.Track == TrackSubstrate && cfg.Driver != nil && cfg.Driver.ControlPlaneClient() == ControlPlaneDirectGRPC,
	}

	sweep := &W1SweepResult{
		Track: cfg.Track,
	}

	// Gate 1: Verify bazel.enabled=false (0 bazel-build pods) and Track 1 zero ate-system.
	if cfg.K8s == nil {
		sweep.Error = "K8sClient is required to verify bazel.enabled=false and track isolation"
		return sweep, verify
	}
	bOK, bCount, bDetail, bErr := cfg.K8s.VerifyBazelDisabled(ctx, cfg.SystemNamespace, cfg.BuildNamespace)
	verify.BazelDisabledVerified = bErr == nil && bOK
	verify.BazelBuildPodsCount = bCount
	verify.Detail = bDetail
	if bErr != nil || !bOK {
		sweep.Error = firstNonEmpty(bDetail, fmt.Sprint(bErr))
		return sweep, verify
	}
	if cfg.Track == TrackK8s {
		zOK, zDetail := cfg.K8s.VerifyZeroAteSystemEvents(ctx, cfg.SystemNamespace, cfg.AgentNamespace)
		verify.ZeroSubstrateInK8s = zOK
		if !zOK {
			sweep.Error = zDetail
			return sweep, verify
		}
	}
	if cfg.Driver == nil {
		sweep.Error = "WorkerDriver is required"
		return sweep, verify
	}
	if cfg.JJClients == nil || cfg.JJClients.Backend == nil || cfg.JJClients.OpStore == nil || cfg.JJClients.StoreExt == nil {
		sweep.Error = "JJServerClients is required to verify persisted commits and ReconcileOpHeads"
		return sweep, verify
	}
	if cfg.GitSync == nil {
		sweep.Error = "GitSyncClient is required for async 1:1 SHA-1 git-server verification"
		return sweep, verify
	}

	// Step 1: Verify 1.51M Linux history ingest + async git-sync of END_REF.
	if cfg.IngestSummaryPath != "" {
		ing, err := LoadIngestSummary(cfg.IngestSummaryPath, cfg.ProjectID, cfg.BaseRepoID, cfg.EndRef, cfg.ExpectedIngestCount)
		if err != nil {
			sweep.Error = err.Error()
			return sweep, verify
		}
		if err := VerifyBaseCommitInServer(ctx, cfg.JJClients.Backend, cfg.AuthToken, ing.RepoID, ing.EndRef); err != nil {
			ing.Passed = false
			ing.Error = fmt.Sprintf("ingested END_REF unreadable in jj-server: %v", err)
		}
		if ing.Passed && strings.TrimSpace(cfg.GitUpstreamBaseOID) != "" {
			baseRef := firstNonEmpty(cfg.GitUpstreamBaseRef, DefaultLinuxUpstreamBaseRef)
			baseOID := strings.ToLower(strings.TrimSpace(cfg.GitUpstreamBaseOID))
			ing.GitUpstreamBaseRef = baseRef
			ing.GitUpstreamBaseOID = baseOID
			vBase, vErr := cfg.GitSync.VerifyRef(ctx, cfg.GitRepo, baseRef, baseOID)
			if vErr != nil || !vBase.SHA1Match || !vBase.FsckOK {
				ing.Passed = false
				ing.Error = fmt.Sprintf("pre-window git-server baseline %s (%s) verification failed: %v", baseRef, shortHex(baseOID), vErr)
			} else {
				ing.GitUpstreamBaseVerified = true
			}
		}
		if ing.Passed {
			ing.GitSync = cfg.GitSync.SyncAndVerify(ctx, ing.ProjectID, ing.RepoID, cfg.GitRepo, "refs/heads/linux-main", []string{ing.EndRef})
			if !ing.GitSync.Passed {
				ing.Passed = false
				ing.Error = "ingest git-sync failed: " + ing.GitSync.Error
			}
		}
		sweep.Ingest = ing
		if !ing.Passed {
			sweep.Error = "W1 Step 1 ingest failed: " + ing.Error
			return sweep, verify
		}
	} else {
		if err := VerifyBaseCommitInServer(ctx, cfg.JJClients.Backend, cfg.AuthToken, cfg.BaseRepoID, cfg.BaseCommitID); err != nil {
			sweep.Error = fmt.Sprintf("base commit %s not found in jj-server (%s): %v", shortHex(cfg.BaseCommitID), cfg.BaseRepoID, err)
			return sweep, verify
		}
	}

	// Step 2: Concurrency ramp across configured levels.
	allEntrypointOK := true
	allVFSOK := true
	allWCOK := true
	anyLevelRan := false
	stoppedByCapacityCeiling := false

	for _, level := range cfg.Levels {
		if level <= 0 {
			continue
		}
		anyLevelRan = true
		lvlRes := runW1Level(ctx, cfg, level)
		sweep.Levels = append(sweep.Levels, lvlRes)

		if lvlRes.Succeeded > 0 {
			if lvlRes.EntrypointVerifiedCount != lvlRes.Succeeded {
				allEntrypointOK = false
			}
			if lvlRes.VFSMountedCount != lvlRes.Succeeded {
				allVFSOK = false
			}
			if lvlRes.JJServerVFSWCCount != lvlRes.Succeeded {
				allWCOK = false
			}
		} else if lvlRes.SchedulingFailures == 0 {
			allEntrypointOK = false
			allVFSOK = false
			allWCOK = false
		}

		if lvlRes.Passed {
			if level > sweep.MaxPassingConcurrency {
				sweep.MaxPassingConcurrency = level
			}
		} else {
			if sweep.CeilingConcurrency == 0 {
				sweep.CeilingConcurrency = level
				sweep.CeilingReason = firstNonEmpty(lvlRes.CeilingReason, lvlRes.Error)
			}
			// Only genuine scheduling/capacity saturation counts as a graceful cluster ceiling;
			// lost commits, jj-client/VFS mismatches, reconcile failures, or git-sync failures
			// are hard failures.
			isCapacityCeiling := lvlRes.SchedulingFailures > 0 &&
				lvlRes.EntrypointVerifiedCount == lvlRes.Succeeded &&
				lvlRes.VFSMountedCount == lvlRes.Succeeded &&
				lvlRes.JJServerVFSWCCount == lvlRes.Succeeded
			if cfg.StopOnCeiling {
				stoppedByCapacityCeiling = isCapacityCeiling
				break
			}
		}
	}

	verify.EntrypointVerified = anyLevelRan && sweep.MaxPassingConcurrency > 0 && allEntrypointOK
	verify.VFSMounted = anyLevelRan && sweep.MaxPassingConcurrency > 0 && allVFSOK
	if anyLevelRan && sweep.MaxPassingConcurrency > 0 && allWCOK {
		verify.WorkingCopyType = ExpectedWorkingCopyType
	}

	if sweep.MaxPassingConcurrency > 0 && (sweep.CeilingConcurrency == 0 || (cfg.StopOnCeiling && stoppedByCapacityCeiling)) {
		sweep.Passed = true
	} else if sweep.Error == "" {
		sweep.Error = firstNonEmpty(sweep.CeilingReason, "no concurrency level passed all gates")
	}
	return sweep, verify
}

func runW1Level(ctx context.Context, cfg W1Config, level int) W1LevelResult {
	res := W1LevelResult{
		Concurrency:                 level,
		CommitsPerWorker:            cfg.CommitsPerWorker,
		Launched:                    level,
		ExpectedCommits:             level * cfg.CommitsPerWorker,
		ControlPlaneSetupMs:         cfg.Driver.ControlPlaneSetupMs(),
		PrimeActorCreateToRunningMs: cfg.Driver.PrimeActorCreateToRunningMs(),
	}

	statzBefore, statzBeforeErr := ScrapeAllJJServerStatz(ctx, cfg.K8s, cfg.SystemNamespace, cfg.ProjectID, cfg.AdminHTTPURL, cfg.KubectlBin, cfg.KubeContext)

	var (
		mu                  sync.Mutex
		bootSamples         []float64
		resumeOnlySamples   []float64
		resumeToExecSamples []float64
		initSamples         []float64
		readySamples        []float64
		commitLatencies     []float64
		commitWallSecs      []float64
		allRefs             []CommitRef
		distinctNodes       = make(map[string]bool)
		policyVerified      = true
		firstErr            string
	)

	var sem chan struct{}
	if cfg.LaunchMaxInFlight > 0 {
		sem = make(chan struct{}, cfg.LaunchMaxInFlight)
	}

	waveStart := time.Now()
	var wg sync.WaitGroup
	for idx := 0; idx < level; idx++ {
		wg.Add(1)
		go func(workerIdx int) {
			defer wg.Done()
			if sem != nil {
				sem <- struct{}{}
				defer func() { <-sem }()
			}
			name := fmt.Sprintf("mpb-%s-%s-c%d-w%04d", sanitizeK8sName(cfg.Track, 4), sanitizeK8sName(cfg.RunID, 12), level, workerIdx)
			if len(name) > 63 {
				name = sanitizeK8sName(name, 63)
			}
			// Match jj-server's CallerIdentity::Actor ACL (`repo_id.ends_with(actor_name)`),
			// keeping Track 1 (K8s) and Track 2 (Substrate) repo naming identical.
			repoID := name
			script := BuildW1WorkerScript(workerIdx, cfg.CommitsPerWorker)
			env := map[string]string{
				"JJ_SERVER_URL":     cfg.JJServerURL,
				"JJ_SERVER_PROJECT": cfg.ProjectID,
				"JJ_SERVER_REPO":    repoID,
				"JJ_SERVER_BASE":    cfg.BaseCommitID,
			}
			outcome := cfg.Driver.Run(ctx, WorkerRequest{
				Name:      name,
				WorkerIdx: workerIdx,
				WaveLabel: fmt.Sprintf("%s-c%d", sanitizeK8sName(cfg.RunID, 20), level),
				Script:    script,
				Env:       env,
				Image:     cfg.AgentImage,
				Timeout:   cfg.WorkerTimeout,
			})

			mu.Lock()
			defer mu.Unlock()
			if res.PolicyKind == "" {
				res.PolicyKind = outcome.PolicyKind
			}
			if !outcome.PolicyVerified {
				policyVerified = false
			}
			if outcome.ScheduledNode != "" {
				distinctNodes[outcome.ScheduledNode] = true
			}
			if outcome.SchedulingFailure {
				res.SchedulingFailures++
			}
			if outcome.Err != nil {
				res.Failed++
				if firstErr == "" {
					firstErr = fmt.Sprintf("worker %04d: %v (tail=%q)", workerIdx, outcome.Err, shortTail(outcome.CombinedOutput, 240))
				}
				return
			}
			var payload WorkerPayload
			if err := ExtractDelimitedJSON(outcome.CombinedOutput, benchJSONBegin, benchJSONEnd, &payload); err != nil {
				res.Failed++
				if firstErr == "" {
					firstErr = fmt.Sprintf("worker %04d JSON parse: %v", workerIdx, err)
				}
				return
			}
			if payload.Errors > 0 || len(payload.CommitIDs) != cfg.CommitsPerWorker {
				res.Failed++
				if firstErr == "" {
					firstErr = fmt.Sprintf("worker %04d commits=%d/%d errors=%d (%s)", workerIdx, len(payload.CommitIDs), cfg.CommitsPerWorker, payload.Errors, payload.ErrorDetail)
				}
				return
			}

			res.Succeeded++
			if VerifyEntrypointLog(outcome.CombinedOutput) {
				res.EntrypointVerifiedCount++
			}
			if payload.VFSMounted {
				res.VFSMountedCount++
			}
			if payload.WorkingCopyType == ExpectedWorkingCopyType {
				res.JJServerVFSWCCount++
			}
			if outcome.ClockSkewClamped {
				res.ClockSkewClampedCount++
			}
			bootSamples = append(bootSamples, outcome.BootMs)
			if cfg.Track == TrackSubstrate {
				resumeOnlySamples = append(resumeOnlySamples, outcome.ResumeOnlyMs)
				resumeToExecSamples = append(resumeToExecSamples, outcome.ResumeToExecMs)
			}
			initSamples = append(initSamples, payload.WorkspaceInitMs)
			readySamples = append(readySamples, Round2(outcome.BootMs+payload.WorkspaceInitMs))
			commitLatencies = append(commitLatencies, payload.CommitLatenciesMs...)
			if payload.CommitWallSec > 0 {
				commitWallSecs = append(commitWallSecs, payload.CommitWallSec)
			}
			for _, cid := range payload.CommitIDs {
				allRefs = append(allRefs, CommitRef{RepoID: repoID, CommitID: cid})
			}
		}(idx)
	}
	wg.Wait()
	waveWallSec := time.Since(waveStart).Seconds()

	res.DistinctNodes = len(distinctNodes)
	res.PolicyVerified = policyVerified
	res.ColdBootMs = ComputeStats(bootSamples)
	res.ResumeOnlyMs = ComputeStats(resumeOnlySamples)
	res.ResumeToExecMs = ComputeStats(resumeToExecSamples)
	res.WorkspaceInitMs = ComputeStats(initSamples)
	res.TotalReadyMs = ComputeStats(readySamples)
	res.CommitLatencyMs = ComputeStats(commitLatencies)
	res.WaveWallSec = Round2(waveWallSec)

	// Scrape post-wave /statz across all jj-server pods.
	if statzBeforeErr == nil {
		statzAfter, statzAfterErr := ScrapeAllJJServerStatz(ctx, cfg.K8s, cfg.SystemNamespace, cfg.ProjectID, cfg.AdminHTTPURL, cfg.KubectlBin, cfg.KubeContext)
		if statzAfterErr == nil {
			res.Statz = ComputeStatzSummary(statzBefore, statzAfter)
		} else {
			res.Statz.Error = statzAfterErr.Error()
		}
	} else {
		res.Statz.Error = statzBeforeErr.Error()
	}

	// Verify 0 lost commits against jj-server BackendService/ReadCommit (backed by PG17).
	persisted, verifyErr := VerifyCommitsPersisted(ctx, cfg.JJClients.Backend, cfg.AuthToken, allRefs, 32)
	res.PersistedCommits = persisted
	res.LostCommits = res.ExpectedCommits - persisted
	if res.LostCommits < 0 {
		res.LostCommits = 0
	}
	res.WaveCommitsPerSec = ComputeRate(persisted, waveWallSec)
	res.CommitOnlyWallSec, res.CommitOnlyCommitsPerSec = ComputeCommitOnlyThroughput(persisted, commitWallSecs)

	// Multi-head ReconcileOpHeads gated strictly on pre_reconcile_max_heads > 1.
	recPrefix := fmt.Sprintf("%s-rec-c%d", sanitizeK8sName(cfg.RunID, 16), level)
	res.Reconcile = RunMultiHeadReconcile(ctx, cfg.JJClients, cfg.AuthToken, cfg.ProjectID, recPrefix, cfg.BaseCommitID, level, cfg.ReconcileRounds)

	// Async 1:1 SHA-1 Git sync verification of the wave's tip commit(s) on git-server.
	if len(allRefs) > 0 {
		// Sync the final tip commit of each distinct worker repo in deterministic sorted order
		// (all ancestor commits in each worker's chain are pulled by reachability).
		seenRepo := make(map[string]string)
		for _, r := range allRefs {
			seenRepo[r.RepoID] = r.CommitID
		}
		repoKeys := slices.Sorted(maps.Keys(seenRepo))
		tipCommits := make([]string, 0, len(repoKeys))
		for _, rk := range repoKeys {
			tipCommits = append(tipCommits, seenRepo[rk])
		}
		branch := fmt.Sprintf("refs/heads/w1-%s-c%d", sanitizeK8sName(cfg.Track, 10), level)
		res.GitSync = cfg.GitSync.SyncAndVerify(ctx, cfg.ProjectID, repoKeys[0], cfg.GitRepo, branch, tipCommits)
	} else {
		res.GitSync = GitSyncResult{Error: "no persisted commits to sync"}
	}

	// Determine ceiling / failure reason strictly and honestly.
	switch {
	case res.SchedulingFailures > 0:
		res.CeilingReason = fmt.Sprintf("%d/%d workers hit scheduling/capacity failure at concurrency=%d (%s)", res.SchedulingFailures, level, level, firstErr)
	case res.Failed > 0:
		res.CeilingReason = fmt.Sprintf("%d/%d workers failed at concurrency=%d (%s)", res.Failed, level, level, firstErr)
	case verifyErr != nil || res.LostCommits > 0:
		res.CeilingReason = fmt.Sprintf("lost_commits=%d (persisted=%d/%d) verifyErr=%v", res.LostCommits, res.PersistedCommits, res.ExpectedCommits, verifyErr)
	case res.EntrypointVerifiedCount != level:
		res.CeilingReason = fmt.Sprintf("entrypoint jj-client verified on only %d/%d workers", res.EntrypointVerifiedCount, level)
	case res.VFSMountedCount != level || res.JJServerVFSWCCount != level:
		res.CeilingReason = fmt.Sprintf("jj-vfs/jjserver-vfs verified on only vfs=%d/%d wc=%d/%d workers", res.VFSMountedCount, level, res.JJServerVFSWCCount, level)
	case !res.Reconcile.Passed:
		res.CeilingReason = "ReconcileOpHeads failed: " + res.Reconcile.Error
	case !res.GitSync.Passed:
		res.CeilingReason = "git-sync 1:1 SHA-1 parity failed: " + res.GitSync.Error
	}
	res.Error = firstNonEmpty(res.CeilingReason, firstErr)
	res.Passed = res.Succeeded == level &&
		res.Failed == 0 &&
		res.SchedulingFailures == 0 &&
		res.LostCommits == 0 &&
		res.PersistedCommits == res.ExpectedCommits &&
		res.EntrypointVerifiedCount == level &&
		res.VFSMountedCount == level &&
		res.JJServerVFSWCCount == level &&
		res.PolicyVerified &&
		res.Reconcile.Passed &&
		res.GitSync.Passed
	return res
}
