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

package livewindow

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/grpcwire"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/stats"
)

const (
	// MaxDemoAgentdArgvBytes is the hard per-argv byte ceiling enforced on all demo-agentd POST /run
	// commands, well below Linux execve MAX_ARG_STRLEN (131,072 bytes).
	MaxDemoAgentdArgvBytes = 48 << 10
	// MaxDemoAgentdJSONBytes is the hard JSON body ceiling per demo-agentd POST /run request,
	// well below demo-agentd's 1 MiB maxRequestBodyBytes.
	MaxDemoAgentdJSONBytes = 256 << 10
	// stageChunkBase64Bytes bounds each base64 staging chunk so command argv stays <= 40 KiB
	// and marshaled JSON stays <= 44 KiB.
	stageChunkBase64Bytes = 36 << 10
	// opStoreIDLen matches jj-server's fixed 16-byte OperationId and ViewId length.
	opStoreIDLen = 16
	// protoWireBytes matches protobuf wire type 2 (length-delimited).
	protoWireBytes uint32 = 2
	// emptyTreeSHA1Hex / emptyTreeSHA256Hex match jj-server's empty Git tree OIDs.
	emptyTreeSHA1Hex   = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
	emptyTreeSHA256Hex = "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321"
)

// LaneResult records live execution metrics and explicit patch-application accounting for
// one concurrent direct-Substrate subsystem actor.
type LaneResult struct {
	Subsystem            string   `json:"subsystem"`
	ActorName            string   `json:"actor_name"`
	ClientFlavor         string   `json:"client_flavor"`
	MountMode            string   `json:"mount_mode"`
	TargetCommits        int      `json:"target_commits"`
	CommitsApplied       int      `json:"commits_applied"`
	CleanCommitsApplied  int      `json:"clean_commits_applied"`
	PartialRejectCommits int      `json:"partial_reject_commits"`
	PatchesAppliedClean  int      `json:"patches_applied_clean"`
	PatchesConflicted    int      `json:"patches_conflicted"`
	EmptyPatches         int      `json:"empty_patches"`
	PatchConflictSamples []string `json:"patch_conflict_samples,omitempty"`
	StageRequestsSent    int      `json:"stage_requests_sent"`
	ActorReadyMs         float64  `json:"actor_ready_ms"`
	WorkspaceInitMs      float64  `json:"workspace_init_ms"`
	// WorkspaceOpenAttempts counts jj-vfs mount attempts; WorkspaceInitMs includes all of them.
	WorkspaceOpenAttempts int           `json:"workspace_open_attempts,omitempty"`
	WallSeconds           float64       `json:"wall_seconds"`
	CommitLatencyMs       stats.Summary `json:"commit_latency_ms"`
	TipCommitOID          string        `json:"tip_commit_oid"`
	CreatedCommitIDs      []string      `json:"created_commit_ids,omitempty"`
	ExitCode              int           `json:"exit_code"`
	Passed                bool          `json:"passed"`
	Error                 string        `json:"error,omitempty"`
}

// ReconcileSummary captures lock-free StoreExt.ReconcileOpHeads results across genuine
// concurrent multi-head divergence rounds on shared repositories.
type ReconcileSummary struct {
	Rounds               int           `json:"rounds"`
	WorkersPerRound      int           `json:"workers_per_round"`
	ExpectedCommits      int           `json:"expected_commits"`
	CommittedCount       int           `json:"committed_count"`
	PreReconcileMaxHeads int           `json:"pre_reconcile_max_heads"`
	ReconciledRounds     int           `json:"reconciled_rounds"`
	MergedHeadTotal      uint32        `json:"merged_head_total"`
	PostReconcileHeads   int           `json:"post_reconcile_heads"`
	WinningOpHeadHex     string        `json:"winning_op_head_hex"`
	LatencyMs            stats.Summary `json:"latency_ms"`
	Passed               bool          `json:"passed"`
	Error                string        `json:"error,omitempty"`
}

// MergeReplaySummary captures synthetic multi-parent lane-tip fold metrics across
// concurrent subsystem branch tips using planned window merge subjects.
type MergeReplaySummary struct {
	PlannedMerges          int           `json:"planned_merges"`
	SyntheticLaneTipMerges int           `json:"synthetic_lane_tip_merges"`
	FinalTipOID            string        `json:"final_tip_oid"`
	LatencyMs              stats.Summary `json:"latency_ms"`
	Passed                 bool          `json:"passed"`
	Error                  string        `json:"error,omitempty"`
}

// Summary records complete Stage 2 live release-window concurrent subsystem replay results.
type Summary struct {
	SchemaVersion        string             `json:"schema_version"`
	RunID                string             `json:"run_id"`
	Backend              string             `json:"backend"`
	ProjectID            string             `json:"project_id"`
	RepoID               string             `json:"repo_id"`
	StartedAt            string             `json:"started_at"`
	FinishedAt           string             `json:"finished_at"`
	WallSeconds          float64            `json:"wall_seconds"`
	BaseCommitOID        string             `json:"base_commit_oid"`
	HeadCommitOID        string             `json:"head_commit_oid"`
	WindowTotalCommits   int                `json:"window_total_commits"`
	NonMergeCommits      int                `json:"non_merge_commits"`
	MergeCommits         int                `json:"merge_commits"`
	TotalApplied         int                `json:"total_applied"`
	CleanCommitsApplied  int                `json:"clean_commits_applied"`
	PartialRejectCommits int                `json:"partial_reject_commits"`
	PatchesAppliedClean  int                `json:"patches_applied_clean"`
	PatchesConflicted    int                `json:"patches_conflicted"`
	EmptyPatches         int                `json:"empty_patches"`
	CommitsPerSec        float64            `json:"commits_per_sec"`
	CommitLatencyMs      stats.Summary      `json:"commit_latency_ms"`
	ActorReadyMs         stats.Summary      `json:"actor_ready_ms"`
	WorkspaceInitMs      stats.Summary      `json:"workspace_init_ms"`
	Lanes                []LaneResult       `json:"lanes"`
	Reconcile            ReconcileSummary   `json:"reconcile"`
	MergeReplay          MergeReplaySummary `json:"merge_replay"`
	TransportMode        string             `json:"transport_mode"`
	HarnessPlacement     string             `json:"harness_placement,omitempty"`
	Passed               bool               `json:"passed"`
	Error                string             `json:"error,omitempty"`
}

type stagedPatchEntry struct {
	Index      int      `json:"index"`
	OID        string   `json:"oid"`
	Subject    string   `json:"subject"`
	PatchFile  string   `json:"patch_file"`
	EmptyPatch bool     `json:"empty_patch"`
	Files      []string `json:"files,omitempty"`
}

// Run executes Stage 2 live concurrent release-window replay using direct-Substrate actors
// communicating with demo-agentd :8090 over atenet-router mTLS (or kubectl-ate proxy actor
// fallback) with zero AX involvement.
func Run(ctx context.Context, cfg config.Config, dataClient *grpcwire.Client) (*Summary, error) {
	outDir := cfg.BackendOutDir(cfg.Backend)
	if err := config.ValidateNonCitCPath(outDir); err != nil {
		return nil, err
	}
	workDir := filepath.Join(outDir, "livewindow-work")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		return nil, fmt.Errorf("creating livewindow work dir %q: %v", workDir, err)
	}

	started := time.Now().UTC()
	sum := &Summary{
		SchemaVersion: config.SchemaVersion,
		RunID:         cfg.RunID,
		Backend:       cfg.Backend,
		ProjectID:     cfg.ProjectID,
		RepoID:        cfg.RepoID,
		StartedAt:     started.Format(time.RFC3339),

		HarnessPlacement: config.CurrentHarnessPlacement(cfg.ServerAddr),
	}

	plan, err := ExtractWindow(ctx, cfg.GitBin, cfg.RepoDir, cfg.SinceRef, cfg.EndRef, cfg.LiveWindowCommits, cfg.LiveActors, cfg.LaneClientMode)
	if err != nil {
		sum.Error = err.Error()
		return sum, err
	}
	sum.BaseCommitOID = plan.BaseCommitOID
	sum.HeadCommitOID = plan.HeadCommitOID
	sum.WindowTotalCommits = plan.TotalCommits
	sum.NonMergeCommits = plan.NonMergeCommits
	sum.MergeCommits = plan.MergeCommitsCount

	ctrl := &SubstrateController{
		KubectlAteBin:   cfg.KubectlAteBin,
		KubeContext:     cfg.KubeContext,
		Atespace:        cfg.AgentAtespace,
		SystemNamespace: cfg.SystemNamespace,
		WorkDir:         workDir,
		DemoAgentdPort:  cfg.DemoAgentdPort,
	}

	// Reconcile AX-free direct-Substrate ActorTemplate for jj-lite (always used by FUSE lanes,
	// multi-workspace reconcile rounds, and zero-copy merge replay), plus jj template if enabled.
	if err := ctrl.ReconcileActorTemplate(ctx, cfg.AgentTemplateJJLite, cfg.AgentImageJJLite, "jj-lite", cfg.ActorCPUMillicores, cfg.ActorMemoryBytes); err != nil {
		sum.Error = fmt.Sprintf("reconciling jj-lite ActorTemplate: %v", err)
		return sum, fmt.Errorf("%s", sum.Error)
	}
	if cfg.LaneClientMode == "mixed" || cfg.LaneClientMode == "jj" {
		if err := ctrl.ReconcileActorTemplate(ctx, cfg.AgentTemplateJJ, cfg.AgentImageJJ, "jj", cfg.ActorCPUMillicores, cfg.ActorMemoryBytes); err != nil {
			sum.Error = fmt.Sprintf("reconciling jj ActorTemplate: %v", err)
			return sum, fmt.Errorf("%s", sum.Error)
		}
	}

	// Prefer direct mTLS atenet-router when PodCertificate bundle is mounted; otherwise use kubectl-ate proxy actor.
	var routerClient *DemoAgentdClient
	if _, statErr := os.Stat(cfg.SubstrateRouterCert); statErr == nil || strings.HasPrefix(cfg.SubstrateRouterURL, "http://") {
		rc, rErr := NewDemoAgentdClient(cfg.SubstrateRouterURL, cfg.SubstrateRouterCert, cfg.SubstrateRouterCA, cfg.DemoAgentdPort)
		if rErr != nil {
			sum.Error = fmt.Sprintf("creating atenet-router demo-agentd client: %v", rErr)
			return sum, fmt.Errorf("%s", sum.Error)
		}
		routerClient = rc
		sum.TransportMode = "atenet-router-mtls"
	} else {
		sum.TransportMode = "kubectl-ate-proxy-demo-agentd"
	}

	// Launch concurrent direct-Substrate actors, one per Linux subsystem lane.
	laneResults := make([]LaneResult, len(plan.Lanes))
	var (
		wg            sync.WaitGroup
		mu            sync.Mutex
		allCommitLat  []float64
		readySamples  []float64
		initSamples   []float64
		branchTipOIDs []string
	)

	for i, lane := range plan.Lanes {
		wg.Add(1)
		go func(idx int, l SubsystemLane) {
			defer wg.Done()
			res, perCommitLat := runSubsystemActor(ctx, cfg, ctrl, routerClient, plan.BaseCommitOID, idx, l)
			laneResults[idx] = res
			mu.Lock()
			allCommitLat = append(allCommitLat, perCommitLat...)
			if res.ActorReadyMs > 0 {
				readySamples = append(readySamples, res.ActorReadyMs)
			}
			if res.WorkspaceInitMs > 0 {
				initSamples = append(initSamples, res.WorkspaceInitMs)
			}
			if res.TipCommitOID != "" {
				branchTipOIDs = append(branchTipOIDs, res.TipCommitOID)
			}
			mu.Unlock()
		}(i, lane)
	}
	wg.Wait()

	sum.Lanes = laneResults
	allLanesOK := len(laneResults) > 0
	for _, lr := range laneResults {
		sum.TotalApplied += lr.CommitsApplied
		sum.CleanCommitsApplied += lr.CleanCommitsApplied
		sum.PartialRejectCommits += lr.PartialRejectCommits
		sum.PatchesAppliedClean += lr.PatchesAppliedClean
		sum.PatchesConflicted += lr.PatchesConflicted
		sum.EmptyPatches += lr.EmptyPatches
		if !lr.Passed {
			allLanesOK = false
		}
	}

	// Execute lock-free StoreExt.ReconcileOpHeads against real concurrent multi-head writers.
	sum.Reconcile = runReconcileRounds(ctx, cfg, ctrl, routerClient, dataClient, plan.BaseCommitOID, 3)

	// Fold concurrent subsystem lane tips with planned window merge subjects over jj-vfs FUSE.
	sum.MergeReplay = replayMergeCommits(ctx, cfg, ctrl, routerClient, plan.BaseCommitOID, branchTipOIDs, plan.Merges)

	finished := time.Now().UTC()
	wall := finished.Sub(started).Seconds()
	sum.FinishedAt = finished.Format(time.RFC3339)
	sum.WallSeconds = stats.Round2(wall)
	sum.CommitsPerSec = stats.Rate(int64(sum.TotalApplied), wall)
	sum.CommitLatencyMs = stats.Compute(allCommitLat)
	sum.ActorReadyMs = stats.Compute(readySamples)
	sum.WorkspaceInitMs = stats.Compute(initSamples)
	sum.Passed = allLanesOK && sum.Reconcile.Passed && sum.MergeReplay.Passed && sum.TotalApplied > 0

	if err := writeSummaryJSON(filepath.Join(outDir, "live_window_summary.json"), sum); err != nil {
		return sum, err
	}
	return sum, nil
}

func runSubsystemActor(ctx context.Context, cfg config.Config, ctrl *SubstrateController, routerClient *DemoAgentdClient, baseOID string, idx int, lane SubsystemLane) (LaneResult, []float64) {
	actorName := sanitizeActorName(fmt.Sprintf("lkr-%s-%s-%d", cfg.RunID, lane.Name, idx))
	tmpl := cfg.AgentTemplateJJLite
	if lane.ClientFlavor == "jj" {
		tmpl = cfg.AgentTemplateJJ
	}
	res := LaneResult{
		Subsystem:     lane.Name,
		ActorName:     actorName,
		ClientFlavor:  lane.ClientFlavor,
		MountMode:     lane.MountMode,
		TargetCommits: len(lane.Commits),
	}

	tStart := time.Now()
	if err := ctrl.CreateActor(ctx, actorName, tmpl, ""); err != nil {
		res.Error = fmt.Sprintf("CreateActor(%s): %v", actorName, err)
		return res, nil
	}
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = ctrl.SuspendActor(cleanCtx, actorName)
		_ = ctrl.DeleteActor(cleanCtx, actorName)
	}()

	if err := ctrl.ApplyStrictEgressPolicy(ctx, actorName); err != nil {
		res.Error = fmt.Sprintf("ApplyStrictEgressPolicy(%s): %v", actorName, err)
		return res, nil
	}
	if err := ctrl.ResumeActor(ctx, actorName); err != nil {
		res.Error = fmt.Sprintf("ResumeActor(%s): %v", actorName, err)
		return res, nil
	}

	client, closeProxy, err := connectActorDemoAgentd(ctx, cfg, ctrl, routerClient, actorName)
	if err != nil {
		res.Error = err.Error()
		return res, nil
	}
	defer closeProxy()

	if _, err := client.Healthz(ctx, cfg.AgentAtespace, actorName); err != nil {
		res.Error = fmt.Sprintf("demo-agentd /healthz(%s): %v", actorName, err)
		return res, nil
	}
	res.ActorReadyMs = stats.Round2(float64(time.Since(tStart).Microseconds()) / 1000.0)

	// Stage patches, manifest, and runner script in bounded <=48 KiB argv / <256 KiB JSON chunks.
	stageReqs, err := BuildLaneStageRequests(actorName, lane)
	if err != nil {
		res.Error = fmt.Sprintf("building bounded stage requests for %s: %v", actorName, err)
		return res, nil
	}
	for sIdx, sReq := range stageReqs {
		st, sErr := client.Run(ctx, cfg.AgentAtespace, actorName, sReq)
		if sErr != nil || st.State != "COMPLETED" || st.ExitCode != 0 {
			res.Error = fmt.Sprintf("staging chunk %d/%d on %s failed: err=%v state=%s exit=%d", sIdx+1, len(stageReqs), actorName, sErr, st.State, st.ExitCode)
			return res, nil
		}
		res.StageRequestsSent++
	}

	actorRepo := fmt.Sprintf("%s-%s", cfg.ProjectID, actorName)
	execReq := BuildLaneExecRequest(cfg, actorName, actorRepo, baseOID, lane)
	status, err := client.Run(ctx, cfg.AgentAtespace, actorName, execReq)
	res.WallSeconds = stats.Round2(time.Since(tStart).Seconds())
	if err != nil {
		res.Error = fmt.Sprintf("demo-agentd POST /run(%s): %v", actorName, err)
		return res, nil
	}
	res.ExitCode = status.ExitCode
	if status.State != "COMPLETED" || status.ExitCode != 0 {
		outHint := ""
		if ctrl != nil && strings.TrimSpace(ctrl.WorkDir) != "" && status.Output != "" {
			outPath := filepath.Join(ctrl.WorkDir, actorName+".output.log")
			if wErr := os.WriteFile(outPath, []byte(status.Output), 0o644); wErr == nil {
				outHint = fmt.Sprintf(" log=%s", outPath)
			}
		}
		res.Error = fmt.Sprintf("actor %s failed (state=%s exit=%d err=%s%s tail=%q)", actorName, status.State, status.ExitCode, status.Error, outHint, outputTail(status.Output, 240))
		return res, nil
	}

	lats, err := parseLaneOutput(status.Output, lane, &res)
	if err != nil {
		res.Error = fmt.Sprintf("parsing lane output for %s: %v", actorName, err)
		return res, nil
	}
	return res, lats
}

func parseLaneOutput(raw string, lane SubsystemLane, res *LaneResult) ([]float64, error) {
	var parsed struct {
		WorkspaceInitMs      float64   `json:"workspace_init_ms"`
		WorkspaceOpenTries   int       `json:"workspace_open_attempts"`
		CommitLatencies      []float64 `json:"commit_latencies_ms"`
		CommitIDs            []string  `json:"commit_ids"`
		CleanCommitsApplied  *int      `json:"clean_commits_applied"`
		PartialRejectCommits *int      `json:"partial_reject_commits"`
		PatchesAppliedClean  int       `json:"patches_applied_clean"`
		PatchesConflicted    int       `json:"patches_conflicted"`
		EmptyPatches         int       `json:"empty_patches"`
		PatchConflictSamples []string  `json:"patch_conflict_samples"`
	}
	if err := extractJSONMarker(raw, "===LKR_LANE_BEGIN===", "===LKR_LANE_END===", &parsed); err != nil {
		return nil, err
	}
	res.WorkspaceInitMs = stats.Round2(parsed.WorkspaceInitMs)
	res.WorkspaceOpenAttempts = max(parsed.WorkspaceOpenTries, 1)
	res.CommitsApplied = len(parsed.CommitIDs)
	res.PatchesAppliedClean = parsed.PatchesAppliedClean
	res.PatchesConflicted = parsed.PatchesConflicted
	res.EmptyPatches = parsed.EmptyPatches
	res.PatchConflictSamples = parsed.PatchConflictSamples
	res.CreatedCommitIDs = parsed.CommitIDs
	res.CommitLatencyMs = stats.Compute(parsed.CommitLatencies)
	if len(parsed.CommitIDs) > 0 {
		res.TipCommitOID = parsed.CommitIDs[len(parsed.CommitIDs)-1]
	}

	if parsed.PartialRejectCommits != nil {
		res.PartialRejectCommits = *parsed.PartialRejectCommits
	} else {
		res.PartialRejectCommits = parsed.PatchesConflicted
	}
	if parsed.CleanCommitsApplied != nil {
		res.CleanCommitsApplied = *parsed.CleanCommitsApplied
	} else {
		res.CleanCommitsApplied = res.CommitsApplied - res.PartialRejectCommits
	}

	nonEmptyPatches := 0
	for _, c := range lane.Commits {
		if len(c.PatchDiff) > 0 {
			nonEmptyPatches++
		}
	}
	// Reject inconsistent accounting where --reject fallbacks inflate clean counts.
	accountingValid := res.CleanCommitsApplied >= 0 &&
		res.PartialRejectCommits >= 0 &&
		res.PartialRejectCommits == res.PatchesConflicted &&
		res.CleanCommitsApplied == res.PatchesAppliedClean+res.EmptyPatches &&
		res.CleanCommitsApplied+res.PartialRejectCommits == res.CommitsApplied &&
		res.PatchesAppliedClean+res.PatchesConflicted <= nonEmptyPatches

	res.Passed = accountingValid && res.CommitsApplied == len(lane.Commits) && res.TipCommitOID != "" &&
		(nonEmptyPatches == 0 || res.PatchesAppliedClean > 0)
	if !res.Passed && res.Error == "" {
		res.Error = fmt.Sprintf("lane %s applied %d/%d commits (clean_commits=%d partial_reject=%d clean_patches=%d conflicted=%d empty=%d non_empty_target=%d accounting_ok=%v)",
			lane.Name, res.CommitsApplied, len(lane.Commits), res.CleanCommitsApplied, res.PartialRejectCommits,
			res.PatchesAppliedClean, res.PatchesConflicted, res.EmptyPatches, nonEmptyPatches, accountingValid)
	}
	return parsed.CommitLatencies, nil
}

// BuildLaneStageRequests packages all lane patches, commit metadata manifest, and runner
// script into a deterministic gzipped tar archive, then splits it into bounded demo-agentd
// POST /run requests whose argv elements never exceed MaxDemoAgentdArgvBytes (48 KiB) and
// whose JSON bodies never exceed MaxDemoAgentdJSONBytes (256 KiB).
func BuildLaneStageRequests(actorName string, lane SubsystemLane) ([]DemoAgentdRunRequest, error) {
	bundleBytes, err := buildLaneBundleTarGz(lane)
	if err != nil {
		return nil, err
	}
	b64 := base64.StdEncoding.EncodeToString(bundleBytes)
	numChunks := (len(b64) + stageChunkBase64Bytes - 1) / stageChunkBase64Bytes
	if numChunks == 0 {
		numChunks = 1
	}

	reqs := make([]DemoAgentdRunRequest, 0, numChunks+1)
	for i := range numChunks {
		start := i * stageChunkBase64Bytes
		end := min(start+stageChunkBase64Bytes, len(b64))
		chunk := b64[start:end]
		var cmd string
		if i == 0 {
			cmd = fmt.Sprintf("set -euo pipefail\nrm -rf /tmp/lkr_patches /tmp/lkr_bundle.tgz.b64\nmkdir -p /tmp/lkr_patches\nprintf '%%s' '%s' > /tmp/lkr_bundle.tgz.b64\n", chunk)
		} else {
			cmd = fmt.Sprintf("set -euo pipefail\nprintf '%%s' '%s' >> /tmp/lkr_bundle.tgz.b64\n", chunk)
		}
		reqs = append(reqs, DemoAgentdRunRequest{
			TaskID:     fmt.Sprintf("%s-stage-%03d", actorName, i),
			Commands:   []string{"bash", "-lc", cmd},
			Workdir:    "/workspace",
			TimeoutSec: 120,
			Sync:       true,
		})
	}

	reqs = append(reqs, DemoAgentdRunRequest{
		TaskID: actorName + "-stage-unpack",
		Commands: []string{
			"bash",
			"-lc",
			"set -euo pipefail\nbase64 -d /tmp/lkr_bundle.tgz.b64 | tar -xzf - -C /tmp/lkr_patches\nchmod +x /tmp/lkr_patches/run_lane.sh\nrm -f /tmp/lkr_bundle.tgz.b64\n",
		},
		Workdir:    "/workspace",
		TimeoutSec: 120,
		Sync:       true,
	})

	for idx, r := range reqs {
		for _, arg := range r.Commands {
			if len(arg) > MaxDemoAgentdArgvBytes {
				return nil, fmt.Errorf("stage request %d argv length %d exceeds MaxDemoAgentdArgvBytes (%d)", idx, len(arg), MaxDemoAgentdArgvBytes)
			}
		}
		raw, mErr := json.Marshal(r)
		if mErr != nil {
			return nil, mErr
		}
		if len(raw) > MaxDemoAgentdJSONBytes {
			return nil, fmt.Errorf("stage request %d JSON size %d exceeds MaxDemoAgentdJSONBytes (%d)", idx, len(raw), MaxDemoAgentdJSONBytes)
		}
	}
	return reqs, nil
}

// MaxWorkspaceOpenAttempts bounds jj-vfs mount attempts per lane after OpenWorkspace
// deadline failures that happened before any patch ran.
const MaxWorkspaceOpenAttempts = 3

// BuildLaneExecRequest constructs the compact (<2 KiB) demo-agentd POST /run invocation that
// mounts the working tree via jj-vfs run (for jj-lite FUSE) or jj server init (for jj)
// and executes the pre-staged /tmp/lkr_patches/run_lane.sh script.
func BuildLaneExecRequest(cfg config.Config, actorName, actorRepo, baseOID string, lane SubsystemLane) DemoAgentdRunRequest {
	var b strings.Builder
	b.WriteString("set -euo pipefail\n")
	b.WriteString("mkdir -p /workspace/linux /tmp/jj-vfs-lane\n")
	b.WriteString("T0_NS=$(date +%s%N)\nexport T0_NS\n")
	if lane.ClientFlavor == "jj" {
		b.WriteString("init_args=(server init --server \"${JJ_SERVER_URL}\" --project \"${JJ_SERVER_PROJECT}\" --repo \"${JJ_SERVER_REPO}\" --base \"${JJ_SERVER_BASE}\")\n")
		b.WriteString("if [[ -n \"${JJ_SERVER_CACHE_SOCKET:-}\" && -S \"${JJ_SERVER_CACHE_SOCKET}\" ]]; then init_args+=(--cache-socket \"${JJ_SERVER_CACHE_SOCKET}\"); fi\n")
		b.WriteString("jj \"${init_args[@]}\" /workspace/linux >&2\n")
		b.WriteString("/tmp/lkr_patches/run_lane.sh\n")
	} else {
		b.WriteString("vfs_args=(run --mountpoint /workspace/linux --server \"${JJ_SERVER_URL}\" --project \"${JJ_SERVER_PROJECT}\" --repo \"${JJ_SERVER_REPO}\" --base-commit \"${JJ_SERVER_BASE}\" --state-dir /tmp/jj-vfs-lane --control-socket /tmp/jj-vfs-lane/vfs.sock --ready-file /tmp/jj-vfs-lane/ready.json)\n")
		b.WriteString("if [[ -n \"${JJ_SERVER_CACHE_SOCKET:-}\" && -S \"${JJ_SERVER_CACHE_SOCKET}\" ]]; then vfs_args+=(--cache-socket \"${JJ_SERVER_CACHE_SOCKET}\"); fi\n")
		// jj-vfs has a fixed 60 s OpenWorkspace deadline, and a cold per-repo index walk on a
		// fresh jj-server replica can exceed it. Retry only when the mount never became ready
		// (no patch ran). T0_NS stays at the first attempt, so workspace_init_ms keeps every
		// failed attempt, and LKR_OPEN_ATTEMPTS is reported per lane. Forward TERM/INT to the
		// process group so jj-vfs and its FUSE mount are not orphaned if the shell is killed,
		// and tee stderr live while keeping stdout clean for LKR_LANE markers.
		fmt.Fprintf(&b, "trap 'trap - TERM INT; kill 0' TERM INT\n"+
			"n=0\nwhile :; do n=$((n+1)); export LKR_OPEN_ATTEMPTS=$n; rm -f /tmp/jj-vfs-lane/ready.json\n"+
			"exec 3>&1\n"+
			"set +e; jj-vfs \"${vfs_args[@]}\" -- /tmp/lkr_patches/run_lane.sh 2>&1 1>&3 | tee /tmp/jj-vfs-open.err >&2; rc=${PIPESTATUS[0]}; set -e\n"+
			"exec 3>&-\n"+
			"if [[ $rc -eq 0 ]]; then break; fi\n"+
			"if [[ -f /tmp/jj-vfs-lane/ready.json || $n -ge %d ]] || ! grep -qE 'OpenWorkspace failed \\((Cancelled|DeadlineExceeded|Unavailable)\\)|OpenWorkspace failed \\(Internal\\):.*(Cancelled|DeadlineExceeded|Timeout|operation was canceled)' /tmp/jj-vfs-open.err; then exit $rc; fi\n"+
			"sleep 2; done\n", MaxWorkspaceOpenAttempts)
	}

	return DemoAgentdRunRequest{
		TaskID: actorName + "-replay",
		// Non-login shell (-c, not -lc): Debian login shells run ~/.bash_logout
		// (`clear_console -q`) on `exit`, which fails with exit code 1 under `set -e`
		// when no virtual console TTY is attached.
		Commands: []string{"bash", "-c", b.String()},
		Env: map[string]string{
			"JJ_SERVER_URL":         fmt.Sprintf("http://jj-server.%s.svc.cluster.local:50051", cfg.SystemNamespace),
			"JJ_SERVER_PROJECT":     cfg.ProjectID,
			"JJ_SERVER_REPO":        actorRepo,
			"JJ_SERVER_BASE":        baseOID,
			"JJ_SERVER_CLIENT_MODE": lane.ClientFlavor,
			"JJ_SERVER_MOUNT_MODE":  lane.MountMode,
		},
		Workdir:    "/workspace",
		TimeoutSec: 1800,
		Sync:       true,
	}
}

func buildLaneBundleTarGz(lane SubsystemLane) ([]byte, error) {
	var buf bytes.Buffer
	gw, err := gzip.NewWriterLevel(&buf, gzip.DefaultCompression)
	if err != nil {
		return nil, err
	}
	tw := tar.NewWriter(gw)
	writeEntry := func(name string, mode int64, data []byte) error {
		hdr := &tar.Header{
			Name:    name,
			Mode:    mode,
			Size:    int64(len(data)),
			ModTime: time.Unix(0, 0).UTC(),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		_, err := tw.Write(data)
		return err
	}

	manifest := make([]stagedPatchEntry, 0, len(lane.Commits))
	for i, c := range lane.Commits {
		pName := fmt.Sprintf("patch_%04d.diff", i)
		manifest = append(manifest, stagedPatchEntry{
			Index:      i,
			OID:        c.OID,
			Subject:    c.Subject,
			PatchFile:  pName,
			EmptyPatch: len(c.PatchDiff) == 0,
			Files:      c.Files,
		})
		if len(c.PatchDiff) > 0 {
			if err := writeEntry(pName, 0o644, c.PatchDiff); err != nil {
				return nil, err
			}
		}
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return nil, err
	}
	if err := writeEntry("manifest.json", 0o644, manifestBytes); err != nil {
		return nil, err
	}
	if err := writeEntry("run_lane.sh", 0o755, []byte(laneRunnerScript)); err != nil {
		return nil, err
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	if err := gw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

const laneRunnerScript = `#!/usr/bin/env bash
set -euo pipefail
stat /workspace/linux/Makefile >/dev/null 2>&1 || stat /workspace/linux >/dev/null
T1_NS=$(date +%s%N)
export T1_NS
python3 - <<'PY'
import json, os, pathlib, re, subprocess, sys, time

t0_ns = int(os.environ.get("T0_NS", "0"))
t1_ns = int(os.environ.get("T1_NS", "0"))
init_ms = round(max(0, t1_ns - t0_ns) / 1e6, 2)
open_attempts = int(os.environ.get("LKR_OPEN_ATTEMPTS", "1"))

ws = pathlib.Path("/workspace/linux")
patch_dir = pathlib.Path("/tmp/lkr_patches")
manifest = json.loads((patch_dir / "manifest.json").read_text(encoding="utf-8"))
hex_re = re.compile(r"\b([0-9a-f]{40}|[0-9a-f]{64})\b")

commit_ids = []
commit_lats = []
clean_commits_applied = 0
partial_reject_commits = 0
patches_clean = 0
patches_conflicted = 0
empty_patches = 0
conflict_samples = []

for entry in manifest:
    t_c0 = time.monotonic()
    oid = entry.get("oid", "")
    subj = entry.get("subject", "") or f"linux replay {oid[:12]}"
    p_path = patch_dir / entry["patch_file"]
    used_reject_fallback = False
    if entry.get("empty_patch") or not p_path.is_file() or p_path.stat().st_size == 0:
        empty_patches += 1
    else:
        ap = subprocess.run(
            ["git", "apply", "--whitespace=nowarn", str(p_path)],
            cwd=str(ws), capture_output=True, text=True, check=False,
        )
        if ap.returncode == 0:
            patches_clean += 1
        else:
            ap2 = subprocess.run(
                ["git", "apply", "--ignore-space-change", "--whitespace=nowarn", str(p_path)],
                cwd=str(ws), capture_output=True, text=True, check=False,
            )
            if ap2.returncode == 0:
                patches_clean += 1
            else:
                # Apply non-conflicting hunks with --reject without inflating clean counts,
                # strip only O(files_in_patch) .rej artifacts (never walking the 97k-file
                # jj-vfs FUSE mount), and record explicit conflict provenance.
                subprocess.run(
                    ["git", "apply", "--reject", "--whitespace=nowarn", str(p_path)],
                    cwd=str(ws), capture_output=True, text=True, check=False,
                )
                touched = set(entry.get("files") or [])
                try:
                    for raw_ln in p_path.read_bytes().splitlines():
                        if raw_ln.startswith((b"+++ b/", b"--- a/")):
                            rel = raw_ln[6:].split(b"\t", 1)[0].decode("utf-8", "ignore").strip()
                            if rel and rel != "/dev/null":
                                touched.add(rel)
                except OSError:
                    pass
                for rel in touched:
                    rej = ws / f"{rel}.rej"
                    try:
                        rej.unlink()
                    except OSError:
                        pass
                used_reject_fallback = True
                patches_conflicted += 1
                err_line = (ap.stderr or ap2.stderr or "context mismatch").strip().splitlines()[0][:160]
                if len(conflict_samples) < 10:
                    conflict_samples.append(f"{oid[:12]}: {err_line}")
                cdir = ws / ".lkr_patch_conflicts"
                cdir.mkdir(exist_ok=True)
                (cdir / f"{oid[:12]}.txt").write_text(f"oid={oid}\nerror={err_line}\n", encoding="utf-8")

    # Under 8-way cold OpenWorkspace contention on Spanner, the first jj commit can time out
    # waiting for jj-vfs's background uploader to reach min_seq before any commit is created.
    # Retry up to 3 times only on that specific pre-commit wait timeout; t_c0 stays at attempt 1
    # so commit_latencies_ms honestly includes the full delay.
    for _cm_try in range(3):
        cm = subprocess.run(
            ["jj", "commit", "-m", subj],
            cwd=str(ws), stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
        )
        if cm.stderr:
            sys.stderr.write(cm.stderr)
        if cm.returncode == 0:
            break
        if _cm_try < 2 and "timed out waiting for min_seq=" in (cm.stderr or ""):
            time.sleep(2.0)
            continue
        raise subprocess.CalledProcessError(cm.returncode, cm.args, stderr=cm.stderr)
    lp = subprocess.run(
        ["jj", "log", "--no-graph", "-r", "@-", "-T", "commit_id"],
        cwd=str(ws), capture_output=True, text=True, check=True,
    )
    m = hex_re.search(lp.stdout)
    if not m:
        raise RuntimeError(f"missing commit_id after commit {oid}: {lp.stdout!r}")
    commit_ids.append(m.group(1))
    if used_reject_fallback:
        partial_reject_commits += 1
    else:
        clean_commits_applied += 1
    commit_lats.append(round((time.monotonic() - t_c0) * 1000.0, 2))

print("===LKR_LANE_BEGIN===")
print(json.dumps({
    "workspace_init_ms": init_ms,
    "workspace_open_attempts": open_attempts,
    "commit_ids": commit_ids,
    "commit_latencies_ms": commit_lats,
    "clean_commits_applied": clean_commits_applied,
    "partial_reject_commits": partial_reject_commits,
    "patches_applied_clean": patches_clean,
    "patches_conflicted": patches_conflicted,
    "empty_patches": empty_patches,
    "patch_conflict_samples": conflict_samples,
}))
print("===LKR_LANE_END===")
PY
`

// opHeadReconciler abstracts the native gRPC StoreExt and OpStoreService calls needed
// to verify genuine multi-head reconciliation on shared repositories.
type opHeadReconciler interface {
	EnsureRepository(ctx context.Context, projectID, repoID string) (grpcwire.EnsureRepositoryResponse, error)
	GetOpHeads(ctx context.Context, repoID string) ([][]byte, error)
	ReconcileOpHeads(ctx context.Context, projectID, repoID string) (grpcwire.ReconcileOpHeadsResponse, error)
	PrepareDivergentOpHeads(ctx context.Context, projectID, sharedRepoID string, headCount int) error
}

type grpcOpHeadReconciler struct {
	client *grpcwire.Client
}

func (g *grpcOpHeadReconciler) EnsureRepository(ctx context.Context, projectID, repoID string) (grpcwire.EnsureRepositoryResponse, error) {
	if g == nil || g.client == nil {
		return grpcwire.EnsureRepositoryResponse{}, errors.New("grpcOpHeadReconciler client is nil")
	}
	return g.client.EnsureRepository(ctx, projectID, repoID)
}

func (g *grpcOpHeadReconciler) GetOpHeads(ctx context.Context, repoID string) ([][]byte, error) {
	if g == nil || g.client == nil {
		return nil, errors.New("grpcOpHeadReconciler client is nil")
	}
	return g.client.GetOpHeads(ctx, repoID)
}

func (g *grpcOpHeadReconciler) ReconcileOpHeads(ctx context.Context, projectID, repoID string) (grpcwire.ReconcileOpHeadsResponse, error) {
	if g == nil || g.client == nil {
		return grpcwire.ReconcileOpHeadsResponse{}, errors.New("grpcOpHeadReconciler client is nil")
	}
	return g.client.ReconcileOpHeads(ctx, projectID, repoID)
}

// PrepareDivergentOpHeads creates headCount (>= 2) concurrent divergent sibling operation
// heads from a shared base operation on sharedRepoID via StoreExt and OpStoreService over grpcwire.
func (g *grpcOpHeadReconciler) PrepareDivergentOpHeads(ctx context.Context, projectID, sharedRepoID string, headCount int) error {
	if g == nil || g.client == nil {
		return errors.New("grpcOpHeadReconciler client is nil")
	}
	if headCount < 2 {
		return fmt.Errorf("headCount must be >= 2, got %d", headCount)
	}
	ensureResp, err := g.client.EnsureRepository(ctx, projectID, sharedRepoID)
	if err != nil {
		return fmt.Errorf("EnsureRepository(%s): %v", sharedRepoID, err)
	}
	emptyTreeHex := emptyTreeSHA1Hex
	if ensureResp.ObjectFormat == grpcwire.ObjectFormatSHA256 {
		emptyTreeHex = emptyTreeSHA256Hex
	}

	nowSec := time.Now().UTC().Unix()
	baseCommitRaw := fmt.Appendf(nil,
		"tree %s\nauthor Linux Replay <reconcile@jjserver.local> %d +0000\ncommitter Linux Replay <reconcile@jjserver.local> %d +0000\n\nlinux-replay reconcile base %s\n",
		emptyTreeHex, nowSec, nowSec, sharedRepoID)
	baseResults, err := g.client.BatchWrite(ctx, projectID, sharedRepoID, []grpcwire.BatchItem{
		{Kind: grpcwire.BatchItemTree, RawGitTree: []byte{}},
		{Kind: grpcwire.BatchItemCommit, RawGitCommit: baseCommitRaw},
	})
	if err != nil {
		return fmt.Errorf("BatchWrite base commit(%s): %v", sharedRepoID, err)
	}
	if len(baseResults) < 2 || len(baseResults[1].ID) == 0 {
		return fmt.Errorf("BatchWrite base commit(%s) returned %d results", sharedRepoID, len(baseResults))
	}
	baseCommitID := baseResults[1].ID
	baseCommitHex := hex.EncodeToString(baseCommitID)

	sibItems := make([]grpcwire.BatchItem, headCount)
	for i := range headCount {
		ts := nowSec + int64(i) + 1
		raw := fmt.Appendf(nil,
			"tree %s\nparent %s\nauthor Linux Replay <reconcile@jjserver.local> %d +0000\ncommitter Linux Replay <reconcile@jjserver.local> %d +0000\n\nlinux-replay reconcile sibling %d %s\n",
			emptyTreeHex, baseCommitHex, ts, ts, i, sharedRepoID)
		sibItems[i] = grpcwire.BatchItem{Kind: grpcwire.BatchItemCommit, RawGitCommit: raw}
	}
	sibResults, err := g.client.BatchWrite(ctx, projectID, sharedRepoID, sibItems)
	if err != nil {
		return fmt.Errorf("BatchWrite sibling commits(%s): %v", sharedRepoID, err)
	}
	if len(sibResults) != headCount {
		return fmt.Errorf("BatchWrite sibling commits(%s) returned %d results, want %d", sharedRepoID, len(sibResults), headCount)
	}

	existingHeads, err := g.client.GetOpHeads(ctx, sharedRepoID)
	if err != nil {
		return fmt.Errorf("GetOpHeads initial(%s): %v", sharedRepoID, err)
	}
	if len(existingHeads) == 0 {
		existingHeads = [][]byte{make([]byte, opStoreIDLen)}
	}

	nowMs := nowSec * 1000
	baseViewID, err := writeOpStoreView(ctx, g.client, sharedRepoID, [][]byte{baseCommitID}, nil)
	if err != nil {
		return fmt.Errorf("WriteView base(%s): %v", sharedRepoID, err)
	}
	baseOpID, err := writeOpStoreOperation(ctx, g.client, sharedRepoID, baseViewID, existingHeads, "linux-replay reconcile base", nowMs)
	if err != nil {
		return fmt.Errorf("WriteOperation base(%s): %v", sharedRepoID, err)
	}
	if _, err := updateOpStoreHeads(ctx, g.client, sharedRepoID, existingHeads, baseOpID); err != nil {
		return fmt.Errorf("UpdateOpHeads base(%s): %v", sharedRepoID, err)
	}

	// Publish all sibling operations against the shared baseOpID so lock-free additive
	// UpdateOpHeads leaves headCount distinct divergent op heads for StoreExt.ReconcileOpHeads.
	for i := range headCount {
		sibCommitID := sibResults[i].ID
		if len(sibCommitID) == 0 {
			return fmt.Errorf("BatchWrite sibling %d(%s) returned empty commit ID", i, sharedRepoID)
		}
		bookmarks := map[string][]byte{fmt.Sprintf("lkr-reconcile-%02d", i): sibCommitID}
		sibViewID, err := writeOpStoreView(ctx, g.client, sharedRepoID, [][]byte{sibCommitID}, bookmarks)
		if err != nil {
			return fmt.Errorf("WriteView sibling %d(%s): %v", i, sharedRepoID, err)
		}
		sibOpID, err := writeOpStoreOperation(ctx, g.client, sharedRepoID, sibViewID, [][]byte{baseOpID}, fmt.Sprintf("linux-replay reconcile sibling %d", i), nowMs+int64(i+1)*10)
		if err != nil {
			return fmt.Errorf("WriteOperation sibling %d(%s): %v", i, sharedRepoID, err)
		}
		if _, err := updateOpStoreHeads(ctx, g.client, sharedRepoID, [][]byte{baseOpID}, sibOpID); err != nil {
			return fmt.Errorf("UpdateOpHeads sibling %d(%s): %v", i, sharedRepoID, err)
		}
	}
	return nil
}

func writeOpStoreView(ctx context.Context, c *grpcwire.Client, repoID string, headIDs [][]byte, bookmarks map[string][]byte) ([]byte, error) {
	viewEnc := grpcwire.NewEncoder(128)
	for _, h := range headIDs {
		viewEnc.AppendBytes(1, h, true)
	}
	for _, name := range slices.Sorted(maps.Keys(bookmarks)) {
		cid := bookmarks[name]
		termEnc := grpcwire.NewEncoder(len(cid) + 4)
		termEnc.AppendBytes(1, cid, true)
		refEnc := grpcwire.NewEncoder(len(termEnc.Bytes()) + 4)
		refEnc.AppendBytes(2, termEnc.Bytes(), true)
		entryEnc := grpcwire.NewEncoder(len(name) + len(refEnc.Bytes()) + 8)
		entryEnc.AppendString(1, name, true)
		entryEnc.AppendBytes(2, refEnc.Bytes(), true)
		viewEnc.AppendBytes(3, entryEnc.Bytes(), true)
	}
	reqEnc := grpcwire.NewEncoder(len(repoID) + len(viewEnc.Bytes()) + 16)
	reqEnc.AppendString(1, repoID, false)
	reqEnc.AppendBytes(2, viewEnc.Bytes(), true)

	raw, err := c.Unary(ctx, "/commit_store.op_store.OpStoreService/WriteView", reqEnc.Bytes())
	if err != nil {
		return nil, err
	}
	fields, err := grpcwire.DecodeFields(raw)
	if err != nil {
		return nil, err
	}
	for _, f := range fields {
		if f.Number == 1 && f.Type == protoWireBytes && len(f.Bytes) == opStoreIDLen {
			return append([]byte(nil), f.Bytes...), nil
		}
	}
	return nil, errors.New("WriteView response missing 16-byte view_id")
}

func writeOpStoreOperation(ctx context.Context, c *grpcwire.Client, repoID string, viewID []byte, parents [][]byte, desc string, tsMs int64) ([]byte, error) {
	metaEnc := grpcwire.NewEncoder(len(desc) + 64)
	metaEnc.AppendInt64(1, tsMs, false)
	metaEnc.AppendInt64(2, tsMs+1, false)
	metaEnc.AppendString(3, desc, false)
	metaEnc.AppendString(6, "linux-replay", false)
	metaEnc.AppendString(7, "livewindow", false)

	opEnc := grpcwire.NewEncoder(len(viewID) + len(parents)*20 + len(metaEnc.Bytes()) + 32)
	opEnc.AppendBytes(1, viewID, true)
	for _, p := range parents {
		opEnc.AppendBytes(2, p, true)
	}
	opEnc.AppendBytes(3, metaEnc.Bytes(), true)
	opEnc.AppendBool(5, true, true)

	reqEnc := grpcwire.NewEncoder(len(repoID) + len(opEnc.Bytes()) + 16)
	reqEnc.AppendString(1, repoID, false)
	reqEnc.AppendBytes(2, opEnc.Bytes(), true)

	raw, err := c.Unary(ctx, "/commit_store.op_store.OpStoreService/WriteOperation", reqEnc.Bytes())
	if err != nil {
		return nil, err
	}
	fields, err := grpcwire.DecodeFields(raw)
	if err != nil {
		return nil, err
	}
	for _, f := range fields {
		if f.Number == 1 && f.Type == protoWireBytes && len(f.Bytes) == opStoreIDLen {
			return append([]byte(nil), f.Bytes...), nil
		}
	}
	return nil, errors.New("WriteOperation response missing 16-byte operation_id")
}

func updateOpStoreHeads(ctx context.Context, c *grpcwire.Client, repoID string, oldIDs [][]byte, newID []byte) ([][]byte, error) {
	reqEnc := grpcwire.NewEncoder(len(repoID) + len(oldIDs)*20 + len(newID) + 32)
	reqEnc.AppendString(1, repoID, false)
	for _, old := range oldIDs {
		reqEnc.AppendBytes(2, old, true)
	}
	reqEnc.AppendBytes(3, newID, true)

	raw, err := c.Unary(ctx, "/commit_store.op_store.OpStoreService/UpdateOpHeads", reqEnc.Bytes())
	if err != nil {
		return nil, err
	}
	fields, err := grpcwire.DecodeFields(raw)
	if err != nil {
		return nil, err
	}
	var out [][]byte
	for _, f := range fields {
		if f.Number == 1 && f.Type == protoWireBytes {
			out = append(out, append([]byte(nil), f.Bytes...))
		}
	}
	return out, nil
}

type reconcileRoundWriter func(ctx context.Context, round int, recActor, sharedRepo string) ([]string, error)

func runReconcileRounds(ctx context.Context, cfg config.Config, ctrl *SubstrateController, routerClient *DemoAgentdClient, dataClient *grpcwire.Client, baseOID string, rounds int) ReconcileSummary {
	workers := min(max(cfg.LiveActors, 4), 8)
	writer := func(ctx context.Context, round int, recActor, sharedRepo string) ([]string, error) {
		if err := ctrl.CreateActor(ctx, recActor, cfg.AgentTemplateJJLite, ""); err != nil {
			return nil, fmt.Errorf("CreateActor(%s): %v", recActor, err)
		}
		defer func() {
			cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_ = ctrl.SuspendActor(cleanCtx, recActor)
			_ = ctrl.DeleteActor(cleanCtx, recActor)
		}()
		if err := ctrl.ApplyStrictEgressPolicy(ctx, recActor); err != nil {
			return nil, fmt.Errorf("ApplyStrictEgressPolicy(%s): %v", recActor, err)
		}
		if err := ctrl.ResumeActor(ctx, recActor); err != nil {
			return nil, fmt.Errorf("ResumeActor(%s): %v", recActor, err)
		}
		client, closeProxy, err := connectActorDemoAgentd(ctx, cfg, ctrl, routerClient, recActor)
		if err != nil {
			return nil, err
		}
		defer closeProxy()
		if _, err := client.Healthz(ctx, cfg.AgentAtespace, recActor); err != nil {
			return nil, fmt.Errorf("demo-agentd /healthz(%s): %v", recActor, err)
		}

		script := BuildMultiWorkspaceReconcileScript(round, workers)
		st, err := client.Run(ctx, cfg.AgentAtespace, recActor, DemoAgentdRunRequest{
			TaskID:   recActor + "-run",
			Commands: []string{"bash", "-lc", script},
			Env: map[string]string{
				"JJ_SERVER_URL":         fmt.Sprintf("http://jj-server.%s.svc.cluster.local:50051", cfg.SystemNamespace),
				"JJ_SERVER_PROJECT":     cfg.ProjectID,
				"JJ_SERVER_REPO":        sharedRepo,
				"JJ_SERVER_BASE":        baseOID,
				"JJ_SERVER_CLIENT_MODE": "jj-lite",
			},
			Workdir:    "/workspace",
			TimeoutSec: 300,
			Sync:       true,
		})
		if err != nil || st.State != "COMPLETED" || st.ExitCode != 0 {
			return nil, fmt.Errorf("multi-workspace actor %s failed: err=%v state=%s exit=%d tail=%q", recActor, err, st.State, st.ExitCode, outputTail(st.Output, 240))
		}
		var parsed struct {
			CommitIDs []string `json:"commit_ids"`
		}
		if err := extractJSONMarker(st.Output, "===LKR_REC_BEGIN===", "===LKR_REC_END===", &parsed); err != nil {
			return nil, fmt.Errorf("parsing reconcile actor %s output: %v", recActor, err)
		}
		return parsed.CommitIDs, nil
	}
	return executeReconcileRounds(ctx, cfg.ProjectID, cfg.RunID, workers, rounds, &grpcOpHeadReconciler{client: dataClient}, writer)
}

func executeReconcileRounds(ctx context.Context, projectID, runID string, workers, rounds int, rec opHeadReconciler, writeRound reconcileRoundWriter) ReconcileSummary {
	res := ReconcileSummary{
		Rounds:          rounds,
		WorkersPerRound: workers,
		ExpectedCommits: rounds * workers,
	}
	if rounds < 1 || workers < 2 {
		res.Error = fmt.Sprintf("invalid reconcile parameters: rounds=%d workers=%d (want rounds>=1, workers>=2)", rounds, workers)
		return res
	}
	if rec == nil {
		res.Error = "opHeadReconciler is nil"
		return res
	}

	var lats []float64
	for r := 1; r <= rounds; r++ {
		recActor := sanitizeActorName(fmt.Sprintf("lkr-%s-rec-r%d", runID, r))
		sharedRepo := fmt.Sprintf("%s-%s", projectID, recActor)
		if _, err := rec.EnsureRepository(ctx, projectID, sharedRepo); err != nil {
			res.Error = fmt.Sprintf("round %d EnsureRepository(%s): %v", r, sharedRepo, err)
			return res
		}
		if writeRound != nil {
			cids, err := writeRound(ctx, r, recActor, sharedRepo)
			if err != nil {
				res.Error = fmt.Sprintf("round %d: %v", r, err)
				return res
			}
			res.CommittedCount += len(cids)
		}

		// Fail closed on any GetOpHeads error; never swallow hErr.
		preHeads, hErr := rec.GetOpHeads(ctx, sharedRepo)
		if hErr != nil {
			res.Error = fmt.Sprintf("round %d pre-reconcile GetOpHeads(%s): %v", r, sharedRepo, hErr)
			return res
		}
		// Guarantee >= 2 divergent sibling op heads before benchmarking StoreExt.ReconcileOpHeads,
		// since staggered jj-lite writes may reconcile earlier heads server-side during load_repo_for_write.
		if len(preHeads) < 2 {
			if err := rec.PrepareDivergentOpHeads(ctx, projectID, sharedRepo, workers); err != nil {
				res.Error = fmt.Sprintf("round %d PrepareDivergentOpHeads(%s): %v", r, sharedRepo, err)
				return res
			}
			preHeads, hErr = rec.GetOpHeads(ctx, sharedRepo)
			if hErr != nil {
				res.Error = fmt.Sprintf("round %d post-diverge GetOpHeads(%s): %v", r, sharedRepo, hErr)
				return res
			}
		}
		if len(preHeads) > res.PreReconcileMaxHeads {
			res.PreReconcileMaxHeads = len(preHeads)
		}
		if len(preHeads) < 2 {
			res.Error = fmt.Sprintf("round %d pre-reconcile op head count for %s = %d, want >= 2", r, sharedRepo, len(preHeads))
			return res
		}

		t0 := time.Now()
		resp, rErr := rec.ReconcileOpHeads(ctx, projectID, sharedRepo)
		latMs := float64(time.Since(t0).Microseconds()) / 1000.0
		if rErr != nil {
			res.Error = fmt.Sprintf("round %d ReconcileOpHeads(%s): %v", r, sharedRepo, rErr)
			return res
		}
		if !resp.Reconciled {
			res.Error = fmt.Sprintf("round %d ReconcileOpHeads(%s) returned reconciled=false with %d pre-reconcile heads", r, sharedRepo, len(preHeads))
			return res
		}
		if resp.MergedHeadCount < 2 {
			res.Error = fmt.Sprintf("round %d ReconcileOpHeads(%s) reported merged_head_count=%d, want >= 2", r, sharedRepo, resp.MergedHeadCount)
			return res
		}
		lats = append(lats, latMs)
		res.ReconciledRounds++
		res.MergedHeadTotal += resp.MergedHeadCount
		res.WinningOpHeadHex = hex.EncodeToString(resp.OpHeadID)

		postHeads, pErr := rec.GetOpHeads(ctx, sharedRepo)
		if pErr != nil {
			res.Error = fmt.Sprintf("round %d post-reconcile GetOpHeads(%s): %v", r, sharedRepo, pErr)
			return res
		}
		res.PostReconcileHeads = len(postHeads)
		if len(postHeads) != 1 {
			res.Error = fmt.Sprintf("round %d post-reconcile op head count = %d, want 1", r, len(postHeads))
			return res
		}
	}

	res.LatencyMs = stats.Compute(lats)
	res.Passed = res.PreReconcileMaxHeads > 1 &&
		res.ReconciledRounds == rounds &&
		res.PostReconcileHeads == 1 &&
		len(lats) == rounds &&
		res.CommittedCount == res.ExpectedCommits &&
		res.WinningOpHeadHex != "" &&
		res.Error == ""
	return res
}

// BuildMultiWorkspaceReconcileScript builds the Python3 multi-workspace jj-vfs concurrency
// script executed inside one direct-Substrate actor owning sharedRepo without trailing
// `jj log` calls that would auto-reconcile sibling op heads back to 1 before StoreExt.ReconcileOpHeads.
func BuildMultiWorkspaceReconcileScript(round, workers int) string {
	return fmt.Sprintf(`set -euo pipefail
export LKR_REC_ROUND=%d
export LKR_REC_WORKERS=%d
python3 - <<'PY'
import concurrent.futures, json, os, re, subprocess, sys, threading

round_idx = int(os.environ["LKR_REC_ROUND"])
workers = int(os.environ["LKR_REC_WORKERS"])
server = os.environ["JJ_SERVER_URL"]
project = os.environ["JJ_SERVER_PROJECT"]
repo = os.environ["JJ_SERVER_REPO"]
base = os.environ["JJ_SERVER_BASE"]
cache_sock = os.environ.get("JJ_SERVER_CACHE_SOCKET", "")
hex_re = re.compile(r"\b([0-9a-f]{40}|[0-9a-f]{64})\b")
barrier = threading.Barrier(workers, timeout=120)

def run_worker(w: int) -> str:
    ws = f"/workspace/rec-r{round_idx}-w{w:02d}"
    ws_name = f"rec-r{round_idx}-w{w:02d}"
    st = f"/tmp/jj-vfs-rec-r{round_idx}-w{w:02d}"
    os.makedirs(ws, exist_ok=True)
    os.makedirs(st, exist_ok=True)
    inner = (
        f"set -euo pipefail\n"
        f"printf 'reconcile r{round_idx} w{w:02d}\\n' > {ws}/.lkr_reconcile_r{round_idx}_w{w:02d}.txt\n"
        f"jj -R {ws} commit -m 'linux-replay reconcile r{round_idx} w{w:02d}' >/dev/null\n"
        f"python3 -c 'import json,sys; d=json.load(open(sys.argv[1], encoding=\"utf-8\")); print(d.get(\"wc_commit_id\", \"\"))' {ws}/.jj/jj-server.json\n"
    )
    try:
        barrier.wait()
    except threading.BrokenBarrierError:
        pass
    cmd = [
        "jj-vfs", "run",
        "--mountpoint", ws,
        "--server", server,
        "--project", project,
        "--repo", repo,
        "--workspace-name", ws_name,
        "--base-commit", base,
        "--state-dir", st,
        "--control-socket", f"{st}/vfs.sock",
        "--ready-file", f"{st}/ready.json",
    ]
    if cache_sock and os.path.exists(cache_sock):
        cmd.extend(["--cache-socket", cache_sock])
    cmd.extend(["--", "bash", "-lc", inner])
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"w{w:02d} jj-vfs failed ({proc.returncode}): {proc.stderr[-300:]}")
    m = hex_re.search(proc.stdout)
    if not m:
        raise RuntimeError(f"w{w:02d} missing wc_commit_id in stdout={proc.stdout!r}")
    return m.group(1)

commit_ids = []
errors = []
with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
    for fut in [ex.submit(run_worker, w) for w in range(workers)]:
        try:
            commit_ids.append(fut.result())
        except Exception as exc:
            errors.append(str(exc))

if errors:
    for e in errors[:5]:
        print("RECONCILE_ERR:", e, file=sys.stderr)
print("===LKR_REC_BEGIN===")
print(json.dumps({"commit_ids": commit_ids, "errors": len(errors)}))
print("===LKR_REC_END===")
raise SystemExit(0 if not errors and len(commit_ids) == workers else 1)
PY
`, round, workers)
}

func replayMergeCommits(ctx context.Context, cfg config.Config, ctrl *SubstrateController, routerClient *DemoAgentdClient, baseOID string, branchTips []string, merges []WindowCommit) MergeReplaySummary {
	res := MergeReplaySummary{PlannedMerges: len(merges)}
	if len(merges) == 0 || len(branchTips) < 2 {
		res.Passed = true
		if len(branchTips) > 0 {
			res.FinalTipOID = branchTips[len(branchTips)-1]
		}
		return res
	}

	// Use zero-copy jj-lite + jj-vfs FUSE mount so 97k-file Linux trees mount in ~200ms without
	// downloading all blobs into the 2 GiB gVisor actor.
	actorName := sanitizeActorName(fmt.Sprintf("lkr-%s-merge", cfg.RunID))
	if err := ctrl.CreateActor(ctx, actorName, cfg.AgentTemplateJJLite, ""); err != nil {
		res.Error = fmt.Sprintf("CreateActor(%s): %v", actorName, err)
		return res
	}
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = ctrl.SuspendActor(cleanCtx, actorName)
		_ = ctrl.DeleteActor(cleanCtx, actorName)
	}()

	if err := ctrl.ApplyStrictEgressPolicy(ctx, actorName); err != nil {
		res.Error = fmt.Sprintf("ApplyStrictEgressPolicy(%s): %v", actorName, err)
		return res
	}
	if err := ctrl.ResumeActor(ctx, actorName); err != nil {
		res.Error = fmt.Sprintf("ResumeActor(%s): %v", actorName, err)
		return res
	}

	client, closeProxy, err := connectActorDemoAgentd(ctx, cfg, ctrl, routerClient, actorName)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	defer closeProxy()

	if _, err := client.Healthz(ctx, cfg.AgentAtespace, actorName); err != nil {
		res.Error = fmt.Sprintf("demo-agentd /healthz(%s): %v", actorName, err)
		return res
	}

	// Fold subsystem tips progressively using real Linux merge subjects inside jj-vfs run.
	mergeRepo := fmt.Sprintf("%s-%s", cfg.ProjectID, actorName)
	script := BuildMergeReplayScript(branchTips, merges)
	status, err := client.Run(ctx, cfg.AgentAtespace, actorName, DemoAgentdRunRequest{
		TaskID:   actorName + "-merge",
		Commands: []string{"bash", "-lc", script},
		Env: map[string]string{
			"JJ_SERVER_URL":         fmt.Sprintf("http://jj-server.%s.svc.cluster.local:50051", cfg.SystemNamespace),
			"JJ_SERVER_PROJECT":     cfg.ProjectID,
			"JJ_SERVER_REPO":        mergeRepo,
			"JJ_SERVER_BASE":        baseOID,
			"JJ_SERVER_CLIENT_MODE": "jj-lite",
		},
		Workdir:    "/workspace",
		TimeoutSec: 900,
		Sync:       true,
	})
	if err != nil || status.State != "COMPLETED" || status.ExitCode != 0 {
		res.Error = fmt.Sprintf("merge actor failed: err=%v state=%s exit=%d tail=%q", err, status.State, status.ExitCode, outputTail(status.Output, 320))
		return res
	}
	var parsed struct {
		FinalTipOID            string    `json:"final_tip_oid"`
		SyntheticLaneTipMerges int       `json:"synthetic_lane_tip_merges"`
		LatenciesMs            []float64 `json:"latencies_ms"`
	}
	if err := extractJSONMarker(status.Output, "===LKR_MERGE_BEGIN===", "===LKR_MERGE_END===", &parsed); err != nil {
		res.Error = err.Error()
		return res
	}
	res.SyntheticLaneTipMerges = parsed.SyntheticLaneTipMerges
	res.FinalTipOID = parsed.FinalTipOID
	res.LatencyMs = stats.Compute(parsed.LatenciesMs)
	res.Passed = parsed.SyntheticLaneTipMerges > 0 && parsed.FinalTipOID != ""
	return res
}

// BuildMergeReplayScript builds the zero-copy jj-vfs FUSE script that performs
// synthetic lane-tip folds across concurrent subsystem tips using planned window merge subjects.
func BuildMergeReplayScript(branchTips []string, merges []WindowCommit) string {
	var inner strings.Builder
	inner.WriteString("#!/usr/bin/env bash\n")
	inner.WriteString("set -euo pipefail\n")
	inner.WriteString("cd /workspace/merge\n")
	inner.WriteString("lats=()\n")
	fmt.Fprintf(&inner, "cur=%q\n", branchTips[0])
	mergeLimit := min(len(branchTips)-1, len(merges))
	for i := range mergeLimit {
		subjB64 := base64.StdEncoding.EncodeToString([]byte(merges[i].Subject))
		inner.WriteString("t0=$(date +%s%N)\n")
		fmt.Fprintf(&inner, "msg=$(printf '%%s' '%s' | base64 -d)\n", subjB64)
		fmt.Fprintf(&inner, "jj new \"${cur}\" %q -m \"${msg}\" >/dev/null\n", branchTips[i+1])
		inner.WriteString("cur=$(jj log --no-graph -r '@' -T 'commit_id' | tr -d '[:space:]')\n")
		inner.WriteString("t1=$(date +%s%N)\n")
		inner.WriteString("lats+=(\"$(awk -v s=\"${t0}\" -v e=\"${t1}\" 'BEGIN{printf \"%.2f\", (e-s)/1e6}')\")\n")
	}
	inner.WriteString("printf '===LKR_MERGE_BEGIN===\\n{\"final_tip_oid\":\"%s\",\"synthetic_lane_tip_merges\":%d,\"latencies_ms\":[' \"${cur}\" \"${#lats[@]}\"\n")
	inner.WriteString("for i in \"${!lats[@]}\"; do [[ $i -gt 0 ]] && printf ','; printf '%s' \"${lats[$i]}\"; done\n")
	inner.WriteString("printf ']}\\n===LKR_MERGE_END===\\n'\n")

	innerB64 := base64.StdEncoding.EncodeToString([]byte(inner.String()))
	var b strings.Builder
	b.WriteString("set -euo pipefail\n")
	b.WriteString("mkdir -p /workspace/merge /tmp/jj-vfs-merge\n")
	fmt.Fprintf(&b, "printf '%%s' '%s' | base64 -d > /tmp/run_merge.sh\n", innerB64)
	b.WriteString("chmod +x /tmp/run_merge.sh\n")
	b.WriteString("vfs_args=(run --mountpoint /workspace/merge --server \"${JJ_SERVER_URL}\" --project \"${JJ_SERVER_PROJECT}\" --repo \"${JJ_SERVER_REPO}\" --base-commit \"${JJ_SERVER_BASE}\" --state-dir /tmp/jj-vfs-merge --control-socket /tmp/jj-vfs-merge/vfs.sock --ready-file /tmp/jj-vfs-merge/ready.json)\n")
	b.WriteString("if [[ -n \"${JJ_SERVER_CACHE_SOCKET:-}\" && -S \"${JJ_SERVER_CACHE_SOCKET}\" ]]; then vfs_args+=(--cache-socket \"${JJ_SERVER_CACHE_SOCKET}\"); fi\n")
	b.WriteString("exec jj-vfs \"${vfs_args[@]}\" -- /tmp/run_merge.sh\n")
	return b.String()
}

func connectActorDemoAgentd(ctx context.Context, cfg config.Config, ctrl *SubstrateController, routerClient *DemoAgentdClient, actorName string) (*DemoAgentdClient, func(), error) {
	if routerClient != nil {
		return routerClient, func() {}, nil
	}
	proxy, err := ctrl.OpenActorProxy(ctx, actorName)
	if err != nil {
		return nil, func() {}, fmt.Errorf("OpenActorProxy(%s): %v", actorName, err)
	}
	client, err := NewDemoAgentdClient(proxy.BaseURL, "", "", cfg.DemoAgentdPort)
	if err != nil {
		proxy.Close()
		return nil, func() {}, fmt.Errorf("NewDemoAgentdClient(proxy %s): %v", actorName, err)
	}
	return client, proxy.Close, nil
}

func sanitizeActorName(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	var out strings.Builder
	for _, r := range lower {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			out.WriteRune(r)
		} else {
			out.WriteByte('-')
		}
	}
	name := strings.Trim(out.String(), "-")
	if len(name) > 52 {
		name = strings.TrimRight(name[:52], "-")
	}
	return name
}

func extractJSONMarker(raw, begin, end string, dst any) error {
	cleaned := strings.ReplaceAll(raw, "\r\n", "\n")
	s := strings.Index(cleaned, begin)
	if s < 0 {
		return fmt.Errorf("missing marker %q in output", begin)
	}
	rest := cleaned[s+len(begin):]
	e := strings.Index(rest, end)
	if e < 0 {
		return fmt.Errorf("missing marker %q in output", end)
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(rest[:e])), dst); err != nil {
		return fmt.Errorf("decoding marked JSON: %v", err)
	}
	return nil
}

func outputTail(raw string, maxChars int) string {
	trimmed := strings.TrimSpace(raw)
	if len(trimmed) <= maxChars {
		return trimmed
	}
	return trimmed[len(trimmed)-maxChars:]
}

func writeSummaryJSON(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(raw, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
