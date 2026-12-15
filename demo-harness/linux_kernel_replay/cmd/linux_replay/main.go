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

// The linux_replay command executes the zero-mocks full upstream torvalds/linux
// Git history replay (~1.51M commits), concurrent direct-Substrate release-window
// replay, Stage 3 scale verification (Spanner Graph vs PostgreSQL), and
// deterministic REPORT.md generation.
//
// Usage:
//
//	linux_replay --dry-run [flags]
//	linux_replay --mode=full --backend=spanner-graph --allow-live [flags]
//	linux_replay --mode=report-only --out-dir DIR --report-out REPORT.md
//	linux_replay --mode=swarm-multiway-merge-test --repo-dir DIR --swarm-plan-only --out-dir DIR
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/gitwalk"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/grpcwire"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/ingest"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/livewindow"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/report"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/swarmmerge"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/verify"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	ok, err := runMain(ctx, os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "linux_replay: %v\n", err)
		os.Exit(2)
	}
	if !ok {
		os.Exit(1)
	}
}

func runMain(ctx context.Context, args []string) (bool, error) {
	cfg := config.DefaultConfig(os.Getenv)
	fs := flag.NewFlagSet("linux_replay", flag.ContinueOnError)
	cfg.BindFlags(fs)
	if err := fs.Parse(args); err != nil {
		return false, err
	}
	if err := cfg.Validate(); err != nil {
		return false, err
	}

	if cfg.DryRun {
		return runDryRun(ctx, cfg)
	}
	if cfg.SwarmPlanOnly {
		return runSwarmPlanOnly(ctx, cfg)
	}
	if cfg.Mode == config.ModeReportOnly {
		return runReportOnly(cfg)
	}
	if cfg.Mode == config.ModeSwarmMultiwayMergeTest {
		if err := swarmmerge.ValidateRepoDir(ctx, cfg.GitBin, cfg.RepoDir); err != nil {
			return false, err
		}
	}

	tokSrc := buildTokenSource(cfg)
	poolSize := min(max(cfg.Workers/6, 4), 16)
	dataClient, err := grpcwire.NewClient(grpcwire.ClientOptions{
		BaseURL:     cfg.ServerAddr,
		PoolSize:    poolSize,
		MaxRetries:  10,
		BaseBackoff: 200 * time.Millisecond,
		CallTimeout: 180 * time.Second,
		TokenSource: tokSrc,
	})
	if err != nil {
		return false, fmt.Errorf("creating data gRPC client: %v", err)
	}
	defer dataClient.Close()

	adminClient, err := grpcwire.NewClient(grpcwire.ClientOptions{
		BaseURL:     cfg.AdminServer,
		PoolSize:    2,
		MaxRetries:  4,
		BaseBackoff: 200 * time.Millisecond,
		CallTimeout: 60 * time.Second,
		TokenSource: tokSrc,
	})
	if err != nil {
		return false, fmt.Errorf("creating admin gRPC client: %v", err)
	}
	defer adminClient.Close()

	allOK := true
	switch cfg.Mode {
	case config.ModeFull:
		ingSum, err := ingest.Run(ctx, cfg, dataClient, adminClient)
		if err != nil || !ingSum.Passed {
			return false, err
		}
		if cfg.LiveWindowCommits > 0 {
			lwSum, err := livewindow.Run(ctx, cfg, dataClient)
			if err != nil || !lwSum.Passed {
				allOK = false
				if err != nil {
					return false, err
				}
			}
		}
		vSum, err := verify.Run(ctx, cfg, dataClient)
		if err != nil || !vSum.Passed {
			allOK = false
			if err != nil {
				return false, err
			}
		}
	case config.ModeIngest:
		ingSum, err := ingest.Run(ctx, cfg, dataClient, adminClient)
		if err != nil {
			return false, err
		}
		allOK = ingSum.Passed
	case config.ModeLiveWindow:
		lwSum, err := livewindow.Run(ctx, cfg, dataClient)
		if err != nil {
			return false, err
		}
		allOK = lwSum.Passed
	case config.ModeVerify:
		vSum, err := verify.Run(ctx, cfg, dataClient)
		if err != nil {
			return false, err
		}
		allOK = vSum.Passed
	case config.ModeSwarmMultiwayMergeTest:
		var metaClient *grpcwire.Client
		if strings.TrimSpace(cfg.MetaServer) != "" {
			mc, mErr := grpcwire.NewClient(grpcwire.ClientOptions{
				BaseURL:     cfg.MetaServer,
				PoolSize:    2,
				MaxRetries:  4,
				BaseBackoff: 200 * time.Millisecond,
				CallTimeout: 60 * time.Second,
				TokenSource: tokSrc,
			})
			if mErr != nil {
				return false, fmt.Errorf("creating jj-meta gRPC client: %v", mErr)
			}
			defer mc.Close()
			metaClient = mc
		}
		swSum, err := swarmmerge.Run(ctx, cfg, dataClient, metaClient)
		if err != nil {
			return false, err
		}
		return swSum.Passed, nil
	}

	if cfg.ReportOut != "" {
		if _, err := runReportOnly(cfg); err != nil {
			return false, err
		}
	}
	return allOK, nil
}

type swarmDryRunPlan struct {
	Categories                int      `json:"categories"`
	SelectedCategories        []string `json:"selected_categories"`
	MergeArity                int      `json:"merge_arity"`
	MaxReductionRounds        int      `json:"max_reduction_rounds"`
	RebaseTurbulencePct       int      `json:"rebase_turbulence_pct"`
	AgentMode                 string   `json:"agent_mode"`
	ConflictVerify            string   `json:"conflict_verify"`
	MaxPullsPerLane           int      `json:"max_pulls_per_lane"`
	SkipClosureUpload         bool     `json:"skip_closure_upload"`
	BrokerURL                 string   `json:"broker_url"`
	MarinaLauncherURL         string   `json:"marina_launcher_url"`
	AgentTemplateAgy          string   `json:"agent_template_agy"`
	MetaServer                string   `json:"meta_server"`
	DirectGeminiHost          string   `json:"direct_gemini_host"`
	DirectGeminiPort          int      `json:"direct_gemini_port"`
	GeminiAPIKeyCredentialURI string   `json:"gemini_api_key_credential_uri,omitempty"`
	SwarmAgentModel           string   `json:"swarm_agent_model,omitempty"`
	SwarmAgentWorkspace       string   `json:"swarm_agent_workspace,omitempty"`
	SwarmFilesPerSession      int      `json:"swarm_files_per_session,omitempty"`
	SwarmSessionParallelism   int      `json:"swarm_session_parallelism,omitempty"`
	SwarmAgentTimeoutSec      int      `json:"swarm_agent_timeout_sec,omitempty"`
	SwarmVFSMemCacheBytes     int64    `json:"swarm_vfs_mem_cache_bytes,omitempty"`
	SwarmVFSTTLSec            int      `json:"swarm_vfs_ttl_sec"`
	RequireTruthParity        bool     `json:"require_truth_parity"`
}

// swarmPlanOnlyOutput is the stdout summary of --swarm-plan-only.
type swarmPlanOnlyOutput struct {
	PlanPath             string         `json:"plan_path"`
	SinceRef             string         `json:"since_ref"`
	EndRef               string         `json:"end_ref"`
	SinceOID             string         `json:"since_oid"`
	EndOID               string         `json:"end_oid"`
	PullsTotal           int            `json:"pulls_total"`
	PullsIncluded        int            `json:"pulls_included"`
	PullsExcluded        int            `json:"pulls_excluded"`
	PullsDroppedByCap    int            `json:"pulls_dropped_by_lane_cap"`
	CommitsIncluded      int            `json:"commits_included"`
	CommitsExcluded      int            `json:"commits_excluded"`
	DirectCommitsSkipped int            `json:"direct_commits_skipped"`
	PullsLinusConflicted int            `json:"pulls_linus_conflicted"`
	OctopusPulls         int            `json:"octopus_pulls"`
	PullsPerLane         map[string]int `json:"pulls_per_lane"`
	RenameMapEntries     int            `json:"rename_map_entries"`
	ClosureOIDs          int            `json:"closure_oids"`
	ClosureDepthBoundHit bool           `json:"closure_depth_bound_hit"`
	ExtractWallSeconds   float64        `json:"extract_wall_seconds"`
}

// runSwarmPlanOnly extracts the swarm plan from --repo-dir and writes swarm_plan.json; it contacts no service.
func runSwarmPlanOnly(ctx context.Context, cfg config.Config) (bool, error) {
	started := time.Now()
	plan, planPath, err := swarmmerge.ExtractAndWritePlan(ctx, cfg)
	if err != nil {
		return false, err
	}
	out := swarmPlanOnlyOutput{
		PlanPath:             planPath,
		SinceRef:             plan.SinceRef,
		EndRef:               plan.EndRef,
		SinceOID:             plan.SinceOID,
		EndOID:               plan.EndOID,
		PullsTotal:           plan.PullsTotal,
		PullsIncluded:        plan.PullsIncluded,
		PullsExcluded:        plan.PullsExcluded,
		PullsDroppedByCap:    plan.PullsDroppedByCap,
		CommitsIncluded:      plan.CommitsIncluded,
		CommitsExcluded:      plan.CommitsExcluded,
		DirectCommitsSkipped: plan.DirectCommitsSkipped,
		PullsLinusConflicted: plan.PullsLinusConflicted,
		OctopusPulls:         plan.OctopusPulls,
		PullsPerLane:         make(map[string]int, len(plan.Lanes)),
		RenameMapEntries:     len(plan.RenameMap),
		ClosureOIDs:          len(plan.ClosureOIDs),
		ClosureDepthBoundHit: plan.ClosureDepthBoundHit,
		ExtractWallSeconds:   float64(time.Since(started).Milliseconds()) / 1000.0,
	}
	for _, lane := range plan.Lanes {
		out.PullsPerLane[lane.Category] = len(lane.Pulls)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		return false, err
	}
	return true, nil
}

type dryRunPlan struct {
	Mode               string            `json:"mode"`
	Backend            string            `json:"backend"`
	ObjectsScope       string            `json:"objects_scope"`
	RunID              string            `json:"run_id"`
	RepoDir            string            `json:"repo_dir"`
	RepoDirExists      bool              `json:"repo_dir_exists"`
	RepoDirValidGit    bool              `json:"repo_dir_valid_git"`
	RevRange           string            `json:"rev_range"`
	ServerAddr         string            `json:"server"`
	AdminServer        string            `json:"admin_server"`
	ProjectID          string            `json:"project"`
	RepoID             string            `json:"repo"`
	Workers            int               `json:"workers"`
	BatchSize          int               `json:"batch_size"`
	MaxBatchBytes      int64             `json:"max_batch_bytes"`
	ChunkThreshold     int64             `json:"chunk_threshold_bytes"`
	LiveWindowCommits  int               `json:"live_window_commits"`
	LiveActors         int               `json:"live_actors"`
	SubstrateRouterURL string            `json:"substrate_router_url"`
	DemoAgentdPort     int               `json:"demo_agentd_port"`
	OutDir             string            `json:"out_dir"`
	BackendOutDir      string            `json:"backend_out_dir"`
	Swarm              *swarmDryRunPlan  `json:"swarm,omitempty"`
	Stages             []string          `json:"stages"`
	Tools              map[string]string `json:"tools"`
}

func runDryRun(ctx context.Context, cfg config.Config) (bool, error) {
	tools := make(map[string]string, 3)
	for label, bin := range map[string]string{
		"git":         cfg.GitBin,
		"kubectl":     cfg.KubectlBin,
		"kubectl-ate": cfg.KubectlAteBin,
	} {
		if p, err := exec.LookPath(bin); err == nil {
			tools[label] = p
		} else {
			tools[label] = "not found on PATH"
		}
	}
	_, repoStatErr := os.Stat(cfg.RepoDir)
	repoValidGit := swarmmerge.ValidateRepoDir(ctx, cfg.GitBin, cfg.RepoDir) == nil

	stages := []string{
		"Stage 1: Full upstream torvalds/linux Git history walk + sharded 20-byte OID dedup + >4 MiB chunked uploads + StoreExt.BatchWrite (raw_git_tree/raw_git_commit) + 25k-commit telemetry",
		"Stage 2: Trailing real Linux release-window subsystem replay via concurrent direct-Substrate actors + demo-agentd :8090 (atenet-router mTLS when a PodCertificate bundle is mounted, else kubectl-ate proxy actor; zero AX) + multi-head ReconcileOpHeads + merge replay",
		"Stage 3: Byte-exact SHA-1 OID parity (incl. largest octopus merge), in-server /graph/* ISO GQL vs Recursive SQL (n=15, SHA-256 ID-set parity), real jj-vfs FUSE UX (n=5) + 24 MB blob cold read, and zero-AX direct-Substrate audit",
		"Stage 4: Deterministic side-by-side REPORT.md generation strictly from persisted raw live JSONs",
	}

	var swarmPlan *swarmDryRunPlan
	if cfg.Mode == config.ModeSwarmMultiwayMergeTest {
		cats, err := swarmmerge.CategoriesForCount(cfg.Categories)
		if err != nil {
			return false, err
		}
		catNames := make([]string, len(cats))
		tips := make([]swarmmerge.LaneTip, len(cats))
		for i, c := range cats {
			catNames[i] = c.Name
			tips[i] = swarmmerge.LaneTip{Category: c.Name}
		}
		red, err := swarmmerge.BuildReductionPlan(tips, cfg.MergeArity)
		if err != nil {
			return false, err
		}
		swarmPlan = &swarmDryRunPlan{
			Categories:                cfg.Categories,
			SelectedCategories:        catNames,
			MergeArity:                cfg.MergeArity,
			MaxReductionRounds:        red.TotalRounds,
			RebaseTurbulencePct:       cfg.RebaseTurbulencePct,
			AgentMode:                 cfg.AgentMode,
			ConflictVerify:            cfg.ConflictVerify,
			MaxPullsPerLane:           cfg.SwarmMaxPullsPerLane,
			SkipClosureUpload:         cfg.SwarmSkipClosureUpload,
			BrokerURL:                 cfg.BrokerURL,
			MarinaLauncherURL:         cfg.MarinaLauncherURL,
			AgentTemplateAgy:          cfg.AgentTemplateAgy,
			MetaServer:                cfg.MetaServer,
			DirectGeminiHost:          cfg.DirectGeminiHost,
			DirectGeminiPort:          cfg.DirectGeminiPort,
			GeminiAPIKeyCredentialURI: cfg.GeminiAPIKeyCredentialURI,
			SwarmAgentModel:           cfg.EffectiveSwarmAgentModel(),
			SwarmAgentWorkspace:       cfg.EffectiveSwarmAgentWorkspace(),
			SwarmFilesPerSession:      cfg.SwarmFilesPerSession,
			SwarmSessionParallelism:   cfg.SwarmSessionParallelism,
			SwarmAgentTimeoutSec:      cfg.SwarmAgentTimeoutSec,
			SwarmVFSMemCacheBytes:     cfg.SwarmVFSMemCacheBytes,
			SwarmVFSTTLSec:            cfg.SwarmVFSTTLSec,
			RequireTruthParity:        cfg.RequireTruthParity,
		}
		stages = []string{
			fmt.Sprintf("Swarm stage 1: validate --repo-dir (%s), enumerate the pull merges on the first-parent chain of the merge window, drop pulls whose branch contains window mainline, and assign the rest to at most %d category lanes", cfg.RepoDir, cfg.Categories),
			fmt.Sprintf("Swarm stage 2: upload the trees and blobs of the commits that the merges read (skip_closure_upload=%t), then replay every lane with `jj-lite new <current> <tips...>` in agent mode %s, with %d%% of lanes rebasing mid-flight onto another finished lane", cfg.SwarmSkipClosureUpload, cfg.AgentMode, cfg.RebaseTurbulencePct),
			fmt.Sprintf("Swarm stage 3: at each lane end and each K-ary merge node (arity=%d, at most %d rounds) mount the conflicted commit through jj-vfs, count conflict markers and .jjconflict-* entries, resolve with agent sessions, run --conflict-verify=%s verification, then multi-head StoreExt.ReconcileOpHeads and jj-meta lineage", cfg.MergeArity, red.TotalRounds, cfg.ConflictVerify),
			"Swarm stage 4: compare the verifiable conflicted files with the end of the window and write swarm_plan.json, swarm_multiway_merge_summary.json, and SWARM_MERGE_REPORT.md",
		}
	}

	plan := dryRunPlan{
		Mode:               cfg.Mode,
		Backend:            cfg.Backend,
		ObjectsScope:       cfg.ObjectsScope,
		RunID:              cfg.RunID,
		RepoDir:            cfg.RepoDir,
		RepoDirExists:      repoStatErr == nil,
		RepoDirValidGit:    repoValidGit,
		RevRange:           gitwalk.RevRange(cfg.SinceRef, cfg.EndRef),
		ServerAddr:         cfg.ServerAddr,
		AdminServer:        cfg.AdminServer,
		ProjectID:          cfg.ProjectID,
		RepoID:             cfg.RepoID,
		Workers:            cfg.Workers,
		BatchSize:          cfg.BatchSize,
		MaxBatchBytes:      cfg.MaxBatchBytes,
		ChunkThreshold:     cfg.ChunkThreshold,
		LiveWindowCommits:  cfg.LiveWindowCommits,
		LiveActors:         cfg.LiveActors,
		SubstrateRouterURL: cfg.SubstrateRouterURL,
		DemoAgentdPort:     cfg.DemoAgentdPort,
		OutDir:             cfg.OutDir,
		BackendOutDir:      cfg.BackendOutDir(cfg.Backend),
		Swarm:              swarmPlan,
		Stages:             stages,
		Tools:              tools,
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(plan); err != nil {
		return false, err
	}
	return true, nil
}

func runReportOnly(cfg config.Config) (bool, error) {
	spDir := strings.TrimSpace(cfg.SpannerJSONDir)
	if spDir == "" {
		spDir = cfg.BackendOutDir(config.BackendSpannerGraph)
	}
	pgDir := strings.TrimSpace(cfg.PostgresJSONDir)
	if pgDir == "" {
		pgDir = cfg.BackendOutDir(config.BackendPostgres)
	}

	var spBundle, pgBundle *report.BackendBundle
	if b, err := report.LoadBackendBundle(config.BackendSpannerGraph, spDir); err == nil {
		spBundle = b
	}
	if b, err := report.LoadBackendBundle(config.BackendPostgres, pgDir); err == nil {
		pgBundle = b
	}
	if spBundle == nil && pgBundle == nil {
		return false, fmt.Errorf("no live replay JSON summaries found under %q or %q", spDir, pgDir)
	}

	md := report.RenderMarkdown(spBundle, pgBundle)
	if cfg.ReportOut != "" {
		if err := os.MkdirAll(filepath.Dir(cfg.ReportOut), 0o755); err != nil {
			return false, fmt.Errorf("creating report parent dir: %v", err)
		}
		if err := os.WriteFile(cfg.ReportOut, []byte(md), 0o644); err != nil {
			return false, fmt.Errorf("writing %q: %v", cfg.ReportOut, err)
		}
	} else {
		if _, err := os.Stdout.WriteString(md); err != nil {
			return false, err
		}
	}
	passed := (spBundle == nil || spBundle.Passed()) && (pgBundle == nil || pgBundle.Passed())
	return passed, nil
}

func buildTokenSource(cfg config.Config) grpcwire.TokenSource {
	if strings.TrimSpace(cfg.BearerToken) != "" {
		return grpcwire.StaticToken(cfg.BearerToken)
	}
	if strings.TrimSpace(cfg.TokenFile) != "" {
		return &grpcwire.FileTokenSource{
			Path:       strings.TrimSpace(cfg.TokenFile),
			RefreshTTL: 30 * time.Second,
		}
	}
	if strings.TrimSpace(cfg.TokenSA) != "" {
		return &grpcwire.KubectlTokenSource{
			KubectlBin:     cfg.KubectlBin,
			KubeContext:    cfg.KubeContext,
			Namespace:      cfg.SystemNamespace,
			ServiceAccount: cfg.TokenSA,
			Audience:       cfg.TokenAudience,
			Duration:       "1h",
			RefreshTTL:     10 * time.Minute,
		}
	}
	return nil
}
