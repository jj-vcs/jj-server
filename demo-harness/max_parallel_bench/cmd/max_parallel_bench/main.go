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

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"jjserver.io/jjserver/demo-harness/max_parallel_bench/internal/bench"
)

type commonFlags struct {
	allowLive           bool
	track               string
	runID               string
	projectID           string
	baseRepoID          string
	baseCommitID        string
	endRef              string
	expectedIngestCount int64
	ingestSummaryPath   string
	systemNS            string
	agentNS             string
	buildNS             string
	kubeContext         string
	kubectlBin          string
	inCluster           bool
	jjServerAddr        string
	jjServerURL         string
	adminHTTPURL        string
	authToken           string
	authTokenFile       string
	authSA              string
	ateTokenFile        string
	ateAPIEndpoint      string
	ateRouterEndpoint   string
	agentImage          string
	demoAgentdPort      int
	k8sSA               string
	k8sRuntimeClass     string
	k8sNodeSelector     string
	k8sTolerations      string
	k8sCPURequest       string
	k8sMemRequest       string
	k8sCPULimit         string
	k8sMemLimit         string
	subCPUMillicores    int64
	subMemoryMiB        int64
	subWorkerSelector   string
	subSkipPrime        bool
	levelsCSV           string
	commitsPerWorker    int
	reconcileRounds     int
	stopOnCeiling       bool
	workerTimeout       time.Duration
	launchMaxInFlight   int
	aritiesCSV          string
	outDir              string
	trackJSONOut        string
	// Git sync flags.
	gitSyncBin         string
	pgDSN              string
	minioEndpoint      string
	minioBucket        string
	minioAccessKey     string
	minioSecretKey     string
	gitServerURL       string
	gitRepo            string
	gitUpstreamBaseRef string
	gitUpstreamBaseOID string
	// W3 Marina Capsule Jetski flags.
	w3JJBin          string
	w3JJVFSBin       string
	w3GitBin         string
	w3RepoDir        string
	w3SinceRef       string
	w3MergeOIDsCSV   string
	w3MaxCases       int
	w3Model          string
	w3LauncherURL    string
	w3LauncherScript string
	w3WorkspaceMode  string
	w3NoUserNS       bool
	w3FilesPerSess   int
	w3SessParallel   int
	w3AgentTimeout   float64
	w3SyntaxVerify   string
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func bindCommonFlags(fs *flag.FlagSet, c *commonFlags) {
	fs.BoolVar(&c.allowLive, "allow-live", os.Getenv("MAX_PARALLEL_ALLOW_LIVE") == "1", "Explicitly allow live cluster benchmark execution")
	fs.StringVar(&c.track, "track", bench.TrackK8s, "Benchmark track: k8s (Track 1) or substrate (Track 2)")
	fs.StringVar(&c.runID, "run-id", fmt.Sprintf("mpb%s", time.Now().UTC().Format("0102150405")), "Unique benchmark run identifier")
	fs.StringVar(&c.projectID, "project", envOr("JJ_SERVER_PROJECT", "linux-max-parallel"), "jj-server project_id")
	fs.StringVar(&c.baseRepoID, "repo", envOr("JJ_SERVER_REPO", "torvalds-linux"), "Base jj-server repo_id holding ingested Linux history")
	fs.StringVar(&c.baseCommitID, "base-commit", bench.DefaultLinuxEndRef, "Base commit SHA-1 for W1/W2 workers")
	fs.StringVar(&c.endRef, "end-ref", bench.DefaultLinuxEndRef, "Pinned Linux commit SHA-1 for W1 Step 1 ingest verification")
	fs.Int64Var(&c.expectedIngestCount, "expected-ingest-commits", bench.DefaultLinuxExpectedCommits, "Expected ingested Linux commit count")
	fs.StringVar(&c.ingestSummaryPath, "ingest-summary", "", "Optional path to W1 Step 1 ingest_summary.json")
	fs.StringVar(&c.systemNS, "system-ns", envOr("SYSTEM_NS", "jj-server-system"), "jj-server system namespace")
	fs.StringVar(&c.agentNS, "agent-ns", envOr("AGENT_NS", "jj-server-agents"), "Agent sandbox / atespace namespace")
	fs.StringVar(&c.buildNS, "build-ns", envOr("BUILD_NS", "jj-server-build"), "bazel-build namespace (verified 0 pods)")
	fs.StringVar(&c.kubeContext, "kube-context", envOr("GKE_KUBE_CONTEXT", envOr("KUBE_CONTEXT", "")), "Optional kubectl context for off-cluster fallback")
	fs.StringVar(&c.kubectlBin, "kubectl-bin", "kubectl", "Path to kubectl binary (off-cluster fallback only)")
	fs.BoolVar(&c.inCluster, "in-cluster", strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST")) != "", "Use direct in-cluster Kubernetes REST + Substrate gRPC/router (zero port-forward)")
	fs.StringVar(&c.jjServerAddr, "jj-server-addr", envOr("JJ_SERVER_ADDR", "jj-server.jj-server-system.svc.cluster.local:50051"), "jj-server gRPC address for harness verification RPCs")
	fs.StringVar(&c.jjServerURL, "jj-server-url", envOr("JJ_SERVER_URL", "http://jj-server.jj-server-system.svc.cluster.local:50051"), "In-cluster jj-server HTTP/gRPC URL passed to workers")
	fs.StringVar(&c.adminHTTPURL, "admin-http-url", envOr("JJ_SERVER_ADMIN_URL", "http://jj-server-admin.jj-server-system.svc.cluster.local:50052"), "Fallback jj-server-admin HTTP URL for /statz")
	fs.StringVar(&c.authToken, "auth-token", envOr("JJ_SERVER_TOKEN", ""), "Optional static bearer token for jj-server harness RPCs")
	fs.StringVar(&c.authTokenFile, "auth-token-file", envOr("JJ_SERVER_TOKEN_FILE", ""), "Optional bearer token file for jj-server harness RPCs")
	fs.StringVar(&c.authSA, "auth-sa", "seed", "ServiceAccount in --system-ns used to mint jj-server bearer token when no token is provided")
	fs.StringVar(&c.ateTokenFile, "ate-token-file", envOr("ATE_TOKEN_FILE", ""), "Optional projected SA token file (audience api.ate-system.svc) for Track 2 in-cluster")
	fs.StringVar(&c.ateAPIEndpoint, "ate-api-endpoint", "api.ate-system.svc:443", "Direct in-cluster Substrate Control API endpoint")
	fs.StringVar(&c.ateRouterEndpoint, "ate-router-endpoint", "atenet-router.ate-system.svc:8444", "Direct in-cluster atenet-router TLS CONNECT endpoint")
	fs.StringVar(&c.agentImage, "agent-image", envOr("AGENT_IMAGE", envOr("IMAGE_REGISTRY", envOr("AR_REPO", "us-central1-docker.pkg.dev/my-gcp-project/jj-server"))+"/demo-agent-jj:v0.1.0"), "jj client + jj-vfs agent container image")
	fs.IntVar(&c.demoAgentdPort, "demo-agentd-port", bench.DefaultDemoAgentdPort, "In-actor demo-agentd HTTP port")
	fs.StringVar(&c.k8sSA, "k8s-sa", "jj-server-agent", "Track 1 Pod ServiceAccount name")
	fs.StringVar(&c.k8sRuntimeClass, "k8s-runtime-class", "gvisor", "Track 1 Pod runtimeClassName (default gvisor)")
	fs.StringVar(&c.k8sNodeSelector, "k8s-node-selector", "", "Optional comma-separated k=v nodeSelector for Track 1 gVisor Pods")
	fs.StringVar(&c.k8sTolerations, "k8s-tolerations", "", "Optional comma-separated key=value:effect extra tolerations for Track 1 Pods")
	fs.StringVar(&c.k8sCPURequest, "k8s-cpu-request", "500m", "Track 1 Pod CPU request")
	fs.StringVar(&c.k8sMemRequest, "k8s-mem-request", "512Mi", "Track 1 Pod memory request")
	fs.StringVar(&c.k8sCPULimit, "k8s-cpu-limit", "1000m", "Track 1 Pod CPU limit")
	fs.StringVar(&c.k8sMemLimit, "k8s-mem-limit", "1536Mi", "Track 1 Pod memory limit")
	fs.Int64Var(&c.subCPUMillicores, "substrate-cpu-millicores", 1000, "Track 2 Actor CPU millicores limit")
	fs.Int64Var(&c.subMemoryMiB, "substrate-memory-mib", 1536, "Track 2 Actor memory limit in MiB")
	fs.StringVar(&c.subWorkerSelector, "substrate-worker-selector", "jj-server/workload=agents", "Track 2 ActorTemplate workerSelector comma-separated k=v pairs")
	fs.BoolVar(&c.subSkipPrime, "substrate-skip-prime", false, "Skip ActorTemplate prime actor warmup")
	fs.StringVar(&c.levelsCSV, "levels", "50,100,250,500", "Comma-separated W1 concurrency sweep levels")
	fs.IntVar(&c.commitsPerWorker, "commits-per-worker", 10, "Logical jj commits per W1 worker")
	fs.IntVar(&c.reconcileRounds, "reconcile-rounds", 3, "Multi-head ReconcileOpHeads rounds per wave")
	fs.BoolVar(&c.stopOnCeiling, "stop-on-ceiling", true, "Stop W1 ramp once a level hits cluster ceiling")
	fs.DurationVar(&c.workerTimeout, "worker-timeout", 10*time.Minute, "Per-worker execution timeout")
	fs.IntVar(&c.launchMaxInFlight, "launch-max-inflight", 0, "Optional semaphore cap on concurrent worker launches (0 = unlimited)")
	fs.StringVar(&c.aritiesCSV, "arities", "16,32", "Comma-separated W2 multi-way octopus merge arities")
	fs.StringVar(&c.outDir, "out-dir", envOr("OUT_DIR", filepath.Join(envOr("WORK_ROOT", filepath.Join(os.TempDir(), "jj-server-work")), "max-parallel-bench")), "Output directory (must be outside .citc workspace)")
	fs.StringVar(&c.trackJSONOut, "track-json-out", "", "Optional explicit path for track JSON output")

	// Git sync flags.
	fs.StringVar(&c.gitSyncBin, "git-sync-bin", "git-sync", "Path to tools/git-sync binary")
	fs.StringVar(&c.pgDSN, "pg-dsn", envOr("DATABASE_URL", envOr("PG_DSN", "")), "PostgreSQL 17 DSN for git-sync")
	fs.StringVar(&c.minioEndpoint, "minio-endpoint", envOr("MINIO_ENDPOINT", "http://minio.jj-server-system.svc.cluster.local:80"), "MinIO endpoint for git-sync")
	fs.StringVar(&c.minioBucket, "minio-bucket", envOr("MINIO_BUCKET", "jjserver-blobs"), "MinIO bucket for git-sync")
	fs.StringVar(&c.minioAccessKey, "minio-access-key", envOr("MINIO_ACCESS_KEY", ""), "MinIO access key for git-sync")
	fs.StringVar(&c.minioSecretKey, "minio-secret-key", envOr("MINIO_SECRET_KEY", ""), "MinIO secret key for git-sync")
	fs.StringVar(&c.gitServerURL, "git-server-url", envOr("GIT_SERVER_URL", "http://git-server.jj-server-system.svc.cluster.local:8080"), "In-cluster git-server URL")
	fs.StringVar(&c.gitRepo, "git-repo", "torvalds-linux", "Target bare repository name on git-server")
	fs.StringVar(&c.gitUpstreamBaseRef, "git-upstream-base-ref", envOr("GIT_UPSTREAM_BASE_REF", bench.DefaultLinuxUpstreamBaseRef), "Pre-window upstream baseline ref on git-server (Option A)")
	fs.StringVar(&c.gitUpstreamBaseOID, "git-upstream-base-oid", envOr("GIT_UPSTREAM_BASE_OID", ""), "Optional pre-window baseline SHA-1 seeded on git-server (e.g. "+bench.DefaultLinuxUpstreamBaseOID+") for --objects=window-closure ingests")

	// W3 Marina Capsule Jetski flags.
	fs.StringVar(&c.w3JJBin, "jj-bin", envOr("JJ_BIN", "jj"), "jj client binary for W3 (never jj-lite)")
	fs.StringVar(&c.w3JJVFSBin, "jj-vfs-bin", envOr("JJ_VFS_BIN", "jj-vfs"), "jj-vfs binary supporting --jj-client for W3")
	fs.StringVar(&c.w3GitBin, "git-bin", "git", "git binary for W3 Linux merge extraction")
	fs.StringVar(&c.w3RepoDir, "repo-dir", "", "Local Linux bare repo path for W3 (e.g. ${WORK_ROOT}/linux-files.git)")
	fs.StringVar(&c.w3SinceRef, "since-ref", "v7.3", "Start ref for W3 Linux merge extraction")
	fs.StringVar(&c.w3MergeOIDsCSV, "merge-oids", "", "Optional comma-separated explicit Linux merge commit OIDs for W3")
	fs.IntVar(&c.w3MaxCases, "max-cases", 3, "Maximum real conflicted Linux merge cases for W3")
	fs.StringVar(&c.w3Model, "model", bench.DefaultJetskiModel, "Jetski model for W3 (default gemini-4-hydrogen; *-pro* rejected)")
	fs.StringVar(&c.w3LauncherURL, "launcher-url", envOr("MARINA_LAUNCHER_URL", ""), "Optional running Marina launcher.py HTTP URL")
	fs.StringVar(&c.w3LauncherScript, "launcher-script", "", "Path to infra/marina/sidecar/launcher.py if auto-starting")
	fs.StringVar(&c.w3WorkspaceMode, "workspace-mode", "", "W3 agent workspace mode: exchange (default) or mount")
	fs.BoolVar(&c.w3NoUserNS, "no-userns", false, "Pass --no-userns to jj-vfs in W3")
	fs.IntVar(&c.w3FilesPerSess, "files-per-session", 4, "Conflicted files per Marina Jetski session in W3")
	fs.IntVar(&c.w3SessParallel, "session-parallelism", 4, "Parallel Marina Jetski sessions in W3")
	fs.Float64Var(&c.w3AgentTimeout, "agent-timeout-sec", 1800, "Per-batch Marina Jetski timeout seconds in W3")
	fs.StringVar(&c.w3SyntaxVerify, "syntax-verify", "clang", "W3 post-resolution verifier: clang or structural")
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	sub := os.Args[1]
	if sub == "-h" || sub == "--help" || sub == "help" {
		usage()
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var err error
	switch sub {
	case "w1", "w2", "w3", "all":
		err = runWorkloadCmd(ctx, sub, os.Args[2:])
	case "report":
		err = runReportCmd(os.Args[2:])
	default:
		err = fmt.Errorf("unknown subcommand %q (expected w1, w2, w3, all, or report)", sub)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "max-parallel-bench error: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `JJ Server Max-Parallelism Benchmark Harness (Track 1 K8s gVisor vs Track 2 Direct-gRPC Substrate)

Usage:
  max-parallel-bench w1     [flags]   Run W1 (1.51M Linux ingest verify + concurrency sweep + ReconcileOpHeads + git-sync)
  max-parallel-bench w2     [flags]   Run W2 (16-way and 32-way octopus multi-way merge + ReconcileOpHeads + git-sync)
  max-parallel-bench w3     [flags]   Run W3 (Marina Capsule Jetski multi-way merge on jj + jj-vfs --jj-client)
  max-parallel-bench all    [flags]   Run W1 + W2 sequentially for one track (designed for in-cluster K8s Job)
  max-parallel-bench report [flags]   Merge Track 1 and Track 2 JSON outputs into summary.json and REPORT.md
`)
}

func runWorkloadCmd(ctx context.Context, sub string, args []string) error {
	fs := flag.NewFlagSet(sub, flag.ContinueOnError)
	var c commonFlags
	bindCommonFlags(fs, &c)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if !c.allowLive {
		return errors.New("refusing live execution without --allow-live or MAX_PARALLEL_ALLOW_LIVE=1")
	}
	track, err := bench.ValidateTrack(c.track)
	if err != nil {
		return err
	}
	c.track = track
	if err := bench.ValidateNonCitCPath(c.outDir); err != nil {
		return err
	}
	if err := os.MkdirAll(c.outDir, 0o755); err != nil {
		return err
	}

	started := time.Now().UTC()
	tr := &bench.TrackResult{
		SchemaVersion:    bench.SchemaVersion,
		Track:            track,
		RunID:            c.runID,
		StartedAt:        started.Format(time.RFC3339),
		AgentImage:       c.agentImage,
		OrchestratorMode: track,
		BazelEnabled:     false,
	}

	// Build K8sClient (required across W1, W2, and W3 to verify bazel.enabled=false and track isolation).
	k8s, err := bench.NewK8sClient(bench.K8sClientConfig{
		KubectlBin:  c.kubectlBin,
		KubeContext: c.kubeContext,
		PreferREST:  c.inCluster,
	})
	if err != nil {
		return err
	}

	// Resolve auto-refreshing bearer token source for jj-server harness RPCs (prevents 1h SA JWT expiry).
	tokenSource, err := resolveAuthTokenSource(ctx, k8s, c)
	if err != nil {
		return err
	}

	// Dial native Go gRPC jj-server clients with per-RPC auto-refreshing bearer auth.
	jjClients, err := bench.DialJJServerWithTokenSource(c.jjServerAddr, tokenSource)
	if err != nil {
		return err
	}
	defer jjClients.Close()

	gitSync := bench.NewGitSyncClient(bench.GitSyncConfig{
		GitSyncBin:     c.gitSyncBin,
		PGDSN:          c.pgDSN,
		MinIOEndpoint:  c.minioEndpoint,
		MinIOBucket:    c.minioBucket,
		MinIOAccessKey: c.minioAccessKey,
		MinIOSecretKey: c.minioSecretKey,
		GitServerURL:   c.gitServerURL,
	})

	// Create Track 1 (K8s gVisor) or Track 2 (Direct-gRPC Substrate) driver for W1/W2.
	var driver bench.WorkerDriver
	if sub == "w1" || sub == "w2" || sub == "all" {
		driver, err = buildDriver(k8s, c)
		if err != nil {
			return err
		}
		if err := driver.Prepare(ctx); err != nil {
			return fmt.Errorf("preparing %s driver: %w", track, err)
		}
		defer driver.Close()
		tr.ControlPlaneClient = driver.ControlPlaneClient()
	} else {
		if track == bench.TrackSubstrate {
			tr.ControlPlaneClient = bench.ControlPlaneDirectGRPC
		} else {
			tr.ControlPlaneClient = bench.ControlPlaneK8sREST
		}
	}

	var combinedVerify bench.RuntimeVerify
	haveVerify := false
	mergeVerify := func(v bench.RuntimeVerify) {
		if !haveVerify {
			combinedVerify = v
			haveVerify = true
			return
		}
		combinedVerify.EntrypointVerified = combinedVerify.EntrypointVerified && v.EntrypointVerified
		combinedVerify.VFSMounted = combinedVerify.VFSMounted && v.VFSMounted
		combinedVerify.BazelDisabledVerified = combinedVerify.BazelDisabledVerified && v.BazelDisabledVerified
		if v.BazelBuildPodsCount > combinedVerify.BazelBuildPodsCount {
			combinedVerify.BazelBuildPodsCount = v.BazelBuildPodsCount
		}
		combinedVerify.ZeroSubstrateInK8s = combinedVerify.ZeroSubstrateInK8s && v.ZeroSubstrateInK8s
		combinedVerify.ZeroKubectlAteInSubstrate = combinedVerify.ZeroKubectlAteInSubstrate && v.ZeroKubectlAteInSubstrate
		if v.WorkingCopyType != bench.ExpectedWorkingCopyType {
			combinedVerify.WorkingCopyType = v.WorkingCopyType
		}
	}

	if sub == "w1" || sub == "all" {
		levels, lErr := parseIntCSV(c.levelsCSV)
		if lErr != nil {
			return fmt.Errorf("invalid --levels %q: %w", c.levelsCSV, lErr)
		}
		w1Res, w1Ver := bench.RunW1Sweep(ctx, bench.W1Config{
			Track:               track,
			RunID:               c.runID,
			ProjectID:           c.projectID,
			BaseRepoID:          c.baseRepoID,
			BaseCommitID:        c.baseCommitID,
			EndRef:              c.endRef,
			ExpectedIngestCount: c.expectedIngestCount,
			IngestSummaryPath:   c.ingestSummaryPath,
			SystemNamespace:     c.systemNS,
			AgentNamespace:      c.agentNS,
			BuildNamespace:      c.buildNS,
			JJServerURL:         c.jjServerURL,
			AdminHTTPURL:        c.adminHTTPURL,
			KubectlBin:          c.kubectlBin,
			KubeContext:         c.kubeContext,
			AgentImage:          c.agentImage,
			Levels:              levels,
			CommitsPerWorker:    c.commitsPerWorker,
			ReconcileRounds:     c.reconcileRounds,
			StopOnCeiling:       c.stopOnCeiling,
			WorkerTimeout:       c.workerTimeout,
			LaunchMaxInFlight:   c.launchMaxInFlight,
			GitRepo:             c.gitRepo,
			GitUpstreamBaseRef:  c.gitUpstreamBaseRef,
			GitUpstreamBaseOID:  c.gitUpstreamBaseOID,
			GitSync:             gitSync,
			K8s:                 k8s,
			Driver:              driver,
			JJClients:           jjClients,
		})
		tr.W1 = w1Res
		mergeVerify(w1Ver)
	}

	if sub == "w2" || sub == "all" {
		arities, aErr := parseIntCSV(c.aritiesCSV)
		if aErr != nil {
			return fmt.Errorf("invalid --arities %q: %w", c.aritiesCSV, aErr)
		}
		w2Res, w2Ver := bench.RunW2MultiWayMerge(ctx, bench.W2Config{
			Track:           track,
			RunID:           c.runID,
			ProjectID:       c.projectID,
			BaseCommitID:    c.baseCommitID,
			SystemNamespace: c.systemNS,
			AgentNamespace:  c.agentNS,
			BuildNamespace:  c.buildNS,
			JJServerURL:     c.jjServerURL,
			AgentImage:      c.agentImage,
			Arities:         arities,
			WorkerTimeout:   c.workerTimeout,
			GitRepo:         c.gitRepo,
			GitSync:         gitSync,
			K8s:             k8s,
			Driver:          driver,
			JJClients:       jjClients,
		})
		tr.W2 = w2Res
		mergeVerify(w2Ver)
	}

	if sub == "w3" {
		var mergeOIDs []string
		for _, item := range strings.Split(c.w3MergeOIDsCSV, ",") {
			if s := strings.TrimSpace(item); s != "" {
				mergeOIDs = append(mergeOIDs, s)
			}
		}
		w3Res, w3Ver := bench.RunW3MarinaJetski(ctx, bench.W3Config{
			Track:              track,
			RunID:              c.runID,
			ProjectID:          c.projectID,
			JJServerURL:        c.jjServerURL,
			AuthTokenSource:    tokenSource,
			TokenFile:          c.authTokenFile,
			JJBin:              c.w3JJBin,
			JJVFSBin:           c.w3JJVFSBin,
			GitBin:             c.w3GitBin,
			RepoDir:            c.w3RepoDir,
			SinceRef:           c.w3SinceRef,
			EndRef:             c.endRef,
			MergeOIDs:          mergeOIDs,
			MaxCases:           c.w3MaxCases,
			Model:              c.w3Model,
			LauncherURL:        c.w3LauncherURL,
			LauncherScript:     c.w3LauncherScript,
			WorkspaceMode:      c.w3WorkspaceMode,
			NoUserNS:           c.w3NoUserNS,
			FilesPerSession:    c.w3FilesPerSess,
			SessionParallelism: c.w3SessParallel,
			AgentTimeoutSec:    c.w3AgentTimeout,
			SyntaxVerifyMode:   c.w3SyntaxVerify,
			WorkDir:            filepath.Join(c.outDir, "w3-"+track),
			SystemNamespace:    c.systemNS,
			AgentNamespace:     c.agentNS,
			BuildNamespace:     c.buildNS,
			GitRepo:            c.gitRepo,
			GitSync:            gitSync,
			K8s:                k8s,
			JJClients:          jjClients,
		})
		tr.W3 = w3Res
		mergeVerify(w3Ver)
	}

	tr.Verify = combinedVerify
	tr.FinishedAt = time.Now().UTC().Format(time.RFC3339)
	tr.WallSeconds = bench.Round2(time.Since(started).Seconds())
	tr.EvaluatePass()

	jsonPath := c.trackJSONOut
	if strings.TrimSpace(jsonPath) == "" {
		jsonPath = filepath.Join(c.outDir, fmt.Sprintf("track_%s_%s.json", track, sub))
	}
	if err := bench.ValidateNonCitCPath(jsonPath); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(tr, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if err := os.WriteFile(jsonPath, raw, 0o644); err != nil {
		return fmt.Errorf("writing %s: %w", jsonPath, err)
	}
	fmt.Printf("wrote %s (track=%s sub=%s passed=%v wall=%.2fs)\n", jsonPath, track, sub, tr.Passed, tr.WallSeconds)
	if !tr.Passed {
		return fmt.Errorf("track %s %s failed: %s", track, sub, strings.Join(tr.FailureReasons, "; "))
	}
	return nil
}

func runReportCmd(args []string) error {
	fs := flag.NewFlagSet("report", flag.ContinueOnError)
	var (
		runID       string
		track1Paths string
		track2Paths string
		summaryOut  string
		reportOut   string
	)
	fs.StringVar(&runID, "run-id", "", "Run ID for combined report")
	fs.StringVar(&track1Paths, "track1-json", "", "Comma-separated Track 1 (k8s) JSON file(s) to merge (e.g. w1+w2, w3)")
	fs.StringVar(&track2Paths, "track2-json", "", "Comma-separated Track 2 (substrate) JSON file(s) to merge")
	fs.StringVar(&summaryOut, "summary-out", "", "Output path for summary.json (must be outside CitC)")
	fs.StringVar(&reportOut, "report-out", "", "Output path for REPORT.md")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if summaryOut != "" {
		if err := bench.ValidateNonCitCPath(summaryOut); err != nil {
			return err
		}
	}
	t1, err := loadAndMergeTrackJSONs(track1Paths)
	if err != nil {
		return fmt.Errorf("loading Track 1 JSONs: %w", err)
	}
	t2, err := loadAndMergeTrackJSONs(track2Paths)
	if err != nil {
		return fmt.Errorf("loading Track 2 JSONs: %w", err)
	}
	summary := bench.BuildBenchSummary(runID, t1, t2)
	if err := bench.WriteSummaryAndReport(summary, summaryOut, reportOut); err != nil {
		return err
	}
	fmt.Printf("wrote summary=%q report=%q passed=%v\n", summaryOut, reportOut, summary.Passed)
	return nil
}

func loadAndMergeTrackJSONs(csvPaths string) (*bench.TrackResult, error) {
	var merged *bench.TrackResult
	for _, p := range strings.Split(csvPaths, ",") {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			continue
		}
		raw, err := os.ReadFile(trimmed)
		if err != nil {
			return nil, err
		}
		var tr bench.TrackResult
		if err := json.Unmarshal(raw, &tr); err != nil {
			return nil, fmt.Errorf("parsing %q: %w", trimmed, err)
		}
		if merged == nil {
			copyTR := tr
			merged = &copyTR
			continue
		}
		if tr.W1 != nil {
			merged.W1 = tr.W1
		}
		if tr.W2 != nil {
			merged.W2 = tr.W2
		}
		if tr.W3 != nil {
			merged.W3 = tr.W3
		}
		merged.WallSeconds = bench.Round2(merged.WallSeconds + tr.WallSeconds)
		merged.EvaluatePass()
	}
	return merged, nil
}

func buildDriver(k8s *bench.K8sClient, c commonFlags) (bench.WorkerDriver, error) {
	if c.track == bench.TrackK8s {
		nodeSel, err := parseKVCSV(c.k8sNodeSelector)
		if err != nil {
			return nil, fmt.Errorf("invalid --k8s-node-selector: %w", err)
		}
		tols, err := parseTolerationsCSV(c.k8sTolerations)
		if err != nil {
			return nil, fmt.Errorf("invalid --k8s-tolerations: %w", err)
		}
		return bench.NewK8sDriver(bench.K8sDriverConfig{
			K8s:              k8s,
			AgentNamespace:   c.agentNS,
			SystemNamespace:  c.systemNS,
			ServiceAccount:   c.k8sSA,
			TokenAudience:    "jj-server",
			RuntimeClassName: c.k8sRuntimeClass,
			NodeSelector:     nodeSel,
			Tolerations:      tols,
			CPURequest:       c.k8sCPURequest,
			MemoryRequest:    c.k8sMemRequest,
			CPULimit:         c.k8sCPULimit,
			MemoryLimit:      c.k8sMemLimit,
			WaveLabel:        c.runID,
		})
	}
	wSel, err := parseKVCSV(c.subWorkerSelector)
	if err != nil {
		return nil, fmt.Errorf("invalid --substrate-worker-selector: %w", err)
	}
	return bench.NewSubstrateDriver(bench.SubstrateDriverConfig{
		K8s:             k8s,
		KubectlBin:      c.kubectlBin,
		KubeContext:     c.kubeContext,
		InCluster:       c.inCluster,
		APIEndpoint:     c.ateAPIEndpoint,
		RouterEndpoint:  c.ateRouterEndpoint,
		ATETokenFile:    c.ateTokenFile,
		AgentAtespace:   c.agentNS,
		SystemNamespace: c.systemNS,
		TemplateName:    fmt.Sprintf("mpb-jj-%s", c.runID),
		AgentImage:      c.agentImage,
		DemoAgentdPort:  c.demoAgentdPort,
		CPUMillicores:   c.subCPUMillicores,
		MemoryBytes:     c.subMemoryMiB * 1024 * 1024,
		WorkerSelector:  wSel,
		SkipPrime:       c.subSkipPrime,
	})
}

func resolveAuthTokenSource(ctx context.Context, k8s *bench.K8sClient, c commonFlags) (*bench.TokenSource, error) {
	var ts *bench.TokenSource
	switch {
	case strings.TrimSpace(c.authToken) != "":
		ts = bench.NewStaticTokenSource(c.authToken)
	case strings.TrimSpace(c.authTokenFile) != "":
		ts = bench.NewFileTokenSource(c.authTokenFile, bench.DefaultTokenFileReloadInterval)
	case k8s != nil:
		ts = bench.NewK8sServiceAccountTokenSource(
			k8s, c.systemNS, c.authSA, "jj-server",
			bench.DefaultJJServerTokenTTL, bench.DefaultJJServerTokenRefreshBefore,
		)
	default:
		return bench.NewStaticTokenSource(""), nil
	}
	if _, err := ts.Token(ctx); err != nil {
		return nil, fmt.Errorf("initializing jj-server auth token source: %w", err)
	}
	return ts, nil
}

func parseIntCSV(csv string) ([]int, error) {
	var out []int
	for _, part := range strings.Split(csv, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			continue
		}
		v, err := strconv.Atoi(trimmed)
		if err != nil || v <= 0 {
			return nil, fmt.Errorf("invalid positive integer %q", trimmed)
		}
		out = append(out, v)
	}
	if len(out) == 0 {
		return nil, errors.New("must specify at least one integer")
	}
	return out, nil
}

func parseKVCSV(csv string) (map[string]string, error) {
	out := make(map[string]string)
	for _, part := range strings.Split(csv, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			continue
		}
		k, v, ok := strings.Cut(trimmed, "=")
		if !ok || strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("expected key=value, got %q", trimmed)
		}
		out[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return out, nil
}

func parseTolerationsCSV(csv string) ([]bench.TolerationSpec, error) {
	var out []bench.TolerationSpec
	for _, part := range strings.Split(csv, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			continue
		}
		kv, effect, _ := strings.Cut(trimmed, ":")
		k, v, hasVal := strings.Cut(kv, "=")
		if strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("invalid toleration %q", trimmed)
		}
		op := "Exists"
		if hasVal {
			op = "Equal"
		}
		out = append(out, bench.TolerationSpec{
			Key:      strings.TrimSpace(k),
			Operator: op,
			Value:    strings.TrimSpace(v),
			Effect:   strings.TrimSpace(effect),
		})
	}
	return out, nil
}
