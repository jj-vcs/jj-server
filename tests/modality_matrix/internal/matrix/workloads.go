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

package matrix

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	backendpb "jjserver.io/jjserver/proto/gen/go/commit_store/backend"
	opstorepb "jjserver.io/jjserver/proto/gen/go/commit_store/op_store"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

// CellRunConfig configures live execution of one modality cell against a real GKE cluster.
type CellRunConfig struct {
	RunID                 string
	ClusterContext        string
	ChartDir              string
	ProtoDir              string
	ValuesFiles           []string
	ExtraHelmSet          []string
	InstallHelm           bool
	SkipJobsOnApply       bool
	ReleaseName           string
	SystemNamespace       string
	AgentNamespace        string
	BuildNamespace        string
	DemoAgentdPort        int
	K8sServiceAccount     string
	K8sRuntimeClass       string
	K8sNodeSelector       map[string]string
	AgentImageRegistry    string // e.g. us-central1-docker.pkg.dev/my-gcp-project/jj-server
	AgentImageTag         string // e.g. v0.1.0 or digest-pinned suffix
	AgentImageOverride    string // optional full image ref overriding registry/name:tag
	CacheSocketPath       string // e.g. /run/jj-cache/jj-cache.sock
	Concurrency           int
	CommitsPerSandbox     int
	ReconcileRounds       int
	DemoProject           string
	DemoBaseCommit        string
	DemoTestTarget        string
	LinuxProject          string
	LinuxRepo             string
	LinuxCommit           string
	LinuxTree             string
	LargeBlobPath         string
	LargeBlobExpectedSize int64
	LargeBlobExpectedSHA  string
	RawOutputDir          string
	HelmBin               string
	KubectlBin            string
	KubectlAteBin         string
	KubeconformBin        string
	GrpcurlBin            string
	KeepProdSafe          bool
	// SubstrateControlPlane selects the Substrate control-plane client
	// ("grpc" or "kubectl-ate"); SubstratePrepullActors > 0 enables image prepull.
	SubstrateControlPlane  string
	SubstratePrepullActors int
}

func matrixEnvOrDefault(fallback string, keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return fallback
}

func (c *CellRunConfig) applyDefaults(spec ModalitySpec) {
	if c.RunID == "" {
		c.RunID = fmt.Sprintf("mx%s", time.Now().UTC().Format("0102150405"))
	}
	if c.ClusterContext == "" {
		c.ClusterContext = matrixEnvOrDefault("gke_my-gcp-project_us-central1-a_jj-server", "GKE_KUBE_CONTEXT", "KUBE_CONTEXT")
	}
	if c.SystemNamespace == "" {
		c.SystemNamespace = "jj-server-system"
	}
	if c.AgentNamespace == "" {
		c.AgentNamespace = "jj-server-agents"
	}
	if c.BuildNamespace == "" {
		c.BuildNamespace = "jj-server-build"
	}
	if c.DemoAgentdPort <= 0 {
		c.DemoAgentdPort = DefaultDemoAgentdPort
	}
	if c.K8sServiceAccount == "" {
		c.K8sServiceAccount = "jj-server-agent"
	}
	c.K8sRuntimeClass = resolveK8sRuntimeClass(spec, c.K8sRuntimeClass)
	if c.AgentImageRegistry == "" {
		c.AgentImageRegistry = matrixEnvOrDefault("us-central1-docker.pkg.dev/my-gcp-project/jj-server", "IMAGE_REGISTRY", "AR_REPO")
	}
	if c.AgentImageTag == "" {
		c.AgentImageTag = "v0.1.0"
	}
	if c.CacheSocketPath == "" {
		c.CacheSocketPath = "/run/jj-cache/jj-cache.sock"
	}
	if c.Concurrency <= 0 {
		c.Concurrency = DefaultConcurrency
	}
	if c.CommitsPerSandbox <= 0 {
		c.CommitsPerSandbox = 10
	}
	if c.ReconcileRounds <= 0 {
		c.ReconcileRounds = 3
	}
	if c.DemoProject == "" {
		c.DemoProject = "demo-workload"
	}
	if c.DemoTestTarget == "" {
		c.DemoTestTarget = "//shop/core:core_test"
	}
	if c.LinuxProject == "" {
		c.LinuxProject = "linux-vfs-gate"
	}
	if c.LinuxRepo == "" {
		c.LinuxRepo = "linux-kernel"
	}
	if c.LinuxCommit == "" {
		c.LinuxCommit = DefaultLinuxCommitID
	}
	if c.LinuxTree == "" {
		c.LinuxTree = DefaultLinuxTreeID
	}
	if c.LargeBlobPath == "" {
		c.LargeBlobPath = DefaultLinuxLargeBlobPath
	}
	if c.LargeBlobExpectedSize <= 0 {
		c.LargeBlobExpectedSize = DefaultLinuxLargeBlobBytes
	}
	if c.HelmBin == "" {
		c.HelmBin = "helm"
	}
	if c.KubectlBin == "" {
		c.KubectlBin = "kubectl"
	}
	if c.KubectlAteBin == "" {
		c.KubectlAteBin = "kubectl-ate"
	}
	if c.GrpcurlBin == "" {
		c.GrpcurlBin = "grpcurl"
	}
	if c.ProtoDir == "" {
		c.ProtoDir = ResolveProtoDir(c.ChartDir)
	}
	if c.ReleaseName == "" {
		c.ReleaseName = fmt.Sprintf("mx-%s-%s", strings.ReplaceAll(spec.ID, "_", "-"), c.RunID)
	}
}

func (c *CellRunConfig) resolvedAgentImage(spec ModalitySpec) string {
	if strings.TrimSpace(c.AgentImageOverride) != "" {
		return strings.TrimSpace(c.AgentImageOverride)
	}
	tag := strings.TrimSpace(c.AgentImageTag)
	if strings.HasPrefix(tag, "@sha256:") {
		return fmt.Sprintf("%s/%s%s", strings.TrimRight(c.AgentImageRegistry, "/"), spec.AgentImageName, tag)
	}
	return fmt.Sprintf("%s/%s:%s", strings.TrimRight(c.AgentImageRegistry, "/"), spec.AgentImageName, tag)
}

func (c *CellRunConfig) jjServerInClusterURL() string {
	return fmt.Sprintf("http://jj-server.%s.svc.cluster.local:50051", c.SystemNamespace)
}

func (c *CellRunConfig) bazelBuildInClusterURL() string {
	return fmt.Sprintf("http://bazel-build.%s.svc.cluster.local:50056", c.SystemNamespace)
}

// RunCell executes the complete zero-mocks live benchmark and e2e suite for one modality cell.
func RunCell(ctx context.Context, cfg CellRunConfig, spec ModalitySpec) (*CellResult, error) {
	cfg.applyDefaults(spec)
	if err := ValidateRawOutputPath(cfg.RawOutputDir); err != nil {
		return nil, err
	}
	workDir := filepath.Join(cfg.RawOutputDir, "work-"+spec.ID)
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		return nil, fmt.Errorf("creating cell work dir %q: %v", workDir, err)
	}

	started := time.Now().UTC()
	agentImage := cfg.resolvedAgentImage(spec)
	res := &CellResult{
		SchemaVersion:   SchemaVersion,
		Modality:        spec,
		RunID:           cfg.RunID,
		ClusterContext:  cfg.ClusterContext,
		SystemNamespace: cfg.SystemNamespace,
		AgentNamespace:  cfg.AgentNamespace,
		AgentImage:      agentImage,
		Concurrency:     cfg.Concurrency,
		StartedAt:       started.Format(time.RFC3339),
	}

	// 1. Real Helm render / lint / kubeconform / optional install check.
	helmOpts := HelmOptions{
		HelmBin:          cfg.HelmBin,
		KubectlBin:       cfg.KubectlBin,
		KubeconformBin:   cfg.KubeconformBin,
		KubeContext:      cfg.ClusterContext,
		ChartDir:         cfg.ChartDir,
		ReleaseName:      cfg.ReleaseName,
		Namespace:        cfg.SystemNamespace,
		ValuesFiles:      cfg.ValuesFiles,
		ExtraSetArgs:     cfg.ExtraHelmSet,
		RenderedYAMLPath: filepath.Join(cfg.RawOutputDir, fmt.Sprintf("helm_%s.yaml", spec.ID)),
		Install:          cfg.InstallHelm,
		SkipJobsOnApply:  cfg.SkipJobsOnApply || cfg.KeepProdSafe,
		WaitTimeout:      5 * time.Minute,
	}
	helmRes, _, helmErr := RunHelmCheck(ctx, helmOpts, spec)
	res.HelmCheck = helmRes
	res.JJServerReplicas = helmRes.ServerReplicas
	res.DisableRBE = helmRes.DisableRBE
	if helmErr != nil {
		res.FinishedAt = time.Now().UTC().Format(time.RFC3339)
		res.WallSeconds = Round2(time.Since(started).Seconds())
		res.EvaluateCellPass()
		return res, helmErr
	}

	// Capture live cluster jj-server replica count and RBE mode (falling back to Helm audit).
	if liveReps, liveDisableRBE, ok := detectLiveStackParityConfig(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, spec); ok {
		if liveReps > 0 {
			res.JJServerReplicas = liveReps
		}
		res.DisableRBE = liveDisableRBE
	}

	// Resolve real demo-workload base commit if not explicitly supplied.
	if cfg.DemoBaseCommit == "" {
		base, err := resolveDemoBaseCommit(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, cfg.DemoProject)
		if err != nil {
			res.FailureReasons = append(res.FailureReasons, "resolve demo base commit: "+err.Error())
			res.FinishedAt = time.Now().UTC().Format(time.RFC3339)
			res.WallSeconds = Round2(time.Since(started).Seconds())
			return res, err
		}
		cfg.DemoBaseCommit = base
	}

	// Open real port-forwards to jj-server (:50051) and jj-server-admin (:50052).
	pfGRPC, err := StartPortForward(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, "svc/jj-server", 50051, workDir)
	if err != nil {
		return res, err
	}
	defer pfGRPC.Close()

	pfAdmin, err := StartPortForward(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, "svc/jj-server-admin", 50052, workDir)
	if err != nil {
		return res, err
	}
	defer pfAdmin.Close()

	grpcAddr := fmt.Sprintf("127.0.0.1:%d", pfGRPC.LocalPort)
	adminAddr := fmt.Sprintf("127.0.0.1:%d", pfAdmin.LocalPort)
	adminURL := "http://" + adminAddr
	rpc := &GRPCClient{GrpcurlBin: cfg.GrpcurlBin, ProtoDir: cfg.ProtoDir, ServerAddr: grpcAddr}
	adminRPC := &GRPCClient{GrpcurlBin: cfg.GrpcurlBin, ProtoDir: cfg.ProtoDir, ServerAddr: adminAddr}
	nativeRPC, err := DialNativeGRPC(grpcAddr)
	if err != nil {
		return res, err
	}
	defer nativeRPC.Close()

	seedTok, err := MintServiceAccountToken(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, "seed", "jj-server")
	if err != nil {
		return res, err
	}

	// Create real sandbox launcher (K8sLauncher or SubstrateLauncher — zero mocks).
	launcher, err := newLauncherForModality(cfg, spec, agentImage, workDir)
	if err != nil {
		return res, err
	}
	if err := launcher.Prepare(ctx); err != nil {
		return res, fmt.Errorf("preparing %s launcher: %v", spec.OrchestratorMode, err)
	}
	defer launcher.Close()

	// 2 & 3. Run 20 concurrent real sandboxes measuring cold boot + workspace init + concurrent commits.
	bootRes, commitRes, sampleEntrypointLog, samplePolicyOK, samplePolicyDetail := runConcurrentBootAndCommitWave(
		ctx, cfg, spec, launcher, agentImage, nativeRPC, seedTok,
	)
	res.ColdBoot = bootRes
	res.ConcurrentCommits = commitRes

	// Verify live startup logs across core services + agent entrypoint.
	svcLogs, podNames, _ := CollectLiveServiceLogs(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace)
	svcLogs["agent-entrypoint"] = sampleEntrypointLog
	podNames["agent-entrypoint"] = fmt.Sprintf("%s-w00", spec.ID)
	res.StartupLogs = VerifyStartupLogs(spec, svcLogs, podNames)

	// 4. Lock-free multi-writer ReconcileOpHeads benchmark via native Go gRPC.
	res.ReconcileOpHeads = runReconcileOpHeadsBench(ctx, cfg, spec, nativeRPC, seedTok)

	// 5. Large-blob cold read on real 24 MB Linux 7.4-rc5 dcn_3_2_0_sh_mask.h + agent/server VmRSS deltas.
	res.LargeBlob = runLargeBlobColdReadBench(ctx, cfg, spec, launcher, agentImage, workDir, rpc, seedTok)

	// 6. Full E2E edit -> commit -> remote build/test -> merge workflow + real server SHA-1/SHA-256 OID capture.
	res.E2EWorkflow = runE2EWorkflowBench(ctx, cfg, spec, launcher, agentImage, rpc, adminRPC, nativeRPC, seedTok)

	// 7. Live security & isolation probe suite (including real blocked external egress attempt).
	res.Security = RunLiveSecurityProbes(ctx, SecurityProbeConfig{
		KubectlBin:      cfg.KubectlBin,
		GrpcurlBin:      cfg.GrpcurlBin,
		KubeContext:     cfg.ClusterContext,
		ProtoDir:        cfg.ProtoDir,
		SystemNamespace: cfg.SystemNamespace,
		AgentNamespace:  cfg.AgentNamespace,
		GRPCAddr:        grpcAddr,
		AdminHTTPURL:    adminURL,
		ProjectA:        cfg.LinuxProject,
		CommitA:         cfg.LinuxCommit,
		TreeA:           cfg.LinuxTree,
		ProjectOther:    cfg.DemoProject,
		RunID:           cfg.RunID,
		AgentImage:      agentImage,
		Launcher:        launcher,
		NativeClients:   nativeRPC,
		WorkDir:         workDir,
	}, spec, samplePolicyOK, samplePolicyDetail, res.StartupLogs)

	res.FinishedAt = time.Now().UTC().Format(time.RFC3339)
	res.WallSeconds = Round2(time.Since(started).Seconds())
	res.EvaluateCellPass()
	return res, nil
}

func resolveK8sRuntimeClass(spec ModalitySpec, configured string) string {
	trimmed := strings.TrimSpace(configured)
	switch strings.ToLower(trimmed) {
	case "":
		if spec.OrchestratorMode == OrchestratorK8s && spec.MountMode == MountModeFuse {
			return "gvisor"
		}
		return ""
	case "none", "default":
		return ""
	default:
		return trimmed
	}
}

func newLauncherForModality(cfg CellRunConfig, spec ModalitySpec, agentImage, workDir string) (SandboxLauncher, error) {
	if spec.OrchestratorMode == OrchestratorK8s {
		return NewK8sLauncher(K8sLauncherConfig{
			KubectlBin:       cfg.KubectlBin,
			KubeContext:      cfg.ClusterContext,
			AgentNamespace:   cfg.AgentNamespace,
			SystemNamespace:  cfg.SystemNamespace,
			BuildNamespace:   cfg.BuildNamespace,
			ServiceAccount:   cfg.K8sServiceAccount,
			TokenAudience:    "jj-server",
			RuntimeClassName: resolveK8sRuntimeClass(spec, cfg.K8sRuntimeClass),
			NodeSelector:     cfg.K8sNodeSelector,
			WorkDir:          workDir,
		})
	}
	return NewSubstrateLauncher(SubstrateLauncherConfig{
		KubectlBin:         cfg.KubectlBin,
		KubectlAteBin:      cfg.KubectlAteBin,
		KubeContext:        cfg.ClusterContext,
		AgentAtespace:      cfg.AgentNamespace,
		SystemNamespace:    cfg.SystemNamespace,
		BuildNamespace:     cfg.BuildNamespace,
		TemplateName:       fmt.Sprintf("mx-%s-%s", strings.ReplaceAll(spec.ClientFlavor, "_", "-"), cfg.RunID),
		AgentImage:         agentImage,
		DemoAgentdPort:     cfg.DemoAgentdPort,
		CPUMillicores:      1000,
		MemoryBytes:        1280 * 1024 * 1024,
		WorkDir:            workDir,
		ControlPlaneClient: cfg.SubstrateControlPlane,
		PrepullActors:      cfg.SubstratePrepullActors,
	})
}

func resolveDemoBaseCommit(ctx context.Context, kubectlBin, kubeContext, systemNS, repoName string) (string, error) {
	args := append(kubectlBaseArgs(kubeContext), "-n", systemNS,
		"get", "jjrepository", repoName, "-o", "jsonpath={.status.baseCommitId}")
	stdout, stderr, code, err := ExecCommand(ctx, "", nil, kubectlBin, args...)
	if err != nil || code != 0 || strings.TrimSpace(stdout) == "" {
		return "", fmt.Errorf("reading JjRepository/%s baseCommitId in %s: %s", repoName, systemNS, strings.TrimSpace(stderr))
	}
	return strings.TrimSpace(stdout), nil
}

type commitRef struct {
	RepoID   string
	CommitID string
}

type workerBootCommitPayload struct {
	WorkspaceInitMs float64   `json:"workspace_init_ms"`
	CommitLatMs     []float64 `json:"commit_latencies_ms"`
	CommitIDs       []string  `json:"commit_ids"`
	CommitWallSec   float64   `json:"commit_wall_sec"`
	Errors          int       `json:"errors"`
}

func detectLiveStackParityConfig(ctx context.Context, kubectlBin, kubeContext, systemNS string, spec ModalitySpec) (int, bool, bool) {
	if strings.TrimSpace(kubectlBin) == "" {
		kubectlBin = "kubectl"
	}
	repArgs := append(kubectlBaseArgs(kubeContext), "-n", systemNS,
		"get", "deployment", "jj-server", "-o", "jsonpath={.spec.replicas}")
	repOut, _, repCode, repErr := ExecCommand(ctx, "", nil, kubectlBin, repArgs...)
	if repErr != nil || repCode != 0 {
		return 0, false, false
	}
	replicas, err := strconv.Atoi(strings.TrimSpace(repOut))
	if err != nil || replicas <= 0 {
		return 0, false, false
	}
	disableRBE := false
	if spec.OrchestratorMode == OrchestratorK8s {
		cmArgs := append(kubectlBaseArgs(kubeContext), "-n", systemNS,
			"get", "configmap", "bazel-build-config", "-o", "jsonpath={.data.K8S_SANDBOX_DISABLE_RBE}")
		cmOut, _, cmCode, cmErr := ExecCommand(ctx, "", nil, kubectlBin, cmArgs...)
		if cmErr == nil && cmCode == 0 {
			disableRBE = strings.EqualFold(strings.TrimSpace(cmOut), "true")
		}
	}
	return replicas, disableRBE, true
}

// ComputeCommitOnlyThroughput computes commit-only wall seconds (max per-worker
// commit_wall_sec) and aggregate commit-only throughput (persisted / max wall)
// excluding sandbox boot, workspace init, and teardown time.
func ComputeCommitOnlyThroughput(persisted int, workerCommitWallSecs []float64) (float64, float64) {
	var maxWall float64
	for _, w := range workerCommitWallSecs {
		if w > maxWall {
			maxWall = w
		}
	}
	if maxWall <= 0 || persisted <= 0 {
		return 0, 0
	}
	return Round2(maxWall), ComputeRate(persisted, maxWall)
}

func runConcurrentBootAndCommitWave(
	ctx context.Context,
	cfg CellRunConfig,
	spec ModalitySpec,
	launcher SandboxLauncher,
	agentImage string,
	nativeRPC *NativeGRPCClients,
	seedTok string,
) (ColdBootResult, ConcurrentCommitResult, string, bool, string) {
	n := cfg.Concurrency
	bootRes := ColdBootResult{
		Concurrency:  n,
		Launched:     n,
		ProjectID:    cfg.DemoProject,
		BaseCommitID: cfg.DemoBaseCommit,
		MountMode:    spec.MountMode,
	}
	commitRes := ConcurrentCommitResult{
		Concurrency:       n,
		CommitsPerSandbox: cfg.CommitsPerSandbox,
		ExpectedCommits:   n * cfg.CommitsPerSandbox,
	}

	var (
		mu                  sync.Mutex
		bootSamples         []float64
		resumeOnlySamples   []float64
		resumeToExecSamples []float64
		initSamples         []float64
		readySamples        []float64
		commitLatencies     []float64
		commitWallSecs      []float64
		allCommits          []commitRef
		entrypointLog       string
		policyVerified      = true
		policyDetail        string
		firstErr            string
	)

	waveStart := time.Now()
	var wg sync.WaitGroup
	for idx := 0; idx < n; idx++ {
		wg.Add(1)
		go func(workerIdx int) {
			defer wg.Done()
			name := fmt.Sprintf("mx-%s-%s-w%02d", shortCellTag(spec.ID), cfg.RunID, workerIdx)
			repoID := fmt.Sprintf("%s-%s", cfg.DemoProject, name)
			script := buildBootAndCommitScript(spec, workerIdx, cfg.CommitsPerSandbox)
			env := map[string]string{
				"JJ_SERVER_URL":          cfg.jjServerInClusterURL(),
				"JJ_SERVER_PROJECT":      cfg.DemoProject,
				"JJ_SERVER_REPO":         repoID,
				"JJ_SERVER_BASE":         cfg.DemoBaseCommit,
				"JJ_SERVER_CLIENT_MODE":  spec.ClientFlavor,
				"JJ_SERVER_MOUNT_MODE":   spec.MountMode,
				"JJ_SERVER_CACHE_SOCKET": cfg.CacheSocketPath,
			}
			outcome := launcher.Run(ctx, SandboxRequest{
				Name:                name,
				Script:              script,
				Env:                 env,
				Image:               agentImage,
				CPULimit:            "1000m",
				MemoryLimit:         "1280Mi",
				MountCacheSocket:    spec.OrchestratorMode == OrchestratorK8s && cfg.CacheSocketPath != "",
				CacheSocketHostPath: cfg.CacheSocketPath,
				Timeout:             6 * time.Minute,
			})

			mu.Lock()
			defer mu.Unlock()
			if entrypointLog == "" && outcome.CombinedOutput != "" {
				entrypointLog = outcome.CombinedOutput
			}
			if policyDetail == "" && outcome.PolicyDetail != "" {
				policyDetail = outcome.PolicyDetail
			}
			if !outcome.PolicyVerified {
				policyVerified = false
			}
			if outcome.Err != nil {
				bootRes.Failed++
				if firstErr == "" {
					firstErr = fmt.Sprintf("worker %02d: %v (tail=%q)", workerIdx, outcome.Err, shortTail(outcome.CombinedOutput, 240))
				}
				return
			}
			var payload workerBootCommitPayload
			if err := extractDelimitedJSON(outcome.CombinedOutput, "===MATRIX_JSON_BEGIN===", "===MATRIX_JSON_END===", &payload); err != nil {
				bootRes.Failed++
				if firstErr == "" {
					firstErr = fmt.Sprintf("worker %02d JSON parse: %v", workerIdx, err)
				}
				return
			}
			bootRes.Succeeded++
			if outcome.ClockSkewClamped {
				bootRes.ClockSkewClampedCount++
			}
			bootSamples = append(bootSamples, outcome.BootMs)
			if spec.OrchestratorMode == OrchestratorSubstrate {
				resumeOnlySamples = append(resumeOnlySamples, outcome.ResumeOnlyMs)
				resumeToExecSamples = append(resumeToExecSamples, outcome.ResumeToExecMs)
			}
			initSamples = append(initSamples, payload.WorkspaceInitMs)
			readySamples = append(readySamples, Round2(outcome.BootMs+payload.WorkspaceInitMs))
			commitLatencies = append(commitLatencies, payload.CommitLatMs...)
			if payload.CommitWallSec > 0 {
				commitWallSecs = append(commitWallSecs, payload.CommitWallSec)
			}
			for _, cid := range payload.CommitIDs {
				allCommits = append(allCommits, commitRef{RepoID: repoID, CommitID: cid})
			}
		}(idx)
	}
	wg.Wait()
	waveWallSec := time.Since(waveStart).Seconds()

	if sl, ok := launcher.(*SubstrateLauncher); ok {
		bootRes.PrimeActorCreateToRunningMs = sl.TemplatePrimeMs()
		bootRes.PrimeActorDeleteMs = sl.TemplatePrimeDeleteMs()
		bootRes.ControlPlaneClient = sl.ControlPlaneClient()
		bootRes.ControlPlaneSetupMs = sl.ControlPlaneSetupMs()
		bootRes.ImagePrepullMs = sl.ImagePrepullMs()
		bootRes.ImagePrepullActors = sl.ImagePrepullActors()
		bootRes.ImagePrepullNodes = sl.ImagePrepullNodes()
	}
	bootRes.SandboxBootMs = ComputeStats(bootSamples)
	bootRes.ResumeOnlyMs = ComputeStats(resumeOnlySamples)
	bootRes.ResumeToExecMs = ComputeStats(resumeToExecSamples)
	bootRes.WorkspaceInitMs = ComputeStats(initSamples)
	bootRes.TotalReadyMs = ComputeStats(readySamples)
	bootRes.Error = firstErr
	bootRes.Passed = bootRes.Succeeded == n && bootRes.Failed == 0

	// Verify persisted commit OIDs against real jj-server BackendService/ReadCommit.
	persisted, verifyErr := verifyCommitsPersistedNative(ctx, nativeRPC.Backend, seedTok, allCommits)
	commitRes.TotalCommitsPersisted = persisted
	commitRes.LostCommits = commitRes.ExpectedCommits - persisted
	if commitRes.LostCommits < 0 {
		commitRes.LostCommits = 0
	}
	commitRes.WallSeconds = Round2(waveWallSec)
	commitRes.WaveWallCommitsPerSec = ComputeRate(persisted, waveWallSec)
	commitRes.CommitsPerSec = commitRes.WaveWallCommitsPerSec
	commitRes.CommitOnlyWallSeconds, commitRes.CommitOnlyCommitsPerSec = ComputeCommitOnlyThroughput(persisted, commitWallSecs)
	commitRes.CommitLatencyMs = ComputeStats(commitLatencies)
	commitRes.VerifiedViaServer = verifyErr == nil && persisted == len(allCommits)
	if verifyErr != nil {
		commitRes.Error = verifyErr.Error()
	} else if firstErr != "" {
		commitRes.Error = firstErr
	}
	commitRes.Passed = bootRes.Passed && commitRes.VerifiedViaServer &&
		commitRes.TotalCommitsPersisted == commitRes.ExpectedCommits && commitRes.LostCommits == 0

	return bootRes, commitRes, entrypointLog, policyVerified, policyDetail
}

func verifyCommitsPersistedNative(ctx context.Context, backend backendpb.BackendServiceClient, token string, refs []commitRef) (int, error) {
	if len(refs) == 0 {
		return 0, nil
	}
	authCtx := withBearerAuth(ctx, token)
	persisted := 0
	var firstErr error
	for _, ref := range refs {
		rawBytes, err := hex.DecodeString(strings.TrimSpace(ref.CommitID))
		if err != nil || len(rawBytes) == 0 {
			if firstErr == nil {
				firstErr = fmt.Errorf("invalid commit hex %q: %v", ref.CommitID, err)
			}
			continue
		}
		_, callErr := backend.ReadCommit(authCtx, &backendpb.ReadCommitRequest{
			RepoId:   ref.RepoID,
			CommitId: rawBytes,
		})
		if callErr != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("ReadCommit(%s, %s): %v", ref.RepoID, shortOID(ref.CommitID), callErr)
			}
			continue
		}
		persisted++
	}
	return persisted, firstErr
}

func buildReadCommitPayload(repoID, commitHex string) (map[string]any, error) {
	repo := strings.TrimSpace(repoID)
	if repo == "" {
		return nil, fmt.Errorf("repo_id must not be empty")
	}
	rawBytes, err := hex.DecodeString(strings.TrimSpace(commitHex))
	if err != nil || len(rawBytes) == 0 {
		return nil, fmt.Errorf("invalid commit hex %q: %v", commitHex, err)
	}
	return map[string]any{
		"repo_id":   repo,
		"commit_id": base64.StdEncoding.EncodeToString(rawBytes),
	}, nil
}

func buildBootAndCommitScript(spec ModalitySpec, workerIdx, commits int) string {
	return fmt.Sprintf(`set -euo pipefail
export WORKER_IDX=%d
export COMMITS_COUNT=%d
export CLIENT_FLAVOR=%s
export MOUNT_MODE=%s
WS="/workspace/ws"
mkdir -p "${WS}"

run_inner_bench() {
  python3 - <<'PY'
import json, os, pathlib, re, subprocess, time

ws = pathlib.Path("/workspace/ws")
worker_idx = int(os.environ["WORKER_IDX"])
commits = int(os.environ["COMMITS_COUNT"])
init_ms = float(os.environ["MATRIX_INIT_MS"])
hex_re = re.compile(r"\b([0-9a-f]{40}|[0-9a-f]{64})\b")

target_file = ws / "shop" / "core" / "core.py"
if not target_file.is_file():
    target_file = ws / f"matrix_worker_{worker_idx:02d}.py"
    target_file.write_text("# real base init\n", encoding="utf-8")

latencies = []
commit_ids = []
errors = 0
t_commit_start = time.monotonic()
for seq in range(1, commits + 1):
    with open(target_file, "a", encoding="utf-8") as fh:
        fh.write(f"\n# matrix-bench worker={worker_idx:02d} seq={seq}\n")
    t0 = time.monotonic()
    proc = subprocess.run(
        ["jj", "commit", "-m", f"matrix bench w{worker_idx:02d} #{seq}"],
        cwd=str(ws),
        capture_output=True,
        text=True,
        check=False,
    )
    dt_ms = round((time.monotonic() - t0) * 1000.0, 2)
    if proc.returncode != 0:
        errors += 1
        continue
    lp = subprocess.run(
        ["jj", "log", "-r", "@-", "--no-graph", "-T", "commit_id"],
        cwd=str(ws),
        capture_output=True,
        text=True,
        check=False,
    )
    m = hex_re.search(lp.stdout) or hex_re.search(proc.stdout + "\n" + proc.stderr)
    if not m:
        errors += 1
        continue
    latencies.append(dt_ms)
    commit_ids.append(m.group(1))

wall_s = round(time.monotonic() - t_commit_start, 3)
print("===MATRIX_JSON_BEGIN===")
print(json.dumps({
    "workspace_init_ms": round(init_ms, 2),
    "commit_latencies_ms": latencies,
    "commit_ids": commit_ids,
    "commit_wall_sec": wall_s,
    "errors": errors,
}))
print("===MATRIX_JSON_END===")
raise SystemExit(0 if errors == 0 and len(commit_ids) == commits else 1)
PY
}

if [[ "${CLIENT_FLAVOR}" == "jj-lite" && "${MOUNT_MODE}" == "fuse" ]]; then
  ST="/tmp/jj-vfs-w${WORKER_IDX}"
  mkdir -p "${ST}"
  T0_NS="$(date +%%s%%N)"
  export T0_NS
  vfs_args=(
    run
    --mountpoint "${WS}"
    --server "${JJ_SERVER_URL}"
    --project "${JJ_SERVER_PROJECT}"
    --repo "${JJ_SERVER_REPO}"
    --base-commit "${JJ_SERVER_BASE}"
    --state-dir "${ST}"
    --control-socket "${ST}/vfs.sock"
    --ready-file "${ST}/ready.json"
  )
  if [[ -n "${JJ_SERVER_CACHE_SOCKET:-}" && -S "${JJ_SERVER_CACHE_SOCKET}" ]]; then
    vfs_args+=(--cache-socket "${JJ_SERVER_CACHE_SOCKET}")
  fi
  export -f run_inner_bench
  exec jj-vfs "${vfs_args[@]}" -- bash -lc '
    set -euo pipefail
    stat /workspace/ws/shop/core/core.py >/dev/null 2>&1 || stat /workspace/ws >/dev/null
    T1_NS="$(date +%%s%%N)"
    MATRIX_INIT_MS="$(python3 -c "print(round(max(0, (${T1_NS} - ${T0_NS})) / 1e6, 2))")"
    export MATRIX_INIT_MS
    run_inner_bench
  '
else
  T0_NS="$(date +%%s%%N)"
  init_args=(
    server init
    --server "${JJ_SERVER_URL}"
    --project "${JJ_SERVER_PROJECT}"
    --repo "${JJ_SERVER_REPO}"
    --base "${JJ_SERVER_BASE}"
  )
  if [[ -n "${JJ_SERVER_CACHE_SOCKET:-}" && -S "${JJ_SERVER_CACHE_SOCKET}" ]]; then
    init_args+=(--cache-socket "${JJ_SERVER_CACHE_SOCKET}")
  fi
  init_args+=("${WS}")
  jj "${init_args[@]}" >&2
  stat "${WS}/shop/core/core.py" >/dev/null 2>&1 || stat "${WS}" >/dev/null
  T1_NS="$(date +%%s%%N)"
  MATRIX_INIT_MS="$(python3 -c "print(round(max(0, (${T1_NS} - ${T0_NS})) / 1e6, 2))")"
  export MATRIX_INIT_MS
  run_inner_bench
fi
`, workerIdx, commits, spec.ClientFlavor, spec.MountMode)
}

func runReconcileOpHeadsBench(
	ctx context.Context,
	cfg CellRunConfig,
	spec ModalitySpec,
	nativeRPC *NativeGRPCClients,
	seedTok string,
) ReconcileResult {
	writers := cfg.Concurrency
	if writers < 2 {
		writers = 2
	}
	res := ReconcileResult{
		Concurrency:  writers,
		Rounds:       cfg.ReconcileRounds,
		SharedRepoID: fmt.Sprintf("%s-rec-%s-%s", cfg.DemoProject, shortCellTag(spec.ID), cfg.RunID),
	}
	if nativeRPC == nil || nativeRPC.Backend == nil || nativeRPC.OpStore == nil || nativeRPC.StoreExt == nil {
		res.Error = "native gRPC clients unavailable for ReconcileOpHeads benchmark"
		return res
	}
	baseCommitBytes, err := hex.DecodeString(strings.TrimSpace(cfg.DemoBaseCommit))
	if err != nil || len(baseCommitBytes) == 0 {
		res.Error = fmt.Sprintf("invalid DemoBaseCommit hex %q: %v", cfg.DemoBaseCommit, err)
		return res
	}

	authCtx := withBearerAuth(ctx, seedTok)
	rootOpID := make([]byte, 16)
	var latencies []float64
	var allCommitted []commitRef
	var firstErr string
	postHeadsAllSingle := true
	lastPostHeads := 0

	for round := 1; round <= cfg.ReconcileRounds; round++ {
		sharedRepo := fmt.Sprintf("%s-r%d", res.SharedRepoID, round)
		if _, err := nativeRPC.StoreExt.EnsureRepository(authCtx, &jjserverv1.EnsureRepositoryRequest{
			ProjectId: cfg.DemoProject,
			RepoId:    sharedRepo,
		}); err != nil {
			if firstErr == "" {
				firstErr = fmt.Sprintf("EnsureRepository(%s) round %d: %v", sharedRepo, round, err)
			}
			continue
		}

		baseCommitResp, err := nativeRPC.Backend.ReadCommit(authCtx, &backendpb.ReadCommitRequest{
			RepoId:   sharedRepo,
			CommitId: baseCommitBytes,
		})
		if err != nil || baseCommitResp.GetCommit() == nil || len(baseCommitResp.GetCommit().GetRootTreeId()) == 0 {
			if firstErr == "" {
				firstErr = fmt.Sprintf("ReadCommit(base=%s) round %d: %v", shortOID(cfg.DemoBaseCommit), round, err)
			}
			continue
		}
		baseRootTrees := baseCommitResp.GetCommit().GetRootTreeId()

		// Create a shared base operation head so all concurrent writers diverge from
		// the exact same parent operation without any trailing client auto-reconcile.
		nowMs := time.Now().UTC().UnixMilli()
		baseViewResp, err := nativeRPC.OpStore.WriteView(authCtx, &opstorepb.WriteViewRequest{
			RepoId: sharedRepo,
			View: &opstorepb.View{
				HeadIds: [][]byte{baseCommitBytes},
			},
		})
		if err != nil || len(baseViewResp.GetViewId()) == 0 {
			if firstErr == "" {
				firstErr = fmt.Sprintf("WriteView(base) round %d: %v", round, err)
			}
			continue
		}
		baseOpResp, err := nativeRPC.OpStore.WriteOperation(authCtx, &opstorepb.WriteOperationRequest{
			RepoId: sharedRepo,
			Operation: &opstorepb.Operation{
				ViewId:  baseViewResp.GetViewId(),
				Parents: [][]byte{rootOpID},
				Metadata: &opstorepb.OperationMetadata{
					StartTimeMillis: nowMs,
					EndTimeMillis:   nowMs,
					Description:     fmt.Sprintf("matrix reconcile base %s r%d", spec.ID, round),
					Hostname:        "modality-matrix",
					Username:        "matrix-reconcile",
				},
			},
		})
		if err != nil || len(baseOpResp.GetOperationId()) == 0 {
			if firstErr == "" {
				firstErr = fmt.Sprintf("WriteOperation(base) round %d: %v", round, err)
			}
			continue
		}
		baseOpID := baseOpResp.GetOperationId()
		if _, err := nativeRPC.OpStore.UpdateOpHeads(authCtx, &opstorepb.UpdateOpHeadsRequest{
			RepoId:       sharedRepo,
			OldOpHeadIds: [][]byte{rootOpID},
			NewOpHeadId:  baseOpID,
		}); err != nil {
			if firstErr == "" {
				firstErr = fmt.Sprintf("UpdateOpHeads(base) round %d: %v", round, err)
			}
			continue
		}

		// Phase A: concurrently create distinct sibling commits, views, and operations
		// all parented on baseOpID.
		type preparedSibling struct {
			workerIdx int
			commitID  []byte
			commitHex string
			opID      []byte
		}
		prepared := make([]preparedSibling, 0, writers)
		var prepMu sync.Mutex
		var prepWG sync.WaitGroup
		var roundPrepErr string
		for w := 0; w < writers; w++ {
			prepWG.Add(1)
			go func(workerIdx int) {
				defer prepWG.Done()
				changeID := make([]byte, 16)
				binary.BigEndian.PutUint64(changeID[0:8], uint64(round))
				binary.BigEndian.PutUint64(changeID[8:16], uint64(workerIdx+1))
				ts := &backendpb.Timestamp{MillisSinceEpoch: nowMs + int64(workerIdx), TzOffset: 0}
				sig := &backendpb.Signature{
					Name:      "matrix-reconcile",
					Email:     fmt.Sprintf("matrix-w%02d@jj-server.local", workerIdx),
					Timestamp: ts,
				}
				cResp, cErr := nativeRPC.Backend.WriteCommit(authCtx, &backendpb.WriteCommitRequest{
					RepoId: sharedRepo,
					Commit: &backendpb.Commit{
						ChangeId:        changeID,
						ParentCommitIds: [][]byte{baseCommitBytes},
						RootTreeId:      baseRootTrees,
						Description:     fmt.Sprintf("matrix reconcile %s r%d w%02d (%s)", spec.ID, round, workerIdx, cfg.RunID),
						Author:          sig,
						Committer:       sig,
					},
				})
				if cErr != nil || len(cResp.GetCommitId()) == 0 {
					prepMu.Lock()
					if roundPrepErr == "" {
						roundPrepErr = fmt.Sprintf("WriteCommit r%d w%02d: %v", round, workerIdx, cErr)
					}
					prepMu.Unlock()
					return
				}
				sibCommitID := cResp.GetCommitId()
				wsName := fmt.Sprintf("rec-r%d-w%02d", round, workerIdx)
				vResp, vErr := nativeRPC.OpStore.WriteView(authCtx, &opstorepb.WriteViewRequest{
					RepoId: sharedRepo,
					View: &opstorepb.View{
						HeadIds:     [][]byte{sibCommitID},
						WcCommitIds: map[string][]byte{wsName: sibCommitID},
					},
				})
				if vErr != nil || len(vResp.GetViewId()) == 0 {
					prepMu.Lock()
					if roundPrepErr == "" {
						roundPrepErr = fmt.Sprintf("WriteView r%d w%02d: %v", round, workerIdx, vErr)
					}
					prepMu.Unlock()
					return
				}
				oResp, oErr := nativeRPC.OpStore.WriteOperation(authCtx, &opstorepb.WriteOperationRequest{
					RepoId: sharedRepo,
					Operation: &opstorepb.Operation{
						ViewId:  vResp.GetViewId(),
						Parents: [][]byte{baseOpID},
						Metadata: &opstorepb.OperationMetadata{
							StartTimeMillis: nowMs + int64(workerIdx),
							EndTimeMillis:   nowMs + int64(workerIdx),
							Description:     fmt.Sprintf("matrix sibling op r%d w%02d", round, workerIdx),
							WorkspaceName:   &wsName,
							Hostname:        "modality-matrix",
							Username:        "matrix-reconcile",
						},
					},
				})
				if oErr != nil || len(oResp.GetOperationId()) == 0 {
					prepMu.Lock()
					if roundPrepErr == "" {
						roundPrepErr = fmt.Sprintf("WriteOperation r%d w%02d: %v", round, workerIdx, oErr)
					}
					prepMu.Unlock()
					return
				}
				prepMu.Lock()
				prepared = append(prepared, preparedSibling{
					workerIdx: workerIdx,
					commitID:  sibCommitID,
					commitHex: hex.EncodeToString(sibCommitID),
					opID:      oResp.GetOperationId(),
				})
				prepMu.Unlock()
			}(w)
		}
		prepWG.Wait()
		if roundPrepErr != "" || len(prepared) != writers {
			if firstErr == "" {
				if roundPrepErr != "" {
					firstErr = roundPrepErr
				} else {
					firstErr = fmt.Sprintf("reconcile r%d prepared %d/%d sibling ops", round, len(prepared), writers)
				}
			}
			continue
		}

		// Phase B: release all writers simultaneously via channel barrier to publish
		// divergent sibling op heads replacing baseOpID without client reconciliation.
		startCh := make(chan struct{})
		var pubMu sync.Mutex
		var pubWG sync.WaitGroup
		var roundPubErr string
		roundExpected := make(map[string]bool, len(prepared))
		for _, sib := range prepared {
			roundExpected[sib.commitHex] = true
			allCommitted = append(allCommitted, commitRef{RepoID: sharedRepo, CommitID: sib.commitHex})
			pubWG.Add(1)
			go func(s preparedSibling) {
				defer pubWG.Done()
				<-startCh
				if _, uErr := nativeRPC.OpStore.UpdateOpHeads(authCtx, &opstorepb.UpdateOpHeadsRequest{
					RepoId:       sharedRepo,
					OldOpHeadIds: [][]byte{baseOpID},
					NewOpHeadId:  s.opID,
				}); uErr != nil {
					pubMu.Lock()
					if roundPubErr == "" {
						roundPubErr = fmt.Sprintf("UpdateOpHeads r%d w%02d: %v", round, s.workerIdx, uErr)
					}
					pubMu.Unlock()
				}
			}(sib)
		}
		close(startCh)
		pubWG.Wait()
		if roundPubErr != "" {
			if firstErr == "" {
				firstErr = roundPubErr
			}
			continue
		}

		// Fail-closed GetOpHeads verification before reconciliation: MUST observe > 1 head.
		preHeads, _, preErr := countOpHeadsNative(ctx, nativeRPC.OpStore, seedTok, sharedRepo)
		if preErr != nil {
			if firstErr == "" {
				firstErr = fmt.Sprintf("GetOpHeads(pre) round %d: %v", round, preErr)
			}
			continue
		}
		if preHeads > res.PreReconcileMaxHeads {
			res.PreReconcileMaxHeads = preHeads
		}
		if preHeads <= 1 {
			if firstErr == "" {
				firstErr = fmt.Sprintf("reconcile round %d did not produce divergent op heads (pre_heads=%d)", round, preHeads)
			}
			continue
		}

		// Time native Go gRPC StoreExt/ReconcileOpHeads (zero subprocess overhead).
		t0 := time.Now()
		recResp, recErr := nativeRPC.StoreExt.ReconcileOpHeads(authCtx, &jjserverv1.ReconcileOpHeadsRequest{
			ProjectId: cfg.DemoProject,
			RepoId:    sharedRepo,
		})
		dtMs := Round2(float64(time.Since(t0).Microseconds()) / 1000.0)
		if recErr != nil {
			if firstErr == "" {
				firstErr = fmt.Sprintf("ReconcileOpHeads round %d: %v", round, recErr)
			}
			continue
		}
		latencies = append(latencies, dtMs)

		// Do NOT count single-head no-op fast paths (reconciled=false, merged_head_count=1).
		if recResp.GetReconciled() && recResp.GetMergedHeadCount() >= 2 {
			res.ReconciledRounds++
			res.MergedHeadCount += int(recResp.GetMergedHeadCount())
		} else if firstErr == "" {
			firstErr = fmt.Sprintf("ReconcileOpHeads round %d returned no-op (reconciled=%v, merged_head_count=%d)",
				round, recResp.GetReconciled(), recResp.GetMergedHeadCount())
		}

		postHeads, postHeadIDs, postErr := countOpHeadsNative(ctx, nativeRPC.OpStore, seedTok, sharedRepo)
		if postErr != nil {
			postHeadsAllSingle = false
			lastPostHeads = 0
			if firstErr == "" {
				firstErr = fmt.Sprintf("GetOpHeads(post) round %d: %v", round, postErr)
			}
			continue
		}
		lastPostHeads = postHeads
		if postHeads != 1 {
			postHeadsAllSingle = false
			if firstErr == "" {
				firstErr = fmt.Sprintf("reconcile round %d left %d op heads (want 1)", round, postHeads)
			}
			continue
		}

		// Verify the winning reconciled operation view retains every sibling commit from this round.
		winningOpID := recResp.GetOpHeadId()
		if len(winningOpID) == 0 && len(postHeadIDs) == 1 {
			winningOpID = postHeadIDs[0]
		}
		opResp, opErr := nativeRPC.OpStore.ReadOperation(authCtx, &opstorepb.ReadOperationRequest{
			RepoId:      sharedRepo,
			OperationId: winningOpID,
		})
		if opErr != nil || opResp.GetOperation() == nil || len(opResp.GetOperation().GetViewId()) == 0 {
			if firstErr == "" {
				firstErr = fmt.Sprintf("ReadOperation(post) round %d: %v", round, opErr)
			}
			continue
		}
		viewResp, viewErr := nativeRPC.OpStore.ReadView(authCtx, &opstorepb.ReadViewRequest{
			RepoId: sharedRepo,
			ViewId: opResp.GetOperation().GetViewId(),
		})
		if viewErr != nil || viewResp.GetView() == nil {
			if firstErr == "" {
				firstErr = fmt.Sprintf("ReadView(post) round %d: %v", round, viewErr)
			}
			continue
		}
		mergedHeads := make(map[string]bool, len(viewResp.GetView().GetHeadIds()))
		for _, hid := range viewResp.GetView().GetHeadIds() {
			mergedHeads[strings.ToLower(hex.EncodeToString(hid))] = true
		}
		for expHex := range roundExpected {
			if !mergedHeads[strings.ToLower(expHex)] {
				if firstErr == "" {
					firstErr = fmt.Sprintf("reconcile round %d reconciled view dropped sibling commit %s", round, shortOID(expHex))
				}
				break
			}
		}
	}

	if postHeadsAllSingle && cfg.ReconcileRounds > 0 && lastPostHeads == 1 {
		res.PostReconcileHeads = 1
	} else {
		res.PostReconcileHeads = lastPostHeads
	}

	res.ExpectedCommits = writers * cfg.ReconcileRounds
	reachable, verifyErr := verifyCommitsPersistedNative(ctx, nativeRPC.Backend, seedTok, allCommitted)
	res.ReachableCommits = reachable
	res.LostCommits = res.ExpectedCommits - reachable
	if res.LostCommits < 0 {
		res.LostCommits = 0
	}
	res.LatencyMs = ComputeStats(latencies)
	if verifyErr != nil && firstErr == "" {
		firstErr = verifyErr.Error()
	}
	res.Error = firstErr
	res.Passed = res.PreReconcileMaxHeads > 1 &&
		res.ReconciledRounds == cfg.ReconcileRounds &&
		len(latencies) == cfg.ReconcileRounds &&
		res.PostReconcileHeads == 1 &&
		res.LostCommits == 0 &&
		res.ReachableCommits == res.ExpectedCommits &&
		firstErr == ""
	return res
}

func countOpHeadsNative(ctx context.Context, opStore opstorepb.OpStoreServiceClient, token, repoID string) (int, [][]byte, error) {
	if opStore == nil {
		return 0, nil, fmt.Errorf("OpStoreService client is nil")
	}
	resp, err := opStore.GetOpHeads(withBearerAuth(ctx, token), &opstorepb.GetOpHeadsRequest{
		RepoId: repoID,
	})
	if err != nil {
		return 0, nil, err
	}
	heads := resp.GetOpHeadIds()
	return len(heads), heads, nil
}

func runLargeBlobColdReadBench(
	ctx context.Context,
	cfg CellRunConfig,
	spec ModalitySpec,
	launcher SandboxLauncher,
	agentImage, workDir string,
	rpc *GRPCClient,
	seedTok string,
) LargeBlobResult {
	res := LargeBlobResult{
		ProjectID:      cfg.LinuxProject,
		RepoID:         cfg.LinuxRepo,
		CommitID:       cfg.LinuxCommit,
		TreeID:         cfg.LinuxTree,
		BlobPath:       cfg.LargeBlobPath,
		ExpectedBytes:  cfg.LargeBlobExpectedSize,
		ExpectedSHA256: cfg.LargeBlobExpectedSHA,
	}

	serverBefore, err := SampleServerVmRSSMiB(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace)
	if err != nil {
		res.Error = "sampling pre-read server VmRSS: " + err.Error()
		return res
	}
	statzBefore, _ := SampleStatzTotals(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, cfg.LinuxProject, workDir)

	name := fmt.Sprintf("mx-%s-%s-blob", shortCellTag(spec.ID), cfg.RunID)
	// Use an actor-scoped repo under linux-vfs-gate so strict Substrate Actor JWT ACL
	// (repo_id.ends_with(actorName)) passes while reading the exact shared Linux 7.4-rc5
	// commit/tree/blob objects stored in project linux-vfs-gate.
	blobRepo := fmt.Sprintf("%s-%s", cfg.LinuxRepo, name)
	if spec.ClientFlavor == ClientFlavorJJ && rpc != nil && seedTok != "" {
		// Pre-index cfg.LinuxCommit in blobRepo's remote op_heads so `jj` can
		// resolve `-r <commit>` without unpacking 97,388 unrelated Linux tree files.
		if wsOut, _, wsErr := rpc.Call(ctx, seedTok, "jjserver.v1.Workspaces/OpenWorkspace", map[string]any{
			"project_id":     cfg.LinuxProject,
			"repo_id":        blobRepo,
			"name":           "seed-idx",
			"base_commit_id": cfg.LinuxCommit,
		}); wsErr == nil {
			var openResp struct {
				WorkspaceID string `json:"workspaceId"`
			}
			if json.Unmarshal([]byte(wsOut), &openResp) == nil && openResp.WorkspaceID != "" {
				defer func(wsID string) {
					_, _, _ = rpc.Call(ctx, seedTok, "jjserver.v1.Workspaces/CloseWorkspace", map[string]any{
						"workspace_id": wsID,
					})
				}(openResp.WorkspaceID)
			}
		}
	}

	script := buildLargeBlobColdReadScript(spec, cfg)
	// Deliberately omit JJ_SERVER_CACHE_SOCKET so this measures true cold server+S3 blob read.
	env := map[string]string{
		"JJ_SERVER_URL":         cfg.jjServerInClusterURL(),
		"JJ_SERVER_PROJECT":     cfg.LinuxProject,
		"JJ_SERVER_REPO":        blobRepo,
		"JJ_SERVER_CLIENT_MODE": spec.ClientFlavor,
		"JJ_SERVER_MOUNT_MODE":  spec.MountMode,
	}
	outcome := launcher.Run(ctx, SandboxRequest{
		Name:             name,
		Script:           script,
		Env:              env,
		Image:            agentImage,
		CPULimit:         "1000m",
		MemoryLimit:      "1280Mi",
		MountCacheSocket: false,
		Timeout:          4 * time.Minute,
	})

	serverAfter, errAfter := SampleServerVmRSSMiB(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace)
	statzAfter, _ := SampleStatzTotals(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, cfg.LinuxProject, workDir)

	res.ServerVmRSSBeforeMiB = serverBefore
	if errAfter == nil {
		res.ServerVmRSSAfterMiB = serverAfter
		res.ServerVmRSSDeltaMiB = Round2(serverAfter - serverBefore)
	}
	res.StatzBlobBytesDelta = statzAfter.BlobBytesServedTotal - statzBefore.BlobBytesServedTotal

	if outcome.Err != nil {
		res.Error = fmt.Sprintf("%v (tail=%q)", outcome.Err, shortTail(outcome.CombinedOutput, 240))
		return res
	}
	var parsed struct {
		ActualBytes       int64   `json:"actual_bytes"`
		SHA256            string  `json:"sha256"`
		ColdReadLatencyMs float64 `json:"cold_read_latency_ms"`
		AgentRSSBeforeKB  int64   `json:"agent_rss_before_kb"`
		AgentRSSAfterKB   int64   `json:"agent_rss_after_kb"`
	}
	if err := extractDelimitedJSON(outcome.CombinedOutput, "===MATRIX_JSON_BEGIN===", "===MATRIX_JSON_END===", &parsed); err != nil {
		res.Error = "parsing large-blob JSON: " + err.Error()
		return res
	}

	res.ActualBytes = parsed.ActualBytes
	res.SHA256 = parsed.SHA256
	res.ColdReadLatencyMs = Round2(parsed.ColdReadLatencyMs)
	res.AgentVmRSSBeforeMiB = KBToMiB(parsed.AgentRSSBeforeKB)
	res.AgentVmRSSAfterMiB = KBToMiB(parsed.AgentRSSAfterKB)
	res.AgentVmRSSDeltaMiB = Round2(res.AgentVmRSSAfterMiB - res.AgentVmRSSBeforeMiB)

	shaMatch := res.ExpectedSHA256 == "" || strings.EqualFold(res.SHA256, res.ExpectedSHA256)
	res.Passed = res.ActualBytes == res.ExpectedBytes && res.SHA256 != "" && shaMatch && res.ColdReadLatencyMs > 0
	if !res.Passed && res.Error == "" {
		res.Error = fmt.Sprintf("bytes=%d (want %d) sha=%q (want %q)", res.ActualBytes, res.ExpectedBytes, res.SHA256, res.ExpectedSHA256)
	}
	return res
}

func buildLargeBlobColdReadScript(spec ModalitySpec, cfg CellRunConfig) string {
	return fmt.Sprintf(`set -euo pipefail
export MATRIX_CLIENT_FLAVOR=%q
export MATRIX_LINUX_COMMIT=%q
export MATRIX_LINUX_TREE=%q
export MATRIX_BLOB_PATH=%q
export MATRIX_WS_TAG=%q

python3 - <<'PY'
import hashlib, json, os, resource, subprocess, time

flavor = os.environ["MATRIX_CLIENT_FLAVOR"]
server = os.environ["JJ_SERVER_URL"]
project = os.environ["JJ_SERVER_PROJECT"]
repo = os.environ["JJ_SERVER_REPO"]
commit = os.environ["MATRIX_LINUX_COMMIT"]
tree = os.environ["MATRIX_LINUX_TREE"]
blob_path = os.environ["MATRIX_BLOB_PATH"]
ws_tag = os.environ["MATRIX_WS_TAG"]

def read_proc_rss_kb(pid: int) -> int:
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except OSError:
        return 0
    return 0

if flavor == "jj-lite":
    mnt = "/workspace/linux-mnt"
    st = "/tmp/linux-vfs-state"
    sock = "/tmp/linux-vfs.sock"
    ready = "/tmp/linux-vfs-ready.json"
    result_file = "/tmp/linux-vfs-read-result.json"
    for d in (mnt, st):
        os.makedirs(d, exist_ok=True)
    inner_reader = (
        "import hashlib, json, os, sys, time\n"
        "mnt, rel, ready_path, out_path = sys.argv[1:5]\n"
        "def rss_kb(pid):\n"
        "  try:\n"
        "    for ln in open(f'/proc/{pid}/status'):\n"
        "      if ln.startswith('VmRSS:'): return int(ln.split()[1])\n"
        "  except OSError:\n"
        "    return 0\n"
        "  return 0\n"
        "rm = json.load(open(ready_path))\n"
        "vfs_pid = int(rm.get('pid', 0))\n"
        "r0 = rss_kb(vfs_pid)\n"
        "t0 = time.monotonic()\n"
        "h = hashlib.sha256()\n"
        "n = 0\n"
        "with open(os.path.join(mnt, rel), 'rb') as f:\n"
        "  while True:\n"
        "    c = f.read(1048576)\n"
        "    if not c: break\n"
        "    n += len(c)\n"
        "    h.update(c)\n"
        "dt_ms = (time.monotonic() - t0) * 1000.0\n"
        "r1 = rss_kb(vfs_pid)\n"
        "open(out_path, 'w', encoding='utf-8').write(json.dumps({'bytes': n, 'sha256': h.hexdigest(), 'ms': dt_ms, 'rss_before': r0, 'rss_after': r1}))\n"
    )
    subprocess.run(
        [
            "jj-vfs", "run",
            "--mountpoint", mnt,
            "--server", server,
            "--project", project,
            "--repo", repo,
            "--workspace-id", f"{repo}/{ws_tag}",
            "--base-commit", commit,
            "--base-tree", tree,
            "--state-dir", st,
            "--control-socket", sock,
            "--ready-file", ready,
            "--no-flush-on-exit",
            "--",
            "python3", "-c", inner_reader, mnt, blob_path, ready, result_file,
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    read_doc = json.load(open(result_file, encoding="utf-8"))
    actual_bytes = int(read_doc["bytes"])
    digest = read_doc["sha256"]
    read_ms = float(read_doc["ms"])
    rss_before = int(read_doc["rss_before"])
    rss_after = int(read_doc["rss_after"])
else:
    ws = "/workspace/linux-jj"
    os.makedirs(ws, exist_ok=True)
    # Bind jj workspace on root commit so 97,388 unrelated files are not unpacked,
    # then cold-read the real 24 MB Linux 7.4-rc5 blob via JjServerBackend::read_file.
    subprocess.run(
        [
            "jj", "server", "init",
            "--server", server,
            "--project", project,
            "--repo", repo,
            "--workspace", ws_tag,
            "--base", "0" * 40,
            ws,
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    # Measure baseline jj RSS on metadata-only command before large-blob read.
    subprocess.run(["jj", "-R", ws, "--ignore-working-copy", "log", "-r", "@", "--no-graph", "-T", "commit_id"], check=True, stdout=subprocess.DEVNULL)
    rss_before = int(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)

    t0 = time.monotonic()
    p = subprocess.Popen(
        ["jj", "-R", ws, "--ignore-working-copy", "file", "show", "-r", commit, f"root:{blob_path}"],
        cwd=ws,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    h = hashlib.sha256()
    actual_bytes = 0
    peak_rss = rss_before
    assert p.stdout is not None
    while True:
        chunk = p.stdout.read(1048576)
        if not chunk:
            break
        actual_bytes += len(chunk)
        h.update(chunk)
        cur_rss = read_proc_rss_kb(p.pid)
        if cur_rss > peak_rss:
            peak_rss = cur_rss
    _, stderr_bytes = p.communicate()
    read_ms = (time.monotonic() - t0) * 1000.0
    if p.returncode != 0:
        raise RuntimeError(f"jj file show failed ({p.returncode}): {stderr_bytes.decode('utf-8', 'replace')}")
    rusage_rss = int(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)
    rss_after = max(peak_rss, rusage_rss)
    digest = h.hexdigest()
    subprocess.run(["jj", "-R", ws, "workspace", "forget"], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

print("===MATRIX_JSON_BEGIN===")
print(json.dumps({
    "actual_bytes": actual_bytes,
    "sha256": digest,
    "cold_read_latency_ms": round(read_ms, 2),
    "agent_rss_before_kb": rss_before,
    "agent_rss_after_kb": rss_after,
}))
print("===MATRIX_JSON_END===")
PY
`, spec.ClientFlavor, cfg.LinuxCommit, cfg.LinuxTree, cfg.LargeBlobPath, fmt.Sprintf("mx-blob-%s-%s", shortCellTag(spec.ID), cfg.RunID))
}

func runE2EWorkflowBench(
	ctx context.Context,
	cfg CellRunConfig,
	spec ModalitySpec,
	launcher SandboxLauncher,
	agentImage string,
	rpc *GRPCClient,
	adminRPC *GRPCClient,
	nativeRPC *NativeGRPCClients,
	seedTok string,
) E2EWorkflowResult {
	name := fmt.Sprintf("mx-%s-%s-e2e", shortCellTag(spec.ID), cfg.RunID)
	res := E2EWorkflowResult{
		ProjectID:    cfg.DemoProject,
		RepoID:       fmt.Sprintf("%s-%s", cfg.DemoProject, name),
		BaseCommitID: cfg.DemoBaseCommit,
		TestTarget:   cfg.DemoTestTarget,
		HashFormat:   "sha1",
	}

	// Register an isolated SHA-256 project on the Admin port (:50052) for cross-flavor
	// SHA-256 OID parity verification (executed in its own actor/sandbox to respect
	// jj-server's strict single-project-per-actor affinity invariant).
	sha256Project := fmt.Sprintf("matrix-sha256-%s", cfg.RunID)
	name256 := fmt.Sprintf("mx-%s-%s-e2e256", shortCellTag(spec.ID), cfg.RunID)
	sha256Repo := fmt.Sprintf("%s-%s", sha256Project, name256)
	if _, regErr, err := adminRPC.Call(ctx, seedTok, "jjserver.v1.Admin/RegisterProject", map[string]any{
		"project_id":    sha256Project,
		"object_format": "OBJECT_FORMAT_SHA256",
	}); err != nil {
		res.Error = fmt.Sprintf("Admin/RegisterProject(%s) on admin port: %s", sha256Project, strings.TrimSpace(regErr))
		return res
	}

	totalStart := time.Now()
	script := buildE2EWorkflowScript(spec, cfg)
	env := map[string]string{
		"JJ_SERVER_URL":          cfg.jjServerInClusterURL(),
		"JJ_SERVER_BUILD":        cfg.bazelBuildInClusterURL(),
		"JJ_SERVER_PROJECT":      cfg.DemoProject,
		"JJ_SERVER_REPO":         res.RepoID,
		"JJ_SERVER_BASE":         cfg.DemoBaseCommit,
		"JJ_SERVER_CLIENT_MODE":  spec.ClientFlavor,
		"JJ_SERVER_MOUNT_MODE":   spec.MountMode,
		"JJ_SERVER_CACHE_SOCKET": cfg.CacheSocketPath,
	}
	outcome := launcher.Run(ctx, SandboxRequest{
		Name:                name,
		Script:              script,
		Env:                 env,
		Image:               agentImage,
		CPULimit:            "1000m",
		MemoryLimit:         "1280Mi",
		MountCacheSocket:    spec.OrchestratorMode == OrchestratorK8s && cfg.CacheSocketPath != "",
		CacheSocketHostPath: cfg.CacheSocketPath,
		Timeout:             6 * time.Minute,
	})
	if !applyE2EScriptOutput(&res, outcome) {
		res.TotalWallSec = Round2(time.Since(totalStart).Seconds())
		return res
	}

	// Read back committed SHA-1 root tree and blob bytes directly from jj-server and hash
	// the server-returned bytes (never trusting a locally computed Python constant).
	if rootTreeOID, blobOID, blobSHA256, err := readCommittedBlobFromServer(
		ctx, nativeRPC, seedTok, cfg.DemoProject, res.RepoID, res.CommitOID, "shop/core/core.py", false,
	); err != nil {
		res.Error = joinE2EError(res.Error, "reading committed SHA-1 blob from jj-server: "+err.Error())
	} else {
		res.RootTreeOID = rootTreeOID
		res.BlobOID = blobOID
		res.BlobSHA256 = blobSHA256
	}

	// Execute dedicated SHA-256 project parity commit in its own isolated sandbox.
	script256 := buildSHA256ParityScript(spec, cfg)
	env256 := map[string]string{
		"JJ_SERVER_URL":         cfg.jjServerInClusterURL(),
		"JJ_SERVER_PROJECT":     sha256Project,
		"JJ_SERVER_REPO":        sha256Repo,
		"JJ_SERVER_CLIENT_MODE": spec.ClientFlavor,
		"JJ_SERVER_MOUNT_MODE":  spec.MountMode,
	}
	outcome256 := launcher.Run(ctx, SandboxRequest{
		Name:             name256,
		Script:           script256,
		Env:              env256,
		Image:            agentImage,
		CPULimit:         "500m",
		MemoryLimit:      "768Mi",
		MountCacheSocket: false,
		Timeout:          3 * time.Minute,
	})
	if outcome256.Err != nil {
		if res.Error == "" {
			res.Error = fmt.Sprintf("sha256 parity sandbox: %v (tail=%q)", outcome256.Err, shortTail(outcome256.CombinedOutput, 240))
		}
	} else {
		var parsed256 struct {
			SHA256CommitOID string `json:"sha256_commit_oid"`
		}
		if err := extractDelimitedJSON(outcome256.CombinedOutput, "===MATRIX_JSON_BEGIN===", "===MATRIX_JSON_END===", &parsed256); err != nil {
			if res.Error == "" {
				res.Error = fmt.Sprintf("sha256 parity JSON: %v", err)
			}
		} else {
			res.SHA256CommitOID = parsed256.SHA256CommitOID
			if res.SHA256CommitOID != "" {
				tree256, blob256, _, bErr := readCommittedBlobFromServer(
					ctx, nativeRPC, seedTok, sha256Project, sha256Repo, res.SHA256CommitOID, "core.py", true,
				)
				if bErr != nil {
					if res.Error == "" {
						res.Error = "reading committed SHA-256 blob from jj-server: " + bErr.Error()
					}
				} else {
					res.SHA256TreeOID = tree256
					res.SHA256BlobOID = blob256
				}
			}
		}
	}

	// Execute real server-side merge via Workspaces/OpenWorkspace + Workspaces/RunActions (MergeAction).
	mergeStart := time.Now()
	mergeRepo := res.RepoID + "-merge"
	wsOut, wsErr, err := rpc.Call(ctx, seedTok, "jjserver.v1.Workspaces/OpenWorkspace", map[string]any{
		"project_id":     cfg.DemoProject,
		"repo_id":        mergeRepo,
		"name":           "main",
		"base_commit_id": cfg.DemoBaseCommit,
	})
	if err != nil {
		if res.Error == "" {
			res.Error = fmt.Sprintf("merge OpenWorkspace: %s", strings.TrimSpace(wsErr))
		}
	} else {
		var openResp struct {
			WorkspaceID string `json:"workspaceId"`
		}
		_ = json.Unmarshal([]byte(wsOut), &openResp)
		mergeOut, mergeErr, mErr := rpc.Call(ctx, seedTok, "jjserver.v1.Workspaces/RunActions", map[string]any{
			"workspace_id": openResp.WorkspaceID,
			"min_seq":      0,
			"actions": []map[string]any{
				{
					"merge": map[string]any{
						"parent_revisions": []string{cfg.DemoBaseCommit, res.CommitOID},
						"message":          fmt.Sprintf("matrix e2e merge %s", spec.ID),
						"bookmark_name":    "main",
					},
				},
			},
		})
		if mErr != nil {
			if res.Error == "" {
				res.Error = fmt.Sprintf("merge RunActions: %s", strings.TrimSpace(mergeErr))
			}
		} else {
			var mr struct {
				CreatedCommitID string   `json:"createdCommitId"`
				ConflictedPaths []string `json:"conflictedPaths"`
			}
			_ = json.Unmarshal([]byte(mergeOut), &mr)
			res.MergeCommitID = mr.CreatedCommitID
			res.MergePassed = mr.CreatedCommitID != "" && len(mr.ConflictedPaths) == 0
		}
		_, _, _ = rpc.Call(ctx, seedTok, "jjserver.v1.Workspaces/CloseWorkspace", map[string]any{
			"workspace_id": openResp.WorkspaceID,
		})
	}
	res.MergeWallSec = Round2(time.Since(mergeStart).Seconds())
	res.TotalWallSec = Round2(time.Since(totalStart).Seconds())

	res.Passed = res.CommitOID != "" && res.RootTreeOID != "" && res.BlobOID != "" && res.BlobSHA256 != "" &&
		res.SHA256CommitOID != "" && res.SHA256TreeOID != "" && res.SHA256BlobOID != "" &&
		res.BuildPassed && res.MergePassed && res.Error == ""
	return res
}

// applyE2EScriptOutput copies the e2e sandbox's delimited MATRIX_JSON payload into res.
// The script exits non-zero when the remote build/test fails, but it still emits the
// payload (commit OID, walls, and the `jj server test` target results). The payload is
// parsed in both cases so a failed build keeps its server-reported reason and commit
// OID for SHA-1 readback. A sandbox failure or failed build always sets res.Error, so
// res.Passed stays false. It returns false when no payload or commit OID could be
// recovered and the caller must stop.
func applyE2EScriptOutput(res *E2EWorkflowResult, outcome SandboxOutcome) bool {
	var parsed struct {
		EditCommitWallSec  float64                `json:"edit_commit_wall_sec"`
		BuildTestWallSec   float64                `json:"build_test_wall_sec"`
		CommitOID          string                 `json:"commit_oid"`
		BuildInvocationID  string                 `json:"build_invocation_id"`
		BuildPassed        bool                   `json:"build_passed"`
		BuildTotalActions  int64                  `json:"build_total_actions"`
		BuildWarmTagUsed   string                 `json:"build_warm_tag_used"`
		BuildPortalURL     string                 `json:"build_portal_url"`
		BuildTargetResults []E2EBuildTargetResult `json:"build_target_results"`
		BuildStderrTail    string                 `json:"build_stderr_tail"`
	}
	parseErr := extractDelimitedJSON(outcome.CombinedOutput, "===MATRIX_JSON_BEGIN===", "===MATRIX_JSON_END===", &parsed)
	if parseErr != nil {
		if outcome.Err != nil {
			res.Error = fmt.Sprintf("%v (tail=%q)", outcome.Err, shortTail(outcome.CombinedOutput, 2000))
		} else {
			res.Error = "parsing e2e JSON: " + parseErr.Error()
		}
		return false
	}

	res.EditCommitWallSec = Round2(parsed.EditCommitWallSec)
	res.BuildTestWallSec = Round2(parsed.BuildTestWallSec)
	res.CommitOID = parsed.CommitOID
	res.BuildInvocationID = parsed.BuildInvocationID
	res.BuildPassed = parsed.BuildPassed
	res.BuildTotalActions = parsed.BuildTotalActions
	res.BuildWarmTagUsed = parsed.BuildWarmTagUsed
	res.BuildPortalURL = parsed.BuildPortalURL
	res.BuildTargetResults = parsed.BuildTargetResults
	res.BuildStderrTail = parsed.BuildStderrTail

	if outcome.Err != nil {
		res.Error = fmt.Sprintf("%v (build_passed=%v total_actions=%d invocation=%s%s)",
			outcome.Err, parsed.BuildPassed, parsed.BuildTotalActions, nonEmpty(parsed.BuildInvocationID, "none"),
			summarizeFailedTargets(parsed.BuildTargetResults))
	} else if !parsed.BuildPassed {
		res.Error = fmt.Sprintf("remote build/test failed (total_actions=%d invocation=%s%s)",
			parsed.BuildTotalActions, nonEmpty(parsed.BuildInvocationID, "none"),
			summarizeFailedTargets(parsed.BuildTargetResults))
	}
	if res.CommitOID == "" {
		res.Error = joinE2EError(res.Error, "e2e JSON has empty commit_oid")
		return false
	}
	return true
}

// summarizeFailedTargets renders failing targets with a bounded log excerpt tail.
func summarizeFailedTargets(targets []E2EBuildTargetResult) string {
	var parts []string
	for _, t := range targets {
		if t.Passed {
			continue
		}
		parts = append(parts, fmt.Sprintf("%s status=%s log=%q", t.Target, t.Status, shortTail(t.LogExcerpt, 600)))
	}
	if len(parts) == 0 {
		return ""
	}
	return " failed_targets=[" + strings.Join(parts, "; ") + "]"
}

func joinE2EError(existing, next string) string {
	if existing == "" {
		return next
	}
	return existing + "; " + next
}

// readCommittedBlobFromServer reads the committed root tree via BackendService/ReadCommit,
// traverses relPath via Workspaces/ReadTree, streams the blob bytes via Workspaces/ReadBlob,
// hashes the server-returned bytes, and cross-checks the computed OID against the tree entry OID.
func readCommittedBlobFromServer(
	ctx context.Context,
	clients *NativeGRPCClients,
	token, projectID, repoID, commitHex, relPath string,
	isSHA256 bool,
) (rootTreeOID, blobOID, contentSHA256 string, err error) {
	if clients == nil || clients.Backend == nil || clients.Workspaces == nil {
		return "", "", "", fmt.Errorf("native gRPC clients unavailable")
	}
	commitBytes, err := hex.DecodeString(strings.TrimSpace(commitHex))
	if err != nil || len(commitBytes) == 0 {
		return "", "", "", fmt.Errorf("invalid commit hex %q: %v", commitHex, err)
	}
	authCtx := withBearerAuth(ctx, token)
	commitResp, err := clients.Backend.ReadCommit(authCtx, &backendpb.ReadCommitRequest{
		RepoId:   repoID,
		CommitId: commitBytes,
	})
	if err != nil {
		return "", "", "", fmt.Errorf("BackendService/ReadCommit(%s, %s): %v", repoID, shortOID(commitHex), err)
	}
	if commitResp.GetCommit() == nil || len(commitResp.GetCommit().GetRootTreeId()) == 0 {
		return "", "", "", fmt.Errorf("commit %s has empty root_tree_id", shortOID(commitHex))
	}
	rootTreeOID = strings.ToLower(hex.EncodeToString(commitResp.GetCommit().GetRootTreeId()[0]))

	parts := strings.Split(strings.Trim(relPath, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		return "", "", "", fmt.Errorf("empty relPath")
	}
	curTreeID := rootTreeOID
	var treeEntryBlobOID string
	for i, part := range parts {
		treeResp, tErr := clients.Workspaces.ReadTree(authCtx, &jjserverv1.ReadTreeRequest{
			ProjectId: projectID,
			TreeId:    curTreeID,
		})
		if tErr != nil {
			return "", "", "", fmt.Errorf("Workspaces/ReadTree(%s, %s): %v", projectID, shortOID(curTreeID), tErr)
		}
		var found *jjserverv1.TreeEntry
		for _, entry := range treeResp.GetEntries() {
			if entry.GetName() == part {
				found = entry
				break
			}
		}
		if found == nil {
			return "", "", "", fmt.Errorf("path component %q not found in tree %s", part, shortOID(curTreeID))
		}
		if i < len(parts)-1 {
			if found.GetKind() != jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_TREE {
				return "", "", "", fmt.Errorf("path component %q is not a tree (kind=%v)", part, found.GetKind())
			}
			curTreeID = strings.ToLower(found.GetObjectId())
		} else {
			if found.GetKind() != jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_FILE &&
				found.GetKind() != jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_EXECUTABLE {
				return "", "", "", fmt.Errorf("path %q is not a file blob (kind=%v)", relPath, found.GetKind())
			}
			treeEntryBlobOID = strings.ToLower(found.GetObjectId())
		}
	}

	stream, err := clients.Workspaces.ReadBlob(authCtx, &jjserverv1.ReadBlobRequest{
		ProjectId: projectID,
		ObjectId:  treeEntryBlobOID,
		Offset:    0,
		Length:    0,
	})
	if err != nil {
		return "", "", "", fmt.Errorf("Workspaces/ReadBlob(%s, %s): %v", projectID, shortOID(treeEntryBlobOID), err)
	}
	var buf bytes.Buffer
	for {
		chunk, rErr := stream.Recv()
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			return "", "", "", fmt.Errorf("Workspaces/ReadBlob(%s, %s) recv: %v", projectID, shortOID(treeEntryBlobOID), rErr)
		}
		buf.Write(chunk.GetChunk())
		if chunk.GetEof() {
			break
		}
	}
	blobBytes := buf.Bytes()
	if isSHA256 {
		blobOID = ComputeGitBlobSHA256Hex(blobBytes)
	} else {
		blobOID = ComputeGitBlobSHA1Hex(blobBytes)
	}
	if !strings.EqualFold(blobOID, treeEntryBlobOID) {
		return "", "", "", fmt.Errorf("server blob bytes hash mismatch for %s: computed %s != tree entry %s",
			relPath, shortOID(blobOID), shortOID(treeEntryBlobOID))
	}
	contentSHA256 = ComputeContentSHA256Hex(blobBytes)
	return rootTreeOID, blobOID, contentSHA256, nil
}

func buildE2EWorkflowScript(spec ModalitySpec, cfg CellRunConfig) string {
	// Deterministic edit token shared across all 4 cells of the same RunID so jj-lite and jj
	// author byte-identical files and Git trees on the exact same base commit.
	marker := fmt.Sprintf("# jj-server-modality-matrix-e2e %s\n", cfg.RunID)
	return fmt.Sprintf(`set -euo pipefail
export MATRIX_CLIENT_FLAVOR=%q
export MATRIX_MOUNT_MODE=%q
export MATRIX_TEST_TARGET=%q
export MATRIX_EDIT_MARKER=%q
WS="/workspace/e2e"
mkdir -p "${WS}"

run_e2e_inner() {
  python3 - <<'PY'
import json, os, pathlib, re, subprocess, sys, time

ws = pathlib.Path("/workspace/e2e")
test_target = os.environ["MATRIX_TEST_TARGET"]
marker = os.environ["MATRIX_EDIT_MARKER"]
hex_re = re.compile(r"\b([0-9a-f]{40}|[0-9a-f]{64})\b")

t_edit0 = time.monotonic()
target_file = ws / "shop" / "core" / "core.py"
orig = target_file.read_bytes()
updated = orig + b"\n" + marker.encode("utf-8")
target_file.write_bytes(updated)

subprocess.run(["jj", "commit", "-m", "matrix e2e edit"], cwd=str(ws), check=True, stdout=subprocess.DEVNULL)
lp = subprocess.run(["jj", "log", "-r", "@-", "--no-graph", "-T", "commit_id"], cwd=str(ws), capture_output=True, text=True, check=True)
m = hex_re.search(lp.stdout)
if not m:
    raise RuntimeError(f"could not resolve commit OID from: {lp.stdout!r}")
commit_oid = m.group(1)
edit_sec = time.monotonic() - t_edit0

t_test0 = time.monotonic()
tp = subprocess.run(["jj", "server", "test", "@-", test_target], cwd=str(ws), capture_output=True, text=True, check=False)
test_sec = time.monotonic() - t_test0
build_passed = (tp.returncode == 0)
invocation_id = ""
test_doc = {}
for line in reversed(tp.stdout.splitlines()):
    s = line.strip()
    if s.startswith("{"):
        try:
            doc = json.loads(s)
            invocation_id = str(doc.get("invocation_id") or doc.get("invocation") or "")
            if "passed" in doc:
                build_passed = build_passed and bool(doc["passed"])
            test_doc = doc
            break
        except ValueError:
            pass
stats = test_doc.get("stats") or {}
target_results = []
for tr in test_doc.get("target_results") or []:
    target_results.append({
        "target": str(tr.get("target") or ""),
        "status": str(tr.get("status") or ""),
        "passed": bool(tr.get("passed")),
        "duration_ms": int(tr.get("duration_ms") or 0),
        "log_excerpt": str(tr.get("log_excerpt") or "")[-4000:],
    })
if not build_passed:
    print(f"E2E_TEST_FAILED rc={tp.returncode} stdout={tp.stdout[-4000:]!r} stderr={tp.stderr[-2000:]!r}", file=sys.stderr)

print("===MATRIX_JSON_BEGIN===")
print(json.dumps({
    "edit_commit_wall_sec": round(edit_sec, 3),
    "build_test_wall_sec": round(test_sec, 3),
    "commit_oid": commit_oid,
    "build_invocation_id": invocation_id,
    "build_passed": build_passed,
    "build_total_actions": int(stats.get("total_actions") or 0),
    "build_warm_tag_used": str(test_doc.get("warm_tag_used") or ""),
    "build_portal_url": str(test_doc.get("portal_url") or ""),
    "build_target_results": target_results,
    "build_stderr_tail": "" if build_passed else tp.stderr[-2000:],
}))
print("===MATRIX_JSON_END===")
raise SystemExit(0 if build_passed else 1)
PY
}

if [[ "${MATRIX_CLIENT_FLAVOR}" == "jj-lite" && "${MATRIX_MOUNT_MODE}" == "fuse" ]]; then
  ST="/tmp/jj-vfs-e2e"
  mkdir -p "${ST}"
  vfs_args=(
    run
    --mountpoint "${WS}"
    --server "${JJ_SERVER_URL}"
    --project "${JJ_SERVER_PROJECT}"
    --repo "${JJ_SERVER_REPO}"
    --base-commit "${JJ_SERVER_BASE}"
    --state-dir "${ST}"
    --control-socket "${ST}/vfs.sock"
    --ready-file "${ST}/ready.json"
  )
  if [[ -n "${JJ_SERVER_CACHE_SOCKET:-}" && -S "${JJ_SERVER_CACHE_SOCKET}" ]]; then
    vfs_args+=(--cache-socket "${JJ_SERVER_CACHE_SOCKET}")
  fi
  export -f run_e2e_inner
  exec jj-vfs "${vfs_args[@]}" -- bash -lc 'run_e2e_inner'
else
  jj server init --server "${JJ_SERVER_URL}" --project "${JJ_SERVER_PROJECT}" --repo "${JJ_SERVER_REPO}" --base "${JJ_SERVER_BASE}" "${WS}" >&2
  run_e2e_inner
fi
`, spec.ClientFlavor, spec.MountMode, cfg.DemoTestTarget, marker)
}

func buildSHA256ParityScript(spec ModalitySpec, cfg CellRunConfig) string {
	marker := fmt.Sprintf("# jj-server-modality-matrix-sha256 %s\n", cfg.RunID)
	return fmt.Sprintf(`set -euo pipefail
export MATRIX_CLIENT_FLAVOR=%q
export MATRIX_MOUNT_MODE=%q
export MATRIX_SHA256_MARKER=%q

python3 - <<'PY'
import json, os, pathlib, re, subprocess, sys

flavor = os.environ["MATRIX_CLIENT_FLAVOR"]
mount_mode = os.environ["MATRIX_MOUNT_MODE"]
marker = os.environ["MATRIX_SHA256_MARKER"]
server = os.environ["JJ_SERVER_URL"]
project = os.environ["JJ_SERVER_PROJECT"]
repo = os.environ["JJ_SERVER_REPO"]

content = ("# sha256 parity fixture\n" + marker).encode("utf-8")

env = dict(os.environ)
tf = env.get("JJ_SERVER_TOKEN_FILE", "").strip()
if tf and os.path.isfile(tf) and not env.get("JJ_SERVER_TOKEN"):
    env["JJ_SERVER_TOKEN"] = pathlib.Path(tf).read_text(encoding="utf-8").strip()

ws = pathlib.Path("/workspace/e2e-sha256")
ws.mkdir(parents=True, exist_ok=True)
sha256_commit_oid = ""

if flavor == "jj-lite" and mount_mode == "fuse":
    st = "/tmp/jj-vfs-sha256"
    os.makedirs(st, exist_ok=True)
    inner = (
        "import os, pathlib, re, subprocess, sys\n"
        "ws = pathlib.Path('/workspace/e2e-sha256')\n"
        "(ws / 'core.py').write_bytes(('# sha256 parity fixture\\n' + os.environ['MATRIX_SHA256_MARKER']).encode('utf-8'))\n"
        "cp = subprocess.run(['jj', 'commit', '-m', 'matrix sha256 parity'], cwd=str(ws), capture_output=True, text=True, check=False)\n"
        "if cp.returncode != 0:\n"
        "    print('SHA256_COMMIT_ERR:', cp.stderr[-300:], file=sys.stderr); raise SystemExit(1)\n"
        "lp = subprocess.run(['jj', 'log', '-r', '@-', '--no-graph', '-T', 'commit_id'], cwd=str(ws), capture_output=True, text=True, check=True)\n"
        "print(lp.stdout.strip())\n"
    )
    vp = subprocess.run(
        [
            "jj-vfs", "run",
            "--mountpoint", str(ws),
            "--server", server,
            "--project", project,
            "--repo", repo,
            "--state-dir", st,
            "--control-socket", f"{st}/vfs.sock",
            "--ready-file", f"{st}/ready.json",
            "--", "python3", "-c", inner,
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if vp.returncode != 0:
        print(f"SHA256_VFS_FAILED rc={vp.returncode} stderr={vp.stderr[-400:]!r}", file=sys.stderr)
        raise SystemExit(1)
    m = re.search(r"\b([0-9a-f]{64})\b", vp.stdout)
    if not m:
        print(f"SHA256_VFS_NO_OID stdout={vp.stdout!r} stderr={vp.stderr[-300:]!r}", file=sys.stderr)
        raise SystemExit(1)
    sha256_commit_oid = m.group(1)
else:
    init_cmd = [
        "jj", "server", "init",
        "--server", server,
        "--project", project,
        "--repo", repo,
        "--format", "sha256",
        str(ws),
    ]
    ip = subprocess.run(init_cmd, env=env, capture_output=True, text=True, check=False)
    if ip.returncode != 0:
        print(f"SHA256_INIT_FAILED rc={ip.returncode} stderr={ip.stderr[-400:]!r}", file=sys.stderr)
        raise SystemExit(1)
    (ws / "core.py").write_bytes(content)
    cp = subprocess.run(["jj", "commit", "-m", "matrix sha256 parity"], cwd=str(ws), env=env, capture_output=True, text=True, check=False)
    if cp.returncode != 0:
        print(f"SHA256_COMMIT_FAILED rc={cp.returncode} stderr={cp.stderr[-400:]!r}", file=sys.stderr)
        raise SystemExit(1)
    lp = subprocess.run(["jj", "log", "-r", "@-", "--no-graph", "-T", "commit_id"], cwd=str(ws), env=env, capture_output=True, text=True, check=True)
    m = re.search(r"\b([0-9a-f]{64})\b", lp.stdout)
    if not m:
        print(f"SHA256_NO_OID stdout={lp.stdout!r}", file=sys.stderr)
        raise SystemExit(1)
    sha256_commit_oid = m.group(1)

print("===MATRIX_JSON_BEGIN===")
print(json.dumps({
    "sha256_commit_oid": sha256_commit_oid,
}))
print("===MATRIX_JSON_END===")
PY
`, spec.ClientFlavor, spec.MountMode, marker)
}

// EvaluateOIDParity compares byte-exact Git SHA-1 and SHA-256 OID parity between a
// jj-lite cell result and a jj cell result authoring identical changes on the same base commit.
func EvaluateOIDParity(scope string, lite, jjCell *CellResult) *OIDParityResult {
	res := &OIDParityResult{Scope: scope}
	if lite == nil || jjCell == nil {
		res.Detail = "missing jj-lite or jj cell result"
		return res
	}
	le := lite.E2EWorkflow
	te := jjCell.E2EWorkflow

	res.SHA1JJLiteBlobOID = le.BlobOID
	res.SHA1JJBlobOID = te.BlobOID
	res.SHA1JJLiteTreeOID = le.RootTreeOID
	res.SHA1JJTreeOID = te.RootTreeOID
	res.SHA1JJLiteCommitOID = le.CommitOID
	res.SHA1JJCommitOID = te.CommitOID

	if le.BlobOID != "" && te.BlobOID != "" && le.RootTreeOID != "" && te.RootTreeOID != "" {
		res.SHA1Checked = true
		res.SHA1BlobMatch = strings.EqualFold(le.BlobOID, te.BlobOID)
		res.SHA1TreeMatch = strings.EqualFold(le.RootTreeOID, te.RootTreeOID)
		res.SHA1CrossReadMatch = le.BlobSHA256 != "" && strings.EqualFold(le.BlobSHA256, te.BlobSHA256)
	}

	res.SHA256JJLiteBlobOID = le.SHA256BlobOID
	res.SHA256JJBlobOID = te.SHA256BlobOID
	res.SHA256JJLiteTreeOID = le.SHA256TreeOID
	res.SHA256JJTreeOID = te.SHA256TreeOID
	if le.SHA256BlobOID != "" || te.SHA256BlobOID != "" || le.SHA256TreeOID != "" || te.SHA256TreeOID != "" || le.SHA256CommitOID != "" || te.SHA256CommitOID != "" {
		res.SHA256Checked = true
		res.SHA256BlobMatch = le.SHA256BlobOID != "" && strings.EqualFold(le.SHA256BlobOID, te.SHA256BlobOID)
		res.SHA256TreeMatch = le.SHA256TreeOID != "" && strings.EqualFold(le.SHA256TreeOID, te.SHA256TreeOID)
	}

	sha1OK := res.SHA1Checked && res.SHA1BlobMatch && res.SHA1TreeMatch && res.SHA1CrossReadMatch
	sha256OK := !res.SHA256Checked || (res.SHA256BlobMatch && res.SHA256TreeMatch)
	res.Passed = sha1OK && sha256OK
	if res.Passed {
		res.Detail = fmt.Sprintf("SHA-1 blob=%s tree=%s exact match (sha256_checked=%v)",
			shortOID(res.SHA1JJLiteBlobOID), shortOID(res.SHA1JJLiteTreeOID), res.SHA256Checked)
	} else {
		res.Detail = fmt.Sprintf("mismatch: sha1(blob=%v tree=%v sha256=%v) sha256_proj(checked=%v blob=%v tree=%v)",
			res.SHA1BlobMatch, res.SHA1TreeMatch, res.SHA1CrossReadMatch, res.SHA256Checked, res.SHA256BlobMatch, res.SHA256TreeMatch)
	}
	return res
}

// EvaluateStackParity checks that Substrate and K8s cells ran against matching
// jj-server replica counts and matching RBE mode (disableRbe).
func EvaluateStackParity(cells map[string]*CellResult, allowAsymmetric bool) StackParityResult {
	res := StackParityResult{
		LikeForLike:     true,
		AllowAsymmetric: allowAsymmetric,
	}
	cellReplicas := func(c *CellResult) int {
		if c.JJServerReplicas > 0 {
			return c.JJServerReplicas
		}
		return c.HelmCheck.ServerReplicas
	}
	cellDisableRBE := func(c *CellResult) bool {
		return c.DisableRBE || c.HelmCheck.DisableRBE
	}

	var hasSub, hasK8s bool
	var subReps, k8sReps int
	var subDisableRBE, k8sDisableRBE bool

	for _, id := range []string{CellSubstrateJJLite, CellSubstrateJJ} {
		c := cells[id]
		if c == nil {
			continue
		}
		r := cellReplicas(c)
		d := cellDisableRBE(c)
		if !hasSub {
			hasSub = true
			subReps = r
			subDisableRBE = d
		} else {
			if r > 0 && subReps > 0 && r != subReps {
				res.Mismatches = append(res.Mismatches, fmt.Sprintf("substrate cells disagree on jj-server replicas (%d vs %d)", subReps, r))
			}
			if d != subDisableRBE {
				res.Mismatches = append(res.Mismatches, fmt.Sprintf("substrate cells disagree on disableRbe (%v vs %v)", subDisableRBE, d))
			}
		}
	}
	for _, id := range []string{CellK8sJJLite, CellK8sJJ} {
		c := cells[id]
		if c == nil {
			continue
		}
		r := cellReplicas(c)
		d := cellDisableRBE(c)
		if !hasK8s {
			hasK8s = true
			k8sReps = r
			k8sDisableRBE = d
		} else {
			if r > 0 && k8sReps > 0 && r != k8sReps {
				res.Mismatches = append(res.Mismatches, fmt.Sprintf("k8s cells disagree on jj-server replicas (%d vs %d)", k8sReps, r))
			}
			if d != k8sDisableRBE {
				res.Mismatches = append(res.Mismatches, fmt.Sprintf("k8s cells disagree on disableRbe (%v vs %v)", k8sDisableRBE, d))
			}
		}
	}

	res.Checked = hasSub || hasK8s
	res.SubstrateJJServerReplicas = subReps
	res.K8sJJServerReplicas = k8sReps
	res.SubstrateDisableRBE = subDisableRBE
	res.K8sDisableRBE = k8sDisableRBE

	if hasSub && hasK8s {
		if subReps > 0 && k8sReps > 0 && subReps != k8sReps {
			res.Mismatches = append(res.Mismatches, fmt.Sprintf("jj-server replica mismatch: substrate=%d vs k8s=%d", subReps, k8sReps))
		}
		if subDisableRBE != k8sDisableRBE {
			res.Mismatches = append(res.Mismatches, fmt.Sprintf("RBE mode mismatch: substrate disableRbe=%v vs k8s disableRbe=%v", subDisableRBE, k8sDisableRBE))
		}
	}
	res.LikeForLike = len(res.Mismatches) == 0
	return res
}

// BuildMatrixSummary assembles a MatrixSummary from loaded CellResult maps and computes
// cross-flavor OID parity and like-for-like stack parity (strictly failing on asymmetric stacks).
func BuildMatrixSummary(cells map[string]*CellResult, chartDir string) MatrixSummary {
	return BuildMatrixSummaryWithOptions(cells, chartDir, false)
}

// BuildMatrixSummaryWithOptions assembles a MatrixSummary; when allowAsymmetric is true,
// Substrate vs K8s stack asymmetries are recorded in StackParity without failing AllPassed.
func BuildMatrixSummaryWithOptions(cells map[string]*CellResult, chartDir string, allowAsymmetric bool) MatrixSummary {
	summary := MatrixSummary{
		SchemaVersion:   SchemaVersion,
		ChartDir:        chartDir,
		GeneratedAt:     time.Now().UTC().Format(time.RFC3339),
		Cells:           maps.Clone(cells),
		OIDParity:       make(map[string]*OIDParityResult),
		AllowAsymmetric: allowAsymmetric,
		AllPassed:       true,
	}

	totalLaunches := 0
	for _, spec := range AllModalities() {
		c := cells[spec.ID]
		if c == nil {
			summary.AllPassed = false
			continue
		}
		if summary.RunID == "" {
			summary.RunID = c.RunID
		}
		if summary.ClusterContext == "" {
			summary.ClusterContext = c.ClusterContext
		}
		if summary.Concurrency == 0 {
			summary.Concurrency = c.Concurrency
		}
		totalLaunches += c.ColdBoot.Launched
		if !c.Passed {
			summary.AllPassed = false
		}
	}
	summary.TotalLaunches = totalLaunches

	subParity := EvaluateOIDParity(OrchestratorSubstrate, cells[CellSubstrateJJLite], cells[CellSubstrateJJ])
	k8sParity := EvaluateOIDParity(OrchestratorK8s, cells[CellK8sJJLite], cells[CellK8sJJ])
	summary.OIDParity[OrchestratorSubstrate] = subParity
	summary.OIDParity[OrchestratorK8s] = k8sParity
	if !subParity.Passed || !k8sParity.Passed {
		summary.AllPassed = false
	}

	// Cross-check Linux 24 MB blob SHA-256 consistency across all present cells.
	if !largeBlobSHAConsistent(cells) {
		summary.AllPassed = false
	}

	// Cross-check SHA-1 root tree parity across all 4 cells (substrate+jj-lite == k8s+jj).
	overallParity := EvaluateOIDParity("overall", cells[CellSubstrateJJLite], cells[CellK8sJJ])
	summary.OIDParity["overall"] = overallParity
	if !overallParity.Passed {
		summary.AllPassed = false
	}

	summary.StackParity = EvaluateStackParity(cells, allowAsymmetric)
	if !summary.StackParity.LikeForLike && !allowAsymmetric {
		summary.AllPassed = false
	}
	summary.RequestedCellsPassed = summary.AllPassed

	return summary
}

// largeBlobSHAConsistent reports whether every present cell that read the Linux 24 MB
// blob observed the same content SHA-256.
func largeBlobSHAConsistent(cells map[string]*CellResult) bool {
	var ref string
	for _, spec := range AllModalities() {
		c := cells[spec.ID]
		if c == nil || c.LargeBlob.SHA256 == "" {
			continue
		}
		if ref == "" {
			ref = c.LargeBlob.SHA256
		} else if !strings.EqualFold(ref, c.LargeBlob.SHA256) {
			return false
		}
	}
	return true
}

// oidParityScopeCells lists the two cells each cross-flavor OID parity scope compares.
var oidParityScopeCells = []struct {
	Scope string
	Lite  string
	JJ    string
}{
	{OrchestratorSubstrate, CellSubstrateJJLite, CellSubstrateJJ},
	{OrchestratorK8s, CellK8sJJLite, CellK8sJJ},
	{"overall", CellSubstrateJJLite, CellK8sJJ},
}

// ApplyRequestedCells scores a run-all invocation against the cells it was asked to
// run. A full 4-cell request leaves the strict AllPassed verdict unchanged. A subset
// request (the sequential per-cell suite, which re-applies the cluster stack between
// cells) cannot evaluate cross-cell OID parity for scopes whose cells were not
// requested. Those scopes are recorded in DeferredChecks and their OIDParity detail
// is labeled, instead of being reported as parity failures. AllPassed stays false for
// a partial run, and the combined `matrix report` over all 4 cell JSON files remains
// the only path to a full-matrix PASS. Every requested cell must still pass every gate,
// and every scope whose two cells were both requested must still pass.
func ApplyRequestedCells(summary *MatrixSummary, requested []ModalitySpec) {
	all := AllModalities()
	reqSet := make(map[string]bool, len(requested))
	summary.RequestedCells = summary.RequestedCells[:0]
	for _, spec := range requested {
		if !reqSet[spec.ID] {
			reqSet[spec.ID] = true
			summary.RequestedCells = append(summary.RequestedCells, spec.ID)
		}
	}
	coversAll := true
	for _, spec := range all {
		if !reqSet[spec.ID] {
			coversAll = false
		}
	}
	if coversAll {
		summary.Partial = false
		summary.DeferredChecks = nil
		summary.RequestedCellsPassed = summary.AllPassed
		return
	}

	summary.Partial = true
	summary.AllPassed = false
	summary.DeferredChecks = nil
	passed := len(reqSet) > 0
	for _, id := range summary.RequestedCells {
		c := summary.Cells[id]
		if c == nil || !c.Passed {
			passed = false
		}
	}
	if !largeBlobSHAConsistent(summary.Cells) {
		passed = false
	}
	if !summary.StackParity.LikeForLike && !summary.AllowAsymmetric {
		passed = false
	}
	for _, sc := range oidParityScopeCells {
		if reqSet[sc.Lite] && reqSet[sc.JJ] {
			if p := summary.OIDParity[sc.Scope]; p == nil || !p.Passed {
				passed = false
			}
			continue
		}
		deferred := fmt.Sprintf("oid_parity[%s] needs %s and %s", sc.Scope, sc.Lite, sc.JJ)
		summary.DeferredChecks = append(summary.DeferredChecks, deferred)
		if p := summary.OIDParity[sc.Scope]; p != nil && !p.Passed {
			p.Detail = fmt.Sprintf("DEFERRED to combined report: %s not both in this partial run (%s)", sc.Lite+"+"+sc.JJ, p.Detail)
		}
	}
	summary.RequestedCellsPassed = passed
}

func extractDelimitedJSON(raw, beginMarker, endMarker string, dst any) error {
	cleaned := strings.ReplaceAll(raw, "\r\n", "\n")
	start := strings.Index(cleaned, beginMarker)
	if start < 0 {
		return fmt.Errorf("delimiter %q not found in output", beginMarker)
	}
	rest := cleaned[start+len(beginMarker):]
	end := strings.Index(rest, endMarker)
	if end < 0 {
		return fmt.Errorf("delimiter %q not found after %q", endMarker, beginMarker)
	}
	payload := strings.TrimSpace(rest[:end])
	if err := json.Unmarshal([]byte(payload), dst); err != nil {
		return fmt.Errorf("decoding delimited JSON: %v", err)
	}
	return nil
}

func shortCellTag(id string) string {
	switch id {
	case CellSubstrateJJLite:
		return "sl"
	case CellSubstrateJJ:
		return "sj"
	case CellK8sJJLite:
		return "kl"
	case CellK8sJJ:
		return "kj"
	default:
		return "mx"
	}
}

func shortTail(s string, max int) string {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) <= max {
		return trimmed
	}
	return "..." + trimmed[len(trimmed)-max:]
}
