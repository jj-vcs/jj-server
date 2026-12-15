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

// Package matrix implements the zero-mocks 4-modality live e2e and performance
// benchmark harness across {substrate, k8s} x {jj-lite, jj}.
package matrix

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	// SchemaVersion identifies the raw JSON schema emitted per modality cell.
	SchemaVersion = "1"

	// DefaultConcurrency is the canonical sandbox wave size per modality cell
	// (20 concurrent real sandboxes x 4 modalities = 80 total launches).
	DefaultConcurrency = 20

	// DefaultLinuxLargeBlobPath is the real ~24 MB Linux 7.4-rc5 header blob
	// used to benchmark cold large-blob reads and agent/server VmRSS deltas.
	DefaultLinuxLargeBlobPath = "drivers/gpu/drm/amd/include/asic_reg/dcn/dcn_3_2_0_sh_mask.h"

	// DefaultLinuxLargeBlobBytes is the exact byte length of Linux 7.4-rc5
	// dcn_3_2_0_sh_mask.h at commit fe6ff8d5d675c01793b9f051d16055dd4aa75244.
	DefaultLinuxLargeBlobBytes int64 = 24009174

	// DefaultLinuxCommitID is the verified Linux 7.4-rc5 shallow HEAD commit.
	DefaultLinuxCommitID = "fe6ff8d5d675c01793b9f051d16055dd4aa75244"

	// DefaultLinuxTreeID is the root tree OID of DefaultLinuxCommitID.
	DefaultLinuxTreeID = "e926194a309e995289bae6b3447b7a2f23a3e57d"

	// OrchestratorSubstrate selects Agent Substrate (direct Actors + demo-agentd + EgressPolicy).
	OrchestratorSubstrate = "substrate"
	// OrchestratorK8s selects native Kubernetes (Pods + NetworkPolicy).
	OrchestratorK8s = "k8s"

	// ClientFlavorJJLite selects the lightweight jj-lite binary + jj-vfs FUSE mount.
	ClientFlavorJJLite = "jj-lite"
	// ClientFlavorJJ selects the jj client binary (jj-lib 0.43) + direct working copy.
	ClientFlavorJJ = "jj"

	// MountModeFuse selects lazy jj-vfs FUSE mounting (jj-lite default).
	MountModeFuse = "fuse"
	// MountModeDirect selects direct local working copy (jj default).
	MountModeDirect = "direct"

	// CellSubstrateJJLite is the substrate + jj-lite modality.
	CellSubstrateJJLite = "substrate_jj_lite"
	// CellSubstrateJJ is the default Helm modality (substrate + jj).
	CellSubstrateJJ = "substrate_jj"
	// CellK8sJJLite is the pure Kubernetes + jj-lite modality.
	CellK8sJJLite = "k8s_jj_lite"
	// CellK8sJJ is the pure Kubernetes + jj modality.
	CellK8sJJ = "k8s_jj"
)

// ModalitySpec defines one cell in the 2x2 orchestration x client-flavor matrix.
type ModalitySpec struct {
	ID               string `json:"id"`
	Label            string `json:"label"`
	OrchestratorMode string `json:"orchestrator_mode"`
	ClientFlavor     string `json:"client_flavor"`
	MountMode        string `json:"mount_mode"`
	AgentImageName   string `json:"agent_image_name"`
	ExpectedBinary   string `json:"expected_binary"`
	HelmDefault      bool   `json:"helm_default"`
}

// AllModalities returns all four modalities in canonical report column order.
func AllModalities() []ModalitySpec {
	return []ModalitySpec{
		{
			ID:               CellSubstrateJJLite,
			Label:            "substrate+jj-lite",
			OrchestratorMode: OrchestratorSubstrate,
			ClientFlavor:     ClientFlavorJJLite,
			MountMode:        MountModeFuse,
			AgentImageName:   "demo-agent-jj-lite",
			ExpectedBinary:   "/usr/local/bin/jj-lite",
			HelmDefault:      false,
		},
		{
			ID:               CellSubstrateJJ,
			Label:            "substrate+jj",
			OrchestratorMode: OrchestratorSubstrate,
			ClientFlavor:     ClientFlavorJJ,
			MountMode:        MountModeDirect,
			AgentImageName:   "demo-agent-jj",
			ExpectedBinary:   "/usr/local/bin/jj-client",
			HelmDefault:      true,
		},
		{
			ID:               CellK8sJJLite,
			Label:            "k8s+jj-lite",
			OrchestratorMode: OrchestratorK8s,
			ClientFlavor:     ClientFlavorJJLite,
			MountMode:        MountModeFuse,
			AgentImageName:   "demo-agent-jj-lite",
			ExpectedBinary:   "/usr/local/bin/jj-lite",
			HelmDefault:      false,
		},
		{
			ID:               CellK8sJJ,
			Label:            "k8s+jj",
			OrchestratorMode: OrchestratorK8s,
			ClientFlavor:     ClientFlavorJJ,
			MountMode:        MountModeDirect,
			AgentImageName:   "demo-agent-jj",
			ExpectedBinary:   "/usr/local/bin/jj-client",
			HelmDefault:      false,
		},
	}
}

// ParseModality resolves a modality by canonical ID ("substrate_jj_lite") or
// display label ("substrate+jj-lite").
func ParseModality(raw string) (ModalitySpec, error) {
	norm := strings.ToLower(strings.TrimSpace(raw))
	norm = strings.ReplaceAll(norm, "+", "_")
	norm = strings.ReplaceAll(norm, "-", "_")
	for _, m := range AllModalities() {
		if norm == m.ID {
			return m, nil
		}
	}
	return ModalitySpec{}, fmt.Errorf("unknown modality %q (expected one of substrate_jj_lite, substrate_jj, k8s_jj_lite, k8s_jj)", raw)
}

// ParseModalityList parses a comma-separated list of modalities; empty returns all 4.
func ParseModalityList(csv string) ([]ModalitySpec, error) {
	trimmed := strings.TrimSpace(csv)
	if trimmed == "" || strings.EqualFold(trimmed, "all") {
		return AllModalities(), nil
	}
	seen := make(map[string]bool)
	var out []ModalitySpec
	for _, part := range strings.Split(trimmed, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		m, err := ParseModality(part)
		if err != nil {
			return nil, err
		}
		if !seen[m.ID] {
			seen[m.ID] = true
			out = append(out, m)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no modalities selected in %q", csv)
	}
	return out, nil
}

// HelmSetArgs returns the exact Helm --set flags selecting this modality.
func (m ModalitySpec) HelmSetArgs() []string {
	return []string{
		"--set", "orchestrator.mode=" + m.OrchestratorMode,
		"--set", "client.flavor=" + m.ClientFlavor,
	}
}

// SummaryStats holds deterministic descriptive statistics for numeric samples.
type SummaryStats struct {
	Count int     `json:"count"`
	Min   float64 `json:"min"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	Max   float64 `json:"max"`
	Mean  float64 `json:"mean"`
}

// ForbiddenRef records one prohibited Substrate reference found in k8s output.
type ForbiddenRef struct {
	Line    int    `json:"line"`
	Pattern string `json:"pattern"`
	Snippet string `json:"snippet"`
}

// HelmCheckResult records real Helm lint, template, kubeconform, and install checks.
type HelmCheckResult struct {
	ChartDir           string         `json:"chart_dir"`
	ReleaseName        string         `json:"release_name"`
	Namespace          string         `json:"namespace"`
	HelmSetArgs        []string       `json:"helm_set_args"`
	DeployMethod       string         `json:"deploy_method"` // "helm-upgrade" | "helm-template-kubectl-apply" | "template-only"
	LintPassed         bool           `json:"lint_passed"`
	KubeconformChecked bool           `json:"kubeconform_checked"`
	KubeconformPassed  bool           `json:"kubeconform_passed"`
	ResourceCount      int            `json:"resource_count"`
	ZeroSubstrateRefs  bool           `json:"zero_substrate_refs"`
	ForbiddenRefs      []ForbiddenRef `json:"forbidden_refs,omitempty"`
	CNPGConnections    int            `json:"cnpg_connections"`
	CNPGMaxConnections int            `json:"cnpg_max_connections"`
	ServerReplicas     int            `json:"server_replicas,omitempty"`
	DisableRBE         bool           `json:"disable_rbe"`
	StrictAuthVerified bool           `json:"strict_auth_verified"`
	Installed          bool           `json:"installed"`
	InstallDurationMs  float64        `json:"install_duration_ms"`
	Passed             bool           `json:"passed"`
	Reasons            []string       `json:"reasons,omitempty"`
}

// ServiceLogCheck captures live startup log verification for one component.
type ServiceLogCheck struct {
	Service                  string   `json:"service"`
	PodName                  string   `json:"pod_name,omitempty"`
	Found                    bool     `json:"found"`
	ObservedOrchestratorMode string   `json:"observed_orchestrator_mode,omitempty"`
	ObservedClientMode       string   `json:"observed_client_mode,omitempty"`
	ObservedBinaryPath       string   `json:"observed_binary_path,omitempty"`
	SubstrateRefsFound       []string `json:"substrate_refs_found,omitempty"`
	MatchedLine              string   `json:"matched_line,omitempty"`
	Passed                   bool     `json:"passed"`
	Detail                   string   `json:"detail,omitempty"`
}

// StartupLogsResult summarizes live startup mode verification across services.
type StartupLogsResult struct {
	ExpectedOrchestratorMode string                     `json:"expected_orchestrator_mode"`
	ExpectedClientMode       string                     `json:"expected_client_mode"`
	Services                 map[string]ServiceLogCheck `json:"services"`
	ZeroSubstrateCallsInK8s  bool                       `json:"zero_substrate_calls_in_k8s"`
	Passed                   bool                       `json:"passed"`
	Reasons                  []string                   `json:"reasons,omitempty"`
}

// ColdBootResult captures concurrent cold sandbox boot and workspace init latencies.
type ColdBootResult struct {
	Concurrency  int    `json:"concurrency"`
	Launched     int    `json:"launched"`
	Succeeded    int    `json:"succeeded"`
	Failed       int    `json:"failed"`
	ProjectID    string `json:"project_id"`
	BaseCommitID string `json:"base_commit_id"`
	MountMode    string `json:"mount_mode"`
	// PrimeActorCreateToRunningMs is the Substrate prime actor create→RUNNING time,
	// stopped at RUNNING. It does not prove a golden snapshot was produced (Substrate
	// builds that at template creation). PrimeActorDeleteMs is the synchronous delete.
	// Runs up to reval_20261206_v2 emitted `template_prime_ms`, whose timer also
	// covered EgressPolicy apply and the delete; that key is intentionally not read.
	PrimeActorCreateToRunningMs float64 `json:"prime_actor_create_to_running_ms,omitempty"`
	PrimeActorDeleteMs          float64 `json:"prime_actor_delete_ms,omitempty"`
	// ControlPlaneClient is how the launcher drove Substrate ("grpc" or
	// "kubectl-ate"). ControlPlaneSetupMs is the one-time Prepare cost of that
	// client, which no per-actor metric includes.
	ControlPlaneClient  string  `json:"control_plane_client,omitempty"`
	ControlPlaneSetupMs float64 `json:"control_plane_setup_ms,omitempty"`
	// ImagePrepull* record first-on-node image pulls done before the measured wave.
	// When ImagePrepullActors > 0, cold boot excludes those pulls.
	ImagePrepullMs        float64      `json:"image_prepull_ms,omitempty"`
	ImagePrepullActors    int          `json:"image_prepull_actors,omitempty"`
	ImagePrepullNodes     []string     `json:"image_prepull_nodes,omitempty"`
	SandboxBootMs         SummaryStats `json:"sandbox_boot_ms"`
	ResumeOnlyMs          SummaryStats `json:"resume_only_ms,omitempty"`
	ResumeToExecMs        SummaryStats `json:"resume_to_exec_ms,omitempty"`
	WorkspaceInitMs       SummaryStats `json:"workspace_init_ms"`
	TotalReadyMs          SummaryStats `json:"total_ready_ms"`
	ClockSkewClampedCount int          `json:"clock_skew_clamped_count"`
	Passed                bool         `json:"passed"`
	Error                 string       `json:"error,omitempty"`
}

// ConcurrentCommitResult captures 20-sandbox simultaneous commit throughput and latency.
type ConcurrentCommitResult struct {
	Concurrency             int          `json:"concurrency"`
	CommitsPerSandbox       int          `json:"commits_per_sandbox"`
	ExpectedCommits         int          `json:"expected_commits"`
	TotalCommitsPersisted   int          `json:"total_commits_persisted"`
	LostCommits             int          `json:"lost_commits"`
	WallSeconds             float64      `json:"wall_seconds"`
	CommitsPerSec           float64      `json:"commits_per_sec"`
	WaveWallCommitsPerSec   float64      `json:"wave_wall_commits_per_sec"`
	CommitOnlyWallSeconds   float64      `json:"commit_only_wall_seconds"`
	CommitOnlyCommitsPerSec float64      `json:"commit_only_commits_per_sec"`
	CommitLatencyMs         SummaryStats `json:"commit_latency_ms"`
	VerifiedViaServer       bool         `json:"verified_via_server"`
	Passed                  bool         `json:"passed"`
	Error                   string       `json:"error,omitempty"`
}

// ReconcileResult captures lock-free multi-writer ReconcileOpHeads metrics.
type ReconcileResult struct {
	Concurrency          int          `json:"concurrency"`
	Rounds               int          `json:"rounds"`
	ReconciledRounds     int          `json:"reconciled_rounds"`
	SharedRepoID         string       `json:"shared_repo_id"`
	PreReconcileMaxHeads int          `json:"pre_reconcile_max_heads"`
	PostReconcileHeads   int          `json:"post_reconcile_heads"`
	MergedHeadCount      int          `json:"merged_head_count"`
	ExpectedCommits      int          `json:"expected_commits"`
	ReachableCommits     int          `json:"reachable_commits"`
	LostCommits          int          `json:"lost_commits"`
	LatencyMs            SummaryStats `json:"latency_ms"`
	Passed               bool         `json:"passed"`
	Error                string       `json:"error,omitempty"`
}

// LargeBlobResult captures cold read latency and RSS deltas on real 24 MB Linux 7.4-rc5 blob.
type LargeBlobResult struct {
	ProjectID            string  `json:"project_id"`
	RepoID               string  `json:"repo_id"`
	CommitID             string  `json:"commit_id"`
	TreeID               string  `json:"tree_id"`
	BlobPath             string  `json:"blob_path"`
	ExpectedBytes        int64   `json:"expected_bytes"`
	ActualBytes          int64   `json:"actual_bytes"`
	SHA256               string  `json:"sha256"`
	ExpectedSHA256       string  `json:"expected_sha256,omitempty"`
	ColdReadLatencyMs    float64 `json:"cold_read_latency_ms"`
	AgentVmRSSBeforeMiB  float64 `json:"agent_vmrss_before_mib"`
	AgentVmRSSAfterMiB   float64 `json:"agent_vmrss_after_mib"`
	AgentVmRSSDeltaMiB   float64 `json:"agent_vmrss_delta_mib"`
	ServerVmRSSBeforeMiB float64 `json:"server_vmrss_before_mib"`
	ServerVmRSSAfterMiB  float64 `json:"server_vmrss_after_mib"`
	ServerVmRSSDeltaMiB  float64 `json:"server_vmrss_delta_mib"`
	StatzBlobBytesDelta  int64   `json:"statz_blob_bytes_delta"`
	Passed               bool    `json:"passed"`
	Error                string  `json:"error,omitempty"`
}

// E2EWorkflowResult captures end-to-end edit -> commit -> remote build/test -> merge metrics.
type E2EWorkflowResult struct {
	ProjectID         string  `json:"project_id"`
	RepoID            string  `json:"repo_id"`
	BaseCommitID      string  `json:"base_commit_id"`
	TestTarget        string  `json:"test_target"`
	EditCommitWallSec float64 `json:"edit_commit_wall_sec"`
	BuildTestWallSec  float64 `json:"build_test_wall_sec"`
	MergeWallSec      float64 `json:"merge_wall_sec"`
	TotalWallSec      float64 `json:"total_wall_sec"`
	HashFormat        string  `json:"hash_format"`
	BlobOID           string  `json:"blob_oid"`
	RootTreeOID       string  `json:"root_tree_oid"`
	CommitOID         string  `json:"commit_oid"`
	BlobSHA256        string  `json:"blob_sha256"`
	SHA256BlobOID     string  `json:"sha256_blob_oid,omitempty"`
	SHA256TreeOID     string  `json:"sha256_tree_oid,omitempty"`
	SHA256CommitOID   string  `json:"sha256_commit_oid,omitempty"`
	BuildInvocationID string  `json:"build_invocation_id,omitempty"`
	BuildPassed       bool    `json:"build_passed"`
	// BuildTotalActions, BuildWarmTagUsed, BuildPortalURL, and BuildTargetResults are copied
	// verbatim from the `jj server test` JSON line so a failed remote build/test records
	// the server-reported reason instead of a truncated log tail.
	BuildTotalActions  int64                  `json:"build_total_actions"`
	BuildWarmTagUsed   string                 `json:"build_warm_tag_used,omitempty"`
	BuildPortalURL     string                 `json:"build_portal_url,omitempty"`
	BuildTargetResults []E2EBuildTargetResult `json:"build_target_results,omitempty"`
	BuildStderrTail    string                 `json:"build_stderr_tail,omitempty"`
	MergeCommitID      string                 `json:"merge_commit_id,omitempty"`
	MergePassed        bool                   `json:"merge_passed"`
	Passed             bool                   `json:"passed"`
	Error              string                 `json:"error,omitempty"`
}

// E2EBuildTargetResult is one per-target entry from the `jj server test` JSON output.
type E2EBuildTargetResult struct {
	Target     string `json:"target"`
	Status     string `json:"status"`
	Passed     bool   `json:"passed"`
	DurationMs int64  `json:"duration_ms"`
	LogExcerpt string `json:"log_excerpt,omitempty"`
}

// OIDParityResult records cross-flavor byte-exact Git SHA-1 and SHA-256 OID parity
// between jj-lite and jj on identical real repository edits.
type OIDParityResult struct {
	Scope               string `json:"scope"`
	SHA1Checked         bool   `json:"sha1_checked"`
	SHA1BlobMatch       bool   `json:"sha1_blob_match"`
	SHA1TreeMatch       bool   `json:"sha1_tree_match"`
	SHA1CrossReadMatch  bool   `json:"sha1_cross_read_match"`
	SHA1JJLiteBlobOID   string `json:"sha1_jj_lite_blob_oid,omitempty"`
	SHA1JJBlobOID       string `json:"sha1_jj_blob_oid,omitempty"`
	SHA1JJLiteTreeOID   string `json:"sha1_jj_lite_tree_oid,omitempty"`
	SHA1JJTreeOID       string `json:"sha1_jj_tree_oid,omitempty"`
	SHA1JJLiteCommitOID string `json:"sha1_jj_lite_commit_oid,omitempty"`
	SHA1JJCommitOID     string `json:"sha1_jj_commit_oid,omitempty"`
	SHA256Checked       bool   `json:"sha256_checked"`
	SHA256BlobMatch     bool   `json:"sha256_blob_match"`
	SHA256TreeMatch     bool   `json:"sha256_tree_match"`
	SHA256JJLiteBlobOID string `json:"sha256_jj_lite_blob_oid,omitempty"`
	SHA256JJBlobOID     string `json:"sha256_jj_blob_oid,omitempty"`
	SHA256JJLiteTreeOID string `json:"sha256_jj_lite_tree_oid,omitempty"`
	SHA256JJTreeOID     string `json:"sha256_jj_tree_oid,omitempty"`
	Passed              bool   `json:"passed"`
	Detail              string `json:"detail,omitempty"`
}

// ProbeOutcome records one individual security or isolation assertion.
type ProbeOutcome struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Code   string `json:"code"`
	Detail string `json:"detail"`
}

// SecurityProbeResult captures all security and isolation assertions for a cell.
type SecurityProbeResult struct {
	CrossProjectDeny        bool           `json:"cross_project_deny"`
	CommitTokenReadOnly     bool           `json:"commit_token_read_only"`
	UnauthDenied            bool           `json:"unauth_denied"`
	ForeignSADenied         bool           `json:"foreign_sa_denied"`
	IsolationPolicyKind     string         `json:"isolation_policy_kind"` // "NetworkPolicy" | "EgressPolicy"
	IsolationPolicyVerified bool           `json:"isolation_policy_verified"`
	ZeroSubstrateCallsInK8s bool           `json:"zero_substrate_calls_in_k8s"`
	Probes                  []ProbeOutcome `json:"probes"`
	Passed                  bool           `json:"passed"`
	Reasons                 []string       `json:"reasons,omitempty"`
}

// CellResult is the complete raw JSON payload emitted for one modality cell.
type CellResult struct {
	SchemaVersion     string                 `json:"schema_version"`
	Modality          ModalitySpec           `json:"modality"`
	RunID             string                 `json:"run_id"`
	ClusterContext    string                 `json:"cluster_context"`
	SystemNamespace   string                 `json:"system_namespace"`
	AgentNamespace    string                 `json:"agent_namespace"`
	AgentImage        string                 `json:"agent_image"`
	JJServerReplicas  int                    `json:"jj_server_replicas,omitempty"`
	DisableRBE        bool                   `json:"disable_rbe"`
	Concurrency       int                    `json:"concurrency"`
	StartedAt         string                 `json:"started_at"`
	FinishedAt        string                 `json:"finished_at"`
	WallSeconds       float64                `json:"wall_seconds"`
	HelmCheck         HelmCheckResult        `json:"helm_check"`
	StartupLogs       StartupLogsResult      `json:"startup_logs"`
	ColdBoot          ColdBootResult         `json:"cold_boot"`
	ConcurrentCommits ConcurrentCommitResult `json:"concurrent_commits"`
	ReconcileOpHeads  ReconcileResult        `json:"reconcile_op_heads"`
	LargeBlob         LargeBlobResult        `json:"large_blob"`
	E2EWorkflow       E2EWorkflowResult      `json:"e2e_workflow"`
	Security          SecurityProbeResult    `json:"security"`
	Passed            bool                   `json:"passed"`
	FailureReasons    []string               `json:"failure_reasons,omitempty"`
}

// StackParityResult captures like-for-like verification of jj-server replicas and
// RBE configuration (disableRbe) across Substrate vs Kubernetes cells.
type StackParityResult struct {
	Checked                   bool     `json:"checked"`
	LikeForLike               bool     `json:"like_for_like"`
	AllowAsymmetric           bool     `json:"allow_asymmetric"`
	SubstrateJJServerReplicas int      `json:"substrate_jj_server_replicas,omitempty"`
	K8sJJServerReplicas       int      `json:"k8s_jj_server_replicas,omitempty"`
	SubstrateDisableRBE       bool     `json:"substrate_disable_rbe"`
	K8sDisableRBE             bool     `json:"k8s_disable_rbe"`
	Mismatches                []string `json:"mismatches,omitempty"`
}

// MatrixSummary aggregates all 4 cells and cross-flavor OID parity checks.
type MatrixSummary struct {
	SchemaVersion   string                      `json:"schema_version"`
	RunID           string                      `json:"run_id"`
	ClusterContext  string                      `json:"cluster_context"`
	ChartDir        string                      `json:"chart_dir"`
	GeneratedAt     string                      `json:"generated_at"`
	Concurrency     int                         `json:"concurrency"`
	TotalLaunches   int                         `json:"total_launches"`
	Cells           map[string]*CellResult      `json:"cells"`
	OIDParity       map[string]*OIDParityResult `json:"oid_parity"`
	StackParity     StackParityResult           `json:"stack_parity"`
	AllowAsymmetric bool                        `json:"allow_asymmetric,omitempty"`
	AllPassed       bool                        `json:"all_passed"`
	// Partial is true when run-all executed only a subset of the 4 cells (the
	// sequential per-cell suite). AllPassed stays strict (it requires all 4 cells and
	// every cross-cell parity check), so it is always false for a partial run.
	// RequestedCellsPassed scores only the requested cells plus the cross-cell checks
	// whose inputs were all requested. The rest are listed in DeferredChecks and are
	// enforced by the combined `matrix report` over all 4 cell JSON files.
	Partial              bool     `json:"partial,omitempty"`
	RequestedCells       []string `json:"requested_cells,omitempty"`
	RequestedCellsPassed bool     `json:"requested_cells_passed"`
	DeferredChecks       []string `json:"deferred_checks,omitempty"`
}

func isInsideRepository(absPath string) bool {
	checkWalk := func(start string) bool {
		cur := filepath.Clean(start)
		for {
			base := filepath.Base(cur)
			if base == ".git" || base == ".jj" {
				return true
			}
			if _, err := os.Stat(filepath.Join(cur, ".git")); err == nil {
				return true
			}
			if _, err := os.Stat(filepath.Join(cur, ".jj")); err == nil {
				return true
			}
			if _, err := os.Stat(filepath.Join(cur, "deploy", "charts", "jj-server", "Chart.yaml")); err == nil {
				return true
			}
			parent := filepath.Dir(cur)
			if parent == cur {
				return false
			}
			cur = parent
		}
	}
	if checkWalk(absPath) {
		return true
	}
	cur := filepath.Clean(absPath)
	for {
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			if resolved != cur && checkWalk(resolved) {
				return true
			}
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return false
}

// ValidateRawOutputPath ensures raw JSON and temporary benchmark outputs are
// never written inside a repository tree.
func ValidateRawOutputPath(path string) error {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return fmt.Errorf("output path must not be empty")
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return fmt.Errorf("resolving output path %q: %v", path, err)
	}
	cleaned := filepath.Clean(abs)
	if isInsideRepository(cleaned) {
		return fmt.Errorf("raw output path %q must not point inside a repository tree", cleaned)
	}
	return nil
}

// WriteRawJSON writes v as formatted JSON to path after enforcing the outside-repository guard.
func WriteRawJSON(path string, v any) error {
	if err := ValidateRawOutputPath(path); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("creating directory for %q: %v", path, err)
	}
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("marshaling JSON for %q: %v", path, err)
	}
	raw = append(raw, '\n')
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		return fmt.Errorf("writing %q: %v", path, err)
	}
	return nil
}

// ReadJSON reads and unmarshals a JSON file from path into dst.
func ReadJSON(path string, dst any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("reading %q: %v", path, err)
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("decoding JSON %q: %v", path, err)
	}
	return nil
}

// EvaluateCellPass recomputes Passed and FailureReasons deterministically from all sub-results.
func (c *CellResult) EvaluateCellPass() {
	var reasons []string
	if !c.HelmCheck.Passed {
		reasons = append(reasons, "helm_check failed")
	}
	if !c.StartupLogs.Passed {
		reasons = append(reasons, "startup_logs failed")
	}
	if !c.ColdBoot.Passed {
		reasons = append(reasons, "cold_boot failed")
	}
	if !c.ConcurrentCommits.Passed {
		reasons = append(reasons, "concurrent_commits failed")
	}
	if !c.ReconcileOpHeads.Passed {
		reasons = append(reasons, "reconcile_op_heads failed")
	}
	if !c.LargeBlob.Passed {
		reasons = append(reasons, "large_blob failed")
	}
	if !c.E2EWorkflow.Passed {
		reasons = append(reasons, "e2e_workflow failed")
	}
	if !c.Security.Passed {
		reasons = append(reasons, "security failed")
	}
	c.FailureReasons = reasons
	c.Passed = len(reasons) == 0
}
