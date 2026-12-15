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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	// SchemaVersion identifies the serialized summary.json format.
	SchemaVersion = "max-parallel-bench.v1"

	// TrackK8s identifies Track 1: Kubernetes-only gVisor Pods (zero Substrate, zero bazel-build).
	TrackK8s = "k8s"
	// TrackSubstrate identifies Track 2: Direct-gRPC Agent Substrate Actors (zero kubectl-ate, zero bazel-build).
	TrackSubstrate = "substrate"

	// ControlPlaneDirectGRPC identifies the direct gRPC + atenet-router client (zero kubectl-ate).
	ControlPlaneDirectGRPC = "direct-grpc"
	// ControlPlaneK8sREST identifies the pure Kubernetes REST API client (zero ate-system).
	ControlPlaneK8sREST = "k8s-rest"

	// DefaultLinuxEndRef pins the 1,509,287-commit Linux history commit used for W1/W2/W3.
	DefaultLinuxEndRef = "d06ce6f1eb5eeffd4ebcfde345dc34a98131d106"
	// DefaultLinuxExpectedCommits is the exact commit count reachable from DefaultLinuxEndRef.
	DefaultLinuxExpectedCommits = 1509287
	// DefaultLinuxUpstreamBaseOID pins the pre-window baseline commit (c303c716^, 500 commits before
	// DefaultLinuxEndRef) seeded into git-server under DefaultLinuxUpstreamBaseRef when ingesting
	// with --objects=window-closure so all 506 window commits + W1/W2/W3 commits sync from PG17+MinIO.
	DefaultLinuxUpstreamBaseOID = "8f89357faa07f99e1b5a9e5a0a92357e29c3e6f1"
	// DefaultLinuxUpstreamBaseRef is the ref on git-server holding DefaultLinuxUpstreamBaseOID.
	DefaultLinuxUpstreamBaseRef = "refs/heads/upstream-base"

	// DefaultJetskiModel is the non-Pro model mandated for W3 Marina Capsule Jetski runs.
	DefaultJetskiModel = "gemini-4-hydrogen"

	// ExpectedWorkingCopyType is the jj + jj-vfs working copy backend identifier.
	ExpectedWorkingCopyType = "jjserver-vfs"
	// ExpectedEntrypointClientMode is the entrypoint.sh log marker proving jj client execution.
	ExpectedEntrypointClientMode = "client_mode=jj"
	// ExpectedEntrypointClientBin is the entrypoint.sh log marker proving /usr/local/bin/jj-client.
	ExpectedEntrypointClientBin = "bin=/usr/local/bin/jj-client"

	// DefaultDemoAgentdPort is the in-actor demo-agentd HTTP port served over atenet-router.
	DefaultDemoAgentdPort = 8090
)

func hasCitCAncestor(absPath string) bool {
	checkWalk := func(start string) bool {
		cur := filepath.Clean(start)
		for {
			if filepath.Base(cur) == ".citc" {
				return true
			}
			if _, err := os.Stat(filepath.Join(cur, ".citc")); err == nil {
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

// ValidateNonCitCPath ensures scratch and raw output paths never point inside a .citc workspace.
func ValidateNonCitCPath(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return errors.New("output path must not be empty")
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return fmt.Errorf("resolving path %q: %w", raw, err)
	}
	clean := filepath.Clean(abs)
	if hasCitCAncestor(clean) {
		return fmt.Errorf("path %q (%s) must not reside inside a .citc workspace", raw, clean)
	}
	return nil
}

// ValidateTrack ensures track is either "k8s" or "substrate".
func ValidateTrack(track string) (string, error) {
	t := strings.ToLower(strings.TrimSpace(track))
	switch t {
	case TrackK8s, TrackSubstrate:
		return t, nil
	default:
		return "", fmt.Errorf("invalid track %q (want %q or %q)", track, TrackK8s, TrackSubstrate)
	}
}

// IsProModel reports whether model names a disallowed *-pro* model variant.
func IsProModel(model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	if m == "" {
		return false
	}
	return m == "pro" || strings.Contains(m, "-pro") || strings.Contains(m, "pro-") || strings.Contains(m, "_pro") || strings.Contains(m, "pro_")
}

// ValidateNonProModel rejects empty or *-pro* models for W3 Marina Capsule Jetski runs.
func ValidateNonProModel(model string) error {
	trimmed := strings.TrimSpace(model)
	if trimmed == "" {
		return fmt.Errorf("W3 Jetski model must not be empty (default %q)", DefaultJetskiModel)
	}
	if IsProModel(trimmed) {
		return fmt.Errorf("disallowed *-pro* model %q in W3 Marina Capsule Jetski workload (use %q)", trimmed, DefaultJetskiModel)
	}
	return nil
}

// Stats holds deterministic summary statistics over latency samples.
type Stats struct {
	Count int     `json:"count"`
	Min   float64 `json:"min"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	Max   float64 `json:"max"`
	Mean  float64 `json:"mean"`
}

// RuntimeVerify captures mandatory non-cheating runtime and isolation invariants.
type RuntimeVerify struct {
	ClientMode                string `json:"client_mode"`
	ClientBin                 string `json:"client_bin"`
	EntrypointVerified        bool   `json:"entrypoint_verified"`
	VFSMounted                bool   `json:"vfs_mounted"`
	WorkingCopyType           string `json:"working_copy_type"`
	BazelDisabledVerified     bool   `json:"bazel_disabled_verified"`
	BazelBuildPodsCount       int    `json:"bazel_build_pods_count"`
	ZeroSubstrateInK8s        bool   `json:"zero_substrate_in_k8s"`
	ZeroKubectlAteInSubstrate bool   `json:"zero_kubectl_ate_in_substrate"`
	Detail                    string `json:"detail,omitempty"`
}

// StatzSummary holds aggregated jj-server /statz metrics across all running replicas.
type StatzSummary struct {
	PodCount             int       `json:"pod_count"`
	LogicalCommitsDelta  int64     `json:"logical_commits_delta"`
	DBCommitRowsDelta    int64     `json:"db_commit_rows_delta"`
	ActionRPCP50MsAvg    float64   `json:"action_rpc_p50_ms_avg"`
	ActionRPCP95MsMax    float64   `json:"action_rpc_p95_ms_max"`
	ActionRPCP50MsPerPod []float64 `json:"action_rpc_p50_ms_per_pod,omitempty"`
	ActionRPCP95MsPerPod []float64 `json:"action_rpc_p95_ms_per_pod,omitempty"`
	AllRPCP50MsAvg       float64   `json:"all_rpc_p50_ms_avg"`
	AllRPCP95MsMax       float64   `json:"all_rpc_p95_ms_max"`
	ActiveWorkspaces     int64     `json:"active_workspaces"`
	TreeReadsDelta       int64     `json:"tree_reads_delta"`
	BlobReadsDelta       int64     `json:"blob_reads_delta"`
	BlobBytesServedDelta int64     `json:"blob_bytes_served_delta"`
	Error                string    `json:"error,omitempty"`
}

// ReconcileResult records multi-head StoreExt.ReconcileOpHeads results strictly gated on pre_reconcile_max_heads > 1.
type ReconcileResult struct {
	SharedRepoID          string `json:"shared_repo_id"`
	Writers               int    `json:"writers"`
	Rounds                int    `json:"rounds"`
	PreReconcileMaxHeads  int    `json:"pre_reconcile_max_heads"`
	PostReconcileMaxHeads int    `json:"post_reconcile_max_heads"`
	MergedHeads           int    `json:"merged_heads"`
	LatencyMs             Stats  `json:"latency_ms"`
	Passed                bool   `json:"passed"`
	Error                 string `json:"error,omitempty"`
}

// VerifiedRef records a single ref checked on git-server via GET /admin/repos/{repo}/verify.
type VerifiedRef struct {
	Ref          string   `json:"ref"`
	ExpectedSHA1 string   `json:"expected_sha1"`
	ActualSHA1   string   `json:"actual_sha1"`
	SHA1Match    bool     `json:"sha1_match"`
	FsckOK       bool     `json:"fsck_ok"`
	CommitCount  int64    `json:"commit_count,omitempty"`
	ParentCount  int      `json:"parent_count,omitempty"`
	Parents      []string `json:"parents,omitempty"`
}

// GitSyncResult captures async 1:1 Git SHA-1 sync metrics and verification outcomes.
type GitSyncResult struct {
	ProjectID         string        `json:"project_id"`
	RepoID            string        `json:"repo_id"`
	GitRepo           string        `json:"git_repo"`
	CommitsSynced     int64         `json:"commits_synced"`
	ObjectsSynced     int64         `json:"objects_synced"`
	BytesSynced       int64         `json:"bytes_synced"`
	SyncWallSec       float64       `json:"sync_wall_s"`
	SyncCommitsPerSec float64       `json:"sync_commits_per_sec"`
	VerifiedRefs      []VerifiedRef `json:"verified_refs,omitempty"`
	SHA1Parity        bool          `json:"sha1_parity"`
	FsckOK            bool          `json:"fsck_ok"`
	Passed            bool          `json:"passed"`
	Error             string        `json:"error,omitempty"`
}

// WorkerPayload is the structured JSON emitted by a W1 worker container.
type WorkerPayload struct {
	ClientMode        string    `json:"client_mode"`
	ClientBin         string    `json:"client_bin"`
	VFSMounted        bool      `json:"vfs_mounted"`
	WorkingCopyType   string    `json:"working_copy_type"`
	WorkspaceInitMs   float64   `json:"workspace_init_ms"`
	CommitLatenciesMs []float64 `json:"commit_latencies_ms"`
	CommitIDs         []string  `json:"commit_ids"`
	CommitWallSec     float64   `json:"commit_wall_sec"`
	Errors            int       `json:"errors"`
	ErrorDetail       string    `json:"error_detail,omitempty"`
}

// W1IngestResult records Step 1: 1.51M Linux history ingest + git-sync 1:1 SHA-1 verify.
type W1IngestResult struct {
	ProjectID               string        `json:"project_id"`
	RepoID                  string        `json:"repo_id"`
	EndRef                  string        `json:"end_ref"`
	ExpectedCommits         int64         `json:"expected_commits"`
	IngestedCommits         int64         `json:"ingested_commits"`
	ObjectsCount            int64         `json:"objects_count"`
	TotalBytes              int64         `json:"total_bytes"`
	IngestWallSec           float64       `json:"ingest_wall_s"`
	IngestCommitsPerSec     float64       `json:"ingest_commits_per_sec"`
	GitUpstreamBaseRef      string        `json:"git_upstream_base_ref,omitempty"`
	GitUpstreamBaseOID      string        `json:"git_upstream_base_oid,omitempty"`
	GitUpstreamBaseVerified bool          `json:"git_upstream_base_verified,omitempty"`
	GitSync                 GitSyncResult `json:"git_sync"`
	Passed                  bool          `json:"passed"`
	Error                   string        `json:"error,omitempty"`
}

// W1LevelResult captures one concurrency wave of the W1 ramp (e.g. 50, 100, 250, 500).
type W1LevelResult struct {
	Concurrency                 int             `json:"concurrency"`
	CommitsPerWorker            int             `json:"commits_per_worker"`
	Launched                    int             `json:"launched"`
	Succeeded                   int             `json:"succeeded"`
	Failed                      int             `json:"failed"`
	SchedulingFailures          int             `json:"scheduling_failures"`
	DistinctNodes               int             `json:"distinct_nodes"`
	ControlPlaneSetupMs         float64         `json:"control_plane_setup_ms"`
	PrimeActorCreateToRunningMs float64         `json:"prime_actor_create_to_running_ms"`
	ColdBootMs                  Stats           `json:"cold_boot_ms"`
	ResumeOnlyMs                Stats           `json:"resume_only_ms"`
	ResumeToExecMs              Stats           `json:"resume_to_exec_ms"`
	WorkspaceInitMs             Stats           `json:"workspace_init_ms"`
	TotalReadyMs                Stats           `json:"total_ready_ms"`
	CommitLatencyMs             Stats           `json:"commit_latency_ms"`
	ExpectedCommits             int             `json:"expected_commits"`
	PersistedCommits            int             `json:"persisted_commits"`
	LostCommits                 int             `json:"lost_commits"`
	CommitOnlyWallSec           float64         `json:"commit_only_wall_s"`
	CommitOnlyCommitsPerSec     float64         `json:"commit_only_commits_per_sec"`
	WaveWallSec                 float64         `json:"wave_wall_s"`
	WaveCommitsPerSec           float64         `json:"wave_commits_per_sec"`
	EntrypointVerifiedCount     int             `json:"entrypoint_verified_count"`
	VFSMountedCount             int             `json:"vfs_mounted_count"`
	JJServerVFSWCCount          int             `json:"jjserver_vfs_wc_count"`
	ClockSkewClampedCount       int             `json:"clock_skew_clamped_count"`
	PolicyKind                  string          `json:"policy_kind"`
	PolicyVerified              bool            `json:"policy_verified"`
	Statz                       StatzSummary    `json:"statz"`
	Reconcile                   ReconcileResult `json:"reconcile"`
	GitSync                     GitSyncResult   `json:"git_sync"`
	Passed                      bool            `json:"passed"`
	CeilingReason               string          `json:"ceiling_reason,omitempty"`
	Error                       string          `json:"error,omitempty"`
}

// W1SweepResult captures Step 1 ingest + Step 2 concurrency ramp results.
type W1SweepResult struct {
	Track                 string          `json:"track"`
	Ingest                *W1IngestResult `json:"ingest,omitempty"`
	Levels                []W1LevelResult `json:"levels"`
	MaxPassingConcurrency int             `json:"max_passing_concurrency"`
	CeilingConcurrency    int             `json:"ceiling_concurrency,omitempty"`
	CeilingReason         string          `json:"ceiling_reason,omitempty"`
	Passed                bool            `json:"passed"`
	Error                 string          `json:"error,omitempty"`
}

// W2BranchPayload is emitted by each W2 branch worker.
type W2BranchPayload struct {
	WorkerIdx       int     `json:"worker_idx"`
	CommitID        string  `json:"commit_id"`
	VFSMounted      bool    `json:"vfs_mounted"`
	WorkingCopyType string  `json:"working_copy_type"`
	WorkspaceInitMs float64 `json:"workspace_init_ms"`
	CommitMs        float64 `json:"commit_ms"`
	Error           string  `json:"error,omitempty"`
}

// W2MergePayload is emitted by the W2 coordinator octopus merge worker.
type W2MergePayload struct {
	MergeCommitID        string   `json:"merge_commit_id"`
	ParentCommitIDs      []string `json:"parent_commit_ids"`
	DetectedConflicts    []string `json:"detected_conflicts"`
	MarkersVerifiedPaths []string `json:"markers_verified_paths"`
	RemainingConflicts   []string `json:"remaining_conflicts"`
	MarkerLinesLeft      int      `json:"marker_lines_left"`
	ContentChecksPassed  int      `json:"content_checks_passed"`
	ContentChecksTotal   int      `json:"content_checks_total"`
	MergeLatencyMs       float64  `json:"merge_latency_ms"`
	ResolveCommitMs      float64  `json:"resolve_commit_ms"`
	VFSMounted           bool     `json:"vfs_mounted"`
	WorkingCopyType      string   `json:"working_copy_type"`
	Error                string   `json:"error,omitempty"`
}

// W2MergeCaseResult captures one N-way octopus merge test (16-way or 32-way).
type W2MergeCaseResult struct {
	Arity                  int             `json:"arity"`
	ProjectID              string          `json:"project_id"`
	RepoID                 string          `json:"repo_id"`
	BaseCommitID           string          `json:"base_commit_id"`
	BranchWorkersLaunched  int             `json:"branch_workers_launched"`
	BranchWorkersSucceeded int             `json:"branch_workers_succeeded"`
	BranchCommitIDs        []string        `json:"branch_commit_ids"`
	MergeCommitID          string          `json:"merge_commit_id"`
	VerifiedParentCount    int             `json:"verified_parent_count"`
	VerifiedParentIDs      []string        `json:"verified_parent_ids"`
	ExpectedConflicts      []string        `json:"expected_conflicts"`
	DetectedConflicts      []string        `json:"detected_conflicts"`
	MarkersVerifiedPaths   []string        `json:"markers_verified_paths"`
	RemainingConflicts     int             `json:"remaining_conflicts"`
	MarkerLinesLeft        int             `json:"marker_lines_left"`
	ContentChecksPassed    int             `json:"content_checks_passed"`
	ContentChecksTotal     int             `json:"content_checks_total"`
	BranchWaveWallSec      float64         `json:"branch_wave_wall_s"`
	MergeLatencyMs         float64         `json:"merge_latency_ms"`
	ResolveCommitMs        float64         `json:"resolve_commit_ms"`
	WorkingCopyType        string          `json:"working_copy_type"`
	VFSMounted             bool            `json:"vfs_mounted"`
	EntrypointVerified     bool            `json:"entrypoint_verified"`
	Reconcile              ReconcileResult `json:"reconcile"`
	GitSync                GitSyncResult   `json:"git_sync"`
	Passed                 bool            `json:"passed"`
	Error                  string          `json:"error,omitempty"`
}

// W2Result captures the complete W2 multi-way octopus merge workload.
type W2Result struct {
	Track  string              `json:"track"`
	Cases  []W2MergeCaseResult `json:"cases"`
	Passed bool                `json:"passed"`
	Error  string              `json:"error,omitempty"`
}

// W3CaseResult captures one real Linux multi-way merge conflict resolved by Marina Capsule Jetski.
type W3CaseResult struct {
	Name                    string            `json:"name"`
	MergeOID                string            `json:"merge_oid"`
	Subject                 string            `json:"subject"`
	Parents                 []string          `json:"parents"`
	ConflictedPaths         []string          `json:"conflicted_paths"`
	MarkersVerifiedPaths    []string          `json:"markers_verified_paths"`
	UnresolvedPaths         []string          `json:"unresolved_paths"`
	MarkerLinesLeft         int               `json:"marker_lines_left"`
	Sessions                int               `json:"sessions"`
	ConversationIDs         []string          `json:"conversation_ids"`
	RequestedModel          string            `json:"requested_model"`
	ObservedModel           string            `json:"observed_model"`
	Turns                   int               `json:"turns"`
	InputTokens             int64             `json:"input_tokens"`
	OutputTokens            int64             `json:"output_tokens"`
	AgentWallMs             float64           `json:"agent_wall_ms"`
	DriverWallMs            float64           `json:"driver_wall_ms"`
	SyntaxVerifyMode        string            `json:"syntax_verify_mode"`
	SyntaxChecked           int               `json:"syntax_checked"`
	SyntaxFailedFiles       []string          `json:"syntax_failed_files,omitempty"`
	SyntaxDiagnostics       map[string]string `json:"syntax_diagnostics,omitempty"`
	UpstreamVerifiableFiles int               `json:"upstream_verifiable_files"`
	UpstreamExactMatches    int               `json:"upstream_exact_matches"`
	ResolvedCommitID        string            `json:"resolved_commit_id"`
	WorkingCopyType         string            `json:"working_copy_type"`
	VFSMounted              bool              `json:"vfs_mounted"`
	GitSync                 GitSyncResult     `json:"git_sync"`
	Passed                  bool              `json:"passed"`
	Error                   string            `json:"error,omitempty"`
}

// W3Result captures the complete W3 Marina Capsule Jetski multi-way merge workload.
type W3Result struct {
	Track             string          `json:"track"`
	RequestedModel    string          `json:"requested_model"`
	Cases             []W3CaseResult  `json:"cases"`
	TotalSessions     int             `json:"total_sessions"`
	TotalTurns        int             `json:"total_turns"`
	TotalInputTokens  int64           `json:"total_input_tokens"`
	TotalOutputTokens int64           `json:"total_output_tokens"`
	TotalWallSec      float64         `json:"total_wall_s"`
	Reconcile         ReconcileResult `json:"reconcile"`
	Passed            bool            `json:"passed"`
	Error             string          `json:"error,omitempty"`
}

// TrackResult aggregates all workload results for Track 1 (k8s) or Track 2 (substrate).
type TrackResult struct {
	SchemaVersion      string         `json:"schema_version"`
	Track              string         `json:"track"`
	RunID              string         `json:"run_id"`
	StartedAt          string         `json:"started_at"`
	FinishedAt         string         `json:"finished_at"`
	WallSeconds        float64        `json:"wall_seconds"`
	AgentImage         string         `json:"agent_image"`
	OrchestratorMode   string         `json:"orchestrator_mode"`
	BazelEnabled       bool           `json:"bazel_enabled"`
	ControlPlaneClient string         `json:"control_plane_client"`
	Verify             RuntimeVerify  `json:"verify"`
	W1                 *W1SweepResult `json:"w1,omitempty"`
	W2                 *W2Result      `json:"w2,omitempty"`
	W3                 *W3Result      `json:"w3,omitempty"`
	Passed             bool           `json:"passed"`
	FailureReasons     []string       `json:"failure_reasons,omitempty"`
}

// EvaluatePass sets Passed and FailureReasons from strict non-cheating gates.
func (r *TrackResult) EvaluatePass() {
	r.FailureReasons = nil
	if r.BazelEnabled {
		r.FailureReasons = append(r.FailureReasons, "bazel.enabled must be false")
	}
	if !r.Verify.BazelDisabledVerified || r.Verify.BazelBuildPodsCount != 0 {
		r.FailureReasons = append(r.FailureReasons, fmt.Sprintf("bazel disabled check failed (verified=%v bazel_build_pods=%d)", r.Verify.BazelDisabledVerified, r.Verify.BazelBuildPodsCount))
	}
	if r.Track == TrackK8s && !r.Verify.ZeroSubstrateInK8s {
		r.FailureReasons = append(r.FailureReasons, "Track 1 (k8s) failed zero ate-system verification")
	}
	if r.Track == TrackSubstrate && !r.Verify.ZeroKubectlAteInSubstrate {
		r.FailureReasons = append(r.FailureReasons, "Track 2 (substrate) failed zero kubectl-ate verification")
	}
	if !r.Verify.EntrypointVerified {
		r.FailureReasons = append(r.FailureReasons, "jj client entrypoint verification failed")
	}
	if !r.Verify.VFSMounted {
		r.FailureReasons = append(r.FailureReasons, "jj-vfs mount verification failed")
	}
	if r.Verify.WorkingCopyType != ExpectedWorkingCopyType {
		r.FailureReasons = append(r.FailureReasons, fmt.Sprintf("working_copy_type=%q (want %q)", r.Verify.WorkingCopyType, ExpectedWorkingCopyType))
	}
	if r.W1 != nil && !r.W1.Passed {
		r.FailureReasons = append(r.FailureReasons, "W1 sweep failed: "+r.W1.Error)
	}
	if r.W2 != nil && !r.W2.Passed {
		r.FailureReasons = append(r.FailureReasons, "W2 multi-way merge failed: "+r.W2.Error)
	}
	if r.W3 != nil && !r.W3.Passed {
		r.FailureReasons = append(r.FailureReasons, "W3 Marina Jetski merge failed: "+r.W3.Error)
	}
	r.Passed = len(r.FailureReasons) == 0
}

// BenchSummary holds the side-by-side Track 1 (K8s-only) vs Track 2 (Direct-gRPC Substrate) summary.json.
type BenchSummary struct {
	SchemaVersion   string       `json:"schema_version"`
	GeneratedAt     string       `json:"generated_at"`
	RunID           string       `json:"run_id"`
	Track1K8s       *TrackResult `json:"track1_k8s,omitempty"`
	Track2Substrate *TrackResult `json:"track2_substrate,omitempty"`
	Passed          bool         `json:"passed"`
}
