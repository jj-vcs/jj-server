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

// Package e2e implements all seven zero-mocks live Spanner Graph E2E, ISO GQL,
// GCS/local blobstore, Bazel-toggle, performance, OID parity, and security probes.
package e2e

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/config"
	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/helm_checks"
	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/spanner_cli"
)

// GQLQueryProbe records one real live ISO GQL execution and its verified rows.
type GQLQueryProbe struct {
	Name       string   `json:"name"`
	GraphName  string   `json:"graph_name"`
	Query      string   `json:"query"`
	RowCount   int      `json:"row_count"`
	LatencyMs  float64  `json:"latency_ms"`
	SampleRows []string `json:"sample_rows,omitempty"`
	Passed     bool     `json:"passed"`
	Detail     string   `json:"detail,omitempty"`
}

// SpannerDDLProbeResult captures Probe 1: 3/3 Spanner Omni readiness + DDL checks.
type SpannerDDLProbeResult struct {
	Readiness             spanner_cli.ReadinessResult `json:"readiness"`
	Database              string                      `json:"database"`
	StatementCount        int                         `json:"statement_count"`
	MetadataGraphPresent  bool                        `json:"metadata_graph_present"`
	MetaProvenancePresent bool                        `json:"meta_provenance_present"`
	VerifiedTables        []string                    `json:"verified_tables"`
	MissingTables         []string                    `json:"missing_tables,omitempty"`
	SmokeQueryLatencyMs   float64                     `json:"smoke_query_latency_ms"`
	SmokeQueryPassed      bool                        `json:"smoke_query_passed"`
	Passed                bool                        `json:"passed"`
	Reasons               []string                    `json:"reasons,omitempty"`
}

// GraphzSnapshot records parsed live telemetry returned by jj-server :50052/graphz.
type GraphzSnapshot struct {
	PodName              string         `json:"pod_name,omitempty"`
	HTTPStatus           int            `json:"http_status"`
	Enabled              bool           `json:"enabled"`
	GraphName            string         `json:"graph_name,omitempty"`
	StoreBackend         string         `json:"store_backend,omitempty"`
	Database             string         `json:"database,omitempty"`
	Projects             int64          `json:"projects"`
	Repos                int64          `json:"repos"`
	Objects              int64          `json:"objects"`
	Commits              int64          `json:"commits"`
	CommitParents        int64          `json:"commit_parent_edges"`
	CommitTreeEdges      int64          `json:"commit_tree_edges"`
	TreeEntryEdges       int64          `json:"tree_entry_edges"`
	Operations           int64          `json:"operations"`
	OperationParentEdges int64          `json:"operation_parent_edges"`
	OpHeads              int64          `json:"op_heads"`
	Workspaces           int64          `json:"workspaces"`
	GQLQueriesTotal      int64          `json:"gql_queries_total"`
	GQLErrorsTotal       int64          `json:"gql_errors_total"`
	GQLP50Ms             float64        `json:"gql_p50_ms"`
	GQLP95Ms             float64        `json:"gql_p95_ms"`
	LatencyMs            float64        `json:"latency_ms"`
	RawFields            map[string]any `json:"raw_fields,omitempty"`
	Passed               bool           `json:"passed"`
	Detail               string         `json:"detail,omitempty"`
}

// MetaGraphzSnapshot records parsed live telemetry returned by jj-meta :8080/graphz.
type MetaGraphzSnapshot struct {
	HTTPStatus      int     `json:"http_status"`
	GraphName       string  `json:"graph_name,omitempty"`
	Database        string  `json:"database,omitempty"`
	Entities        int64   `json:"entities"`
	Contexts        int64   `json:"contexts"`
	HasContextEdges int64   `json:"has_context_edges"`
	Associations    int64   `json:"associations"`
	LatencyMs       float64 `json:"latency_ms"`
	Passed          bool    `json:"passed"`
	Detail          string  `json:"detail,omitempty"`
}

// MetaProvenanceProbeResult captures Probe 2: /graphz + jj-meta live write & GQL.
type MetaProvenanceProbeResult struct {
	Graphz                GraphzSnapshot     `json:"graphz"`
	MetaGraphz            MetaGraphzSnapshot `json:"meta_graphz"`
	CommitURI             string             `json:"commit_uri"`
	TaskURI               string             `json:"task_uri"`
	ActorURI              string             `json:"actor_uri"`
	ContextID             string             `json:"context_id"`
	RecordContextPassed   bool               `json:"record_context_passed"`
	CreateAssocPassed     bool               `json:"create_assoc_passed"`
	GetProvenanceEntities int                `json:"get_provenance_entities"`
	GetProvenanceContexts int                `json:"get_provenance_contexts"`
	GetProvenanceAssocs   int                `json:"get_provenance_assocs"`
	GetProvenancePassed   bool               `json:"get_provenance_passed"`
	GQLTraversals         []GQLQueryProbe    `json:"gql_traversals"`
	Passed                bool               `json:"passed"`
	Reasons               []string           `json:"reasons,omitempty"`
}

// ClientFlowResult records one live client flavor ("jj-lite" or "jj") commit chain run.
type ClientFlowResult struct {
	ClientFlavor     string   `json:"client_flavor"`
	MountMode        string   `json:"mount_mode"`
	AgentImage       string   `json:"agent_image"`
	ProjectID        string   `json:"project_id"`
	RepoID           string   `json:"repo_id"`
	WorkspaceID      string   `json:"workspace_id"`
	OwnerSub         string   `json:"owner_sub,omitempty"`
	BaseCommitID     string   `json:"base_commit_id"`
	ChainDepth       int      `json:"chain_depth"`
	CommitIDs        []string `json:"commit_ids"`
	TipCommitID      string   `json:"tip_commit_id"`
	TipRootTreeID    string   `json:"tip_root_tree_id"`
	DeterministicOID string   `json:"deterministic_blob_oid,omitempty"`
	BlobSHA256       string   `json:"blob_sha256,omitempty"`
	WorkspaceInitMs  float64  `json:"workspace_init_ms"`
	WallSeconds      float64  `json:"wall_seconds"`
	Passed           bool     `json:"passed"`
	Error            string   `json:"error,omitempty"`
}

// ClientFlowsAndGQLResult captures Probe 3: jj-lite + jj flows + 4 ISO GQL traversals.
type ClientFlowsAndGQLResult struct {
	JJLite        ClientFlowResult `json:"jj_lite"`
	JJ            ClientFlowResult `json:"jj"`
	GQLTraversals []GQLQueryProbe  `json:"gql_traversals"`
	Passed        bool             `json:"passed"`
	Reasons       []string         `json:"reasons,omitempty"`
}

// ConcurrentWaveResult captures 20-sandbox concurrent commits against Spanner Graph.
type ConcurrentWaveResult struct {
	Concurrency             int          `json:"concurrency"`
	CommitsPerSandbox       int          `json:"commits_per_sandbox"`
	ClientFlavor            string       `json:"client_flavor"`
	Launched                int          `json:"launched"`
	Succeeded               int          `json:"succeeded"`
	Failed                  int          `json:"failed"`
	ClockSkewClampedCount   int          `json:"clock_skew_clamped_count,omitempty"`
	ExpectedCommits         int          `json:"expected_commits"`
	TotalCommitsPersisted   int          `json:"total_commits_persisted"`
	LostCommits             int          `json:"lost_commits"`
	WallSeconds             float64      `json:"wall_seconds"`
	CommitsPerSec           float64      `json:"commits_per_sec"`
	WaveWallCommitsPerSec   float64      `json:"wave_wall_commits_per_sec"`
	CommitOnlyWallSeconds   float64      `json:"commit_only_wall_seconds"`
	CommitOnlyCommitsPerSec float64      `json:"commit_only_commits_per_sec"`
	SandboxBootMs           SummaryStats `json:"sandbox_boot_ms"`
	WorkspaceInitMs         SummaryStats `json:"workspace_init_ms"`
	TotalReadyMs            SummaryStats `json:"total_ready_ms"`
	CommitLatencyMs         SummaryStats `json:"commit_latency_ms"`
	VerifiedViaServer       bool         `json:"verified_via_server"`
	Passed                  bool         `json:"passed"`
	Error                   string       `json:"error,omitempty"`
}

// ReconcileOpHeadsResult captures lock-free multi-writer ReconcileOpHeads metrics.
type ReconcileOpHeadsResult struct {
	Concurrency          int          `json:"concurrency"`
	Rounds               int          `json:"rounds"`
	ReconciledRounds     int          `json:"reconciled_rounds"`
	SharedRepoPrefix     string       `json:"shared_repo_prefix"`
	PreReconcileMaxHeads int          `json:"pre_reconcile_max_heads"`
	PostReconcileHeads   int          `json:"post_reconcile_heads"`
	MergedHeadCount      int          `json:"merged_head_count"`
	ExpectedCommits      int          `json:"expected_commits"`
	ReachableCommits     int          `json:"reachable_commits"`
	LostCommits          int          `json:"lost_commits"`
	LostOps              int          `json:"lost_ops"`
	GQLPostOpHeadCount   int          `json:"gql_post_op_head_count"`
	LatencyMs            SummaryStats `json:"latency_ms"`
	Passed               bool         `json:"passed"`
	Error                string       `json:"error,omitempty"`
}

// ConcurrencyAndReconcileResult captures Probe 4.
type ConcurrencyAndReconcileResult struct {
	ConcurrentWave   ConcurrentWaveResult   `json:"concurrent_wave"`
	ReconcileOpHeads ReconcileOpHeadsResult `json:"reconcile_op_heads"`
	Passed           bool                   `json:"passed"`
	Reasons          []string               `json:"reasons,omitempty"`
}

// LargeBlobFlavorResult captures one client flavor's 24 MB Linux 7.4-rc5 blob read.
type LargeBlobFlavorResult struct {
	ClientFlavor         string  `json:"client_flavor"`
	ProjectID            string  `json:"project_id"`
	RepoID               string  `json:"repo_id"`
	CommitID             string  `json:"commit_id"`
	TreeID               string  `json:"tree_id"`
	BlobPath             string  `json:"blob_path"`
	ExpectedBytes        int64   `json:"expected_bytes"`
	ActualBytes          int64   `json:"actual_bytes"`
	SHA256               string  `json:"sha256"`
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

// OIDParityResult records byte-exact Git SHA-1 and SHA-256 OID parity between jj-lite and jj.
type OIDParityResult struct {
	SHA1Checked       bool   `json:"sha1_checked"`
	SHA1BlobMatch     bool   `json:"sha1_blob_match"`
	SHA1TreeMatch     bool   `json:"sha1_tree_match"`
	SHA1JJLiteBlobOID string `json:"sha1_jj_lite_blob_oid,omitempty"`
	SHA1JJBlobOID     string `json:"sha1_jj_blob_oid,omitempty"`
	SHA1JJLiteTreeOID string `json:"sha1_jj_lite_tree_oid,omitempty"`
	SHA1JJTreeOID     string `json:"sha1_jj_tree_oid,omitempty"`
	SHA256Checked     bool   `json:"sha256_checked"`
	SHA256BlobMatch   bool   `json:"sha256_blob_match"`
	SHA256TreeMatch   bool   `json:"sha256_tree_match"`
	SHA256JJLiteBlob  string `json:"sha256_jj_lite_blob_oid,omitempty"`
	SHA256JJBlob      string `json:"sha256_jj_blob_oid,omitempty"`
	SHA256JJLiteTree  string `json:"sha256_jj_lite_tree_oid,omitempty"`
	SHA256JJTree      string `json:"sha256_jj_tree_oid,omitempty"`
	Passed            bool   `json:"passed"`
	Detail            string `json:"detail,omitempty"`
}

// LargeBlobAndParityResult captures Probe 5.
type LargeBlobAndParityResult struct {
	JJLite    LargeBlobFlavorResult `json:"jj_lite"`
	JJ        LargeBlobFlavorResult `json:"jj"`
	OIDParity OIDParityResult       `json:"oid_parity"`
	Passed    bool                  `json:"passed"`
	Reasons   []string              `json:"reasons,omitempty"`
}

// GCSDirectProbeResult captures real GCS JSON/REST API CRUD + range verification.
type GCSDirectProbeResult struct {
	Bucket           string  `json:"bucket"`
	ObjectName       string  `json:"object_name"`
	PayloadBytes     int     `json:"payload_bytes"`
	PayloadSHA256    string  `json:"payload_sha256"`
	UploadPassed     bool    `json:"upload_passed"`
	UploadLatencyMs  float64 `json:"upload_latency_ms"`
	ReadPassed       bool    `json:"read_passed"`
	ReadLatencyMs    float64 `json:"read_latency_ms"`
	RangePassed      bool    `json:"range_passed"`
	RangeStatus      int     `json:"range_status"`
	HeadPassed       bool    `json:"head_passed"`
	HeadSizeBytes    int64   `json:"head_size_bytes"`
	DeletePassed     bool    `json:"delete_passed"`
	PostDeleteStatus int     `json:"post_delete_status"`
	Passed           bool    `json:"passed"`
	Error            string  `json:"error,omitempty"`
}

// ServiceRoundTripResult captures a real jj-server / jj-meta write+read round-trip
// against a configured blobstore backend ("gcs" or "local").
type ServiceRoundTripResult struct {
	Backend               string  `json:"backend"`
	Namespace             string  `json:"namespace"`
	ServerBlobBackendEnv  string  `json:"server_blob_backend_env,omitempty"`
	ServerRoundTripPassed bool    `json:"server_round_trip_passed"`
	MetaOffloadPassed     bool    `json:"meta_offload_passed"`
	MetaOffloadBytes      int     `json:"meta_offload_bytes,omitempty"`
	LatencyMs             float64 `json:"latency_ms"`
	Passed                bool    `json:"passed"`
	Detail                string  `json:"detail,omitempty"`
}

// StorageAndToggleProbeResult captures Probe 6: live GCS + local blobstore + bazel=false.
type StorageAndToggleProbeResult struct {
	GCSDirect     GCSDirectProbeResult                `json:"gcs_direct"`
	GCSRoundTrip  ServiceRoundTripResult              `json:"gcs_round_trip"`
	LocalSmoke    ServiceRoundTripResult              `json:"local_smoke"`
	BazelDisabled helm_checks.LiveBazelDisabledResult `json:"bazel_disabled"`
	Passed        bool                                `json:"passed"`
	Reasons       []string                            `json:"reasons,omitempty"`
}

// SecurityAssertion records one live security/auth/RBAC/NetworkPolicy check.
type SecurityAssertion struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Code   string `json:"code"`
	Detail string `json:"detail"`
}

// SecurityProbeResult captures Probe 7.
type SecurityProbeResult struct {
	UnauthRejected        bool                `json:"unauth_rejected"`
	CrossOwnerRejected    bool                `json:"cross_owner_rejected"`
	CrossProjectRejected  bool                `json:"cross_project_rejected"`
	ForeignSARejected     bool                `json:"foreign_sa_rejected"`
	CommitTokenReadOnly   bool                `json:"commit_token_read_only"`
	MetaUnauthRejected    bool                `json:"meta_unauth_rejected"`
	RBACAndNetPolVerified bool                `json:"rbac_and_netpol_verified"`
	PodHardeningVerified  bool                `json:"pod_hardening_verified"`
	Assertions            []SecurityAssertion `json:"assertions"`
	Passed                bool                `json:"passed"`
	Reasons               []string            `json:"reasons,omitempty"`
}

// RunResult is the complete raw JSON artifact written for one live E2E suite execution.
type RunResult struct {
	SchemaVersion           string                        `json:"schema_version"`
	RunID                   string                        `json:"run_id"`
	ClusterContext          string                        `json:"cluster_context"`
	ChartDir                string                        `json:"chart_dir"`
	SpannerNamespace        string                        `json:"spanner_namespace"`
	SpannerDatabase         string                        `json:"spanner_database"`
	MetadataGraphName       string                        `json:"metadata_graph_name"`
	MetaGraphName           string                        `json:"meta_graph_name"`
	SystemNamespace         string                        `json:"system_namespace"`
	AgentNamespace          string                        `json:"agent_namespace"`
	GCSBucket               string                        `json:"gcs_bucket"`
	StartedAt               string                        `json:"started_at"`
	FinishedAt              string                        `json:"finished_at"`
	WallSeconds             float64                       `json:"wall_seconds"`
	HelmMatrix              helm_checks.MatrixResult      `json:"helm_matrix"`
	SpannerDDL              SpannerDDLProbeResult         `json:"spanner_ddl"`
	MetaProvenance          MetaProvenanceProbeResult     `json:"meta_provenance"`
	ClientFlowsAndGQL       ClientFlowsAndGQLResult       `json:"client_flows_and_gql"`
	ConcurrencyAndReconcile ConcurrencyAndReconcileResult `json:"concurrency_and_reconcile"`
	LargeBlobAndParity      LargeBlobAndParityResult      `json:"large_blob_and_parity"`
	StorageAndToggle        StorageAndToggleProbeResult   `json:"storage_and_toggle"`
	Security                SecurityProbeResult           `json:"security"`
	AllPassed               bool                          `json:"all_passed"`
	FailureReasons          []string                      `json:"failure_reasons,omitempty"`
}

// EvaluatePass recomputes AllPassed and FailureReasons deterministically from all probes.
func (r *RunResult) EvaluatePass() {
	var reasons []string
	if !r.HelmMatrix.Passed {
		reasons = append(reasons, "helm_matrix failed")
	}
	if !r.SpannerDDL.Passed {
		reasons = append(reasons, "probe1_spanner_ddl failed")
	}
	if !r.MetaProvenance.Passed {
		reasons = append(reasons, "probe2_graphz_meta_provenance failed")
	}
	if !r.ClientFlowsAndGQL.Passed {
		reasons = append(reasons, "probe3_client_flows_and_gql failed")
	}
	if !r.ConcurrencyAndReconcile.Passed {
		reasons = append(reasons, "probe4_concurrency_and_reconcile failed")
	}
	if !r.LargeBlobAndParity.Passed {
		reasons = append(reasons, "probe5_large_blob_and_parity failed")
	}
	if !r.StorageAndToggle.Passed {
		reasons = append(reasons, "probe6_storage_and_bazel_toggle failed")
	}
	if !r.Security.Passed {
		reasons = append(reasons, "probe7_security failed")
	}
	r.FailureReasons = reasons
	r.AllPassed = len(reasons) == 0
}

// WriteRawJSON writes v as indented JSON to path after enforcing the outside-repository guard.
func WriteRawJSON(path string, v any) error {
	if err := config.ValidateRawOutputPath(path); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("creating directory for %q: %w", path, err)
	}
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("marshaling JSON for %q: %w", path, err)
	}
	raw = append(raw, '\n')
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		return fmt.Errorf("writing %q: %w", path, err)
	}
	return nil
}

// ReadJSON reads and decodes a JSON file from path into dst.
func ReadJSON(path string, dst any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("reading %q: %w", path, err)
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("decoding JSON %q: %w", path, err)
	}
	return nil
}
