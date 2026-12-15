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

package report

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/e2e"
	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/helm_checks"
	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/spanner_cli"
)

func buildSampleRunResult(t *testing.T) *e2e.RunResult {
	t.Helper()
	sample := &e2e.RunResult{
		SchemaVersion:     "1",
		RunID:             "sg261202",
		ClusterContext:    "gke_my-gcp-project_us-central1-a_jj-server",
		SpannerNamespace:  "spanner-ns",
		SpannerDatabase:   "jjserver",
		MetadataGraphName: "JjServerMetadataGraph",
		MetaGraphName:     "MetaProvenanceGraph",
		GCSBucket:         "my-gcp-project-jj-server-blobs",
		StartedAt:         "2026-12-02T04:00:00Z",
		FinishedAt:        "2026-12-02T04:08:30Z",
		WallSeconds:       510.0,
		HelmMatrix: helm_checks.MatrixResult{
			DeployMode: "template-only",
			Variants: []helm_checks.VariantResult{
				{
					Variant:            helm_checks.VariantSpec{ID: "default", Label: "default (bazel=true, postgres, minio)"},
					LintPassed:         true,
					TemplatePassed:     true,
					KubeconformChecked: true,
					KubeconformPassed:  true,
					ResourceCount:      84,
					StrictAuthVerified: true,
					Passed:             true,
				},
			},
			NegativeGuards: []helm_checks.NegativeGuardResult{
				{ID: "gcs_without_bucket", Rejected: true},
			},
			Passed: true,
		},
		SpannerDDL: e2e.SpannerDDLProbeResult{
			Readiness:             spanner_cli.ReadinessResult{RunningReadyPods: 3, ExpectedPods: 3, Passed: true},
			Database:              "jjserver",
			MetadataGraphPresent:  true,
			MetaProvenancePresent: true,
			VerifiedTables:        e2e.RequiredJjServerTables,
			SmokeQueryPassed:      true,
			Passed:                true,
		},
		MetaProvenance: e2e.MetaProvenanceProbeResult{
			Graphz: e2e.GraphzSnapshot{
				HTTPStatus:      200,
				Enabled:         true,
				GraphName:       "JjServerMetadataGraph",
				StoreBackend:    "spanner-graph",
				Projects:        2,
				Repos:           25,
				Commits:         215,
				CommitParents:   214,
				Operations:      230,
				OpHeads:         25,
				Workspaces:      2,
				GQLQueriesTotal: 19,
				GQLP50Ms:        5.12,
				GQLP95Ms:        14.80,
				Passed:          true,
			},
			MetaGraphz: e2e.MetaGraphzSnapshot{
				HTTPStatus:      200,
				GraphName:       "MetaProvenanceGraph",
				Entities:        3,
				Contexts:        1,
				HasContextEdges: 1,
				Associations:    2,
				Passed:          true,
			},
			GetProvenanceEntities: 3,
			GetProvenanceContexts: 1,
			GetProvenanceAssocs:   2,
			GetProvenancePassed:   true,
			GQLTraversals: []e2e.GQLQueryProbe{
				{Name: "meta_entity_associated_with_multihop", GraphName: "MetaProvenanceGraph", RowCount: 2, LatencyMs: 11.4, Passed: true, Detail: "verified 1-hop and 2-hop"},
				{Name: "meta_entity_has_context", GraphName: "MetaProvenanceGraph", RowCount: 1, LatencyMs: 8.2, Passed: true, Detail: "verified context"},
			},
			Passed: true,
		},
		ClientFlowsAndGQL: e2e.ClientFlowsAndGQLResult{
			JJLite: e2e.ClientFlowResult{ClientFlavor: "jj-lite", MountMode: "fuse", ChainDepth: 5, CommitIDs: []string{"1", "2", "3", "4", "5"}, WorkspaceInitMs: 74.1, Passed: true},
			JJ:     e2e.ClientFlowResult{ClientFlavor: "jj", MountMode: "direct", ChainDepth: 5, CommitIDs: []string{"1", "2", "3", "4", "5"}, WorkspaceInitMs: 112.4, Passed: true},
			GQLTraversals: []e2e.GQLQueryProbe{
				{Name: "server_graph_ancestors", GraphName: "JjServerMetadataGraph", RowCount: 5, LatencyMs: 4.8, Passed: true, Detail: "backend=spanner-graph matched 4/4 chain ancestors"},
				{Name: "server_graph_tree_objects", GraphName: "JjServerMetadataGraph", RowCount: 14, LatencyMs: 6.1, Passed: true, Detail: "backend=spanner-graph reached 14 tree/blob objects"},
				{Name: "server_graph_commit_parents", GraphName: "JjServerMetadataGraph", RowCount: 1, LatencyMs: 2.4, Passed: true, Detail: "backend=spanner-graph returned 1 parent"},
			},
			Passed: true,
		},
		ConcurrencyAndReconcile: e2e.ConcurrencyAndReconcileResult{
			ConcurrentWave: e2e.ConcurrentWaveResult{
				Concurrency:             20,
				CommitsPerSandbox:       10,
				ExpectedCommits:         200,
				TotalCommitsPersisted:   200,
				LostCommits:             0,
				CommitsPerSec:           3.10,
				WaveWallCommitsPerSec:   3.10,
				CommitOnlyWallSeconds:   4.00,
				CommitOnlyCommitsPerSec: 50.00,
				TotalReadyMs:            e2e.SummaryStats{Count: 20, P50: 14100.0, P95: 18500.0},
				CommitLatencyMs:         e2e.SummaryStats{Count: 200, P50: 28.40, P95: 41.20},
				Passed:                  true,
			},
			ReconcileOpHeads: e2e.ReconcileOpHeadsResult{
				Rounds:               3,
				ReconciledRounds:     3,
				PreReconcileMaxHeads: 20,
				PostReconcileHeads:   1,
				LostCommits:          0,
				LostOps:              0,
				LatencyMs:            e2e.SummaryStats{Count: 3, P50: 390.50, P95: 420.10},
				Passed:               true,
			},
			Passed: true,
		},
		LargeBlobAndParity: e2e.LargeBlobAndParityResult{
			JJLite: e2e.LargeBlobFlavorResult{ActualBytes: 24009174, SHA256: "6138d7fd72ceabcdef", ColdReadLatencyMs: 340.10, AgentVmRSSDeltaMiB: 24.5, ServerVmRSSDeltaMiB: 1.2, Passed: true},
			JJ:     e2e.LargeBlobFlavorResult{ActualBytes: 24009174, SHA256: "6138d7fd72ceabcdef", ColdReadLatencyMs: 315.40, AgentVmRSSDeltaMiB: 23.1, ServerVmRSSDeltaMiB: 0.9, Passed: true},
			OIDParity: e2e.OIDParityResult{
				SHA1Checked:       true,
				SHA1BlobMatch:     true,
				SHA1TreeMatch:     true,
				SHA1JJLiteBlobOID: "82aeaab471510000",
				SHA1JJBlobOID:     "82aeaab471510000",
				SHA1JJLiteTreeOID: "d292c43db21a0000",
				SHA1JJTreeOID:     "d292c43db21a0000",
				SHA256Checked:     true,
				SHA256BlobMatch:   true,
				SHA256TreeMatch:   true,
				SHA256JJLiteBlob:  "80b0baf2d1e80000",
				SHA256JJBlob:      "80b0baf2d1e80000",
				SHA256JJLiteTree:  "9d7f496a8f040000",
				SHA256JJTree:      "9d7f496a8f040000",
				Passed:            true,
			},
			Passed: true,
		},
		StorageAndToggle: e2e.StorageAndToggleProbeResult{
			GCSDirect:     e2e.GCSDirectProbeResult{Bucket: "my-gcp-project-jj-server-blobs", UploadLatencyMs: 42.1, ReadLatencyMs: 38.4, RangeStatus: 206, HeadSizeBytes: 131209, PostDeleteStatus: 404, Passed: true},
			GCSRoundTrip:  e2e.ServiceRoundTripResult{Backend: "gcs", Namespace: "sg-gcs", LatencyMs: 210.5, Passed: true, Detail: "server+meta ok"},
			LocalSmoke:    e2e.ServiceRoundTripResult{Backend: "local", Namespace: "sg-local", LatencyMs: 85.2, Passed: true, Detail: "local ok"},
			BazelDisabled: helm_checks.LiveBazelDisabledResult{Namespace: "sg-nobazel", BazelRBEPodCount: 0, BazelBuildPodCount: 0, JJServerHealthzStatus: 200, JJServerBazelDisabledConfig: true, ZeroBazelBuildDialErrors: true, Passed: true},
			Passed:        true,
		},
		Security: e2e.SecurityProbeResult{
			Assertions: []e2e.SecurityAssertion{
				{Name: "jj_server_unauth_rejected", Passed: true, Code: "Unauthenticated", Detail: "missing token"},
				{Name: "cross_owner_run_actions_denied", Passed: true, Code: "PermissionDenied", Detail: "wrong owner"},
			},
			Passed: true,
		},
	}
	sample.EvaluatePass()
	if !sample.AllPassed {
		t.Fatalf("sample EvaluatePass failed: %v", sample.FailureReasons)
	}
	return sample
}

func TestLoadPostgresBaselineRequiresRealFile(t *testing.T) {
	// Empty path returns (nil, nil) so baseline columns are omitted cleanly.
	base, err := LoadPostgresBaseline("")
	if err != nil || base != nil {
		t.Fatalf("LoadPostgresBaseline(\"\") = (%+v, %v), want (nil, nil)", base, err)
	}

	// Non-existent path MUST return an error (no hardcoded fallback).
	if base, err := LoadPostgresBaseline(filepath.Join(t.TempDir(), "missing.json")); err == nil || base != nil {
		t.Fatalf("LoadPostgresBaseline(missing) = (%+v, %v), want (nil, error)", base, err)
	}

	// Empty/garbage Markdown file MUST return an error.
	badPath := filepath.Join(t.TempDir(), "garbage.md")
	_ = os.WriteFile(badPath, []byte("# Not a baseline report\n"), 0o644)
	if base, err := LoadPostgresBaseline(badPath); err == nil || base != nil {
		t.Fatalf("LoadPostgresBaseline(garbage) = (%+v, %v), want (nil, error)", base, err)
	}

	// Valid matrix_summary.json parses cleanly.
	jsonPath := filepath.Join(t.TempDir(), "matrix_summary.json")
	summaryJSON := `{
		"run_id": "pg-parsed-01",
		"cells": {
			"k8s_jj_lite": {
				"cold_boot": {"total_ready_ms": {"count": 20, "p50": 15000.0, "p95": 20000.0}},
				"concurrent_commits": {"total_commits_persisted": 200, "lost_commits": 0, "wave_wall_commits_per_sec": 3.00, "commit_only_commits_per_sec": 40.00, "commit_latency_ms": {"count": 200, "p50": 32.0, "p95": 45.0}},
				"reconcile_op_heads": {"post_reconcile_heads": 1, "lost_commits": 0, "latency_ms": {"count": 3, "p50": 500.0, "p95": 580.0}},
				"large_blob": {"actual_bytes": 24009174, "cold_read_latency_ms": 360.0, "agent_vmrss_delta_mib": 19.5, "server_vmrss_delta_mib": 2.25}
			},
			"k8s_jj": {
				"large_blob": {"actual_bytes": 24009174, "cold_read_latency_ms": 330.0, "agent_vmrss_delta_mib": 28.0}
			},
			"substrate_jj_lite": {
				"cold_boot": {"total_ready_ms": {"count": 20, "p50": 700.0, "p95": 820.0}},
				"concurrent_commits": {"total_commits_persisted": 200, "lost_commits": 0, "wave_wall_commits_per_sec": 8.00, "commit_only_commits_per_sec": 60.00, "commit_latency_ms": {"count": 200, "p50": 48.0, "p95": 68.0}},
				"reconcile_op_heads": {"post_reconcile_heads": 1, "lost_commits": 0, "latency_ms": {"count": 3, "p50": 410.0, "p95": 450.0}},
				"large_blob": {"actual_bytes": 24009174, "cold_read_latency_ms": 510.0, "agent_vmrss_delta_mib": 21.0, "server_vmrss_delta_mib": 1.75}
			},
			"substrate_jj": {
				"large_blob": {"actual_bytes": 24009174, "cold_read_latency_ms": 620.0, "agent_vmrss_delta_mib": 26.5}
			}
		}
	}`
	if err := os.WriteFile(jsonPath, []byte(summaryJSON), 0o644); err != nil {
		t.Fatalf("writing JSON fixture: %v", err)
	}
	parsed, err := LoadPostgresBaseline(jsonPath)
	if err != nil {
		t.Fatalf("LoadPostgresBaseline(json) failed: %v", err)
	}
	if parsed.RunID != "pg-parsed-01" || parsed.K8sJJLiteCommitOnlyCommitsPerSec != 40.00 ||
		parsed.K8sJJLiteCommitsPerSec != 3.00 || parsed.SubstrateJJBlobReadMs != 620.0 {
		t.Fatalf("unexpected parsed JSON baseline: %+v", parsed)
	}

	// Valid Markdown report parses cleanly.
	mdPath := filepath.Join(t.TempDir(), "REPORT.md")
	mdContent := `# Report
- **Run ID:** ` + "`pg-md-02`" + `
| Metric | sub-lite | sub-jj | k8s-lite | k8s-jj |
| :--- | ---: | ---: | ---: | ---: |
| Total cold-ready p50 / p95 (ms) | 710.00 / 810.00 | 720.00 / 830.00 | 12000.00 / 16000.00 | 12500.00 / 16500.00 |
| Commit-only throughput (commits/s) | 64.00 | 55.00 | 44.00 | 38.00 |
| Wave rate incl. boot/teardown (commits/s) | 8.50 | 7.50 | 3.20 | 2.90 |
| Per-commit latency p50 / p95 (ms) | 40.00 / 60.00 | 45.00 / 65.00 | 29.00 / 39.00 | 31.00 / 41.00 |
| 24 MB Linux blob cold read (ms) | 500.00 | 590.00 | 345.00 | 320.00 |
`
	if err := os.WriteFile(mdPath, []byte(mdContent), 0o644); err != nil {
		t.Fatalf("writing MD fixture: %v", err)
	}
	parsedMD, err := LoadPostgresBaseline(mdPath)
	if err != nil {
		t.Fatalf("LoadPostgresBaseline(md) failed: %v", err)
	}
	if parsedMD.RunID != "pg-md-02" || parsedMD.K8sJJLiteCommitOnlyCommitsPerSec != 44.00 ||
		parsedMD.K8sJJLiteCommitsPerSec != 3.20 || parsedMD.SubstrateJJBlobReadMs != 590.00 {
		t.Fatalf("unexpected parsed MD baseline: %+v", parsedMD)
	}

	// Audited modality_matrix REPORT.md lifecycle-inclusive wave rate label parses cleanly.
	auditedMD := `# Report
- **Run ID:** ` + "`mx261201v2`" + `
| Metric | sub-lite | sub-jj | k8s-lite | k8s-jj |
| :--- | ---: | ---: | ---: | ---: |
| 20-sandbox lifecycle-inclusive wave rate (c/s, ~98% boot/teardown, 20 repos, 0 merges) | 7.01 | 6.21 | 2.77 | 2.72 |
`
	parsedAudited, err := parseBaselineMarkdown(auditedMD)
	if err != nil {
		t.Fatalf("parseBaselineMarkdown(auditedMD) failed: %v", err)
	}
	if parsedAudited.K8sJJLiteCommitsPerSec != 2.77 || parsedAudited.SubstrateJJLiteCommitsPerSec != 7.01 {
		t.Fatalf("unexpected audited MD wave rates: %+v", parsedAudited)
	}
}

func TestRenderMarkdownWithoutBaselineOmitsHardcodedLiterals(t *testing.T) {
	sample := buildSampleRunResult(t)
	md1 := RenderMarkdown(sample, nil, "/tmp/jj_server_work/spanner_graph_e2e/sg261202")
	md2 := RenderMarkdown(sample, nil, "/tmp/jj_server_work/spanner_graph_e2e/sg261202")
	if md1 != md2 {
		t.Fatalf("RenderMarkdown is non-deterministic")
	}

	requiredSnippets := []string{
		"- **Status:** PASS",
		"- **PostgreSQL Baseline:** none provided",
		"## 2. Spanner Graph Performance Summary",
		"| Metric | Spanner Graph (Live K8s) |",
		"| Commit-only throughput (commits/s) | 50.00 |",
		"| Wave rate incl. boot/teardown (commits/s) | 3.10 |",
		"server_graph_ancestors",
		"server_graph_tree_objects",
		"server_graph_commit_parents",
		"meta_entity_associated_with_multihop",
		"meta_entity_has_context",
	}
	for _, want := range requiredSnippets {
		if !strings.Contains(md1, want) {
			t.Errorf("rendered report missing %q", want)
		}
	}

	// Ensure zero hardcoded legacy baseline literals or LaTeX syntax appear.
	bannedLiterals := []string{
		"mx261201v2", "606.98", "660.94", "70.16", "426.90", "exact parity",
		"685.18", "+3.36", "+46.33", "+24.08", "+23.75", "+23.33",
		`\frac`, `\times`, `$$`,
	}
	for _, banned := range bannedLiterals {
		if strings.Contains(md1, banned) {
			t.Errorf("rendered report must not contain hardcoded literal %q", banned)
		}
	}

	// Verify every Markdown table row starts and ends with '|' on a single line.
	for _, line := range strings.Split(md1, "\n") {
		if strings.HasPrefix(line, "| ") && !strings.HasSuffix(line, " |") {
			t.Errorf("malformed non-single-line GFM table row: %q", line)
		}
	}
}

func TestRenderMarkdownWithParsedBaselineAndFailureSection(t *testing.T) {
	sample := buildSampleRunResult(t)
	base := &PostgresBaseline{
		RunID:                            "pg-parsed-99",
		SourcePath:                       "/tmp/baselines/matrix_summary.json",
		K8sJJLiteColdReadyP50Ms:          15000.0,
		K8sJJLiteColdReadyP95Ms:          20000.0,
		K8sJJLiteCommitOnlyCommitsPerSec: 40.00,
		K8sJJLiteCommitsPerSec:           3.00,
		K8sJJLiteCommitP50Ms:             32.00,
		K8sJJLiteCommitP95Ms:             45.00,
		K8sJJLiteReconcileP50Ms:          500.00,
		K8sJJLiteReconcileP95Ms:          580.00,
		K8sJJLiteBlobReadMs:              360.00,
		K8sJJBlobReadMs:                  330.00,
		SubstrateJJLiteCommitsPerSec:     8.00,
		SubstrateJJLiteCommitP50Ms:       48.00,
		SubstrateJJLiteReconcileP50Ms:    410.00,
		SubstrateJJLiteBlobReadMs:        510.00,
	}

	md := RenderMarkdown(sample, base, "/tmp/jj_server_work/spanner_graph_e2e/sg261202")
	for _, want := range []string{
		"- **PostgreSQL Baseline:** `pg-parsed-99` (`/tmp/baselines/matrix_summary.json`)",
		"## 2. Spanner Graph vs PostgreSQL Baseline (`pg-parsed-99`)",
		"| Commit-only throughput (commits/s) | 50.00 | 40.00 | +25.00% | N/A |",
		"| Wave rate incl. boot/teardown (commits/s) | 3.10 | 3.00 | +3.33% | 8.00 |",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("rendered baseline report missing %q:\n%s", want, md)
		}
	}
	if strings.Contains(md, "mx261201v2") || strings.Contains(md, "606.98") || strings.Contains(md, "exact parity") {
		t.Errorf("baseline report leaked hardcoded literals")
	}

	sample.Security.Passed = false
	sample.EvaluatePass()
	mdFail := RenderMarkdown(sample, nil, "")
	if !strings.Contains(mdFail, "- **Status:** FAIL") || !strings.Contains(mdFail, "## 7. Failure Reasons") {
		t.Errorf("expected FAIL status and Failure Reasons section")
	}
}
