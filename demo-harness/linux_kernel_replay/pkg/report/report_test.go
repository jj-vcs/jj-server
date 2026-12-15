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
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/gitwalk"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/ingest"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/livewindow"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/stats"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/verify"
)

func TestRenderMarkdownSideBySideAndNoCitCPaths(t *testing.T) {
	tmp := t.TempDir()
	spDir := filepath.Join(tmp, "spanner-graph")
	pgDir := filepath.Join(tmp, "postgres")
	if err := os.MkdirAll(spDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(spDir) error: %v", err)
	}
	if err := os.MkdirAll(pgDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(pgDir) error: %v", err)
	}

	inv := gitwalk.RepoInventory{
		TotalCommits:          1350000,
		RootCommitOID:         "1da177e4c3f41524e886b7f1b8a0c1fc7321cac2",
		HeadCommitOID:         "fe6ff8d5d675c01793b9f051d16055dd4aa75244",
		LargestOctopusOID:     "2cde51fbd0f310c8a85a9e996215c25293680299",
		LargestOctopusParents: 66,
	}

	writeTestJSON(t, filepath.Join(spDir, "ingest_summary.json"), ingest.Summary{
		RunID:                "lkr261203",
		Backend:              "spanner-graph",
		ObjectsScope:         "window-closure",
		ClosureCommitCount:   506,
		Inventory:            inv,
		CommitsIngested:      1349500,
		TreesIngested:        5200000,
		BlobsIngested:        3400000,
		SymlinksIngested:     1200,
		ChunkedBlobsIngested: 14,
		TotalObjectsIngested: 9950714,
		TotalPayloadGiB:      42.5,
		WallSeconds:          3200.0,
		CommitsPerSec:        421.72,
		ObjectsPerSec:        3109.60,
		ThroughputMiBPerSec:  13.60,
		BatchLatencyMs:       stats.Summary{Count: 25000, P50: 42.10, P95: 118.40, P99: 195.00},
		PeakServerRSSMiB:     812.50,
		FinalMaxPVCUsedPct:   21.4,
		TimeSeries: []ingest.TelemetryPoint{
			{CommitsIngested: 25000, ElapsedSec: 60.0, WindowCommitsPerSec: 416.67, CumulCommitsPerSec: 416.67, BatchLatency: stats.Summary{Count: 500, P50: 40.0, P95: 110.0}, TotalServerRSSMiB: 640.0, MaxPVCUsedPct: 3.1},
		},
		Passed: true,
	})
	writeTestJSON(t, filepath.Join(pgDir, "ingest_summary.json"), ingest.Summary{
		RunID:                "lkr261203",
		Backend:              "postgres",
		ObjectsScope:         "window-closure",
		ClosureCommitCount:   506,
		Inventory:            inv,
		CommitsIngested:      1349500,
		TreesIngested:        5200000,
		BlobsIngested:        3400000,
		SymlinksIngested:     1200,
		ChunkedBlobsIngested: 14,
		TotalObjectsIngested: 9950714,
		TotalPayloadGiB:      42.5,
		WallSeconds:          4000.0,
		CommitsPerSec:        337.38,
		ObjectsPerSec:        2487.68,
		ThroughputMiBPerSec:  10.88,
		BatchLatencyMs:       stats.Summary{Count: 25000, P50: 55.20, P95: 148.00, P99: 260.00},
		PeakServerRSSMiB:     790.00,
		FinalMaxPVCUsedPct:   18.2,
		Passed:               true,
	})

	writeTestJSON(t, filepath.Join(spDir, "live_window_summary.json"), livewindow.Summary{
		RunID:                "lkr261203",
		Backend:              "spanner-graph",
		TransportMode:        "atenet-router-mtls",
		Lanes:                make([]livewindow.LaneResult, 6),
		TotalApplied:         460,
		CleanCommitsApplied:  445,
		PartialRejectCommits: 15,
		PatchesAppliedClean:  440,
		PatchesConflicted:    15,
		EmptyPatches:         5,
		CommitsPerSec:        8.5,
		CommitLatencyMs: stats.Summary{
			Count: 460, P50: 88.0, P95: 142.0,
		},
		Reconcile: livewindow.ReconcileSummary{
			Rounds:               3,
			PreReconcileMaxHeads: 6,
			ReconciledRounds:     3,
			MergedHeadTotal:      18,
			PostReconcileHeads:   1,
			LatencyMs:            stats.Summary{Count: 3, P50: 320.0, P95: 380.0},
			Passed:               true,
		},
		MergeReplay: livewindow.MergeReplaySummary{PlannedMerges: 56, SyntheticLaneTipMerges: 5, Passed: true},
		Passed:      true,
	})
	writeTestJSON(t, filepath.Join(pgDir, "live_window_summary.json"), livewindow.Summary{
		RunID:                "lkr261203",
		Backend:              "postgres",
		TransportMode:        "atenet-router-mtls",
		Lanes:                make([]livewindow.LaneResult, 6),
		TotalApplied:         460,
		CleanCommitsApplied:  445,
		PartialRejectCommits: 15,
		PatchesAppliedClean:  440,
		PatchesConflicted:    15,
		EmptyPatches:         5,
		CommitsPerSec:        7.2,
		CommitLatencyMs: stats.Summary{
			Count: 460, P50: 102.0, P95: 175.0,
		},
		Reconcile: livewindow.ReconcileSummary{
			Rounds:               3,
			PreReconcileMaxHeads: 6,
			ReconciledRounds:     3,
			MergedHeadTotal:      18,
			PostReconcileHeads:   1,
			LatencyMs:            stats.Summary{Count: 3, P50: 410.0, P95: 490.0},
			Passed:               true,
		},
		MergeReplay: livewindow.MergeReplaySummary{PlannedMerges: 56, SyntheticLaneTipMerges: 5, Passed: true},
		Passed:      true,
	})

	ancDigest := verify.ComputeIDSetSHA256([]string{"aaa", "bbb"})
	octDigest := verify.ComputeIDSetSHA256([]string{"ccc", "ddd"})
	treeDigest := verify.ComputeIDSetSHA256([]string{"eee", "fff"})

	writeTestJSON(t, filepath.Join(spDir, "verify_summary.json"), verify.Summary{
		RunID:   "lkr261203",
		Backend: "spanner-graph",
		OIDParity: verify.OIDParityResult{
			Checks:                []verify.CommitParityCheck{{Label: "tip", Passed: true}, {Label: "root", Passed: true}, {Label: "octopus", Passed: true}},
			RootTreeEntryCountGit: 26, RootTreeEntryCountSrv: 26, RootTreeMatch: true,
			PrefixResolveMatched: true, LargeBlobServerSize: 24009174, LargeBlobSHA256Match: true, Passed: true,
		},
		GraphQueries: verify.GraphQuerySuiteResult{
			Queries: []verify.QueryBenchmark{
				{Name: "commit_ancestry_64_hop", RowCount: 412, IDSetSHA256: ancDigest, Trials: 15, LatencyMs: stats.Summary{Count: 15, P50: 14.5, P95: 18.2}, Passed: true},
				{Name: "octopus_merge_fan_in", RowCount: 66, IDSetSHA256: octDigest, Trials: 15, LatencyMs: stats.Summary{Count: 15, P50: 6.1, P95: 7.4}, Passed: true},
				{Name: "workspace_tree_objects_16_hop", RowCount: 85120, ReachableCount: 85120, IDSetSHA256: treeDigest, Trials: 15, LatencyMs: stats.Summary{Count: 15, P50: 185.0, P95: 210.0}, Passed: true},
			},
			Graphz: &ingest.GraphzSnapshot{HTTPStatus: 200, Enabled: true, GraphName: "JjServerMetadataGraph", Commits: 1350000, CommitParentEdges: 1480000, TreeEntryEdges: 62000000, GQLQueriesTotal: 120, GQLP50Ms: 12.1, GQLP95Ms: 28.4},
			Passed: true,
		},
		ClientUX: verify.ClientUXResult{
			Samples:            5,
			FUSEMountLatencyMs: 210.5, FUSEMountStatsMs: stats.Summary{Count: 5, P50: 210.5, P95: 240.0},
			StatusLatencyMs: 38.2, StatusStatsMs: stats.Summary{Count: 5, P50: 38.2, P95: 44.0},
			Log50LatencyMs: 62.4, Log50StatsMs: stats.Summary{Count: 5, P50: 62.4, P95: 71.0},
			DiffLatencyMs: 41.0, DiffStatsMs: stats.Summary{Count: 5, P50: 41.0, P95: 48.0},
			LargeBlobReadMs: 420.0, LargeBlobReadStats: stats.Summary{Count: 5, P50: 420.0, P95: 470.0},
			AgentVmRSSDeltaMiB: 24.5, ServerVmRSSDeltaMiB: 3.1, Passed: true,
		},
		ZeroAXAudit: verify.ZeroAXAuditResult{
			LegacyNamespaceAbsent: true, DemoAgentdHealthzOK: true, DemoAgentdExitZeroOK: true, DemoAgentdExitNonZeroCode: 7, DemoAgentdExitNonZeroOK: true,
			EgressBlockedExternalOK: true, WarmTagCreated: true, WarmTagClonePreserved: true, WarmCloneReadyMs: 390.0, Passed: true,
		},
		Passed: true,
	})
	writeTestJSON(t, filepath.Join(pgDir, "verify_summary.json"), verify.Summary{
		RunID:   "lkr261203",
		Backend: "postgres",
		OIDParity: verify.OIDParityResult{
			Checks:                []verify.CommitParityCheck{{Label: "tip", Passed: true}, {Label: "root", Passed: true}, {Label: "octopus", Passed: true}},
			RootTreeEntryCountGit: 26, RootTreeEntryCountSrv: 26, RootTreeMatch: true,
			PrefixResolveMatched: true, LargeBlobServerSize: 24009174, LargeBlobSHA256Match: true, Passed: true,
		},
		GraphQueries: verify.GraphQuerySuiteResult{
			Queries: []verify.QueryBenchmark{
				{Name: "commit_ancestry_64_hop", RowCount: 412, IDSetSHA256: ancDigest, Trials: 15, LatencyMs: stats.Summary{Count: 15, P50: 145.0, P95: 170.0}, Passed: true},
				{Name: "octopus_merge_fan_in", RowCount: 66, IDSetSHA256: octDigest, Trials: 15, LatencyMs: stats.Summary{Count: 15, P50: 18.3, P95: 22.0}, Passed: true},
				{Name: "workspace_tree_objects_16_hop", RowCount: 85120, ReachableCount: 85120, IDSetSHA256: treeDigest, Trials: 15, LatencyMs: stats.Summary{Count: 15, P50: 1850.0, P95: 2100.0}, Passed: true},
			},
			Passed: true,
		},
		ClientUX: verify.ClientUXResult{
			Samples:            5,
			FUSEMountLatencyMs: 245.0, FUSEMountStatsMs: stats.Summary{Count: 5, P50: 245.0, P95: 270.0},
			StatusLatencyMs: 45.0, StatusStatsMs: stats.Summary{Count: 5, P50: 45.0, P95: 52.0},
			Log50LatencyMs: 91.0, Log50StatsMs: stats.Summary{Count: 5, P50: 91.0, P95: 105.0},
			DiffLatencyMs: 44.0, DiffStatsMs: stats.Summary{Count: 5, P50: 44.0, P95: 51.0},
			LargeBlobReadMs: 395.0, LargeBlobReadStats: stats.Summary{Count: 5, P50: 395.0, P95: 430.0},
			AgentVmRSSDeltaMiB: 24.2, ServerVmRSSDeltaMiB: 2.9, Passed: true,
		},
		ZeroAXAudit: verify.ZeroAXAuditResult{
			LegacyNamespaceAbsent: true, DemoAgentdHealthzOK: true, DemoAgentdExitZeroOK: true, DemoAgentdExitNonZeroCode: 7, DemoAgentdExitNonZeroOK: true,
			EgressBlockedExternalOK: true, WarmTagCreated: true, WarmTagClonePreserved: true, WarmCloneReadyMs: 405.0, Passed: true,
		},
		Passed: true,
	})

	spBundle, err := LoadBackendBundle("spanner-graph", spDir)
	if err != nil {
		t.Fatalf("LoadBackendBundle(spanner) error: %v", err)
	}
	pgBundle, err := LoadBackendBundle("postgres", pgDir)
	if err != nil {
		t.Fatalf("LoadBackendBundle(postgres) error: %v", err)
	}

	md := RenderMarkdown(spBundle, pgBundle)
	for _, want := range []string{
		"- **Status:** PASS",
		"DEFAULT_INDEX_MAX_COMMITS=65536",
		"`n=15`",
		"`n=5`",
		"## 1. Commit-Object Ingest + Window Closure (Spanner Graph vs PostgreSQL)",
		"| Commits ingested | 1349500 | 1349500 | exact parity |",
		"| Window closure commits (of commits ingested) | 506 of 1349500 | 506 of 1349500 | exact parity |",
		"| Clean commits applied | 445 | 445 | exact parity |",
		"| Partial `--reject` commits | 15 | 15 | exact parity |",
		"| `ReconcileOpHeads` rounds / pre max heads / merged | 3 / 6 / 18 | 3 / 6 / 18 | N/A |",
		"| Synthetic lane-tip folds (planned merges in window: 56) | 5 | 5 | N/A |",
		"## 4. Server BatchWrite Hash Verification + Read-Back Parity (3 / 3 commits)",
		"## 5. Deep Graph Traversals: In-Server HTTP `/graph/*` (ISO GQL vs Recursive SQL, n=15)",
		"| `commit_ancestry_64_hop` | 412 | 14.50 / 18.20 | 412 | 145.00 / 170.00 | EXACT | 10.00x |",
		"| `octopus_merge_fan_in` | 66 | 6.10 / 7.40 | 66 | 18.30 / 22.00 | EXACT | 3.00x |",
		"| `workspace_tree_objects_16_hop` | 85120 | 185.00 / 210.00 | 85120 | 1850.00 / 2100.00 | EXACT | 10.00x |",
		"## 6. Real Client UX at Scale (`jj-lite` FUSE, n=5)",
		"| `jj-vfs` FUSE mount / init p50 / p95 (ms) | 210.50 / 240.00 | 245.00 / 270.00 | -14.08% (p50) |",
		"PASS (0 pods, 0 RBAC)",
		"PASS (exit=7)",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("RenderMarkdown() missing expected substring %q\nMarkdown:\n%s", want, md)
		}
	}
	if strings.Contains(md, "Real merge commits replayed") {
		t.Errorf("RenderMarkdown() must not claim 'Real merge commits replayed'")
	}
	if strings.Contains(md, ".citc") || strings.Contains(md, "$$") {
		t.Errorf("RenderMarkdown() must not contain .citc paths or LaTeX markers")
	}

	// Verify sanitizeProvenancePath strips .citc workspace roots cleanly.
	citcWS := t.TempDir()
	if err := os.Mkdir(filepath.Join(citcWS, ".citc"), 0o755); err != nil {
		t.Fatalf("mkdir .citc: %v", err)
	}
	if got := sanitizeProvenancePath(filepath.Join(citcWS, "demo-harness", "linux_kernel_replay", "out")); strings.Contains(got, citcWS) || got != "demo-harness/linux_kernel_replay/out" {
		t.Errorf("sanitizeProvenancePath() = %q, want %q without workspace prefix", got, "demo-harness/linux_kernel_replay/out")
	}
}

func TestRenderMarkdownGraphSHASetParityRejectsCountOnlyEquality(t *testing.T) {
	tests := []struct {
		name      string
		spDigest  string
		pgDigest  string
		wantCell  string
		wantState string
	}{
		{
			name:      "same_count_different_sha_set_is_diff",
			spDigest:  verify.ComputeIDSetSHA256([]string{"aaa", "bbb"}),
			pgDigest:  verify.ComputeIDSetSHA256([]string{"aaa", "ccc"}),
			wantCell:  "| `commit_ancestry_64_hop` | 2 | 10.00 / 12.00 | 2 | 20.00 / 25.00 | DIFF | 2.00x |",
			wantState: "- **Status:** FAIL",
		},
		{
			name:      "same_count_missing_digest_is_diff",
			spDigest:  "",
			pgDigest:  "",
			wantCell:  "| `commit_ancestry_64_hop` | 2 | 10.00 / 12.00 | 2 | 20.00 / 25.00 | DIFF | 2.00x |",
			wantState: "- **Status:** FAIL",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sp := &BackendBundle{
				Backend: "spanner-graph",
				Verify: &verify.Summary{
					Passed: true,
					GraphQueries: verify.GraphQuerySuiteResult{
						Passed: true,
						Queries: []verify.QueryBenchmark{
							{Name: "commit_ancestry_64_hop", RowCount: 2, IDSetSHA256: tc.spDigest, Trials: 15, LatencyMs: stats.Summary{Count: 15, P50: 10, P95: 12}, Passed: true},
						},
					},
				},
			}
			pg := &BackendBundle{
				Backend: "postgres",
				Verify: &verify.Summary{
					Passed: true,
					GraphQueries: verify.GraphQuerySuiteResult{
						Passed: true,
						Queries: []verify.QueryBenchmark{
							{Name: "commit_ancestry_64_hop", RowCount: 2, IDSetSHA256: tc.pgDigest, Trials: 15, LatencyMs: stats.Summary{Count: 15, P50: 20, P95: 25}, Passed: true},
						},
					},
				},
			}
			md := RenderMarkdown(sp, pg)
			if !strings.Contains(md, tc.wantCell) || !strings.Contains(md, tc.wantState) {
				t.Errorf("RenderMarkdown(%s) missing %q or %q:\n%s", tc.name, tc.wantCell, tc.wantState, md)
			}
		})
	}

	// Missing query on one backend must fail closed instead of silently matching.
	spOnly := &verify.Summary{
		GraphQueries: verify.GraphQuerySuiteResult{
			Queries: []verify.QueryBenchmark{
				{Name: "commit_ancestry_64_hop", RowCount: 2, IDSetSHA256: "aaaa", Passed: true},
			},
		},
	}
	pgEmpty := &verify.Summary{}
	if allComparedGraphQueriesMatch(spOnly, pgEmpty) {
		t.Errorf("allComparedGraphQueriesMatch(spOnly, pgEmpty) = true, want false")
	}
}

func writeTestJSON(t *testing.T, path string, v any) {
	t.Helper()
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatalf("json.Marshal(%s) error: %v", path, err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("os.WriteFile(%s) error: %v", path, err)
	}
}

func TestRenderMarkdownLabelsHarnessPlacementAndUnsampledTelemetry(t *testing.T) {
	sp := &BackendBundle{
		Backend: "spanner-graph",
		Ingest: &ingest.Summary{
			Backend:           "spanner-graph",
			CommitsIngested:   10,
			TargetCommits:     10,
			PeakServerRSSMiB:  0,
			HarnessPlacement:  "in-cluster pod lkr-ingest -> jj-server.lkr-spanner.svc.cluster.local:50051",
			ResourceTelemetry: ingest.DescribeResourceTelemetry(""),
			TimeSeries: []ingest.TelemetryPoint{
				{CommitsIngested: 10, ElapsedSec: 1, BatchLatency: stats.Summary{Count: 1, P50: 1, P95: 1}},
			},
			Passed: true,
		},
		LiveWindow: &livewindow.Summary{
			Backend:          "spanner-graph",
			TransportMode:    "kubectl-ate-proxy-demo-agentd",
			HarnessPlacement: "external host h1 -> 127.0.0.1:15251 (loopback tunnel, e.g. kubectl port-forward)",
			WorkspaceInitMs:  stats.Summary{Count: 2, P50: 62500.0, P95: 68200.0},
			Lanes: []livewindow.LaneResult{
				{Subsystem: "drivers", WorkspaceInitMs: 68200.0, WorkspaceOpenAttempts: 2},
				{Subsystem: "sound", WorkspaceInitMs: 52300.0, WorkspaceOpenAttempts: 1},
			},
		},
		Verify: &verify.Summary{
			Backend:          "spanner-graph",
			HarnessPlacement: "external host h1 -> 127.0.0.1:15251 (loopback tunnel, e.g. kubectl port-forward)",
			GraphQueries: verify.GraphQuerySuiteResult{Queries: []verify.QueryBenchmark{
				{Name: "commit_ancestry_64_hop", LatencySource: verify.GraphLatencySourceServer},
			}},
		},
	}
	md := RenderMarkdown(sp, nil)
	for _, want := range []string{
		"- **Spanner Graph Harness Placement:** Stage 1 ingest: in-cluster pod lkr-ingest -> jj-server.lkr-spanner.svc.cluster.local:50051, resource telemetry: not sampled (--kubectl-bin empty); Stage 2 live window: external host h1 -> 127.0.0.1:15251 (loopback tunnel, e.g. kubectl port-forward), actor transport: kubectl-ate-proxy-demo-agentd; Stage 3 verify: external host h1",
		"| Peak `jj-server` RSS (MiB) | not sampled | N/A | N/A |",
		"| Spanner Graph | 10 | 1.0 | 0.00 | 0.00 | 1.00 / 1.00 | not sampled | not sampled |",
		"| `jj-vfs` workspace open attempts, max per lane (init time includes failed attempts) | 2 | N/A | N/A |",
		"| Cold workspace init p50 / p95 (ms, includes any open retries) | 62500.00 / 68200.00 | N/A | N/A (p50) |",
		"- **Workspace open retries (performance finding):** Spanner Graph retried 1/2 lanes: drivers=2 (68200 ms)",
		"- **p50 / p95 latency source:** Spanner Graph: server query_ms; PostgreSQL: N/A.",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("RenderMarkdown missing %q\n---\n%s", want, md)
		}
	}
}
