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
	"path/filepath"
	"strings"
	"testing"
)

func buildCellInputForFormatTest(t *testing.T, id string, bootP50, cps, commitP50, recP50, blobMs, agentRSS, srvRSS, e2eSec float64) *CellResult {
	t.Helper()
	spec, err := ParseModality(id)
	if err != nil {
		t.Fatalf("ParseModality(%q) failed: %v", id, err)
	}
	zeroSub := spec.OrchestratorMode == OrchestratorK8s
	c := &CellResult{
		SchemaVersion:    SchemaVersion,
		Modality:         spec,
		RunID:            "mx-fmt-unit",
		ClusterContext:   "gke_my-gcp-project_us-central1-a_jj-server",
		SystemNamespace:  "jj-server-system",
		AgentNamespace:   "jj-server-agents",
		AgentImage:       "us-central1-docker.pkg.dev/my-gcp-project/jj-server/" + spec.AgentImageName + ":v0.1.0",
		Concurrency:      20,
		JJServerReplicas: 4,
		DisableRBE:       false,
		StartedAt:        "2026-12-01T19:00:00Z",
		FinishedAt:       "2026-12-01T19:02:00Z",
		WallSeconds:      120.0,
		HelmCheck: HelmCheckResult{
			ChartDir:           "deploy/charts/jj-server",
			ReleaseName:        "matrix-" + id,
			Namespace:          "jj-server-system",
			HelmSetArgs:        spec.HelmSetArgs(),
			DeployMethod:       "helm-template-kubectl-apply",
			LintPassed:         true,
			KubeconformChecked: true,
			KubeconformPassed:  true,
			ResourceCount:      96,
			ZeroSubstrateRefs:  zeroSub,
			CNPGConnections:    210,
			CNPGMaxConnections: 250,
			ServerReplicas:     4,
			DisableRBE:         false,
			StrictAuthVerified: true,
			Passed:             true,
		},
		StartupLogs: StartupLogsResult{
			ExpectedOrchestratorMode: spec.OrchestratorMode,
			ExpectedClientMode:       spec.ClientFlavor,
			ZeroSubstrateCallsInK8s:  zeroSub,
			Passed:                   true,
		},
		ColdBoot: ColdBootResult{
			Concurrency:     20,
			Launched:        20,
			Succeeded:       20,
			Failed:          0,
			ProjectID:       "demo-workload",
			BaseCommitID:    "1111111111111111111111111111111111111111",
			MountMode:       spec.MountMode,
			SandboxBootMs:   SummaryStats{Count: 20, P50: bootP50, P95: bootP50 * 1.25},
			ResumeOnlyMs:    SummaryStats{Count: 20, P50: bootP50 * 0.5, P95: bootP50 * 0.7},
			WorkspaceInitMs: SummaryStats{Count: 20, P50: 140.0, P95: 185.0},
			TotalReadyMs:    SummaryStats{Count: 20, P50: bootP50 + 140.0, P95: bootP50*1.25 + 185.0},
			Passed:          true,
		},
		ConcurrentCommits: ConcurrentCommitResult{
			Concurrency:             20,
			CommitsPerSandbox:       10,
			ExpectedCommits:         200,
			TotalCommitsPersisted:   200,
			LostCommits:             0,
			WallSeconds:             Round2(200.0 / cps),
			CommitsPerSec:           cps,
			WaveWallCommitsPerSec:   cps,
			CommitOnlyWallSeconds:   Round2(200.0 / (cps * 2.0)),
			CommitOnlyCommitsPerSec: Round2(cps * 2.0),
			CommitLatencyMs:         SummaryStats{Count: 200, P50: commitP50, P95: commitP50 * 1.5},
			VerifiedViaServer:       true,
			Passed:                  true,
		},
		ReconcileOpHeads: ReconcileResult{
			Concurrency:          20,
			Rounds:               3,
			ReconciledRounds:     3,
			SharedRepoID:         "demo-workload-rec-" + id,
			PreReconcileMaxHeads: 20,
			PostReconcileHeads:   1,
			MergedHeadCount:      60,
			ExpectedCommits:      60,
			ReachableCommits:     60,
			LostCommits:          0,
			LatencyMs:            SummaryStats{Count: 3, P50: recP50, P95: recP50 * 1.2},
			Passed:               true,
		},
		LargeBlob: LargeBlobResult{
			ProjectID:            "linux-vfs-gate",
			RepoID:               "linux-kernel",
			CommitID:             DefaultLinuxCommitID,
			TreeID:               DefaultLinuxTreeID,
			BlobPath:             DefaultLinuxLargeBlobPath,
			ExpectedBytes:        DefaultLinuxLargeBlobBytes,
			ActualBytes:          DefaultLinuxLargeBlobBytes,
			SHA256:               "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
			ColdReadLatencyMs:    blobMs,
			AgentVmRSSBeforeMiB:  12.0,
			AgentVmRSSAfterMiB:   12.0 + agentRSS,
			AgentVmRSSDeltaMiB:   agentRSS,
			ServerVmRSSBeforeMiB: 180.0,
			ServerVmRSSAfterMiB:  180.0 + srvRSS,
			ServerVmRSSDeltaMiB:  srvRSS,
			StatzBlobBytesDelta:  DefaultLinuxLargeBlobBytes,
			Passed:               true,
		},
		E2EWorkflow: E2EWorkflowResult{
			ProjectID:     "demo-workload",
			RepoID:        "demo-workload-e2e-" + id,
			BaseCommitID:  "1111111111111111111111111111111111111111",
			TestTarget:    "//shop/core:core_test",
			TotalWallSec:  e2eSec,
			HashFormat:    "sha1",
			BlobOID:       "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			RootTreeOID:   "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			CommitOID:     "cccccccccccccccccccccccccccccccccccccccc",
			BlobSHA256:    "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
			SHA256BlobOID: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
			SHA256TreeOID: "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
			BuildPassed:   true,
			MergePassed:   true,
			MergeCommitID: "2222222222222222222222222222222222222222",
			Passed:        true,
		},
		Security: SecurityProbeResult{
			CrossProjectDeny:        true,
			CommitTokenReadOnly:     true,
			UnauthDenied:            true,
			ForeignSADenied:         true,
			IsolationPolicyKind:     isolationKindForMode(spec.OrchestratorMode),
			IsolationPolicyVerified: true,
			ZeroSubstrateCallsInK8s: zeroSub,
			Probes: []ProbeOutcome{
				{Name: "cross_project_read_tree_denied", Passed: true, Code: "PermissionDenied"},
				{Name: "commit_token_denies_write", Passed: true, Code: "PermissionDenied"},
			},
			Passed: true,
		},
	}
	c.EvaluateCellPass()
	return c
}

func TestRenderReportMarkdownAndRoundTrip(t *testing.T) {
	tmpDir := t.TempDir()
	cells := map[string]*CellResult{
		CellSubstrateJJLite: buildCellInputForFormatTest(t, CellSubstrateJJLite, 400, 120.0, 28.0, 45.0, 220.0, 8.5, 4.2, 12.5),
		CellSubstrateJJ:     buildCellInputForFormatTest(t, CellSubstrateJJ, 420, 100.0, 35.0, 48.0, 260.0, 32.0, 4.5, 14.0),
		CellK8sJJLite:       buildCellInputForFormatTest(t, CellK8sJJLite, 1600, 110.0, 30.0, 44.0, 210.0, 8.0, 4.0, 15.0),
		CellK8sJJ:           buildCellInputForFormatTest(t, CellK8sJJ, 1650, 95.0, 36.0, 47.0, 250.0, 30.5, 4.1, 16.5),
	}

	for id, c := range cells {
		if err := WriteRawJSON(filepath.Join(tmpDir, id+".json"), c); err != nil {
			t.Fatalf("WriteRawJSON(%s) failed: %v", id, err)
		}
	}

	loaded, err := LoadCellsFromDir(tmpDir)
	if err != nil {
		t.Fatalf("LoadCellsFromDir(%q) failed: %v", tmpDir, err)
	}
	summary := BuildMatrixSummary(loaded, "deploy/charts/jj-server")
	if !summary.AllPassed {
		t.Fatalf("BuildMatrixSummary AllPassed = false, want true")
	}
	if summary.TotalLaunches != 80 {
		t.Errorf("BuildMatrixSummary TotalLaunches = %d, want 80", summary.TotalLaunches)
	}

	md1 := RenderReportMarkdown(summary, tmpDir)
	md2 := RenderReportMarkdown(summary, tmpDir)
	if md1 != md2 {
		t.Fatalf("RenderReportMarkdown is non-deterministic across identical calls")
	}

	// Verify required headers and single-line GFM table discipline.
	requiredSnippets := []string{
		"# JJ Server 4-Modality E2E & Performance Matrix Report",
		"- **Status:** PASS",
		"20 concurrent real sandboxes per modality (80 total launches)",
		"| Metric | `substrate+jj-lite` | `substrate+jj` (default) | `k8s+jj-lite` | `k8s+jj` |",
		"| Zero Substrate refs (k8s gate) | N/A (substrate) | N/A (substrate) | PASS (0 refs) | PASS (0 refs) |",
		"| Commit-only throughput (commits/s) | 240.00 | 200.00 | 220.00 | 190.00 |",
		"| Wave rate incl. boot/teardown (commits/s) | 120.00 | 100.00 | 110.00 | 95.00 |",
		"| `ReconcileOpHeads` reconciled rounds / merged heads / lost | 3/3 rounds / 60 merged / 0 lost | 3/3 rounds / 60 merged / 0 lost | 3/3 rounds / 60 merged / 0 lost | 3/3 rounds / 60 merged / 0 lost |",
		"- **Stack Parity (Substrate vs K8s):** LIKE-FOR-LIKE",
		"## 2. Delta Summary",
		"## 3. Cross-Flavor Git SHA-1 / SHA-256 OID Parity",
		"## 4. Security & Isolation Verification",
		"## 5. Cell Provenance",
	}
	for _, want := range requiredSnippets {
		if !strings.Contains(md1, want) {
			t.Errorf("RenderReportMarkdown missing required snippet %q", want)
		}
	}

	// Verify every Markdown table row starts and ends with '|' on a single line.
	for lineNo, line := range strings.Split(md1, "\n") {
		if strings.HasPrefix(line, "|") && !strings.HasSuffix(line, "|") {
			t.Errorf("line %d is malformed GFM table row: %q", lineNo+1, line)
		}
	}
}

func TestEvaluateOIDParityDetectsMismatch(t *testing.T) {
	lite := buildCellInputForFormatTest(t, CellK8sJJLite, 1000, 100, 30, 40, 200, 8, 4, 15)
	jjCell := buildCellInputForFormatTest(t, CellK8sJJ, 1000, 100, 30, 40, 200, 8, 4, 15)

	okParity := EvaluateOIDParity(OrchestratorK8s, lite, jjCell)
	if !okParity.Passed || !okParity.SHA1BlobMatch || !okParity.SHA1TreeMatch || !okParity.SHA256BlobMatch {
		t.Errorf("EvaluateOIDParity(matching) = %+v, want Passed=true", okParity)
	}

	jjCell.E2EWorkflow.RootTreeOID = "9999999999999999999999999999999999999999"
	badParity := EvaluateOIDParity(OrchestratorK8s, lite, jjCell)
	if badParity.Passed || badParity.SHA1TreeMatch {
		t.Errorf("EvaluateOIDParity(mismatched tree) = %+v, want Passed=false, SHA1TreeMatch=false", badParity)
	}
}

func TestEvaluateOIDParityRejectsEmptySHA256Tree(t *testing.T) {
	lite := buildCellInputForFormatTest(t, CellSubstrateJJLite, 400, 120, 28, 45, 220, 8, 4, 12)
	jjCell := buildCellInputForFormatTest(t, CellSubstrateJJ, 420, 100, 35, 48, 260, 32, 4, 14)

	// Simulate SHA-256 commit/blob present while SHA-256 root tree OID failed to resolve.
	lite.E2EWorkflow.SHA256TreeOID = ""
	jjCell.E2EWorkflow.SHA256TreeOID = ""

	parity := EvaluateOIDParity(OrchestratorSubstrate, lite, jjCell)
	if !parity.SHA256Checked {
		t.Errorf("EvaluateOIDParity(empty sha256 tree) SHA256Checked = false, want true")
	}
	if parity.SHA256TreeMatch {
		t.Errorf("EvaluateOIDParity(empty sha256 tree) SHA256TreeMatch = true, want false")
	}
	if parity.Passed {
		t.Errorf("EvaluateOIDParity(empty sha256 tree) Passed = true, want false")
	}
}

func TestBuildReadCommitPayloadUsesRepoID(t *testing.T) {
	sha1Hex := "fe6ff8d5d675c01793b9f051d16055dd4aa75244"
	got, err := buildReadCommitPayload("demo-workload-mx-w00", sha1Hex)
	if err != nil {
		t.Fatalf("buildReadCommitPayload(sha1) unexpected error: %v", err)
	}
	if _, hasProject := got["project_id"]; hasProject {
		t.Errorf("buildReadCommitPayload unexpectedly included project_id key: %+v", got)
	}
	if got["repo_id"] != "demo-workload-mx-w00" {
		t.Errorf("buildReadCommitPayload repo_id = %v, want %q", got["repo_id"], "demo-workload-mx-w00")
	}
	b64, ok := got["commit_id"].(string)
	if !ok || DecodeBase64OID(b64) != sha1Hex {
		t.Errorf("buildReadCommitPayload commit_id = %v (decoded %q), want %q", got["commit_id"], DecodeBase64OID(b64), sha1Hex)
	}

	sha256Hex := strings.Repeat("ab", 32)
	got256, err := buildReadCommitPayload("matrix-sha256-mx-sl", sha256Hex)
	if err != nil {
		t.Fatalf("buildReadCommitPayload(sha256) unexpected error: %v", err)
	}
	if DecodeBase64OID(got256["commit_id"].(string)) != sha256Hex {
		t.Errorf("buildReadCommitPayload(sha256) decoded = %q, want %q", DecodeBase64OID(got256["commit_id"].(string)), sha256Hex)
	}

	if _, err := buildReadCommitPayload("", sha1Hex); err == nil {
		t.Errorf("buildReadCommitPayload(empty repo) succeeded, want error")
	}
	if _, err := buildReadCommitPayload("repo", "not-hex"); err == nil {
		t.Errorf("buildReadCommitPayload(invalid hex) succeeded, want error")
	}
}
