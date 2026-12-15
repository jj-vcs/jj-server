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
	"os"
	"path/filepath"
	"strings"
	"testing"

	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/e2e"
)

func TestDryRunAndReportOnlyCLI(t *testing.T) {
	outDir := t.TempDir()
	passed, err := runMain(context.Background(), []string{
		"--dry-run",
		"--run-id", "sgdrytest",
		"--out-dir", outDir,
	})
	if err != nil || !passed {
		t.Fatalf("--dry-run failed: passed=%v err=%v", passed, err)
	}

	// Verify --report-only without --baseline-report omits baseline columns cleanly.
	summary := &e2e.RunResult{
		SchemaVersion:     "1",
		RunID:             "sgrpttest",
		ClusterContext:    "gke_my-gcp-project_us-central1-a_jj-server",
		SpannerNamespace:  "spanner-ns",
		SpannerDatabase:   "jjserver",
		MetadataGraphName: "JjServerMetadataGraph",
		MetaGraphName:     "MetaProvenanceGraph",
		GCSBucket:         "my-gcp-project-jj-server-blobs",
		AllPassed:         true,
	}
	if err := e2e.WriteRawJSON(filepath.Join(outDir, "spanner_graph_e2e_summary.json"), summary); err != nil {
		t.Fatalf("WriteRawJSON: %v", err)
	}
	reportPath := filepath.Join(outDir, "REPORT.md")
	passed, err = runMain(context.Background(), []string{
		"--report-only",
		"--out-dir", outDir,
		"--report-out", reportPath,
	})
	if err != nil || !passed {
		t.Fatalf("--report-only failed: passed=%v err=%v", passed, err)
	}
	raw, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("reading generated report: %v", err)
	}
	if !strings.Contains(string(raw), "sgrpttest") || !strings.Contains(string(raw), "## 2. Spanner Graph Performance Summary") {
		t.Errorf("generated report missing expected identifiers:\n%s", string(raw))
	}
	if strings.Contains(string(raw), "mx261201v2") {
		t.Errorf("generated report without baseline leaked hardcoded mx261201v2 baseline")
	}

	// Verify --report-only with a real parsed baseline JSON uses that baseline.
	baseJSON := filepath.Join(outDir, "baseline.json")
	if err := os.WriteFile(baseJSON, []byte(`{"run_id":"pg-cli-42","k8s_jj_lite_commits_per_sec":4.25}`), 0o644); err != nil {
		t.Fatalf("writing baseline JSON: %v", err)
	}
	passed, err = runMain(context.Background(), []string{
		"--report-only",
		"--out-dir", outDir,
		"--baseline-report", baseJSON,
		"--report-out", reportPath,
	})
	if err != nil || !passed {
		t.Fatalf("--report-only with baseline failed: passed=%v err=%v", passed, err)
	}
	rawWithBase, _ := os.ReadFile(reportPath)
	if !strings.Contains(string(rawWithBase), "pg-cli-42") || !strings.Contains(string(rawWithBase), "4.25") {
		t.Errorf("generated report missing parsed baseline metrics:\n%s", string(rawWithBase))
	}

	// Verify nonexistent --baseline-report returns an error (never falls back to hardcoded data).
	if _, err := runMain(context.Background(), []string{
		"--report-only",
		"--out-dir", outDir,
		"--baseline-report", filepath.Join(outDir, "does-not-exist.json"),
		"--report-out", reportPath,
	}); err == nil {
		t.Fatalf("expected error on missing --baseline-report file")
	}
}
