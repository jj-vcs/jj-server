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

// Package report deterministically renders tests/spanner_graph_e2e/REPORT.md
// solely from persisted live raw JSON outputs and an optional parsed PostgreSQL
// baseline file (matrix_summary.json, PostgresBaseline JSON, or modality_matrix REPORT.md).
package report

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/e2e"
)

// PostgresBaseline holds PostgreSQL baseline metrics parsed from a real
// modality_matrix JSON summary or Markdown report. Zero values indicate
// fields absent in the parsed input and render as N/A.
type PostgresBaseline struct {
	RunID                              string  `json:"run_id"`
	SourcePath                         string  `json:"source_path"`
	K8sJJLiteColdReadyP50Ms            float64 `json:"k8s_jj_lite_cold_ready_p50_ms"`
	K8sJJLiteColdReadyP95Ms            float64 `json:"k8s_jj_lite_cold_ready_p95_ms"`
	K8sJJLiteCommitsPerSec             float64 `json:"k8s_jj_lite_commits_per_sec"`
	K8sJJLiteCommitOnlyCommitsPerSec   float64 `json:"k8s_jj_lite_commit_only_commits_per_sec"`
	K8sJJLiteCommitP50Ms               float64 `json:"k8s_jj_lite_commit_p50_ms"`
	K8sJJLiteCommitP95Ms               float64 `json:"k8s_jj_lite_commit_p95_ms"`
	K8sJJLiteCommitsPersisted          int     `json:"k8s_jj_lite_commits_persisted"`
	K8sJJLiteCommitsLost               int     `json:"k8s_jj_lite_commits_lost"`
	HasK8sJJLiteCommitCounts           bool    `json:"has_k8s_jj_lite_commit_counts,omitempty"`
	K8sJJLiteReconcileP50Ms            float64 `json:"k8s_jj_lite_reconcile_p50_ms"`
	K8sJJLiteReconcileP95Ms            float64 `json:"k8s_jj_lite_reconcile_p95_ms"`
	K8sJJLiteReconcilePostHeads        int     `json:"k8s_jj_lite_reconcile_post_heads"`
	K8sJJLiteReconcileLost             int     `json:"k8s_jj_lite_reconcile_lost"`
	HasK8sJJLiteReconcileCounts        bool    `json:"has_k8s_jj_lite_reconcile_counts,omitempty"`
	K8sJJLiteBlobReadMs                float64 `json:"k8s_jj_lite_blob_read_ms"`
	K8sJJLiteServerVmRSSDeltaMiB       float64 `json:"k8s_jj_lite_server_vmrss_delta_mib"`
	HasK8sJJLiteServerVmRSSDelta       bool    `json:"has_k8s_jj_lite_server_vmrss_delta,omitempty"`
	K8sJJLiteAgentVmRSSDeltaMiB        float64 `json:"k8s_jj_lite_agent_vmrss_delta_mib"`
	HasK8sJJLiteAgentVmRSSDelta        bool    `json:"has_k8s_jj_lite_agent_vmrss_delta,omitempty"`
	K8sJJBlobReadMs                    float64 `json:"k8s_jj_blob_read_ms"`
	K8sJJAgentVmRSSDeltaMiB            float64 `json:"k8s_jj_agent_vmrss_delta_mib"`
	HasK8sJJAgentVmRSSDelta            bool    `json:"has_k8s_jj_agent_vmrss_delta,omitempty"`
	SubstrateJJLiteColdReadyP50Ms      float64 `json:"substrate_jj_lite_cold_ready_p50_ms"`
	SubstrateJJLiteColdReadyP95Ms      float64 `json:"substrate_jj_lite_cold_ready_p95_ms"`
	SubstrateJJLiteCommitsPerSec       float64 `json:"substrate_jj_lite_commits_per_sec"`
	SubstrateJJLiteCommitOnlyPerSec    float64 `json:"substrate_jj_lite_commit_only_commits_per_sec"`
	SubstrateJJLiteCommitP50Ms         float64 `json:"substrate_jj_lite_commit_p50_ms"`
	SubstrateJJLiteCommitP95Ms         float64 `json:"substrate_jj_lite_commit_p95_ms"`
	SubstrateJJLiteCommitsPersisted    int     `json:"substrate_jj_lite_commits_persisted"`
	SubstrateJJLiteCommitsLost         int     `json:"substrate_jj_lite_commits_lost"`
	HasSubstrateJJLiteCommitCounts     bool    `json:"has_substrate_jj_lite_commit_counts,omitempty"`
	SubstrateJJLiteReconcileP50Ms      float64 `json:"substrate_jj_lite_reconcile_p50_ms"`
	SubstrateJJLiteReconcileP95Ms      float64 `json:"substrate_jj_lite_reconcile_p95_ms"`
	SubstrateJJLiteReconcilePostHeads  int     `json:"substrate_jj_lite_reconcile_post_heads"`
	SubstrateJJLiteReconcileLost       int     `json:"substrate_jj_lite_reconcile_lost"`
	HasSubstrateJJLiteReconcileCounts  bool    `json:"has_substrate_jj_lite_reconcile_counts,omitempty"`
	SubstrateJJLiteBlobReadMs          float64 `json:"substrate_jj_lite_blob_read_ms"`
	SubstrateJJLiteServerVmRSSDeltaMiB float64 `json:"substrate_jj_lite_server_vmrss_delta_mib"`
	HasSubstrateJJLiteServerVmRSSDelta bool    `json:"has_substrate_jj_lite_server_vmrss_delta,omitempty"`
	SubstrateJJLiteAgentVmRSSDeltaMiB  float64 `json:"substrate_jj_lite_agent_vmrss_delta_mib"`
	HasSubstrateJJLiteAgentVmRSSDelta  bool    `json:"has_substrate_jj_lite_agent_vmrss_delta,omitempty"`
	SubstrateJJBlobReadMs              float64 `json:"substrate_jj_blob_read_ms"`
	SubstrateJJAgentVmRSSDeltaMiB      float64 `json:"substrate_jj_agent_vmrss_delta_mib"`
	HasSubstrateJJAgentVmRSSDelta      bool    `json:"has_substrate_jj_agent_vmrss_delta,omitempty"`
}

func (b *PostgresBaseline) hasAnyMetric() bool {
	if b == nil {
		return false
	}
	return b.K8sJJLiteColdReadyP50Ms > 0 ||
		b.K8sJJLiteCommitsPerSec > 0 ||
		b.K8sJJLiteCommitOnlyCommitsPerSec > 0 ||
		b.K8sJJLiteCommitP50Ms > 0 ||
		b.K8sJJLiteReconcileP50Ms > 0 ||
		b.K8sJJLiteBlobReadMs > 0 ||
		b.K8sJJBlobReadMs > 0 ||
		b.SubstrateJJLiteCommitsPerSec > 0 ||
		b.SubstrateJJLiteCommitOnlyPerSec > 0 ||
		b.SubstrateJJLiteCommitP50Ms > 0 ||
		b.SubstrateJJLiteReconcileP50Ms > 0 ||
		b.SubstrateJJLiteBlobReadMs > 0
}

func normalizeBaselineSourcePath(reportPath string) string {
	clean := filepath.ToSlash(filepath.Clean(reportPath))
	if idx := strings.Index(clean, "tests/modality_matrix/"); idx >= 0 {
		return clean[idx:]
	}
	if strings.HasSuffix(clean, "/modality_matrix/REPORT.md") || clean == "modality_matrix/REPORT.md" {
		return "tests/modality_matrix/REPORT.md"
	}
	return reportPath
}

// LoadPostgresBaseline parses a real PostgreSQL baseline file (either a
// modality_matrix `matrix_summary.json`, a direct PostgresBaseline JSON file,
// or a modality_matrix Markdown report). Returns (nil, nil) when baselinePath
// is empty so baseline comparison columns are cleanly omitted. Returns an error
// when baselinePath is non-empty but unreadable or contains no valid metrics.
func LoadPostgresBaseline(baselinePath string) (*PostgresBaseline, error) {
	trimmedPath := strings.TrimSpace(baselinePath)
	if trimmedPath == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(trimmedPath)
	if err != nil {
		return nil, fmt.Errorf("reading baseline file %q: %w", trimmedPath, err)
	}
	trimmedBytes := bytes.TrimSpace(raw)
	if len(trimmedBytes) == 0 {
		return nil, fmt.Errorf("baseline file %q is empty", trimmedPath)
	}

	var base *PostgresBaseline
	if strings.HasSuffix(strings.ToLower(trimmedPath), ".json") || trimmedBytes[0] == '{' {
		base, err = parseBaselineJSON(trimmedBytes)
		if err != nil {
			return nil, fmt.Errorf("parsing baseline JSON %q: %w", trimmedPath, err)
		}
	} else {
		base, err = parseBaselineMarkdown(string(raw))
		if err != nil {
			return nil, fmt.Errorf("parsing baseline Markdown %q: %w", trimmedPath, err)
		}
	}
	base.SourcePath = normalizeBaselineSourcePath(trimmedPath)
	if !base.hasAnyMetric() {
		return nil, fmt.Errorf("baseline file %q contained no recognizable performance metrics", trimmedPath)
	}
	return base, nil
}

type matrixSummaryJSON struct {
	RunID string                     `json:"run_id"`
	Cells map[string]*matrixCellJSON `json:"cells"`
}

type matrixStatsJSON struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
}

type matrixCellJSON struct {
	ColdBoot struct {
		TotalReadyMs matrixStatsJSON `json:"total_ready_ms"`
	} `json:"cold_boot"`
	ConcurrentCommits struct {
		TotalCommitsPersisted   int             `json:"total_commits_persisted"`
		LostCommits             int             `json:"lost_commits"`
		CommitsPerSec           float64         `json:"commits_per_sec"`
		WaveWallCommitsPerSec   float64         `json:"wave_wall_commits_per_sec"`
		CommitOnlyCommitsPerSec float64         `json:"commit_only_commits_per_sec"`
		CommitLatencyMs         matrixStatsJSON `json:"commit_latency_ms"`
	} `json:"concurrent_commits"`
	ReconcileOpHeads struct {
		PostReconcileHeads int             `json:"post_reconcile_heads"`
		LostCommits        int             `json:"lost_commits"`
		LatencyMs          matrixStatsJSON `json:"latency_ms"`
	} `json:"reconcile_op_heads"`
	LargeBlob struct {
		ColdReadLatencyMs   float64 `json:"cold_read_latency_ms"`
		AgentVmRSSDeltaMiB  float64 `json:"agent_vmrss_delta_mib"`
		ServerVmRSSDeltaMiB float64 `json:"server_vmrss_delta_mib"`
		ActualBytes         int64   `json:"actual_bytes"`
	} `json:"large_blob"`
}

func parseBaselineJSON(raw []byte) (*PostgresBaseline, error) {
	var ms matrixSummaryJSON
	if err := json.Unmarshal(raw, &ms); err == nil && len(ms.Cells) > 0 {
		base := &PostgresBaseline{RunID: strings.TrimSpace(ms.RunID)}
		if c := ms.Cells["k8s_jj_lite"]; c != nil {
			base.K8sJJLiteColdReadyP50Ms = c.ColdBoot.TotalReadyMs.P50
			base.K8sJJLiteColdReadyP95Ms = c.ColdBoot.TotalReadyMs.P95
			waveRate := c.ConcurrentCommits.WaveWallCommitsPerSec
			if waveRate == 0 {
				waveRate = c.ConcurrentCommits.CommitsPerSec
			}
			base.K8sJJLiteCommitsPerSec = waveRate
			base.K8sJJLiteCommitOnlyCommitsPerSec = c.ConcurrentCommits.CommitOnlyCommitsPerSec
			base.K8sJJLiteCommitP50Ms = c.ConcurrentCommits.CommitLatencyMs.P50
			base.K8sJJLiteCommitP95Ms = c.ConcurrentCommits.CommitLatencyMs.P95
			if c.ConcurrentCommits.TotalCommitsPersisted > 0 || c.ConcurrentCommits.LostCommits > 0 {
				base.K8sJJLiteCommitsPersisted = c.ConcurrentCommits.TotalCommitsPersisted
				base.K8sJJLiteCommitsLost = c.ConcurrentCommits.LostCommits
				base.HasK8sJJLiteCommitCounts = true
			}
			base.K8sJJLiteReconcileP50Ms = c.ReconcileOpHeads.LatencyMs.P50
			base.K8sJJLiteReconcileP95Ms = c.ReconcileOpHeads.LatencyMs.P95
			if c.ReconcileOpHeads.PostReconcileHeads > 0 || c.ReconcileOpHeads.LatencyMs.Count > 0 {
				base.K8sJJLiteReconcilePostHeads = c.ReconcileOpHeads.PostReconcileHeads
				base.K8sJJLiteReconcileLost = c.ReconcileOpHeads.LostCommits
				base.HasK8sJJLiteReconcileCounts = true
			}
			base.K8sJJLiteBlobReadMs = c.LargeBlob.ColdReadLatencyMs
			if c.LargeBlob.ActualBytes > 0 || c.LargeBlob.ColdReadLatencyMs > 0 {
				base.K8sJJLiteServerVmRSSDeltaMiB = c.LargeBlob.ServerVmRSSDeltaMiB
				base.HasK8sJJLiteServerVmRSSDelta = true
				base.K8sJJLiteAgentVmRSSDeltaMiB = c.LargeBlob.AgentVmRSSDeltaMiB
				base.HasK8sJJLiteAgentVmRSSDelta = true
			}
		}
		if c := ms.Cells["k8s_jj"]; c != nil {
			base.K8sJJBlobReadMs = c.LargeBlob.ColdReadLatencyMs
			if c.LargeBlob.ActualBytes > 0 || c.LargeBlob.ColdReadLatencyMs > 0 {
				base.K8sJJAgentVmRSSDeltaMiB = c.LargeBlob.AgentVmRSSDeltaMiB
				base.HasK8sJJAgentVmRSSDelta = true
			}
		}
		if c := ms.Cells["substrate_jj_lite"]; c != nil {
			base.SubstrateJJLiteColdReadyP50Ms = c.ColdBoot.TotalReadyMs.P50
			base.SubstrateJJLiteColdReadyP95Ms = c.ColdBoot.TotalReadyMs.P95
			waveRate := c.ConcurrentCommits.WaveWallCommitsPerSec
			if waveRate == 0 {
				waveRate = c.ConcurrentCommits.CommitsPerSec
			}
			base.SubstrateJJLiteCommitsPerSec = waveRate
			base.SubstrateJJLiteCommitOnlyPerSec = c.ConcurrentCommits.CommitOnlyCommitsPerSec
			base.SubstrateJJLiteCommitP50Ms = c.ConcurrentCommits.CommitLatencyMs.P50
			base.SubstrateJJLiteCommitP95Ms = c.ConcurrentCommits.CommitLatencyMs.P95
			if c.ConcurrentCommits.TotalCommitsPersisted > 0 || c.ConcurrentCommits.LostCommits > 0 {
				base.SubstrateJJLiteCommitsPersisted = c.ConcurrentCommits.TotalCommitsPersisted
				base.SubstrateJJLiteCommitsLost = c.ConcurrentCommits.LostCommits
				base.HasSubstrateJJLiteCommitCounts = true
			}
			base.SubstrateJJLiteReconcileP50Ms = c.ReconcileOpHeads.LatencyMs.P50
			base.SubstrateJJLiteReconcileP95Ms = c.ReconcileOpHeads.LatencyMs.P95
			if c.ReconcileOpHeads.PostReconcileHeads > 0 || c.ReconcileOpHeads.LatencyMs.Count > 0 {
				base.SubstrateJJLiteReconcilePostHeads = c.ReconcileOpHeads.PostReconcileHeads
				base.SubstrateJJLiteReconcileLost = c.ReconcileOpHeads.LostCommits
				base.HasSubstrateJJLiteReconcileCounts = true
			}
			base.SubstrateJJLiteBlobReadMs = c.LargeBlob.ColdReadLatencyMs
			if c.LargeBlob.ActualBytes > 0 || c.LargeBlob.ColdReadLatencyMs > 0 {
				base.SubstrateJJLiteServerVmRSSDeltaMiB = c.LargeBlob.ServerVmRSSDeltaMiB
				base.HasSubstrateJJLiteServerVmRSSDelta = true
				base.SubstrateJJLiteAgentVmRSSDeltaMiB = c.LargeBlob.AgentVmRSSDeltaMiB
				base.HasSubstrateJJLiteAgentVmRSSDelta = true
			}
		}
		if c := ms.Cells["substrate_jj"]; c != nil {
			base.SubstrateJJBlobReadMs = c.LargeBlob.ColdReadLatencyMs
			if c.LargeBlob.ActualBytes > 0 || c.LargeBlob.ColdReadLatencyMs > 0 {
				base.SubstrateJJAgentVmRSSDeltaMiB = c.LargeBlob.AgentVmRSSDeltaMiB
				base.HasSubstrateJJAgentVmRSSDelta = true
			}
		}
		return base, nil
	}

	var direct PostgresBaseline
	if err := json.Unmarshal(raw, &direct); err != nil {
		return nil, err
	}
	return &direct, nil
}

var reIntToken = regexp.MustCompile(`\d+`)

func parseBaselineMarkdown(raw string) (*PostgresBaseline, error) {
	base := &PostgresBaseline{}
	for _, line := range strings.Split(raw, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.Contains(trimmed, "**Run ID:**") {
			if idx := strings.Index(trimmed, "`"); idx >= 0 {
				rest := trimmed[idx+1:]
				if end := strings.Index(rest, "`"); end > 0 {
					base.RunID = rest[:end]
				}
			}
			continue
		}
		if !strings.Contains(trimmed, "|") {
			continue
		}
		cols := splitMarkdownRow(trimmed)
		if len(cols) < 5 {
			continue
		}
		metric := cols[0]
		subLite := cols[1]
		subJJ := cols[2]
		k8sLite := cols[3]
		k8sJJ := cols[4]
		switch {
		case strings.Contains(metric, "Total cold-ready p50 / p95"):
			if p50, p95, ok := parsePair(k8sLite); ok {
				base.K8sJJLiteColdReadyP50Ms, base.K8sJJLiteColdReadyP95Ms = p50, p95
			}
			if p50, p95, ok := parsePair(subLite); ok {
				base.SubstrateJJLiteColdReadyP50Ms, base.SubstrateJJLiteColdReadyP95Ms = p50, p95
			}
		case strings.Contains(metric, "Commit-only throughput"):
			if v, ok := parseFloat(k8sLite); ok {
				base.K8sJJLiteCommitOnlyCommitsPerSec = v
			}
			if v, ok := parseFloat(subLite); ok {
				base.SubstrateJJLiteCommitOnlyPerSec = v
			}
		case strings.Contains(metric, "Wave rate incl. boot/teardown") ||
			strings.Contains(metric, "lifecycle-inclusive wave rate") ||
			strings.Contains(metric, "20-sandbox commit throughput"):
			if v, ok := parseFloat(k8sLite); ok {
				base.K8sJJLiteCommitsPerSec = v
			}
			if v, ok := parseFloat(subLite); ok {
				base.SubstrateJJLiteCommitsPerSec = v
			}
		case strings.Contains(metric, "Per-commit latency p50 / p95"):
			if p50, p95, ok := parsePair(k8sLite); ok {
				base.K8sJJLiteCommitP50Ms, base.K8sJJLiteCommitP95Ms = p50, p95
			}
			if p50, p95, ok := parsePair(subLite); ok {
				base.SubstrateJJLiteCommitP50Ms, base.SubstrateJJLiteCommitP95Ms = p50, p95
			}
		case strings.Contains(metric, "Commits persisted / lost"):
			if p, l, ok := parseIntPair(k8sLite); ok {
				base.K8sJJLiteCommitsPersisted, base.K8sJJLiteCommitsLost = p, l
				base.HasK8sJJLiteCommitCounts = true
			}
			if p, l, ok := parseIntPair(subLite); ok {
				base.SubstrateJJLiteCommitsPersisted, base.SubstrateJJLiteCommitsLost = p, l
				base.HasSubstrateJJLiteCommitCounts = true
			}
		case strings.Contains(metric, "ReconcileOpHeads") && strings.Contains(metric, "p50 / p95"):
			if p50, p95, ok := parsePair(k8sLite); ok {
				base.K8sJJLiteReconcileP50Ms, base.K8sJJLiteReconcileP95Ms = p50, p95
			}
			if p50, p95, ok := parsePair(subLite); ok {
				base.SubstrateJJLiteReconcileP50Ms, base.SubstrateJJLiteReconcileP95Ms = p50, p95
			}
		case strings.Contains(metric, "24 MB Linux blob cold read"):
			if v, ok := parseFloat(k8sLite); ok {
				base.K8sJJLiteBlobReadMs = v
			}
			if v, ok := parseFloat(k8sJJ); ok {
				base.K8sJJBlobReadMs = v
			}
			if v, ok := parseFloat(subLite); ok {
				base.SubstrateJJLiteBlobReadMs = v
			}
			if v, ok := parseFloat(subJJ); ok {
				base.SubstrateJJBlobReadMs = v
			}
		case strings.Contains(metric, "jj-server") && strings.Contains(metric, "VmRSS"):
			if v, ok := parseFloat(k8sLite); ok {
				base.K8sJJLiteServerVmRSSDeltaMiB = v
				base.HasK8sJJLiteServerVmRSSDelta = true
			}
			if v, ok := parseFloat(subLite); ok {
				base.SubstrateJJLiteServerVmRSSDeltaMiB = v
				base.HasSubstrateJJLiteServerVmRSSDelta = true
			}
		case strings.Contains(metric, "agent") && strings.Contains(metric, "VmRSS"):
			if v, ok := parseFloat(k8sLite); ok {
				base.K8sJJLiteAgentVmRSSDeltaMiB = v
				base.HasK8sJJLiteAgentVmRSSDelta = true
			}
			if v, ok := parseFloat(k8sJJ); ok {
				base.K8sJJAgentVmRSSDeltaMiB = v
				base.HasK8sJJAgentVmRSSDelta = true
			}
			if v, ok := parseFloat(subLite); ok {
				base.SubstrateJJLiteAgentVmRSSDeltaMiB = v
				base.HasSubstrateJJLiteAgentVmRSSDelta = true
			}
			if v, ok := parseFloat(subJJ); ok {
				base.SubstrateJJAgentVmRSSDeltaMiB = v
				base.HasSubstrateJJAgentVmRSSDelta = true
			}
		}
	}
	return base, nil
}

// LoadRunResultFromDir loads spanner_graph_e2e_summary.json from inputDir.
func LoadRunResultFromDir(inputDir string) (*e2e.RunResult, error) {
	summaryPath := filepath.Join(inputDir, "spanner_graph_e2e_summary.json")
	var res e2e.RunResult
	if err := e2e.ReadJSON(summaryPath, &res); err != nil {
		return nil, fmt.Errorf("loading summary from %q: %w", summaryPath, err)
	}
	return &res, nil
}

// RenderMarkdown deterministically renders a RunResult and optional parsed
// PostgreSQL baseline comparison into clean single-line GFM tables. When base
// is nil, baseline comparison columns are omitted cleanly.
func RenderMarkdown(res *e2e.RunResult, base *PostgresBaseline, rawInputDir string) string {
	var b strings.Builder

	status := "PASS"
	if !res.AllPassed {
		status = "FAIL"
	}

	b.WriteString("# JJ Server Spanner Graph E2E & ISO GQL Verification Report\n\n")
	fmt.Fprintf(&b, "- **Status:** %s\n", status)
	fmt.Fprintf(&b, "- **Run ID:** `%s`\n", nonEmpty(res.RunID, "unknown"))
	fmt.Fprintf(&b, "- **Cluster Context:** `%s`\n", nonEmpty(res.ClusterContext, "unknown"))
	fmt.Fprintf(&b, "- **Spanner Omni:** `%s` (`%d/%d` pods Ready, database `%s`, graphs `%s` + `%s`)\n",
		nonEmpty(res.SpannerNamespace, "spanner-ns"),
		res.SpannerDDL.Readiness.RunningReadyPods,
		res.SpannerDDL.Readiness.ExpectedPods,
		nonEmpty(res.SpannerDatabase, "jjserver"),
		nonEmpty(res.MetadataGraphName, "JjServerMetadataGraph"),
		nonEmpty(res.MetaGraphName, "MetaProvenanceGraph"),
	)
	fmt.Fprintf(&b, "- **GCS Bucket:** `gs://%s`\n", nonEmpty(res.GCSBucket, "my-gcp-project-jj-server-blobs"))
	if base != nil {
		fmt.Fprintf(&b, "- **PostgreSQL Baseline:** `%s` (`%s`)\n", nonEmpty(base.RunID, "parsed"), nonEmpty(base.SourcePath, "external"))
	} else {
		b.WriteString("- **PostgreSQL Baseline:** none provided\n")
	}
	fmt.Fprintf(&b, "- **Started / Finished (UTC):** %s / %s (%.2f s wall)\n", nonEmpty(res.StartedAt, "unknown"), nonEmpty(res.FinishedAt, "unknown"), res.WallSeconds)
	if strings.TrimSpace(rawInputDir) != "" {
		fmt.Fprintf(&b, "- **Raw JSON Provenance:** `%s`\n", rawInputDir)
	}
	b.WriteByte('\n')

	// Section 1: Probe Summary.
	b.WriteString("## 1. Probe Summary\n\n")
	b.WriteString("| Probe | Verdict | Summary |\n")
	b.WriteString("| :--- | :---: | :--- |\n")
	fmt.Fprintf(&b, "| Helm Matrix & Negative Guards | %s | %d variants, %d negative guards (`%s`) |\n",
		passFail(res.HelmMatrix.Passed), len(res.HelmMatrix.Variants), len(res.HelmMatrix.NegativeGuards), sanitize(nonEmpty(res.HelmMatrix.DeployMode, "template-only")))
	fmt.Fprintf(&b, "| 1. Spanner Omni Readiness & DDL | %s | %d/%d pods Ready, %d/%d required tables, graphs=`%s`+`%s` |\n",
		passFail(res.SpannerDDL.Passed), res.SpannerDDL.Readiness.RunningReadyPods, res.SpannerDDL.Readiness.ExpectedPods,
		len(res.SpannerDDL.VerifiedTables), len(res.SpannerDDL.VerifiedTables)+len(res.SpannerDDL.MissingTables),
		sanitize(res.MetadataGraphName), sanitize(res.MetaGraphName))
	fmt.Fprintf(&b, "| 2. `/graphz` & `MetaProvenanceGraph` | %s | `/graphz` HTTP %d (`%s`), provenance entities=%d contexts=%d assocs=%d, %d GQL checks |\n",
		passFail(res.MetaProvenance.Passed), res.MetaProvenance.Graphz.HTTPStatus, sanitize(res.MetaProvenance.Graphz.StoreBackend),
		res.MetaProvenance.GetProvenanceEntities, res.MetaProvenance.GetProvenanceContexts, res.MetaProvenance.GetProvenanceAssocs, len(res.MetaProvenance.GQLTraversals))
	fmt.Fprintf(&b, "| 3. `jj-lite` & `jj` Flows + Server ISO GQL Traversals | %s | `jj-lite`=%d commits, `jj`=%d commits, %d/%d `/graph/*` traversals passed |\n",
		passFail(res.ClientFlowsAndGQL.Passed), len(res.ClientFlowsAndGQL.JJLite.CommitIDs), len(res.ClientFlowsAndGQL.JJ.CommitIDs),
		countPassedGQL(res.ClientFlowsAndGQL.GQLTraversals), len(res.ClientFlowsAndGQL.GQLTraversals))
	fmt.Fprintf(&b, "| 4. 20-Sandbox Concurrent Commits & `ReconcileOpHeads` | %s | %d/%d commits persisted (%d lost, wave=%.2f commits/s), reconciled=%d/%d rounds, `post_reconcile_heads`=%d (%d lost ops) |\n",
		passFail(res.ConcurrencyAndReconcile.Passed),
		res.ConcurrencyAndReconcile.ConcurrentWave.TotalCommitsPersisted,
		res.ConcurrencyAndReconcile.ConcurrentWave.ExpectedCommits,
		res.ConcurrencyAndReconcile.ConcurrentWave.LostCommits,
		waveWallRate(res.ConcurrencyAndReconcile.ConcurrentWave),
		res.ConcurrencyAndReconcile.ReconcileOpHeads.ReconciledRounds,
		res.ConcurrencyAndReconcile.ReconcileOpHeads.Rounds,
		res.ConcurrencyAndReconcile.ReconcileOpHeads.PostReconcileHeads,
		res.ConcurrencyAndReconcile.ReconcileOpHeads.LostOps)
	fmt.Fprintf(&b, "| 5. 24 MB Linux Blob Read & SHA-1/SHA-256 OID Parity | %s | `jj-lite`=%.2f ms, `jj`=%.2f ms, OID parity=%s |\n",
		passFail(res.LargeBlobAndParity.Passed),
		res.LargeBlobAndParity.JJLite.ColdReadLatencyMs,
		res.LargeBlobAndParity.JJ.ColdReadLatencyMs,
		passFail(res.LargeBlobAndParity.OIDParity.Passed))
	fmt.Fprintf(&b, "| 6. Live GCS, Local Blobstore & `bazel.enabled=false` | %s | GCS direct=%s, GCS round-trip=%s, local=%s, bazel-disabled=%s |\n",
		passFail(res.StorageAndToggle.Passed),
		passFail(res.StorageAndToggle.GCSDirect.Passed),
		passFail(res.StorageAndToggle.GCSRoundTrip.Passed),
		passFail(res.StorageAndToggle.LocalSmoke.Passed),
		passFail(res.StorageAndToggle.BazelDisabled.Passed))
	fmt.Fprintf(&b, "| 7. Security, Auth & NetworkPolicy Audit | %s | %d/%d live assertions passed |\n",
		passFail(res.Security.Passed), countPassedSecurity(res.Security.Assertions), len(res.Security.Assertions))
	b.WriteByte('\n')

	// Section 2: Performance Summary (with baseline columns ONLY when a real parsed baseline is supplied).
	cw := res.ConcurrencyAndReconcile.ConcurrentWave
	rec := res.ConcurrencyAndReconcile.ReconcileOpHeads
	lbLite := res.LargeBlobAndParity.JJLite
	lbJJ := res.LargeBlobAndParity.JJ
	sgWaveRate := waveWallRate(cw)

	if base == nil {
		b.WriteString("## 2. Spanner Graph Performance Summary\n\n")
		b.WriteString("| Metric | Spanner Graph (Live K8s) |\n")
		b.WriteString("| :--- | ---: |\n")
		fmt.Fprintf(&b, "| Total cold-ready p50 / p95 (ms) | %s |\n", fmtP50P95(cw.TotalReadyMs))
		fmt.Fprintf(&b, "| Commit-only throughput (commits/s) | %s |\n", fmtPositiveFloat(cw.CommitOnlyCommitsPerSec))
		fmt.Fprintf(&b, "| Wave rate incl. boot/teardown (commits/s) | %.2f |\n", sgWaveRate)
		fmt.Fprintf(&b, "| Per-commit latency p50 / p95 (ms) | %s |\n", fmtP50P95(cw.CommitLatencyMs))
		fmt.Fprintf(&b, "| Commits persisted / lost | %d / %d lost |\n", cw.TotalCommitsPersisted, cw.LostCommits)
		fmt.Fprintf(&b, "| `ReconcileOpHeads` p50 / p95 (ms) | %s |\n", fmtP50P95(rec.LatencyMs))
		fmt.Fprintf(&b, "| `ReconcileOpHeads` reconciled rounds / post-heads / lost ops | %d/%d rounds / %d head / %d lost |\n",
			rec.ReconciledRounds, rec.Rounds, rec.PostReconcileHeads, rec.LostOps)
		fmt.Fprintf(&b, "| 24 MB Linux blob cold read `jj-lite` (ms) | %.2f |\n", lbLite.ColdReadLatencyMs)
		fmt.Fprintf(&b, "| 24 MB Linux blob cold read `jj` (ms) | %.2f |\n", lbJJ.ColdReadLatencyMs)
		fmt.Fprintf(&b, "| 24 MB blob `jj-server` `VmRSS` delta (MiB) | %+.2f |\n", lbLite.ServerVmRSSDeltaMiB)
		fmt.Fprintf(&b, "| 24 MB blob agent `VmRSS` delta `jj-lite` / `jj` (MiB) | %+.2f / %+.2f |\n",
			lbLite.AgentVmRSSDeltaMiB, lbJJ.AgentVmRSSDeltaMiB)
		b.WriteByte('\n')
	} else {
		baseLabel := nonEmpty(base.RunID, "parsed")
		fmt.Fprintf(&b, "## 2. Spanner Graph vs PostgreSQL Baseline (`%s`)\n\n", sanitize(baseLabel))
		fmt.Fprintf(&b, "| Metric | Spanner Graph (Live K8s) | PostgreSQL `k8s+jj-lite` (`%s`) | Delta vs PG `k8s+jj-lite` | PostgreSQL `substrate+jj-lite` (ref) |\n", sanitize(baseLabel))
		b.WriteString("| :--- | ---: | ---: | ---: | ---: |\n")
		fmt.Fprintf(&b, "| Total cold-ready p50 / p95 (ms) | %s | %s | %s | %s |\n",
			fmtP50P95(cw.TotalReadyMs),
			fmtPositivePair(base.K8sJJLiteColdReadyP50Ms, base.K8sJJLiteColdReadyP95Ms),
			fmtDeltaWithTag(base.K8sJJLiteColdReadyP50Ms, cw.TotalReadyMs.P50, "p50"),
			fmtPositivePair(base.SubstrateJJLiteColdReadyP50Ms, base.SubstrateJJLiteColdReadyP95Ms))
		fmt.Fprintf(&b, "| Commit-only throughput (commits/s) | %s | %s | %s | %s |\n",
			fmtPositiveFloat(cw.CommitOnlyCommitsPerSec),
			fmtPositiveFloat(base.K8sJJLiteCommitOnlyCommitsPerSec),
			fmtDelta(base.K8sJJLiteCommitOnlyCommitsPerSec, cw.CommitOnlyCommitsPerSec),
			fmtPositiveFloat(base.SubstrateJJLiteCommitOnlyPerSec))
		fmt.Fprintf(&b, "| Wave rate incl. boot/teardown (commits/s) | %.2f | %s | %s | %s |\n",
			sgWaveRate,
			fmtPositiveFloat(base.K8sJJLiteCommitsPerSec),
			fmtDelta(base.K8sJJLiteCommitsPerSec, sgWaveRate),
			fmtPositiveFloat(base.SubstrateJJLiteCommitsPerSec))
		fmt.Fprintf(&b, "| Per-commit latency p50 / p95 (ms) | %s | %s | %s | %s |\n",
			fmtP50P95(cw.CommitLatencyMs),
			fmtPositivePair(base.K8sJJLiteCommitP50Ms, base.K8sJJLiteCommitP95Ms),
			fmtDeltaWithTag(base.K8sJJLiteCommitP50Ms, cw.CommitLatencyMs.P50, "p50"),
			fmtPositivePair(base.SubstrateJJLiteCommitP50Ms, base.SubstrateJJLiteCommitP95Ms))
		fmt.Fprintf(&b, "| Commits persisted / lost | %d / %d lost | %s | %s | %s |\n",
			cw.TotalCommitsPersisted, cw.LostCommits,
			fmtPersistedLost(base.HasK8sJJLiteCommitCounts, base.K8sJJLiteCommitsPersisted, base.K8sJJLiteCommitsLost),
			fmtIntDelta(base.HasK8sJJLiteCommitCounts, base.K8sJJLiteCommitsLost, cw.LostCommits, "lost"),
			fmtPersistedLost(base.HasSubstrateJJLiteCommitCounts, base.SubstrateJJLiteCommitsPersisted, base.SubstrateJJLiteCommitsLost))
		fmt.Fprintf(&b, "| `ReconcileOpHeads` p50 / p95 (ms) | %s | %s | %s | %s |\n",
			fmtP50P95(rec.LatencyMs),
			fmtPositivePair(base.K8sJJLiteReconcileP50Ms, base.K8sJJLiteReconcileP95Ms),
			fmtDeltaWithTag(base.K8sJJLiteReconcileP50Ms, rec.LatencyMs.P50, "p50"),
			fmtPositivePair(base.SubstrateJJLiteReconcileP50Ms, base.SubstrateJJLiteReconcileP95Ms))
		fmt.Fprintf(&b, "| `ReconcileOpHeads` reconciled rounds / post-heads / lost ops | %d/%d rounds / %d head / %d lost | %s | %s | %s |\n",
			rec.ReconciledRounds, rec.Rounds, rec.PostReconcileHeads, rec.LostOps,
			fmtReconcileBase(base.HasK8sJJLiteReconcileCounts, base.K8sJJLiteReconcilePostHeads, base.K8sJJLiteReconcileLost),
			fmtIntDelta(base.HasK8sJJLiteReconcileCounts, base.K8sJJLiteReconcileLost, rec.LostOps, "lost"),
			fmtReconcileBase(base.HasSubstrateJJLiteReconcileCounts, base.SubstrateJJLiteReconcilePostHeads, base.SubstrateJJLiteReconcileLost))
		fmt.Fprintf(&b, "| 24 MB Linux blob cold read `jj-lite` (ms) | %.2f | %s | %s | %s |\n",
			lbLite.ColdReadLatencyMs,
			fmtPositiveFloat(base.K8sJJLiteBlobReadMs),
			fmtDelta(base.K8sJJLiteBlobReadMs, lbLite.ColdReadLatencyMs),
			fmtPositiveFloat(base.SubstrateJJLiteBlobReadMs))
		fmt.Fprintf(&b, "| 24 MB Linux blob cold read `jj` (ms) | %.2f | %s | %s | %s |\n",
			lbJJ.ColdReadLatencyMs,
			fmtPositiveFloatWithLabel(base.K8sJJBlobReadMs, "`k8s+jj`"),
			fmtDelta(base.K8sJJBlobReadMs, lbJJ.ColdReadLatencyMs),
			fmtPositiveFloatWithLabel(base.SubstrateJJBlobReadMs, "`substrate+jj`"))
		fmt.Fprintf(&b, "| 24 MB blob `jj-server` `VmRSS` delta (MiB) | %+.2f | %s | N/A | %s |\n",
			lbLite.ServerVmRSSDeltaMiB,
			fmtOptionalSignedFloat(base.HasK8sJJLiteServerVmRSSDelta, base.K8sJJLiteServerVmRSSDeltaMiB),
			fmtOptionalSignedFloat(base.HasSubstrateJJLiteServerVmRSSDelta, base.SubstrateJJLiteServerVmRSSDeltaMiB))
		fmt.Fprintf(&b, "| 24 MB blob agent `VmRSS` delta `jj-lite` / `jj` (MiB) | %+.2f / %+.2f | %s | N/A | %s |\n",
			lbLite.AgentVmRSSDeltaMiB, lbJJ.AgentVmRSSDeltaMiB,
			fmtOptionalSignedPair(base.HasK8sJJLiteAgentVmRSSDelta, base.K8sJJLiteAgentVmRSSDeltaMiB, base.HasK8sJJAgentVmRSSDelta, base.K8sJJAgentVmRSSDeltaMiB),
			fmtOptionalSignedPair(base.HasSubstrateJJLiteAgentVmRSSDelta, base.SubstrateJJLiteAgentVmRSSDeltaMiB, base.HasSubstrateJJAgentVmRSSDelta, base.SubstrateJJAgentVmRSSDeltaMiB))
		b.WriteByte('\n')
	}

	// Section 3: Live ISO GQL & /graphz Verification.
	b.WriteString("## 3. Live ISO GQL & `/graphz` Verification\n\n")
	gz := res.MetaProvenance.Graphz
	fmt.Fprintf(&b, "- **`jj-server :50052/graphz`:** status=HTTP %d, backend=`%s`, graph=`%s`, projects=%d, repos=%d, objects=%d, commits=%d, commit_parent_edges=%d, operations=%d, op_heads=%d, workspaces=%d, gql_queries_total=%d, gql_errors_total=%d, gql_p50=%.2f ms, gql_p95=%.2f ms\n",
		gz.HTTPStatus, nonEmpty(gz.StoreBackend, "unknown"), nonEmpty(gz.GraphName, res.MetadataGraphName),
		gz.Projects, gz.Repos, gz.Objects, gz.Commits, gz.CommitParents, gz.Operations, gz.OpHeads, gz.Workspaces,
		gz.GQLQueriesTotal, gz.GQLErrorsTotal, gz.GQLP50Ms, gz.GQLP95Ms)
	if res.MetaProvenance.MetaGraphz.HTTPStatus > 0 {
		mgz := res.MetaProvenance.MetaGraphz
		fmt.Fprintf(&b, "- **`jj-meta :8080/graphz`:** status=HTTP %d, graph=`%s`, entities=%d, contexts=%d, has_context_edges=%d, associations=%d\n",
			mgz.HTTPStatus, nonEmpty(mgz.GraphName, res.MetaGraphName), mgz.Entities, mgz.Contexts, mgz.HasContextEdges, mgz.Associations)
	}
	b.WriteByte('\n')
	b.WriteString("| Graph | Traversal | Verdict | Rows | Latency (ms) | Detail |\n")
	b.WriteString("| :--- | :--- | :---: | ---: | ---: | :--- |\n")
	allGQL := make([]e2e.GQLQueryProbe, 0, len(res.ClientFlowsAndGQL.GQLTraversals)+len(res.MetaProvenance.GQLTraversals))
	allGQL = append(allGQL, res.ClientFlowsAndGQL.GQLTraversals...)
	allGQL = append(allGQL, res.MetaProvenance.GQLTraversals...)
	for _, q := range allGQL {
		fmt.Fprintf(&b, "| `%s` | `%s` | %s | %d | %.2f | %s |\n",
			sanitize(q.GraphName), sanitize(q.Name), passFail(q.Passed), q.RowCount, q.LatencyMs, sanitize(q.Detail))
	}
	b.WriteByte('\n')

	// Section 4: Client Flows & Git OID Parity.
	b.WriteString("## 4. Client Flows & Git SHA-1 / SHA-256 OID Parity\n\n")
	b.WriteString("| Client Flavor | Mount Mode | Chain Commits | Workspace Init (ms) | 24 MB Blob Bytes / SHA-256 Prefix | Verdict |\n")
	b.WriteString("| :--- | :---: | ---: | ---: | :--- | :---: |\n")
	fmt.Fprintf(&b, "| `jj-lite` | `%s` | %d / %d | %.2f | %d B (`%s`) | %s |\n",
		sanitize(nonEmpty(res.ClientFlowsAndGQL.JJLite.MountMode, "fuse")),
		len(res.ClientFlowsAndGQL.JJLite.CommitIDs), res.ClientFlowsAndGQL.JJLite.ChainDepth,
		res.ClientFlowsAndGQL.JJLite.WorkspaceInitMs, lbLite.ActualBytes, shortHex(lbLite.SHA256),
		passFail(res.ClientFlowsAndGQL.JJLite.Passed && lbLite.Passed))
	fmt.Fprintf(&b, "| `jj` | `%s` | %d / %d | %.2f | %d B (`%s`) | %s |\n",
		sanitize(nonEmpty(res.ClientFlowsAndGQL.JJ.MountMode, "direct")),
		len(res.ClientFlowsAndGQL.JJ.CommitIDs), res.ClientFlowsAndGQL.JJ.ChainDepth,
		res.ClientFlowsAndGQL.JJ.WorkspaceInitMs, lbJJ.ActualBytes, shortHex(lbJJ.SHA256),
		passFail(res.ClientFlowsAndGQL.JJ.Passed && lbJJ.Passed))
	b.WriteByte('\n')

	oid := res.LargeBlobAndParity.OIDParity
	b.WriteString("| Hash Format | Blob Parity | Root Tree Parity | `jj-lite` OID Prefix | `jj` OID Prefix | Verdict |\n")
	b.WriteString("| :--- | :---: | :---: | :--- | :--- | :---: |\n")
	fmt.Fprintf(&b, "| SHA-1 | %s | %s | blob=`%s` tree=`%s` | blob=`%s` tree=`%s` | %s |\n",
		passFail(oid.SHA1BlobMatch), passFail(oid.SHA1TreeMatch),
		shortHex(oid.SHA1JJLiteBlobOID), shortHex(oid.SHA1JJLiteTreeOID),
		shortHex(oid.SHA1JJBlobOID), shortHex(oid.SHA1JJTreeOID),
		passFail(oid.SHA1BlobMatch && oid.SHA1TreeMatch))
	fmt.Fprintf(&b, "| SHA-256 | %s | %s | blob=`%s` tree=`%s` | blob=`%s` tree=`%s` | %s |\n",
		passFail(oid.SHA256BlobMatch), passFail(oid.SHA256TreeMatch),
		shortHex(oid.SHA256JJLiteBlob), shortHex(oid.SHA256JJLiteTree),
		shortHex(oid.SHA256JJBlob), shortHex(oid.SHA256JJTree),
		passFail(oid.SHA256BlobMatch && oid.SHA256TreeMatch))
	b.WriteByte('\n')

	// Section 5: Storage Backends & Bazel Toggle Verification.
	b.WriteString("## 5. Storage Backends, Bazel Toggle & Helm Matrix\n\n")
	b.WriteString("| Check | Verdict | Evidence |\n")
	b.WriteString("| :--- | :---: | :--- |\n")
	gd := res.StorageAndToggle.GCSDirect
	fmt.Fprintf(&b, "| Live GCS Direct CRUD (`gs://%s`) | %s | upload=%.2f ms, read=%.2f ms, range=HTTP %d, head=%d B, post-delete=HTTP %d |\n",
		sanitize(nonEmpty(gd.Bucket, res.GCSBucket)), passFail(gd.Passed),
		gd.UploadLatencyMs, gd.ReadLatencyMs, gd.RangeStatus, gd.HeadSizeBytes, gd.PostDeleteStatus)
	grt := res.StorageAndToggle.GCSRoundTrip
	fmt.Fprintf(&b, "| Live GCS `jj-server` + `jj-meta` Round-Trip | %s | ns=`%s`, latency=%.2f ms, %s |\n",
		passFail(grt.Passed), sanitize(nonEmpty(grt.Namespace, "n/a")), grt.LatencyMs, sanitize(grt.Detail))
	loc := res.StorageAndToggle.LocalSmoke
	fmt.Fprintf(&b, "| Live `storage.blobstore=local` Smoke Check | %s | ns=`%s`, latency=%.2f ms, %s |\n",
		passFail(loc.Passed), sanitize(nonEmpty(loc.Namespace, "n/a")), loc.LatencyMs, sanitize(loc.Detail))
	bd := res.StorageAndToggle.BazelDisabled
	fmt.Fprintf(&b, "| Live `bazel.enabled=false` Deployment | %s | ns=`%s`, `bazel-build` RBE pods=%d, `bazel-build` pods=%d, `jj-server` `/healthz`=HTTP %d, `BAZEL_ENABLED=false`=%v, zero dial errors=%v |\n",
		passFail(bd.Passed), sanitize(nonEmpty(bd.Namespace, "n/a")), bd.BazelRBEPodCount, bd.BazelBuildPodCount, bd.JJServerHealthzStatus, bd.JJServerBazelDisabledConfig, bd.ZeroBazelBuildDialErrors)
	for _, hv := range res.HelmMatrix.Variants {
		fmt.Fprintf(&b, "| Helm Variant `%s` | %s | resources=%d, lint=%v, kubeconform=%v, strict_auth=%v |\n",
			sanitize(hv.Variant.Label), passFail(hv.Passed), hv.ResourceCount, hv.LintPassed, hv.KubeconformPassed || !hv.KubeconformChecked, hv.StrictAuthVerified)
	}
	b.WriteByte('\n')

	// Section 6: Security & Auth Audit.
	b.WriteString("## 6. Security, Auth & NetworkPolicy Audit\n\n")
	b.WriteString("| Assertion | Verdict | Code | Detail |\n")
	b.WriteString("| :--- | :---: | :--- | :--- |\n")
	for _, a := range res.Security.Assertions {
		fmt.Fprintf(&b, "| `%s` | %s | `%s` | %s |\n",
			sanitize(a.Name), passFail(a.Passed), sanitize(nonEmpty(a.Code, "N/A")), sanitize(a.Detail))
	}

	if len(res.FailureReasons) > 0 {
		b.WriteString("\n## 7. Failure Reasons\n\n")
		for _, reason := range res.FailureReasons {
			fmt.Fprintf(&b, "- %s\n", sanitize(reason))
		}
	}

	return b.String()
}

func waveWallRate(cw e2e.ConcurrentWaveResult) float64 {
	if cw.WaveWallCommitsPerSec > 0 {
		return cw.WaveWallCommitsPerSec
	}
	return cw.CommitsPerSec
}

func splitMarkdownRow(line string) []string {
	s := strings.TrimSpace(line)
	s = strings.TrimPrefix(s, "|")
	s = strings.TrimSuffix(s, "|")
	parts := strings.Split(s, "|")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}

func parseFloat(cell string) (float64, bool) {
	fields := strings.Fields(strings.TrimSpace(cell))
	if len(fields) == 0 {
		return 0, false
	}
	v, err := strconv.ParseFloat(strings.TrimPrefix(fields[0], "+"), 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func parsePair(cell string) (float64, float64, bool) {
	left, right, ok := strings.Cut(cell, "/")
	if !ok {
		return 0, 0, false
	}
	a, okA := parseFloat(left)
	b, okB := parseFloat(right)
	return a, b, okA && okB
}

func parseIntPair(cell string) (int, int, bool) {
	left, right, ok := strings.Cut(cell, "/")
	if !ok {
		return 0, 0, false
	}
	lMatch := reIntToken.FindString(left)
	rMatch := reIntToken.FindString(right)
	if lMatch == "" || rMatch == "" {
		return 0, 0, false
	}
	a, errA := strconv.Atoi(lMatch)
	b, errB := strconv.Atoi(rMatch)
	return a, b, errA == nil && errB == nil
}

func fmtP50P95(s e2e.SummaryStats) string {
	if s.Count == 0 {
		return "N/A"
	}
	return fmt.Sprintf("%.2f / %.2f", s.P50, s.P95)
}

func fmtPositiveFloat(v float64) string {
	if v <= 0 {
		return "N/A"
	}
	return fmt.Sprintf("%.2f", v)
}

func fmtPositiveFloatWithLabel(v float64, label string) string {
	if v <= 0 {
		return "N/A"
	}
	return fmt.Sprintf("%.2f (%s)", v, label)
}

func fmtPositivePair(a, b float64) string {
	if a <= 0 && b <= 0 {
		return "N/A"
	}
	if b <= 0 {
		return fmt.Sprintf("%.2f / N/A", a)
	}
	return fmt.Sprintf("%.2f / %.2f", a, b)
}

func fmtOptionalSignedFloat(has bool, v float64) string {
	if !has {
		return "N/A"
	}
	return fmt.Sprintf("%+.2f", v)
}

func fmtOptionalSignedPair(hasA bool, a float64, hasB bool, b float64) string {
	if !hasA && !hasB {
		return "N/A"
	}
	return fmt.Sprintf("%s / %s", fmtOptionalSignedFloat(hasA, a), fmtOptionalSignedFloat(hasB, b))
}

func fmtPersistedLost(has bool, persisted, lost int) string {
	if !has {
		return "N/A"
	}
	return fmt.Sprintf("%d / %d lost", persisted, lost)
}

func fmtReconcileBase(has bool, postHeads, lost int) string {
	if !has {
		return "N/A"
	}
	return fmt.Sprintf("%d head / %d lost", postHeads, lost)
}

func fmtIntDelta(has bool, base, cand int, unit string) string {
	if !has {
		return "N/A"
	}
	return fmt.Sprintf("%+d %s", cand-base, unit)
}

func fmtDelta(base, cand float64) string {
	pct, ok := e2e.DeltaPct(base, cand)
	if !ok || cand == 0 {
		return "N/A"
	}
	return fmt.Sprintf("%+.2f%%", pct)
}

func fmtDeltaWithTag(base, cand float64, tag string) string {
	d := fmtDelta(base, cand)
	if d == "N/A" {
		return "N/A"
	}
	return fmt.Sprintf("%s (%s)", d, tag)
}

func countPassedGQL(probes []e2e.GQLQueryProbe) int {
	n := 0
	for _, p := range probes {
		if p.Passed {
			n++
		}
	}
	return n
}

func countPassedSecurity(assertions []e2e.SecurityAssertion) int {
	n := 0
	for _, a := range assertions {
		if a.Passed {
			n++
		}
	}
	return n
}

func passFail(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

func nonEmpty(v, fallback string) string {
	if strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return fallback
}

func shortHex(s string) string {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) > 12 {
		return trimmed[:12]
	}
	if trimmed == "" {
		return "n/a"
	}
	return trimmed
}

func sanitize(s string) string {
	cleaned := strings.ReplaceAll(s, "\r", " ")
	cleaned = strings.ReplaceAll(cleaned, "\n", " ")
	cleaned = strings.ReplaceAll(cleaned, "|", "\\|")
	return strings.TrimSpace(cleaned)
}
