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

// Package ingest orchestrates high-throughput parallel historical Git ingestion
// into jj-server via StoreExt.BatchWrite and chunked large-blob uploads, while
// collecting periodic /statz, /graphz, pod CPU/RSS, and PVC disk telemetry.
package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/stats"
)

// StatzSnapshot captures live jj-server :50052/statz metrics.
type StatzSnapshot struct {
	HTTPStatus           int     `json:"http_status"`
	TotalCommits         int64   `json:"total_commits"`
	CommitsPerSecond     float64 `json:"commits_per_second"`
	ActiveWorkspaces     int64   `json:"active_workspaces"`
	RPCP50Ms             float64 `json:"rpc_p50_ms"`
	RPCP95Ms             float64 `json:"rpc_p95_ms"`
	TreeReadsTotal       uint64  `json:"tree_reads_total"`
	BlobReadsTotal       uint64  `json:"blob_reads_total"`
	BlobBytesServedTotal uint64  `json:"blob_bytes_served_total"`
	Error                string  `json:"error,omitempty"`
}

// GraphzSnapshot captures live jj-server :50052/graphz ISO GQL counts and latencies.
type GraphzSnapshot struct {
	HTTPStatus           int     `json:"http_status"`
	Enabled              bool    `json:"enabled"`
	Backend              string  `json:"backend"`
	GraphName            string  `json:"graph_name"`
	Database             string  `json:"database,omitempty"`
	Projects             int64   `json:"projects"`
	Repos                int64   `json:"repos"`
	Objects              int64   `json:"objects"`
	Commits              int64   `json:"commits"`
	CommitParentEdges    int64   `json:"commit_parent_edges"`
	CommitTreeEdges      int64   `json:"commit_tree_edges"`
	TreeEntryEdges       int64   `json:"tree_entry_edges"`
	Operations           int64   `json:"operations"`
	OperationParentEdges int64   `json:"operation_parent_edges"`
	OpHeads              int64   `json:"op_heads"`
	Workspaces           int64   `json:"workspaces"`
	GQLQueriesTotal      int64   `json:"gql_queries_total"`
	GQLErrorsTotal       int64   `json:"gql_errors_total"`
	GQLP50Ms             float64 `json:"gql_p50_ms"`
	GQLP95Ms             float64 `json:"gql_p95_ms"`
	Error                string  `json:"error,omitempty"`
}

// PodResourceSample holds live CPU and memory usage for one pod.
type PodResourceSample struct {
	PodName       string  `json:"pod_name"`
	CPUMillicores int64   `json:"cpu_millicores"`
	MemoryMiB     float64 `json:"memory_mib"`
}

// PVCDiskSample captures live filesystem disk utilization for one database pod PVC.
type PVCDiskSample struct {
	PodName    string  `json:"pod_name"`
	MountPath  string  `json:"mount_path"`
	TotalBytes int64   `json:"total_bytes"`
	UsedBytes  int64   `json:"used_bytes"`
	AvailBytes int64   `json:"avail_bytes"`
	UsedPct    float64 `json:"used_pct"`
}

// TelemetryPoint records one periodic ingestion telemetry sample (every 25,000 commits).
type TelemetryPoint struct {
	TimestampUTC         string              `json:"timestamp_utc"`
	ElapsedSec           float64             `json:"elapsed_sec"`
	CommitsIngested      int64               `json:"commits_ingested"`
	TargetCommits        int64               `json:"target_commits"`
	ObjectsIngested      int64               `json:"objects_ingested"`
	BytesIngested        int64               `json:"bytes_ingested"`
	WindowCommitsPerSec  float64             `json:"window_commits_per_sec"`
	CumulCommitsPerSec   float64             `json:"cumulative_commits_per_sec"`
	CumulObjectsPerSec   float64             `json:"cumulative_objects_per_sec"`
	CumulMiBPerSec       float64             `json:"cumulative_mib_per_sec"`
	BatchLatency         stats.Summary       `json:"batch_latency_ms"`
	Statz                *StatzSnapshot      `json:"statz,omitempty"`
	Graphz               *GraphzSnapshot     `json:"graphz,omitempty"`
	ServerPods           []PodResourceSample `json:"server_pods,omitempty"`
	TotalServerCPUMillis int64               `json:"total_server_cpu_millicores,omitempty"`
	TotalServerRSSMiB    float64             `json:"total_server_rss_mib,omitempty"`
	DatabasePVCs         []PVCDiskSample     `json:"database_pvcs,omitempty"`
	MaxPVCUsedPct        float64             `json:"max_pvc_used_pct,omitempty"`
	DiskWarningThreshold bool                `json:"disk_warning_ge_75pct,omitempty"`
}

// FetchStatz queries jj-server :50052/statz?project_id=<projectID>.
func FetchStatz(ctx context.Context, adminBaseURL, projectID string) StatzSnapshot {
	snap := StatzSnapshot{}
	reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	u := strings.TrimRight(adminBaseURL, "/") + "/statz"
	if strings.TrimSpace(projectID) != "" {
		u += "?project_id=" + strings.TrimSpace(projectID)
	}
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, u, nil)
	if err != nil {
		snap.Error = err.Error()
		return snap
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		snap.Error = err.Error()
		return snap
	}
	defer resp.Body.Close()
	snap.HTTPStatus = resp.StatusCode
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		snap.Error = err.Error()
		return snap
	}
	if resp.StatusCode != http.StatusOK {
		snap.Error = fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		return snap
	}
	if err := json.Unmarshal(body, &snap); err != nil {
		snap.Error = fmt.Sprintf("decoding /statz JSON: %v", err)
	}
	return snap
}

// FetchGraphz queries jj-server :50052/graphz and parses canonical and nested fields.
func FetchGraphz(ctx context.Context, adminBaseURL string) GraphzSnapshot {
	snap := GraphzSnapshot{}
	reqCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	u := strings.TrimRight(adminBaseURL, "/") + "/graphz"
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, u, nil)
	if err != nil {
		snap.Error = err.Error()
		return snap
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		snap.Error = err.Error()
		return snap
	}
	defer resp.Body.Close()
	snap.HTTPStatus = resp.StatusCode
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		snap.Error = err.Error()
		return snap
	}
	if resp.StatusCode != http.StatusOK {
		snap.Error = fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		return snap
	}
	parsed, err := ParseGraphzJSON(body)
	if err != nil {
		snap.Error = err.Error()
		return snap
	}
	parsed.HTTPStatus = resp.StatusCode
	return parsed
}

// ParseGraphzJSON decodes jj-server /graphz JSON cleanly.
func ParseGraphzJSON(raw []byte) (GraphzSnapshot, error) {
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		return GraphzSnapshot{}, fmt.Errorf("decoding /graphz JSON: %v", err)
	}
	lookup := make(map[string]any, len(fields))
	maps.Copy(lookup, fields)
	for _, nested := range []string{"counts", "graph", "stats", "metrics"} {
		if sub, ok := fields[nested].(map[string]any); ok {
			for k, v := range sub {
				if _, exists := lookup[k]; !exists {
					lookup[k] = v
				}
			}
		}
	}
	snap := GraphzSnapshot{
		HTTPStatus:           http.StatusOK,
		Backend:              firstStr(lookup, "backend", "store_backend", "datastore"),
		GraphName:            firstStr(lookup, "graph_name", "property_graph", "graph"),
		Database:             firstStr(lookup, "database", "spanner_database"),
		Projects:             firstInt(lookup, "projects", "project_count"),
		Repos:                firstInt(lookup, "repos", "repo_count"),
		Objects:              firstInt(lookup, "objects", "object_count"),
		Commits:              firstInt(lookup, "commits", "commit_count"),
		CommitParentEdges:    firstInt(lookup, "commit_parent_edges", "commit_parents"),
		CommitTreeEdges:      firstInt(lookup, "commit_tree_edges"),
		TreeEntryEdges:       firstInt(lookup, "tree_entry_edges"),
		Operations:           firstInt(lookup, "operations", "operation_count"),
		OperationParentEdges: firstInt(lookup, "operation_parent_edges"),
		OpHeads:              firstInt(lookup, "op_heads", "op_head_count"),
		Workspaces:           firstInt(lookup, "workspaces", "workspace_count"),
		GQLQueriesTotal:      firstInt(lookup, "gql_queries_total", "spanner_gql_queries_total"),
		GQLErrorsTotal:       firstInt(lookup, "gql_errors_total"),
		GQLP50Ms:             firstFloat(lookup, "gql_p50_ms"),
		GQLP95Ms:             firstFloat(lookup, "gql_p95_ms"),
	}
	if b, ok := lookup["enabled"].(bool); ok {
		snap.Enabled = b
	}
	return snap, nil
}

// ResourceTelemetryUnavailablePrefix starts every ResourceTelemetry label for runs
// where jj-server CPU/RSS and database PVC usage were not sampled.
const ResourceTelemetryUnavailablePrefix = "not sampled"

// DescribeResourceTelemetry states whether SampleServerResources and
// SampleDatabasePVCs can run, so reports never show unsampled zeros as data.
func DescribeResourceTelemetry(kubectlBin string) string {
	bin := strings.TrimSpace(kubectlBin)
	if bin == "" {
		return ResourceTelemetryUnavailablePrefix + " (--kubectl-bin empty)"
	}
	path, err := exec.LookPath(bin)
	if err != nil {
		return fmt.Sprintf("%s (kubectl binary %q not found)", ResourceTelemetryUnavailablePrefix, bin)
	}
	return "kubectl top/exec df via " + path
}

// ResourceTelemetrySampled reports whether label (Summary.ResourceTelemetry) means
// that resource samples were collected. Empty labels come from older summaries
// that always sampled through kubectl.
func ResourceTelemetrySampled(label string) bool {
	return !strings.HasPrefix(strings.TrimSpace(label), ResourceTelemetryUnavailablePrefix)
}

// SampleServerResources collects live CPU (millicores) and RSS (MiB) across jj-server pods.
func SampleServerResources(ctx context.Context, cfg config.Config) ([]PodResourceSample, int64, float64) {
	if strings.TrimSpace(cfg.KubectlBin) == "" {
		return nil, 0, 0
	}
	topArgs := kubectlArgs(cfg.KubeContext, "-n", cfg.SystemNamespace, "top", "pods", "-l", "app=jj-server", "--no-headers")
	out, err := execQuick(ctx, cfg.KubectlBin, topArgs...)
	if err != nil {
		return nil, 0, 0
	}
	var samples []PodResourceSample
	var totalCPU int64
	var totalMem float64
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		cpu := parseK8sCPUMillis(fields[1])
		mem := parseK8sMemMiB(fields[2])
		samples = append(samples, PodResourceSample{
			PodName:       fields[0],
			CPUMillicores: cpu,
			MemoryMiB:     stats.Round2(mem),
		})
		totalCPU += cpu
		totalMem += mem
	}
	return samples, totalCPU, stats.Round2(totalMem)
}

// SampleDatabasePVCs inspects live PVC disk usage on Spanner Omni pods or CNPG Postgres pod.
func SampleDatabasePVCs(ctx context.Context, cfg config.Config) ([]PVCDiskSample, float64) {
	if strings.TrimSpace(cfg.KubectlBin) == "" {
		return nil, 0
	}
	var ns string
	var pods []string
	var mountCandidates []string
	if cfg.Backend == config.BackendSpannerGraph {
		ns = cfg.SpannerNamespace
		pods = listRunningPods(ctx, cfg.KubectlBin, cfg.KubeContext, ns, "app.kubernetes.io/component=spanner")
		if len(pods) == 0 && cfg.SpannerPod != "" {
			pods = []string{cfg.SpannerPod}
		}
		mountCandidates = []string{"/spanner", "/var/lib/spanner", "/data", "/"}
	} else {
		ns = cfg.PostgresNS
		pods = listRunningPods(ctx, cfg.KubectlBin, cfg.KubeContext, ns, "cnpg.io/cluster")
		if len(pods) == 0 && cfg.PostgresPod != "" {
			pods = []string{cfg.PostgresPod}
		}
		mountCandidates = []string{"/var/lib/postgresql/data", "/pgdata", "/"}
	}

	var samples []PVCDiskSample
	var maxPct float64
	for _, pod := range pods {
		sample, ok := probePodDisk(ctx, cfg.KubectlBin, cfg.KubeContext, ns, pod, mountCandidates)
		if !ok {
			continue
		}
		samples = append(samples, sample)
		if sample.UsedPct > maxPct {
			maxPct = sample.UsedPct
		}
	}
	return samples, stats.Round2(maxPct)
}

func probePodDisk(ctx context.Context, kubectlBin, kubeCtx, ns, pod string, paths []string) (PVCDiskSample, bool) {
	for _, p := range paths {
		args := kubectlArgs(kubeCtx, "-n", ns, "exec", pod, "--", "df", "-P", "-k", p)
		out, err := execQuick(ctx, kubectlBin, args...)
		if err != nil {
			continue
		}
		if sample, ok := ParseDFOutput(pod, out); ok {
			return sample, true
		}
	}
	return PVCDiskSample{}, false
}

func parseDFBlockSize(headerLine string) int64 {
	for _, field := range strings.Fields(headerLine) {
		lower := strings.ToLower(field)
		if lower == "1k-blocks" {
			return 1024
		}
		if numStr, ok := strings.CutSuffix(lower, "-blocks"); ok {
			if n, err := strconv.ParseInt(numStr, 10, 64); err == nil && n > 0 {
				return n
			}
		}
	}
	return 1
}

// ParseDFOutput parses `df -P -k <path>` or `df -P -B1 <path>` stdout into a PVCDiskSample.
func ParseDFOutput(podName, raw string) (PVCDiskSample, bool) {
	lines := strings.Split(strings.TrimSpace(raw), "\n")
	if len(lines) < 2 {
		return PVCDiskSample{}, false
	}
	blockSize := parseDFBlockSize(lines[0])
	fields := strings.Fields(lines[len(lines)-1])
	if len(fields) < 6 {
		return PVCDiskSample{}, false
	}
	total, err1 := strconv.ParseInt(fields[1], 10, 64)
	used, err2 := strconv.ParseInt(fields[2], 10, 64)
	avail, err3 := strconv.ParseInt(fields[3], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil || total <= 0 {
		return PVCDiskSample{}, false
	}
	totalBytes := total * blockSize
	usedBytes := used * blockSize
	availBytes := avail * blockSize
	pct := stats.Round2((float64(usedBytes) / float64(totalBytes)) * 100.0)
	return PVCDiskSample{
		PodName:    podName,
		MountPath:  fields[5],
		TotalBytes: totalBytes,
		UsedBytes:  usedBytes,
		AvailBytes: availBytes,
		UsedPct:    pct,
	}, true
}

func listRunningPods(ctx context.Context, kubectlBin, kubeCtx, ns, labelSelector string) []string {
	args := kubectlArgs(kubeCtx, "-n", ns, "get", "pods", "-l", labelSelector,
		"--field-selector=status.phase=Running", "-o", "jsonpath={.items[*].metadata.name}")
	out, err := execQuick(ctx, kubectlBin, args...)
	if err != nil {
		return nil
	}
	return strings.Fields(strings.TrimSpace(out))
}

func kubectlArgs(kubeCtx string, extra ...string) []string {
	var args []string
	if strings.TrimSpace(kubeCtx) != "" {
		args = append(args, "--context", strings.TrimSpace(kubeCtx))
	}
	return append(args, extra...)
}

func execQuick(ctx context.Context, bin string, args ...string) (string, error) {
	qCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(qCtx, bin, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%s %v: %v (%s)", bin, args, err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

func parseK8sCPUMillis(raw string) int64 {
	s := strings.TrimSpace(raw)
	if strings.HasSuffix(s, "m") {
		v, _ := strconv.ParseInt(strings.TrimSuffix(s, "m"), 10, 64)
		return v
	}
	if strings.HasSuffix(s, "n") {
		v, _ := strconv.ParseInt(strings.TrimSuffix(s, "n"), 10, 64)
		return v / 1_000_000
	}
	v, _ := strconv.ParseFloat(s, 64)
	return int64(v * 1000)
}

func parseK8sMemMiB(raw string) float64 {
	s := strings.TrimSpace(raw)
	switch {
	case strings.HasSuffix(s, "Ki"):
		v, _ := strconv.ParseFloat(strings.TrimSuffix(s, "Ki"), 64)
		return v / 1024.0
	case strings.HasSuffix(s, "Mi"):
		v, _ := strconv.ParseFloat(strings.TrimSuffix(s, "Mi"), 64)
		return v
	case strings.HasSuffix(s, "Gi"):
		v, _ := strconv.ParseFloat(strings.TrimSuffix(s, "Gi"), 64)
		return v * 1024.0
	default:
		v, _ := strconv.ParseFloat(s, 64)
		return v / (1024.0 * 1024.0)
	}
}

func firstStr(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := m[k].(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
	}
	return ""
}

func firstInt(m map[string]any, keys ...string) int64 {
	for _, k := range keys {
		switch x := m[k].(type) {
		case float64:
			return int64(x)
		case int64:
			return x
		case string:
			if n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64); err == nil {
				return n
			}
		}
	}
	return 0
}

func firstFloat(m map[string]any, keys ...string) float64 {
	for _, k := range keys {
		switch x := m[k].(type) {
		case float64:
			return stats.Round2(x)
		case string:
			if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil {
				return stats.Round2(f)
			}
		}
	}
	return 0
}
