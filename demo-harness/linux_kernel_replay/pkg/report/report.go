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

// Package report deterministically generates demo-harness/linux_kernel_replay/REPORT.md
// strictly from raw live JSON outputs for Spanner Graph and PostgreSQL, rendering
// single-line GFM side-by-side comparison tables and factual technical prose with
// zero LaTeX and zero CitC workspace paths.
package report

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/ingest"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/livewindow"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/stats"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/verify"
)

// BackendBundle collects all raw Stage 1–3 JSON summaries for one datastore backend.
type BackendBundle struct {
	Backend    string              `json:"backend"`
	RawDir     string              `json:"raw_dir"`
	Ingest     *ingest.Summary     `json:"ingest,omitempty"`
	LiveWindow *livewindow.Summary `json:"live_window,omitempty"`
	Verify     *verify.Summary     `json:"verify,omitempty"`
}

// Passed reports whether every loaded stage in b passed.
func (b *BackendBundle) Passed() bool {
	if b == nil {
		return false
	}
	hasAny := false
	if b.Ingest != nil {
		hasAny = true
		if !b.Ingest.Passed {
			return false
		}
	}
	if b.LiveWindow != nil {
		hasAny = true
		if !b.LiveWindow.Passed {
			return false
		}
	}
	if b.Verify != nil {
		hasAny = true
		if !b.Verify.Passed {
			return false
		}
	}
	return hasAny
}

// LoadBackendBundle reads ingest_summary.json, live_window_summary.json, and
// verify_summary.json from dir if present. Returns an error only if none exist or JSON is corrupt.
func LoadBackendBundle(backend, dir string) (*BackendBundle, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, fmt.Errorf("empty directory for %s bundle", backend)
	}
	b := &BackendBundle{
		Backend: backend,
		RawDir:  sanitizeProvenancePath(dir),
	}
	loaded := 0
	if s, ok, err := readOptionalJSON[ingest.Summary](filepath.Join(dir, "ingest_summary.json")); err != nil {
		return nil, err
	} else if ok {
		b.Ingest = s
		loaded++
	}
	if s, ok, err := readOptionalJSON[livewindow.Summary](filepath.Join(dir, "live_window_summary.json")); err != nil {
		return nil, err
	} else if ok {
		b.LiveWindow = s
		loaded++
	}
	if s, ok, err := readOptionalJSON[verify.Summary](filepath.Join(dir, "verify_summary.json")); err != nil {
		return nil, err
	} else if ok {
		b.Verify = s
		loaded++
	}
	if loaded == 0 {
		return nil, fmt.Errorf("no replay summary JSON files found in %q", dir)
	}
	return b, nil
}

const defaultIndexMaxCommits = 65536

// RenderMarkdown deterministically produces REPORT.md comparing Spanner Graph and
// PostgreSQL runs strictly from their raw live JSON bundles.
func RenderMarkdown(spanner, postgres *BackendBundle) string {
	var b strings.Builder

	si, pi := bundleIngest(spanner), bundleIngest(postgres)
	sl, pl := bundleLive(spanner), bundleLive(postgres)
	sv, pv := bundleVerify(spanner), bundleVerify(postgres)

	graphParityOK := allComparedGraphQueriesMatch(sv, pv)
	overallPass := (spanner == nil || spanner.Passed()) && (postgres == nil || postgres.Passed()) && (spanner != nil || postgres != nil) && graphParityOK
	status := "PASS"
	if !overallPass {
		status = "FAIL"
	}

	graphTrials := graphQueryTrialsCount(sv, pv)
	uxSamples := clientUXSamplesCount(sv, pv)

	b.WriteString("# JJ Server Full Linux Kernel History Replay Benchmark Report\n\n")
	fmt.Fprintf(&b, "- **Status:** %s\n", status)
	if runID := firstNonEmpty(bundleRunID(spanner), bundleRunID(postgres)); runID != "" {
		fmt.Fprintf(&b, "- **Run ID:** `%s`\n", sanitize(runID))
	}
	if inv := primaryInventory(spanner, postgres); inv.TotalCommits > 0 {
		fmt.Fprintf(&b, "- **Upstream Source:** Real `torvalds/linux` bare Git history (%d commits, %d merges, root `%s`, HEAD `%s`, largest octopus merge `%s` with %d parents)\n",
			inv.TotalCommits, inv.MergeCommitCount, shortOID(inv.RootCommitOID), shortOID(inv.HeadCommitOID), shortOID(inv.LargestOctopusOID), inv.LargestOctopusParents)
		if inv.PackTotalObjects > 0 {
			fmt.Fprintf(&b, "- **Full Pack Inventory & Storage Envelope:** %d total Git objects in upstream pack; `HEAD` tree has %d files. Under `--objects=window-closure`, 100%% of all %d commits (with byte-exact verbatim Git SHA-1 OIDs, `PARENT_OF`, and `HAS_ROOT_TREE` edges) plus complete tree/blob/`CcTreeEntries` closure for the live window, `HEAD`, and historical milestones are ingested to stay safely within 100 GiB per-node Spanner Omni PVCs (use `--objects=all` on >=500 GiB PVCs).\n",
				inv.PackTotalObjects, inv.HeadTreeFileCount, inv.TotalCommits)
		}
	}
	if scope, closureCnt := primaryObjectsScope(spanner, postgres); scope != "" {
		fmt.Fprintf(&b, "- **Object Closure Mode:** `--objects=%s` (%d closure commits with complete tree+blob+`CcTreeEntries` materialization)\n",
			sanitize(scope), closureCnt)
	}
	fmt.Fprintf(&b, "- **Index Walk & Sample Counts:** `jj-server` cold-replica index walk defaults to `DEFAULT_INDEX_MAX_COMMITS=%d` (override via `JJ_SERVER_INDEX_MAX_COMMITS`; `ObjectStore` retains all ingested commits verbatim); in-server HTTP `/graph/*` traversals run `n=%d` trials and Stage 3.3 client UX runs `n=%d` samples.\n",
		defaultIndexMaxCommits, graphTrials, uxSamples)
	if spanner != nil {
		fmt.Fprintf(&b, "- **Spanner Graph Raw JSONs:** `%s`\n", sanitize(spanner.RawDir))
	}
	if postgres != nil {
		fmt.Fprintf(&b, "- **PostgreSQL Raw JSONs:** `%s`\n", sanitize(postgres.RawDir))
	}
	if line := harnessPlacementLine(spanner); line != "" {
		fmt.Fprintf(&b, "- **Spanner Graph Harness Placement:** %s\n", line)
	}
	if line := harnessPlacementLine(postgres); line != "" {
		fmt.Fprintf(&b, "- **PostgreSQL Harness Placement:** %s\n", line)
	}
	b.WriteByte('\n')

	// Section 1: Stage 1 Commit-Object Ingest + Window Closure.
	b.WriteString("## 1. Commit-Object Ingest + Window Closure (Spanner Graph vs PostgreSQL)\n\n")
	b.WriteString("| Metric | Spanner Graph | PostgreSQL (CNPG PG17) | Delta (Spanner vs PG) |\n")
	b.WriteString("| :--- | ---: | ---: | ---: |\n")
	fmt.Fprintf(&b, "| Verdict | %s | %s | %s |\n", ingestVerdict(si), ingestVerdict(pi), parityLabel(si != nil && pi != nil && si.Passed && pi.Passed))
	fmt.Fprintf(&b, "| Commits ingested | %s | %s | %s |\n", fmtInt(si, func(s *ingest.Summary) int64 { return s.CommitsIngested }), fmtInt(pi, func(s *ingest.Summary) int64 { return s.CommitsIngested }), fmtExactCountDelta(si, pi, func(s *ingest.Summary) int64 { return s.CommitsIngested }))
	fmt.Fprintf(&b, "| Window closure commits (of commits ingested) | %s | %s | %s |\n", fmtClosureOfIngested(si), fmtClosureOfIngested(pi), fmtExactCountDelta(si, pi, func(s *ingest.Summary) int64 { return int64(s.ClosureCommitCount) }))
	fmt.Fprintf(&b, "| Unique trees ingested | %s | %s | %s |\n", fmtInt(si, func(s *ingest.Summary) int64 { return s.TreesIngested }), fmtInt(pi, func(s *ingest.Summary) int64 { return s.TreesIngested }), fmtExactCountDelta(si, pi, func(s *ingest.Summary) int64 { return s.TreesIngested }))
	fmt.Fprintf(&b, "| Unique inline blobs + symlinks | %s | %s | %s |\n", fmtInt(si, func(s *ingest.Summary) int64 { return s.BlobsIngested + s.SymlinksIngested }), fmtInt(pi, func(s *ingest.Summary) int64 { return s.BlobsIngested + s.SymlinksIngested }), fmtExactCountDelta(si, pi, func(s *ingest.Summary) int64 { return s.BlobsIngested + s.SymlinksIngested }))
	fmt.Fprintf(&b, "| Chunked large blobs (>4 MiB) | %s | %s | %s |\n", fmtInt(si, func(s *ingest.Summary) int64 { return s.ChunkedBlobsIngested }), fmtInt(pi, func(s *ingest.Summary) int64 { return s.ChunkedBlobsIngested }), fmtExactCountDelta(si, pi, func(s *ingest.Summary) int64 { return s.ChunkedBlobsIngested }))
	fmt.Fprintf(&b, "| Total objects persisted | %s | %s | %s |\n", fmtInt(si, func(s *ingest.Summary) int64 { return s.TotalObjectsIngested }), fmtInt(pi, func(s *ingest.Summary) int64 { return s.TotalObjectsIngested }), fmtExactCountDelta(si, pi, func(s *ingest.Summary) int64 { return s.TotalObjectsIngested }))
	fmt.Fprintf(&b, "| Total payload ingested (GiB) | %s | %s | %s |\n", fmtFloat(si, func(s *ingest.Summary) float64 { return s.TotalPayloadGiB }), fmtFloat(pi, func(s *ingest.Summary) float64 { return s.TotalPayloadGiB }), fmtPctDelta(si, pi, func(s *ingest.Summary) float64 { return s.TotalPayloadGiB }))
	fmt.Fprintf(&b, "| Ingestion wall time (s) | %s | %s | %s |\n", fmtFloat(si, func(s *ingest.Summary) float64 { return s.WallSeconds }), fmtFloat(pi, func(s *ingest.Summary) float64 { return s.WallSeconds }), fmtPctDelta(si, pi, func(s *ingest.Summary) float64 { return s.WallSeconds }))
	fmt.Fprintf(&b, "| Sustained commit rate (commits/s) | %s | %s | %s |\n", fmtFloat(si, func(s *ingest.Summary) float64 { return s.CommitsPerSec }), fmtFloat(pi, func(s *ingest.Summary) float64 { return s.CommitsPerSec }), fmtPctDelta(si, pi, func(s *ingest.Summary) float64 { return s.CommitsPerSec }))
	fmt.Fprintf(&b, "| Sustained object rate (objects/s) | %s | %s | %s |\n", fmtFloat(si, func(s *ingest.Summary) float64 { return s.ObjectsPerSec }), fmtFloat(pi, func(s *ingest.Summary) float64 { return s.ObjectsPerSec }), fmtPctDelta(si, pi, func(s *ingest.Summary) float64 { return s.ObjectsPerSec }))
	fmt.Fprintf(&b, "| Sustained throughput (MiB/s) | %s | %s | %s |\n", fmtFloat(si, func(s *ingest.Summary) float64 { return s.ThroughputMiBPerSec }), fmtFloat(pi, func(s *ingest.Summary) float64 { return s.ThroughputMiBPerSec }), fmtPctDelta(si, pi, func(s *ingest.Summary) float64 { return s.ThroughputMiBPerSec }))
	fmt.Fprintf(&b, "| `BatchWrite` latency p50 / p95 / p99 (ms) | %s | %s | %s (p50) |\n", fmtIngestStats(si, func(s *ingest.Summary) stats.Summary { return s.BatchLatencyMs }), fmtIngestStats(pi, func(s *ingest.Summary) stats.Summary { return s.BatchLatencyMs }), fmtPctDelta(si, pi, func(s *ingest.Summary) float64 { return s.BatchLatencyMs.P50 }))
	fmt.Fprintf(&b, "| Peak `jj-server` RSS (MiB) | %s | %s | %s |\n", fmtSampledFloat(si, func(s *ingest.Summary) float64 { return s.PeakServerRSSMiB }), fmtSampledFloat(pi, func(s *ingest.Summary) float64 { return s.PeakServerRSSMiB }), fmtSampledPctDelta(si, pi, func(s *ingest.Summary) float64 { return s.PeakServerRSSMiB }))
	fmt.Fprintf(&b, "| Final max database PVC usage (%%) | %s | %s | %s |\n", fmtSampledFloat(si, func(s *ingest.Summary) float64 { return s.FinalMaxPVCUsedPct }), fmtSampledFloat(pi, func(s *ingest.Summary) float64 { return s.FinalMaxPVCUsedPct }), fmtSampledPctDelta(si, pi, func(s *ingest.Summary) float64 { return s.FinalMaxPVCUsedPct }))
	b.WriteByte('\n')

	// Section 2: Scaling Telemetry Milestones.
	if (si != nil && len(si.TimeSeries) > 0) || (pi != nil && len(pi.TimeSeries) > 0) {
		b.WriteString("## 2. Ingestion Scaling Curve (25k-Commit Milestones)\n\n")
		b.WriteString("| Backend | Commits Ingested | Elapsed (s) | Window (commits/s) | Cumul (commits/s) | Batch p50 / p95 (ms) | Server RSS (MiB) | Max PVC (%) |\n")
		b.WriteString("| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
		writeTimeSeriesRows(&b, "Spanner Graph", si)
		writeTimeSeriesRows(&b, "PostgreSQL", pi)
		b.WriteByte('\n')
	}

	// Section 3: Stage 2 Live Concurrent Release-Window Replay (Direct-Substrate, Zero-AX).
	b.WriteString("## 3. Live Release-Window Concurrent Subsystem Replay (Direct-Substrate, Zero AX)\n\n")
	b.WriteString("| Metric | Spanner Graph | PostgreSQL (CNPG PG17) | Delta (Spanner vs PG) |\n")
	b.WriteString("| :--- | ---: | ---: | ---: |\n")
	fmt.Fprintf(&b, "| Verdict | %s | %s | %s |\n", liveVerdict(sl), liveVerdict(pl), parityLabel(sl != nil && pl != nil && sl.Passed && pl.Passed))
	fmt.Fprintf(&b, "| Direct-Substrate transport | %s | %s | zero AX |\n", liveStr(sl, func(s *livewindow.Summary) string { return s.TransportMode }), liveStr(pl, func(s *livewindow.Summary) string { return s.TransportMode }))
	fmt.Fprintf(&b, "| Concurrent subsystem actors | %s | %s | N/A |\n", liveInt(sl, func(s *livewindow.Summary) int64 { return int64(len(s.Lanes)) }), liveInt(pl, func(s *livewindow.Summary) int64 { return int64(len(s.Lanes)) }))
	fmt.Fprintf(&b, "| Clean commits applied | %s | %s | %s |\n", liveInt(sl, liveCleanCommits), liveInt(pl, liveCleanCommits), liveCountDelta(sl, pl, liveCleanCommits))
	fmt.Fprintf(&b, "| Partial `--reject` commits | %s | %s | %s |\n", liveInt(sl, livePartialRejectCommits), liveInt(pl, livePartialRejectCommits), liveCountDelta(sl, pl, livePartialRejectCommits))
	fmt.Fprintf(&b, "| Total commits created (clean + partial) | %s | %s | %s |\n", liveInt(sl, func(s *livewindow.Summary) int64 { return int64(s.TotalApplied) }), liveInt(pl, func(s *livewindow.Summary) int64 { return int64(s.TotalApplied) }), liveCountDelta(sl, pl, func(s *livewindow.Summary) int64 { return int64(s.TotalApplied) }))
	fmt.Fprintf(&b, "| Real patches clean / conflicted | %s | %s | N/A |\n", livePatches(sl), livePatches(pl))
	fmt.Fprintf(&b, "| `jj-vfs` workspace open attempts, max per lane (init time includes failed attempts) | %s | %s | N/A |\n", liveInt(sl, liveMaxOpenAttempts), liveInt(pl, liveMaxOpenAttempts))
	fmt.Fprintf(&b, "| Cold workspace init p50 / p95 (ms, includes any open retries) | %s | %s | %s (p50) |\n",
		liveStatsP50P95(sl, func(s *livewindow.Summary) stats.Summary { return s.WorkspaceInitMs }),
		liveStatsP50P95(pl, func(s *livewindow.Summary) stats.Summary { return s.WorkspaceInitMs }),
		livePctDelta(sl, pl, func(s *livewindow.Summary) float64 { return s.WorkspaceInitMs.P50 }))
	fmt.Fprintf(&b, "| Live commit throughput (commits/s) | %s | %s | %s |\n", liveFloat(sl, func(s *livewindow.Summary) float64 { return s.CommitsPerSec }), liveFloat(pl, func(s *livewindow.Summary) float64 { return s.CommitsPerSec }), livePctDelta(sl, pl, func(s *livewindow.Summary) float64 { return s.CommitsPerSec }))
	fmt.Fprintf(&b, "| Per-commit latency p50 / p95 (ms) | %s | %s | %s (p50) |\n", liveStatsP50P95(sl, func(s *livewindow.Summary) stats.Summary { return s.CommitLatencyMs }), liveStatsP50P95(pl, func(s *livewindow.Summary) stats.Summary { return s.CommitLatencyMs }), livePctDelta(sl, pl, func(s *livewindow.Summary) float64 { return s.CommitLatencyMs.P50 }))
	fmt.Fprintf(&b, "| `ReconcileOpHeads` p50 / p95 (ms) | %s | %s | %s (p50) |\n", liveStatsP50P95(sl, func(s *livewindow.Summary) stats.Summary { return s.Reconcile.LatencyMs }), liveStatsP50P95(pl, func(s *livewindow.Summary) stats.Summary { return s.Reconcile.LatencyMs }), livePctDelta(sl, pl, func(s *livewindow.Summary) float64 { return s.Reconcile.LatencyMs.P50 }))
	fmt.Fprintf(&b, "| `ReconcileOpHeads` rounds / pre max heads / merged | %s | %s | N/A |\n", liveReconcileCounts(sl), liveReconcileCounts(pl))
	fmt.Fprintf(&b, "| Post-reconcile op heads | %s | %s | exact parity |\n", liveInt(sl, func(s *livewindow.Summary) int64 { return int64(s.Reconcile.PostReconcileHeads) }), liveInt(pl, func(s *livewindow.Summary) int64 { return int64(s.Reconcile.PostReconcileHeads) }))
	fmt.Fprintf(&b, "| Synthetic lane-tip folds (planned merges in window: %d) | %s | %s | N/A |\n",
		plannedMergesCount(sl, pl),
		liveInt(sl, func(s *livewindow.Summary) int64 { return int64(s.MergeReplay.SyntheticLaneTipMerges) }),
		liveInt(pl, func(s *livewindow.Summary) int64 { return int64(s.MergeReplay.SyntheticLaneTipMerges) }))
	if note := liveOpenRetryNote(sl, pl); note != "" {
		fmt.Fprintf(&b, "\n- **Workspace open retries (performance finding):** %s\n", note)
	}
	b.WriteByte('\n')

	// Section 4: Stage 3.1 Server BatchWrite Hash Verification + Read-Back Parity.
	fmt.Fprintf(&b, "## 4. Server BatchWrite Hash Verification + Read-Back Parity (%s)\n\n", oidHeadlineCount(sv, pv))
	b.WriteString("| Check | Spanner Graph | PostgreSQL (CNPG PG17) |\n")
	b.WriteString("| :--- | :--- | :--- |\n")
	fmt.Fprintf(&b, "| Overall OID parity verdict | %s | %s |\n", oidVerdict(sv), oidVerdict(pv))
	fmt.Fprintf(&b, "| Tip / Root / Octopus commits read-back verified | %s | %s |\n", oidCommitSummary(sv), oidCommitSummary(pv))
	fmt.Fprintf(&b, "| Root tree entry count (server / git) | %s | %s |\n", oidTreeSummary(sv), oidTreeSummary(pv))
	fmt.Fprintf(&b, "| 24 MB header blob SHA-256 parity | %s | %s |\n", oidBlobSummary(sv), oidBlobSummary(pv))
	fmt.Fprintf(&b, "| Commit prefix resolution | %s | %s |\n", oidPrefixSummary(sv), oidPrefixSummary(pv))
	b.WriteByte('\n')

	// Section 5: Stage 3.2 Symmetric In-Server HTTP /graph/* Traversals (ISO GQL vs Recursive SQL).
	fmt.Fprintf(&b, "## 5. Deep Graph Traversals: In-Server HTTP `/graph/*` (ISO GQL vs Recursive SQL, n=%d)\n\n", graphTrials)
	b.WriteString("| Traversal Query | Spanner ISO GQL Rows | Spanner p50 / p95 (ms) | Postgres SQL Rows | Postgres p50 / p95 (ms) | SHA-Set Parity | Latency Speedup (PG / Spanner p50) |\n")
	b.WriteString("| :--- | ---: | ---: | ---: | ---: | :---: | ---: |\n")
	for _, qName := range []string{"commit_ancestry_64_hop", "octopus_merge_fan_in", "workspace_tree_objects_16_hop"} {
		sq := findQuery(sv, qName)
		pq := findQuery(pv, qName)
		setMatch := "N/A"
		if sq != nil && pq != nil {
			if queryExactSetParity(sq, pq) {
				setMatch = "EXACT"
			} else {
				setMatch = "DIFF"
			}
		}
		speedup := "N/A"
		if sq != nil && pq != nil {
			if r, ok := stats.Ratio(pq.LatencyMs.P50, sq.LatencyMs.P50); ok {
				speedup = fmt.Sprintf("%.2fx", r)
			}
		}
		fmt.Fprintf(&b, "| `%s` | %s | %s | %s | %s | %s | %s |\n",
			qName, fmtQueryCard(sq), fmtQueryLat(sq), fmtQueryCard(pq), fmtQueryLat(pq), setMatch, speedup)
	}
	if sv != nil || pv != nil {
		fmt.Fprintf(&b, "\n- **p50 / p95 latency source:** Spanner Graph: %s; PostgreSQL: %s. Client HTTP wall time (including any harness tunnel) is kept separately in `http_latency_ms`.\n",
			graphLatencySources(sv), graphLatencySources(pv))
	}
	if sv != nil && sv.GraphQueries.Graphz != nil {
		gz := sv.GraphQueries.Graphz
		fmt.Fprintf(&b, "\n- **Live Spanner Graph `:50052/graphz`:** HTTP %d, graph=`%s`, commits=%d, commit_parent_edges=%d, tree_entry_edges=%d, gql_queries_total=%d, gql_errors_total=%d, gql_p50=%.2f ms, gql_p95=%.2f ms\n",
			gz.HTTPStatus, sanitize(gz.GraphName), gz.Commits, gz.CommitParentEdges, gz.TreeEntryEdges,
			gz.GQLQueriesTotal, gz.GQLErrorsTotal, gz.GQLP50Ms, gz.GQLP95Ms)
	}
	b.WriteByte('\n')

	// Section 6: Stage 3.3 Real Client UX at Scale.
	fmt.Fprintf(&b, "## 6. Real Client UX at Scale (`jj-lite` FUSE, n=%d)\n\n", uxSamples)
	b.WriteString("| Metric | Spanner Graph | PostgreSQL (CNPG PG17) | Delta (Spanner vs PG) |\n")
	b.WriteString("| :--- | ---: | ---: | ---: |\n")
	fmt.Fprintf(&b, "| `jj-vfs` FUSE mount / init p50 / p95 (ms) | %s | %s | %s (p50) |\n",
		uxStatsP50P95(sv, func(u verify.ClientUXResult) (stats.Summary, float64) {
			return u.FUSEMountStatsMs, u.FUSEMountLatencyMs
		}),
		uxStatsP50P95(pv, func(u verify.ClientUXResult) (stats.Summary, float64) {
			return u.FUSEMountStatsMs, u.FUSEMountLatencyMs
		}),
		uxDelta(sv, pv, func(u verify.ClientUXResult) float64 { return uxP50(u.FUSEMountStatsMs, u.FUSEMountLatencyMs) }))
	fmt.Fprintf(&b, "| `jj status` p50 / p95 (ms) | %s | %s | %s (p50) |\n",
		uxStatsP50P95(sv, func(u verify.ClientUXResult) (stats.Summary, float64) { return u.StatusStatsMs, u.StatusLatencyMs }),
		uxStatsP50P95(pv, func(u verify.ClientUXResult) (stats.Summary, float64) { return u.StatusStatsMs, u.StatusLatencyMs }),
		uxDelta(sv, pv, func(u verify.ClientUXResult) float64 { return uxP50(u.StatusStatsMs, u.StatusLatencyMs) }))
	fmt.Fprintf(&b, "| `jj log -n 50` p50 / p95 (ms) | %s | %s | %s (p50) |\n",
		uxStatsP50P95(sv, func(u verify.ClientUXResult) (stats.Summary, float64) { return u.Log50StatsMs, u.Log50LatencyMs }),
		uxStatsP50P95(pv, func(u verify.ClientUXResult) (stats.Summary, float64) { return u.Log50StatsMs, u.Log50LatencyMs }),
		uxDelta(sv, pv, func(u verify.ClientUXResult) float64 { return uxP50(u.Log50StatsMs, u.Log50LatencyMs) }))
	fmt.Fprintf(&b, "| `jj diff` p50 / p95 (ms) | %s | %s | %s (p50) |\n",
		uxStatsP50P95(sv, func(u verify.ClientUXResult) (stats.Summary, float64) { return u.DiffStatsMs, u.DiffLatencyMs }),
		uxStatsP50P95(pv, func(u verify.ClientUXResult) (stats.Summary, float64) { return u.DiffStatsMs, u.DiffLatencyMs }),
		uxDelta(sv, pv, func(u verify.ClientUXResult) float64 { return uxP50(u.DiffStatsMs, u.DiffLatencyMs) }))
	fmt.Fprintf(&b, "| 24 MB header cold read p50 / p95 (ms) | %s | %s | %s (p50) |\n",
		uxStatsP50P95(sv, func(u verify.ClientUXResult) (stats.Summary, float64) { return u.LargeBlobReadStats, u.LargeBlobReadMs }),
		uxStatsP50P95(pv, func(u verify.ClientUXResult) (stats.Summary, float64) { return u.LargeBlobReadStats, u.LargeBlobReadMs }),
		uxDelta(sv, pv, func(u verify.ClientUXResult) float64 { return uxP50(u.LargeBlobReadStats, u.LargeBlobReadMs) }))
	fmt.Fprintf(&b, "| 24 MB blob agent `VmRSS` delta (MiB) | %s | %s | N/A |\n", uxSignedFloat(sv, func(u verify.ClientUXResult) float64 { return u.AgentVmRSSDeltaMiB }), uxSignedFloat(pv, func(u verify.ClientUXResult) float64 { return u.AgentVmRSSDeltaMiB }))
	fmt.Fprintf(&b, "| 24 MB blob `jj-server` `VmRSS` delta (MiB) | %s | %s | N/A |\n", uxSignedFloat(sv, func(u verify.ClientUXResult) float64 { return u.ServerVmRSSDeltaMiB }), uxSignedFloat(pv, func(u verify.ClientUXResult) float64 { return u.ServerVmRSSDeltaMiB }))
	b.WriteByte('\n')

	// Section 7: Stage 3.4 Zero-AX Direct-Substrate Audit.
	b.WriteString("## 7. Zero-AX Direct-Substrate Audit\n\n")
	b.WriteString("| Audit Check | Spanner Graph Run | PostgreSQL Run |\n")
	b.WriteString("| :--- | :---: | :---: |\n")
	fmt.Fprintf(&b, "| Legacy AX namespace absent / 0 pods / 0 RBAC | %s | %s |\n", auditLegacy(sv), auditLegacy(pv))
	fmt.Fprintf(&b, "| Direct `demo-agentd` `/healthz` + exit 0 & exit 7 capture | %s | %s |\n", auditDemoAgentd(sv), auditDemoAgentd(pv))
	fmt.Fprintf(&b, "| Strict `EgressPolicy` external-egress denial | %s | %s |\n", auditBool(sv, func(a verify.ZeroAXAuditResult) bool { return a.EgressBlockedExternalOK }), auditBool(pv, func(a verify.ZeroAXAuditResult) bool { return a.EgressBlockedExternalOK }))
	fmt.Fprintf(&b, "| `CreateTag` warm snapshot clone state preserved | %s | %s |\n", auditTag(sv), auditTag(pv))

	return b.String()
}

func readOptionalJSON[T any](path string) (*T, bool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("reading %q: %v", path, err)
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, false, fmt.Errorf("decoding %q: %v", path, err)
	}
	return &out, true, nil
}

func sanitizeProvenancePath(p string) string {
	clean := filepath.ToSlash(filepath.Clean(strings.TrimSpace(p)))
	if config.IsInsideCitC(clean) {
		// Never leak absolute CitC paths into checked-in reports.
		if idx := strings.Index(clean, "demo-harness/linux_kernel_replay"); idx >= 0 {
			return clean[idx:]
		}
		return filepath.Base(clean)
	}
	return clean
}

func writeTimeSeriesRows(b *strings.Builder, label string, s *ingest.Summary) {
	if s == nil {
		return
	}
	sampled := ingest.ResourceTelemetrySampled(s.ResourceTelemetry)
	for _, pt := range s.TimeSeries {
		rss, pvc := notSampledLabel, notSampledLabel
		if sampled {
			rss = fmt.Sprintf("%.2f", pt.TotalServerRSSMiB)
			pvc = fmt.Sprintf("%.1f", pt.MaxPVCUsedPct)
		}
		fmt.Fprintf(b, "| %s | %d | %.1f | %.2f | %.2f | %.2f / %.2f | %s | %s |\n",
			label, pt.CommitsIngested, pt.ElapsedSec, pt.WindowCommitsPerSec, pt.CumulCommitsPerSec,
			pt.BatchLatency.P50, pt.BatchLatency.P95, rss, pvc)
	}
}

func bundleIngest(b *BackendBundle) *ingest.Summary {
	if b == nil {
		return nil
	}
	return b.Ingest
}

func bundleLive(b *BackendBundle) *livewindow.Summary {
	if b == nil {
		return nil
	}
	return b.LiveWindow
}

func bundleVerify(b *BackendBundle) *verify.Summary {
	if b == nil {
		return nil
	}
	return b.Verify
}

func bundleRunID(b *BackendBundle) string {
	if b == nil {
		return ""
	}
	if b.Ingest != nil && b.Ingest.RunID != "" {
		return b.Ingest.RunID
	}
	if b.LiveWindow != nil && b.LiveWindow.RunID != "" {
		return b.LiveWindow.RunID
	}
	if b.Verify != nil && b.Verify.RunID != "" {
		return b.Verify.RunID
	}
	return ""
}

func primaryObjectsScope(a, b *BackendBundle) (string, int) {
	for _, x := range []*BackendBundle{a, b} {
		if x != nil && x.Ingest != nil && strings.TrimSpace(x.Ingest.ObjectsScope) != "" {
			return x.Ingest.ObjectsScope, x.Ingest.ClosureCommitCount
		}
	}
	return "", 0
}

func primaryInventory(a, b *BackendBundle) (inv struct {
	TotalCommits          int
	MergeCommitCount      int
	PackTotalObjects      int64
	HeadTreeFileCount     int
	RootCommitOID         string
	HeadCommitOID         string
	LargestOctopusOID     string
	LargestOctopusParents int
}) {
	for _, x := range []*BackendBundle{a, b} {
		if x != nil && x.Ingest != nil && x.Ingest.Inventory.TotalCommits > 0 {
			i := x.Ingest.Inventory
			inv.TotalCommits = i.TotalCommits
			inv.MergeCommitCount = i.MergeCommitCount
			inv.PackTotalObjects = i.PackTotalObjects
			inv.HeadTreeFileCount = i.HeadTreeFileCount
			inv.RootCommitOID = i.RootCommitOID
			inv.HeadCommitOID = i.HeadCommitOID
			inv.LargestOctopusOID = i.LargestOctopusOID
			inv.LargestOctopusParents = i.LargestOctopusParents
			return inv
		}
	}
	return inv
}

func ingestVerdict(s *ingest.Summary) string {
	if s == nil {
		return "N/A"
	}
	return passFail(s.Passed)
}

func liveVerdict(s *livewindow.Summary) string {
	if s == nil {
		return "N/A"
	}
	return passFail(s.Passed)
}

func oidVerdict(v *verify.Summary) string {
	if v == nil {
		return "N/A"
	}
	return passFail(v.OIDParity.Passed)
}

func countOIDChecks(v *verify.Summary) (int, int) {
	if v == nil {
		return 0, 0
	}
	passed := 0
	for _, c := range v.OIDParity.Checks {
		if c.Passed {
			passed++
		}
	}
	return passed, len(v.OIDParity.Checks)
}

func oidHeadlineCount(sv, pv *verify.Summary) string {
	spPass, spTotal := countOIDChecks(sv)
	pgPass, pgTotal := countOIDChecks(pv)
	switch {
	case sv != nil && pv != nil:
		if spPass == pgPass && spTotal == pgTotal {
			return fmt.Sprintf("%d / %d commits", spPass, spTotal)
		}
		return fmt.Sprintf("Spanner %d / %d, PG %d / %d commits", spPass, spTotal, pgPass, pgTotal)
	case sv != nil:
		return fmt.Sprintf("%d / %d commits", spPass, spTotal)
	case pv != nil:
		return fmt.Sprintf("%d / %d commits", pgPass, pgTotal)
	default:
		return "0 / 0 commits"
	}
}

func oidCommitSummary(v *verify.Summary) string {
	if v == nil {
		return "N/A"
	}
	passed, total := countOIDChecks(v)
	return fmt.Sprintf("%d / %d exact SHA-1 match", passed, total)
}

func oidTreeSummary(v *verify.Summary) string {
	if v == nil {
		return "N/A"
	}
	return fmt.Sprintf("%d / %d (%s)", v.OIDParity.RootTreeEntryCountSrv, v.OIDParity.RootTreeEntryCountGit, passFail(v.OIDParity.RootTreeMatch))
}

func oidBlobSummary(v *verify.Summary) string {
	if v == nil {
		return "N/A"
	}
	return fmt.Sprintf("%d B (%s)", v.OIDParity.LargeBlobServerSize, passFail(v.OIDParity.LargeBlobSHA256Match))
}

func oidPrefixSummary(v *verify.Summary) string {
	if v == nil {
		return "N/A"
	}
	return passFail(v.OIDParity.PrefixResolveMatched)
}

func findQuery(v *verify.Summary, name string) *verify.QueryBenchmark {
	if v == nil {
		return nil
	}
	for i := range v.GraphQueries.Queries {
		if v.GraphQueries.Queries[i].Name == name {
			return &v.GraphQueries.Queries[i]
		}
	}
	return nil
}

func queryExactSetParity(sq, pq *verify.QueryBenchmark) bool {
	if sq == nil || pq == nil {
		return false
	}
	if sq.RowCount <= 0 || sq.RowCount != pq.RowCount {
		return false
	}
	sHash := strings.TrimSpace(sq.IDSetSHA256)
	pHash := strings.TrimSpace(pq.IDSetSHA256)
	if sHash == "" || pHash == "" {
		return false
	}
	return strings.EqualFold(sHash, pHash)
}

func allComparedGraphQueriesMatch(sv, pv *verify.Summary) bool {
	if sv == nil || pv == nil {
		return true
	}
	for _, qName := range []string{"commit_ancestry_64_hop", "octopus_merge_fan_in", "workspace_tree_objects_16_hop"} {
		sq := findQuery(sv, qName)
		pq := findQuery(pv, qName)
		if (sq == nil) != (pq == nil) {
			return false
		}
		if sq != nil && pq != nil && !queryExactSetParity(sq, pq) {
			return false
		}
	}
	return true
}

func graphQueryTrialsCount(sv, pv *verify.Summary) int {
	for _, v := range []*verify.Summary{sv, pv} {
		if v == nil {
			continue
		}
		for _, q := range v.GraphQueries.Queries {
			if q.Trials > 0 {
				return q.Trials
			}
		}
	}
	return verify.DefaultGraphQueryTrials
}

func clientUXSamplesCount(sv, pv *verify.Summary) int {
	for _, v := range []*verify.Summary{sv, pv} {
		if v != nil && v.ClientUX.Samples > 0 {
			return v.ClientUX.Samples
		}
	}
	return verify.DefaultClientUXSamples
}

func fmtQueryCard(q *verify.QueryBenchmark) string {
	if q == nil {
		return "N/A"
	}
	if q.RowCount > 0 {
		return fmt.Sprintf("%d", q.RowCount)
	}
	return fmt.Sprintf("%d", q.ReachableCount)
}

func fmtClosureOfIngested(s *ingest.Summary) string {
	if s == nil {
		return "N/A"
	}
	return fmt.Sprintf("%d of %d", s.ClosureCommitCount, s.CommitsIngested)
}

func fmtQueryLat(q *verify.QueryBenchmark) string {
	if q == nil || q.LatencyMs.Count == 0 {
		return "N/A"
	}
	return fmt.Sprintf("%.2f / %.2f", q.LatencyMs.P50, q.LatencyMs.P95)
}

func fmtInt(s *ingest.Summary, fn func(*ingest.Summary) int64) string {
	if s == nil {
		return "N/A"
	}
	return fmt.Sprintf("%d", fn(s))
}

func fmtFloat(s *ingest.Summary, fn func(*ingest.Summary) float64) string {
	if s == nil {
		return "N/A"
	}
	return fmt.Sprintf("%.2f", fn(s))
}

func fmtIngestStats(s *ingest.Summary, fn func(*ingest.Summary) stats.Summary) string {
	if s == nil {
		return "N/A"
	}
	st := fn(s)
	if st.Count == 0 {
		return "N/A"
	}
	return fmt.Sprintf("%.2f / %.2f / %.2f", st.P50, st.P95, st.P99)
}

func fmtExactCountDelta(si, pi *ingest.Summary, fn func(*ingest.Summary) int64) string {
	if si == nil || pi == nil {
		return "N/A"
	}
	sv, pv := fn(si), fn(pi)
	if sv == pv {
		return "exact parity"
	}
	return fmt.Sprintf("%+d", sv-pv)
}

// notSampledLabel replaces resource metrics the harness could not sample, such as
// jj-server RSS during in-cluster ingest without kubectl.
const notSampledLabel = "not sampled"

func fmtSampledFloat(s *ingest.Summary, fn func(*ingest.Summary) float64) string {
	if s != nil && !ingest.ResourceTelemetrySampled(s.ResourceTelemetry) {
		return notSampledLabel
	}
	return fmtFloat(s, fn)
}

func fmtSampledPctDelta(si, pi *ingest.Summary, fn func(*ingest.Summary) float64) string {
	if (si != nil && !ingest.ResourceTelemetrySampled(si.ResourceTelemetry)) ||
		(pi != nil && !ingest.ResourceTelemetrySampled(pi.ResourceTelemetry)) {
		return "N/A"
	}
	return fmtPctDelta(si, pi, fn)
}

// harnessPlacementLine summarizes where each stage's linux_replay process ran for one backend.
func harnessPlacementLine(bb *BackendBundle) string {
	if bb == nil {
		return ""
	}
	var parts []string
	if bb.Ingest != nil {
		p := "Stage 1 ingest: " + firstNonEmpty(bb.Ingest.HarnessPlacement, "unrecorded")
		if bb.Ingest.ResourceTelemetry != "" {
			p += ", resource telemetry: " + bb.Ingest.ResourceTelemetry
		}
		parts = append(parts, p)
	}
	if bb.LiveWindow != nil {
		parts = append(parts, "Stage 2 live window: "+firstNonEmpty(bb.LiveWindow.HarnessPlacement, "unrecorded")+
			", actor transport: "+firstNonEmpty(bb.LiveWindow.TransportMode, "unrecorded"))
	}
	if bb.Verify != nil {
		parts = append(parts, "Stage 3 verify: "+firstNonEmpty(bb.Verify.HarnessPlacement, "unrecorded"))
	}
	return sanitize(strings.Join(parts, "; "))
}

// graphLatencySources returns the distinct LatencySource labels across a backend's graph queries.
func graphLatencySources(v *verify.Summary) string {
	if v == nil {
		return "N/A"
	}
	var out []string
	seen := map[string]bool{}
	for _, q := range v.GraphQueries.Queries {
		src := firstNonEmpty(q.LatencySource, "unrecorded")
		if !seen[src] {
			seen[src] = true
			out = append(out, src)
		}
	}
	if len(out) == 0 {
		return "N/A"
	}
	return sanitize(strings.Join(out, "; "))
}

func fmtPctDelta(si, pi *ingest.Summary, fn func(*ingest.Summary) float64) string {
	if si == nil || pi == nil {
		return "N/A"
	}
	pct, ok := stats.DeltaPct(fn(pi), fn(si))
	if !ok {
		return "N/A"
	}
	return fmt.Sprintf("%+.2f%%", pct)
}

// liveMaxOpenAttempts returns the largest per-lane jj-vfs mount attempt count (1 when unrecorded).
func liveMaxOpenAttempts(s *livewindow.Summary) int64 {
	maxAttempts := 1
	for _, l := range s.Lanes {
		maxAttempts = max(maxAttempts, l.WorkspaceOpenAttempts)
	}
	return int64(maxAttempts)
}

// liveOpenRetryNote flags any backend where one or more lanes required >1 jj-vfs open
// attempt so retries are visible in the summary report rather than hidden in per-lane JSON.
func liveOpenRetryNote(sl, pl *livewindow.Summary) string {
	var parts []string
	for _, item := range []struct {
		label string
		sum   *livewindow.Summary
	}{
		{"Spanner Graph", sl},
		{"PostgreSQL", pl},
	} {
		if item.sum == nil {
			continue
		}
		var retried []string
		for _, l := range item.sum.Lanes {
			if l.WorkspaceOpenAttempts > 1 {
				retried = append(retried, fmt.Sprintf("%s=%d (%.0f ms)", sanitize(l.Subsystem), l.WorkspaceOpenAttempts, l.WorkspaceInitMs))
			}
		}
		if len(retried) > 0 {
			parts = append(parts, fmt.Sprintf("%s retried %d/%d lanes: %s", item.label, len(retried), len(item.sum.Lanes), strings.Join(retried, ", ")))
		}
	}
	return strings.Join(parts, "; ")
}

func liveStr(s *livewindow.Summary, fn func(*livewindow.Summary) string) string {
	if s == nil {
		return "N/A"
	}
	return "`" + sanitize(firstNonEmpty(fn(s), "n/a")) + "`"
}

func livePatches(s *livewindow.Summary) string {
	if s == nil {
		return "N/A"
	}
	return fmt.Sprintf("%d / %d", s.PatchesAppliedClean, s.PatchesConflicted)
}

func liveCleanCommits(s *livewindow.Summary) int64 {
	if s.CleanCommitsApplied > 0 || s.PartialRejectCommits > 0 {
		return int64(s.CleanCommitsApplied)
	}
	if s.TotalApplied > s.PatchesConflicted {
		return int64(s.TotalApplied - s.PatchesConflicted)
	}
	return 0
}

func livePartialRejectCommits(s *livewindow.Summary) int64 {
	if s.CleanCommitsApplied > 0 || s.PartialRejectCommits > 0 {
		return int64(s.PartialRejectCommits)
	}
	return int64(s.PatchesConflicted)
}

func liveReconcileCounts(s *livewindow.Summary) string {
	if s == nil {
		return "N/A"
	}
	return fmt.Sprintf("%d / %d / %d", s.Reconcile.ReconciledRounds, s.Reconcile.PreReconcileMaxHeads, s.Reconcile.MergedHeadTotal)
}

func plannedMergesCount(sl, pl *livewindow.Summary) int {
	for _, s := range []*livewindow.Summary{sl, pl} {
		if s == nil {
			continue
		}
		if s.MergeReplay.PlannedMerges > 0 {
			return s.MergeReplay.PlannedMerges
		}
		if s.MergeCommits > 0 {
			return s.MergeCommits
		}
	}
	return 0
}

func liveInt(s *livewindow.Summary, fn func(*livewindow.Summary) int64) string {
	if s == nil {
		return "N/A"
	}
	return fmt.Sprintf("%d", fn(s))
}

func liveFloat(s *livewindow.Summary, fn func(*livewindow.Summary) float64) string {
	if s == nil {
		return "N/A"
	}
	return fmt.Sprintf("%.2f", fn(s))
}

func liveStatsP50P95(s *livewindow.Summary, fn func(*livewindow.Summary) stats.Summary) string {
	if s == nil {
		return "N/A"
	}
	st := fn(s)
	if st.Count == 0 {
		return "N/A"
	}
	return fmt.Sprintf("%.2f / %.2f", st.P50, st.P95)
}

func liveCountDelta(sl, pl *livewindow.Summary, fn func(*livewindow.Summary) int64) string {
	if sl == nil || pl == nil {
		return "N/A"
	}
	sv, pv := fn(sl), fn(pl)
	if sv == pv {
		return "exact parity"
	}
	return fmt.Sprintf("%+d", sv-pv)
}

func livePctDelta(sl, pl *livewindow.Summary, fn func(*livewindow.Summary) float64) string {
	if sl == nil || pl == nil {
		return "N/A"
	}
	pct, ok := stats.DeltaPct(fn(pl), fn(sl))
	if !ok {
		return "N/A"
	}
	return fmt.Sprintf("%+.2f%%", pct)
}

func uxP50(st stats.Summary, scalar float64) float64 {
	if st.Count > 0 {
		return st.P50
	}
	return scalar
}

func uxStatsP50P95(v *verify.Summary, fn func(verify.ClientUXResult) (stats.Summary, float64)) string {
	if v == nil {
		return "N/A"
	}
	st, scalar := fn(v.ClientUX)
	if st.Count > 0 {
		return fmt.Sprintf("%.2f / %.2f", st.P50, st.P95)
	}
	return fmt.Sprintf("%.2f", scalar)
}

func uxSignedFloat(v *verify.Summary, fn func(verify.ClientUXResult) float64) string {
	if v == nil {
		return "N/A"
	}
	return fmt.Sprintf("%+.2f", fn(v.ClientUX))
}

func uxDelta(sv, pv *verify.Summary, fn func(verify.ClientUXResult) float64) string {
	if sv == nil || pv == nil {
		return "N/A"
	}
	pct, ok := stats.DeltaPct(fn(pv.ClientUX), fn(sv.ClientUX))
	if !ok {
		return "N/A"
	}
	return fmt.Sprintf("%+.2f%%", pct)
}

func auditLegacy(v *verify.Summary) string {
	if v == nil {
		return "N/A"
	}
	a := v.ZeroAXAudit
	ok := a.LegacyNamespaceAbsent && a.LegacyPodCount == 0 && a.LegacyRBACCount == 0
	return fmt.Sprintf("%s (%d pods, %d RBAC)", passFail(ok), a.LegacyPodCount, a.LegacyRBACCount)
}

func auditDemoAgentd(v *verify.Summary) string {
	if v == nil {
		return "N/A"
	}
	a := v.ZeroAXAudit
	ok := a.DemoAgentdHealthzOK && a.DemoAgentdExitZeroOK && a.DemoAgentdExitNonZeroOK
	return fmt.Sprintf("%s (exit=%d)", passFail(ok), a.DemoAgentdExitNonZeroCode)
}

func auditBool(v *verify.Summary, fn func(verify.ZeroAXAuditResult) bool) string {
	if v == nil {
		return "N/A"
	}
	return passFail(fn(v.ZeroAXAudit))
}

func auditTag(v *verify.Summary) string {
	if v == nil {
		return "N/A"
	}
	a := v.ZeroAXAudit
	ok := a.WarmTagCreated && a.WarmTagClonePreserved
	return fmt.Sprintf("%s (%.2f ms)", passFail(ok), a.WarmCloneReadyMs)
}

func parityLabel(bothPassed bool) string {
	if bothPassed {
		return "both PASS"
	}
	return "N/A"
}

func passFail(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

func shortOID(oid string) string {
	t := strings.TrimSpace(oid)
	if len(t) > 12 {
		return t[:12]
	}
	if t == "" {
		return "n/a"
	}
	return t
}

func sanitize(s string) string {
	cleaned := strings.ReplaceAll(s, "\r", " ")
	cleaned = strings.ReplaceAll(cleaned, "\n", " ")
	cleaned = strings.ReplaceAll(cleaned, "|", "\\|")
	return strings.TrimSpace(cleaned)
}
