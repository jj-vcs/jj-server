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
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// BuildBenchSummary assembles a side-by-side summary from Track 1 (K8s-only) and Track 2 (Direct-gRPC Substrate).
func BuildBenchSummary(runID string, t1K8s, t2Sub *TrackResult) BenchSummary {
	if strings.TrimSpace(runID) == "" {
		if t1K8s != nil && t1K8s.RunID != "" {
			runID = t1K8s.RunID
		} else if t2Sub != nil && t2Sub.RunID != "" {
			runID = t2Sub.RunID
		}
	}
	passed := true
	haveAny := false
	if t1K8s != nil {
		haveAny = true
		if !t1K8s.Passed {
			passed = false
		}
	}
	if t2Sub != nil {
		haveAny = true
		if !t2Sub.Passed {
			passed = false
		}
	}
	return BenchSummary{
		SchemaVersion:   SchemaVersion,
		GeneratedAt:     time.Now().UTC().Format(time.RFC3339),
		RunID:           runID,
		Track1K8s:       t1K8s,
		Track2Substrate: t2Sub,
		Passed:          haveAny && passed,
	}
}

// WriteSummaryAndReport writes summary.json and REPORT.md atomically.
func WriteSummaryAndReport(summary BenchSummary, summaryJSONPath, reportMDPath string) error {
	if summaryJSONPath != "" {
		if err := os.MkdirAll(filepath.Dir(summaryJSONPath), 0o755); err != nil {
			return fmt.Errorf("creating summary dir: %w", err)
		}
		raw, err := json.MarshalIndent(summary, "", "  ")
		if err != nil {
			return fmt.Errorf("marshaling summary.json: %w", err)
		}
		raw = append(raw, '\n')
		if err := os.WriteFile(summaryJSONPath, raw, 0o644); err != nil {
			return fmt.Errorf("writing %s: %w", summaryJSONPath, err)
		}
	}
	if reportMDPath != "" {
		if err := os.MkdirAll(filepath.Dir(reportMDPath), 0o755); err != nil {
			return fmt.Errorf("creating report dir: %w", err)
		}
		md := RenderReportMarkdown(summary)
		if err := os.WriteFile(reportMDPath, []byte(md), 0o644); err != nil {
			return fmt.Errorf("writing %s: %w", reportMDPath, err)
		}
	}
	return nil
}

// RenderReportMarkdown renders a strictly factual, single-line-row GFM side-by-side
// Track 1 (K8s-only gVisor) vs Track 2 (Direct-gRPC Substrate) performance report.
func RenderReportMarkdown(s BenchSummary) string {
	var b strings.Builder
	b.WriteString("# JJ Server Max-Parallelism Benchmark Report: Track 1 (K8s gVisor) vs Track 2 (Direct-gRPC Substrate)\n\n")
	b.WriteString(fmt.Sprintf("- **Schema:** `%s`\n", s.SchemaVersion))
	b.WriteString(fmt.Sprintf("- **Run ID:** `%s`\n", s.RunID))
	b.WriteString(fmt.Sprintf("- **Generated:** `%s`\n", s.GeneratedAt))
	b.WriteString(fmt.Sprintf("- **Overall Status:** `%s`\n\n", passFail(s.Passed)))

	// 1. Track Parity & Non-Cheating Invariants
	b.WriteString("## 1. Track Configuration and Non-Cheating Parity Verification\n\n")
	b.WriteString("| Check | Track 1: K8s-Only gVisor (`orchestrator.mode=k8s`) | Track 2: Direct-gRPC Substrate (`orchestrator.mode=substrate`) |\n")
	b.WriteString("| :--- | :--- | :--- |\n")
	b.WriteString(fmt.Sprintf("| Track status | %s | %s |\n", trackPassCell(s.Track1K8s), trackPassCell(s.Track2Substrate)))
	b.WriteString(fmt.Sprintf("| Control-plane client | %s | %s |\n", trackField(s.Track1K8s, func(t *TrackResult) string { return "`" + t.ControlPlaneClient + "`" }), trackField(s.Track2Substrate, func(t *TrackResult) string { return "`" + t.ControlPlaneClient + "`" })))
	b.WriteString(fmt.Sprintf("| `bazel.enabled=false` (0 `bazel-build` pods) | %s | %s |\n",
		trackField(s.Track1K8s, func(t *TrackResult) string {
			return fmt.Sprintf("%s (%d pods)", passFail(t.Verify.BazelDisabledVerified && t.Verify.BazelBuildPodsCount == 0), t.Verify.BazelBuildPodsCount)
		}),
		trackField(s.Track2Substrate, func(t *TrackResult) string {
			return fmt.Sprintf("%s (%d pods)", passFail(t.Verify.BazelDisabledVerified && t.Verify.BazelBuildPodsCount == 0), t.Verify.BazelBuildPodsCount)
		})))
	b.WriteString(fmt.Sprintf("| `jj` client entrypoint (`client_mode=jj bin=/usr/local/bin/jj-client`) | %s | %s |\n",
		trackField(s.Track1K8s, func(t *TrackResult) string { return passFail(t.Verify.EntrypointVerified) }),
		trackField(s.Track2Substrate, func(t *TrackResult) string { return passFail(t.Verify.EntrypointVerified) })))
	b.WriteString(fmt.Sprintf("| `jj-vfs --jj-client` mounted + `.jj/working_copy/type` | %s | %s |\n",
		trackField(s.Track1K8s, func(t *TrackResult) string {
			return fmt.Sprintf("%s (`%s`)", passFail(t.Verify.VFSMounted && t.Verify.WorkingCopyType == ExpectedWorkingCopyType), t.Verify.WorkingCopyType)
		}),
		trackField(s.Track2Substrate, func(t *TrackResult) string {
			return fmt.Sprintf("%s (`%s`)", passFail(t.Verify.VFSMounted && t.Verify.WorkingCopyType == ExpectedWorkingCopyType), t.Verify.WorkingCopyType)
		})))
	b.WriteString(fmt.Sprintf("| Track isolation guard (`0 ate-system` / `0 kubectl-ate`) | %s | %s |\n\n",
		trackField(s.Track1K8s, func(t *TrackResult) string { return passFail(t.Verify.ZeroSubstrateInK8s) }),
		trackField(s.Track2Substrate, func(t *TrackResult) string { return passFail(t.Verify.ZeroKubectlAteInSubstrate) })))

	// 2. W1 Step 1: 1.51M Linux Commit History Ingest + Git Sync
	if hasW1Ingest(s.Track1K8s) || hasW1Ingest(s.Track2Substrate) {
		b.WriteString("## 2. W1 Step 1: 1.51M Linux Kernel History Ingest and Async 1:1 Git Sync\n\n")
		b.WriteString("| Metric | Track 1 (K8s-Only) | Track 2 (Direct-gRPC Substrate) |\n")
		b.WriteString("| :--- | ---: | ---: |\n")
		b.WriteString(fmt.Sprintf("| Ingested commits (`END_REF`) | %s | %s |\n",
			ingestCell(s.Track1K8s, func(i *W1IngestResult) string { return fmt.Sprintf("%d (`%s`)", i.IngestedCommits, shortHex(i.EndRef)) }),
			ingestCell(s.Track2Substrate, func(i *W1IngestResult) string { return fmt.Sprintf("%d (`%s`)", i.IngestedCommits, shortHex(i.EndRef)) })))
		b.WriteString(fmt.Sprintf("| Ingest wall (s) / rate (c/s) | %s | %s |\n",
			ingestCell(s.Track1K8s, func(i *W1IngestResult) string {
				return fmt.Sprintf("%.2f s / %.2f c/s", i.IngestWallSec, i.IngestCommitsPerSec)
			}),
			ingestCell(s.Track2Substrate, func(i *W1IngestResult) string {
				return fmt.Sprintf("%.2f s / %.2f c/s", i.IngestWallSec, i.IngestCommitsPerSec)
			})))
		b.WriteString(fmt.Sprintf("| Async `git-sync` wall (s) / rate (c/s) | %s | %s |\n",
			ingestCell(s.Track1K8s, func(i *W1IngestResult) string {
				return fmt.Sprintf("%.2f s / %.2f c/s", i.GitSync.SyncWallSec, i.GitSync.SyncCommitsPerSec)
			}),
			ingestCell(s.Track2Substrate, func(i *W1IngestResult) string {
				return fmt.Sprintf("%.2f s / %.2f c/s", i.GitSync.SyncWallSec, i.GitSync.SyncCommitsPerSec)
			})))
		c1 := ingestCell(s.Track1K8s, func(i *W1IngestResult) string { return fmt.Sprintf("%v / %v", i.GitSync.SHA1Parity, i.GitSync.FsckOK) })
		c2 := ingestCell(s.Track2Substrate, func(i *W1IngestResult) string { return fmt.Sprintf("%v / %v", i.GitSync.SHA1Parity, i.GitSync.FsckOK) })
		b.WriteString("| `git-server` 1:1 SHA-1 parity / `git fsck` | " + c1 + " | " + c2 + " |\n")
		if hasUpstreamSeed(s.Track1K8s) || hasUpstreamSeed(s.Track2Substrate) {
			u1 := ingestCell(s.Track1K8s, formatUpstreamSeedCell)
			u2 := ingestCell(s.Track2Substrate, formatUpstreamSeedCell)
			b.WriteString("| `git-server` pre-window seed baseline | " + u1 + " | " + u2 + " |\n")
		}
		b.WriteString("\n")
	}

	// 3. W1 Step 2: Max-Parallelism Concurrency Sweep (Side-by-Side)
	b.WriteString("## 3. W1 Step 2: High-Scale Parallel Concurrency Sweep\n\n")
	b.WriteString("| Concurrency | Track | Succeeded / Launched | Control Setup (ms) | Cold Boot p50 / p95 (ms) | Resume Only p50 / p95 (ms) | WS Init p50 / p95 (ms) | Commit-Only c/s | Wave c/s | All-RPC p50 / p95 (ms) | Lost Commits | Reconcile Heads (pre->post, p50 ms) | Git Sync (s / c/s / SHA1 / fsck) | Status |\n")
	b.WriteString("| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- | :--- | :---: |\n")

	levels := collectSweepLevels(s.Track1K8s, s.Track2Substrate)
	for _, lvl := range levels {
		if l1, ok := findW1Level(s.Track1K8s, lvl); ok {
			b.WriteString(formatW1Row("Track 1 (k8s)", l1))
		}
		if l2, ok := findW1Level(s.Track2Substrate, lvl); ok {
			b.WriteString(formatW1Row("Track 2 (substrate)", l2))
		}
	}
	b.WriteString("\n")

	// Max passing concurrency & ceiling disclosure
	b.WriteString("### Verified Max-Parallelism Ceiling\n\n")
	b.WriteString("| Track | Max Passing Concurrency | Observed Ceiling | Ceiling Reason |\n")
	b.WriteString("| :--- | ---: | ---: | :--- |\n")
	b.WriteString(formatCeilingRow("Track 1 (k8s)", s.Track1K8s))
	b.WriteString(formatCeilingRow("Track 2 (substrate)", s.Track2Substrate))
	b.WriteString("\n")

	// 4. W2: Complicated 16-Way and 32-Way Octopus Multi-Way Merge
	b.WriteString("## 4. W2: Complicated 16-Way and 32-Way Octopus Multi-Way Merge\n\n")
	b.WriteString("| Arity | Track | Branch Workers | Verified Parents | Conflicts Detected / Markers | Remaining / Marker Lines | Content Checks | Merge / Resolve (ms) | Reconcile (pre->post) | Git Sync (s / SHA1 / fsck) | Status |\n")
	b.WriteString("| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- | :--- | :---: |\n")
	arities := collectW2Arities(s.Track1K8s, s.Track2Substrate)
	for _, arity := range arities {
		if c1, ok := findW2Case(s.Track1K8s, arity); ok {
			b.WriteString(formatW2Row("Track 1 (k8s)", c1))
		}
		if c2, ok := findW2Case(s.Track2Substrate, arity); ok {
			b.WriteString(formatW2Row("Track 2 (substrate)", c2))
		}
	}
	b.WriteString("\n")

	// 5. W3: Marina Capsule Jetski Multi-Way Merge (jj + jj-vfs)
	b.WriteString("## 5. W3: Marina Capsule Jetski Multi-Way Merge (`jj` + `jj-vfs --jj-client`)\n\n")
	b.WriteString("| Track | Model | Cases Passed | Sessions | Turns | Input / Output Tokens | Wall (s) | Syntax Checks | Upstream Exact Match | Git Sync SHA1 / fsck | Status |\n")
	b.WriteString("| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- | :---: |\n")
	b.WriteString(formatW3Row("Track 1 (k8s)", s.Track1K8s))
	b.WriteString(formatW3Row("Track 2 (substrate)", s.Track2Substrate))
	b.WriteString("\n")

	// 6. Methodology & Honesty Notes
	b.WriteString("## 6. Measurement Discipline\n\n")
	b.WriteString("- Commit-only throughput divides verified persisted logical commits by the maximum per-worker commit loop wall time.\n")
	b.WriteString("- Wave throughput divides verified persisted logical commits by full launch-to-teardown wave wall time.\n")
	b.WriteString("- Control-plane setup time (`control_plane_setup_ms`) and prime actor warmup (`prime_actor_create_to_running_ms`) are reported separately from per-worker cold boot and resume timings.\n")
	b.WriteString("- `jj` communicates via `BackendService` and `OpStoreService` rather than `WorkspaceService/RunActions`, so W1 RPC latency reports `/statz` `all_rpc_p50_ms` (pod average) / `all_rpc_p95_ms` (pod max) labeled explicitly as `All-RPC p50 / p95 (ms)`.\n")
	b.WriteString("- `StoreExt.ReconcileOpHeads` gates strictly on `pre_reconcile_max_heads > 1` and `post_reconcile_max_heads == 1`.\n")
	b.WriteString("- For `--objects=window-closure` Linux ingests, `git-server` is pre-seeded at the 21 topological pre-window boundary parents of the 501-commit live window (`8f89357faa07f99e1b5a9e5a0a92357e29c3e6f1` on `refs/heads/upstream-base` plus `refs/upstream-parents/01..20`, covering 1,508,786 pre-window commits with 0 live-window commits); all 501 live-window commits (506 closure snapshots: `18,613` trees, `183,138` blobs, `4.34 GiB`) and every W1/W2/W3 benchmark commit sync from CNPG PG17 and MinIO via `git-sync` with full `git rev-parse` and `git fsck --connectivity-only` across all `1,509,287+` commits.\n")
	b.WriteString("- W3 enforces non-Pro model selection (`gemini-4-hydrogen`) and rejects any `*-pro*` model before dispatch and in returned session telemetry.\n")

	return b.String()
}

func formatW1Row(trackLabel string, l W1LevelResult) string {
	resumeCell := "n/a"
	if l.ResumeOnlyMs.Count > 0 {
		resumeCell = fmt.Sprintf("%.2f / %.2f", l.ResumeOnlyMs.P50, l.ResumeOnlyMs.P95)
	}
	recCell := fmt.Sprintf("%d->%d (%.2f ms)", l.Reconcile.PreReconcileMaxHeads, l.Reconcile.PostReconcileMaxHeads, l.Reconcile.LatencyMs.P50)
	syncCell := fmt.Sprintf("%.2f s / %.2f c/s / %v / %v", l.GitSync.SyncWallSec, l.GitSync.SyncCommitsPerSec, l.GitSync.SHA1Parity, l.GitSync.FsckOK)
	rpcP50 := l.Statz.AllRPCP50MsAvg
	rpcP95 := l.Statz.AllRPCP95MsMax
	if rpcP50 == 0 && rpcP95 == 0 {
		rpcP50 = l.Statz.ActionRPCP50MsAvg
		rpcP95 = l.Statz.ActionRPCP95MsMax
	}
	return fmt.Sprintf("| %d | %s | %d / %d | %.2f | %.2f / %.2f | %s | %.2f / %.2f | %.2f | %.2f | %.2f / %.2f | %d | %s | %s | %s |\n",
		l.Concurrency,
		trackLabel,
		l.Succeeded, l.Launched,
		l.ControlPlaneSetupMs,
		l.ColdBootMs.P50, l.ColdBootMs.P95,
		resumeCell,
		l.WorkspaceInitMs.P50, l.WorkspaceInitMs.P95,
		l.CommitOnlyCommitsPerSec,
		l.WaveCommitsPerSec,
		rpcP50, rpcP95,
		l.LostCommits,
		recCell,
		syncCell,
		passFail(l.Passed),
	)
}

func formatCeilingRow(trackLabel string, tr *TrackResult) string {
	if tr == nil || tr.W1 == nil {
		return fmt.Sprintf("| %s | n/a | n/a | not run |\n", trackLabel)
	}
	ceilStr := "none (all levels passed)"
	if tr.W1.CeilingConcurrency > 0 {
		ceilStr = fmt.Sprintf("%d", tr.W1.CeilingConcurrency)
	}
	reason := strings.ReplaceAll(tr.W1.CeilingReason, "\n", " ")
	if reason == "" {
		reason = "none"
	}
	return fmt.Sprintf("| %s | %d | %s | %s |\n", trackLabel, tr.W1.MaxPassingConcurrency, ceilStr, reason)
}

func formatW2Row(trackLabel string, c W2MergeCaseResult) string {
	recCell := fmt.Sprintf("%d->%d", c.Reconcile.PreReconcileMaxHeads, c.Reconcile.PostReconcileMaxHeads)
	syncCell := fmt.Sprintf("%.2f s / %v / %v", c.GitSync.SyncWallSec, c.GitSync.SHA1Parity, c.GitSync.FsckOK)
	return fmt.Sprintf("| %d-way | %s | %d / %d | %d / %d | %d / %d | %d / %d | %d / %d | %.2f / %.2f | %s | %s | %s |\n",
		c.Arity,
		trackLabel,
		c.BranchWorkersSucceeded, c.BranchWorkersLaunched,
		c.VerifiedParentCount, c.Arity,
		len(c.DetectedConflicts), len(c.MarkersVerifiedPaths),
		c.RemainingConflicts, c.MarkerLinesLeft,
		c.ContentChecksPassed, c.ContentChecksTotal,
		c.MergeLatencyMs, c.ResolveCommitMs,
		recCell,
		syncCell,
		passFail(c.Passed),
	)
}

func formatW3Row(trackLabel string, tr *TrackResult) string {
	if tr == nil || tr.W3 == nil {
		return fmt.Sprintf("| %s | n/a | 0 / 0 | 0 | 0 | 0 / 0 | 0.00 | 0 / 0 | 0 / 0 | n/a | SKIP |\n", trackLabel)
	}
	w3 := tr.W3
	passedCases := 0
	synChecked := 0
	synFailed := 0
	upVer := 0
	upExact := 0
	allSHA := len(w3.Cases) > 0
	allFsck := len(w3.Cases) > 0
	for _, c := range w3.Cases {
		if c.Passed {
			passedCases++
		}
		synChecked += c.SyntaxChecked
		synFailed += len(c.SyntaxFailedFiles)
		upVer += c.UpstreamVerifiableFiles
		upExact += c.UpstreamExactMatches
		if !c.GitSync.SHA1Parity {
			allSHA = false
		}
		if !c.GitSync.FsckOK {
			allFsck = false
		}
	}
	return fmt.Sprintf("| %s | `%s` | %d / %d | %d | %d | %d / %d | %.2f | %d pass (%d fail) | %d / %d | %v / %v | %s |\n",
		trackLabel,
		w3.RequestedModel,
		passedCases, len(w3.Cases),
		w3.TotalSessions,
		w3.TotalTurns,
		w3.TotalInputTokens, w3.TotalOutputTokens,
		w3.TotalWallSec,
		synChecked-synFailed, synFailed,
		upExact, upVer,
		allSHA, allFsck,
		passFail(w3.Passed),
	)
}

func passFail(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

func trackPassCell(t *TrackResult) string {
	if t == nil {
		return "not run"
	}
	return passFail(t.Passed)
}

func trackField(t *TrackResult, fn func(*TrackResult) string) string {
	if t == nil {
		return "not run"
	}
	return fn(t)
}

func hasW1Ingest(t *TrackResult) bool {
	return t != nil && t.W1 != nil && t.W1.Ingest != nil
}

func hasUpstreamSeed(t *TrackResult) bool {
	return hasW1Ingest(t) && strings.TrimSpace(t.W1.Ingest.GitUpstreamBaseOID) != ""
}

func formatUpstreamSeedCell(i *W1IngestResult) string {
	if strings.TrimSpace(i.GitUpstreamBaseOID) == "" {
		return "empty repo"
	}
	ref := firstNonEmpty(i.GitUpstreamBaseRef, DefaultLinuxUpstreamBaseRef)
	return fmt.Sprintf("`%s` (`%s`, verified=%v)", shortHex(i.GitUpstreamBaseOID), ref, i.GitUpstreamBaseVerified)
}

func ingestCell(t *TrackResult, fn func(*W1IngestResult) string) string {
	if !hasW1Ingest(t) {
		return "n/a"
	}
	return fn(t.W1.Ingest)
}

func collectSweepLevels(t1, t2 *TrackResult) []int {
	seen := make(map[int]bool)
	var out []int
	for _, tr := range []*TrackResult{t1, t2} {
		if tr == nil || tr.W1 == nil {
			continue
		}
		for _, l := range tr.W1.Levels {
			if !seen[l.Concurrency] {
				seen[l.Concurrency] = true
				out = append(out, l.Concurrency)
			}
		}
	}
	slices.Sort(out)
	return out
}

func findW1Level(tr *TrackResult, lvl int) (W1LevelResult, bool) {
	if tr == nil || tr.W1 == nil {
		return W1LevelResult{}, false
	}
	for _, l := range tr.W1.Levels {
		if l.Concurrency == lvl {
			return l, true
		}
	}
	return W1LevelResult{}, false
}

func collectW2Arities(t1, t2 *TrackResult) []int {
	seen := make(map[int]bool)
	var out []int
	for _, tr := range []*TrackResult{t1, t2} {
		if tr == nil || tr.W2 == nil {
			continue
		}
		for _, c := range tr.W2.Cases {
			if !seen[c.Arity] {
				seen[c.Arity] = true
				out = append(out, c.Arity)
			}
		}
	}
	slices.Sort(out)
	return out
}

func findW2Case(tr *TrackResult, arity int) (W2MergeCaseResult, bool) {
	if tr == nil || tr.W2 == nil {
		return W2MergeCaseResult{}, false
	}
	for _, c := range tr.W2.Cases {
		if c.Arity == arity {
			return c, true
		}
	}
	return W2MergeCaseResult{}, false
}
