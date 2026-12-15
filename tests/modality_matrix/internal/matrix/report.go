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
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// LoadCellsFromDir reads per-modality raw JSON files (<cell_id>.json) from inputDir.
// Missing cells are omitted rather than synthesized.
func LoadCellsFromDir(inputDir string) (map[string]*CellResult, error) {
	cells := make(map[string]*CellResult)
	for _, spec := range AllModalities() {
		path := filepath.Join(inputDir, spec.ID+".json")
		if _, err := os.Stat(path); os.IsNotExist(err) {
			continue
		}
		var res CellResult
		if err := ReadJSON(path, &res); err != nil {
			return nil, fmt.Errorf("loading cell %s from %q: %v", spec.ID, path, err)
		}
		if res.Modality.ID == "" {
			res.Modality = spec
		}
		cells[spec.ID] = &res
	}
	if len(cells) == 0 {
		return nil, fmt.Errorf("no modality result JSON files found in %q", inputDir)
	}
	return cells, nil
}

// RenderReportMarkdown deterministically renders a MatrixSummary into clean single-line
// GitHub-Flavored Markdown tables plus delta, OID parity, security, and provenance sections.
func RenderReportMarkdown(summary MatrixSummary, rawInputDir string) string {
	var b strings.Builder

	statusLabel := "PASS"
	if !summary.AllPassed {
		statusLabel = "FAIL"
	}
	if summary.Partial {
		// A partial run never reports a full-matrix PASS; it states which cells ran and
		// which cross-cell checks are left to the combined report.
		verdict := "FAIL"
		if summary.RequestedCellsPassed {
			verdict = "PASS"
		}
		statusLabel = fmt.Sprintf("PARTIAL RUN, requested cells %s (%d/%d cells: %s); full-matrix verdict pending combined `matrix report`",
			verdict, len(summary.RequestedCells), len(AllModalities()), strings.Join(summary.RequestedCells, ", "))
	}

	b.WriteString("# JJ Server 4-Modality E2E & Performance Matrix Report\n\n")
	fmt.Fprintf(&b, "- **Status:** %s\n", statusLabel)
	if summary.Partial && len(summary.DeferredChecks) > 0 {
		fmt.Fprintf(&b, "- **Deferred Cross-Cell Checks:** %s\n", sanitizeMDCell(strings.Join(summary.DeferredChecks, "; ")))
	}
	fmt.Fprintf(&b, "- **Run ID:** `%s`\n", nonEmpty(summary.RunID, "unknown"))
	fmt.Fprintf(&b, "- **Cluster Context:** `%s`\n", nonEmpty(summary.ClusterContext, "unknown"))
	fmt.Fprintf(&b, "- **Concurrency:** %d concurrent real sandboxes per modality (%d total launches)\n",
		summary.Concurrency, summary.TotalLaunches)
	fmt.Fprintf(&b, "- **Helm Chart:** `%s`\n", nonEmpty(summary.ChartDir, "deploy/charts/jj-server"))
	fmt.Fprintf(&b, "- **Generated At (UTC):** %s\n", nonEmpty(summary.GeneratedAt, "unknown"))
	if summary.StackParity.Checked {
		parityLabel := "LIKE-FOR-LIKE"
		if !summary.StackParity.LikeForLike {
			if summary.AllowAsymmetric || summary.StackParity.AllowAsymmetric {
				parityLabel = "ASYMMETRIC (OVERRIDDEN via --allow-asymmetric)"
			} else {
				parityLabel = "ASYMMETRIC (FAIL)"
			}
		}
		fmt.Fprintf(&b, "- **Stack Parity (Substrate vs K8s):** %s (`jj-server` replicas: substrate=%d, k8s=%d; `disableRbe`: substrate=%v, k8s=%v)\n",
			parityLabel,
			summary.StackParity.SubstrateJJServerReplicas,
			summary.StackParity.K8sJJServerReplicas,
			summary.StackParity.SubstrateDisableRBE,
			summary.StackParity.K8sDisableRBE,
		)
	}
	if rawInputDir != "" {
		fmt.Fprintf(&b, "- **Raw JSON Provenance:** `%s`\n", rawInputDir)
	}
	var anyPrime bool
	for _, c := range summary.Cells {
		if c != nil && c.ColdBoot.PrimeActorCreateToRunningMs > 0 {
			anyPrime = true
		}
	}
	if anyPrime {
		b.WriteString("- **Prime Metric:** `prime_actor_create_to_running_ms` stops at RUNNING; reval_20261206_v2 `template_prime_ms` also covered EgressPolicy apply and the synchronous delete, so the two are not comparable.\n")
	}
	var prepullCells []*CellResult
	for _, c := range summary.Cells {
		prepullCells = append(prepullCells, c)
	}
	if anyImagePrepull(prepullCells) {
		b.WriteString("- **Image Prepull:** first-on-node image pulls happened before the measured wave, so cold boot excludes them; see `image_prepull_ms`.\n")
	}
	b.WriteByte('\n')

	mods := AllModalities()
	cells := make([]*CellResult, len(mods))
	for i, m := range mods {
		cells[i] = summary.Cells[m.ID]
	}

	// 1. Primary 4-modality single-line GFM comparison table.
	b.WriteString("## 1. 4-Modality Comparison Matrix\n\n")
	b.WriteString("| Metric | `substrate+jj-lite` | `substrate+jj` (default) | `k8s+jj-lite` | `k8s+jj` |\n")
	b.WriteString("| :--- | ---: | ---: | ---: | ---: |\n")

	writeRow(&b, "Helm `--set` flags", func(i int) string {
		m := mods[i]
		return fmt.Sprintf("`mode=%s, flavor=%s`", m.OrchestratorMode, m.ClientFlavor)
	})
	writeRow(&b, "Overall cell verdict", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string { return passFail(c.Passed) })
	})
	writeRow(&b, "Helm lint + render resources", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			return fmt.Sprintf("%s (%d res)", passFail(c.HelmCheck.Passed), c.HelmCheck.ResourceCount)
		})
	})
	writeRow(&b, "Zero Substrate refs (k8s gate)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			if c.Modality.OrchestratorMode != OrchestratorK8s {
				return "N/A (substrate)"
			}
			if c.HelmCheck.ZeroSubstrateRefs {
				return "PASS (0 refs)"
			}
			return fmt.Sprintf("FAIL (%d refs)", len(c.HelmCheck.ForbiddenRefs))
		})
	})
	writeRow(&b, "Live startup logs (mode + client)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string { return passFail(c.StartupLogs.Passed) })
	})
	writeRow(&b, "Cold sandbox boot p50 / p95 (ms)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			if c.ColdBoot.ImagePrepullActors > 0 {
				return fmtP50P95(c.ColdBoot.SandboxBootMs) + " (image pre-pulled)"
			}
			return fmtP50P95(c.ColdBoot.SandboxBootMs)
		})
	})
	writeRow(&b, "Substrate prime actor create→RUNNING (ms)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			if c.Modality.OrchestratorMode != OrchestratorSubstrate {
				return "N/A (k8s)"
			}
			if c.ColdBoot.PrimeActorCreateToRunningMs <= 0 {
				return "N/A"
			}
			if c.ColdBoot.PrimeActorDeleteMs > 0 {
				return fmt.Sprintf("%.2f (delete %.2f)", c.ColdBoot.PrimeActorCreateToRunningMs, c.ColdBoot.PrimeActorDeleteMs)
			}
			return fmt.Sprintf("%.2f", c.ColdBoot.PrimeActorCreateToRunningMs)
		})
	})
	writeRow(&b, "Substrate control plane client (setup ms)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			if c.Modality.OrchestratorMode != OrchestratorSubstrate {
				return "N/A (k8s)"
			}
			if c.ColdBoot.ControlPlaneClient == "" {
				return "unrecorded"
			}
			return fmt.Sprintf("`%s` (%.2f)", sanitizeMDCell(c.ColdBoot.ControlPlaneClient), c.ColdBoot.ControlPlaneSetupMs)
		})
	})
	if anyImagePrepull(cells) {
		writeRow(&b, "Image prepull (ms / actors / nodes)", func(i int) string {
			return fmtCell(cells[i], func(c *CellResult) string {
				if c.ColdBoot.ImagePrepullActors <= 0 {
					return "none"
				}
				return fmt.Sprintf("%.2f / %d / %d", c.ColdBoot.ImagePrepullMs, c.ColdBoot.ImagePrepullActors, len(c.ColdBoot.ImagePrepullNodes))
			})
		})
	}
	writeRow(&b, "Substrate resume-only boot p50 / p95 (ms)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			if c.Modality.OrchestratorMode != OrchestratorSubstrate {
				return "N/A (k8s)"
			}
			return fmtP50P95(c.ColdBoot.ResumeOnlyMs)
		})
	})
	writeRow(&b, "Substrate resume-to-exec p50 / p95 (ms)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			if c.Modality.OrchestratorMode != OrchestratorSubstrate {
				return "N/A (k8s)"
			}
			return fmtP50P95(c.ColdBoot.ResumeToExecMs)
		})
	})
	writeRow(&b, "Boot clock-skew clamped samples", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			return fmt.Sprintf("%d / %d", c.ColdBoot.ClockSkewClampedCount, c.ColdBoot.Succeeded)
		})
	})
	writeRow(&b, "Workspace init/mount p50 / p95 (ms)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			return fmtP50P95(c.ColdBoot.WorkspaceInitMs)
		})
	})
	writeRow(&b, "Total cold-ready p50 / p95 (ms)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			return fmtP50P95(c.ColdBoot.TotalReadyMs)
		})
	})
	writeRow(&b, "Concurrent sandboxes succeeded", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			return fmt.Sprintf("%d / %d", c.ColdBoot.Succeeded, c.ColdBoot.Launched)
		})
	})
	writeRow(&b, "Commit-only throughput (commits/s)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			if c.ConcurrentCommits.CommitOnlyCommitsPerSec <= 0 {
				return "N/A"
			}
			return fmt.Sprintf("%.2f", c.ConcurrentCommits.CommitOnlyCommitsPerSec)
		})
	})
	writeRow(&b, "Wave rate incl. boot/teardown (commits/s)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			return fmt.Sprintf("%.2f", waveWallRate(c.ConcurrentCommits))
		})
	})
	writeRow(&b, "Per-commit latency p50 / p95 (ms)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			return fmtP50P95(c.ConcurrentCommits.CommitLatencyMs)
		})
	})
	writeRow(&b, "Commits persisted / lost", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			return fmt.Sprintf("%d / %d lost", c.ConcurrentCommits.TotalCommitsPersisted, c.ConcurrentCommits.LostCommits)
		})
	})
	writeRow(&b, "`ReconcileOpHeads` p50 / p95 (ms)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			return fmtP50P95(c.ReconcileOpHeads.LatencyMs)
		})
	})
	writeRow(&b, "`ReconcileOpHeads` reconciled rounds / merged heads / lost", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			return fmt.Sprintf("%d/%d rounds / %d merged / %d lost",
				c.ReconcileOpHeads.ReconciledRounds,
				c.ReconcileOpHeads.Rounds,
				c.ReconcileOpHeads.MergedHeadCount,
				c.ReconcileOpHeads.LostCommits)
		})
	})
	writeRow(&b, "24 MB Linux blob cold read (ms)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			return fmt.Sprintf("%.2f", c.LargeBlob.ColdReadLatencyMs)
		})
	})
	writeRow(&b, "24 MB blob agent `VmRSS` delta (MiB)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			return fmtSignedFloat(c.LargeBlob.AgentVmRSSDeltaMiB)
		})
	})
	writeRow(&b, "24 MB blob `jj-server` `VmRSS` delta (MiB)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			return fmtSignedFloat(c.LargeBlob.ServerVmRSSDeltaMiB)
		})
	})
	writeRow(&b, "E2E edit+commit+test+merge wall (s)", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			return fmt.Sprintf("%.2f", c.E2EWorkflow.TotalWallSec)
		})
	})
	writeRow(&b, "E2E remote build/test wall (s) / builder", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			return fmt.Sprintf("%.2f / %s", c.E2EWorkflow.BuildTestWallSec, e2eBuilderLabel(c.E2EWorkflow))
		})
	})
	writeRow(&b, "Security & isolation probes", func(i int) string {
		return fmtCell(cells[i], func(c *CellResult) string {
			passed := 0
			for _, p := range c.Security.Probes {
				if p.Passed {
					passed++
				}
			}
			return fmt.Sprintf("%s (%d/%d)", passFail(c.Security.Passed), passed, len(c.Security.Probes))
		})
	})
	b.WriteByte('\n')

	// 2. Delta Summary (Orchestration delta & Client Flavor delta).
	b.WriteString("## 2. Delta Summary\n\n")
	b.WriteString("| Comparison | Cold-Ready p50 Delta | Commit-Only Throughput Delta | Commit p50 Delta | Reconcile p50 Delta | 24 MB Read Delta | E2E Wall Delta |\n")
	b.WriteString("| :--- | ---: | ---: | ---: | ---: | ---: | ---: |\n")

	writeDeltaRow(&b, "`k8s+jj-lite` vs `substrate+jj-lite` (orchestrator)", summary.Cells[CellSubstrateJJLite], summary.Cells[CellK8sJJLite])
	writeDeltaRow(&b, "`k8s+jj` vs `substrate+jj` (orchestrator)", summary.Cells[CellSubstrateJJ], summary.Cells[CellK8sJJ])
	writeDeltaRow(&b, "`substrate+jj` vs `substrate+jj-lite` (client)", summary.Cells[CellSubstrateJJLite], summary.Cells[CellSubstrateJJ])
	writeDeltaRow(&b, "`k8s+jj` vs `k8s+jj-lite` (client)", summary.Cells[CellK8sJJLite], summary.Cells[CellK8sJJ])
	b.WriteByte('\n')

	// 3. Cross-Flavor Byte-Exact Git OID Parity.
	b.WriteString("## 3. Cross-Flavor Git SHA-1 / SHA-256 OID Parity\n\n")
	b.WriteString("| Scope | Status | SHA-1 Blob Parity | SHA-1 Root Tree Parity | SHA-256 Parity | Detail |\n")
	b.WriteString("| :--- | :---: | :---: | :---: | :---: | :--- |\n")
	for _, scope := range []string{OrchestratorSubstrate, OrchestratorK8s, "overall"} {
		p := summary.OIDParity[scope]
		if p == nil {
			fmt.Fprintf(&b, "| `%s` | N/A | N/A | N/A | N/A | not evaluated |\n", scope)
			continue
		}
		sha256Cell := "N/A"
		if p.SHA256Checked {
			sha256Cell = passFail(p.SHA256BlobMatch && p.SHA256TreeMatch)
		}
		fmt.Fprintf(&b, "| `%s` | %s | %s | %s | %s | %s |\n",
			scope,
			passFail(p.Passed),
			passFail(p.SHA1Checked && p.SHA1BlobMatch),
			passFail(p.SHA1Checked && p.SHA1TreeMatch),
			sha256Cell,
			sanitizeMDCell(p.Detail),
		)
	}
	b.WriteByte('\n')

	// 4. Security & Isolation Verification Matrix.
	b.WriteString("## 4. Security & Isolation Verification\n\n")
	b.WriteString("| Modality | Cross-Project Deny | `jjscs1.` Read-Only | Unauth & Foreign SA Deny | Isolation Policy | Zero `ate-system` (k8s) |\n")
	b.WriteString("| :--- | :---: | :---: | :---: | :---: | :---: |\n")
	for i, m := range mods {
		c := cells[i]
		if c == nil {
			fmt.Fprintf(&b, "| `%s` | N/A | N/A | N/A | N/A | N/A |\n", m.Label)
			continue
		}
		s := c.Security
		zeroSub := "N/A (substrate)"
		if m.OrchestratorMode == OrchestratorK8s {
			zeroSub = passFail(s.ZeroSubstrateCallsInK8s)
		}
		fmt.Fprintf(&b, "| `%s` | %s | %s | %s | %s (`%s`) | %s |\n",
			m.Label,
			passFail(s.CrossProjectDeny),
			passFail(s.CommitTokenReadOnly),
			passFail(s.UnauthDenied && s.ForeignSADenied),
			passFail(s.IsolationPolicyVerified),
			sanitizeMDCell(nonEmpty(s.IsolationPolicyKind, isolationKindForMode(m.OrchestratorMode))),
			zeroSub,
		)
	}
	b.WriteByte('\n')

	// 5. Provenance & Failure Details (if any).
	b.WriteString("## 5. Cell Provenance\n\n")
	b.WriteString("| Modality | Agent Image | Deploy Method | `jj-server` Replicas / RBE | CNPG Budget | Linux Blob Bytes / SHA-256 Prefix | Wall Time (s) |\n")
	b.WriteString("| :--- | :--- | :--- | :--- | ---: | :--- | ---: |\n")
	for i, m := range mods {
		c := cells[i]
		if c == nil {
			fmt.Fprintf(&b, "| `%s` | N/A | N/A | N/A | N/A | N/A | N/A |\n", m.Label)
			continue
		}
		cnpg := "N/A"
		if c.HelmCheck.CNPGMaxConnections > 0 {
			cnpg = fmt.Sprintf("%d / %d", c.HelmCheck.CNPGConnections, c.HelmCheck.CNPGMaxConnections)
		}
		reps := c.JJServerReplicas
		if reps == 0 {
			reps = c.HelmCheck.ServerReplicas
		}
		disableRBE := c.DisableRBE || c.HelmCheck.DisableRBE
		stackInfo := fmt.Sprintf("`replicas=%d, disableRbe=%v`", reps, disableRBE)
		blobInfo := fmt.Sprintf("%d B (`%s`)", c.LargeBlob.ActualBytes, shortOID(c.LargeBlob.SHA256))
		fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | %s | %s | %s | %.2f |\n",
			m.Label,
			sanitizeMDCell(nonEmpty(c.AgentImage, m.AgentImageName)),
			sanitizeMDCell(nonEmpty(c.HelmCheck.DeployMethod, "template-only")),
			stackInfo,
			cnpg,
			blobInfo,
			c.WallSeconds,
		)
	}

	var failures []string
	if summary.StackParity.Checked && !summary.StackParity.LikeForLike {
		prefix := "stack-parity"
		if summary.AllowAsymmetric || summary.StackParity.AllowAsymmetric {
			prefix = "stack-parity [ASYMMETRIC OVERRIDE]"
		}
		failures = append(failures, fmt.Sprintf("- `%s`: %s", prefix, strings.Join(summary.StackParity.Mismatches, "; ")))
	}
	for i, m := range mods {
		c := cells[i]
		if c != nil && !c.Passed && len(c.FailureReasons) > 0 {
			failures = append(failures, fmt.Sprintf("- `%s`: %s", m.Label, strings.Join(c.FailureReasons, "; ")))
			if !c.E2EWorkflow.Passed && c.E2EWorkflow.Error != "" {
				failures = append(failures, fmt.Sprintf("  - e2e_workflow error: %s", sanitizeMDCell(shortTail(c.E2EWorkflow.Error, 1500))))
			}
		}
	}
	if len(failures) > 0 {
		b.WriteString("\n## 6. Failure Reasons & Parity Warnings\n\n")
		for _, f := range failures {
			b.WriteString(f + "\n")
		}
	}

	return b.String()
}

func waveWallRate(c ConcurrentCommitResult) float64 {
	if c.WaveWallCommitsPerSec > 0 {
		return c.WaveWallCommitsPerSec
	}
	return c.CommitsPerSec
}

func effectiveCommitThroughput(c ConcurrentCommitResult) float64 {
	if c.CommitOnlyCommitsPerSec > 0 {
		return c.CommitOnlyCommitsPerSec
	}
	return waveWallRate(c)
}

func writeRow(b *strings.Builder, label string, cellFn func(i int) string) {
	fmt.Fprintf(b, "| %s | %s | %s | %s | %s |\n",
		sanitizeMDCell(label),
		sanitizeMDCell(cellFn(0)),
		sanitizeMDCell(cellFn(1)),
		sanitizeMDCell(cellFn(2)),
		sanitizeMDCell(cellFn(3)),
	)
}

func writeDeltaRow(b *strings.Builder, label string, base, cand *CellResult) {
	if base == nil || cand == nil {
		fmt.Fprintf(b, "| %s | N/A | N/A | N/A | N/A | N/A | N/A |\n", sanitizeMDCell(label))
		return
	}
	fmt.Fprintf(b, "| %s | %s | %s | %s | %s | %s | %s |\n",
		sanitizeMDCell(label),
		fmtDelta(base.ColdBoot.TotalReadyMs.P50, cand.ColdBoot.TotalReadyMs.P50),
		fmtDelta(effectiveCommitThroughput(base.ConcurrentCommits), effectiveCommitThroughput(cand.ConcurrentCommits)),
		fmtDelta(base.ConcurrentCommits.CommitLatencyMs.P50, cand.ConcurrentCommits.CommitLatencyMs.P50),
		fmtDelta(base.ReconcileOpHeads.LatencyMs.P50, cand.ReconcileOpHeads.LatencyMs.P50),
		fmtDelta(base.LargeBlob.ColdReadLatencyMs, cand.LargeBlob.ColdReadLatencyMs),
		fmtDelta(base.E2EWorkflow.TotalWallSec, cand.E2EWorkflow.TotalWallSec),
	)
}

func fmtDelta(base, cand float64) string {
	pct, ok := DeltaPct(base, cand)
	if !ok {
		return "N/A"
	}
	return fmt.Sprintf("%+.2f%%", pct)
}

func fmtCell(c *CellResult, fn func(*CellResult) string) string {
	if c == nil {
		return "N/A"
	}
	return fn(c)
}

func fmtP50P95(s SummaryStats) string {
	if s.Count == 0 {
		return "N/A"
	}
	return fmt.Sprintf("%.2f / %.2f", s.P50, s.P95)
}

func fmtSignedFloat(v float64) string {
	return fmt.Sprintf("%+.2f", Round2(v))
}

func passFail(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

// anyImagePrepull reports whether any present cell pre-pulled the agent image.
func anyImagePrepull(cells []*CellResult) bool {
	for _, c := range cells {
		if c != nil && c.ColdBoot.ImagePrepullActors > 0 {
			return true
		}
	}
	return false
}

// e2eBuilderLabel states which builder served the e2e remote test, so a warm-snapshot
// build (Substrate) is never compared unlabeled against a cold builder (K8s without
// Pod Snapshots). Results recorded before these fields existed are marked unrecorded.
func e2eBuilderLabel(e E2EWorkflowResult) string {
	switch {
	case e.BuildWarmTagUsed != "":
		return fmt.Sprintf("warm `%s`, %d actions", sanitizeMDCell(e.BuildWarmTagUsed), e.BuildTotalActions)
	case len(e.BuildTargetResults) > 0 || e.BuildTotalActions > 0:
		return fmt.Sprintf("cold builder, %d actions", e.BuildTotalActions)
	default:
		return "builder unrecorded"
	}
}

func nonEmpty(v, fallback string) string {
	if strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return fallback
}

func sanitizeMDCell(s string) string {
	cleaned := strings.ReplaceAll(s, "\r", " ")
	cleaned = strings.ReplaceAll(cleaned, "\n", " ")
	cleaned = strings.ReplaceAll(cleaned, "|", "\\|")
	return strings.TrimSpace(cleaned)
}
