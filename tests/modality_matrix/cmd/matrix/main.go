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

// Command matrix drives the zero-mocks 4-modality live e2e and performance
// benchmark matrix across {substrate, k8s} x {jj-lite, jj}, verifies Helm
// renders and live startup logs, and generates tests/modality_matrix/REPORT.md.
//
// Usage:
//
//	matrix helm-check  [--chart-dir DIR] [--cells all] [--out-dir DIR]
//	matrix verify-logs --cell ID [--kube-context CTX] [--system-ns NS]
//	matrix run-cell    --cell ID [flags]
//	matrix run-all     [--cells all] [--concurrency 20] [flags]
//	matrix report      --input-dir DIR [--out REPORT.md] [--chart-dir DIR]
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"jjserver.io/jjserver/tests/modality_matrix/internal/matrix"
)

type repeatableFlag []string

func (r *repeatableFlag) String() string { return strings.Join(*r, ",") }

func (r *repeatableFlag) Set(v string) error {
	if strings.TrimSpace(v) != "" {
		*r = append(*r, strings.TrimSpace(v))
	}
	return nil
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: matrix helm-check|verify-logs|run-cell|run-all|report [flags]")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	passed, err := dispatch(ctx, os.Args[1], os.Args[2:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "matrix %s: %v\n", os.Args[1], err)
		os.Exit(2)
	}
	if !passed {
		os.Exit(1)
	}
}

func envOrDefault(fallback string, keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return fallback
}

func defaultRawOutputDir() string {
	if wr := strings.TrimSpace(os.Getenv("WORK_ROOT")); wr != "" && matrix.ValidateRawOutputPath(wr) == nil {
		return filepath.Join(wr, "modality_matrix")
	}
	home, err := os.UserHomeDir()
	if err != nil || matrix.ValidateRawOutputPath(home) != nil {
		return filepath.Join(os.TempDir(), "jj-server-work", "modality_matrix")
	}
	return filepath.Join(home, "tmp", "jj-server-work", "modality_matrix")
}

func parseNodeSelectorCSV(raw string) (map[string]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, entry := range strings.Split(trimmed, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		k, v, ok := strings.Cut(entry, "=")
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if !ok || k == "" || v == "" {
			return nil, fmt.Errorf("invalid node selector entry %q (expected key=value)", entry)
		}
		out[k] = v
	}
	return out, nil
}

func dispatch(ctx context.Context, cmd string, args []string) (bool, error) {
	switch cmd {
	case "helm-check":
		return runHelmCheckCmd(ctx, args)
	case "verify-logs":
		return runVerifyLogsCmd(ctx, args)
	case "run-cell":
		return runCellCmd(ctx, args)
	case "run-all":
		return runAllCmd(ctx, args)
	case "report":
		return runReportCmd(args)
	default:
		return false, fmt.Errorf("unknown subcommand %q (expected helm-check, verify-logs, run-cell, run-all, or report)", cmd)
	}
}

func runHelmCheckCmd(ctx context.Context, args []string) (bool, error) {
	fs := flag.NewFlagSet("helm-check", flag.ContinueOnError)
	chartDir := fs.String("chart-dir", "../../deploy/charts/jj-server", "path to Helm chart directory")
	cellsCSV := fs.String("cells", "all", "comma-separated modalities or 'all'")
	outDir := fs.String("out-dir", defaultRawOutputDir(), "raw output directory outside the repository")
	helmBin := fs.String("helm-bin", "helm", "helm binary path")
	kubeconformBin := fs.String("kubeconform-bin", "", "optional kubeconform binary path")
	namespace := fs.String("namespace", "jj-server-system", "Helm render namespace")
	var valuesFiles repeatableFlag
	var extraSets repeatableFlag
	fs.Var(&valuesFiles, "values", "optional Helm values file (repeatable)")
	fs.Var(&extraSets, "helm-set", "additional Helm --set key=value override (repeatable)")
	if err := fs.Parse(args); err != nil {
		return false, err
	}

	if err := matrix.ValidateRawOutputPath(*outDir); err != nil {
		return false, err
	}
	mods, err := matrix.ParseModalityList(*cellsCSV)
	if err != nil {
		return false, err
	}

	results := make(map[string]matrix.HelmCheckResult, len(mods))
	allPassed := true
	for _, spec := range mods {
		res, _, err := matrix.RunHelmCheck(ctx, matrix.HelmOptions{
			HelmBin:          *helmBin,
			KubeconformBin:   *kubeconformBin,
			ChartDir:         *chartDir,
			ReleaseName:      "matrix-" + strings.ReplaceAll(spec.ID, "_", "-"),
			Namespace:        *namespace,
			ValuesFiles:      valuesFiles,
			ExtraSetArgs:     extraSets,
			RenderedYAMLPath: filepath.Join(*outDir, fmt.Sprintf("helm_%s.yaml", spec.ID)),
			Install:          false,
		}, spec)
		results[spec.ID] = res
		if err != nil || !res.Passed {
			allPassed = false
		}
	}

	outPath := filepath.Join(*outDir, "helm_check.json")
	if err := matrix.WriteRawJSON(outPath, results); err != nil {
		return false, err
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(results)
	return allPassed, nil
}

func runVerifyLogsCmd(ctx context.Context, args []string) (bool, error) {
	fs := flag.NewFlagSet("verify-logs", flag.ContinueOnError)
	cellID := fs.String("cell", matrix.CellSubstrateJJLite, "modality cell ID")
	kubeContext := fs.String("kube-context", envOrDefault("gke_my-gcp-project_us-central1-a_jj-server", "GKE_KUBE_CONTEXT", "KUBE_CONTEXT"), "kubectl context")
	kubectlBin := fs.String("kubectl-bin", "kubectl", "kubectl binary")
	systemNS := fs.String("system-ns", "jj-server-system", "system namespace")
	entrypointLogFile := fs.String("entrypoint-log", "", "optional file containing agent entrypoint.sh startup log")
	if err := fs.Parse(args); err != nil {
		return false, err
	}
	spec, err := matrix.ParseModality(*cellID)
	if err != nil {
		return false, err
	}
	logs, pods, err := matrix.CollectLiveServiceLogs(ctx, *kubectlBin, *kubeContext, *systemNS)
	if err != nil {
		return false, err
	}
	if *entrypointLogFile != "" {
		raw, err := os.ReadFile(*entrypointLogFile)
		if err != nil {
			return false, err
		}
		logs["agent-entrypoint"] = string(raw)
	}
	res := matrix.VerifyStartupLogs(spec, logs, pods)
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(res)
	return res.Passed, nil
}

func bindCellFlags(fs *flag.FlagSet, cfg *matrix.CellRunConfig, valuesFiles, extraSets *repeatableFlag, nodeSelRaw *string) {
	fs.StringVar(&cfg.RunID, "run-id", "", "unique run identifier (default UTC timestamp)")
	fs.StringVar(&cfg.ClusterContext, "kube-context", envOrDefault("gke_my-gcp-project_us-central1-a_jj-server", "GKE_KUBE_CONTEXT", "KUBE_CONTEXT"), "live GKE kubectl context")
	fs.StringVar(&cfg.ChartDir, "chart-dir", "../../deploy/charts/jj-server", "Helm chart directory")
	fs.StringVar(&cfg.ProtoDir, "proto-dir", "", "jj-server proto directory (auto-detected if empty)")
	fs.Var(valuesFiles, "values", "optional Helm values file (repeatable)")
	fs.Var(extraSets, "helm-set", "additional Helm --set key=value override (repeatable)")
	fs.BoolVar(&cfg.InstallHelm, "install-helm", false, "install/apply Helm chart before running cell")
	fs.BoolVar(&cfg.SkipJobsOnApply, "skip-jobs-on-apply", true, "skip one-shot Jobs when applying template-only Helm renders")
	fs.BoolVar(&cfg.KeepProdSafe, "keep-prod-safe", true, "protect existing production CNPG/seed data")
	fs.StringVar(&cfg.SystemNamespace, "system-ns", "jj-server-system", "jj-server/jj-meta/bazel-build namespace")
	fs.StringVar(&cfg.AgentNamespace, "agent-ns", "jj-server-agents", "agent sandbox namespace / Substrate atespace")
	fs.StringVar(&cfg.BuildNamespace, "build-ns", "jj-server-build", "bazel-build namespace")
	fs.IntVar(&cfg.DemoAgentdPort, "demo-agentd-port", matrix.DefaultDemoAgentdPort, "in-actor demo-agentd HTTP port (substrate mode only)")
	fs.StringVar(&cfg.K8sServiceAccount, "k8s-sa", "jj-server-agent", "Kubernetes ServiceAccount for k8s agent Pods")
	fs.StringVar(&cfg.K8sRuntimeClass, "k8s-runtime-class", "", "optional Kubernetes runtimeClassName (e.g. gvisor)")
	fs.StringVar(nodeSelRaw, "k8s-node-selector", "", "optional comma-separated key=value nodeSelector for k8s agent Pods")
	fs.StringVar(&cfg.AgentImageRegistry, "image-registry", envOrDefault("us-central1-docker.pkg.dev/my-gcp-project/jj-server", "IMAGE_REGISTRY", "AR_REPO"), "container registry prefix")
	fs.StringVar(&cfg.AgentImageTag, "image-tag", "v0.1.0", "agent container image tag or @sha256: digest")
	fs.StringVar(&cfg.AgentImageOverride, "agent-image", "", "explicit full agent image reference")
	fs.StringVar(&cfg.CacheSocketPath, "cache-socket", "/run/jj-cache/jj-cache.sock", "per-node jj-cache Unix socket path")
	fs.IntVar(&cfg.Concurrency, "concurrency", matrix.DefaultConcurrency, "concurrent real sandboxes per modality")
	fs.IntVar(&cfg.CommitsPerSandbox, "commits-per-sandbox", 10, "commits per sandbox during concurrent throughput test")
	fs.IntVar(&cfg.ReconcileRounds, "reconcile-rounds", 3, "number of lock-free multi-writer ReconcileOpHeads rounds")
	fs.StringVar(&cfg.DemoProject, "demo-project", "demo-workload", "real demo-workload project ID")
	fs.StringVar(&cfg.DemoBaseCommit, "demo-base-commit", "", "real demo-workload base commit OID (auto-resolved from JjRepository if empty)")
	fs.StringVar(&cfg.DemoTestTarget, "demo-test-target", "//shop/core:core_test", "real Bazel target for E2E remote build/test")
	fs.StringVar(&cfg.LinuxProject, "linux-project", "linux-vfs-gate", "real Linux 7.4-rc5 project ID")
	fs.StringVar(&cfg.LinuxRepo, "linux-repo", "linux-kernel", "real Linux 7.4-rc5 repository ID")
	fs.StringVar(&cfg.LinuxCommit, "linux-commit", matrix.DefaultLinuxCommitID, "real Linux 7.4-rc5 commit OID")
	fs.StringVar(&cfg.LinuxTree, "linux-tree", matrix.DefaultLinuxTreeID, "real Linux 7.4-rc5 root tree OID")
	fs.StringVar(&cfg.LargeBlobPath, "large-blob-path", matrix.DefaultLinuxLargeBlobPath, "real ~24 MB Linux 7.4-rc5 blob path")
	fs.Int64Var(&cfg.LargeBlobExpectedSize, "large-blob-bytes", matrix.DefaultLinuxLargeBlobBytes, "expected exact byte length of large blob")
	fs.StringVar(&cfg.LargeBlobExpectedSHA, "large-blob-sha256", "", "optional expected SHA-256 of large blob")
	fs.StringVar(&cfg.RawOutputDir, "out-dir", defaultRawOutputDir(), "raw JSON output directory outside the repository")
	fs.StringVar(&cfg.HelmBin, "helm-bin", "helm", "helm binary path")
	fs.StringVar(&cfg.KubectlBin, "kubectl-bin", "kubectl", "kubectl binary path")
	fs.StringVar(&cfg.KubectlAteBin, "kubectl-ate-bin", "kubectl-ate", "kubectl-ate binary path")
	fs.StringVar(&cfg.KubeconformBin, "kubeconform-bin", "", "kubeconform binary path")
	fs.StringVar(&cfg.GrpcurlBin, "grpcurl-bin", "grpcurl", "grpcurl binary path")
	fs.StringVar(&cfg.SubstrateControlPlane, "substrate-control-plane", matrix.ControlPlaneGRPC, "Substrate control-plane client: grpc (long-lived connection) or kubectl-ate (one CLI process per call)")
	fs.IntVar(&cfg.SubstratePrepullActors, "substrate-prepull-actors", 0, "warmup actors that pre-pull the agent image before the measured wave (0 disables; recorded as image_prepull_ms)")
}

func runCellCmd(ctx context.Context, args []string) (bool, error) {
	fs := flag.NewFlagSet("run-cell", flag.ContinueOnError)
	cellID := fs.String("cell", "", "modality cell ID (substrate_jj_lite, substrate_jj, k8s_jj_lite, k8s_jj)")
	var cfg matrix.CellRunConfig
	var valuesFiles, extraSets repeatableFlag
	var nodeSelRaw string
	bindCellFlags(fs, &cfg, &valuesFiles, &extraSets, &nodeSelRaw)
	if err := fs.Parse(args); err != nil {
		return false, err
	}
	spec, err := matrix.ParseModality(*cellID)
	if err != nil {
		return false, err
	}
	nodeSel, err := parseNodeSelectorCSV(nodeSelRaw)
	if err != nil {
		return false, err
	}
	cfg.ValuesFiles = valuesFiles
	cfg.ExtraHelmSet = extraSets
	cfg.K8sNodeSelector = nodeSel

	res, err := matrix.RunCell(ctx, cfg, spec)
	if res != nil {
		outFile := filepath.Join(cfg.RawOutputDir, spec.ID+".json")
		if wErr := matrix.WriteRawJSON(outFile, res); wErr != nil {
			return false, wErr
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(res)
	}
	if err != nil {
		return false, err
	}
	return res.Passed, nil
}

func runAllCmd(ctx context.Context, args []string) (bool, error) {
	fs := flag.NewFlagSet("run-all", flag.ContinueOnError)
	cellsCSV := fs.String("cells", "all", "comma-separated modalities or 'all'")
	reportOut := fs.String("report-out", "", "optional Markdown report output path (e.g. tests/modality_matrix/REPORT.md)")
	allowAsymmetric := fs.Bool("allow-asymmetric", false, "allow asymmetric Substrate vs K8s server replicas or RBE mode (flagged in JSON/report)")
	var cfg matrix.CellRunConfig
	var valuesFiles, extraSets repeatableFlag
	var nodeSelRaw string
	bindCellFlags(fs, &cfg, &valuesFiles, &extraSets, &nodeSelRaw)
	if err := fs.Parse(args); err != nil {
		return false, err
	}
	mods, err := matrix.ParseModalityList(*cellsCSV)
	if err != nil {
		return false, err
	}
	nodeSel, err := parseNodeSelectorCSV(nodeSelRaw)
	if err != nil {
		return false, err
	}
	cfg.ValuesFiles = valuesFiles
	cfg.ExtraHelmSet = extraSets
	cfg.K8sNodeSelector = nodeSel

	cells := make(map[string]*matrix.CellResult, len(mods))
	var firstErr error
	for _, spec := range mods {
		cellCfg := cfg
		res, runErr := matrix.RunCell(ctx, cellCfg, spec)
		if res != nil {
			cells[spec.ID] = res
			outFile := filepath.Join(cfg.RawOutputDir, spec.ID+".json")
			if wErr := matrix.WriteRawJSON(outFile, res); wErr != nil {
				return false, wErr
			}
		}
		if runErr != nil && firstErr == nil {
			firstErr = runErr
		}
	}

	summary := matrix.BuildMatrixSummaryWithOptions(cells, cfg.ChartDir, *allowAsymmetric)
	matrix.ApplyRequestedCells(&summary, mods)
	if summary.Partial {
		fmt.Fprintf(os.Stderr, "matrix run-all: partial run (cells=%s, requested_cells_passed=%v); deferred to combined `matrix report`: %s\n",
			strings.Join(summary.RequestedCells, ","), summary.RequestedCellsPassed, strings.Join(summary.DeferredChecks, "; "))
	}
	if err := matrix.WriteRawJSON(filepath.Join(cfg.RawOutputDir, "matrix_summary.json"), summary); err != nil {
		return false, err
	}
	if *reportOut != "" {
		md := matrix.RenderReportMarkdown(summary, cfg.RawOutputDir)
		if err := os.WriteFile(*reportOut, []byte(md), 0o644); err != nil {
			return false, fmt.Errorf("writing report %q: %v", *reportOut, err)
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(summary)
	if firstErr != nil {
		return false, firstErr
	}
	return summary.RequestedCellsPassed, nil
}

func runReportCmd(args []string) (bool, error) {
	fs := flag.NewFlagSet("report", flag.ContinueOnError)
	inputDir := fs.String("input-dir", defaultRawOutputDir(), "directory containing raw <cell>.json files")
	outPath := fs.String("out", "", "optional Markdown report output path (stdout if empty)")
	chartDir := fs.String("chart-dir", "deploy/charts/jj-server", "Helm chart directory recorded in report provenance")
	allowAsymmetric := fs.Bool("allow-asymmetric", false, "allow asymmetric Substrate vs K8s server replicas or RBE mode (flagged in JSON/report)")
	if err := fs.Parse(args); err != nil {
		return false, err
	}

	cells, err := matrix.LoadCellsFromDir(*inputDir)
	if err != nil {
		return false, err
	}
	summary := matrix.BuildMatrixSummaryWithOptions(cells, *chartDir, *allowAsymmetric)
	if matrix.ValidateRawOutputPath(*inputDir) == nil {
		if err := matrix.WriteRawJSON(filepath.Join(*inputDir, "matrix_summary.json"), summary); err != nil {
			return false, err
		}
	}
	md := matrix.RenderReportMarkdown(summary, *inputDir)
	if *outPath != "" {
		if err := os.MkdirAll(filepath.Dir(*outPath), 0o755); err != nil {
			return false, fmt.Errorf("creating report parent dir: %v", err)
		}
		if err := os.WriteFile(*outPath, []byte(md), 0o644); err != nil {
			return false, fmt.Errorf("writing report %q: %v", *outPath, err)
		}
		return summary.AllPassed, nil
	}
	_, err = os.Stdout.WriteString(md)
	return summary.AllPassed, err
}
