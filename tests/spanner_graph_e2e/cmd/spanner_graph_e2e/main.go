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

// Command spanner_graph_e2e orchestrates the zero-mocks live Spanner Graph E2E,
// ISO GQL, GCS/local blobstore, and Bazel-toggle verification suite and
// deterministic REPORT.md generator.
//
// Usage:
//
//	spanner_graph_e2e --dry-run [flags]
//	spanner_graph_e2e --report-only --out-dir DIR [--report-out REPORT.md]
//	spanner_graph_e2e --allow-live [flags]
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"

	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/config"
	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/e2e"
	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/helm_checks"
	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/report"
	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/spanner_cli"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	passed, err := runMain(ctx, os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "spanner_graph_e2e: %v\n", err)
		os.Exit(2)
	}
	if !passed {
		os.Exit(1)
	}
}

func runMain(ctx context.Context, args []string) (bool, error) {
	cfg := config.DefaultConfig(os.Getenv)
	fs := flag.NewFlagSet("spanner_graph_e2e", flag.ContinueOnError)
	cfg.BindFlags(fs)
	if err := fs.Parse(args); err != nil {
		return false, err
	}
	if err := cfg.Validate(); err != nil {
		return false, err
	}

	if cfg.DryRun {
		return runDryRun(ctx, cfg)
	}
	if cfg.ReportOnly {
		return runReportOnly(cfg)
	}

	res, err := e2e.RunLiveSuite(ctx, cfg)
	if res != nil {
		if cfg.ReportOutPath != "" {
			base, bErr := report.LoadPostgresBaseline(cfg.BaselineReportPath)
			if bErr != nil {
				return false, bErr
			}
			md := report.RenderMarkdown(res, base, cfg.RawOutputDir)
			if wErr := writeReportFile(cfg.ReportOutPath, md); wErr != nil {
				return false, wErr
			}
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(res)
	}
	if err != nil {
		return false, err
	}
	return res.AllPassed, nil
}

type dryRunPlan struct {
	Mode              string                    `json:"mode"`
	RunID             string                    `json:"run_id"`
	ClusterContext    string                    `json:"cluster_context"`
	RawOutputDir      string                    `json:"raw_output_dir"`
	ChartDir          string                    `json:"chart_dir"`
	ChartDirExists    bool                      `json:"chart_dir_exists"`
	ProtoDir          string                    `json:"proto_dir"`
	SpannerTarget     string                    `json:"spanner_target"`
	SpannerDatabase   string                    `json:"spanner_database"`
	SpannerSampleCmd  []string                  `json:"spanner_sample_cmd"`
	GCSBucket         string                    `json:"gcs_bucket"`
	Concurrency       int                       `json:"concurrency"`
	CommitsPerSandbox int                       `json:"commits_per_sandbox"`
	ReconcileRounds   int                       `json:"reconcile_rounds"`
	CommitChainDepth  int                       `json:"commit_chain_depth"`
	HelmVariants      []string                  `json:"helm_variants"`
	Probes            []string                  `json:"probes"`
	Tools             map[string]string         `json:"tools"`
	BaselineRunID     string                    `json:"baseline_run_id"`
	HelmOfflineResult *helm_checks.MatrixResult `json:"helm_offline_result,omitempty"`
}

func runDryRun(ctx context.Context, cfg config.Config) (bool, error) {
	tools := map[string]string{}
	for name, bin := range map[string]string{
		"kubectl":     cfg.KubectlBin,
		"helm":        cfg.HelmBin,
		"kubeconform": nonEmptyBin(cfg.KubeconformBin, "kubeconform"),
		"grpcurl":     cfg.GrpcurlBin,
		"gcloud":      cfg.GcloudBin,
	} {
		if path, err := exec.LookPath(bin); err == nil {
			tools[name] = path
		} else {
			tools[name] = "not found on PATH"
		}
	}

	_, chartErr := os.Stat(cfg.ChartDir)
	variants := helm_checks.StandardVariants(cfg.GCSBucket)
	variantLabels := make([]string, 0, len(variants))
	for _, v := range variants {
		variantLabels = append(variantLabels, v.Label)
	}

	spanCLI := spanner_cli.NewClient(spanner_cli.Client{
		KubectlBin:         cfg.KubectlBin,
		KubeContext:        cfg.ClusterContext,
		Namespace:          cfg.SpannerNamespace,
		Pod:                cfg.SpannerPod,
		SpannerBin:         cfg.SpannerBinary,
		Database:           cfg.SpannerDatabase,
		DeploymentEndpoint: cfg.SpannerCLIEndpoint,
	})
	sampleCmd := append([]string{cfg.KubectlBin}, spanCLI.BuildExecArgs(spanCLI.BuildExecuteSQLArgs(
		fmt.Sprintf("GRAPH %s MATCH (p:Project) RETURN COUNT(p) AS project_count", cfg.MetadataGraphName),
	)...)...)

	base, bErr := report.LoadPostgresBaseline(cfg.BaselineReportPath)
	if bErr != nil {
		return false, bErr
	}
	baseRunID := ""
	if base != nil {
		baseRunID = base.RunID
	}
	plan := dryRunPlan{
		Mode:              "dry-run",
		RunID:             cfg.RunID,
		ClusterContext:    cfg.ClusterContext,
		RawOutputDir:      cfg.RawOutputDir,
		ChartDir:          cfg.ChartDir,
		ChartDirExists:    chartErr == nil,
		ProtoDir:          cfg.ProtoDir,
		SpannerTarget:     fmt.Sprintf("%s/%s (%s)", cfg.SpannerNamespace, cfg.SpannerPod, cfg.SpannerEndpoint),
		SpannerDatabase:   cfg.SpannerDatabaseURI(),
		SpannerSampleCmd:  sampleCmd,
		GCSBucket:         "gs://" + cfg.GCSBucket,
		Concurrency:       cfg.Concurrency,
		CommitsPerSandbox: cfg.CommitsPerSandbox,
		ReconcileRounds:   cfg.ReconcileRounds,
		CommitChainDepth:  cfg.CommitChainDepth,
		HelmVariants:      variantLabels,
		Probes: []string{
			"1. Spanner Omni 3/3 pod readiness + JjServerMetadataGraph & MetaProvenanceGraph DDL",
			"2. jj-server :50052/graphz + jj-meta MetaProvenanceGraph live write & multi-hop ISO GQL",
			"3. jj-lite & jj commit chains + jj-server /graph/{ancestors,tree-objects,commit-parents} ISO GQL traversals",
			"4. 20-sandbox concurrent commits + native Go gRPC lock-free ReconcileOpHeads",
			"5. 24 MB Linux 7.4-rc5 blob cold read (VmRSS delta) + server-readback SHA-1 & SHA-256 Git OID parity",
			"6. Live GCS CRUD & round-trip + local blobstore smoke + bazel.enabled=false live check",
			"7. Security & auth probes (unauth, cross-owner, cross-project, jjscs1., RBAC/NetPol, hardening)",
		},
		Tools:         tools,
		BaselineRunID: baseRunID,
	}

	ok := true
	if cfg.CheckHelmOffline {
		hRes, hErr := helm_checks.RunHelmMatrixChecks(ctx, helm_checks.Options{
			HelmBin:        cfg.HelmBin,
			KubeconformBin: cfg.KubeconformBin,
			ChartDir:       cfg.ChartDir,
			Namespace:      cfg.SystemNamespace,
			GCSBucket:      cfg.GCSBucket,
			ValuesFiles:    cfg.ValuesFiles,
			ExtraSetArgs:   cfg.ExtraHelmSet,
			OutDir:         filepath.Join(cfg.RawOutputDir, "helm-dry-run"),
		})
		plan.HelmOfflineResult = &hRes
		if hErr != nil || !hRes.Passed {
			ok = false
		}
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(plan); err != nil {
		return false, err
	}
	return ok, nil
}

func runReportOnly(cfg config.Config) (bool, error) {
	res, err := report.LoadRunResultFromDir(cfg.RawOutputDir)
	if err != nil {
		return false, err
	}
	base, err := report.LoadPostgresBaseline(cfg.BaselineReportPath)
	if err != nil {
		return false, err
	}
	md := report.RenderMarkdown(res, base, cfg.RawOutputDir)
	if cfg.ReportOutPath != "" {
		if err := writeReportFile(cfg.ReportOutPath, md); err != nil {
			return false, err
		}
		return res.AllPassed, nil
	}
	_, err = os.Stdout.WriteString(md)
	return res.AllPassed, err
}

func writeReportFile(path, content string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("creating report parent dir: %w", err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		return fmt.Errorf("writing report %q: %w", path, err)
	}
	return nil
}

func nonEmptyBin(v, fallback string) string {
	if v != "" {
		return v
	}
	return fallback
}
