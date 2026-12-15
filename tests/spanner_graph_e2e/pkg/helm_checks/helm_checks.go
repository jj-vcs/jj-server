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

// Package helm_checks verifies jj-server Helm v3 chart rendering, strict
// validation guards, and live cluster deployment invariants across
// bazel.enabled={true,false}, storage.datastore=spanner-graph, and
// storage.blobstore={minio,gcs,local}.
package helm_checks

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/config"
)

// VariantSpec defines one Helm configuration variant verified by the harness.
type VariantSpec struct {
	ID                  string   `json:"id"`
	Label               string   `json:"label"`
	SetArgs             []string `json:"set_args"`
	ExpectBazelEnabled  bool     `json:"expect_bazel_enabled"`
	ExpectedDatastore   string   `json:"expected_datastore"`
	ExpectedBlobstore   string   `json:"expected_blobstore"`
	ExpectedGCSBucket   string   `json:"expected_gcs_bucket,omitempty"`
	ExpectSpannerEgress bool     `json:"expect_spanner_egress"`
	ExpectGCSEgress     bool     `json:"expect_gcs_egress"`
	ExpectNoCNPG        bool     `json:"expect_no_cnpg"`
}

// ForbiddenMatch records one disallowed pattern match in rendered manifests.
type ForbiddenMatch struct {
	Line    int    `json:"line"`
	Pattern string `json:"pattern"`
	Snippet string `json:"snippet"`
}

// VariantResult records real `helm lint`, `helm template`, `kubeconform`, and
// semantic YAML audit outcomes for one VariantSpec.
type VariantResult struct {
	Variant                 VariantSpec      `json:"variant"`
	LintPassed              bool             `json:"lint_passed"`
	TemplatePassed          bool             `json:"template_passed"`
	KubeconformChecked      bool             `json:"kubeconform_checked"`
	KubeconformPassed       bool             `json:"kubeconform_passed"`
	ResourceCount           int              `json:"resource_count"`
	StrictAuthVerified      bool             `json:"strict_auth_verified"`
	HardenedSecurityChecked bool             `json:"hardened_security_checked"`
	ZeroBazelRefsVerified   bool             `json:"zero_bazel_refs_verified"`
	SpannerEgressVerified   bool             `json:"spanner_egress_verified"`
	GCSEgressVerified       bool             `json:"gcs_egress_verified"`
	NoCNPGVerified          bool             `json:"no_cnpg_verified"`
	ForbiddenMatches        []ForbiddenMatch `json:"forbidden_matches,omitempty"`
	Passed                  bool             `json:"passed"`
	Reasons                 []string         `json:"reasons,omitempty"`
}

// NegativeGuardResult records one invalid Helm override that MUST fail render.
type NegativeGuardResult struct {
	ID       string   `json:"id"`
	SetArgs  []string `json:"set_args"`
	Rejected bool     `json:"rejected"`
	Detail   string   `json:"detail,omitempty"`
}

// MatrixResult summarizes all Helm chart variant and negative guard checks.
type MatrixResult struct {
	ChartDir       string                `json:"chart_dir"`
	DeployMode     string                `json:"deploy_mode"` // "helm-upgrade" | "template-only"
	Variants       []VariantResult       `json:"variants"`
	NegativeGuards []NegativeGuardResult `json:"negative_guards"`
	Passed         bool                  `json:"passed"`
	Reasons        []string              `json:"reasons,omitempty"`
}

// LiveBazelDisabledResult captures live cluster verification of a `bazel.enabled=false` release.
type LiveBazelDisabledResult struct {
	Namespace                   string   `json:"namespace"`
	BazelRBEPodCount            int      `json:"bazel_rbe_pod_count"`
	BazelBuildPodCount          int      `json:"bazel_build_pod_count"`
	BazelBuildDeploymentCount   int      `json:"bazel_build_deployment_count"`
	JJServerPod                 string   `json:"jj_server_pod,omitempty"`
	JJServerHealthzStatus       int      `json:"jj_server_healthz_status"`
	JJServerBazelDisabledConfig bool     `json:"jj_server_bazel_disabled_config"`
	ZeroBazelBuildDialErrors    bool     `json:"zero_bazel_build_dial_errors"`
	Passed                      bool     `json:"passed"`
	Reasons                     []string `json:"reasons,omitempty"`
}

// Options configures offline Helm check execution.
type Options struct {
	HelmBin        string
	KubeconformBin string
	ChartDir       string
	Namespace      string
	GCSBucket      string
	ValuesFiles    []string
	ExtraSetArgs   []string
	OutDir         string
}

type forbiddenPattern struct {
	name string
	re   *regexp.Regexp
}

var forbiddenBazelPatterns = []forbiddenPattern{
	{name: "bazel-build", re: regexp.MustCompile(`(?i)\bbazel-build\b`)},
	{name: "bazelCas", re: regexp.MustCompile(`(?i)\bbazelCas\b`)},
	{name: "BAZEL_CAS_", re: regexp.MustCompile(`(?i)BAZEL_CAS_`)},
	{name: "bazel-build-frontend", re: regexp.MustCompile(`(?i)\bbazel-build-frontend\b`)},
	{name: "bazel-build-storage", re: regexp.MustCompile(`(?i)\bbazel-build-storage\b`)},
	{name: "bazel-build-scheduler", re: regexp.MustCompile(`(?i)\bbazel-build-scheduler\b`)},
	{name: "bazel-build-worker", re: regexp.MustCompile(`(?i)\bbazel-build-worker\b`)},
}

var (
	reYAMLKind            = regexp.MustCompile(`^\s*kind:\s*([A-Za-z0-9_.-]+)`)
	reYAMLName            = regexp.MustCompile(`^\s*name:\s*["']?([A-Za-z0-9_.-]+)["']?`)
	reYAMLAuthMode        = regexp.MustCompile(`^\s*(?:JJ_SERVER_AUTH_MODE|AUTH_MODE):\s*["']?([A-Za-z0-9_-]+)["']?`)
	reYAMLStoreBackend    = regexp.MustCompile(`^\s*(?:JJ_SERVER_STORE|STORE_BACKEND|DB_DRIVER):\s*["']?([A-Za-z0-9_-]+)["']?`)
	reYAMLBlobBackend     = regexp.MustCompile(`^\s*(?:BLOB_STORE_BACKEND|PAYLOAD_STORE_BACKEND):\s*["']?([A-Za-z0-9_-]+)["']?`)
	reYAMLBazelEnabled    = regexp.MustCompile(`^\s*BAZEL_ENABLED:\s*["']?([A-Za-z0-9_-]+)["']?`)
	reYAMLGCSBucket       = regexp.MustCompile(`^\s*GCS_BUCKET:\s*["']?([^\s"']+)["']?`)
	reYAMLSpannerEP       = regexp.MustCompile(`^\s*SPANNER_ENDPOINT:\s*["']?([^\s"']+)["']?`)
	reYAMLSpannerDB       = regexp.MustCompile(`^\s*SPANNER_DATABASE:\s*["']?([^\s"']+)["']?`)
	reYAMLSpannerGraph    = regexp.MustCompile(`^\s*SPANNER_GRAPH_NAME:\s*["']?([^\s"']+)["']?`)
	reYAMLReadOnlyRoot    = regexp.MustCompile(`^\s*readOnlyRootFilesystem:\s*(true|false)`)
	reYAMLRunAsNonRoot    = regexp.MustCompile(`^\s*runAsNonRoot:\s*(true|false)`)
	reYAMLPrivEsc         = regexp.MustCompile(`^\s*allowPrivilegeEscalation:\s*(true|false)`)
	reBazelBuildDialError = regexp.MustCompile(`(?i)(?:dial.*bazel-build|bazel-build.*connection refused|bazel-build.*unavailable)`)
)

// StandardVariants returns the 5 required Helm chart variants verified by CL 15.
func StandardVariants(gcsBucket string) []VariantSpec {
	bucket := strings.TrimSpace(gcsBucket)
	if bucket == "" {
		bucket = config.DefaultGCSBucket
	}
	return []VariantSpec{
		{
			ID:                 "default_bazel_postgres_minio",
			Label:              "default (bazel=true, postgres, minio)",
			SetArgs:            nil,
			ExpectBazelEnabled: true,
			ExpectedDatastore:  "postgres",
			ExpectedBlobstore:  "minio",
		},
		{
			ID:                 "bazel_disabled",
			Label:              "bazel.enabled=false",
			SetArgs:            []string{"bazel.enabled=false"},
			ExpectBazelEnabled: false,
			ExpectedDatastore:  "postgres",
			ExpectedBlobstore:  "minio",
		},
		{
			ID:                  "spanner_graph_minio",
			Label:               "spanner-graph + minio",
			SetArgs:             []string{"storage.datastore=spanner-graph", "storage.blobstore=minio"},
			ExpectBazelEnabled:  true,
			ExpectedDatastore:   "spanner-graph",
			ExpectedBlobstore:   "minio",
			ExpectSpannerEgress: true,
			ExpectNoCNPG:        true,
		},
		{
			ID:                  "spanner_graph_gcs",
			Label:               "spanner-graph + gcs",
			SetArgs:             []string{"storage.datastore=spanner-graph", "storage.blobstore=gcs", "storage.gcs.bucket=" + bucket},
			ExpectBazelEnabled:  true,
			ExpectedDatastore:   "spanner-graph",
			ExpectedBlobstore:   "gcs",
			ExpectedGCSBucket:   bucket,
			ExpectSpannerEgress: true,
			ExpectGCSEgress:     true,
			ExpectNoCNPG:        true,
		},
		{
			ID:                  "spanner_graph_local",
			Label:               "spanner-graph + local",
			SetArgs:             []string{"storage.datastore=spanner-graph", "storage.blobstore=local"},
			ExpectBazelEnabled:  true,
			ExpectedDatastore:   "spanner-graph",
			ExpectedBlobstore:   "local",
			ExpectSpannerEgress: true,
			ExpectNoCNPG:        true,
		},
	}
}

// HelmSupportsUpgrade reports whether helmBin includes the `upgrade` subcommand
// (Google's internal helm v3.22 build is template-only).
func HelmSupportsUpgrade(ctx context.Context, helmBin string) bool {
	if strings.TrimSpace(helmBin) == "" {
		helmBin = "helm"
	}
	_, _, code, err := execCmd(ctx, helmBin, "upgrade", "--help")
	return err == nil && code == 0
}

// RunHelmMatrixChecks runs real `helm lint --strict`, `helm template --include-crds`,
// optional `kubeconform -strict`, semantic YAML auditing, and negative schema guard tests.
func RunHelmMatrixChecks(ctx context.Context, opts Options) (MatrixResult, error) {
	helmBin := opts.HelmBin
	if strings.TrimSpace(helmBin) == "" {
		helmBin = "helm"
	}
	ns := opts.Namespace
	if strings.TrimSpace(ns) == "" {
		ns = "jj-server-system"
	}
	if opts.OutDir != "" {
		if err := config.ValidateRawOutputPath(opts.OutDir); err != nil {
			return MatrixResult{}, err
		}
		if err := os.MkdirAll(opts.OutDir, 0o755); err != nil {
			return MatrixResult{}, fmt.Errorf("creating helm check output dir: %w", err)
		}
	}

	deployMode := "template-only"
	if HelmSupportsUpgrade(ctx, helmBin) {
		deployMode = "helm-upgrade"
	}
	res := MatrixResult{
		ChartDir:   opts.ChartDir,
		DeployMode: deployMode,
	}

	kcBin := strings.TrimSpace(opts.KubeconformBin)
	if kcBin == "" {
		if found, err := exec.LookPath("kubeconform"); err == nil {
			kcBin = found
		}
	}

	var valuesArgs []string
	hasRegistry := false
	for _, vf := range opts.ValuesFiles {
		trimmed := strings.TrimSpace(vf)
		if trimmed != "" {
			valuesArgs = append(valuesArgs, "-f", trimmed)
			if !hasRegistry {
				if raw, rErr := os.ReadFile(trimmed); rErr == nil && strings.Contains(string(raw), "imageRegistry") {
					hasRegistry = true
				}
			}
		}
	}
	var baseExtraSets []string
	for _, kv := range opts.ExtraSetArgs {
		trimmed := strings.TrimSpace(kv)
		if trimmed != "" {
			if strings.HasPrefix(trimmed, "global.imageRegistry=") || strings.HasPrefix(trimmed, "imageRegistry=") {
				hasRegistry = true
			}
			baseExtraSets = append(baseExtraSets, "--set", trimmed)
		}
	}
	if !hasRegistry {
		reg := strings.TrimSpace(os.Getenv("IMAGE_REGISTRY"))
		if reg == "" {
			reg = strings.TrimSpace(os.Getenv("AR_REPO"))
		}
		if reg == "" {
			reg = "us-central1-docker.pkg.dev/my-gcp-project/jj-server"
		}
		baseExtraSets = append([]string{"--set", "global.imageRegistry=" + reg}, baseExtraSets...)
	}

	for _, spec := range StandardVariants(opts.GCSBucket) {
		vr := VariantResult{Variant: spec}
		var setArgs []string
		for _, kv := range spec.SetArgs {
			setArgs = append(setArgs, "--set", kv)
		}
		setArgs = append(setArgs, baseExtraSets...)

		// 1. Real `helm lint --strict`.
		lintArgs := append([]string{"lint", "--strict", opts.ChartDir}, valuesArgs...)
		lintArgs = append(lintArgs, setArgs...)
		_, lintErr, lintCode, err := execCmd(ctx, helmBin, lintArgs...)
		if err != nil || lintCode != 0 {
			vr.Reasons = append(vr.Reasons, fmt.Sprintf("helm lint failed (exit %d): %s", lintCode, firstLine(lintErr)))
		} else {
			vr.LintPassed = true
		}

		// 2. Real `helm template --include-crds`.
		rel := "sg-" + strings.ReplaceAll(spec.ID, "_", "-")
		tmplArgs := append([]string{"template", rel, opts.ChartDir, "--namespace", ns, "--include-crds"}, valuesArgs...)
		tmplArgs = append(tmplArgs, setArgs...)
		rendered, tmplErr, tmplCode, err := execCmd(ctx, helmBin, tmplArgs...)
		if err != nil || tmplCode != 0 {
			vr.Reasons = append(vr.Reasons, fmt.Sprintf("helm template failed (exit %d): %s", tmplCode, firstLine(tmplErr)))
			res.Variants = append(res.Variants, vr)
			res.Reasons = append(res.Reasons, fmt.Sprintf("variant %s: template failed", spec.ID))
			continue
		}
		vr.TemplatePassed = true

		// Write rendered YAML outside the repository for kubeconform and audit provenance.
		var renderFile string
		if opts.OutDir != "" {
			renderFile = filepath.Join(opts.OutDir, "helm_"+spec.ID+".yaml")
			if err := os.WriteFile(renderFile, []byte(rendered), 0o644); err != nil {
				return res, fmt.Errorf("writing rendered YAML %q: %w", renderFile, err)
			}
		} else {
			tmp, tmpErr := os.CreateTemp("", "sg-helm-*.yaml")
			if tmpErr != nil {
				return res, fmt.Errorf("creating temp YAML: %w", tmpErr)
			}
			renderFile = tmp.Name()
			_, _ = tmp.WriteString(rendered)
			_ = tmp.Close()
			defer os.Remove(renderFile)
		}

		// 3. Optional real `kubeconform -strict`.
		if kcBin != "" {
			vr.KubeconformChecked = true
			_, kcErr, kcCode, kcRunErr := execCmd(ctx, kcBin, "-strict", "-summary", "-ignore-missing-schemas", renderFile)
			if kcRunErr != nil || kcCode != 0 {
				vr.Reasons = append(vr.Reasons, fmt.Sprintf("kubeconform failed (exit %d): %s", kcCode, firstLine(kcErr)))
			} else {
				vr.KubeconformPassed = true
			}
		}

		// 4. Deterministic semantic YAML audit.
		audit := AuditRenderedYAML(rendered, spec)
		vr.ResourceCount = audit.ResourceCount
		vr.StrictAuthVerified = audit.StrictAuthVerified
		vr.HardenedSecurityChecked = audit.HardenedSecurityChecked
		vr.ZeroBazelRefsVerified = audit.ZeroBazelRefsVerified
		vr.SpannerEgressVerified = audit.SpannerEgressVerified
		vr.GCSEgressVerified = audit.GCSEgressVerified
		vr.NoCNPGVerified = audit.NoCNPGVerified
		vr.ForbiddenMatches = audit.ForbiddenMatches
		vr.Reasons = append(vr.Reasons, audit.Reasons...)

		vr.Passed = len(vr.Reasons) == 0 && vr.LintPassed && vr.TemplatePassed && (!vr.KubeconformChecked || vr.KubeconformPassed)
		if !vr.Passed {
			res.Reasons = append(res.Reasons, fmt.Sprintf("variant %s: %s", spec.ID, strings.Join(vr.Reasons, "; ")))
		}
		res.Variants = append(res.Variants, vr)
	}

	// 5. Negative schema guard checks (invalid configurations must fail `helm template`).
	negCases := []struct {
		id      string
		setArgs []string
	}{
		{
			id:      "gcs_without_bucket",
			setArgs: []string{"storage.blobstore=gcs", "storage.gcs.bucket="},
		},
		{
			id:      "permissive_auth_rejected",
			setArgs: []string{"security.authMode=permissive"},
		},
		{
			id:      "invalid_datastore_rejected",
			setArgs: []string{"storage.datastore=mysql"},
		},
		{
			id:      "pro_agy_model_rejected",
			setArgs: []string{"demoHarness.agyModel=gemini-2.5-pro"},
		},
	}
	for _, nc := range negCases {
		args := append([]string{"template", "sg-neg", opts.ChartDir, "--namespace", ns}, valuesArgs...)
		args = append(args, baseExtraSets...)
		for _, kv := range nc.setArgs {
			args = append(args, "--set", kv)
		}
		_, errOut, code, runErr := execCmd(ctx, helmBin, args...)
		rejected := runErr != nil || code != 0
		ng := NegativeGuardResult{
			ID:       nc.id,
			SetArgs:  nc.setArgs,
			Rejected: rejected,
			Detail:   firstLine(errOut),
		}
		if !rejected {
			ng.Detail = "helm template unexpectedly succeeded"
			res.Reasons = append(res.Reasons, fmt.Sprintf("negative guard %s did not fail", nc.id))
		}
		res.NegativeGuards = append(res.NegativeGuards, ng)
	}

	res.Passed = len(res.Reasons) == 0
	return res, nil
}

// AuditResult holds deterministic semantic audit outcomes over rendered Helm YAML.
type AuditResult struct {
	ResourceCount           int
	StrictAuthVerified      bool
	HardenedSecurityChecked bool
	ZeroBazelRefsVerified   bool
	SpannerEgressVerified   bool
	GCSEgressVerified       bool
	NoCNPGVerified          bool
	ForbiddenMatches        []ForbiddenMatch
	Reasons                 []string
}

// AuditRenderedYAML performs strict offline verification on a multi-document
// rendered Helm YAML stream without external dependencies.
func AuditRenderedYAML(yamlContent string, spec VariantSpec) AuditResult {
	audit := AuditResult{
		StrictAuthVerified:      true,
		HardenedSecurityChecked: true,
		ZeroBazelRefsVerified:   true,
		SpannerEgressVerified:   !spec.ExpectSpannerEgress,
		GCSEgressVerified:       !spec.ExpectGCSEgress,
		NoCNPGVerified:          true,
	}

	var (
		sawAuthMode       bool
		sawBazelFalse     bool
		sawBuildResource  bool
		sawDatastoreMatch bool
		sawBlobstoreMatch bool
		sawGCSBucketMatch bool
		sawSpannerEnv     bool
		sawSpannerNetPol  bool
		sawGCSNetPol443   bool
		sawGCSNetPolMeta  bool
		sawCNPGCluster    bool
		sawReadOnlyRoot   bool
	)

	docs := splitYAMLDocuments(yamlContent)
	var nonCRDDocs []string
	for _, doc := range docs {
		kind := extractDocumentKind(doc)
		if kind == "" {
			continue
		}
		audit.ResourceCount++
		if kind != "CustomResourceDefinition" {
			nonCRDDocs = append(nonCRDDocs, doc)
		}
		name := extractDocumentName(doc)
		lowerName := strings.ToLower(name)

		if kind == "Cluster" && strings.Contains(lowerName, "pg") && !strings.HasPrefix(lowerName, "bazel-build-") {
			sawCNPGCluster = true
		}
		if strings.Contains(lowerName, "bazel-build") {
			sawBuildResource = true
		}
		if kind == "NetworkPolicy" {
			if strings.Contains(doc, "spanner-ns") && strings.Contains(doc, "15000") {
				sawSpannerNetPol = true
			}
			if strings.Contains(doc, "443") && (strings.Contains(lowerName, "jj-server") || strings.Contains(lowerName, "jj-meta") || strings.Contains(lowerName, "gcs")) {
				sawGCSNetPol443 = true
			}
			if strings.Contains(doc, "169.254.169.254") {
				sawGCSNetPolMeta = true
			}
		}

		for _, line := range strings.Split(doc, "\n") {
			trimmed := strings.TrimSpace(line)
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				continue
			}
			if m := reYAMLAuthMode.FindStringSubmatch(line); len(m) == 2 {
				sawAuthMode = true
				if !strings.EqualFold(m[1], "strict") {
					audit.StrictAuthVerified = false
					audit.Reasons = append(audit.Reasons, fmt.Sprintf("non-strict auth mode %q in %s/%s", m[1], kind, name))
				}
			}
			if m := reYAMLReadOnlyRoot.FindStringSubmatch(line); len(m) == 2 {
				sawReadOnlyRoot = true
				if m[1] == "false" {
					audit.HardenedSecurityChecked = false
					audit.Reasons = append(audit.Reasons, fmt.Sprintf("readOnlyRootFilesystem=false in %s/%s", kind, name))
				}
			}
			if m := reYAMLRunAsNonRoot.FindStringSubmatch(line); len(m) == 2 && m[1] == "false" {
				audit.HardenedSecurityChecked = false
				audit.Reasons = append(audit.Reasons, fmt.Sprintf("runAsNonRoot=false in %s/%s", kind, name))
			}
			if m := reYAMLPrivEsc.FindStringSubmatch(line); len(m) == 2 && m[1] == "true" {
				audit.HardenedSecurityChecked = false
				audit.Reasons = append(audit.Reasons, fmt.Sprintf("allowPrivilegeEscalation=true in %s/%s", kind, name))
			}
			if m := reYAMLBazelEnabled.FindStringSubmatch(line); len(m) == 2 && strings.EqualFold(m[1], "false") {
				sawBazelFalse = true
			}
			if m := reYAMLStoreBackend.FindStringSubmatch(line); len(m) == 2 {
				val := strings.ToLower(m[1])
				if val == strings.ToLower(spec.ExpectedDatastore) {
					sawDatastoreMatch = true
				}
			}
			if m := reYAMLBlobBackend.FindStringSubmatch(line); len(m) == 2 {
				val := strings.ToLower(m[1])
				if val == strings.ToLower(spec.ExpectedBlobstore) || (spec.ExpectedBlobstore == "minio" && val == "s3") {
					sawBlobstoreMatch = true
				}
			}
			if m := reYAMLGCSBucket.FindStringSubmatch(line); len(m) == 2 && spec.ExpectedGCSBucket != "" {
				if m[1] == spec.ExpectedGCSBucket {
					sawGCSBucketMatch = true
				}
			}
			if reYAMLSpannerEP.MatchString(line) || reYAMLSpannerDB.MatchString(line) || reYAMLSpannerGraph.MatchString(line) {
				sawSpannerEnv = true
			}
		}
	}

	if audit.ResourceCount == 0 {
		audit.Reasons = append(audit.Reasons, "helm template rendered 0 Kubernetes resources")
	}
	if !sawAuthMode {
		audit.StrictAuthVerified = false
		audit.Reasons = append(audit.Reasons, "rendered YAML missing strict auth mode configuration")
	}
	if !sawReadOnlyRoot {
		audit.HardenedSecurityChecked = false
		audit.Reasons = append(audit.Reasons, "rendered YAML missing readOnlyRootFilesystem hardening")
	}

	if !spec.ExpectBazelEnabled {
		matches := ScanForbiddenBazelRefs(strings.Join(nonCRDDocs, "\n---\n"))
		audit.ForbiddenMatches = matches
		audit.ZeroBazelRefsVerified = len(matches) == 0 && !sawBuildResource
		if !audit.ZeroBazelRefsVerified {
			audit.Reasons = append(audit.Reasons, fmt.Sprintf("found %d forbidden bazel-build/bazelCas reference(s) when bazel.enabled=false", len(matches)))
		}
		if !sawBazelFalse {
			audit.Reasons = append(audit.Reasons, "rendered YAML missing BAZEL_ENABLED=false when bazel.enabled=false")
		}
	} else if !sawBuildResource {
		audit.Reasons = append(audit.Reasons, "expected bazel-build resources when bazel.enabled=true")
	}

	if spec.ExpectedDatastore != "" && !sawDatastoreMatch {
		audit.Reasons = append(audit.Reasons, fmt.Sprintf("rendered YAML missing datastore %q env/config", spec.ExpectedDatastore))
	}
	if spec.ExpectedBlobstore != "" && !sawBlobstoreMatch {
		audit.Reasons = append(audit.Reasons, fmt.Sprintf("rendered YAML missing blobstore %q env/config", spec.ExpectedBlobstore))
	}
	if spec.ExpectedGCSBucket != "" && !sawGCSBucketMatch {
		audit.Reasons = append(audit.Reasons, fmt.Sprintf("rendered YAML missing GCS_BUCKET=%q", spec.ExpectedGCSBucket))
	}
	if spec.ExpectSpannerEgress {
		audit.SpannerEgressVerified = sawSpannerEnv && sawSpannerNetPol
		if !sawSpannerEnv {
			audit.Reasons = append(audit.Reasons, "rendered YAML missing SPANNER_ENDPOINT/SPANNER_DATABASE/SPANNER_GRAPH_NAME")
		}
		if !sawSpannerNetPol {
			audit.Reasons = append(audit.Reasons, "rendered YAML missing NetworkPolicy egress to spanner-ns port 15000")
		}
	}
	if spec.ExpectGCSEgress {
		audit.GCSEgressVerified = sawGCSNetPol443 && sawGCSNetPolMeta
		if !sawGCSNetPol443 {
			audit.Reasons = append(audit.Reasons, "rendered YAML missing NetworkPolicy HTTPS 443 egress for GCS")
		}
		if !sawGCSNetPolMeta {
			audit.Reasons = append(audit.Reasons, "rendered YAML missing NetworkPolicy GCE metadata 169.254.169.254 egress for GCS")
		}
	}
	if spec.ExpectNoCNPG {
		audit.NoCNPGVerified = !sawCNPGCluster
		if sawCNPGCluster {
			audit.Reasons = append(audit.Reasons, "local CNPG Postgres Cluster should be omitted when storage.datastore=spanner-graph")
		}
	}
	return audit
}

// ScanForbiddenBazelRefs scans rendered YAML for any bazel-build or bazelCas reference.
func ScanForbiddenBazelRefs(yamlContent string) []ForbiddenMatch {
	var found []ForbiddenMatch
	for idx, line := range strings.Split(yamlContent, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || trimmed == "---" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		for _, pat := range forbiddenBazelPatterns {
			if pat.re.MatchString(line) {
				snippet := trimmed
				if len(snippet) > 160 {
					snippet = snippet[:160] + "..."
				}
				found = append(found, ForbiddenMatch{
					Line:    idx + 1,
					Pattern: pat.name,
					Snippet: snippet,
				})
				break
			}
		}
	}
	return found
}

// VerifyLiveBazelDisabledDeployment verifies a live Kubernetes namespace deployed
// with `bazel.enabled=false` has 0 bazel-build RBE pods, 0 bazel-build pods/deployments,
// BAZEL_ENABLED=false with zero BAZEL_CAS_* keys in jj-server-config, and a healthy
// jj-server serving :50052/healthz without dialing bazel-build.
func VerifyLiveBazelDisabledDeployment(ctx context.Context, kubectlBin, kubeContext, namespace string) (LiveBazelDisabledResult, error) {
	if strings.TrimSpace(kubectlBin) == "" {
		kubectlBin = "kubectl"
	}
	res := LiveBazelDisabledResult{
		Namespace:                namespace,
		ZeroBazelBuildDialErrors: true,
	}
	if strings.TrimSpace(namespace) == "" {
		res.Reasons = append(res.Reasons, "bazel-disabled namespace not configured")
		return res, fmt.Errorf("bazel-disabled namespace must not be empty")
	}

	baseArgs := kubectlBaseArgs(kubeContext)
	// 1. Inspect all pods in namespace.
	podArgs := append(append([]string{}, baseArgs...), "-n", namespace, "get", "pods", "-o", "json")
	podOut, podErr, podCode, err := execCmd(ctx, kubectlBin, podArgs...)
	if err != nil || podCode != 0 {
		res.Reasons = append(res.Reasons, fmt.Sprintf("get pods in %s failed: %s", namespace, firstLine(podErr)))
		return res, fmt.Errorf("get pods in %s: %s", namespace, firstLine(podErr))
	}
	var pods struct {
		Items []struct {
			Metadata struct {
				Name   string            `json:"name"`
				Labels map[string]string `json:"labels"`
			} `json:"metadata"`
			Status struct {
				Phase string `json:"phase"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(podOut), &pods); err != nil {
		return res, fmt.Errorf("decoding pods JSON: %w", err)
	}
	for _, p := range pods.Items {
		lower := strings.ToLower(p.Metadata.Name)
		if p.Metadata.Labels["app"] == "bazel-build" || lower == "bazel-build" {
			res.BazelBuildPodCount++
		} else if strings.HasPrefix(lower, "bazel-build-") {
			res.BazelRBEPodCount++
		}
		isJJServer := p.Metadata.Labels["app"] == "jj-server" ||
			(strings.HasPrefix(lower, "jj-server-") && !strings.HasPrefix(lower, "jj-server-operator") && !strings.HasPrefix(lower, "jj-server-migrate"))
		if res.JJServerPod == "" && isJJServer && p.Status.Phase == "Running" {
			res.JJServerPod = p.Metadata.Name
		}
	}
	if res.BazelRBEPodCount > 0 {
		res.Reasons = append(res.Reasons, fmt.Sprintf("found %d bazel-build RBE pod(s) in bazel.enabled=false namespace %s", res.BazelRBEPodCount, namespace))
	}
	if res.BazelBuildPodCount > 0 {
		res.Reasons = append(res.Reasons, fmt.Sprintf("found %d bazel-build pod(s) in bazel.enabled=false namespace %s", res.BazelBuildPodCount, namespace))
	}

	// 2. Inspect deployments to confirm zero bazel-build deployment.
	depArgs := append(append([]string{}, baseArgs...), "-n", namespace, "get", "deployments", "-o", "json")
	depOut, _, depCode, depErr := execCmd(ctx, kubectlBin, depArgs...)
	if depErr == nil && depCode == 0 {
		var deps struct {
			Items []struct {
				Metadata struct {
					Name string `json:"name"`
				} `json:"metadata"`
			} `json:"items"`
		}
		if json.Unmarshal([]byte(depOut), &deps) == nil {
			for _, d := range deps.Items {
				lower := strings.ToLower(d.Metadata.Name)
				if strings.Contains(lower, "bazel-build") {
					res.BazelBuildDeploymentCount++
				}
			}
		}
	}
	if res.BazelBuildDeploymentCount > 0 {
		res.Reasons = append(res.Reasons, fmt.Sprintf("found %d bazel-build deployment(s) in %s", res.BazelBuildDeploymentCount, namespace))
	}

	// 3. Verify jj-server-config ConfigMap sets BAZEL_ENABLED=false and omits BAZEL_CAS_* keys.
	cmArgs := append(append([]string{}, baseArgs...), "-n", namespace, "get", "configmap", "jj-server-config", "-o", "json")
	cmOut, cmErr, cmCode, cmExecErr := execCmd(ctx, kubectlBin, cmArgs...)
	if cmExecErr != nil || cmCode != 0 {
		res.Reasons = append(res.Reasons, fmt.Sprintf("get configmap jj-server-config in %s failed: %s", namespace, firstLine(cmErr)))
	} else {
		var cm struct {
			Data map[string]string `json:"data"`
		}
		if err := json.Unmarshal([]byte(cmOut), &cm); err != nil {
			res.Reasons = append(res.Reasons, fmt.Sprintf("decoding jj-server-config JSON: %v", err))
		} else {
			bazelEnabledVal := strings.TrimSpace(cm.Data["BAZEL_ENABLED"])
			var strayCasKeys []string
			for k := range cm.Data {
				if strings.HasPrefix(strings.ToUpper(k), "BAZEL_CAS_") {
					strayCasKeys = append(strayCasKeys, k)
				}
			}
			if !strings.EqualFold(bazelEnabledVal, "false") {
				res.Reasons = append(res.Reasons, fmt.Sprintf("jj-server-config BAZEL_ENABLED=%q (want \"false\")", bazelEnabledVal))
			}
			if len(strayCasKeys) > 0 {
				res.Reasons = append(res.Reasons, fmt.Sprintf("jj-server-config contains stray BAZEL_CAS_* keys: %s", strings.Join(strayCasKeys, ", ")))
			}
			res.JJServerBazelDisabledConfig = strings.EqualFold(bazelEnabledVal, "false") && len(strayCasKeys) == 0
		}
	}

	// 4. Verify jj-server pod logs & live :50052/healthz via port-forward.
	if res.JJServerPod == "" {
		res.Reasons = append(res.Reasons, fmt.Sprintf("no running jj-server pod found in %s", namespace))
	} else {
		logArgs := append(append([]string{}, baseArgs...), "-n", namespace, "logs", res.JJServerPod, "--tail=250")
		logOut, logErr, _, _ := execCmd(ctx, kubectlBin, logArgs...)
		combinedLogs := logOut + "\n" + logErr
		if reBazelBuildDialError.MatchString(combinedLogs) {
			res.ZeroBazelBuildDialErrors = false
			res.Reasons = append(res.Reasons, "jj-server logs contain bazel-build dial/connection errors")
		}

		// Port-forward to jj-server:50052 and probe /healthz.
		statusH, pfErr := probeJJServerHealthzHTTP(ctx, kubectlBin, kubeContext, namespace, res.JJServerPod)
		res.JJServerHealthzStatus = statusH
		if pfErr != nil {
			res.Reasons = append(res.Reasons, fmt.Sprintf("jj-server HTTP probe failed: %v", pfErr))
		} else if statusH != http.StatusOK {
			res.Reasons = append(res.Reasons, fmt.Sprintf("jj-server /healthz returned HTTP %d (want 200)", statusH))
		}
	}

	res.Passed = len(res.Reasons) == 0 && res.BazelRBEPodCount == 0 && res.BazelBuildPodCount == 0 &&
		res.BazelBuildDeploymentCount == 0 && res.JJServerHealthzStatus == http.StatusOK &&
		res.JJServerBazelDisabledConfig && res.ZeroBazelBuildDialErrors
	return res, nil
}

func probeJJServerHealthzHTTP(ctx context.Context, kubectlBin, kubeContext, namespace, podName string) (int, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	port := lis.Addr().(*net.TCPAddr).Port
	_ = lis.Close()

	pfCtx, pfCancel := context.WithCancel(context.Background())
	defer pfCancel()
	args := append(kubectlBaseArgs(kubeContext), "-n", namespace, "port-forward", "pod/"+podName, fmt.Sprintf("%d:50052", port))
	cmd := exec.CommandContext(pfCtx, kubectlBin, args...)
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	defer func() {
		pfCancel()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	deadline := time.Now().Add(20 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		conn, dErr := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if dErr == nil {
			_ = conn.Close()
			ready = true
			break
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
	if !ready {
		return 0, fmt.Errorf("port-forward to %s/%s:50052 timed out", namespace, podName)
	}

	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "http://"+addr+"/healthz", nil)
	if err != nil {
		return 0, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, nil
}

func splitYAMLDocuments(yamlContent string) []string {
	var docs []string
	var cur strings.Builder
	for _, line := range strings.Split(yamlContent, "\n") {
		if strings.TrimSpace(line) == "---" {
			if cur.Len() > 0 {
				docs = append(docs, cur.String())
				cur.Reset()
			}
			continue
		}
		cur.WriteString(line)
		cur.WriteByte('\n')
	}
	if cur.Len() > 0 {
		docs = append(docs, cur.String())
	}
	return docs
}

func extractDocumentKind(doc string) string {
	for _, line := range strings.Split(doc, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if m := reYAMLKind.FindStringSubmatch(line); len(m) == 2 {
			return m[1]
		}
	}
	return ""
}

func extractDocumentName(doc string) string {
	inMeta := false
	for _, line := range strings.Split(doc, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if strings.HasPrefix(line, "metadata:") {
			inMeta = true
			continue
		}
		if inMeta && len(line) > 0 && line[0] != ' ' && line[0] != '\t' {
			inMeta = false
		}
		if inMeta {
			if m := reYAMLName.FindStringSubmatch(line); len(m) == 2 {
				return m[1]
			}
		}
	}
	return ""
}

func kubectlBaseArgs(kubeContext string) []string {
	if strings.TrimSpace(kubeContext) == "" {
		return nil
	}
	return []string{"--context", strings.TrimSpace(kubeContext)}
}

func execCmd(ctx context.Context, name string, args ...string) (string, string, int, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	exitCode := 0
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			exitCode = -1
		}
	}
	return stdout.String(), stderr.String(), exitCode, err
}

func firstLine(s string) string {
	trimmed := strings.TrimSpace(s)
	if idx := strings.IndexByte(trimmed, '\n'); idx >= 0 {
		return strings.TrimSpace(trimmed[:idx])
	}
	return trimmed
}
