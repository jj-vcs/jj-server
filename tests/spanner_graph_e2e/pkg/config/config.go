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

// Package config defines typed run configuration, CLI flag binding,
// environment defaults, and strict outside-repository output path validation for the
// zero-mocks Spanner Graph live E2E harness.
package config

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	// SchemaVersion identifies the raw JSON result schema emitted by this suite.
	SchemaVersion = "1"

	// DefaultClusterContext is the default GKE kubectl context running jj-server and Spanner Omni.
	DefaultClusterContext = "gke_my-gcp-project_us-central1-a_jj-server"

	// DefaultSpannerNamespace is the Kubernetes namespace hosting 3-node Spanner Omni.
	DefaultSpannerNamespace = "spanner-ns"
	// DefaultSpannerPod is the primary Spanner Omni pod used for CLI queries
	// (chart v2.0.0 deploys StatefulSet spanner-a-rt on 3-node GKE installs).
	DefaultSpannerPod = "spanner-a-rt-0"
	// DefaultSpannerBinary is the official Spanner Omni CLI path inside server pods.
	DefaultSpannerBinary = "/google/spanner/bin/spanner"
	// DefaultSpannerDatabase is the GoogleSQL database hosting jj-server graphs.
	DefaultSpannerDatabase = "jjserver"
	// DefaultSpannerEndpoint is the in-cluster Spanner Omni gRPC service URL.
	DefaultSpannerEndpoint = "http://spanner.spanner-ns.svc.cluster.local:15000"
	// DefaultSpannerCLIEndpoint is the localhost endpoint used inside spanner-a-0.
	DefaultSpannerCLIEndpoint = "dns:///localhost:15000"
	// DefaultSpannerExpectedPods is the expected Ready pod count for 3-node Spanner Omni.
	DefaultSpannerExpectedPods = 3

	// DefaultMetadataGraphName is the jj-server Spanner Property Graph name.
	DefaultMetadataGraphName = "JjServerMetadataGraph"
	// DefaultMetaProvenanceGraphName is the jj-meta Spanner Property Graph name.
	DefaultMetaProvenanceGraphName = "MetaProvenanceGraph"

	// DefaultGCSBucket is the default GCS test bucket name.
	DefaultGCSBucket = "my-gcp-project-jj-server-blobs"
	// DefaultGCSPrefix is the object prefix isolating live E2E test objects.
	DefaultGCSPrefix = "spanner-graph-e2e"
	// DefaultGCSEndpoint is the real Google Cloud Storage JSON API endpoint.
	DefaultGCSEndpoint = "https://storage.googleapis.com"

	// DefaultConcurrency is the canonical concurrent sandbox wave size.
	DefaultConcurrency = 20
	// DefaultCommitsPerSandbox is the commit count per concurrent sandbox.
	DefaultCommitsPerSandbox = 10
	// DefaultReconcileRounds is the number of multi-writer ReconcileOpHeads rounds.
	DefaultReconcileRounds = 3
	// DefaultCommitChainDepth is the linear commit chain length used for multi-hop GQL tests.
	DefaultCommitChainDepth = 5

	// DefaultLinuxProject is the real Linux 7.4-rc5 project on jj-server.
	DefaultLinuxProject = "linux-vfs-gate"
	// DefaultLinuxRepo is the real Linux 7.4-rc5 repository ID.
	DefaultLinuxRepo = "linux-kernel"
	// DefaultLinuxCommitID is the verified Linux 7.4-rc5 shallow HEAD commit OID.
	DefaultLinuxCommitID = "fe6ff8d5d675c01793b9f051d16055dd4aa75244"
	// DefaultLinuxTreeID is the root tree OID of DefaultLinuxCommitID.
	DefaultLinuxTreeID = "e926194a309e995289bae6b3447b7a2f23a3e57d"
	// DefaultLinuxLargeBlobPath is the real ~24 MB Linux 7.4-rc5 header blob.
	DefaultLinuxLargeBlobPath = "drivers/gpu/drm/amd/include/asic_reg/dcn/dcn_3_2_0_sh_mask.h"
	// DefaultLinuxLargeBlobBytes is the exact byte length of DefaultLinuxLargeBlobPath.
	DefaultLinuxLargeBlobBytes int64 = 24009174

	// DefaultImageRegistry is the Artifact Registry prefix for jj-server images.
	DefaultImageRegistry = "us-central1-docker.pkg.dev/my-gcp-project/jj-server"
	// DefaultAgentImageTag is the default OCI tag for demo-agent images.
	DefaultAgentImageTag = "v0.1.0"
)

// RepeatableFlag accumulates repeated CLI flag values.
type RepeatableFlag []string

// String formats accumulated values as a comma-separated string.
func (r *RepeatableFlag) String() string {
	return strings.Join(*r, ",")
}

// Set appends one non-empty trimmed value.
func (r *RepeatableFlag) Set(v string) error {
	trimmed := strings.TrimSpace(v)
	if trimmed != "" {
		*r = append(*r, trimmed)
	}
	return nil
}

// Config captures all parameters for running the live Spanner Graph E2E harness
// or regenerating REPORT.md from persisted raw JSON outputs.
type Config struct {
	// Execution modes.
	DryRun           bool
	ReportOnly       bool
	AllowLive        bool
	CheckHelmOffline bool

	// Identity & paths.
	RunID              string
	ClusterContext     string
	ChartDir           string
	ProtoDir           string
	RawOutputDir       string
	ReportOutPath      string
	BaselineReportPath string
	ValuesFiles        RepeatableFlag
	ExtraHelmSet       RepeatableFlag

	// Spanner Omni live cluster configuration.
	SpannerNamespace    string
	SpannerPod          string
	SpannerBinary       string
	SpannerDatabase     string
	SpannerEndpoint     string
	SpannerCLIEndpoint  string
	SpannerExpectedPods int
	MetadataGraphName   string
	MetaGraphName       string

	// jj-server cluster namespaces & workloads.
	SystemNamespace        string
	AgentNamespace         string
	BuildNamespace         string
	BazelDisabledNamespace string
	LocalBlobNamespace     string
	GCSBlobNamespace       string
	K8sServiceAccount      string
	K8sRuntimeClass        string
	K8sNodeSelectorRaw     string
	K8sNodeSelector        map[string]string
	ImageRegistry          string
	AgentImageTag          string
	JJLiteImageOverride    string
	JJImageOverride        string
	CacheSocketPath        string

	// Workload parameters.
	Concurrency           int
	CommitsPerSandbox     int
	ReconcileRounds       int
	CommitChainDepth      int
	DemoProject           string
	DemoBaseCommit        string
	LinuxProject          string
	LinuxRepo             string
	LinuxCommit           string
	LinuxTree             string
	LargeBlobPath         string
	LargeBlobExpectedSize int64
	LargeBlobExpectedSHA  string

	// Live GCS verification parameters.
	GCSBucket      string
	GCSPrefix      string
	GCSEndpoint    string
	GCSTokenFile   string
	GCSAccessToken string

	// External CLI binary paths.
	KubectlBin     string
	HelmBin        string
	KubeconformBin string
	GrpcurlBin     string
	GcloudBin      string
}

// DefaultRawOutputBase returns the default output directory root outside any repository tree.
func DefaultRawOutputBase(getenv func(string) string) string {
	if wr := strings.TrimSpace(getenv("WORK_ROOT")); wr != "" && !isInsideRepository(wr) {
		return filepath.Join(wr, "spanner_graph_e2e")
	}
	home := strings.TrimSpace(getenv("HOME"))
	if home == "" {
		if h, err := os.UserHomeDir(); err == nil {
			home = h
		}
	}
	if home == "" || isInsideRepository(home) {
		return filepath.Join(os.TempDir(), "jj-server-work", "spanner_graph_e2e")
	}
	return filepath.Join(home, "tmp", "jj-server-work", "spanner_graph_e2e")
}

// DefaultConfig returns a Config initialized from standard defaults and env vars.
func DefaultConfig(getenv func(string) string) Config {
	if getenv == nil {
		getenv = os.Getenv
	}
	runID := envOr(getenv, "RUN_ID", fmt.Sprintf("sg%s", time.Now().UTC().Format("0102150405")))
	outBase := envOr(getenv, "OUT_DIR", filepath.Join(DefaultRawOutputBase(getenv), runID))

	defaultTokenFile := ""
	if home := strings.TrimSpace(getenv("HOME")); home != "" && !isInsideRepository(home) {
		defaultTokenFile = filepath.Join(home, ".config", "gcp", "agent_oauth_token")
	}

	return Config{
		AllowLive:              envBool(getenv, "SPANNER_GRAPH_E2E_ALLOW_LIVE", false),
		RunID:                  runID,
		ClusterContext:         envOr(getenv, "GKE_KUBE_CONTEXT", envOr(getenv, "KUBE_CONTEXT", DefaultClusterContext)),
		ChartDir:               envOr(getenv, "CHART_DIR", "../../deploy/charts/jj-server"),
		ProtoDir:               envOr(getenv, "PROTO_DIR", ""),
		RawOutputDir:           outBase,
		ReportOutPath:          envOr(getenv, "REPORT_OUT", ""),
		BaselineReportPath:     envOr(getenv, "BASELINE_REPORT", ""),
		SpannerNamespace:       envOr(getenv, "SPANNER_NS", DefaultSpannerNamespace),
		SpannerPod:             envOr(getenv, "SPANNER_POD", DefaultSpannerPod),
		SpannerBinary:          envOr(getenv, "SPANNER_BIN", DefaultSpannerBinary),
		SpannerDatabase:        envOr(getenv, "SPANNER_DATABASE", DefaultSpannerDatabase),
		SpannerEndpoint:        envOr(getenv, "SPANNER_ENDPOINT", DefaultSpannerEndpoint),
		SpannerCLIEndpoint:     envOr(getenv, "SPANNER_CLI_ENDPOINT", DefaultSpannerCLIEndpoint),
		SpannerExpectedPods:    envInt(getenv, "SPANNER_EXPECTED_PODS", DefaultSpannerExpectedPods),
		MetadataGraphName:      envOr(getenv, "SPANNER_GRAPH_NAME", DefaultMetadataGraphName),
		MetaGraphName:          envOr(getenv, "SPANNER_META_GRAPH_NAME", DefaultMetaProvenanceGraphName),
		SystemNamespace:        envOr(getenv, "SYSTEM_NS", "jj-server-system"),
		AgentNamespace:         envOr(getenv, "AGENT_NS", "jj-server-agents"),
		BuildNamespace:         envOr(getenv, "BUILD_NS", "jj-server-build"),
		BazelDisabledNamespace: envOr(getenv, "BAZEL_DISABLED_NS", ""),
		LocalBlobNamespace:     envOr(getenv, "LOCAL_BLOB_NS", ""),
		GCSBlobNamespace:       envOr(getenv, "GCS_BLOB_NS", ""),
		K8sServiceAccount:      envOr(getenv, "K8S_SA", "jj-server-agent"),
		K8sRuntimeClass:        envOr(getenv, "K8S_RUNTIME_CLASS", ""),
		K8sNodeSelectorRaw:     envOr(getenv, "K8S_NODE_SELECTOR", ""),
		ImageRegistry:          envOr(getenv, "IMAGE_REGISTRY", envOr(getenv, "AR_REPO", DefaultImageRegistry)),
		AgentImageTag:          envOr(getenv, "IMAGE_TAG", DefaultAgentImageTag),
		JJLiteImageOverride:    envOr(getenv, "JJ_LITE_IMAGE", ""),
		JJImageOverride:        envOr(getenv, "JJ_IMAGE", ""),
		CacheSocketPath:        envOr(getenv, "CACHE_SOCKET", "/run/jj-cache/jj-cache.sock"),
		Concurrency:            envInt(getenv, "CONCURRENCY", DefaultConcurrency),
		CommitsPerSandbox:      envInt(getenv, "COMMITS_PER_SANDBOX", DefaultCommitsPerSandbox),
		ReconcileRounds:        envInt(getenv, "RECONCILE_ROUNDS", DefaultReconcileRounds),
		CommitChainDepth:       envInt(getenv, "COMMIT_CHAIN_DEPTH", DefaultCommitChainDepth),
		DemoProject:            envOr(getenv, "DEMO_PROJECT", "demo-workload"),
		DemoBaseCommit:         envOr(getenv, "DEMO_BASE_COMMIT", ""),
		LinuxProject:           envOr(getenv, "LINUX_PROJECT", DefaultLinuxProject),
		LinuxRepo:              envOr(getenv, "LINUX_REPO", DefaultLinuxRepo),
		LinuxCommit:            envOr(getenv, "LINUX_COMMIT", DefaultLinuxCommitID),
		LinuxTree:              envOr(getenv, "LINUX_TREE", DefaultLinuxTreeID),
		LargeBlobPath:          envOr(getenv, "LARGE_BLOB_PATH", DefaultLinuxLargeBlobPath),
		LargeBlobExpectedSize:  envInt64(getenv, "LARGE_BLOB_BYTES", DefaultLinuxLargeBlobBytes),
		LargeBlobExpectedSHA:   envOr(getenv, "LARGE_BLOB_SHA256", ""),
		GCSBucket:              envOr(getenv, "GCS_BUCKET", DefaultGCSBucket),
		GCSPrefix:              envOr(getenv, "GCS_PREFIX", DefaultGCSPrefix),
		GCSEndpoint:            envOr(getenv, "GCS_ENDPOINT", DefaultGCSEndpoint),
		GCSTokenFile:           envOr(getenv, "GCS_TOKEN_FILE", defaultTokenFile),
		GCSAccessToken:         envOr(getenv, "GCS_ACCESS_TOKEN", ""),
		KubectlBin:             envOr(getenv, "KUBECTL_BIN", "kubectl"),
		HelmBin:                envOr(getenv, "HELM_BIN", "helm"),
		KubeconformBin:         envOr(getenv, "KUBECONFORM_BIN", ""),
		GrpcurlBin:             envOr(getenv, "GRPCURL_BIN", "grpcurl"),
		GcloudBin:              envOr(getenv, "GCLOUD_BIN", "gcloud"),
	}
}

// BindFlags registers all CLI flags onto fs.
func (c *Config) BindFlags(fs *flag.FlagSet) {
	fs.BoolVar(&c.DryRun, "dry-run", c.DryRun, "Validate config, binary availability, and execution plan without touching live cluster")
	fs.BoolVar(&c.ReportOnly, "report-only", c.ReportOnly, "Generate REPORT.md from existing raw JSON files in --out-dir without executing live probes")
	fs.BoolVar(&c.AllowLive, "allow-live", c.AllowLive, "Allow live GKE/Spanner/GCS execution (also enabled via SPANNER_GRAPH_E2E_ALLOW_LIVE=1)")
	fs.BoolVar(&c.CheckHelmOffline, "check-helm-offline", c.CheckHelmOffline, "Execute offline Helm lint/template checks even during --dry-run")

	fs.StringVar(&c.RunID, "run-id", c.RunID, "Unique run identifier")
	fs.StringVar(&c.ClusterContext, "kube-context", c.ClusterContext, "Live GKE kubectl context")
	fs.StringVar(&c.ChartDir, "chart-dir", c.ChartDir, "Path to deploy/charts/jj-server Helm chart")
	fs.StringVar(&c.ProtoDir, "proto-dir", c.ProtoDir, "Path to jj-server proto/ directory (auto-detected if empty)")
	fs.StringVar(&c.RawOutputDir, "out-dir", c.RawOutputDir, "Directory outside the repository for raw JSON outputs")
	fs.StringVar(&c.ReportOutPath, "report-out", c.ReportOutPath, "Optional output path for rendered REPORT.md")
	fs.StringVar(&c.BaselineReportPath, "baseline-report", c.BaselineReportPath, "Optional path to parsed PostgreSQL baseline JSON (matrix_summary.json) or REPORT.md (omits baseline columns when empty)")
	fs.Var(&c.ValuesFiles, "values", "Optional Helm values YAML file (repeatable)")
	fs.Var(&c.ExtraHelmSet, "helm-set", "Optional extra Helm --set key=value override (repeatable)")

	fs.StringVar(&c.SpannerNamespace, "spanner-ns", c.SpannerNamespace, "Kubernetes namespace hosting Spanner Omni")
	fs.StringVar(&c.SpannerPod, "spanner-pod", c.SpannerPod, "Spanner Omni pod for /google/spanner/bin/spanner exec")
	fs.StringVar(&c.SpannerBinary, "spanner-bin", c.SpannerBinary, "Path to spanner CLI binary inside Spanner Omni pod")
	fs.StringVar(&c.SpannerDatabase, "spanner-database", c.SpannerDatabase, "Spanner Omni database name or full URI")
	fs.StringVar(&c.SpannerEndpoint, "spanner-endpoint", c.SpannerEndpoint, "In-cluster Spanner Omni gRPC endpoint")
	fs.StringVar(&c.SpannerCLIEndpoint, "spanner-cli-endpoint", c.SpannerCLIEndpoint, "Deployment endpoint passed to spanner CLI inside pod")
	fs.IntVar(&c.SpannerExpectedPods, "spanner-expected-pods", c.SpannerExpectedPods, "Expected Ready Spanner Omni server pod count")
	fs.StringVar(&c.MetadataGraphName, "graph-name", c.MetadataGraphName, "jj-server Spanner Property Graph name")
	fs.StringVar(&c.MetaGraphName, "meta-graph-name", c.MetaGraphName, "jj-meta Spanner Property Graph name")

	fs.StringVar(&c.SystemNamespace, "system-ns", c.SystemNamespace, "Namespace running jj-server and jj-meta against Spanner Graph")
	fs.StringVar(&c.AgentNamespace, "agent-ns", c.AgentNamespace, "Namespace for live k8s agent sandboxes")
	fs.StringVar(&c.BuildNamespace, "build-ns", c.BuildNamespace, "Namespace for bazel-build")
	fs.StringVar(&c.BazelDisabledNamespace, "bazel-disabled-ns", c.BazelDisabledNamespace, "Namespace running live bazel.enabled=false release")
	fs.StringVar(&c.LocalBlobNamespace, "local-blob-ns", c.LocalBlobNamespace, "Namespace running live storage.blobstore=local release")
	fs.StringVar(&c.GCSBlobNamespace, "gcs-blob-ns", c.GCSBlobNamespace, "Namespace running live storage.blobstore=gcs release")
	fs.StringVar(&c.K8sServiceAccount, "k8s-sa", c.K8sServiceAccount, "ServiceAccount for k8s agent sandboxes")
	fs.StringVar(&c.K8sRuntimeClass, "k8s-runtime-class", c.K8sRuntimeClass, "Optional runtimeClassName for agent Pods")
	fs.StringVar(&c.K8sNodeSelectorRaw, "k8s-node-selector", c.K8sNodeSelectorRaw, "Optional comma-separated key=value nodeSelector")
	fs.StringVar(&c.ImageRegistry, "image-registry", c.ImageRegistry, "Container image registry prefix")
	fs.StringVar(&c.AgentImageTag, "image-tag", c.AgentImageTag, "Default agent container image tag or @sha256: digest")
	fs.StringVar(&c.JJLiteImageOverride, "jj-lite-image", c.JJLiteImageOverride, "Explicit full image reference for demo-agent-jj-lite")
	fs.StringVar(&c.JJImageOverride, "jj-image", c.JJImageOverride, "Explicit full image reference for demo-agent-jj")
	fs.StringVar(&c.CacheSocketPath, "cache-socket", c.CacheSocketPath, "Per-node jj-cache Unix socket path")

	fs.IntVar(&c.Concurrency, "concurrency", c.Concurrency, "Concurrent real sandboxes for commit throughput wave")
	fs.IntVar(&c.CommitsPerSandbox, "commits-per-sandbox", c.CommitsPerSandbox, "Commits authored per sandbox during throughput wave")
	fs.IntVar(&c.ReconcileRounds, "reconcile-rounds", c.ReconcileRounds, "Lock-free multi-writer ReconcileOpHeads rounds")
	fs.IntVar(&c.CommitChainDepth, "commit-chain-depth", c.CommitChainDepth, "Linear commit chain depth for PARENT_OF GQL traversal")
	fs.StringVar(&c.DemoProject, "demo-project", c.DemoProject, "Real jj-server project ID for commit/GQL tests")
	fs.StringVar(&c.DemoBaseCommit, "demo-base-commit", c.DemoBaseCommit, "Optional base commit OID for demo-project (auto-resolved if empty)")
	fs.StringVar(&c.LinuxProject, "linux-project", c.LinuxProject, "Real Linux 7.4-rc5 project ID")
	fs.StringVar(&c.LinuxRepo, "linux-repo", c.LinuxRepo, "Real Linux 7.4-rc5 repo ID")
	fs.StringVar(&c.LinuxCommit, "linux-commit", c.LinuxCommit, "Real Linux 7.4-rc5 commit OID")
	fs.StringVar(&c.LinuxTree, "linux-tree", c.LinuxTree, "Real Linux 7.4-rc5 root tree OID")
	fs.StringVar(&c.LargeBlobPath, "large-blob-path", c.LargeBlobPath, "Real ~24 MB Linux 7.4-rc5 blob path")
	fs.Int64Var(&c.LargeBlobExpectedSize, "large-blob-bytes", c.LargeBlobExpectedSize, "Expected exact byte length of large blob")
	fs.StringVar(&c.LargeBlobExpectedSHA, "large-blob-sha256", c.LargeBlobExpectedSHA, "Optional expected SHA-256 hex digest of large blob")

	fs.StringVar(&c.GCSBucket, "gcs-bucket", c.GCSBucket, "Live GCS bucket name (without gs:// prefix)")
	fs.StringVar(&c.GCSPrefix, "gcs-prefix", c.GCSPrefix, "GCS object prefix for live E2E test objects")
	fs.StringVar(&c.GCSEndpoint, "gcs-endpoint", c.GCSEndpoint, "GCS JSON API base URL")
	fs.StringVar(&c.GCSTokenFile, "gcs-token-file", c.GCSTokenFile, "Optional path to OAuth2 bearer token file for live GCS")

	fs.StringVar(&c.KubectlBin, "kubectl-bin", c.KubectlBin, "Path to kubectl binary")
	fs.StringVar(&c.HelmBin, "helm-bin", c.HelmBin, "Path to helm binary")
	fs.StringVar(&c.KubeconformBin, "kubeconform-bin", c.KubeconformBin, "Optional path to kubeconform binary")
	fs.StringVar(&c.GrpcurlBin, "grpcurl-bin", c.GrpcurlBin, "Path to grpcurl binary")
	fs.StringVar(&c.GcloudBin, "gcloud-bin", c.GcloudBin, "Path to gcloud binary")
}

// Validate normalizes and validates Config invariants before execution.
func (c *Config) Validate() error {
	if c.DryRun && c.ReportOnly {
		return fmt.Errorf("--dry-run and --report-only are mutually exclusive")
	}
	c.RunID = strings.TrimSpace(c.RunID)
	if c.RunID == "" {
		return fmt.Errorf("run-id must not be empty")
	}
	if strings.ContainsAny(c.RunID, "/\\ \t\r\n") {
		return fmt.Errorf("run-id %q must not contain whitespace or path separators", c.RunID)
	}
	if err := ValidateRawOutputPath(c.RawOutputDir); err != nil {
		return err
	}
	if !c.ReportOnly {
		if strings.TrimSpace(c.ClusterContext) == "" {
			return fmt.Errorf("kube-context must not be empty")
		}
		if strings.TrimSpace(c.SpannerNamespace) == "" {
			return fmt.Errorf("spanner-ns must not be empty")
		}
		if strings.TrimSpace(c.SpannerPod) == "" {
			return fmt.Errorf("spanner-pod must not be empty")
		}
		if strings.TrimSpace(c.SpannerBinary) == "" {
			return fmt.Errorf("spanner-bin must not be empty")
		}
		c.SpannerDatabase = NormalizeDatabaseName(c.SpannerDatabase)
		if c.SpannerDatabase == "" {
			return fmt.Errorf("spanner-database must not be empty")
		}
		if c.SpannerExpectedPods < 1 {
			return fmt.Errorf("spanner-expected-pods must be >= 1 (got %d)", c.SpannerExpectedPods)
		}
		if err := validateIdentifier("graph-name", c.MetadataGraphName); err != nil {
			return err
		}
		if err := validateIdentifier("meta-graph-name", c.MetaGraphName); err != nil {
			return err
		}
		if strings.TrimSpace(c.SystemNamespace) == "" {
			return fmt.Errorf("system-ns must not be empty")
		}
		if strings.TrimSpace(c.AgentNamespace) == "" {
			return fmt.Errorf("agent-ns must not be empty")
		}
		if c.Concurrency < 1 || c.Concurrency > 200 {
			return fmt.Errorf("concurrency must be in [1, 200] (got %d)", c.Concurrency)
		}
		if c.CommitsPerSandbox < 1 || c.CommitsPerSandbox > 1000 {
			return fmt.Errorf("commits-per-sandbox must be in [1, 1000] (got %d)", c.CommitsPerSandbox)
		}
		if c.ReconcileRounds < 1 || c.ReconcileRounds > 50 {
			return fmt.Errorf("reconcile-rounds must be in [1, 50] (got %d)", c.ReconcileRounds)
		}
		if c.CommitChainDepth < 2 || c.CommitChainDepth > 64 {
			return fmt.Errorf("commit-chain-depth must be in [2, 64] (got %d)", c.CommitChainDepth)
		}
		if c.LargeBlobExpectedSize <= 0 {
			return fmt.Errorf("large-blob-bytes must be > 0 (got %d)", c.LargeBlobExpectedSize)
		}
		c.GCSBucket = strings.TrimPrefix(strings.TrimSpace(c.GCSBucket), "gs://")
		c.GCSBucket = strings.Trim(c.GCSBucket, "/")
		if c.GCSBucket == "" {
			return fmt.Errorf("gcs-bucket must not be empty")
		}
		if !strings.HasPrefix(strings.TrimSpace(c.GCSEndpoint), "https://") &&
			!strings.HasPrefix(strings.TrimSpace(c.GCSEndpoint), "http://") {
			return fmt.Errorf("gcs-endpoint %q must start with https:// or http://", c.GCSEndpoint)
		}
		sel, err := ParseNodeSelectorCSV(c.K8sNodeSelectorRaw)
		if err != nil {
			return err
		}
		c.K8sNodeSelector = sel
		if c.ProtoDir == "" {
			c.ProtoDir = ResolveProtoDir(c.ChartDir)
		}
	}
	if !c.DryRun && !c.ReportOnly && !c.AllowLive {
		return fmt.Errorf("refusing live cluster execution without --allow-live or SPANNER_GRAPH_E2E_ALLOW_LIVE=1 (use --dry-run to validate offline)")
	}
	return nil
}

// AgentImageForFlavor resolves the container image reference for "jj-lite" or "jj".
func (c Config) AgentImageForFlavor(flavor string) string {
	switch flavor {
	case "jj-lite":
		if strings.TrimSpace(c.JJLiteImageOverride) != "" {
			return strings.TrimSpace(c.JJLiteImageOverride)
		}
		return formatImage(c.ImageRegistry, "demo-agent-jj-lite", c.AgentImageTag)
	case "jj":
		if strings.TrimSpace(c.JJImageOverride) != "" {
			return strings.TrimSpace(c.JJImageOverride)
		}
		return formatImage(c.ImageRegistry, "demo-agent-jj", c.AgentImageTag)
	default:
		return formatImage(c.ImageRegistry, "demo-agent-"+flavor, c.AgentImageTag)
	}
}

// SpannerDatabaseURI returns the canonical Spanner Omni database URI
// ("instances/default/databases/<name>").
func (c Config) SpannerDatabaseURI() string {
	db := NormalizeDatabaseName(c.SpannerDatabase)
	return "instances/default/databases/" + db
}

// NormalizeDatabaseName extracts the short database name from either a bare name
// ("jjserver") or a full Spanner resource URI ("instances/default/databases/jjserver").
func NormalizeDatabaseName(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if idx := strings.LastIndex(trimmed, "/databases/"); idx >= 0 {
		return strings.Trim(trimmed[idx+len("/databases/"):], "/")
	}
	return strings.Trim(trimmed, "/")
}

// ValidateRawOutputPath ensures raw JSON and temporary artifacts are never written
// inside a repository tree.
func ValidateRawOutputPath(path string) error {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return fmt.Errorf("raw output path must not be empty")
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return fmt.Errorf("resolving output path %q: %w", path, err)
	}
	cleaned := filepath.Clean(abs)
	if isInsideRepository(cleaned) {
		return fmt.Errorf("raw output path %q must not point inside a repository tree", cleaned)
	}
	return nil
}

// ParseNodeSelectorCSV parses comma-separated key=value pairs into a map.
func ParseNodeSelectorCSV(raw string) (map[string]string, error) {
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
			return nil, fmt.Errorf("invalid node selector %q (expected key=value)", entry)
		}
		out[k] = v
	}
	return out, nil
}

// ResolveProtoDir locates the jj-server proto/ directory relative to chartDir or cwd.
func ResolveProtoDir(chartDir string) string {
	candidates := []string{
		filepath.Clean(filepath.Join(chartDir, "..", "..", "..", "proto")),
		"proto",
		filepath.Join("..", "..", "proto"),
	}
	for _, c := range candidates {
		if _, err := os.Stat(filepath.Join(c, "jjserver", "v1", "provenance.proto")); err == nil {
			if abs, err := filepath.Abs(c); err == nil {
				return abs
			}
			return c
		}
	}
	return ""
}

func isInsideRepository(path string) bool {
	checkWalk := func(start string) bool {
		cur := filepath.Clean(start)
		for {
			base := filepath.Base(cur)
			if base == ".git" || base == ".jj" {
				return true
			}
			if _, err := os.Stat(filepath.Join(cur, ".git")); err == nil {
				return true
			}
			if _, err := os.Stat(filepath.Join(cur, ".jj")); err == nil {
				return true
			}
			if _, err := os.Stat(filepath.Join(cur, "deploy", "charts", "jj-server", "Chart.yaml")); err == nil {
				return true
			}
			parent := filepath.Dir(cur)
			if parent == cur {
				return false
			}
			cur = parent
		}
	}
	if checkWalk(path) {
		return true
	}
	cur := filepath.Clean(path)
	for {
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			if resolved != cur && checkWalk(resolved) {
				return true
			}
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return false
}

func validateIdentifier(flagName, value string) error {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return fmt.Errorf("%s must not be empty", flagName)
	}
	for i, r := range trimmed {
		ok := (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || r == '_' || (i > 0 && r >= '0' && r <= '9')
		if !ok {
			return fmt.Errorf("%s %q must be a valid SQL identifier", flagName, value)
		}
	}
	return nil
}

func formatImage(registry, name, tag string) string {
	reg := strings.TrimRight(strings.TrimSpace(registry), "/")
	t := strings.TrimSpace(tag)
	if strings.HasPrefix(t, "@sha256:") {
		return fmt.Sprintf("%s/%s%s", reg, name, t)
	}
	return fmt.Sprintf("%s/%s:%s", reg, name, t)
}

func envOr(getenv func(string) string, key, fallback string) string {
	if v := strings.TrimSpace(getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envBool(getenv func(string) string, key string, fallback bool) bool {
	v := strings.TrimSpace(getenv(key))
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return b
}

func envInt(getenv func(string) string, key string, fallback int) int {
	v := strings.TrimSpace(getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func envInt64(getenv func(string) string, key string, fallback int64) int64 {
	v := strings.TrimSpace(getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return fallback
	}
	return n
}
