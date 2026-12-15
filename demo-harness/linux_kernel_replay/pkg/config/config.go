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
// environment defaults, and strict non-CitC output path validation for the
// zero-mocks full Linux kernel history replay and Spanner Graph vs PostgreSQL
// benchmark harness.
package config

import (
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	// SchemaVersion identifies the raw JSON output schema emitted by linux_replay.
	SchemaVersion = "1"

	// ModeFull executes Stage 1 ingest, Stage 2 live-window replay, and Stage 3 verification.
	ModeFull = "full"
	// ModeIngest executes Stage 1 full Git history ingestion only.
	ModeIngest = "ingest"
	// ModeLiveWindow executes Stage 2 concurrent direct-Substrate subsystem replay only.
	ModeLiveWindow = "live-window"
	// ModeVerify executes Stage 3 scale verification (OID parity, GQL/SQL, FUSE UX, zero-AX) only.
	ModeVerify = "verify"
	// ModeReportOnly deterministically renders REPORT.md from persisted raw live JSONs.
	ModeReportOnly = "report-only"
	// ModeSwarmMultiwayMergeTest replays the real pull branches of a merge window in category lanes and a K-ary merge tournament.
	ModeSwarmMultiwayMergeTest = "swarm-multiway-merge-test"

	// AgentModeAgy selects direct-Substrate GKE agy Actors for swarm-multiway-merge-test.
	AgentModeAgy = "agy"
	// AgentModeJetski runs the drivers on the harness host and resolves conflicts in Jetski sessions via the Marina launcher.
	AgentModeJetski = "jetski"

	// ConflictVerifyKbuild compiles resolved .c files via `make O=<kbuild dir> <file>.o` (gating).
	ConflictVerifyKbuild = "kbuild"
	// ConflictVerifySyntax checks resolved C and header files via `clang -fsyntax-only` (gating).
	ConflictVerifySyntax = "syntax"
	// ConflictVerifyStructural checks resolved files for leftover conflict markers.
	ConflictVerifyStructural = "structural"

	// AgentWorkspaceAuto uses mount for agy and exchange for jetski.
	AgentWorkspaceAuto = "auto"
	// AgentWorkspaceMount runs agent sessions directly inside the jj-vfs mountpoint.
	AgentWorkspaceMount = "mount"
	// AgentWorkspaceExchange stages only conflicted files into an isolated exchange directory.
	AgentWorkspaceExchange = "exchange"

	// DefaultSwarmAgentWorkspace is the default workspace mode for swarm-multiway-merge-test.
	DefaultSwarmAgentWorkspace = AgentWorkspaceAuto
	// DefaultSwarmFilesPerSession is the default max conflicted files per agent session.
	DefaultSwarmFilesPerSession = 4
	// DefaultSwarmSessionParallelism is the default concurrent agent session limit per unit.
	DefaultSwarmSessionParallelism = 4
	// DefaultSwarmAgentTimeoutSec is the default per-session agent timeout in seconds.
	DefaultSwarmAgentTimeoutSec = 1800
	// DefaultSwarmVFSMemCacheBytes is the default jj-vfs in-memory cache size (128 MiB).
	DefaultSwarmVFSMemCacheBytes int64 = 134217728
	// DefaultSwarmVFSTTLSec selects the jj-vfs runtime default TTL when 0.
	DefaultSwarmVFSTTLSec = 0

	// DefaultSwarmCategories is the default active Linux category count for swarm-multiway-merge-test.
	DefaultSwarmCategories = 8
	// DefaultSwarmMergeArity is the default K-ary reduction fan-in for swarm-multiway-merge-test.
	DefaultSwarmMergeArity = 4
	// DefaultSwarmRebaseTurbulencePct is the default mid-flight rebase turbulence percentage.
	DefaultSwarmRebaseTurbulencePct = 25
	// DefaultSwarmAgentMode is the default agent runtime for swarm-multiway-merge-test.
	DefaultSwarmAgentMode = AgentModeAgy
	// DefaultSwarmConflictVerify is the default conflict verification strategy.
	DefaultSwarmConflictVerify = ConflictVerifySyntax
	// DefaultBrokerURL is the default in-cluster demo-subagent-broker HTTP endpoint.
	DefaultBrokerURL = "http://demo-subagent-broker.jj-server-system.svc.cluster.local:8095"
	// DefaultMarinaLauncherURL is the default Marina Capsule Jetski sidecar launcher URL.
	DefaultMarinaLauncherURL = "http://127.0.0.1:8096"
	// DefaultAgentTemplateAgy is the default Substrate ActorTemplate for Linux swarm agy actors.
	DefaultAgentTemplateAgy = "demo-agent-agy-linux"
	// DefaultMetaServer is the default in-cluster jj-meta Provenance gRPC address.
	DefaultMetaServer = "http://jj-meta.jj-server-system.svc.cluster.local:50053"
	// DefaultDirectGeminiHost is the direct Gemini API hostname reached via Substrate ATE egress.
	DefaultDirectGeminiHost = "generativelanguage.googleapis.com"
	// DefaultDirectGeminiPort is the direct Gemini API HTTPS port reached via Substrate ATE egress.
	DefaultDirectGeminiPort = 443
	// DefaultSwarmAgyModel is the default low-latency model pinned for agy swarm runs.
	DefaultSwarmAgyModel = "gemini-4-hydrogen"

	// BackendSpannerGraph selects 3-node Spanner Omni native Spanner Graph datastore.
	BackendSpannerGraph = "spanner-graph"
	// BackendPostgres selects CloudNativePG PostgreSQL 17 datastore.
	BackendPostgres = "postgres"

	// ObjectsWindowClosure ingests 100% of all Linux commits (with verbatim Git SHA-1 OIDs,
	// PARENT_OF, and HAS_ROOT_TREE edges) plus 100% complete tree/blob/CcTreeEntries closure
	// for the live window, HEAD, root commits, largest octopus merge, and milestone tags.
	ObjectsWindowClosure = "window-closure"
	// ObjectsAll ingests complete tree and blob closures for every commit across all history
	// (intended for clusters with >= 500 GiB database PVCs).
	ObjectsAll = "all"

	// DefaultLiveWindowCommits is the default number of trailing real Linux commits
	// replayed concurrently via direct-Substrate actors.
	DefaultLiveWindowCommits = 500
	// DefaultWorkers is the default concurrent ingestion worker pool size.
	DefaultWorkers = 48
	// DefaultBatchSize is the default item count per StoreExt.BatchWrite RPC.
	DefaultBatchSize = 512
	// MaxBatchSize mirrors jj-server's StoreExt MAX_BATCH_WRITE_ITEMS hard cap.
	MaxBatchSize = 1024
	// DefaultMaxBatchBytes caps inline payload size per BatchWrite RPC to keep server RSS flat.
	DefaultMaxBatchBytes = 16 << 20
	// DefaultChunkThresholdBytes matches StoreExt's 4 MiB chunked file upload threshold.
	DefaultChunkThresholdBytes = 4 << 20
	// DefaultTelemetryIntervalCommits records periodic time-series telemetry every 25,000 commits.
	DefaultTelemetryIntervalCommits = 25000

	// DefaultServerAddr is the default in-cluster jj-server data-plane gRPC address.
	DefaultServerAddr = "http://jj-server.jj-server-system.svc.cluster.local:50051"
	// DefaultAdminAddr is the default in-cluster jj-server admin HTTP/gRPC address.
	DefaultAdminAddr = "http://jj-server-admin.jj-server-system.svc.cluster.local:50052"
	// DefaultSubstrateRouterURL is the default atenet-router mTLS CONNECT endpoint.
	DefaultSubstrateRouterURL = "https://atenet-router.ate-system.svc"
	// DefaultSubstrateRouterCert is the default PodCertificate mTLS bundle path.
	DefaultSubstrateRouterCert = "/run/podcert/credential-bundle.pem"
	// DefaultSubstrateRouterCA is the default ServiceDNS trust bundle path.
	DefaultSubstrateRouterCA = "/run/servicedns-ca/trust-bundle.pem"
	// DefaultDemoAgentdPort is the direct-Substrate demo-agentd HTTP daemon port inside agent actors.
	DefaultDemoAgentdPort = 8090
	// DefaultLargeBlobPath is the canonical ~24 MB real Linux header blob used for cold-read checks.
	DefaultLargeBlobPath = "drivers/gpu/drm/amd/include/asic_reg/dcn/dcn_3_2_0_sh_mask.h"
)

// ErrCitCPath is returned when an output or scratch path resolves inside a .citc workspace.
var ErrCitCPath = errors.New("path resolves inside a .citc workspace")

// Config holds all configuration for running linux_replay across all modes.
type Config struct {
	// Execution controls.
	Mode      string
	Backend   string
	DryRun    bool
	AllowLive bool
	RunID     string

	// Git source repository & replay window.
	RepoDir           string
	SinceRef          string
	EndRef            string
	ObjectsScope      string
	MilestoneRefs     string
	LiveWindowCommits int
	OctopusOID        string
	LargeBlobPath     string

	// jj-server endpoint & project identity.
	ServerAddr     string
	AdminServer    string
	ProjectID      string
	RepoID         string
	TokenFile      string
	BearerToken    string
	TokenSA        string
	TokenAudience  string
	Workers        int
	BatchSize      int
	MaxBatchBytes  int64
	ChunkThreshold int64
	TelemetryEvery int

	// Output & reporting paths (strictly outside CitC for raw JSONs/checkpoints).
	OutDir          string
	ReportOut       string
	SpannerJSONDir  string
	PostgresJSONDir string

	// Live Kubernetes / Spanner Omni / PostgreSQL inspection settings.
	KubeContext      string
	SystemNamespace  string
	SpannerNamespace string
	SpannerPod       string
	SpannerBin       string
	SpannerDatabase  string
	SpannerCLIEndpt  string
	SpannerGraphName string
	PostgresNS       string
	PostgresPod      string
	PostgresDatabase string
	PostgresUser     string

	// Direct-Substrate actor execution settings (zero AX).
	AgentAtespace       string
	SubstrateEndpoint   string
	SubstrateAuthority  string
	SubstrateTokenFile  string
	SubstrateCAFile     string
	SubstrateRouterURL  string
	SubstrateRouterCert string
	SubstrateRouterCA   string
	DemoAgentdPort      int
	AgentImageJJLite    string
	AgentImageJJ        string
	AgentTemplateJJLite string
	AgentTemplateJJ     string
	LaneClientMode      string // "jj-lite" (zero-copy FUSE default for ~97k-file Linux), "mixed", or "jj"
	LiveActors          int
	ActorCPUMillicores  int64
	ActorMemoryBytes    int64

	// External CLI binaries.
	GitBin        string
	KubectlBin    string
	KubectlAteBin string

	// Swarm multi-way merge tournament settings (--mode=swarm-multiway-merge-test).
	Categories                int
	MergeArity                int
	RebaseTurbulencePct       int
	AgentMode                 string
	ConflictVerify            string
	BrokerURL                 string
	MarinaLauncherURL         string
	AgentTemplateAgy          string
	MetaServer                string
	DirectGeminiHost          string
	DirectGeminiPort          int
	GeminiAPIKeyCredentialURI string
	SwarmAgentModel           string
	SwarmAgentWorkspace       string
	SwarmFilesPerSession      int
	SwarmSessionParallelism   int
	SwarmAgentTimeoutSec      int
	SwarmVFSMemCacheBytes     int64
	SwarmVFSTTLSec            int
	RequireTruthParity        bool
	// SwarmMaxPullsPerLane caps the pulls each lane replays; 0 replays all.
	SwarmMaxPullsPerLane int
	// SwarmSkipClosureUpload skips the tree and blob upload that precedes the lanes.
	SwarmSkipClosureUpload bool
	// SwarmPlanOnly extracts and writes swarm_plan.json without contacting any service.
	SwarmPlanOnly bool
}

// DefaultRawOutputBase returns a safe output directory root outside any .citc workspace.
func DefaultRawOutputBase(getenv func(string) string) string {
	if getenv == nil {
		getenv = os.Getenv
	}
	if wr := strings.TrimSpace(getenv("WORK_ROOT")); wr != "" && !IsInsideCitC(wr) {
		return filepath.Join(wr, "linux_kernel_replay")
	}
	home := strings.TrimSpace(getenv("HOME"))
	if home == "" {
		if h, err := os.UserHomeDir(); err == nil {
			home = h
		}
	}
	if home == "" || IsInsideCitC(home) {
		return filepath.Join(os.TempDir(), "jj-server-work", "linux_kernel_replay")
	}
	return filepath.Join(home, "tmp", "jj-server-work", "linux_kernel_replay")
}

// DefaultConfig returns a Config populated from environment variables and safe defaults.
func DefaultConfig(getenv func(string) string) Config {
	if getenv == nil {
		getenv = os.Getenv
	}
	runID := envOr(getenv, "RUN_ID", fmt.Sprintf("lkr%s", time.Now().UTC().Format("0102150405")))
	backend := envOr(getenv, "BACKEND", BackendSpannerGraph)
	outDir := envOr(getenv, "OUT_DIR", filepath.Join(DefaultRawOutputBase(getenv), runID))
	imgRegistry := envOr(getenv, "IMAGE_REGISTRY", envOr(getenv, "AR_REPO", "us-central1-docker.pkg.dev/my-gcp-project/jj-server"))
	imgTag := envOr(getenv, "IMAGE_TAG", "linux-replay-20261203")

	return Config{
		Mode:                      envOr(getenv, "REPLAY_MODE", ModeFull),
		Backend:                   backend,
		AllowLive:                 envBool(getenv, "LINUX_REPLAY_ALLOW_LIVE", false),
		RunID:                     runID,
		RepoDir:                   envOr(getenv, "REPO_DIR", "/data/linux.git"),
		SinceRef:                  envOr(getenv, "SINCE_REF", ""),
		EndRef:                    envOr(getenv, "END_REF", "HEAD"),
		ObjectsScope:              envOr(getenv, "OBJECTS_SCOPE", ObjectsWindowClosure),
		MilestoneRefs:             envOr(getenv, "MILESTONE_REFS", ""),
		LiveWindowCommits:         envInt(getenv, "LIVE_WINDOW_COMMITS", DefaultLiveWindowCommits),
		OctopusOID:                envOr(getenv, "OCTOPUS_OID", ""),
		LargeBlobPath:             envOr(getenv, "LARGE_BLOB_PATH", DefaultLargeBlobPath),
		ServerAddr:                envOr(getenv, "JJ_SERVER_URL", DefaultServerAddr),
		AdminServer:               envOr(getenv, "JJ_SERVER_ADMIN_SERVER", DefaultAdminAddr),
		ProjectID:                 envOr(getenv, "JJ_SERVER_PROJECT", "linux-kernel-replay"),
		RepoID:                    envOr(getenv, "JJ_SERVER_REPO", "torvalds-linux"),
		TokenFile:                 envOr(getenv, "JJ_SERVER_TOKEN_FILE", ""),
		BearerToken:               envOr(getenv, "JJ_SERVER_TOKEN", ""),
		TokenSA:                   envOr(getenv, "TOKEN_SA", "seed"),
		TokenAudience:             envOr(getenv, "TOKEN_AUDIENCE", "jj-server"),
		Workers:                   envInt(getenv, "WORKERS", DefaultWorkers),
		BatchSize:                 envInt(getenv, "BATCH_SIZE", DefaultBatchSize),
		MaxBatchBytes:             envInt64(getenv, "MAX_BATCH_BYTES", DefaultMaxBatchBytes),
		ChunkThreshold:            envInt64(getenv, "CHUNK_THRESHOLD_BYTES", DefaultChunkThresholdBytes),
		TelemetryEvery:            envInt(getenv, "TELEMETRY_INTERVAL_COMMITS", DefaultTelemetryIntervalCommits),
		OutDir:                    outDir,
		ReportOut:                 envOr(getenv, "REPORT_OUT", ""),
		SpannerJSONDir:            envOr(getenv, "SPANNER_JSON_DIR", ""),
		PostgresJSONDir:           envOr(getenv, "POSTGRES_JSON_DIR", ""),
		KubeContext:               envOr(getenv, "GKE_KUBE_CONTEXT", envOr(getenv, "KUBE_CONTEXT", "")),
		SystemNamespace:           envOr(getenv, "SYSTEM_NS", "jj-server-system"),
		SpannerNamespace:          envOr(getenv, "SPANNER_NS", "spanner-ns"),
		SpannerPod:                envOr(getenv, "SPANNER_POD", "spanner-a-rt-0"),
		SpannerBin:                envOr(getenv, "SPANNER_BIN", "/google/spanner/bin/spanner"),
		SpannerDatabase:           envOr(getenv, "SPANNER_DATABASE", "jjserver"),
		SpannerCLIEndpt:           envOr(getenv, "SPANNER_CLI_ENDPOINT", "dns:///localhost:15000"),
		SpannerGraphName:          envOr(getenv, "SPANNER_GRAPH_NAME", "JjServerMetadataGraph"),
		PostgresNS:                envOr(getenv, "POSTGRES_NS", "jj-server-system"),
		PostgresPod:               envOr(getenv, "POSTGRES_POD", "jjserver-pg-1"),
		PostgresDatabase:          envOr(getenv, "POSTGRES_DATABASE", "jjserver"),
		PostgresUser:              envOr(getenv, "POSTGRES_USER", "postgres"),
		AgentAtespace:             envOr(getenv, "AGENT_ATESPACE", "jj-server-agents"),
		SubstrateEndpoint:         envOr(getenv, "SUBSTRATE_ENDPOINT", "api.ate-system.svc.cluster.local:443"),
		SubstrateAuthority:        envOr(getenv, "SUBSTRATE_AUTHORITY", "api.ate-system.svc"),
		SubstrateTokenFile:        envOr(getenv, "SUBSTRATE_TOKEN_FILE", "/var/run/secrets/ateapi/token"),
		SubstrateCAFile:           envOr(getenv, "SUBSTRATE_CA_FILE", DefaultSubstrateRouterCA),
		SubstrateRouterURL:        envOr(getenv, "SUBSTRATE_ROUTER_URL", DefaultSubstrateRouterURL),
		SubstrateRouterCert:       envOr(getenv, "SUBSTRATE_ROUTER_CERT", DefaultSubstrateRouterCert),
		SubstrateRouterCA:         envOr(getenv, "SUBSTRATE_ROUTER_CA", DefaultSubstrateRouterCA),
		DemoAgentdPort:            envInt(getenv, "DEMO_AGENTD_PORT", DefaultDemoAgentdPort),
		AgentImageJJLite:          envOr(getenv, "JJ_LITE_IMAGE", fmt.Sprintf("%s/demo-agent-jj-lite:%s", imgRegistry, imgTag)),
		AgentImageJJ:              envOr(getenv, "JJ_IMAGE", fmt.Sprintf("%s/demo-agent-jj:%s", imgRegistry, imgTag)),
		AgentTemplateJJLite:       envOr(getenv, "AGENT_TEMPLATE_JJ_LITE", "linux-replay-jj-lite"),
		AgentTemplateJJ:           envOr(getenv, "AGENT_TEMPLATE_JJ", "linux-replay-jj"),
		LaneClientMode:            envOr(getenv, "LANE_CLIENT_MODE", "jj-lite"),
		LiveActors:                envInt(getenv, "LIVE_ACTORS", 8),
		ActorCPUMillicores:        envInt64(getenv, "ACTOR_CPU_MILLICORES", 2000),
		ActorMemoryBytes:          envInt64(getenv, "ACTOR_MEMORY_BYTES", 2<<30),
		GitBin:                    envOr(getenv, "GIT_BIN", "git"),
		KubectlBin:                envOr(getenv, "KUBECTL_BIN", "kubectl"),
		KubectlAteBin:             envOr(getenv, "KUBECTL_ATE_BIN", "kubectl-ate"),
		Categories:                envInt(getenv, "SWARM_CATEGORIES", DefaultSwarmCategories),
		MergeArity:                envInt(getenv, "SWARM_MERGE_ARITY", DefaultSwarmMergeArity),
		RebaseTurbulencePct:       envInt(getenv, "SWARM_REBASE_TURBULENCE_PCT", DefaultSwarmRebaseTurbulencePct),
		AgentMode:                 envOr(getenv, "SWARM_AGENT_MODE", DefaultSwarmAgentMode),
		ConflictVerify:            envOr(getenv, "SWARM_CONFLICT_VERIFY", DefaultSwarmConflictVerify),
		BrokerURL:                 envOr(getenv, "DEMO_SUBAGENT_BROKER_URL", DefaultBrokerURL),
		MarinaLauncherURL:         envOr(getenv, "MARINA_LAUNCHER_URL", DefaultMarinaLauncherURL),
		AgentTemplateAgy:          envOr(getenv, "AGENT_TEMPLATE_AGY", DefaultAgentTemplateAgy),
		MetaServer:                envOr(getenv, "JJ_SERVER_META", DefaultMetaServer),
		DirectGeminiHost:          envOr(getenv, "DIRECT_GEMINI_HOST", DefaultDirectGeminiHost),
		DirectGeminiPort:          envInt(getenv, "DIRECT_GEMINI_PORT", DefaultDirectGeminiPort),
		GeminiAPIKeyCredentialURI: envOr(getenv, "GEMINI_API_KEY_CREDENTIAL_URI", ""),
		SwarmAgentModel:           envOr(getenv, "SWARM_AGENT_MODEL", ""),
		SwarmAgentWorkspace:       envOr(getenv, "SWARM_AGENT_WORKSPACE", DefaultSwarmAgentWorkspace),
		SwarmFilesPerSession:      envInt(getenv, "SWARM_FILES_PER_SESSION", DefaultSwarmFilesPerSession),
		SwarmSessionParallelism:   envInt(getenv, "SWARM_SESSION_PARALLELISM", DefaultSwarmSessionParallelism),
		SwarmAgentTimeoutSec:      envInt(getenv, "SWARM_AGENT_TIMEOUT_SEC", DefaultSwarmAgentTimeoutSec),
		SwarmVFSMemCacheBytes:     envInt64(getenv, "SWARM_VFS_MEM_CACHE_BYTES", DefaultSwarmVFSMemCacheBytes),
		SwarmVFSTTLSec:            envInt(getenv, "SWARM_VFS_TTL_SEC", DefaultSwarmVFSTTLSec),
		RequireTruthParity:        envBool(getenv, "SWARM_REQUIRE_TRUTH_PARITY", false),

		SwarmMaxPullsPerLane:   envInt(getenv, "SWARM_MAX_PULLS_PER_LANE", 0),
		SwarmSkipClosureUpload: envBool(getenv, "SWARM_SKIP_CLOSURE_UPLOAD", false),
	}
}

// BindFlags registers all CLI flags on fs.
func (c *Config) BindFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.Mode, "mode", c.Mode, "Execution mode: full|ingest|live-window|verify|report-only|swarm-multiway-merge-test")
	fs.StringVar(&c.Backend, "backend", c.Backend, "Target datastore backend: spanner-graph|postgres")
	fs.StringVar(&c.RepoDir, "repo-dir", c.RepoDir, "Path to local bare torvalds/linux Git repository")
	fs.StringVar(&c.ServerAddr, "server", c.ServerAddr, "jj-server data-plane gRPC endpoint (e.g. http://host:50051)")
	fs.StringVar(&c.AdminServer, "admin-server", c.AdminServer, "jj-server admin HTTP/gRPC endpoint (e.g. http://host:50052)")
	fs.StringVar(&c.ProjectID, "project", c.ProjectID, "jj-server project ID")
	fs.StringVar(&c.RepoID, "repo", c.RepoID, "jj-server repository ID")
	fs.StringVar(&c.SinceRef, "since-ref", c.SinceRef, "Optional lower Git ref bound (empty = full v2.6.12-rc2..HEAD; in swarm-multiway-merge-test empty = the release tag before the newest v*-rc1 tag reachable from --end-ref)")
	fs.StringVar(&c.EndRef, "end-ref", c.EndRef, "Upper Git ref bound (default HEAD)")
	fs.StringVar(&c.ObjectsScope, "objects", c.ObjectsScope, "Object closure scope: window-closure (all 1.5M commits + full closure for live window/HEAD/milestones) or all (all historical trees+blobs, requires >=500 GiB PVCs)")
	fs.StringVar(&c.MilestoneRefs, "milestone-refs", c.MilestoneRefs, "Optional comma-separated extra Git refs/OIDs whose full tree+blob closure is ingested under --objects=window-closure")
	fs.IntVar(&c.LiveWindowCommits, "live-window-commits", c.LiveWindowCommits, "Trailing real Linux commits replayed concurrently via direct-Substrate actors")
	fs.IntVar(&c.Workers, "workers", c.Workers, "Concurrent ingestion worker goroutines")
	fs.IntVar(&c.BatchSize, "batch-size", c.BatchSize, "Items per StoreExt.BatchWrite RPC (1..1024)")
	fs.StringVar(&c.OutDir, "out-dir", c.OutDir, "Output directory strictly outside CitC for raw JSONs and checkpoints")
	fs.BoolVar(&c.DryRun, "dry-run", c.DryRun, "Validate configuration, tool availability, and plan without executing live RPCs")
	fs.BoolVar(&c.AllowLive, "allow-live", c.AllowLive, "Allow live cluster execution (or set LINUX_REPLAY_ALLOW_LIVE=1)")

	fs.StringVar(&c.RunID, "run-id", c.RunID, "Unique run identifier")
	fs.StringVar(&c.ReportOut, "report-out", c.ReportOut, "Optional output path for rendered REPORT.md")
	fs.StringVar(&c.SpannerJSONDir, "spanner-json-dir", c.SpannerJSONDir, "Raw JSON directory for spanner-graph run (for report-only)")
	fs.StringVar(&c.PostgresJSONDir, "postgres-json-dir", c.PostgresJSONDir, "Raw JSON directory for postgres run (for report-only)")
	fs.StringVar(&c.OctopusOID, "octopus-oid", c.OctopusOID, "Optional explicit octopus merge OID (auto-discovered from repo if empty)")
	fs.StringVar(&c.LargeBlobPath, "large-blob-path", c.LargeBlobPath, "Repository-relative path to ~24 MB header blob for cold-read verification")

	fs.StringVar(&c.TokenFile, "token-file", c.TokenFile, "Path to dynamically rotated bearer JWT file for jj-server")
	fs.StringVar(&c.BearerToken, "bearer-token", c.BearerToken, "Explicit bearer JWT for jj-server")
	fs.StringVar(&c.TokenSA, "token-sa", c.TokenSA, "Kubernetes ServiceAccount used to mint short-lived jj-server tokens when token-file is empty")
	fs.StringVar(&c.TokenAudience, "token-audience", c.TokenAudience, "JWT audience for jj-server ServiceAccount tokens")
	fs.Int64Var(&c.MaxBatchBytes, "max-batch-bytes", c.MaxBatchBytes, "Maximum inline payload bytes per BatchWrite RPC")
	fs.Int64Var(&c.ChunkThreshold, "chunk-threshold-bytes", c.ChunkThreshold, "Blob byte threshold above which chunked uploads are used")
	fs.IntVar(&c.TelemetryEvery, "telemetry-interval-commits", c.TelemetryEvery, "Commit interval between periodic telemetry snapshots")

	fs.StringVar(&c.KubeContext, "kube-context", c.KubeContext, "Optional kubectl context")
	fs.StringVar(&c.SystemNamespace, "system-ns", c.SystemNamespace, "Namespace running jj-server")
	fs.StringVar(&c.SpannerNamespace, "spanner-ns", c.SpannerNamespace, "Namespace hosting 3-node Spanner Omni")
	fs.StringVar(&c.SpannerPod, "spanner-pod", c.SpannerPod, "Spanner Omni pod for CLI execution")
	fs.StringVar(&c.SpannerBin, "spanner-bin", c.SpannerBin, "Path to spanner CLI inside Spanner Omni pod")
	fs.StringVar(&c.SpannerDatabase, "spanner-database", c.SpannerDatabase, "Spanner Omni database name")
	fs.StringVar(&c.SpannerCLIEndpt, "spanner-cli-endpoint", c.SpannerCLIEndpt, "Spanner CLI deployment endpoint inside pod")
	fs.StringVar(&c.SpannerGraphName, "spanner-graph-name", c.SpannerGraphName, "Spanner Property Graph name")
	fs.StringVar(&c.PostgresNS, "postgres-ns", c.PostgresNS, "Namespace running CNPG PostgreSQL")
	fs.StringVar(&c.PostgresPod, "postgres-pod", c.PostgresPod, "CNPG primary pod name for SQL verification")
	fs.StringVar(&c.PostgresDatabase, "postgres-database", c.PostgresDatabase, "PostgreSQL database name")
	fs.StringVar(&c.PostgresUser, "postgres-user", c.PostgresUser, "PostgreSQL user for psql exec")

	fs.StringVar(&c.AgentAtespace, "agent-atespace", c.AgentAtespace, "Agent Substrate atespace for direct-Substrate actors")
	fs.StringVar(&c.SubstrateEndpoint, "substrate-endpoint", c.SubstrateEndpoint, "Agent Substrate Control API endpoint")
	fs.StringVar(&c.SubstrateAuthority, "substrate-authority", c.SubstrateAuthority, "TLS authority for Substrate Control API")
	fs.StringVar(&c.SubstrateTokenFile, "substrate-token-file", c.SubstrateTokenFile, "Projected token file for Substrate Control API")
	fs.StringVar(&c.SubstrateCAFile, "substrate-ca-file", c.SubstrateCAFile, "CA trust bundle for Substrate Control API")
	fs.StringVar(&c.SubstrateRouterURL, "substrate-router-url", c.SubstrateRouterURL, "atenet-router URL for mTLS CONNECT tunneling to demo-agentd")
	fs.StringVar(&c.SubstrateRouterCert, "substrate-router-cert", c.SubstrateRouterCert, "PodCertificate credential-bundle.pem path for atenet-router mTLS")
	fs.StringVar(&c.SubstrateRouterCA, "substrate-router-ca", c.SubstrateRouterCA, "CA bundle path for atenet-router TLS")
	fs.IntVar(&c.DemoAgentdPort, "demo-agentd-port", c.DemoAgentdPort, "Direct-Substrate demo-agentd HTTP port inside agent actors")
	fs.StringVar(&c.AgentImageJJLite, "jj-lite-image", c.AgentImageJJLite, "Container image for jj-lite direct-Substrate actors")
	fs.StringVar(&c.AgentImageJJ, "jj-image", c.AgentImageJJ, "Container image for jj direct-Substrate actors")
	fs.StringVar(&c.AgentTemplateJJLite, "agent-template-jj-lite", c.AgentTemplateJJLite, "Substrate ActorTemplate name for jj-lite actors")
	fs.StringVar(&c.AgentTemplateJJ, "agent-template-jj", c.AgentTemplateJJ, "Substrate ActorTemplate name for jj actors")
	fs.StringVar(&c.LaneClientMode, "lane-client-mode", c.LaneClientMode, "Stage 2 subsystem lane client flavor: jj-lite (zero-copy FUSE default), mixed, or jj")
	fs.IntVar(&c.LiveActors, "live-actors", c.LiveActors, "Maximum concurrent direct-Substrate actors during live-window replay")
	fs.Int64Var(&c.ActorCPUMillicores, "actor-cpu-millicores", c.ActorCPUMillicores, "CPU limit in millicores for direct-Substrate ActorTemplates")
	fs.Int64Var(&c.ActorMemoryBytes, "actor-memory-bytes", c.ActorMemoryBytes, "Memory limit in bytes for direct-Substrate ActorTemplates")

	fs.StringVar(&c.GitBin, "git-bin", c.GitBin, "Path to git binary for reading local torvalds/linux bare repo")
	fs.StringVar(&c.KubectlBin, "kubectl-bin", c.KubectlBin, "Path to kubectl binary")
	fs.StringVar(&c.KubectlAteBin, "kubectl-ate-bin", c.KubectlAteBin, "Path to kubectl-ate binary")

	fs.IntVar(&c.Categories, "categories", c.Categories, "Number of active category lanes for swarm-multiway-merge-test (5..8); pulls that match no active category go to uapi-build")
	fs.IntVar(&c.MergeArity, "merge-arity", c.MergeArity, "K-ary merge reduction fan-in for swarm-multiway-merge-test (2..8)")
	fs.IntVar(&c.RebaseTurbulencePct, "rebase-turbulence-pct", c.RebaseTurbulencePct, "Percentage of lanes that rebase onto another finished lane after half of their pulls (0..50)")
	fs.StringVar(&c.AgentMode, "agent-mode", c.AgentMode, "Agent execution mode for swarm-multiway-merge-test: agy|jetski")
	fs.StringVar(&c.ConflictVerify, "conflict-verify", c.ConflictVerify, "Post-resolution verifier (kbuild and syntax gate pass/fail): kbuild|syntax|structural")
	fs.StringVar(&c.BrokerURL, "broker-url", c.BrokerURL, "demo-subagent-broker HTTP URL for agy subagents")
	fs.StringVar(&c.MarinaLauncherURL, "marina-launcher-url", c.MarinaLauncherURL, "Marina Capsule Jetski sidecar launcher HTTP URL")
	fs.StringVar(&c.AgentTemplateAgy, "agent-template-agy", c.AgentTemplateAgy, "Substrate ActorTemplate name for Linux swarm agy actors")
	fs.StringVar(&c.MetaServer, "meta-server", c.MetaServer, "jj-meta Provenance gRPC endpoint (e.g. http://host:50053)")
	fs.StringVar(&c.DirectGeminiHost, "direct-gemini-host", c.DirectGeminiHost, "Direct Gemini API hostname allowed via Substrate ATE HTTPS egress")
	fs.IntVar(&c.DirectGeminiPort, "direct-gemini-port", c.DirectGeminiPort, "Direct Gemini API HTTPS port allowed via Substrate ATE egress")
	fs.StringVar(&c.GeminiAPIKeyCredentialURI, "gemini-api-key-credential-uri", c.GeminiAPIKeyCredentialURI, "Substrate credentialUri used by ATE egress to inject x-goog-api-key")
	fs.StringVar(&c.SwarmAgentModel, "swarm-agent-model", c.SwarmAgentModel, "Agent model override for swarm-multiway-merge-test (both agy and jetski default to gemini-4-hydrogen and reject *-pro* models)")
	fs.StringVar(&c.SwarmAgentWorkspace, "swarm-agent-workspace", c.SwarmAgentWorkspace, "Agent workspace mode for swarm-multiway-merge-test: auto|mount|exchange")
	fs.IntVar(&c.SwarmFilesPerSession, "swarm-files-per-session", c.SwarmFilesPerSession, "Maximum conflicted files assigned per agent session (default 4)")
	fs.IntVar(&c.SwarmSessionParallelism, "swarm-session-parallelism", c.SwarmSessionParallelism, "Maximum concurrent agent sessions per unit (default 4)")
	fs.IntVar(&c.SwarmAgentTimeoutSec, "swarm-agent-timeout-sec", c.SwarmAgentTimeoutSec, "Per-session agent timeout in seconds (default 1800)")
	fs.Int64Var(&c.SwarmVFSMemCacheBytes, "swarm-vfs-mem-cache-bytes", c.SwarmVFSMemCacheBytes, "jj-vfs in-memory cache size in bytes (default 134217728)")
	fs.IntVar(&c.SwarmVFSTTLSec, "swarm-vfs-ttl-sec", c.SwarmVFSTTLSec, "jj-vfs FUSE TTL in seconds (0 = runtime default)")
	fs.BoolVar(&c.RequireTruthParity, "require-truth-parity", c.RequireTruthParity, "Fail swarm-multiway-merge-test if verifiable_files == 0 or identical_files < verifiable_files")
	fs.IntVar(&c.SwarmMaxPullsPerLane, "swarm-max-pulls-per-lane", c.SwarmMaxPullsPerLane, "Cap on the pulls each swarm lane replays, for smoke runs (0 = all)")
	fs.BoolVar(&c.SwarmSkipClosureUpload, "swarm-skip-closure-upload", c.SwarmSkipClosureUpload, "Skip the upload of the trees and blobs that the swarm merges read")
	fs.BoolVar(&c.SwarmPlanOnly, "swarm-plan-only", c.SwarmPlanOnly, "Extract the swarm plan from --repo-dir, write swarm_plan.json under --out-dir, and exit without contacting any service")
}

// Validate checks all invariants, including strict non-CitC path enforcement and live execution guards.
func (c *Config) Validate() error {
	switch c.Mode {
	case ModeFull, ModeIngest, ModeLiveWindow, ModeVerify, ModeReportOnly, ModeSwarmMultiwayMergeTest:
	default:
		return fmt.Errorf("unsupported --mode %q (want full|ingest|live-window|verify|report-only|swarm-multiway-merge-test)", c.Mode)
	}

	switch c.Backend {
	case BackendSpannerGraph, BackendPostgres:
	default:
		return fmt.Errorf("unsupported --backend %q (want spanner-graph|postgres)", c.Backend)
	}

	switch c.ObjectsScope {
	case ObjectsWindowClosure, ObjectsAll:
	default:
		return fmt.Errorf("unsupported --objects %q (want window-closure|all)", c.ObjectsScope)
	}

	switch c.LaneClientMode {
	case "jj-lite", "mixed", "jj":
	default:
		return fmt.Errorf("unsupported --lane-client-mode %q (want jj-lite|mixed|jj)", c.LaneClientMode)
	}

	if err := ValidateNonCitCPath(c.OutDir); err != nil {
		return fmt.Errorf("invalid --out-dir: %w", err)
	}
	if c.SpannerJSONDir != "" {
		if err := ValidateNonCitCPath(c.SpannerJSONDir); err != nil {
			return fmt.Errorf("invalid --spanner-json-dir: %w", err)
		}
	}
	if c.PostgresJSONDir != "" {
		if err := ValidateNonCitCPath(c.PostgresJSONDir); err != nil {
			return fmt.Errorf("invalid --postgres-json-dir: %w", err)
		}
	}

	if c.Workers < 1 || c.Workers > 256 {
		return fmt.Errorf("--workers must be in [1, 256], got %d", c.Workers)
	}
	if c.BatchSize < 1 || c.BatchSize > MaxBatchSize {
		return fmt.Errorf("--batch-size must be in [1, %d], got %d", MaxBatchSize, c.BatchSize)
	}
	if c.MaxBatchBytes < 1<<20 {
		return fmt.Errorf("--max-batch-bytes must be >= 1 MiB, got %d", c.MaxBatchBytes)
	}
	if c.ChunkThreshold < 64<<10 {
		return fmt.Errorf("--chunk-threshold-bytes must be >= 64 KiB, got %d", c.ChunkThreshold)
	}
	if c.LiveWindowCommits < 0 {
		return fmt.Errorf("--live-window-commits must be >= 0, got %d", c.LiveWindowCommits)
	}
	if c.LiveActors < 1 || c.LiveActors > 64 {
		return fmt.Errorf("--live-actors must be in [1, 64], got %d", c.LiveActors)
	}
	if c.DemoAgentdPort < 1 || c.DemoAgentdPort > 65535 {
		return fmt.Errorf("--demo-agentd-port must be in [1, 65535], got %d", c.DemoAgentdPort)
	}
	if c.TelemetryEvery < 1 {
		return fmt.Errorf("--telemetry-interval-commits must be >= 1, got %d", c.TelemetryEvery)
	}
	if strings.TrimSpace(c.ProjectID) == "" {
		return errors.New("--project must not be empty")
	}
	if strings.TrimSpace(c.RepoID) == "" {
		return errors.New("--repo must not be empty")
	}
	if strings.TrimSpace(c.ServerAddr) == "" {
		return errors.New("--server must not be empty")
	}
	if strings.TrimSpace(c.AdminServer) == "" {
		return errors.New("--admin-server must not be empty")
	}
	if c.Categories < 5 || c.Categories > 8 {
		return fmt.Errorf("--categories must be in [5, 8], got %d", c.Categories)
	}
	if c.MergeArity < 2 || c.MergeArity > 8 {
		return fmt.Errorf("--merge-arity must be in [2, 8], got %d", c.MergeArity)
	}
	if c.RebaseTurbulencePct < 0 || c.RebaseTurbulencePct > 50 {
		return fmt.Errorf("--rebase-turbulence-pct must be in [0, 50], got %d", c.RebaseTurbulencePct)
	}
	switch c.AgentMode {
	case AgentModeAgy, AgentModeJetski:
	default:
		return fmt.Errorf("unsupported --agent-mode %q (want agy|jetski)", c.AgentMode)
	}
	switch c.ConflictVerify {
	case ConflictVerifyKbuild, ConflictVerifySyntax, ConflictVerifyStructural:
	default:
		return fmt.Errorf("unsupported --conflict-verify %q (want kbuild|syntax|structural)", c.ConflictVerify)
	}
	switch c.SwarmAgentWorkspace {
	case AgentWorkspaceAuto, AgentWorkspaceMount, AgentWorkspaceExchange:
	default:
		return fmt.Errorf("unsupported --swarm-agent-workspace %q (want auto|mount|exchange)", c.SwarmAgentWorkspace)
	}
	if c.SwarmFilesPerSession < 1 {
		return fmt.Errorf("--swarm-files-per-session must be >= 1, got %d", c.SwarmFilesPerSession)
	}
	if c.SwarmSessionParallelism < 1 {
		return fmt.Errorf("--swarm-session-parallelism must be >= 1, got %d", c.SwarmSessionParallelism)
	}
	if c.SwarmAgentTimeoutSec < 1 {
		return fmt.Errorf("--swarm-agent-timeout-sec must be >= 1, got %d", c.SwarmAgentTimeoutSec)
	}
	if c.SwarmVFSMemCacheBytes < 1 {
		return fmt.Errorf("--swarm-vfs-mem-cache-bytes must be >= 1, got %d", c.SwarmVFSMemCacheBytes)
	}
	if c.SwarmVFSTTLSec < 0 {
		return fmt.Errorf("--swarm-vfs-ttl-sec must be >= 0, got %d", c.SwarmVFSTTLSec)
	}
	if c.SwarmMaxPullsPerLane < 0 {
		return fmt.Errorf("--swarm-max-pulls-per-lane must be >= 0, got %d", c.SwarmMaxPullsPerLane)
	}
	if c.SwarmPlanOnly && c.Mode != ModeSwarmMultiwayMergeTest {
		return errors.New("--swarm-plan-only requires --mode=swarm-multiway-merge-test")
	}
	if c.DirectGeminiPort < 1 || c.DirectGeminiPort > 65535 {
		return fmt.Errorf("--direct-gemini-port must be in [1, 65535], got %d", c.DirectGeminiPort)
	}
	if c.Mode == ModeSwarmMultiwayMergeTest {
		if strings.TrimSpace(c.RepoDir) == "" {
			return errors.New("--repo-dir is strictly required and must not be empty for --mode=swarm-multiway-merge-test")
		}
		if IsProModel(c.EffectiveSwarmAgentModel()) {
			return fmt.Errorf("--swarm-agent-model %q is rejected in --agent-mode=%s: slow *-pro* models are disallowed; use gemini-4-hydrogen or a flash model", c.EffectiveSwarmAgentModel(), c.AgentMode)
		}
		if c.AgentMode == AgentModeAgy {
			if strings.TrimSpace(c.AgentTemplateAgy) == "" {
				return errors.New("--agent-template-agy must not be empty when --agent-mode=agy")
			}
			if strings.TrimSpace(c.DirectGeminiHost) == "" {
				return errors.New("--direct-gemini-host must not be empty when --agent-mode=agy")
			}
			if !c.DryRun && !c.SwarmPlanOnly {
				if err := ValidateCredentialURI(c.GeminiAPIKeyCredentialURI); err != nil {
					return fmt.Errorf("invalid --gemini-api-key-credential-uri (or GEMINI_API_KEY_CREDENTIAL_URI) for live --agent-mode=agy direct ATE egress: %w", err)
				}
			} else if strings.TrimSpace(c.GeminiAPIKeyCredentialURI) != "" {
				if err := ValidateCredentialURI(c.GeminiAPIKeyCredentialURI); err != nil {
					return fmt.Errorf("invalid --gemini-api-key-credential-uri: %w", err)
				}
			}
		}
		if c.AgentMode == AgentModeJetski && strings.TrimSpace(c.MarinaLauncherURL) == "" {
			return errors.New("--marina-launcher-url must not be empty when --agent-mode=jetski")
		}
	}
	if !c.DryRun && !c.SwarmPlanOnly && c.Mode != ModeReportOnly && !c.AllowLive {
		return errors.New("refusing live execution without --allow-live or LINUX_REPLAY_ALLOW_LIVE=1 (pass --dry-run to validate offline)")
	}
	return nil
}

// ValidateCredentialURI rejects blank values, raw Gemini API keys (AIza...),
// and strings lacking a URI scheme (such as secret://...).
func ValidateCredentialURI(raw string) error {
	uri := strings.TrimSpace(raw)
	if uri == "" {
		return errors.New("credential URI must not be empty")
	}
	if strings.HasPrefix(strings.ToLower(uri), "aiza") {
		return errors.New("raw Gemini API key is forbidden; pass a Substrate credential URI such as secret://jj-server/gemini-api-key")
	}
	if strings.ContainsAny(uri, " \t\r\n") {
		return fmt.Errorf("credential URI %q must not contain whitespace", uri)
	}
	scheme, target, ok := strings.Cut(uri, "://")
	if !ok || scheme == "" || strings.Trim(target, "/") == "" {
		return fmt.Errorf("credential URI %q must use a scheme such as secret://<namespace>/<name>", uri)
	}
	return nil
}

// IsProModel reports whether model selects a slow pro-tier model disallowed in swarm benchmarks.
func IsProModel(model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	return m == "pro" || strings.Contains(m, "-pro") || strings.Contains(m, "pro-")
}

// EffectiveSwarmAgentModel returns the explicit model override or DefaultSwarmAgyModel
// for both agy and jetski swarm modes so comparisons default to the same model.
func (c Config) EffectiveSwarmAgentModel() string {
	if m := strings.TrimSpace(c.SwarmAgentModel); m != "" {
		return m
	}
	if c.AgentMode == AgentModeAgy || c.AgentMode == AgentModeJetski {
		return DefaultSwarmAgyModel
	}
	return ""
}

// EffectiveSwarmAgentWorkspace resolves auto to mount (agy) or exchange (jetski),
// or returns the explicit workspace override.
func (c Config) EffectiveSwarmAgentWorkspace() string {
	return ResolveSwarmAgentWorkspace(c.SwarmAgentWorkspace, c.AgentMode)
}

// ResolveSwarmAgentWorkspace resolves raw workspace mode for the given agent backend.
func ResolveSwarmAgentWorkspace(raw, agentMode string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case AgentWorkspaceMount:
		return AgentWorkspaceMount
	case AgentWorkspaceExchange:
		return AgentWorkspaceExchange
	default:
		if strings.ToLower(strings.TrimSpace(agentMode)) == AgentModeJetski {
			return AgentWorkspaceExchange
		}
		return AgentWorkspaceMount
	}
}

// BackendOutDir returns the per-backend raw JSON output subdirectory inside OutDir.
func (c Config) BackendOutDir(backend string) string {
	b := strings.TrimSpace(backend)
	if b == "" {
		b = c.Backend
	}
	base := filepath.Clean(c.OutDir)
	if filepath.Base(base) == b {
		return base
	}
	return filepath.Join(base, b)
}

// ValidateNonCitCPath rejects empty paths and any path (or symlink target) inside CitC.
func ValidateNonCitCPath(rawPath string) error {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return errors.New("output path must not be empty")
	}
	absPath, err := filepath.Abs(trimmed)
	if err != nil {
		return fmt.Errorf("resolving absolute path %q: %w", trimmed, err)
	}
	if IsInsideCitC(absPath) {
		return fmt.Errorf("%w: %q", ErrCitCPath, absPath)
	}
	// Resolve existing ancestor symlinks so symlinks pointing into CitC are caught too.
	probe := absPath
	for {
		resolved, evalErr := filepath.EvalSymlinks(probe)
		if evalErr == nil {
			if IsInsideCitC(resolved) {
				return fmt.Errorf("%w: %q -> %q", ErrCitCPath, absPath, resolved)
			}
			break
		}
		parent := filepath.Dir(probe)
		if parent == probe {
			break
		}
		probe = parent
	}
	return nil
}

// IsInsideCitC reports whether p points inside a workspace rooted by a .citc directory.
func IsInsideCitC(p string) bool {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return false
	}
	cur := filepath.Clean(trimmed)
	for {
		if filepath.Base(cur) == ".citc" {
			return true
		}
		if _, err := os.Stat(filepath.Join(cur, ".citc")); err == nil {
			return true
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return false
		}
		cur = parent
	}
}

func envOr(getenv func(string) string, key, fallback string) string {
	if v := strings.TrimSpace(getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envBool(getenv func(string) string, key string, fallback bool) bool {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return fallback
	}
	switch strings.ToLower(raw) {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return fallback
	}
}

func envInt(getenv func(string) string, key string, fallback int) int {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return v
}

func envInt64(getenv func(string) string, key string, fallback int64) int64 {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return fallback
	}
	return v
}

// HarnessPlacement describes where the linux_replay process runs and which
// jj-server endpoint it dials, so reports state the real network path. A
// loopback endpoint outside a pod is labeled as a local tunnel because the
// harness reaches the cluster through kubectl port-forward in that setup.
func HarnessPlacement(getenv func(string) string, hostname, serverURL string) string {
	if getenv == nil {
		getenv = os.Getenv
	}
	host := strings.TrimSpace(hostname)
	if host == "" {
		host = "unknown-host"
	}
	endpoint := strings.TrimSpace(serverURL)
	endpointHost := endpoint
	if u, err := url.Parse(endpoint); err == nil && u.Host != "" {
		endpoint = u.Host
		endpointHost = u.Hostname()
	}
	if strings.TrimSpace(getenv("KUBERNETES_SERVICE_HOST")) != "" {
		return fmt.Sprintf("in-cluster pod %s -> %s", host, endpoint)
	}
	switch strings.ToLower(endpointHost) {
	case "127.0.0.1", "localhost", "::1":
		return fmt.Sprintf("external host %s -> %s (loopback tunnel, e.g. kubectl port-forward)", host, endpoint)
	}
	return fmt.Sprintf("external host %s -> %s", host, endpoint)
}

// CurrentHarnessPlacement returns HarnessPlacement for this process.
func CurrentHarnessPlacement(serverURL string) string {
	host, _ := os.Hostname()
	return HarnessPlacement(os.Getenv, host, serverURL)
}
