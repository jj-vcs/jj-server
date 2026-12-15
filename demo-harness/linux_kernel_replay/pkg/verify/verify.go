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

package verify

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/gitwalk"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/grpcwire"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/ingest"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/livewindow"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/stats"
)

// CommitParityCheck captures byte-exact Git SHA-1 verification for one historical commit.
type CommitParityCheck struct {
	Label             string `json:"label"`
	ExpectedCommitOID string `json:"expected_commit_oid"`
	ServerCommitOID   string `json:"server_commit_oid"`
	ExpectedTreeOID   string `json:"expected_tree_oid"`
	ServerTreeOID     string `json:"server_tree_oid"`
	ExpectedParents   int    `json:"expected_parents"`
	ServerParents     int    `json:"server_parents"`
	ParentsExactMatch bool   `json:"parents_exact_match"`
	Passed            bool   `json:"passed"`
	Error             string `json:"error,omitempty"`
}

// OIDParityResult holds Stage 3.1 byte-exact Git SHA-1 OID parity results.
type OIDParityResult struct {
	Checks                []CommitParityCheck `json:"checks"`
	RootTreeEntryCountGit int                 `json:"root_tree_entry_count_git"`
	RootTreeEntryCountSrv int                 `json:"root_tree_entry_count_server"`
	RootTreeMatch         bool                `json:"root_tree_match"`
	PrefixResolveMatched  bool                `json:"prefix_resolve_matched"`
	LargeBlobExpectedOID  string              `json:"large_blob_expected_oid"`
	LargeBlobExpectedSize int64               `json:"large_blob_expected_size"`
	LargeBlobServerSize   int64               `json:"large_blob_server_size"`
	LargeBlobSHA256Match  bool                `json:"large_blob_sha256_match"`
	Passed                bool                `json:"passed"`
	Error                 string              `json:"error,omitempty"`
}

// GraphQuerySuiteResult holds Stage 3.2 symmetric in-server HTTP /graph/* results and /graphz snapshot.
type GraphQuerySuiteResult struct {
	TipCommitOID string                 `json:"tip_commit_oid"`
	TipTreeOID   string                 `json:"tip_tree_oid,omitempty"`
	OctopusOID   string                 `json:"octopus_oid"`
	WorkspaceID  string                 `json:"workspace_id"`
	Queries      []QueryBenchmark       `json:"queries"`
	Graphz       *ingest.GraphzSnapshot `json:"graphz,omitempty"`
	Statz        *ingest.StatzSnapshot  `json:"statz,omitempty"`
	Passed       bool                   `json:"passed"`
	Error        string                 `json:"error,omitempty"`
}

// ClientUXResult holds Stage 3.3 real client UX measurements at scale (~1.51M commits / ~97k files)
// across DefaultClientUXSamples (n=5) independent jj-vfs mounts with real p50/p95 stats.
type ClientUXResult struct {
	ClientFlavor        string        `json:"client_flavor"`
	MountMode           string        `json:"mount_mode"`
	Samples             int           `json:"samples"`
	FUSEMountLatencyMs  float64       `json:"fuse_mount_latency_ms"`
	FUSEMountStatsMs    stats.Summary `json:"fuse_mount_stats_ms,omitempty"`
	StatusLatencyMs     float64       `json:"status_latency_ms"`
	StatusStatsMs       stats.Summary `json:"status_stats_ms,omitempty"`
	Log50LatencyMs      float64       `json:"log_50_latency_ms"`
	Log50StatsMs        stats.Summary `json:"log_50_stats_ms,omitempty"`
	DiffLatencyMs       float64       `json:"diff_latency_ms"`
	DiffStatsMs         stats.Summary `json:"diff_stats_ms,omitempty"`
	LargeBlobPath       string        `json:"large_blob_path"`
	LargeBlobReadMs     float64       `json:"large_blob_read_ms"`
	LargeBlobReadStats  stats.Summary `json:"large_blob_read_stats_ms,omitempty"`
	LargeBlobBytes      int64         `json:"large_blob_bytes"`
	LargeBlobSHA256     string        `json:"large_blob_sha256"`
	AgentVmRSSDeltaMiB  float64       `json:"agent_vmrss_delta_mib"`
	ServerVmRSSDeltaMiB float64       `json:"server_vmrss_delta_mib"`
	Passed              bool          `json:"passed"`
	Error               string        `json:"error,omitempty"`
}

// ZeroAXAuditResult holds Stage 3.4 direct-Substrate and zero-AX cluster audit assertions.
type ZeroAXAuditResult struct {
	LegacyNamespaceAbsent     bool    `json:"legacy_namespace_absent"`
	LegacyPodCount            int     `json:"legacy_pod_count"`
	LegacyRBACCount           int     `json:"legacy_rbac_count"`
	DemoAgentdHealthzOK       bool    `json:"demo_agentd_healthz_ok"`
	DemoAgentdExitZeroOK      bool    `json:"demo_agentd_exit_zero_ok"`
	DemoAgentdExitNonZeroCode int     `json:"demo_agentd_exit_nonzero_code"`
	DemoAgentdExitNonZeroOK   bool    `json:"demo_agentd_exit_nonzero_ok"`
	EgressBlockedExternalOK   bool    `json:"egress_blocked_external_ok"`
	WarmTagCreated            bool    `json:"warm_tag_created"`
	WarmTagClonePreserved     bool    `json:"warm_tag_clone_preserved"`
	WarmCloneReadyMs          float64 `json:"warm_clone_ready_ms"`
	Passed                    bool    `json:"passed"`
	Error                     string  `json:"error,omitempty"`
}

// Summary aggregates all four Stage 3 verification suites for one datastore backend.
type Summary struct {
	SchemaVersion    string                `json:"schema_version"`
	RunID            string                `json:"run_id"`
	Backend          string                `json:"backend"`
	ProjectID        string                `json:"project_id"`
	RepoID           string                `json:"repo_id"`
	StartedAt        string                `json:"started_at"`
	FinishedAt       string                `json:"finished_at"`
	WallSeconds      float64               `json:"wall_seconds"`
	OIDParity        OIDParityResult       `json:"oid_parity"`
	GraphQueries     GraphQuerySuiteResult `json:"graph_queries"`
	ClientUX         ClientUXResult        `json:"client_ux"`
	ZeroAXAudit      ZeroAXAuditResult     `json:"zero_ax_audit"`
	HarnessPlacement string                `json:"harness_placement,omitempty"`
	Passed           bool                  `json:"passed"`
	FailureReason    []string              `json:"failure_reasons,omitempty"`
}

// Run executes all Stage 3 verification checks against the live datastore and cluster.
func Run(ctx context.Context, cfg config.Config, dataClient *grpcwire.Client) (*Summary, error) {
	outDir := cfg.BackendOutDir(cfg.Backend)
	if err := config.ValidateNonCitCPath(outDir); err != nil {
		return nil, err
	}
	workDir := filepath.Join(outDir, "verify-work")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		return nil, fmt.Errorf("creating verify work dir %q: %v", workDir, err)
	}

	started := time.Now().UTC()
	sum := &Summary{
		SchemaVersion: config.SchemaVersion,
		RunID:         cfg.RunID,
		Backend:       cfg.Backend,
		ProjectID:     cfg.ProjectID,
		RepoID:        cfg.RepoID,
		StartedAt:     started.Format(time.RFC3339),

		HarnessPlacement: config.CurrentHarnessPlacement(cfg.ServerAddr),
	}

	inv, err := gitwalk.DiscoverRepoInventory(ctx, cfg.GitBin, cfg.RepoDir, cfg.SinceRef, cfg.EndRef, cfg.LargeBlobPath)
	if err != nil {
		sum.FailureReason = append(sum.FailureReason, "repo inventory: "+err.Error())
		return finalizeSummary(sum, started, outDir), err
	}
	tipOID := inv.HeadCommitOID
	octopusOID := strings.TrimSpace(cfg.OctopusOID)
	if octopusOID == "" {
		octopusOID = inv.LargestOctopusOID
	}

	// If Stage 1 excluded the live window, verify OID parity against Stage 1's historical tip too.
	if histTip := loadHistoricalTipFromIngest(outDir); histTip != "" {
		tipOID = histTip
	}

	// 3.1 Byte-exact Git SHA-1 OID parity.
	sum.OIDParity = runOIDParityChecks(ctx, cfg, dataClient, inv, tipOID, octopusOID)
	if !sum.OIDParity.Passed {
		sum.FailureReason = append(sum.FailureReason, "oid_parity: "+sum.OIDParity.Error)
	}

	// 3.2 Deep ISO GQL vs Recursive SQL benchmarks at scale.
	sum.GraphQueries = runGraphQueryBenchmarks(ctx, cfg, dataClient, tipOID, octopusOID)
	if !sum.GraphQueries.Passed {
		sum.FailureReason = append(sum.FailureReason, "graph_queries: "+sum.GraphQueries.Error)
	}

	// 3.3 Real Client UX at scale (~1.51M commits / ~97k files, jj-vfs FUSE + 24 MB blob cold read).
	sum.ClientUX = runClientUXCheck(ctx, cfg, workDir, tipOID, inv)
	if !sum.ClientUX.Passed {
		sum.FailureReason = append(sum.FailureReason, "client_ux: "+sum.ClientUX.Error)
	}

	// 3.4 Zero-AX Direct-Substrate Audit.
	sum.ZeroAXAudit = runZeroAXDirectSubstrateAudit(ctx, cfg, workDir)
	if !sum.ZeroAXAudit.Passed {
		sum.FailureReason = append(sum.FailureReason, "zero_ax_audit: "+sum.ZeroAXAudit.Error)
	}

	return finalizeSummary(sum, started, outDir), nil
}

func finalizeSummary(sum *Summary, started time.Time, outDir string) *Summary {
	sum.FinishedAt = time.Now().UTC().Format(time.RFC3339)
	sum.WallSeconds = stats.Round2(time.Since(started).Seconds())
	sum.Passed = sum.OIDParity.Passed && sum.GraphQueries.Passed && sum.ClientUX.Passed && sum.ZeroAXAudit.Passed && len(sum.FailureReason) == 0
	raw, err := json.MarshalIndent(sum, "", "  ")
	if err == nil {
		_ = os.WriteFile(filepath.Join(outDir, "verify_summary.json"), append(raw, '\n'), 0o644)
	}
	return sum
}

func loadHistoricalTipFromIngest(outDir string) string {
	raw, err := os.ReadFile(filepath.Join(outDir, "ingest_summary.json"))
	if err != nil {
		return ""
	}
	var s struct {
		HistoricalTipOID string `json:"historical_tip_oid"`
	}
	if json.Unmarshal(raw, &s) == nil {
		return strings.TrimSpace(s.HistoricalTipOID)
	}
	return ""
}

func runOIDParityChecks(ctx context.Context, cfg config.Config, dataClient *grpcwire.Client, inv gitwalk.RepoInventory, tipOID, octopusOID string) OIDParityResult {
	res := OIDParityResult{
		LargeBlobExpectedOID:  inv.LargeBlobOID,
		LargeBlobExpectedSize: inv.LargeBlobSizeBytes,
	}

	targets := []struct {
		label string
		oid   string
	}{
		{label: "tip_commit", oid: tipOID},
		{label: "root_commit", oid: inv.RootCommitOID},
		{label: "largest_octopus_merge", oid: octopusOID},
	}

	allChecksOK := true
	for _, tgt := range targets {
		if strings.TrimSpace(tgt.oid) == "" {
			continue
		}
		chk := verifyOneCommitParity(ctx, cfg, dataClient, tgt.label, tgt.oid)
		res.Checks = append(res.Checks, chk)
		if !chk.Passed {
			allChecksOK = false
			if res.Error == "" {
				res.Error = fmt.Sprintf("%s (%s): %s", tgt.label, tgt.oid, chk.Error)
			}
		}
	}

	// Verify tip root tree entry count parity via Workspaces.ReadTree.
	tipTreeHex, err := gitOutput(ctx, cfg.GitBin, cfg.RepoDir, "rev-parse", tipOID+"^{tree}")
	if err == nil && tipTreeHex != "" {
		gitLines, gErr := gitOutput(ctx, cfg.GitBin, cfg.RepoDir, "ls-tree", "--name-only", tipTreeHex)
		if gErr == nil {
			for _, line := range strings.Split(strings.TrimSpace(gitLines), "\n") {
				if strings.TrimSpace(line) != "" {
					res.RootTreeEntryCountGit++
				}
			}
		}
		srvTree, sErr := dataClient.ReadTree(ctx, cfg.ProjectID, tipTreeHex)
		if sErr == nil {
			res.RootTreeEntryCountSrv = len(srvTree.Entries)
			res.RootTreeMatch = res.RootTreeEntryCountGit > 0 && res.RootTreeEntryCountGit == res.RootTreeEntryCountSrv
		} else if res.Error == "" {
			res.Error = fmt.Sprintf("ReadTree(%s): %v", tipTreeHex, sErr)
		}
	}

	// Verify prefix resolution on 10-char hex prefix of tip commit.
	if len(tipOID) >= 10 {
		resolved, found, pErr := dataClient.ResolveCommitPrefix(ctx, cfg.ProjectID, cfg.RepoID, tipOID[:10])
		if pErr == nil && found && strings.EqualFold(resolved, tipOID) {
			res.PrefixResolveMatched = true
		} else if res.Error == "" {
			res.Error = fmt.Sprintf("ResolveCommitPrefix(%s): found=%v resolved=%q err=%v", tipOID[:10], found, resolved, pErr)
		}
	}

	// Verify large 24 MB header blob byte-for-byte SHA-256 parity via Workspaces.ReadBlob.
	if inv.LargeBlobOID != "" {
		gitBlob, gErr := gitBytes(ctx, cfg.GitBin, cfg.RepoDir, "cat-file", "blob", inv.LargeBlobOID)
		if gErr == nil {
			gitSum := sha256.Sum256(gitBlob)
			srvBlob, totalSz, sErr := dataClient.ReadBlob(ctx, cfg.ProjectID, inv.LargeBlobOID, 0, 0)
			if sErr == nil {
				res.LargeBlobServerSize = int64(totalSz)
				if res.LargeBlobServerSize == 0 {
					res.LargeBlobServerSize = int64(len(srvBlob))
				}
				srvSum := sha256.Sum256(srvBlob)
				res.LargeBlobSHA256Match = bytes.Equal(gitSum[:], srvSum[:]) && int64(len(srvBlob)) == int64(len(gitBlob))
			} else if res.Error == "" {
				res.Error = fmt.Sprintf("ReadBlob(%s): %v", inv.LargeBlobOID, sErr)
			}
		}
	} else {
		res.LargeBlobSHA256Match = true
	}

	res.Passed = allChecksOK && len(res.Checks) >= 2 && res.RootTreeMatch && res.PrefixResolveMatched && res.LargeBlobSHA256Match
	return res
}

func verifyOneCommitParity(ctx context.Context, cfg config.Config, dataClient *grpcwire.Client, label, commitHex string) CommitParityCheck {
	chk := CommitParityCheck{
		Label:             label,
		ExpectedCommitOID: strings.ToLower(strings.TrimSpace(commitHex)),
	}
	rawCommit, err := gitBytes(ctx, cfg.GitBin, cfg.RepoDir, "cat-file", "commit", chk.ExpectedCommitOID)
	if err != nil {
		chk.Error = fmt.Sprintf("git cat-file commit: %v", err)
		return chk
	}
	parsed, err := gitwalk.ParseRawGitCommit(rawCommit)
	if err != nil {
		chk.Error = fmt.Sprintf("parsing raw commit: %v", err)
		return chk
	}
	chk.ExpectedTreeOID = parsed.Tree.Hex()
	chk.ExpectedParents = len(parsed.Parents)
	wantParents := make([]string, len(parsed.Parents))
	for i, p := range parsed.Parents {
		wantParents[i] = p.Hex()
	}

	oidBytes, err := hex.DecodeString(chk.ExpectedCommitOID)
	if err != nil {
		chk.Error = fmt.Sprintf("invalid hex %q: %v", chk.ExpectedCommitOID, err)
		return chk
	}
	srvCommit, err := dataClient.ReadCommit(ctx, cfg.RepoID, oidBytes)
	if err != nil {
		chk.Error = fmt.Sprintf("BackendService.ReadCommit: %v", err)
		return chk
	}
	chk.ServerCommitOID = hex.EncodeToString(srvCommit.CommitID)
	if len(srvCommit.RootTreeIDs) > 0 {
		chk.ServerTreeOID = hex.EncodeToString(srvCommit.RootTreeIDs[0])
	}
	var gotParents []string
	for _, p := range srvCommit.ParentCommitIDs {
		pHex := hex.EncodeToString(p)
		// Exclude virtual all-zero root parent injected by jj-server for 0-parent root commits.
		if pHex == strings.Repeat("0", 40) && chk.ExpectedParents == 0 {
			continue
		}
		gotParents = append(gotParents, pHex)
	}
	chk.ServerParents = len(gotParents)
	chk.ParentsExactMatch = slices.Equal(wantParents, gotParents)
	chk.Passed = chk.ServerCommitOID == chk.ExpectedCommitOID && chk.ServerTreeOID == chk.ExpectedTreeOID && chk.ParentsExactMatch
	if !chk.Passed {
		chk.Error = fmt.Sprintf("oid=%s/%s tree=%s/%s parents=%d/%d match=%v",
			chk.ServerCommitOID, chk.ExpectedCommitOID, chk.ServerTreeOID, chk.ExpectedTreeOID,
			chk.ServerParents, chk.ExpectedParents, chk.ParentsExactMatch)
	}
	return chk
}

func runGraphQueryBenchmarks(ctx context.Context, cfg config.Config, dataClient *grpcwire.Client, tipOID, octopusOID string) GraphQuerySuiteResult {
	res := GraphQuerySuiteResult{
		TipCommitOID: tipOID,
		OctopusOID:   octopusOID,
	}

	// Open a real workspace on tipOID to verify workspace checkout at scale and obtain tip root tree ID.
	wsName := fmt.Sprintf("verify-gql-%s", cfg.RunID)
	openResp, err := dataClient.OpenWorkspace(ctx, cfg.ProjectID, cfg.RepoID, wsName, tipOID)
	if err != nil {
		res.Error = fmt.Sprintf("OpenWorkspace(%s): %v", wsName, err)
		return res
	}
	res.WorkspaceID = openResp.WorkspaceID
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = dataClient.CloseWorkspace(cleanCtx, openResp.WorkspaceID)
	}()

	tipTreeOID := strings.ToLower(strings.TrimSpace(openResp.TreeID))
	if tipTreeOID == "" {
		if resolved, gErr := gitOutput(ctx, cfg.GitBin, cfg.RepoDir, "rev-parse", tipOID+"^{tree}"); gErr == nil {
			tipTreeOID = strings.ToLower(strings.TrimSpace(resolved))
		}
	}
	if tipTreeOID == "" {
		res.Error = fmt.Sprintf("unable to resolve root tree OID for tip commit %s", tipOID)
		return res
	}
	res.TipTreeOID = tipTreeOID

	isSpanner := cfg.Backend == config.BackendSpannerGraph
	lang := "Recursive SQL"
	if isSpanner {
		lang = "ISO GQL"
	}

	httpClient := newGraphHTTPClient()
	tokSrc := dataClient.TokenSource()

	// Q1: 64-hop commit ancestry via symmetric in-server GET /graph/ancestors (n=15).
	ancURL := BuildGraphAncestorsURL(cfg.AdminServer, cfg.ProjectID, tipOID, 64)
	b1 := benchmarkGraphQuery(ctx, cfg, tokSrc, httpClient, "commit_ancestry_64_hop", lang, "/graph/ancestors", ancURL, DefaultGraphQueryTrials, false)
	res.Queries = append(res.Queries, b1)

	// Q2: Largest octopus merge fan-in via symmetric in-server GET /graph/commit-parents (n=15).
	if octopusOID != "" {
		parentsURL := BuildGraphCommitParentsURL(cfg.AdminServer, cfg.ProjectID, octopusOID)
		b2 := benchmarkGraphQuery(ctx, cfg, tokSrc, httpClient, "octopus_merge_fan_in", lang, "/graph/commit-parents", parentsURL, DefaultGraphQueryTrials, false)
		res.Queries = append(res.Queries, b2)
	}

	// Q3: 16-hop tree object traversal via symmetric in-server GET /graph/tree-objects (n=15).
	treeURL := BuildGraphTreeObjectsURL(cfg.AdminServer, cfg.ProjectID, tipTreeOID, 16)
	b3 := benchmarkGraphQuery(ctx, cfg, tokSrc, httpClient, "workspace_tree_objects_16_hop", lang, "/graph/tree-objects", treeURL, DefaultGraphQueryTrials, true)
	res.Queries = append(res.Queries, b3)

	// Q4: Live :50052/statz and :50052/graphz snapshots.
	stz := ingest.FetchStatz(ctx, cfg.AdminServer, cfg.ProjectID)
	res.Statz = &stz
	if isSpanner {
		gph := ingest.FetchGraphz(ctx, cfg.AdminServer)
		res.Graphz = &gph
	}

	allOK := true
	for _, q := range res.Queries {
		if !q.Passed {
			allOK = false
			if res.Error == "" {
				res.Error = fmt.Sprintf("%s: %s", q.Name, q.Error)
			}
		}
	}
	if isSpanner && (res.Graphz == nil || res.Graphz.HTTPStatus != 200 || !res.Graphz.Enabled) {
		allOK = false
		if res.Error == "" {
			res.Error = "jj-server /graphz unavailable or disabled on spanner-graph backend"
		}
	}
	res.Passed = allOK
	return res
}

type clientUXSample struct {
	FUSEMountLatencyMs float64 `json:"fuse_mount_latency_ms"`
	StatusLatencyMs    float64 `json:"status_latency_ms"`
	Log50LatencyMs     float64 `json:"log_50_latency_ms"`
	DiffLatencyMs      float64 `json:"diff_latency_ms"`
	LargeBlobReadMs    float64 `json:"large_blob_read_ms"`
	LargeBlobBytes     int64   `json:"large_blob_bytes"`
	LargeBlobSHA256    string  `json:"large_blob_sha256"`
	AgentVmRSSDeltaMiB float64 `json:"agent_vmrss_delta_mib"`
}

// BuildClientUXScript constructs the multi-sample (default n=5) jj-vfs client UX
// benchmark script measuring cold FUSE mount, jj status, jj log -n 50, jj diff,
// and 24 MB header blob cold read across fresh per-sample mounts.
func BuildClientUXScript(largeBlobPath string, samples int) string {
	if samples < 1 {
		samples = DefaultClientUXSamples
	}
	return fmt.Sprintf(`set -euo pipefail
export LKR_BLOB_PATH=%q
export LKR_UX_SAMPLES=%d
rm -f /tmp/jj-vfs-ux-samples.jsonl
touch /tmp/jj-vfs-ux-samples.jsonl
for s in $(seq 1 "${LKR_UX_SAMPLES}"); do
  mnt="/workspace/ux-s${s}"
  sdir="/tmp/jj-vfs-ux-s${s}"
  rm -rf "${mnt}" "${sdir}"
  mkdir -p "${mnt}" "${sdir}"
  export LKR_UX_MNT="${mnt}"
  export LKR_UX_READY="${sdir}/ready.json"
  export T0_NS=$(date +%%s%%N)
  vfs_args=(run --mountpoint "${mnt}" --workspace-name "ux-s${s}" --server "${JJ_SERVER_URL}" --project "${JJ_SERVER_PROJECT}" --repo "${JJ_SERVER_REPO}" --base-commit "${JJ_SERVER_BASE}" --state-dir "${sdir}" --control-socket "${sdir}/vfs.sock" --ready-file "${LKR_UX_READY}")
  if [[ -n "${JJ_SERVER_CACHE_SOCKET:-}" && -S "${JJ_SERVER_CACHE_SOCKET}" ]]; then
    vfs_args+=(--cache-socket "${JJ_SERVER_CACHE_SOCKET}")
  fi
  jj-vfs "${vfs_args[@]}" -- bash -lc '
set -euo pipefail
stat "${LKR_UX_MNT}/Makefile" >/dev/null 2>&1 || stat "${LKR_UX_MNT}" >/dev/null
t1=$(date +%%s%%N)
cd "${LKR_UX_MNT}"
jj status >/dev/null
t2=$(date +%%s%%N)
jj log -n 50 >/dev/null
t3=$(date +%%s%%N)
jj diff >/dev/null
t4=$(date +%%s%%N)
python3 - "$T0_NS" "$t1" "$t2" "$t3" "$t4" "$LKR_UX_MNT" "$LKR_BLOB_PATH" "$LKR_UX_READY" <<"PY" >> /tmp/jj-vfs-ux-samples.jsonl
import hashlib, json, os, sys, time
t0, t1, t2, t3, t4 = [int(x) for x in sys.argv[1:6]]
mnt, rel, ready_path = sys.argv[6:9]
def rkb(pid):
    try:
        for ln in open(f"/proc/{pid}/status", encoding="utf-8"):
            if ln.startswith("VmRSS:"):
                return int(ln.split()[1])
    except OSError:
        return 0
    return 0
pid = int(json.load(open(ready_path, encoding="utf-8")).get("pid", 0))
r0 = rkb(pid)
tb0 = time.monotonic()
h = hashlib.sha256()
n = 0
with open(os.path.join(mnt, rel), "rb") as f:
    while True:
        chunk = f.read(1048576)
        if not chunk:
            break
        n += len(chunk)
        h.update(chunk)
blob_ms = (time.monotonic() - tb0) * 1000.0
r1 = rkb(pid)
print(json.dumps({
    "fuse_mount_latency_ms": round(max(0, t1 - t0) / 1e6, 2),
    "status_latency_ms": round(max(0, t2 - t1) / 1e6, 2),
    "log_50_latency_ms": round(max(0, t3 - t2) / 1e6, 2),
    "diff_latency_ms": round(max(0, t4 - t3) / 1e6, 2),
    "large_blob_read_ms": round(blob_ms, 2),
    "large_blob_bytes": n,
    "large_blob_sha256": h.hexdigest(),
    "agent_vmrss_delta_mib": round((r1 - r0) / 1024.0, 2),
}))
PY
'
  rm -rf "${mnt}" "${sdir}"
done
python3 - /tmp/jj-vfs-ux-samples.jsonl <<"PY"
import json, sys
samples = [json.loads(ln) for ln in open(sys.argv[1], encoding="utf-8") if ln.strip()]
print("===LKR_UX_BEGIN===")
print(json.dumps({"samples": samples}))
print("===LKR_UX_END===")
PY
`, largeBlobPath, samples)
}

func aggregateClientUXSamples(samples []clientUXSample, expectedSamples int, expectedBlobBytes int64, res *ClientUXResult) error {
	if expectedSamples < 1 {
		expectedSamples = DefaultClientUXSamples
	}
	if len(samples) != expectedSamples {
		return fmt.Errorf("client UX collected %d samples, want %d", len(samples), expectedSamples)
	}
	mountLats := make([]float64, 0, len(samples))
	statusLats := make([]float64, 0, len(samples))
	logLats := make([]float64, 0, len(samples))
	diffLats := make([]float64, 0, len(samples))
	blobLats := make([]float64, 0, len(samples))
	rssDeltas := make([]float64, 0, len(samples))

	var firstBytes int64
	var firstSHA string
	for i, s := range samples {
		if s.LargeBlobBytes <= 0 || strings.TrimSpace(s.LargeBlobSHA256) == "" {
			return fmt.Errorf("client UX sample %d returned invalid blob read (bytes=%d sha256=%q)", i+1, s.LargeBlobBytes, s.LargeBlobSHA256)
		}
		if expectedBlobBytes > 0 && s.LargeBlobBytes != expectedBlobBytes {
			return fmt.Errorf("client UX sample %d blob size = %d, want %d", i+1, s.LargeBlobBytes, expectedBlobBytes)
		}
		if i == 0 {
			firstBytes = s.LargeBlobBytes
			firstSHA = strings.ToLower(strings.TrimSpace(s.LargeBlobSHA256))
		} else if s.LargeBlobBytes != firstBytes || !strings.EqualFold(strings.TrimSpace(s.LargeBlobSHA256), firstSHA) {
			return fmt.Errorf("client UX sample %d blob mismatch (bytes=%d/%d sha=%s/%s)",
				i+1, s.LargeBlobBytes, firstBytes, s.LargeBlobSHA256, firstSHA)
		}
		mountLats = append(mountLats, s.FUSEMountLatencyMs)
		statusLats = append(statusLats, s.StatusLatencyMs)
		logLats = append(logLats, s.Log50LatencyMs)
		diffLats = append(diffLats, s.DiffLatencyMs)
		blobLats = append(blobLats, s.LargeBlobReadMs)
		rssDeltas = append(rssDeltas, s.AgentVmRSSDeltaMiB)
	}

	res.Samples = len(samples)
	res.FUSEMountStatsMs = stats.Compute(mountLats)
	res.StatusStatsMs = stats.Compute(statusLats)
	res.Log50StatsMs = stats.Compute(logLats)
	res.DiffStatsMs = stats.Compute(diffLats)
	res.LargeBlobReadStats = stats.Compute(blobLats)

	res.FUSEMountLatencyMs = res.FUSEMountStatsMs.P50
	res.StatusLatencyMs = res.StatusStatsMs.P50
	res.Log50LatencyMs = res.Log50StatsMs.P50
	res.DiffLatencyMs = res.DiffStatsMs.P50
	res.LargeBlobReadMs = res.LargeBlobReadStats.P50
	res.LargeBlobBytes = firstBytes
	res.LargeBlobSHA256 = firstSHA
	res.AgentVmRSSDeltaMiB = stats.Compute(rssDeltas).P50
	res.Passed = res.Samples == expectedSamples &&
		res.FUSEMountStatsMs.Count == expectedSamples &&
		res.FUSEMountLatencyMs > 0 &&
		res.LargeBlobBytes > 0 &&
		(expectedBlobBytes == 0 || res.LargeBlobBytes == expectedBlobBytes) &&
		res.LargeBlobSHA256 != ""
	return nil
}

func runClientUXCheck(ctx context.Context, cfg config.Config, workDir, tipOID string, inv gitwalk.RepoInventory) ClientUXResult {
	res := ClientUXResult{
		ClientFlavor:  "jj-lite",
		MountMode:     "fuse",
		LargeBlobPath: cfg.LargeBlobPath,
	}

	ctrl := &livewindow.SubstrateController{
		KubectlAteBin:   cfg.KubectlAteBin,
		KubeContext:     cfg.KubeContext,
		Atespace:        cfg.AgentAtespace,
		SystemNamespace: cfg.SystemNamespace,
		WorkDir:         workDir,
		DemoAgentdPort:  cfg.DemoAgentdPort,
	}
	if err := ctrl.ReconcileActorTemplate(ctx, cfg.AgentTemplateJJLite, cfg.AgentImageJJLite, "jj-lite", cfg.ActorCPUMillicores, cfg.ActorMemoryBytes); err != nil {
		res.Error = fmt.Sprintf("reconciling jj-lite template: %v", err)
		return res
	}

	actorName := fmt.Sprintf("lkr-%s-ux", strings.ToLower(cfg.RunID))
	if len(actorName) > 48 {
		actorName = actorName[:48]
	}
	if err := ctrl.CreateActor(ctx, actorName, cfg.AgentTemplateJJLite, ""); err != nil {
		res.Error = fmt.Sprintf("CreateActor(%s): %v", actorName, err)
		return res
	}
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = ctrl.SuspendActor(cleanCtx, actorName)
		_ = ctrl.DeleteActor(cleanCtx, actorName)
	}()

	if err := ctrl.ApplyStrictEgressPolicy(ctx, actorName); err != nil {
		res.Error = err.Error()
		return res
	}
	if err := ctrl.ResumeActor(ctx, actorName); err != nil {
		res.Error = err.Error()
		return res
	}

	client, cleanupProxy, err := openDemoAgentdClient(ctx, cfg, ctrl, actorName)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	defer cleanupProxy()

	_, _, rssBefore := ingest.SampleServerResources(ctx, cfg)
	uxRepo := fmt.Sprintf("%s-%s", cfg.ProjectID, actorName)
	script := BuildClientUXScript(cfg.LargeBlobPath, DefaultClientUXSamples)

	st, err := client.Run(ctx, cfg.AgentAtespace, actorName, livewindow.DemoAgentdRunRequest{
		TaskID:   actorName + "-ux",
		Commands: []string{"bash", "-lc", script},
		Env: map[string]string{
			"JJ_SERVER_URL":         fmt.Sprintf("http://jj-server.%s.svc.cluster.local:50051", cfg.SystemNamespace),
			"JJ_SERVER_PROJECT":     cfg.ProjectID,
			"JJ_SERVER_REPO":        uxRepo,
			"JJ_SERVER_BASE":        tipOID,
			"JJ_SERVER_CLIENT_MODE": "jj-lite",
		},
		Workdir:    "/workspace",
		TimeoutSec: 600,
		Sync:       true,
	})
	_, _, rssAfter := ingest.SampleServerResources(ctx, cfg)
	res.ServerVmRSSDeltaMiB = stats.Round2(rssAfter - rssBefore)
	if err != nil || st.State != "COMPLETED" || st.ExitCode != 0 {
		tail := strings.TrimSpace(st.Output)
		if len(tail) > 240 {
			tail = tail[len(tail)-240:]
		}
		res.Error = fmt.Sprintf("UX actor failed: err=%v state=%s exit=%d tail=%q", err, st.State, st.ExitCode, tail)
		return res
	}
	var parsed struct {
		Samples []clientUXSample `json:"samples"`
	}
	if err := extractDelimited(st.Output, "===LKR_UX_BEGIN===", "===LKR_UX_END===", &parsed); err != nil {
		res.Error = err.Error()
		return res
	}
	if err := aggregateClientUXSamples(parsed.Samples, DefaultClientUXSamples, inv.LargeBlobSizeBytes, &res); err != nil {
		res.Error = err.Error()
		return res
	}
	return res
}

func runZeroAXDirectSubstrateAudit(ctx context.Context, cfg config.Config, workDir string) ZeroAXAuditResult {
	res := ZeroAXAuditResult{}

	// 1. Assert zero legacy AX namespaces, pods, and RBAC resources on cluster.
	nsOut, nsErr := execKubectl(ctx, cfg, "get", "namespace", "ax-system", "--ignore-not-found", "-o", "name")
	res.LegacyNamespaceAbsent = nsErr == nil && strings.TrimSpace(nsOut) == ""

	podOut, _ := execKubectl(ctx, cfg, "-n", "ax-system", "get", "pods", "--ignore-not-found", "-o", "name")
	res.LegacyPodCount = len(strings.Fields(strings.TrimSpace(podOut)))

	rbacOut, _ := execKubectl(ctx, cfg, "get", "clusterroles,clusterrolebindings", "-o", "name")
	for _, line := range strings.Split(rbacOut, "\n") {
		lower := strings.ToLower(strings.TrimSpace(line))
		if strings.Contains(lower, "ax-system") || strings.Contains(lower, "ax-server") {
			res.LegacyRBACCount++
		}
	}

	// 2. Live direct-Substrate smoke actor: demo-agentd /healthz, exit-0 + exit-7 capture,
	//    strict EgressPolicy external-block check, CreateTag warm snapshot + clone verification.
	ctrl := &livewindow.SubstrateController{
		KubectlAteBin:   cfg.KubectlAteBin,
		KubeContext:     cfg.KubeContext,
		Atespace:        cfg.AgentAtespace,
		SystemNamespace: cfg.SystemNamespace,
		WorkDir:         workDir,
		DemoAgentdPort:  cfg.DemoAgentdPort,
	}
	runTag := strings.ToLower(cfg.RunID)
	if len(runTag) > 28 {
		runTag = runTag[:28]
	}
	actor1 := fmt.Sprintf("lkr-%s-audit1", runTag)
	actor2 := fmt.Sprintf("lkr-%s-audit2", runTag)
	tagName := fmt.Sprintf("lkr-%s-warmtag", runTag)

	if err := ctrl.CreateActor(ctx, actor1, cfg.AgentTemplateJJLite, ""); err != nil {
		res.Error = fmt.Sprintf("CreateActor(%s): %v", actor1, err)
		return res
	}
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = ctrl.SuspendActor(cleanCtx, actor1)
		_ = ctrl.DeleteActor(cleanCtx, actor1)
		_ = ctrl.SuspendActor(cleanCtx, actor2)
		_ = ctrl.DeleteActor(cleanCtx, actor2)
		_ = ctrl.DeleteTag(cleanCtx, tagName)
	}()

	if err := ctrl.ApplyStrictEgressPolicy(ctx, actor1); err != nil {
		res.Error = err.Error()
		return res
	}
	if err := ctrl.ResumeActor(ctx, actor1); err != nil {
		res.Error = err.Error()
		return res
	}

	client1, close1, err := openDemoAgentdClient(ctx, cfg, ctrl, actor1)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	defer close1()

	if h, hErr := client1.Healthz(ctx, cfg.AgentAtespace, actor1); hErr == nil && strings.EqualFold(h.Status, "ok") {
		res.DemoAgentdHealthzOK = true
	}

	marker := "warm-snapshot-" + cfg.RunID
	st0, err0 := client1.Run(ctx, cfg.AgentAtespace, actor1, livewindow.DemoAgentdRunRequest{
		TaskID:     actor1 + "-ok",
		Commands:   []string{"bash", "-lc", fmt.Sprintf("printf '%s' > /workspace/.warm_marker && printf 'ok'", marker)},
		Workdir:    "/workspace",
		TimeoutSec: 60,
		Sync:       true,
	})
	res.DemoAgentdExitZeroOK = err0 == nil && st0.State == "COMPLETED" && st0.ExitCode == 0

	st7, err7 := client1.Run(ctx, cfg.AgentAtespace, actor1, livewindow.DemoAgentdRunRequest{
		TaskID:     actor1 + "-exit7",
		Commands:   []string{"bash", "-lc", "exit 7"},
		Workdir:    "/workspace",
		TimeoutSec: 60,
		Sync:       true,
	})
	if err7 == nil {
		res.DemoAgentdExitNonZeroCode = st7.ExitCode
		res.DemoAgentdExitNonZeroOK = st7.State == "FAILED" && st7.ExitCode == 7
	}

	// Verify strict EgressPolicy denies external internet access from inside actor1.
	stEg, errEg := client1.Run(ctx, cfg.AgentAtespace, actor1, livewindow.DemoAgentdRunRequest{
		TaskID:     actor1 + "-egress-deny",
		Commands:   []string{"bash", "-lc", "curl -fsS --max-time 5 https://example.com >/dev/null 2>&1 && exit 0 || exit 42"},
		Workdir:    "/workspace",
		TimeoutSec: 30,
		Sync:       true,
	})
	res.EgressBlockedExternalOK = errEg == nil && stEg.ExitCode == 42

	// Synchronously suspend actor1 (--mode=sync), CreateTag warm snapshot, and clone actor2 from tagName.
	if err := ctrl.SuspendActorSync(ctx, actor1); err == nil {
		if tErr := ctrl.CreateTag(ctx, tagName, actor1); tErr == nil {
			res.WarmTagCreated = true
			tClone := time.Now()
			if cErr := ctrl.CreateActor(ctx, actor2, cfg.AgentTemplateJJLite, tagName); cErr == nil {
				if eErr := ctrl.ApplyStrictEgressPolicy(ctx, actor2); eErr == nil {
					if rErr := ctrl.ResumeActor(ctx, actor2); rErr == nil {
						if client2, close2, oErr := openDemoAgentdClient(ctx, cfg, ctrl, actor2); oErr == nil {
							defer close2()
							if _, hErr := client2.Healthz(ctx, cfg.AgentAtespace, actor2); hErr == nil {
								res.WarmCloneReadyMs = stats.Round2(float64(time.Since(tClone).Microseconds()) / 1000.0)
								stClone, cRunErr := client2.Run(ctx, cfg.AgentAtespace, actor2, livewindow.DemoAgentdRunRequest{
									TaskID:     actor2 + "-check-marker",
									Commands:   []string{"bash", "-lc", "cat /workspace/.warm_marker"},
									Workdir:    "/workspace",
									TimeoutSec: 30,
									Sync:       true,
								})
								res.WarmTagClonePreserved = cRunErr == nil && stClone.ExitCode == 0 && strings.TrimSpace(stClone.Output) == marker
							}
						}
					}
				}
			}
		}
	}

	res.Passed = res.LegacyNamespaceAbsent && res.LegacyPodCount == 0 && res.LegacyRBACCount == 0 &&
		res.DemoAgentdHealthzOK && res.DemoAgentdExitZeroOK && res.DemoAgentdExitNonZeroOK &&
		res.EgressBlockedExternalOK && res.WarmTagCreated && res.WarmTagClonePreserved
	if !res.Passed && res.Error == "" {
		res.Error = fmt.Sprintf("audit failed: nsAbsent=%v pods=%d rbac=%d healthz=%v exit0=%v exit7=%v egressDeny=%v tag=%v clone=%v",
			res.LegacyNamespaceAbsent, res.LegacyPodCount, res.LegacyRBACCount,
			res.DemoAgentdHealthzOK, res.DemoAgentdExitZeroOK, res.DemoAgentdExitNonZeroOK,
			res.EgressBlockedExternalOK, res.WarmTagCreated, res.WarmTagClonePreserved)
	}
	return res
}

func openDemoAgentdClient(ctx context.Context, cfg config.Config, ctrl *livewindow.SubstrateController, actorName string) (*livewindow.DemoAgentdClient, func(), error) {
	if _, err := os.Stat(cfg.SubstrateRouterCert); err == nil || strings.HasPrefix(cfg.SubstrateRouterURL, "http://") {
		c, cErr := livewindow.NewDemoAgentdClient(cfg.SubstrateRouterURL, cfg.SubstrateRouterCert, cfg.SubstrateRouterCA, cfg.DemoAgentdPort)
		if cErr != nil {
			return nil, func() {}, cErr
		}
		return c, func() {}, nil
	}
	proxy, err := ctrl.OpenActorProxy(ctx, actorName)
	if err != nil {
		return nil, func() {}, err
	}
	c, cErr := livewindow.NewDemoAgentdClient(proxy.BaseURL, "", "", cfg.DemoAgentdPort)
	if cErr != nil {
		proxy.Close()
		return nil, func() {}, cErr
	}
	return c, proxy.Close, nil
}

func execKubectl(ctx context.Context, cfg config.Config, extra ...string) (string, error) {
	var args []string
	if strings.TrimSpace(cfg.KubeContext) != "" {
		args = append(args, "--context", strings.TrimSpace(cfg.KubeContext))
	}
	args = append(args, extra...)
	cmd := exec.CommandContext(ctx, cfg.KubectlBin, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("kubectl %v: %v (%s)", extra, err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

func gitOutput(ctx context.Context, gitBin, repoDir string, args ...string) (string, error) {
	b, err := gitBytes(ctx, gitBin, repoDir, args...)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

func gitBytes(ctx context.Context, gitBin, repoDir string, args ...string) ([]byte, error) {
	if strings.TrimSpace(gitBin) == "" {
		gitBin = "git"
	}
	full := append([]string{"--git-dir=" + repoDir}, args...)
	cmd := exec.CommandContext(ctx, gitBin, full...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git %v: %v (%s)", args, err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

func extractDelimited(raw, begin, end string, dst any) error {
	cleaned := strings.ReplaceAll(raw, "\r\n", "\n")
	s := strings.Index(cleaned, begin)
	if s < 0 {
		return fmt.Errorf("missing marker %q in actor output", begin)
	}
	rest := cleaned[s+len(begin):]
	e := strings.Index(rest, end)
	if e < 0 {
		return fmt.Errorf("missing marker %q in actor output", end)
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(rest[:e])), dst); err != nil {
		return fmt.Errorf("decoding delimited JSON: %v", err)
	}
	return nil
}

// ParseInt64 parses a trimmed integer string, returning 0 on error.
func ParseInt64(raw string) int64 {
	v, _ := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	return v
}
