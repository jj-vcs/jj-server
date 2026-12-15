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

package swarmmerge

import (
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/grpcwire"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/ingest"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/livewindow"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/stats"
)

const (
	truthCompareWorkers = 8
	// maxActorNameLen keeps unit names within the Substrate Actor name limit used so far.
	maxActorNameLen = 52
	// defaultReconcileDivergentHeads is the number of concurrent sibling op heads prepared
	// on the dedicated shared reconcile repository before calling StoreExt.ReconcileOpHeads.
	defaultReconcileDivergentHeads = 3
	// opStoreIDLen is the fixed byte length of jj-server OperationId and ViewId values.
	opStoreIDLen = 16
	// protoWireBytes matches protobuf wire type 2 (length-delimited).
	protoWireBytes uint32 = 2
	// emptyTreeSHA1Hex / emptyTreeSHA256Hex match jj-server's canonical empty Git tree OIDs.
	emptyTreeSHA1Hex   = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
	emptyTreeSHA256Hex = "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321"
)

// MultiHeadDiverger prepares >= 2 concurrent divergent sibling operation heads
// from a common base operation on a dedicated shared reconcile repository.
type MultiHeadDiverger interface {
	PrepareDivergentOpHeads(ctx context.Context, projectID, sharedRepoID string, headCount int) error
}

// StoreReconciler abstracts StoreExt.ReconcileOpHeads, OpStoreService.GetOpHeads,
// and MultiHeadDiverger backed in production by *grpcStoreReconciler over *grpcwire.Client.
type StoreReconciler interface {
	GetOpHeads(ctx context.Context, repoID string) ([][]byte, error)
	ReconcileOpHeads(ctx context.Context, projectID, repoID string) (grpcwire.ReconcileOpHeadsResponse, error)
	MultiHeadDiverger
}

// grpcStoreReconciler implements StoreReconciler against jj-server over pure-stdlib HTTP/2 gRPC.
type grpcStoreReconciler struct {
	client *grpcwire.Client
}

func (g *grpcStoreReconciler) GetOpHeads(ctx context.Context, repoID string) ([][]byte, error) {
	if g == nil || g.client == nil {
		return nil, errors.New("grpcStoreReconciler client is nil")
	}
	return g.client.GetOpHeads(ctx, repoID)
}

func (g *grpcStoreReconciler) ReconcileOpHeads(ctx context.Context, projectID, repoID string) (grpcwire.ReconcileOpHeadsResponse, error) {
	if g == nil || g.client == nil {
		return grpcwire.ReconcileOpHeadsResponse{}, errors.New("grpcStoreReconciler client is nil")
	}
	return g.client.ReconcileOpHeads(ctx, projectID, repoID)
}

// PrepareDivergentOpHeads creates headCount (>= 2) true divergent sibling operation heads
// from a common base operation on sharedRepoID using StoreExt.EnsureRepository,
// StoreExt.BatchWrite, and OpStoreService.{GetOpHeads,WriteView,WriteOperation,UpdateOpHeads}.
func (g *grpcStoreReconciler) PrepareDivergentOpHeads(ctx context.Context, projectID, sharedRepoID string, headCount int) error {
	if g == nil || g.client == nil {
		return errors.New("grpcStoreReconciler client is nil")
	}
	if headCount < 2 {
		return fmt.Errorf("headCount must be >= 2, got %d", headCount)
	}
	ensureResp, err := g.client.EnsureRepository(ctx, projectID, sharedRepoID)
	if err != nil {
		return fmt.Errorf("EnsureRepository(%s): %w", sharedRepoID, err)
	}
	emptyTreeHex := emptyTreeSHA1Hex
	if ensureResp.ObjectFormat == grpcwire.ObjectFormatSHA256 {
		emptyTreeHex = emptyTreeSHA256Hex
	}

	nowSec := time.Now().UTC().Unix()
	baseCommitRaw := fmt.Appendf(nil,
		"tree %s\nauthor Swarm Reconcile <reconcile@jjserver.local> %d +0000\ncommitter Swarm Reconcile <reconcile@jjserver.local> %d +0000\n\nswarm reconcile base %s\n",
		emptyTreeHex, nowSec, nowSec, sharedRepoID)
	baseResults, err := g.client.BatchWrite(ctx, projectID, sharedRepoID, []grpcwire.BatchItem{
		{Kind: grpcwire.BatchItemTree, RawGitTree: []byte{}},
		{Kind: grpcwire.BatchItemCommit, RawGitCommit: baseCommitRaw},
	})
	if err != nil {
		return fmt.Errorf("BatchWrite base commit(%s): %w", sharedRepoID, err)
	}
	if len(baseResults) < 2 || len(baseResults[1].ID) == 0 {
		return fmt.Errorf("BatchWrite base commit(%s) returned %d results", sharedRepoID, len(baseResults))
	}
	baseCommitID := baseResults[1].ID
	baseCommitHex := hex.EncodeToString(baseCommitID)

	sibItems := make([]grpcwire.BatchItem, headCount)
	for i := range headCount {
		ts := nowSec + int64(i) + 1
		raw := fmt.Appendf(nil,
			"tree %s\nparent %s\nauthor Swarm Reconcile <reconcile@jjserver.local> %d +0000\ncommitter Swarm Reconcile <reconcile@jjserver.local> %d +0000\n\nswarm reconcile sibling %d %s\n",
			emptyTreeHex, baseCommitHex, ts, ts, i, sharedRepoID)
		sibItems[i] = grpcwire.BatchItem{Kind: grpcwire.BatchItemCommit, RawGitCommit: raw}
	}
	sibResults, err := g.client.BatchWrite(ctx, projectID, sharedRepoID, sibItems)
	if err != nil {
		return fmt.Errorf("BatchWrite sibling commits(%s): %w", sharedRepoID, err)
	}
	if len(sibResults) != headCount {
		return fmt.Errorf("BatchWrite sibling commits(%s) returned %d results, want %d", sharedRepoID, len(sibResults), headCount)
	}

	existingHeads, err := g.client.GetOpHeads(ctx, sharedRepoID)
	if err != nil {
		return fmt.Errorf("GetOpHeads initial(%s): %w", sharedRepoID, err)
	}
	if len(existingHeads) == 0 {
		existingHeads = [][]byte{make([]byte, opStoreIDLen)}
	}

	nowMs := nowSec * 1000
	baseViewID, err := writeOpStoreView(ctx, g.client, sharedRepoID, [][]byte{baseCommitID}, nil)
	if err != nil {
		return fmt.Errorf("WriteView base(%s): %w", sharedRepoID, err)
	}
	baseOpID, err := writeOpStoreOperation(ctx, g.client, sharedRepoID, baseViewID, existingHeads, "swarm reconcile base", nowMs)
	if err != nil {
		return fmt.Errorf("WriteOperation base(%s): %w", sharedRepoID, err)
	}
	if _, err := updateOpStoreHeads(ctx, g.client, sharedRepoID, existingHeads, baseOpID); err != nil {
		return fmt.Errorf("UpdateOpHeads base(%s): %w", sharedRepoID, err)
	}

	for i := range headCount {
		sibCommitID := sibResults[i].ID
		if len(sibCommitID) == 0 {
			return fmt.Errorf("BatchWrite sibling %d(%s) returned empty commit ID", i, sharedRepoID)
		}
		bookmarks := map[string][]byte{fmt.Sprintf("swm-reconcile-%d", i): sibCommitID}
		sibViewID, err := writeOpStoreView(ctx, g.client, sharedRepoID, [][]byte{sibCommitID}, bookmarks)
		if err != nil {
			return fmt.Errorf("WriteView sibling %d(%s): %w", i, sharedRepoID, err)
		}
		sibOpID, err := writeOpStoreOperation(ctx, g.client, sharedRepoID, sibViewID, [][]byte{baseOpID}, fmt.Sprintf("swarm reconcile sibling %d", i), nowMs+int64(i+1)*10)
		if err != nil {
			return fmt.Errorf("WriteOperation sibling %d(%s): %w", i, sharedRepoID, err)
		}
		if _, err := updateOpStoreHeads(ctx, g.client, sharedRepoID, [][]byte{baseOpID}, sibOpID); err != nil {
			return fmt.Errorf("UpdateOpHeads sibling %d(%s): %w", i, sharedRepoID, err)
		}
	}
	return nil
}

func writeOpStoreView(ctx context.Context, c *grpcwire.Client, repoID string, headIDs [][]byte, bookmarks map[string][]byte) ([]byte, error) {
	viewEnc := grpcwire.NewEncoder(128)
	for _, h := range headIDs {
		viewEnc.AppendBytes(1, h, true)
	}
	for _, name := range slices.Sorted(maps.Keys(bookmarks)) {
		cid := bookmarks[name]
		termEnc := grpcwire.NewEncoder(len(cid) + 4)
		termEnc.AppendBytes(1, cid, true)
		refEnc := grpcwire.NewEncoder(len(termEnc.Bytes()) + 4)
		refEnc.AppendBytes(2, termEnc.Bytes(), true)
		entryEnc := grpcwire.NewEncoder(len(name) + len(refEnc.Bytes()) + 8)
		entryEnc.AppendString(1, name, true)
		entryEnc.AppendBytes(2, refEnc.Bytes(), true)
		viewEnc.AppendBytes(3, entryEnc.Bytes(), true)
	}
	reqEnc := grpcwire.NewEncoder(len(repoID) + len(viewEnc.Bytes()) + 16)
	reqEnc.AppendString(1, repoID, false)
	reqEnc.AppendBytes(2, viewEnc.Bytes(), true)

	raw, err := c.Unary(ctx, "/commit_store.op_store.OpStoreService/WriteView", reqEnc.Bytes())
	if err != nil {
		return nil, err
	}
	fields, err := grpcwire.DecodeFields(raw)
	if err != nil {
		return nil, err
	}
	for _, f := range fields {
		if f.Number == 1 && f.Type == protoWireBytes && len(f.Bytes) == opStoreIDLen {
			return append([]byte(nil), f.Bytes...), nil
		}
	}
	return nil, errors.New("WriteView response missing 16-byte view_id")
}

func writeOpStoreOperation(ctx context.Context, c *grpcwire.Client, repoID string, viewID []byte, parents [][]byte, desc string, tsMs int64) ([]byte, error) {
	metaEnc := grpcwire.NewEncoder(len(desc) + 64)
	metaEnc.AppendInt64(1, tsMs, false)
	metaEnc.AppendInt64(2, tsMs+1, false)
	metaEnc.AppendString(3, desc, false)
	metaEnc.AppendString(6, "linux-replay", false)
	metaEnc.AppendString(7, "swarmmerge", false)

	opEnc := grpcwire.NewEncoder(len(viewID) + len(parents)*20 + len(metaEnc.Bytes()) + 32)
	opEnc.AppendBytes(1, viewID, true)
	for _, p := range parents {
		opEnc.AppendBytes(2, p, true)
	}
	opEnc.AppendBytes(3, metaEnc.Bytes(), true)
	opEnc.AppendBool(5, true, true)

	reqEnc := grpcwire.NewEncoder(len(repoID) + len(opEnc.Bytes()) + 16)
	reqEnc.AppendString(1, repoID, false)
	reqEnc.AppendBytes(2, opEnc.Bytes(), true)

	raw, err := c.Unary(ctx, "/commit_store.op_store.OpStoreService/WriteOperation", reqEnc.Bytes())
	if err != nil {
		return nil, err
	}
	fields, err := grpcwire.DecodeFields(raw)
	if err != nil {
		return nil, err
	}
	for _, f := range fields {
		if f.Number == 1 && f.Type == protoWireBytes && len(f.Bytes) == opStoreIDLen {
			return append([]byte(nil), f.Bytes...), nil
		}
	}
	return nil, errors.New("WriteOperation response missing 16-byte operation_id")
}

func updateOpStoreHeads(ctx context.Context, c *grpcwire.Client, repoID string, oldIDs [][]byte, newID []byte) ([][]byte, error) {
	reqEnc := grpcwire.NewEncoder(len(repoID) + len(oldIDs)*20 + len(newID) + 32)
	reqEnc.AppendString(1, repoID, false)
	for _, old := range oldIDs {
		reqEnc.AppendBytes(2, old, true)
	}
	reqEnc.AppendBytes(3, newID, true)

	raw, err := c.Unary(ctx, "/commit_store.op_store.OpStoreService/UpdateOpHeads", reqEnc.Bytes())
	if err != nil {
		return nil, err
	}
	fields, err := grpcwire.DecodeFields(raw)
	if err != nil {
		return nil, err
	}
	var out [][]byte
	for _, f := range fields {
		if f.Number == 1 && f.Type == protoWireBytes {
			out = append(out, append([]byte(nil), f.Bytes...))
		}
	}
	return out, nil
}

// MetaLineageRecorder abstracts jj-meta Provenance RPC writes for RESOLVED_CONFLICT
// trajectory contexts and MERGED_INTO commit associations.
type MetaLineageRecorder interface {
	RecordResolvedConflict(ctx context.Context, projectID, repoID, mergeCommitOID string, payload map[string]any) error
	RecordMergedInto(ctx context.Context, projectID, sourceCommitOID, targetMergeOID string) error
}

// driverUnit is one lane or node driver run handed to a transport.
type driverUnit struct {
	Name    string
	RepoID  string
	BaseOID string
	Script  string
	Spec    []byte
}

// unitRun is what a transport returns for one driver run, separating actor/sandbox
// provisioning and teardown overhead from execution wall time.
type unitRun struct {
	Stdout               string
	ProvisionWallSeconds float64
	ExecWallSeconds      float64
	ExecMeasured         bool
	LifecycleMeasured    bool
	TeardownWallSeconds  float64
	CleanupErrors        []string
}

// unitTransport stages and runs one driver and returns everything it printed.
// The agy transport runs it in a Substrate Actor, the jetski transport on this host.
type unitTransport func(ctx context.Context, unit driverUnit) (unitRun, error)

// runOptions carries the dependencies of one swarm run.
type runOptions struct {
	Transport     unitTransport
	TransportName string
	Repo          *gitRepo
	Reconciler    StoreReconciler
	Meta          MetaLineageRecorder
	Broker        *BrokerClient
	UploadClosure func(ctx context.Context, oids []string) (ingest.ClosureUploadStats, error)
}

// planUnitCount is the number of lanes and merge nodes that a plan runs.
func planUnitCount(plan *SwarmPlan) int {
	units := len(plan.Lanes)
	for _, round := range plan.Reduction.Rounds {
		units += len(round.Nodes)
	}
	return units
}

// ExtractAndWritePlan extracts the replay plan for cfg and writes <outDir>/swarm_plan.json.
func ExtractAndWritePlan(ctx context.Context, cfg config.Config) (*SwarmPlan, string, error) {
	outDir := cfg.BackendOutDir(cfg.Backend)
	if err := config.ValidateNonCitCPath(outDir); err != nil {
		return nil, "", err
	}
	plan, err := ExtractSwarmPlan(ctx, ExtractOptions{
		GitBin:              cfg.GitBin,
		RepoDir:             cfg.RepoDir,
		SinceRef:            cfg.SinceRef,
		EndRef:              cfg.EndRef,
		Categories:          cfg.Categories,
		MergeArity:          cfg.MergeArity,
		RebaseTurbulencePct: cfg.RebaseTurbulencePct,
		MaxPullsPerLane:     cfg.SwarmMaxPullsPerLane,
	})
	if err != nil {
		return nil, "", err
	}
	planPath, err := WritePlanJSON(outDir, plan)
	if err != nil {
		return nil, "", err
	}
	return plan, planPath, nil
}

// Run executes swarm-multiway-merge-test against the real pull branches in
// --repo-dir and writes swarm_plan.json, swarm_multiway_merge_summary.json, and
// SWARM_MERGE_REPORT.md under <out-dir>/<backend>/.
func Run(ctx context.Context, cfg config.Config, dataClient *grpcwire.Client, metaClient *grpcwire.Client) (*SwarmSummary, error) {
	repo, err := openGitRepo(ctx, cfg.GitBin, cfg.RepoDir)
	if err != nil {
		return nil, err
	}
	plan, _, err := ExtractAndWritePlan(ctx, cfg)
	if err != nil {
		return nil, err
	}
	outDir := cfg.BackendOutDir(cfg.Backend)
	workDir := filepath.Join(outDir, "swarm-work")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		return nil, fmt.Errorf("creating swarm work dir %q: %v", workDir, err)
	}

	opts := runOptions{Repo: repo}
	if dataClient != nil {
		opts.Reconciler = &grpcStoreReconciler{client: dataClient}
		if !cfg.SwarmSkipClosureUpload {
			opts.UploadClosure = func(ctx context.Context, oids []string) (ingest.ClosureUploadStats, error) {
				return ingest.UploadCommitClosures(ctx, cfg, dataClient, repo.gitDir, plan.SinceOID, oids, outDir)
			}
		}
	}
	if metaClient != nil {
		opts.Meta = &GRPCMetaRecorder{Client: metaClient}
	}

	if cfg.AgentMode == config.AgentModeJetski {
		opts.Transport = newLocalTransportWithTokenSource(cfg, workDir, dataClient.TokenSource())
		opts.TransportName = "local-driver-marina-launcher"
	} else {
		ctrl := &livewindow.SubstrateController{
			KubectlAteBin:   cfg.KubectlAteBin,
			KubeContext:     cfg.KubeContext,
			Atespace:        cfg.AgentAtespace,
			SystemNamespace: cfg.SystemNamespace,
			WorkDir:         workDir,
			DemoAgentdPort:  cfg.DemoAgentdPort,
		}
		var routerClient *livewindow.DemoAgentdClient
		opts.TransportName = "kubectl-ate-proxy-demo-agentd"
		if _, statErr := os.Stat(cfg.SubstrateRouterCert); statErr == nil || strings.HasPrefix(cfg.SubstrateRouterURL, "http://") {
			rc, rErr := livewindow.NewDemoAgentdClient(cfg.SubstrateRouterURL, cfg.SubstrateRouterCert, cfg.SubstrateRouterCA, cfg.DemoAgentdPort)
			if rErr != nil {
				return nil, fmt.Errorf("creating atenet-router demo-agentd client: %v", rErr)
			}
			routerClient = rc
			opts.TransportName = "atenet-router-mtls"
		}
		ops := &liveSubstrateOps{cfg: cfg, ctrl: ctrl, routerClient: routerClient, workDir: workDir}
		opts.Transport = newAgyTransport(cfg, ops, 0, 0)
		if strings.TrimSpace(cfg.BrokerURL) != "" {
			opts.Broker = &BrokerClient{BaseURL: cfg.BrokerURL}
		}
	}

	summary, err := runSwarm(ctx, cfg, plan, opts)
	if err != nil {
		return nil, err
	}
	if _, wErr := WriteSummaryJSON(outDir, summary); wErr != nil {
		return summary, wErr
	}
	defaultReport := filepath.Join(outDir, ReportMarkdownFilename)
	if wErr := WriteReportMarkdown(defaultReport, summary); wErr != nil {
		return summary, wErr
	}
	if strings.TrimSpace(cfg.ReportOut) != "" && filepath.Clean(cfg.ReportOut) != filepath.Clean(defaultReport) {
		if wErr := WriteReportMarkdown(cfg.ReportOut, summary); wErr != nil {
			return summary, wErr
		}
	}
	return summary, nil
}

// unitActorName builds `swm-<unit>-<run id>` and shortens only the run id, so
// two units of one run never get the same name.
func unitActorName(unit, runID string) string {
	base := sanitizeNamePart("swm-" + unit)
	if len(base) >= maxActorNameLen-1 {
		return strings.TrimRight(base[:maxActorNameLen], "-")
	}
	run := sanitizeNamePart(runID)
	if room := maxActorNameLen - len(base) - 1; len(run) > room {
		run = strings.Trim(run[:room], "-")
	}
	if run == "" {
		return base
	}
	return base + "-" + run
}

func sanitizeNamePart(raw string) string {
	var out strings.Builder
	for _, r := range strings.ToLower(strings.TrimSpace(raw)) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			out.WriteRune(r)
		} else {
			out.WriteByte('-')
		}
	}
	return strings.Trim(out.String(), "-")
}

// runSwarm uploads the closure, runs the lanes in two waves and the tournament
// round by round, and scores the root against the end of the window.
func runSwarm(ctx context.Context, cfg config.Config, plan *SwarmPlan, opts runOptions) (*SwarmSummary, error) {
	if plan == nil {
		return nil, errors.New("swarm plan must not be nil")
	}
	if opts.Transport == nil {
		return nil, errors.New("runOptions.Transport must not be nil")
	}

	started := time.Now().UTC()
	filesPerSession := cfg.SwarmFilesPerSession
	if filesPerSession <= 0 {
		filesPerSession = config.DefaultSwarmFilesPerSession
	}
	sessionParallelism := cfg.SwarmSessionParallelism
	if sessionParallelism <= 0 {
		sessionParallelism = config.DefaultSwarmSessionParallelism
	}
	agentTimeoutSec := cfg.SwarmAgentTimeoutSec
	if agentTimeoutSec <= 0 {
		agentTimeoutSec = config.DefaultSwarmAgentTimeoutSec
	}
	vfsMemCacheBytes := cfg.SwarmVFSMemCacheBytes
	if vfsMemCacheBytes <= 0 {
		vfsMemCacheBytes = config.DefaultSwarmVFSMemCacheBytes
	}
	sum := &SwarmSummary{
		SchemaVersion:        config.SchemaVersion,
		RunID:                cfg.RunID,
		Backend:              cfg.Backend,
		AgentMode:            cfg.AgentMode,
		AgentModel:           cfg.EffectiveSwarmAgentModel(),
		ConflictVerify:       cfg.ConflictVerify,
		RequireTruthParity:   cfg.RequireTruthParity,
		ProjectID:            cfg.ProjectID,
		RepoID:               cfg.RepoID,
		RepoDir:              sanitizeReportPath(cfg.RepoDir),
		StartedAt:            started.Format(time.RFC3339),
		SinceRef:             plan.SinceRef,
		EndRef:               plan.EndRef,
		SinceOID:             plan.SinceOID,
		EndOID:               plan.EndOID,
		PullsTotal:           plan.PullsTotal,
		PullsIncluded:        plan.PullsIncluded,
		PullsExcluded:        plan.PullsExcluded,
		PullsDroppedByCap:    plan.PullsDroppedByCap,
		CommitsIncluded:      plan.CommitsIncluded,
		CommitsExcluded:      plan.CommitsExcluded,
		DirectCommitsSkipped: plan.DirectCommitsSkipped,
		PullsLinusConflicted: plan.PullsLinusConflicted,
		OctopusPulls:         plan.OctopusPulls,
		ClosureDepthBoundHit: plan.ClosureDepthBoundHit,
		CategoriesRequested:  cfg.Categories,
		CategoriesActive:     len(plan.Lanes),
		UnitsTotal:           planUnitCount(plan),
		MergeArityConfigured: plan.Reduction.MergeArity,
		RebaseTurbulencePct:  cfg.RebaseTurbulencePct,
		ConflictsByKind:      map[string]int{ConflictTextual: 0, ConflictDeleteModify: 0, ConflictTable: 0},
		ConflictsBySides:     map[string]int{sidesNotReported: 0},
		Truth:                TruthReport{ByKind: map[string]TruthKindCount{}, Differing: []TruthDiff{}},
		Comparison: ComparisonMetadata{
			AgentMode:            cfg.AgentMode,
			AgentModel:           cfg.EffectiveSwarmAgentModel(),
			WorkspaceMode:        cfg.EffectiveSwarmAgentWorkspace(),
			ConflictVerify:       cfg.ConflictVerify,
			FilesPerSession:      filesPerSession,
			SessionParallelism:   sessionParallelism,
			AgentTimeoutSec:      agentTimeoutSec,
			VFSMemCacheBytes:     vfsMemCacheBytes,
			VFSTTLSec:            cfg.SwarmVFSTTLSec,
			MaxPullsPerLane:      cfg.SwarmMaxPullsPerLane,
			ClosureUploadSkipped: cfg.SwarmSkipClosureUpload,
			RequireTruthParity:   cfg.RequireTruthParity,
		},
		TransportMode: opts.TransportName,
	}
	finish := func() *SwarmSummary {
		finished := time.Now().UTC()
		sum.FinishedAt = finished.Format(time.RFC3339)
		sum.TotalWallSeconds = stats.Round2(finished.Sub(started).Seconds())
		// Preserve backwards-compatible full-harness wall_seconds (comparable to historical runs);
		// exec-only critical-path duration is reported separately in e2e_exec_wall_seconds.
		sum.WallSeconds = sum.TotalWallSeconds
		return sum
	}

	if opts.Broker != nil {
		if ok, _ := opts.Broker.Healthz(ctx); ok {
			sum.BrokerHealthy = true
		}
	}

	sum.ClosureUpload.OIDs = len(plan.ClosureOIDs)
	switch {
	case opts.UploadClosure == nil && cfg.SwarmSkipClosureUpload:
		sum.ClosureUpload.Skipped, sum.ClosureUpload.SkipReason = true, "--swarm-skip-closure-upload"
	case opts.UploadClosure == nil:
		sum.ClosureUpload.Skipped, sum.ClosureUpload.SkipReason = true, "no jj-server data client"
	default:
		uploadStats, err := opts.UploadClosure(ctx, plan.ClosureOIDs)
		sum.ClosureUpload.ClosureUploadStats = uploadStats
		if err != nil {
			sum.ClosureUpload.Error = err.Error()
			sum.Error = "closure upload failed: " + err.Error()
			return finish(), nil
		}
	}
	sum.Comparison.ClosureUploadSkipped = sum.ClosureUpload.Skipped

	rebaseBySource := make(map[string]RebaseTurbulenceOp, len(plan.RebaseOps))
	for _, op := range plan.RebaseOps {
		rebaseBySource[op.SourceCategory] = op
	}
	var wave1, wave2 []CategoryLane
	for _, lane := range plan.Lanes {
		if _, turbulent := rebaseBySource[lane.Category]; turbulent {
			wave2 = append(wave2, lane)
		} else {
			wave1 = append(wave1, lane)
		}
	}

	var (
		mu             sync.Mutex
		laneResults    = make(map[string]CategoryRunResult, len(plan.Lanes))
		tipByNode      = make(map[string]string, len(plan.Lanes)*2)
		mergeLatencies []float64
		unitRepos      []string
		truthKinds     = make(map[string]string)
	)
	noteConflicts := func(res UnitResolution) {
		for _, c := range res.Conflicts {
			if _, seen := truthKinds[c.Path]; !seen {
				truthKinds[c.Path] = c.Kind
			}
			if c.RenamedTo != "" {
				if _, seen := truthKinds[c.RenamedTo]; !seen {
					truthKinds[c.RenamedTo] = ConflictDeleteModify
				}
			}
		}
	}

	var (
		e2eWallSec       float64
		provisionWallSec float64
		teardownWallSec  float64
	)
	runWave := func(lanes []CategoryLane) {
		var wg sync.WaitGroup
		for _, lane := range lanes {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var rebase *laneRebaseSpec
				if op, ok := rebaseBySource[lane.Category]; ok {
					mu.Lock()
					rebase = &laneRebaseSpec{AfterPullIndex: op.AfterPullIndex, TargetCategory: op.TargetCategory, TargetOID: tipByNode[op.TargetCategory]}
					mu.Unlock()
				}
				res, latencies := runLaneUnit(ctx, cfg, opts.Transport, plan.SinceOID, lane, rebase, plan.RenameMap)
				mu.Lock()
				defer mu.Unlock()
				laneResults[lane.Category] = res
				mergeLatencies = append(mergeLatencies, latencies...)
				if res.TipCommitOID != "" {
					tipByNode[lane.Category] = res.TipCommitOID
					unitRepos = append(unitRepos, res.RepoID)
				}
				noteConflicts(res.UnitResolution)
			}()
		}
		wg.Wait()
		var waveExecMax, waveProvMax, waveTearMax float64
		for _, lane := range lanes {
			res := laneResults[lane.Category]
			waveExecMax = max(waveExecMax, res.ExecWallSeconds)
			waveProvMax = max(waveProvMax, res.ProvisionWallSeconds)
			waveTearMax = max(waveTearMax, res.TeardownWallSeconds)
		}
		e2eWallSec += waveExecMax
		provisionWallSec += waveProvMax
		teardownWallSec += waveTearMax
	}
	runWave(wave1)
	runWave(wave2)

	var units []reportUnit
	for _, lane := range plan.Lanes {
		res := laneResults[lane.Category]
		sum.CategoryResults = append(sum.CategoryResults, res)
		sum.MergesTotal += res.MergesDone
		sum.MergesOnConflictedLane += res.MergesOnConflictedLane
		sum.RebaseConflictsCarried += res.RebaseConflictsCarried
		sum.RebaseConflictsAdded += res.RebaseConflictsAdded
		if res.Passed {
			sum.CategoriesCompleted++
		}
		units = append(units, reportUnit{id: "lane " + lane.Category, res: res.UnitResolution})
	}

	allNodesOK := true
	var finalBlobs map[string]string
	for _, round := range plan.Reduction.Rounds {
		roundRes := TournamentRoundResult{Round: round.Round, Nodes: make([]MergeNodeResult, len(round.Nodes))}
		truthPaths := slices.Sorted(maps.Keys(truthKinds))
		blobsByNode := make([]map[string]string, len(round.Nodes))
		var wg sync.WaitGroup
		for idx, node := range round.Nodes {
			wg.Add(1)
			go func() {
				defer wg.Done()
				mu.Lock()
				inputs := make([]string, len(node.Inputs))
				for i, in := range node.Inputs {
					inputs[i] = tipByNode[in]
				}
				mu.Unlock()
				res, latency, blobs := runNodeUnit(ctx, cfg, opts.Transport, plan.SinceOID, node, inputs, truthPaths, plan.RenameMap)
				roundRes.Nodes[idx] = res
				blobsByNode[idx] = blobs
				mu.Lock()
				defer mu.Unlock()
				if latency > 0 {
					mergeLatencies = append(mergeLatencies, latency)
				}
				if res.ResolvedCommitOID != "" {
					tipByNode[node.NodeID] = res.ResolvedCommitOID
					unitRepos = append(unitRepos, res.RepoID)
				}
			}()
		}
		wg.Wait()

		var roundExecMax, roundProvMax, roundTearMax float64
		for idx, res := range roundRes.Nodes {
			sum.MaxMergeArity = max(sum.MaxMergeArity, res.Arity)
			roundExecMax = max(roundExecMax, res.ExecWallSeconds)
			roundProvMax = max(roundProvMax, res.ProvisionWallSeconds)
			roundTearMax = max(roundTearMax, res.TeardownWallSeconds)
			if !res.Passed {
				allNodesOK = false
			}
			noteConflicts(res.UnitResolution)
			units = append(units, reportUnit{id: "node " + res.NodeID, res: res.UnitResolution})
			if res.NodeID == plan.Reduction.RootNodeID {
				finalBlobs = blobsByNode[idx]
			}
			if opts.Meta != nil && res.ResolvedCommitOID != "" {
				recordNodeMetaLineage(ctx, opts.Meta, cfg.ProjectID, res, &sum.MetaLineage)
			}
		}
		e2eWallSec += roundExecMax
		provisionWallSec += roundProvMax
		teardownWallSec += roundTearMax
		sum.TournamentRounds = append(sum.TournamentRounds, roundRes)
	}
	sum.FinalMergeCommitOID = tipByNode[plan.Reduction.RootNodeID]

	distinct := map[string]struct{}{}
	for _, unit := range units {
		res := unit.res
		sum.ConflictsCreated += res.ConflictsCreated
		sum.ConflictsResolved += res.ConflictsResolved
		sum.UnresolvedConflicts += res.UnresolvedConflicts
		sum.JJConflictLeaks += res.JJConflictLeaks
		sum.MarkerLinesLeft += res.MarkerLinesLeft
		sum.AgentSessions += res.AgentSessions
		sum.AgentWallSeconds = stats.Round2(sum.AgentWallSeconds + res.AgentWallSeconds)
		sum.AgentTurns += res.AgentTurns
		sum.AgentInputTokens += res.AgentInputTokens
		sum.AgentOutputTokens += res.AgentOutputTokens
		sum.AgentErrorsTotal += len(res.AgentErrors)
		sum.ExchangeUnexpectedFiles += res.ExchangeUnexpectedFiles
		sum.ExchangeRejectedFiles += res.ExchangeRejectedFiles
		sum.ResolvedByDeletion += len(res.ResolvedByDeletion)
		sum.UnexpectedDeletions += len(unexpectedDeletions(res))
		sum.CleanupErrorsTotal += len(res.CleanupErrors)
		sum.VerifyChecked += res.VerifyChecked
		sum.VerifyFailedFiles += len(res.VerifyFailedFiles)
		for _, e := range res.VerifyErrors {
			sum.VerifyErrors = append(sum.VerifyErrors, unit.id+": "+e)
		}
		if sum.AgentSettings.Backend == "" {
			sum.AgentSettings = res.agentSettings
		}
		if strings.TrimSpace(res.AgentModel) != "" {
			sum.AgentModel = strings.TrimSpace(res.AgentModel)
		}
		if res.AccountingChecked {
			sum.AccountingCheckedUnits++
		}
		if res.AccountingMismatch {
			sum.AccountingMismatches++
		}
		for _, c := range res.Conflicts {
			sum.ConflictsByKind[c.Kind]++
			sum.ConflictsBySides[sidesNotReported]++
			distinct[c.Path] = struct{}{}
		}
	}
	sum.ConflictedFilesDistinct = len(distinct)

	tReconcile := time.Now()
	sum.ReconcileOpHeads = runSwarmReconcile(ctx, cfg.ProjectID, cfg.RunID, unitRepos, opts.Reconciler)
	if sum.ReconcileOpHeads.Ran {
		e2eWallSec += time.Since(tReconcile).Seconds()
	}
	sum.E2EExecWallSeconds = stats.Round2(e2eWallSec)
	sum.ProvisionWallSeconds = stats.Round2(provisionWallSec)
	sum.TeardownWallSeconds = stats.Round2(teardownWallSec)
	sum.MergeLatencyMs = stats.Compute(mergeLatencies)
	if sum.FinalMergeCommitOID != "" && opts.Repo != nil {
		sum.Truth = compareWithTruth(ctx, opts.Repo, plan, finalBlobs, truthKinds)
	}

	// Reconcile gates the run only when it ran. A run without a jj-server data
	// client reports ran=false and is judged on the other gates alone.
	reconcileOK := !sum.ReconcileOpHeads.Ran || sum.ReconcileOpHeads.Passed
	verifyOK := !verifyCheckGates(cfg.ConflictVerify) || (sum.VerifyFailedFiles == 0 && len(sum.VerifyErrors) == 0)
	deletionOK := sum.UnexpectedDeletions == 0 && sum.ResolvedByDeletion <= sum.ConflictsByKind[ConflictDeleteModify]
	accountingOK := sum.UnitsTotal > 0 && sum.AccountingCheckedUnits == sum.UnitsTotal && sum.AccountingMismatches == 0
	truthOK := !cfg.RequireTruthParity || (sum.Truth.Compared && sum.Truth.VerifiableFiles > 0 && sum.Truth.IdenticalFiles == sum.Truth.VerifiableFiles)
	sum.Passed = sum.CategoriesActive >= MinActiveLanes &&
		sum.CategoriesCompleted == sum.CategoriesActive &&
		allNodesOK &&
		sum.FinalMergeCommitOID != "" &&
		sum.ConflictsCreated > 0 &&
		sum.UnresolvedConflicts == 0 &&
		sum.JJConflictLeaks == 0 &&
		sum.MarkerLinesLeft == 0 &&
		sum.AgentErrorsTotal == 0 &&
		verifyOK &&
		deletionOK &&
		sum.CleanupErrorsTotal == 0 &&
		accountingOK &&
		sum.ExchangeUnexpectedFiles == 0 &&
		sum.ExchangeRejectedFiles == 0 &&
		reconcileOK &&
		truthOK
	if !sum.Passed {
		sum.Error = buildFailureSummary(sum, allNodesOK, reconcileOK, verifyOK, deletionOK, accountingOK, truthOK)
	}
	return finish(), nil
}

func verifyCheckGates(mode string) bool {
	return mode == config.ConflictVerifySyntax || mode == config.ConflictVerifyKbuild
}

// unexpectedDeletions returns any conflicted path cleared by deleting the file when
// the conflict was not classified as delete-modify.
func unexpectedDeletions(res UnitResolution) []string {
	if len(res.ResolvedByDeletion) == 0 {
		return nil
	}
	deleteModifyPaths := make(map[string]bool)
	for _, c := range res.Conflicts {
		if c.Kind == ConflictDeleteModify {
			deleteModifyPaths[c.Path] = true
		}
	}
	var bad []string
	for _, p := range res.ResolvedByDeletion {
		if !deleteModifyPaths[p] {
			bad = append(bad, p)
		}
	}
	return bad
}

func applyUnitTiming(u *UnitResolution, unitWall *float64, run unitRun, fullWall, driverWallMs float64, ok bool) {
	u.ProvisionWallSeconds = stats.Round2(run.ProvisionWallSeconds)
	u.ExecWallSeconds = stats.Round2(run.ExecWallSeconds)
	u.TeardownWallSeconds = stats.Round2(run.TeardownWallSeconds)
	if run.LifecycleMeasured || run.ExecMeasured {
		*unitWall = stats.Round2(max(fullWall, run.ProvisionWallSeconds+run.ExecWallSeconds+run.TeardownWallSeconds))
		return
	}
	*unitWall = stats.Round2(fullWall)
	if driverWallMs > 0 {
		u.ExecWallSeconds = stats.Round2(driverWallMs / 1000.0)
	} else if ok {
		u.ExecWallSeconds = *unitWall
	}
}

// toUnitResolution converts driver measurements into summary fields and classifies each conflict.
func toUnitResolution(dr driverResolution, verifyMode string, cleanupErrors []string) UnitResolution {
	res := UnitResolution{
		ConflictedOID:           strings.TrimSpace(dr.MergedOID),
		DirectVFSMountVerified:  dr.DirectVFSMountVerified,
		ConflictMarkersObserved: dr.MarkersObserved,
		ConflictsCreated:        len(dr.Conflicts),
		UnresolvedConflicts:     len(dr.UnresolvedPaths),
		MarkerLinesLeft:         dr.MarkerLinesLeft,
		JJConflictLeaks:         dr.JJConflictLeaks,
		ConflictFlag:            dr.ConflictFlag,
		AccountingChecked:       dr.AccountingChecked,
		AccountingMismatch:      dr.AccountingMismatch,
		AgentWorkspace:          dr.AgentWorkspace,
		AgentModel:              strings.TrimSpace(dr.AgentModel),
		AgentSessions:           dr.AgentSessions,
		AgentWallSeconds:        stats.Round2(dr.AgentWallMs / 1000.0),
		AgentTurns:              dr.AgentTurns,
		AgentInputTokens:        dr.AgentInputTokens,
		AgentOutputTokens:       dr.AgentOutputTokens,
		AgentErrors:             dr.AgentErrors,
		AgentConversationIDs:    dr.AgentConversationIDs,
		ExchangeUnexpectedFiles: dr.ExchangeUnexpectedFiles,
		ExchangeRejectedFiles:   dr.ExchangeRejectedFiles,
		ResolvedByDeletion:      dr.ResolvedByDeletion,
		ConflictVerifyMode:      verifyMode,
		VerifyChecked:           dr.VerifyChecked,
		VerifyFailedFiles:       dr.VerifyFailedFiles,
		VerifyErrors:            dr.VerifyErrors,
		VerifyDiagnostics:       maps.Clone(dr.VerifyDiagnostics),
		CleanupErrors:           cleanupErrors,
		agentSettings:           dr.AgentSettings,
	}
	if res.AgentModel == "" {
		res.AgentModel = strings.TrimSpace(dr.AgentSettings.Model)
	}
	res.ConflictsResolved = max(0, res.ConflictsCreated-res.UnresolvedConflicts)
	for _, c := range dr.Conflicts {
		res.Conflicts = append(res.Conflicts, ConflictRecord{
			Path:         c.Path,
			Kind:         ClassifyConflict(c.Path, c.RenamedTo != ""),
			MarkerBlocks: c.MarkerBlocks,
			RenamedTo:    c.RenamedTo,
		})
	}
	return res
}

// runLaneUnit runs one lane driver and decodes what it measured.
func runLaneUnit(ctx context.Context, cfg config.Config, transport unitTransport, sinceOID string, lane CategoryLane, rebase *laneRebaseSpec, renameMap map[string]string) (CategoryRunResult, []float64) {
	unitName := unitActorName("auth-"+lane.Category, cfg.RunID)
	res := CategoryRunResult{
		Category:         lane.Category,
		ActorOrSessionID: unitName,
		RepoID:           ActorRepoID(cfg.RepoID, unitName),
		Pulls:            len(lane.Pulls),
	}
	res.ConflictVerifyMode = cfg.ConflictVerify
	if rebase != nil {
		res.RebaseTargetCategory = rebase.TargetCategory
		res.RebaseTargetOID = rebase.TargetOID
		if rebase.TargetOID == "" {
			res.Error = fmt.Sprintf("rebase target lane %s produced no tip", rebase.TargetCategory)
			return res, nil
		}
	}

	spec := laneSpec{UnitName: unitName, Category: lane.Category, SinceOID: sinceOID, Rebase: rebase, RenameMap: renameMap, ConflictVerify: cfg.ConflictVerify}
	for _, pull := range lane.Pulls {
		spec.Pulls = append(spec.Pulls, lanePullSpec{Subject: pull.Subject, Tips: pull.Tips})
	}
	specJSON, err := json.Marshal(spec)
	if err != nil {
		res.Error = fmt.Sprintf("marshaling lane spec: %v", err)
		return res, nil
	}

	tStart := time.Now()
	run, err := transport(ctx, driverUnit{Name: unitName, RepoID: res.RepoID, BaseOID: sinceOID, Script: laneDriverScript, Spec: specJSON})
	fullWall := time.Since(tStart).Seconds()
	applyUnitTiming(&res.UnitResolution, &res.WallSeconds, run, fullWall, 0, err == nil)
	res.CleanupErrors = run.CleanupErrors
	if err != nil {
		res.Error = err.Error()
		return res, nil
	}
	var parsed laneDriverResult
	if err := extractMarkedJSON(run.Stdout, laneBeginMarker, laneEndMarker, &parsed); err != nil {
		res.Error = fmt.Sprintf("parsing lane driver output for %s: %v", unitName, err)
		return res, nil
	}

	res.UnitResolution = toUnitResolution(parsed.driverResolution, cfg.ConflictVerify, run.CleanupErrors)
	applyUnitTiming(&res.UnitResolution, &res.WallSeconds, run, fullWall, parsed.DriverWallMs, true)
	res.MergesDone = parsed.MergesDone
	res.MergeErrors = parsed.MergeErrors
	res.MergesOnConflictedLane = parsed.MergesOnConflictedLane
	res.PullsAddingConflicts = parsed.PullsAddingConflicts
	res.ConflictsAdded = parsed.ConflictsAdded
	res.ConflictsCleared = parsed.ConflictsCleared
	res.TipCommitOID = strings.TrimSpace(parsed.TipCommitOID)
	res.RebaseApplied = parsed.RebaseApplied
	res.RebaseConflictsCarried = parsed.RebaseConflictsCarried
	res.RebaseConflictsAdded = parsed.RebaseConflictsAdded
	res.MergeLatencyMs = stats.Compute(parsed.MergeLatenciesMs)
	unitVerifyOK := !verifyCheckGates(cfg.ConflictVerify) || (len(res.VerifyFailedFiles) == 0 && len(res.VerifyErrors) == 0)
	unitBadDeletions := unexpectedDeletions(res.UnitResolution)
	res.Passed = parsed.Error == "" &&
		res.TipCommitOID != "" &&
		res.MergesDone == len(lane.Pulls) &&
		len(res.MergeErrors) == 0 &&
		res.DirectVFSMountVerified &&
		res.JJConflictLeaks == 0 &&
		len(res.AgentErrors) == 0 &&
		unitVerifyOK &&
		len(unitBadDeletions) == 0 &&
		(rebase == nil || res.RebaseApplied)
	if !res.Passed {
		res.Error = fmt.Sprintf("lane %s incomplete (merges=%d/%d merge_errors=%d tip=%q mount_verified=%t leaks=%d agent_errors=%d verify_failed=%d verify_errors=%d unexpected_deletions=%d rebase_applied=%t rebase_error=%q driver_error=%q)",
			lane.Category, res.MergesDone, len(lane.Pulls), len(res.MergeErrors), res.TipCommitOID, res.DirectVFSMountVerified, res.JJConflictLeaks, len(res.AgentErrors), len(res.VerifyFailedFiles), len(res.VerifyErrors), len(unitBadDeletions), res.RebaseApplied, parsed.RebaseError, parsed.Error)
	}
	return res, parsed.MergeLatenciesMs
}

// runNodeUnit runs one merge-node driver and decodes what it measured.
func runNodeUnit(ctx context.Context, cfg config.Config, transport unitTransport, sinceOID string, node MergeNode, inputOIDs, truthPaths []string, renameMap map[string]string) (MergeNodeResult, float64, map[string]string) {
	unitName := unitActorName("res-"+node.NodeID, cfg.RunID)
	res := MergeNodeResult{
		NodeID:           node.NodeID,
		Round:            node.Round,
		ActorOrSessionID: unitName,
		RepoID:           ActorRepoID(cfg.RepoID, unitName),
		Arity:            len(inputOIDs),
		Categories:       slices.Clone(node.Categories),
		InputCommits:     slices.Clone(inputOIDs),
	}
	res.ConflictVerifyMode = cfg.ConflictVerify
	for i, oid := range inputOIDs {
		if oid == "" {
			res.Error = fmt.Sprintf("merge node %s input %s has no commit", node.NodeID, node.Inputs[i])
			return res, 0, nil
		}
	}

	specJSON, err := json.Marshal(nodeSpec{
		UnitName:       unitName,
		NodeID:         node.NodeID,
		Round:          node.Round,
		Categories:     node.Categories,
		InputCommits:   inputOIDs,
		RenameMap:      renameMap,
		TruthPaths:     truthPaths,
		ConflictVerify: cfg.ConflictVerify,
	})
	if err != nil {
		res.Error = fmt.Sprintf("marshaling node spec: %v", err)
		return res, 0, nil
	}

	tStart := time.Now()
	run, err := transport(ctx, driverUnit{Name: unitName, RepoID: res.RepoID, BaseOID: sinceOID, Script: nodeDriverScript, Spec: specJSON})
	fullWall := time.Since(tStart).Seconds()
	applyUnitTiming(&res.UnitResolution, &res.WallSeconds, run, fullWall, 0, err == nil)
	res.CleanupErrors = run.CleanupErrors
	if err != nil {
		res.Error = err.Error()
		return res, 0, nil
	}
	var parsed nodeDriverResult
	if err := extractMarkedJSON(run.Stdout, nodeBeginMarker, nodeEndMarker, &parsed); err != nil {
		res.Error = fmt.Sprintf("parsing node driver output for %s: %v", unitName, err)
		return res, 0, nil
	}

	res.UnitResolution = toUnitResolution(parsed.driverResolution, cfg.ConflictVerify, run.CleanupErrors)
	applyUnitTiming(&res.UnitResolution, &res.WallSeconds, run, fullWall, parsed.DriverWallMs, true)
	res.ResolvedCommitOID = strings.TrimSpace(parsed.TipCommitOID)
	res.LatencyMs = parsed.MergeLatencyMs
	unitVerifyOK := !verifyCheckGates(cfg.ConflictVerify) || (len(res.VerifyFailedFiles) == 0 && len(res.VerifyErrors) == 0)
	unitBadDeletions := unexpectedDeletions(res.UnitResolution)
	res.Passed = parsed.Error == "" &&
		res.ResolvedCommitOID != "" &&
		res.DirectVFSMountVerified &&
		res.JJConflictLeaks == 0 &&
		len(res.AgentErrors) == 0 &&
		unitVerifyOK &&
		len(unitBadDeletions) == 0
	if !res.Passed {
		res.Error = fmt.Sprintf("merge node %s failed (resolved=%q mount_verified=%t leaks=%d agent_errors=%d verify_failed=%d verify_errors=%d unexpected_deletions=%d driver_error=%q)",
			node.NodeID, res.ResolvedCommitOID, res.DirectVFSMountVerified, res.JJConflictLeaks, len(res.AgentErrors), len(res.VerifyFailedFiles), len(res.VerifyErrors), len(unitBadDeletions), parsed.Error)
	}
	return res, parsed.MergeLatencyMs, parsed.FinalBlobs
}

// compareWithTruth checks every file that was conflicted, or was a rename target,
// against the end of the window. A file is verifiable only when every
// first-parent window commit that touched it is a replayed pull, because only
// then does the end of the window hold exactly what the replay merged.
func compareWithTruth(ctx context.Context, repo *gitRepo, plan *SwarmPlan, finalBlobs map[string]string, kinds map[string]string) TruthReport {
	report := TruthReport{Compared: true, ByKind: map[string]TruthKindCount{}, Differing: []TruthDiff{}}
	included := plan.IncludedMergeOIDs()
	paths := slices.Sorted(maps.Keys(kinds))
	type verdict struct {
		verifiable bool
		truthBlob  string
	}
	verdicts := make([]verdict, len(paths))
	err := forEachParallel(ctx, truthCompareWorkers, len(paths), func(ctx context.Context, i int) error {
		touching, err := repo.out(ctx, "log", "--first-parent", "--format=%H", plan.SinceOID+".."+plan.EndOID, "--", paths[i])
		if err != nil {
			return err
		}
		commits := strings.Fields(touching)
		verdicts[i].verifiable = len(commits) > 0 && !slices.ContainsFunc(commits, func(oid string) bool { return !included[oid] })
		blob, code, err := repo.status(ctx, nil, "rev-parse", "--verify", "--quiet", plan.EndOID+":"+paths[i])
		switch code {
		case 0:
			verdicts[i].truthBlob = strings.TrimSpace(blob)
		case 1:
			verdicts[i].truthBlob = "(absent)"
		default:
			return err
		}
		return nil
	})
	if err != nil {
		report.Compared = false
		report.Error = err.Error()
		return report
	}
	for i, p := range paths {
		report.CheckedFiles++
		if !verdicts[i].verifiable {
			continue
		}
		replayBlob, reported := finalBlobs[p]
		if !reported {
			replayBlob = "(not reported)"
		}
		count := report.ByKind[kinds[p]]
		count.Verifiable++
		report.VerifiableFiles++
		if replayBlob == verdicts[i].truthBlob {
			count.Identical++
			report.IdenticalFiles++
		} else {
			report.Differing = append(report.Differing, TruthDiff{Path: p, Kind: kinds[p], ReplayBlob: replayBlob, TruthBlob: verdicts[i].truthBlob})
		}
		report.ByKind[kinds[p]] = count
	}
	return report
}

func sharedReconcileRepoID(runID string) string {
	return unitActorName("reconcile", runID)
}

// runSwarmReconcile exercises real multi-head StoreExt.ReconcileOpHeads against a
// dedicated shared reconcile repository (after preparing >= 2 concurrent sibling op heads
// via MultiHeadDiverger) and separately sanity-checks single-writer unit repositories.
// Single-head no-ops are never summed into MergedHeadTotal or ReconciledRounds, and
// every GetOpHeads error fails closed.
func runSwarmReconcile(ctx context.Context, projectID, runID string, repos []string, rec StoreReconciler) ReconcileStats {
	if rec == nil {
		return ReconcileStats{}
	}
	sharedRepoID := sharedReconcileRepoID(runID)
	uniqueRepos := make([]string, 0, len(repos))
	for _, r := range repos {
		if r != "" && r != sharedRepoID {
			uniqueRepos = append(uniqueRepos, r)
		}
	}
	slices.Sort(uniqueRepos)
	uniqueRepos = slices.Compact(uniqueRepos)

	out := ReconcileStats{
		Ran:          true,
		SharedRepoID: sharedRepoID,
		ReposTotal:   len(uniqueRepos),
	}
	var lats []float64

	// Phase 1: Real multi-head reconciliation on the dedicated shared reconcile repository.
	if err := rec.PrepareDivergentOpHeads(ctx, projectID, sharedRepoID, defaultReconcileDivergentHeads); err != nil {
		out.Errors = append(out.Errors, fmt.Sprintf("PrepareDivergentOpHeads(%s): %v", sharedRepoID, err))
	} else {
		preHeadsSlice, err := rec.GetOpHeads(ctx, sharedRepoID)
		if err != nil {
			out.Errors = append(out.Errors, fmt.Sprintf("GetOpHeads pre-reconcile(%s): %v", sharedRepoID, err))
		} else {
			preHeads := len(preHeadsSlice)
			out.PreReconcileMaxHeads = max(out.PreReconcileMaxHeads, preHeads)
			if preHeads <= 1 {
				out.Errors = append(out.Errors, fmt.Sprintf("pre-reconcile op heads for %s = %d, want > 1", sharedRepoID, preHeads))
			}
			t0 := time.Now()
			resp, err := rec.ReconcileOpHeads(ctx, projectID, sharedRepoID)
			if err != nil {
				out.Errors = append(out.Errors, fmt.Sprintf("ReconcileOpHeads(%s): %v", sharedRepoID, err))
			} else {
				latMs := float64(time.Since(t0).Microseconds()) / 1000.0
				if preHeads > 1 && resp.Reconciled {
					lats = append(lats, latMs)
					out.ReconciledRounds++
					if resp.MergedHeadCount < 2 {
						out.Errors = append(out.Errors, fmt.Sprintf("ReconcileOpHeads(%s) reported reconciled=true with merged_head_count=%d, want >= 2", sharedRepoID, resp.MergedHeadCount))
					} else {
						out.MergedHeadTotal += resp.MergedHeadCount
					}
				} else if preHeads > 1 && !resp.Reconciled {
					out.Errors = append(out.Errors, fmt.Sprintf("ReconcileOpHeads(%s) returned reconciled=false with %d pre-reconcile heads", sharedRepoID, preHeads))
				}
				postHeadsSlice, err := rec.GetOpHeads(ctx, sharedRepoID)
				if err != nil {
					out.Errors = append(out.Errors, fmt.Sprintf("GetOpHeads post-reconcile(%s): %v", sharedRepoID, err))
				} else {
					out.MaxPostReconcileHeads = max(out.MaxPostReconcileHeads, len(postHeadsSlice))
					if len(postHeadsSlice) != 1 {
						out.Errors = append(out.Errors, fmt.Sprintf("post-reconcile op heads for %s = %d, want 1", sharedRepoID, len(postHeadsSlice)))
					}
				}
			}
		}
	}

	// Phase 2: Unit repository single-head sanity checks (only reconcile if a unit repo actually diverged).
	for _, repo := range uniqueRepos {
		preHeadsSlice, err := rec.GetOpHeads(ctx, repo)
		if err != nil {
			out.Errors = append(out.Errors, fmt.Sprintf("GetOpHeads(%s): %v", repo, err))
			continue
		}
		preHeads := len(preHeadsSlice)
		out.PreReconcileMaxHeads = max(out.PreReconcileMaxHeads, preHeads)
		switch {
		case preHeads == 0:
			out.Errors = append(out.Errors, fmt.Sprintf("GetOpHeads(%s) returned 0 op heads, want 1", repo))
		case preHeads == 1:
			out.UnitReposSingleHeadChecked++
			out.ReposReconciled++
			out.MaxPostReconcileHeads = max(out.MaxPostReconcileHeads, 1)
		default:
			t0 := time.Now()
			resp, err := rec.ReconcileOpHeads(ctx, projectID, repo)
			if err != nil {
				out.Errors = append(out.Errors, fmt.Sprintf("ReconcileOpHeads(%s): %v", repo, err))
				continue
			}
			latMs := float64(time.Since(t0).Microseconds()) / 1000.0
			if resp.Reconciled {
				lats = append(lats, latMs)
				out.ReconciledRounds++
				if resp.MergedHeadCount < 2 {
					out.Errors = append(out.Errors, fmt.Sprintf("ReconcileOpHeads(%s) reported reconciled=true with merged_head_count=%d, want >= 2", repo, resp.MergedHeadCount))
				} else {
					out.MergedHeadTotal += resp.MergedHeadCount
				}
			} else {
				out.Errors = append(out.Errors, fmt.Sprintf("ReconcileOpHeads(%s) returned reconciled=false with %d pre-reconcile heads", repo, preHeads))
			}
			postHeadsSlice, err := rec.GetOpHeads(ctx, repo)
			if err != nil {
				out.Errors = append(out.Errors, fmt.Sprintf("GetOpHeads post-reconcile(%s): %v", repo, err))
				continue
			}
			out.ReposReconciled++
			out.MaxPostReconcileHeads = max(out.MaxPostReconcileHeads, len(postHeadsSlice))
			if len(postHeadsSlice) != 1 {
				out.Errors = append(out.Errors, fmt.Sprintf("post-reconcile op heads for %s = %d, want 1", repo, len(postHeadsSlice)))
			}
		}
	}
	out.LatencyMs = stats.Compute(lats)
	out.Passed = out.PreReconcileMaxHeads > 1 &&
		out.ReconciledRounds > 0 &&
		out.MaxPostReconcileHeads == 1 &&
		out.ReposReconciled == out.ReposTotal &&
		len(out.Errors) == 0
	return out
}

func recordNodeMetaLineage(ctx context.Context, meta MetaLineageRecorder, projectID string, node MergeNodeResult, acc *MetaLineageStats) {
	payload := map[string]any{
		"node_id":              node.NodeID,
		"round":                node.Round,
		"arity":                node.Arity,
		"categories":           node.Categories,
		"input_commits":        node.InputCommits,
		"conflicted_oid":       node.ConflictedOID,
		"resolved_commit_oid":  node.ResolvedCommitOID,
		"conflicts_created":    node.ConflictsCreated,
		"conflicts_resolved":   node.ConflictsResolved,
		"unresolved_conflicts": node.UnresolvedConflicts,
		"jjconflict_leaks":     node.JJConflictLeaks,
		"conflict_verify":      node.ConflictVerifyMode,
	}
	if err := meta.RecordResolvedConflict(ctx, projectID, node.RepoID, node.ResolvedCommitOID, payload); err != nil {
		acc.Errors = append(acc.Errors, fmt.Sprintf("RecordResolvedConflict(%s): %v", node.NodeID, err))
	} else {
		acc.ResolvedConflictContexts++
	}
	for _, srcOID := range node.InputCommits {
		if strings.TrimSpace(srcOID) == "" {
			continue
		}
		if err := meta.RecordMergedInto(ctx, projectID, srcOID, node.ResolvedCommitOID); err != nil {
			acc.Errors = append(acc.Errors, fmt.Sprintf("RecordMergedInto(%s->%s): %v", shortCommitOID(srcOID), shortCommitOID(node.ResolvedCommitOID), err))
		} else {
			acc.MergedIntoAssociations++
		}
	}
}

func extractMarkedJSON(raw, begin, end string, dst any) error {
	cleaned := strings.ReplaceAll(raw, "\r\n", "\n")
	s := strings.Index(cleaned, begin)
	if s < 0 {
		return fmt.Errorf("missing marker %q in output", begin)
	}
	rest := cleaned[s+len(begin):]
	e := strings.Index(rest, end)
	if e < 0 {
		return fmt.Errorf("missing marker %q in output", end)
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(rest[:e])), dst); err != nil {
		return fmt.Errorf("decoding marked JSON: %v", err)
	}
	return nil
}

func buildFailureSummary(s *SwarmSummary, allNodesOK, reconcileOK, verifyOK, deletionOK, accountingOK, truthOK bool) string {
	var reasons []string
	if s.CategoriesActive < MinActiveLanes || s.CategoriesCompleted != s.CategoriesActive {
		reasons = append(reasons, fmt.Sprintf("categories_completed=%d of %d active", s.CategoriesCompleted, s.CategoriesActive))
	}
	if !allNodesOK {
		reasons = append(reasons, "one or more merge nodes failed")
	}
	if s.FinalMergeCommitOID == "" {
		reasons = append(reasons, "no final merge commit")
	}
	if s.ConflictsCreated <= 0 {
		reasons = append(reasons, "conflicts_created=0")
	}
	if s.UnresolvedConflicts > 0 {
		reasons = append(reasons, fmt.Sprintf("unresolved_conflicts=%d", s.UnresolvedConflicts))
	}
	if s.JJConflictLeaks > 0 {
		reasons = append(reasons, fmt.Sprintf("jjconflict_leaks=%d", s.JJConflictLeaks))
	}
	if s.MarkerLinesLeft > 0 {
		reasons = append(reasons, fmt.Sprintf("marker_lines_left=%d", s.MarkerLinesLeft))
	}
	if s.AgentErrorsTotal > 0 {
		reasons = append(reasons, fmt.Sprintf("agent_errors_total=%d", s.AgentErrorsTotal))
	}
	if !verifyOK {
		reasons = append(reasons, fmt.Sprintf("verify_failed_files=%d verify_errors=%d", s.VerifyFailedFiles, len(s.VerifyErrors)))
	}
	if !deletionOK {
		reasons = append(reasons, fmt.Sprintf("unexpected_deletions=%d (resolved_by_deletion=%d, delete_modify=%d)",
			s.UnexpectedDeletions, s.ResolvedByDeletion, s.ConflictsByKind[ConflictDeleteModify]))
	}
	if s.CleanupErrorsTotal > 0 {
		reasons = append(reasons, fmt.Sprintf("cleanup_errors_total=%d", s.CleanupErrorsTotal))
	}
	if !accountingOK {
		if s.AccountingMismatches > 0 {
			reasons = append(reasons, fmt.Sprintf("accounting_mismatches=%d", s.AccountingMismatches))
		}
		if s.UnitsTotal <= 0 || s.AccountingCheckedUnits != s.UnitsTotal {
			reasons = append(reasons, fmt.Sprintf("accounting_checked_units=%d/%d", s.AccountingCheckedUnits, s.UnitsTotal))
		}
	}
	if s.ExchangeUnexpectedFiles > 0 {
		reasons = append(reasons, fmt.Sprintf("exchange_unexpected_files=%d", s.ExchangeUnexpectedFiles))
	}
	if s.ExchangeRejectedFiles > 0 {
		reasons = append(reasons, fmt.Sprintf("exchange_rejected_files=%d", s.ExchangeRejectedFiles))
	}
	if !reconcileOK {
		reasons = append(reasons, "reconcile="+cmp.Or(strings.Join(s.ReconcileOpHeads.Errors, ", "), "did not pass"))
	}
	if !truthOK {
		reasons = append(reasons, fmt.Sprintf("truth_parity=verifiable %d identical %d (require_truth_parity=true)",
			s.Truth.VerifiableFiles, s.Truth.IdenticalFiles))
	}
	return strings.Join(reasons, "; ")
}
