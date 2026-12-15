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

package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	backendpb "jjserver.io/jjserver/proto/gen/go/commit_store/backend"
	opstorepb "jjserver.io/jjserver/proto/gen/go/commit_store/op_store"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/config"
	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/helm_checks"
	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/spanner_cli"
)

// RequiredJjServerTables lists the 15 GoogleSQL tables backing JjServerMetadataGraph
// (7 node tables, 5 dedicated edge tables, 3 control-plane tables) plus 3 MetaProvenanceGraph tables.
var RequiredJjServerTables = []string{
	"CcProjects",
	"CcRepos",
	"CcObjects",
	"CcCommits",
	"CcOperations",
	"CcViews",
	"CcWorkspaces",
	"CcCommitParents",
	"CcCommitTrees",
	"CcTreeEntries",
	"CcOperationParents",
	"CcOpHeads",
	"CcRepoWorkspaces",
	"CcWcChanges",
	"CcWorkspaceLocks",
	"MetaEntities",
	"MetaContexts",
	"MetaAssociations",
}

// ComputeRepoKeyHex computes the exact hex representation of jj-server's
// `compute_repo_key(repo_id) = sha256(repo_id)[:8] || repo_id`.
func ComputeRepoKeyHex(repoID string) string {
	sum := sha256.Sum256([]byte(repoID))
	raw := make([]byte, 0, 8+len(repoID))
	raw = append(raw, sum[:8]...)
	raw = append(raw, []byte(repoID)...)
	return hex.EncodeToString(raw)
}

// BuildJjServerGQLQueries constructs all 4 canonical ISO GQL traversal queries
// against JjServerMetadataGraph using Spanner Omni BYTES (`FROM_HEX`/`TO_HEX`)
// and STRING column types.
func BuildJjServerGQLQueries(graphName, projectID, repoID, tipCommitHex, workspaceID, ownerSub string) map[string]string {
	repoKeyHex := ComputeRepoKeyHex(repoID)
	return map[string]string{
		"commit_ancestry": fmt.Sprintf(
			"GRAPH %s MATCH (c:Commit {project_id: %s})-[:PARENT_OF]->{1,64}(anc:Commit) WHERE c.commit_id = FROM_HEX(%s) RETURN DISTINCT TO_HEX(anc.commit_id) AS commit_id, TO_HEX(anc.change_id) AS change_id",
			graphName,
			spanner_cli.EscapeSQLStringLiteral(projectID),
			spanner_cli.EscapeSQLStringLiteral(tipCommitHex),
		),
		"op_dag_reachability": fmt.Sprintf(
			"GRAPH %s MATCH (r:Repo)-[:HAS_OP_HEAD]->(h:Operation)-[:OP_PARENT_OF]->{0,64}(op:Operation) WHERE r.repo_key = FROM_HEX(%s) RETURN DISTINCT TO_HEX(op.op_id) AS op_id",
			graphName,
			spanner_cli.EscapeSQLStringLiteral(repoKeyHex),
		),
		"workspace_tree_objects": fmt.Sprintf(
			"GRAPH %s MATCH (w:Workspace {workspace_id: %s})-[:CHECKED_OUT_COMMIT]->(c:Commit)-[:HAS_ROOT_TREE]->(t:GitObject)-[:CONTAINS_ENTRY]->{1,16}(o:GitObject) RETURN DISTINCT TO_HEX(o.object_id) AS object_id, o.kind AS kind",
			graphName,
			spanner_cli.EscapeSQLStringLiteral(workspaceID),
		),
		"owner_project_affinity": fmt.Sprintf(
			"GRAPH %s MATCH (w:Workspace {owner_sub: %s})-[:WORKSPACE_IN_REPO]->(r:Repo)-[:BELONGS_TO_PROJECT]->(p:Project) RETURN DISTINCT p.project_id AS project_id",
			graphName,
			spanner_cli.EscapeSQLStringLiteral(ownerSub),
		),
	}
}

// BuildMetaProvenanceGQLQueries constructs the 2 live ISO GQL traversals
// against MetaProvenanceGraph (multi-hop ASSOCIATED_WITH and HAS_CONTEXT).
func BuildMetaProvenanceGQLQueries(metaGraphName, commitURI string) map[string]string {
	escURI := spanner_cli.EscapeSQLStringLiteral(commitURI)
	return map[string]string{
		"meta_associated_with": fmt.Sprintf(
			"GRAPH %s MATCH (e:Entity {entity_uri: %s})-[a:ASSOCIATED_WITH]->{1,8}(target:Entity) RETURN DISTINCT target.entity_uri AS target_uri, ARRAY_LENGTH(a) AS hop_count",
			metaGraphName, escURI,
		),
		"meta_has_context": fmt.Sprintf(
			"GRAPH %s MATCH (e:Entity {entity_uri: %s})-[:HAS_CONTEXT]->(c:Context) RETURN DISTINCT c.context_id AS context_id, c.context_type AS context_type",
			metaGraphName, escURI,
		),
	}
}

// RunLiveSuite orchestrates all Helm checks and all 7 live zero-mocks probes
// against live GKE, live 3-node Spanner Omni, live MinIO, live GCS, and live
// local / bazel.enabled=false deployments, writing raw JSON artifacts under cfg.RawOutputDir.
func RunLiveSuite(ctx context.Context, cfg config.Config) (*RunResult, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	workDir := filepath.Join(cfg.RawOutputDir, "work")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		return nil, fmt.Errorf("creating work directory: %w", err)
	}

	started := time.Now().UTC()
	res := &RunResult{
		SchemaVersion:     config.SchemaVersion,
		RunID:             cfg.RunID,
		ClusterContext:    cfg.ClusterContext,
		ChartDir:          cfg.ChartDir,
		SpannerNamespace:  cfg.SpannerNamespace,
		SpannerDatabase:   cfg.SpannerDatabase,
		MetadataGraphName: cfg.MetadataGraphName,
		MetaGraphName:     cfg.MetaGraphName,
		SystemNamespace:   cfg.SystemNamespace,
		AgentNamespace:    cfg.AgentNamespace,
		GCSBucket:         cfg.GCSBucket,
		StartedAt:         started.Format(time.RFC3339),
	}

	// 0. Helm matrix checks (default, bazel=false, spanner-graph x {minio, gcs, local}).
	helmRes, helmErr := helm_checks.RunHelmMatrixChecks(ctx, helm_checks.Options{
		HelmBin:        cfg.HelmBin,
		KubeconformBin: cfg.KubeconformBin,
		ChartDir:       cfg.ChartDir,
		Namespace:      cfg.SystemNamespace,
		GCSBucket:      cfg.GCSBucket,
		ValuesFiles:    cfg.ValuesFiles,
		ExtraSetArgs:   cfg.ExtraHelmSet,
		OutDir:         filepath.Join(cfg.RawOutputDir, "helm"),
	})
	res.HelmMatrix = helmRes
	_ = WriteRawJSON(filepath.Join(cfg.RawOutputDir, "helm_matrix.json"), helmRes)
	if helmErr != nil {
		res.FailureReasons = append(res.FailureReasons, "helm_matrix error: "+helmErr.Error())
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

	// Probe 1: Spanner Omni 3/3 readiness + JjServerMetadataGraph & MetaProvenanceGraph DDL.
	_, _ = spanCLI.ResolvePod(ctx)
	res.SpannerDDL = runProbe1SpannerOmniAndDDL(ctx, cfg, spanCLI)
	_ = WriteRawJSON(filepath.Join(cfg.RawOutputDir, "probe1_spanner_ddl.json"), res.SpannerDDL)

	// Open live port-forwards to jj-server (:50051), jj-server-admin (:50052),
	// jj-meta (:50053), and jj-meta HTTP probe (:8080).
	pfGRPC, err := StartPortForward(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, "svc/jj-server", 50051, workDir)
	if err != nil {
		return finalizeResult(res, started, cfg.RawOutputDir), err
	}
	defer pfGRPC.Close()

	pfAdmin, err := StartPortForward(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, "svc/jj-server-admin", 50052, workDir)
	if err != nil {
		return finalizeResult(res, started, cfg.RawOutputDir), err
	}
	defer pfAdmin.Close()

	pfMetaGRPC, err := StartPortForward(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, "svc/jj-meta", 50053, workDir)
	if err != nil {
		return finalizeResult(res, started, cfg.RawOutputDir), err
	}
	defer pfMetaGRPC.Close()

	pfMetaHTTP, metaHTTPErr := StartPortForward(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, "svc/jj-meta", 8080, workDir)
	if metaHTTPErr != nil {
		// svc/jj-meta exposes gRPC :50053; fall back to direct pod port-forward for HTTP :8080/graphz.
		podArgs := append(kubectlBaseArgs(cfg.ClusterContext), "-n", cfg.SystemNamespace,
			"get", "pods", "-l", "app=jj-meta", "--field-selector=status.phase=Running",
			"-o", "jsonpath={.items[0].metadata.name}")
		if mpOut, _, mpCode, mpErr := ExecCommand(ctx, nil, cfg.KubectlBin, podArgs...); mpErr == nil && mpCode == 0 && strings.TrimSpace(mpOut) != "" {
			pfMetaHTTP, metaHTTPErr = StartPortForward(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, "pod/"+strings.TrimSpace(mpOut), 8080, workDir)
		}
	}
	var metaHTTPURL string
	if metaHTTPErr == nil {
		defer pfMetaHTTP.Close()
		metaHTTPURL = fmt.Sprintf("http://127.0.0.1:%d", pfMetaHTTP.LocalPort)
	}

	srvAddr := fmt.Sprintf("127.0.0.1:%d", pfGRPC.LocalPort)
	adminAddr := fmt.Sprintf("127.0.0.1:%d", pfAdmin.LocalPort)
	adminURL := "http://" + adminAddr
	metaAddr := fmt.Sprintf("127.0.0.1:%d", pfMetaGRPC.LocalPort)

	srvRPC := &GRPCClient{GrpcurlBin: cfg.GrpcurlBin, ProtoDir: cfg.ProtoDir, ServerAddr: srvAddr}
	adminRPC := &GRPCClient{GrpcurlBin: cfg.GrpcurlBin, ProtoDir: cfg.ProtoDir, ServerAddr: adminAddr}
	metaRPC := &GRPCClient{GrpcurlBin: cfg.GrpcurlBin, ProtoDir: cfg.ProtoDir, ServerAddr: metaAddr}
	nativeRPC, err := DialNativeGRPC(srvAddr)
	if err != nil {
		return finalizeResult(res, started, cfg.RawOutputDir), err
	}
	defer nativeRPC.Close()

	seedTok, err := MintServiceAccountToken(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, "seed", "jj-server")
	if err != nil {
		return finalizeResult(res, started, cfg.RawOutputDir), err
	}

	demoBase := strings.TrimSpace(cfg.DemoBaseCommit)
	if demoBase == "" {
		demoBase = resolveDemoBaseCommit(ctx, cfg, adminRPC, seedTok)
	}
	cfg.DemoBaseCommit = demoBase

	launcher := &K8sSandboxLauncher{
		KubectlBin:       cfg.KubectlBin,
		KubeContext:      cfg.ClusterContext,
		AgentNamespace:   cfg.AgentNamespace,
		SystemNamespace:  cfg.SystemNamespace,
		BuildNamespace:   cfg.BuildNamespace,
		ServiceAccount:   cfg.K8sServiceAccount,
		TokenAudience:    "jj-server",
		RuntimeClassName: cfg.K8sRuntimeClass,
		NodeSelector:     cfg.K8sNodeSelector,
	}

	// Probe 2: jj-server :50052/graphz + jj-meta MetaProvenanceGraph live write & GQL.
	res.MetaProvenance = runProbe2GraphzAndMetaProvenance(ctx, cfg, spanCLI, metaRPC, adminURL, metaHTTPURL, seedTok)
	_ = WriteRawJSON(filepath.Join(cfg.RawOutputDir, "probe2_meta_provenance.json"), res.MetaProvenance)

	// Probe 3: jj-lite & jj client commit chains + jj-server HTTP /graph/* ISO GQL traversals.
	res.ClientFlowsAndGQL = runProbe3ClientFlowsAndGQL(ctx, cfg, launcher, nativeRPC, adminURL, seedTok)
	_ = WriteRawJSON(filepath.Join(cfg.RawOutputDir, "probe3_client_flows_gql.json"), res.ClientFlowsAndGQL)

	// Probe 4: 20-sandbox concurrent commits + native gRPC lock-free ReconcileOpHeads.
	res.ConcurrencyAndReconcile = runProbe4ConcurrencyAndReconcile(ctx, cfg, spanCLI, launcher, nativeRPC, seedTok)
	_ = WriteRawJSON(filepath.Join(cfg.RawOutputDir, "probe4_concurrency_reconcile.json"), res.ConcurrencyAndReconcile)

	// Probe 5: 24 MB Linux 7.4-rc5 blob read + real server-readback SHA-1 & SHA-256 Git OID parity.
	res.LargeBlobAndParity = runProbe5LargeBlobAndParity(ctx, cfg, launcher, srvRPC, adminRPC, nativeRPC, seedTok, workDir)
	_ = WriteRawJSON(filepath.Join(cfg.RawOutputDir, "probe5_large_blob_parity.json"), res.LargeBlobAndParity)

	// Refresh /graphz after live traffic so post-run live GQL query totals & p50/p95 are captured.
	if refreshed := FetchGraphz(ctx, adminURL, "svc/jj-server-admin"); refreshed.Passed {
		res.MetaProvenance.Graphz = refreshed
	}

	// Probe 6: Live GCS blobstore + local blobstore smoke + bazel.enabled=false deployment check.
	res.StorageAndToggle = RunProbe6StorageAndBazel(ctx, cfg, workDir)
	_ = WriteRawJSON(filepath.Join(cfg.RawOutputDir, "probe6_storage_toggle.json"), res.StorageAndToggle)

	// Probe 7: Security & auth probes (unauth, cross-owner, cross-project, RBAC/NetPol, hardening).
	res.Security = RunProbe7Security(ctx, cfg, srvRPC, metaRPC, adminURL, cfg.DemoBaseCommit)
	_ = WriteRawJSON(filepath.Join(cfg.RawOutputDir, "probe7_security.json"), res.Security)

	return finalizeResult(res, started, cfg.RawOutputDir), nil
}

func finalizeResult(res *RunResult, started time.Time, rawOutDir string) *RunResult {
	res.FinishedAt = time.Now().UTC().Format(time.RFC3339)
	res.WallSeconds = Round2(time.Since(started).Seconds())
	res.EvaluatePass()
	_ = WriteRawJSON(filepath.Join(rawOutDir, "spanner_graph_e2e_summary.json"), res)
	return res
}

func resolveDemoBaseCommit(ctx context.Context, cfg config.Config, adminRPC *GRPCClient, seedTok string) string {
	args := append(kubectlBaseArgs(cfg.ClusterContext), "-n", cfg.SystemNamespace,
		"get", "jjrepository", cfg.DemoProject, "-o", "jsonpath={.status.baseCommitId}")
	stdout, _, code, err := ExecCommand(ctx, nil, cfg.KubectlBin, args...)
	if err == nil && code == 0 && strings.TrimSpace(stdout) != "" {
		return strings.TrimSpace(stdout)
	}
	// Ensure demo-workload project exists if starting against a freshly bootstrapped Spanner DB.
	_, _, _ = adminRPC.Call(ctx, seedTok, "jjserver.v1.Admin/RegisterProject", map[string]any{
		"project_id":    cfg.DemoProject,
		"object_format": "OBJECT_FORMAT_SHA1",
	})
	return strings.Repeat("0", 40)
}

func runProbe1SpannerOmniAndDDL(ctx context.Context, cfg config.Config, spanCLI *spanner_cli.Client) SpannerDDLProbeResult {
	res := SpannerDDLProbeResult{Database: cfg.SpannerDatabase}

	readyRes, err := spanCLI.CheckPodReadiness(ctx, cfg.SpannerExpectedPods)
	res.Readiness = readyRes
	if err != nil || !readyRes.Passed {
		res.Reasons = append(res.Reasons, fmt.Sprintf("pod readiness: %s", readyRes.Detail))
	}

	ddl, err := spanCLI.DescribeDDL(ctx)
	if err != nil {
		res.Reasons = append(res.Reasons, "describe DDL: "+err.Error())
		return res
	}
	res.StatementCount = len(ddl.Statements)
	res.MetadataGraphPresent = ddl.HasPropertyGraph(cfg.MetadataGraphName)
	res.MetaProvenancePresent = ddl.HasPropertyGraph(cfg.MetaGraphName)
	if !res.MetadataGraphPresent {
		res.Reasons = append(res.Reasons, fmt.Sprintf("missing PROPERTY GRAPH %s in %s DDL", cfg.MetadataGraphName, cfg.SpannerDatabase))
	}
	if !res.MetaProvenancePresent {
		res.Reasons = append(res.Reasons, fmt.Sprintf("missing PROPERTY GRAPH %s in %s DDL", cfg.MetaGraphName, cfg.SpannerDatabase))
	}
	for _, tbl := range RequiredJjServerTables {
		if ddl.HasTable(tbl) {
			res.VerifiedTables = append(res.VerifiedTables, tbl)
		} else {
			res.MissingTables = append(res.MissingTables, tbl)
		}
	}
	if len(res.MissingTables) > 0 {
		res.Reasons = append(res.Reasons, fmt.Sprintf("missing %d required table(s): %s", len(res.MissingTables), strings.Join(res.MissingTables, ", ")))
	}

	smoke, err := spanCLI.ExecuteGQL(ctx, fmt.Sprintf("GRAPH %s MATCH (p:Project) RETURN COUNT(p) AS project_count", cfg.MetadataGraphName))
	res.SmokeQueryLatencyMs = smoke.LatencyMs
	res.SmokeQueryPassed = err == nil
	if err != nil {
		res.Reasons = append(res.Reasons, "GQL smoke query failed: "+err.Error())
	}

	res.Passed = len(res.Reasons) == 0 && res.Readiness.Passed && res.MetadataGraphPresent &&
		res.MetaProvenancePresent && len(res.MissingTables) == 0 && res.SmokeQueryPassed
	return res
}

func runProbe2GraphzAndMetaProvenance(
	ctx context.Context,
	cfg config.Config,
	spanCLI *spanner_cli.Client,
	metaRPC *GRPCClient,
	adminURL, metaHTTPURL, seedTok string,
) MetaProvenanceProbeResult {
	commitHex := fmt.Sprintf("e2e%037x", time.Now().UTC().UnixNano())
	if len(commitHex) > 40 {
		commitHex = commitHex[:40]
	}
	res := MetaProvenanceProbeResult{
		CommitURI: fmt.Sprintf("projects/%s/commits/%s", cfg.DemoProject, commitHex),
		TaskURI:   fmt.Sprintf("tasks/sge2e-task-%s", cfg.RunID),
		ActorURI:  fmt.Sprintf("actors/sge2e-actor-%s", cfg.RunID),
		ContextID: fmt.Sprintf("sge2e-ctx-%s", cfg.RunID),
	}

	// 2a. Live jj-server :50052/graphz verification.
	res.Graphz = FetchGraphz(ctx, adminURL, "svc/jj-server-admin")
	if !res.Graphz.Passed {
		res.Reasons = append(res.Reasons, "jj-server /graphz: "+res.Graphz.Detail)
	} else if res.Graphz.GraphName != "" && res.Graphz.GraphName != cfg.MetadataGraphName {
		res.Reasons = append(res.Reasons, fmt.Sprintf("jj-server /graphz graph_name=%q, want %q", res.Graphz.GraphName, cfg.MetadataGraphName))
	}

	// 2b. Live jj-meta RecordEntityContext + 2-hop CreateAssociation + GetCommitProvenance.
	_, recErr, err := metaRPC.Call(ctx, seedTok, "jjserver.v1.Provenance/RecordEntityContext", map[string]any{
		"entity_kind": "ENTITY_KIND_COMMIT",
		"context": map[string]any{
			"entity_uri":   res.CommitURI,
			"context_id":   res.ContextID,
			"context_type": "CONTEXT_TYPE_AGENT_PROMPT",
			"json":         fmt.Sprintf(`{"run_id":%q,"probe":"meta_provenance"}`, cfg.RunID),
			"fingerprint":  fmt.Sprintf("sha256-%s", cfg.RunID),
			"project_id":   cfg.DemoProject,
			"repo_id":      cfg.DemoProject + "-meta-probe",
		},
	})
	res.RecordContextPassed = err == nil
	if err != nil {
		res.Reasons = append(res.Reasons, "RecordEntityContext failed: "+firstErrLine(recErr))
	}

	_, a1Err, e1 := metaRPC.Call(ctx, seedTok, "jjserver.v1.Provenance/CreateAssociation", map[string]any{
		"source_kind": "ENTITY_KIND_COMMIT",
		"target_kind": "ENTITY_KIND_TASK",
		"project_id":  cfg.DemoProject,
		"association": map[string]any{
			"source_uri":       res.CommitURI,
			"target_uri":       res.TaskURI,
			"association_type": "ASSOCIATION_TYPE_AUTHORED_BY",
		},
	})
	_, a2Err, e2 := metaRPC.Call(ctx, seedTok, "jjserver.v1.Provenance/CreateAssociation", map[string]any{
		"source_kind": "ENTITY_KIND_TASK",
		"target_kind": "ENTITY_KIND_ACTOR",
		"project_id":  cfg.DemoProject,
		"association": map[string]any{
			"source_uri":       res.TaskURI,
			"target_uri":       res.ActorURI,
			"association_type": "ASSOCIATION_TYPE_EXECUTED_BY",
		},
	})
	res.CreateAssocPassed = e1 == nil && e2 == nil
	if e1 != nil {
		res.Reasons = append(res.Reasons, "CreateAssociation(AUTHORED_BY): "+firstErrLine(a1Err))
	}
	if e2 != nil {
		res.Reasons = append(res.Reasons, "CreateAssociation(EXECUTED_BY): "+firstErrLine(a2Err))
	}

	provOut, provErr, eProv := metaRPC.Call(ctx, seedTok, "jjserver.v1.Provenance/GetCommitProvenance", map[string]any{
		"project_id": cfg.DemoProject,
		"commit_id":  commitHex,
	})
	if eProv != nil {
		res.Reasons = append(res.Reasons, "GetCommitProvenance: "+firstErrLine(provErr))
	} else {
		var parsed struct {
			Entities     []map[string]any `json:"entities"`
			Contexts     []map[string]any `json:"contexts"`
			Associations []map[string]any `json:"associations"`
		}
		if json.Unmarshal([]byte(provOut), &parsed) == nil {
			res.GetProvenanceEntities = len(parsed.Entities)
			res.GetProvenanceContexts = len(parsed.Contexts)
			res.GetProvenanceAssocs = len(parsed.Associations)
			res.GetProvenancePassed = res.GetProvenanceEntities >= 3 && res.GetProvenanceContexts >= 1 && res.GetProvenanceAssocs >= 2
		}
		if !res.GetProvenancePassed {
			res.Reasons = append(res.Reasons, fmt.Sprintf("GetCommitProvenance incomplete: entities=%d contexts=%d assocs=%d",
				res.GetProvenanceEntities, res.GetProvenanceContexts, res.GetProvenanceAssocs))
		}
	}

	// 2c. Live jj-meta :8080/graphz verification (when reachable).
	if metaHTTPURL != "" {
		res.MetaGraphz = FetchMetaGraphz(ctx, metaHTTPURL)
		if !res.MetaGraphz.Passed {
			res.Reasons = append(res.Reasons, "jj-meta /graphz: "+res.MetaGraphz.Detail)
		}
	}

	// 2d. Direct live ISO GQL multi-hop traversals on MetaProvenanceGraph via Spanner Omni CLI.
	metaQueries := BuildMetaProvenanceGQLQueries(cfg.MetaGraphName, res.CommitURI)
	assocQ := metaQueries["meta_associated_with"]
	assocRes, err := spanCLI.ExecuteGQL(ctx, assocQ)
	assocTargets := assocRes.ColumnValues("target_uri")
	assocOK := err == nil && slices.Contains(assocTargets, res.TaskURI) && slices.Contains(assocTargets, res.ActorURI)
	assocProbe := GQLQueryProbe{
		Name:       "meta_entity_associated_with_multihop",
		GraphName:  cfg.MetaGraphName,
		Query:      assocQ,
		RowCount:   len(assocRes.Rows),
		LatencyMs:  assocRes.LatencyMs,
		SampleRows: formatSampleRows(assocRes, 5),
		Passed:     assocOK,
	}
	if err != nil {
		assocProbe.Detail = err.Error()
		res.Reasons = append(res.Reasons, "MetaProvenanceGraph ASSOCIATED_WITH GQL: "+err.Error())
	} else if !assocOK {
		assocProbe.Detail = fmt.Sprintf("expected both %s and %s in targets %v", res.TaskURI, res.ActorURI, assocTargets)
		res.Reasons = append(res.Reasons, "MetaProvenanceGraph ASSOCIATED_WITH GQL: "+assocProbe.Detail)
	} else {
		assocProbe.Detail = fmt.Sprintf("verified 1-hop (%s) and 2-hop (%s)", res.TaskURI, res.ActorURI)
	}
	res.GQLTraversals = append(res.GQLTraversals, assocProbe)

	ctxQ := metaQueries["meta_has_context"]
	ctxRes, err := spanCLI.ExecuteGQL(ctx, ctxQ)
	ctxIDs := ctxRes.ColumnValues("context_id")
	ctxOK := err == nil && slices.Contains(ctxIDs, res.ContextID)
	ctxProbe := GQLQueryProbe{
		Name:       "meta_entity_has_context",
		GraphName:  cfg.MetaGraphName,
		Query:      ctxQ,
		RowCount:   len(ctxRes.Rows),
		LatencyMs:  ctxRes.LatencyMs,
		SampleRows: formatSampleRows(ctxRes, 5),
		Passed:     ctxOK,
	}
	if err != nil {
		ctxProbe.Detail = err.Error()
		res.Reasons = append(res.Reasons, "MetaProvenanceGraph HAS_CONTEXT GQL: "+err.Error())
	} else if !ctxOK {
		ctxProbe.Detail = fmt.Sprintf("expected context_id %s in %v", res.ContextID, ctxIDs)
		res.Reasons = append(res.Reasons, "MetaProvenanceGraph HAS_CONTEXT GQL: "+ctxProbe.Detail)
	} else {
		ctxProbe.Detail = fmt.Sprintf("verified context %s attached via HAS_CONTEXT", res.ContextID)
	}
	res.GQLTraversals = append(res.GQLTraversals, ctxProbe)

	res.Passed = len(res.Reasons) == 0 && res.Graphz.Passed && res.RecordContextPassed &&
		res.CreateAssocPassed && res.GetProvenancePassed && assocProbe.Passed && ctxProbe.Passed
	return res
}

func runProbe3ClientFlowsAndGQL(
	ctx context.Context,
	cfg config.Config,
	launcher *K8sSandboxLauncher,
	nativeRPC *NativeGRPCClients,
	adminURL, seedTok string,
) ClientFlowsAndGQLResult {
	res := ClientFlowsAndGQLResult{}

	// Execute real commit chains with BOTH jj-lite (FUSE) and jj (direct).
	res.JJLite = runSingleClientChainFlow(ctx, cfg, launcher, nativeRPC, seedTok, "jj-lite", "fuse")
	res.JJ = runSingleClientChainFlow(ctx, cfg, launcher, nativeRPC, seedTok, "jj", "direct")
	if !res.JJLite.Passed {
		res.Reasons = append(res.Reasons, "jj-lite flow: "+res.JJLite.Error)
	}
	if !res.JJ.Passed {
		res.Reasons = append(res.Reasons, "jj flow: "+res.JJ.Error)
	}

	targetFlow := res.JJLite
	if !targetFlow.Passed && res.JJ.Passed {
		targetFlow = res.JJ
	}
	if targetFlow.TipCommitID == "" || targetFlow.TipRootTreeID == "" {
		res.Reasons = append(res.Reasons, "no tip commit/tree produced to verify jj-server /graph/* traversals")
		return res
	}

	// Route Spanner GQL traversal probes through jj-server admin HTTP endpoints
	// (/graph/ancestors, /graph/tree-objects, /graph/commit-parents) so server-side
	// query_ms is measured directly without kubectl exec subprocess overhead.
	traversals, travReasons := runProbe3ServerGraphTraversals(
		ctx, adminURL, seedTok, cfg.MetadataGraphName, cfg.DemoProject,
		targetFlow.TipCommitID, targetFlow.TipRootTreeID, targetFlow.CommitIDs, targetFlow.DeterministicOID,
	)
	res.GQLTraversals = traversals
	res.Reasons = append(res.Reasons, travReasons...)

	allGQLPassed := len(traversals) > 0
	for _, p := range traversals {
		if !p.Passed {
			allGQLPassed = false
		}
	}
	res.Passed = len(res.Reasons) == 0 && res.JJLite.Passed && res.JJ.Passed && allGQLPassed
	return res
}

// runProbe3ServerGraphTraversals executes the Spanner Graph traversals through jj-server
// `/graph/ancestors`, `/graph/tree-objects`, and `/graph/commit-parents` endpoints.
func runProbe3ServerGraphTraversals(
	ctx context.Context,
	adminURL, bearerToken, graphName, projectID, tipCommitID, tipRootTreeID string,
	chainCommitIDs []string,
	expectedBlobOID string,
) ([]GQLQueryProbe, []string) {
	var probes []GQLQueryProbe
	var reasons []string

	// 1. Multi-hop commit ancestry via GET /graph/ancestors.
	ancResp, ancURL, ancErr := QueryServerGraphEndpoint(ctx, adminURL, bearerToken, "/graph/ancestors", map[string]string{
		"project_id": projectID,
		"commit_id":  tipCommitID,
		"max_depth":  "64",
	})
	ancIDs := lowerAll(ancResp.IDs)
	matchedAnc := 0
	expectedAnc := chainCommitIDs[:max(0, len(chainCommitIDs)-1)]
	for _, cid := range expectedAnc {
		if slices.Contains(ancIDs, strings.ToLower(cid)) {
			matchedAnc++
		}
	}
	wantAnc := max(1, len(expectedAnc))
	pAnc := GQLQueryProbe{
		Name:       "server_graph_ancestors",
		GraphName:  graphName,
		Query:      ancURL,
		RowCount:   ancResp.RowCount,
		LatencyMs:  ancResp.QueryMs,
		SampleRows: sampleHexIDs(ancIDs, 5),
		Passed:     ancErr == nil && matchedAnc >= wantAnc,
		Detail:     fmt.Sprintf("backend=%s matched %d/%d chain ancestors (%d total ids) in %.2f ms", ancResp.Backend, matchedAnc, wantAnc, ancResp.RowCount, ancResp.QueryMs),
	}
	if ancErr != nil {
		pAnc.Detail = ancErr.Error()
		reasons = append(reasons, "/graph/ancestors: "+ancErr.Error())
	} else if !pAnc.Passed {
		reasons = append(reasons, "/graph/ancestors: "+pAnc.Detail)
	}
	probes = append(probes, pAnc)

	// 2. Recursive root tree object traversal via GET /graph/tree-objects.
	treeResp, treeURL, treeErr := QueryServerGraphEndpoint(ctx, adminURL, bearerToken, "/graph/tree-objects", map[string]string{
		"project_id": projectID,
		"tree_id":    tipRootTreeID,
		"max_depth":  "16",
	})
	treeIDs := lowerAll(treeResp.IDs)
	blobFound := expectedBlobOID == "" || slices.Contains(treeIDs, strings.ToLower(expectedBlobOID))
	pTree := GQLQueryProbe{
		Name:       "server_graph_tree_objects",
		GraphName:  graphName,
		Query:      treeURL,
		RowCount:   treeResp.RowCount,
		LatencyMs:  treeResp.QueryMs,
		SampleRows: sampleHexIDs(treeIDs, 5),
		Passed:     treeErr == nil && treeResp.RowCount >= 1 && blobFound,
		Detail:     fmt.Sprintf("backend=%s reached %d tree/blob objects (blob_found=%v) in %.2f ms", treeResp.Backend, treeResp.RowCount, blobFound, treeResp.QueryMs),
	}
	if treeErr != nil {
		pTree.Detail = treeErr.Error()
		reasons = append(reasons, "/graph/tree-objects: "+treeErr.Error())
	} else if !pTree.Passed {
		reasons = append(reasons, "/graph/tree-objects: "+pTree.Detail)
	}
	probes = append(probes, pTree)

	// 3. Direct commit parent lookup via GET /graph/commit-parents.
	parResp, parURL, parErr := QueryServerGraphEndpoint(ctx, adminURL, bearerToken, "/graph/commit-parents", map[string]string{
		"project_id": projectID,
		"commit_id":  tipCommitID,
	})
	parIDs := lowerAll(parResp.IDs)
	parentOK := parResp.RowCount >= 1
	if len(chainCommitIDs) >= 2 {
		wantParent := strings.ToLower(chainCommitIDs[len(chainCommitIDs)-2])
		parentOK = slices.Contains(parIDs, wantParent)
	}
	pPar := GQLQueryProbe{
		Name:       "server_graph_commit_parents",
		GraphName:  graphName,
		Query:      parURL,
		RowCount:   parResp.RowCount,
		LatencyMs:  parResp.QueryMs,
		SampleRows: sampleHexIDs(parIDs, 5),
		Passed:     parErr == nil && parentOK,
		Detail:     fmt.Sprintf("backend=%s returned %d parent(s) in %.2f ms", parResp.Backend, parResp.RowCount, parResp.QueryMs),
	}
	if parErr != nil {
		pPar.Detail = parErr.Error()
		reasons = append(reasons, "/graph/commit-parents: "+parErr.Error())
	} else if !pPar.Passed {
		reasons = append(reasons, "/graph/commit-parents: "+pPar.Detail)
	}
	probes = append(probes, pPar)

	return probes, reasons
}

func sampleHexIDs(ids []string, limit int) []string {
	n := min(len(ids), limit)
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, ids[i])
	}
	return out
}

func runSingleClientChainFlow(
	ctx context.Context,
	cfg config.Config,
	launcher *K8sSandboxLauncher,
	nativeRPC *NativeGRPCClients,
	seedTok, flavor, mountMode string,
) ClientFlowResult {
	tag := strings.ReplaceAll(flavor, "-", "")
	podName := fmt.Sprintf("sg-%s-%s-chain", tag, cfg.RunID)
	repoID := fmt.Sprintf("%s-%s", cfg.DemoProject, podName)
	agentImg := cfg.AgentImageForFlavor(flavor)

	res := ClientFlowResult{
		ClientFlavor: flavor,
		MountMode:    mountMode,
		AgentImage:   agentImg,
		ProjectID:    cfg.DemoProject,
		RepoID:       repoID,
		WorkspaceID:  repoID + "/default",
		BaseCommitID: cfg.DemoBaseCommit,
		ChainDepth:   cfg.CommitChainDepth,
	}

	t0 := time.Now()
	marker := fmt.Sprintf("# spanner-graph-e2e-parity %s\n", cfg.RunID)
	script := buildClientChainScript(flavor, mountMode, cfg.CommitChainDepth, marker)
	outcome := launcher.Run(ctx, K8sSandboxRequest{
		Name:   podName,
		Image:  agentImg,
		Script: script,
		Env: map[string]string{
			"JJ_SERVER_URL":          fmt.Sprintf("http://jj-server.%s.svc.cluster.local:50051", cfg.SystemNamespace),
			"JJ_SERVER_PROJECT":      cfg.DemoProject,
			"JJ_SERVER_REPO":         repoID,
			"JJ_SERVER_BASE":         cfg.DemoBaseCommit,
			"JJ_SERVER_CLIENT_MODE":  flavor,
			"JJ_SERVER_MOUNT_MODE":   mountMode,
			"JJ_SERVER_CACHE_SOCKET": cfg.CacheSocketPath,
		},
		MountCacheSocket:    cfg.CacheSocketPath != "",
		CacheSocketHostPath: cfg.CacheSocketPath,
		Timeout:             5 * time.Minute,
	})
	res.WallSeconds = Round2(time.Since(t0).Seconds())
	if outcome.Err != nil {
		res.Error = fmt.Sprintf("%v (tail=%q)", outcome.Err, shortTail(outcome.CombinedOutput, 240))
		return res
	}
	var parsed struct {
		WorkspaceInitMs float64  `json:"workspace_init_ms"`
		CommitIDs       []string `json:"commit_ids"`
		TargetRelPath   string   `json:"target_rel_path"`
	}
	if err := extractDelimitedJSON(outcome.CombinedOutput, "===SGE2E_JSON_BEGIN===", "===SGE2E_JSON_END===", &parsed); err != nil {
		res.Error = "parsing client chain JSON: " + err.Error()
		return res
	}
	res.WorkspaceInitMs = Round2(parsed.WorkspaceInitMs)
	res.CommitIDs = parsed.CommitIDs
	relPath := strings.TrimSpace(parsed.TargetRelPath)
	if relPath == "" {
		relPath = "shop/core/core.py"
	}
	if len(res.CommitIDs) > 0 {
		res.TipCommitID = res.CommitIDs[len(res.CommitIDs)-1]
		rootTree, blobOID, contentSHA, bErr := readCommittedBlobFromServer(
			ctx, nativeRPC, seedTok, cfg.DemoProject, repoID, res.TipCommitID, relPath, false,
		)
		if bErr != nil {
			res.Error = "reading committed tip blob from jj-server: " + bErr.Error()
		} else {
			res.TipRootTreeID = rootTree
			res.DeterministicOID = blobOID
			res.BlobSHA256 = contentSHA
		}
	}
	res.Passed = len(res.CommitIDs) == cfg.CommitChainDepth && res.TipCommitID != "" &&
		res.TipRootTreeID != "" && res.DeterministicOID != "" && res.Error == ""
	if !res.Passed && res.Error == "" {
		res.Error = fmt.Sprintf("got %d/%d commits, tip=%s tree=%s", len(res.CommitIDs), cfg.CommitChainDepth, shortOID(res.TipCommitID), shortOID(res.TipRootTreeID))
	}
	return res
}

func runProbe4ConcurrencyAndReconcile(
	ctx context.Context,
	cfg config.Config,
	spanCLI *spanner_cli.Client,
	launcher *K8sSandboxLauncher,
	nativeRPC *NativeGRPCClients,
	seedTok string,
) ConcurrencyAndReconcileResult {
	res := ConcurrencyAndReconcileResult{}

	// 4a. 20-sandbox concurrent commits against Spanner Graph.
	res.ConcurrentWave = runConcurrentCommitWave(ctx, cfg, launcher, nativeRPC, seedTok)
	if !res.ConcurrentWave.Passed {
		res.Reasons = append(res.Reasons, "concurrent_wave: "+res.ConcurrentWave.Error)
	}

	// 4b. Lock-free multi-writer ReconcileOpHeads via native Go gRPC + fail-closed GQL post-head check.
	gqlCheck := makeSpannerPostReconcileVerifier(spanCLI, cfg.MetadataGraphName)
	res.ReconcileOpHeads = runReconcileOpHeadsWave(ctx, cfg, nativeRPC, seedTok, gqlCheck)
	if !res.ReconcileOpHeads.Passed {
		res.Reasons = append(res.Reasons, "reconcile_op_heads: "+res.ReconcileOpHeads.Error)
	}

	res.Passed = len(res.Reasons) == 0 && res.ConcurrentWave.Passed && res.ReconcileOpHeads.Passed
	return res
}

type commitRef struct {
	RepoID   string
	CommitID string
}

func runConcurrentCommitWave(
	ctx context.Context,
	cfg config.Config,
	launcher *K8sSandboxLauncher,
	nativeRPC *NativeGRPCClients,
	seedTok string,
) ConcurrentWaveResult {
	n := cfg.Concurrency
	flavor := "jj-lite"
	mountMode := "fuse"
	agentImg := cfg.AgentImageForFlavor(flavor)

	res := ConcurrentWaveResult{
		Concurrency:       n,
		CommitsPerSandbox: cfg.CommitsPerSandbox,
		ClientFlavor:      flavor,
		Launched:          n,
		ExpectedCommits:   n * cfg.CommitsPerSandbox,
	}

	var (
		mu              sync.Mutex
		bootSamples     []float64
		initSamples     []float64
		readySamples    []float64
		commitLatencies []float64
		commitWallSecs  []float64
		allCommits      []commitRef
		firstErr        string
	)

	waveStart := time.Now()
	var wg sync.WaitGroup
	for idx := 0; idx < n; idx++ {
		wg.Add(1)
		go func(workerIdx int) {
			defer wg.Done()
			name := fmt.Sprintf("sg-wave-%s-w%02d", cfg.RunID, workerIdx)
			repoID := fmt.Sprintf("%s-%s", cfg.DemoProject, name)
			outcome := launcher.Run(ctx, K8sSandboxRequest{
				Name:   name,
				Image:  agentImg,
				Script: buildWaveCommitScript(flavor, mountMode, workerIdx, cfg.CommitsPerSandbox),
				Env: map[string]string{
					"JJ_SERVER_URL":          fmt.Sprintf("http://jj-server.%s.svc.cluster.local:50051", cfg.SystemNamespace),
					"JJ_SERVER_PROJECT":      cfg.DemoProject,
					"JJ_SERVER_REPO":         repoID,
					"JJ_SERVER_BASE":         cfg.DemoBaseCommit,
					"JJ_SERVER_CLIENT_MODE":  flavor,
					"JJ_SERVER_MOUNT_MODE":   mountMode,
					"JJ_SERVER_CACHE_SOCKET": cfg.CacheSocketPath,
				},
				MountCacheSocket:    cfg.CacheSocketPath != "",
				CacheSocketHostPath: cfg.CacheSocketPath,
				Timeout:             6 * time.Minute,
			})
			mu.Lock()
			defer mu.Unlock()
			if outcome.Err != nil {
				res.Failed++
				if firstErr == "" {
					firstErr = fmt.Sprintf("worker %02d: %v (tail=%q)", workerIdx, outcome.Err, shortTail(outcome.CombinedOutput, 200))
				}
				return
			}
			var payload struct {
				WorkspaceInitMs float64   `json:"workspace_init_ms"`
				CommitLatMs     []float64 `json:"commit_latencies_ms"`
				CommitIDs       []string  `json:"commit_ids"`
				CommitWallSec   float64   `json:"commit_wall_sec"`
			}
			if err := extractDelimitedJSON(outcome.CombinedOutput, "===SGE2E_JSON_BEGIN===", "===SGE2E_JSON_END===", &payload); err != nil {
				res.Failed++
				if firstErr == "" {
					firstErr = fmt.Sprintf("worker %02d JSON parse: %v", workerIdx, err)
				}
				return
			}
			res.Succeeded++
			if outcome.ClockSkewClamped {
				res.ClockSkewClampedCount++
			}
			bootSamples = append(bootSamples, outcome.BootMs)
			initSamples = append(initSamples, payload.WorkspaceInitMs)
			readySamples = append(readySamples, Round2(outcome.BootMs+payload.WorkspaceInitMs))
			commitLatencies = append(commitLatencies, payload.CommitLatMs...)
			if payload.CommitWallSec > 0 {
				commitWallSecs = append(commitWallSecs, payload.CommitWallSec)
			}
			for _, cid := range payload.CommitIDs {
				allCommits = append(allCommits, commitRef{RepoID: repoID, CommitID: cid})
			}
		}(idx)
	}
	wg.Wait()
	wallSec := time.Since(waveStart).Seconds()

	persisted, verifyErr := verifyCommitsPersistedNative(ctx, nativeRPC.Backend, seedTok, allCommits)
	res.TotalCommitsPersisted = persisted
	res.LostCommits = max(0, res.ExpectedCommits-persisted)
	res.WallSeconds = Round2(wallSec)
	res.WaveWallCommitsPerSec = ComputeRate(persisted, wallSec)
	res.CommitsPerSec = res.WaveWallCommitsPerSec
	res.CommitOnlyWallSeconds, res.CommitOnlyCommitsPerSec = ComputeCommitOnlyThroughput(persisted, commitWallSecs)
	res.SandboxBootMs = ComputeStats(bootSamples)
	res.WorkspaceInitMs = ComputeStats(initSamples)
	res.TotalReadyMs = ComputeStats(readySamples)
	res.CommitLatencyMs = ComputeStats(commitLatencies)
	res.VerifiedViaServer = verifyErr == nil && persisted == len(allCommits)
	if verifyErr != nil && firstErr == "" {
		firstErr = verifyErr.Error()
	}
	res.Error = firstErr
	res.Passed = res.Succeeded == n && res.Failed == 0 && res.VerifiedViaServer &&
		res.TotalCommitsPersisted == res.ExpectedCommits && res.LostCommits == 0
	return res
}

type gqlPostReconcileVerifier func(ctx context.Context, sharedRepo string, expectedMinOps int) (postHeads int, lostOps int, err error)

func makeSpannerPostReconcileVerifier(spanCLI *spanner_cli.Client, graphName string) gqlPostReconcileVerifier {
	return func(ctx context.Context, sharedRepo string, expectedMinOps int) (int, int, error) {
		if spanCLI == nil {
			return 0, expectedMinOps, fmt.Errorf("spanner CLI client unavailable for post-reconcile GQL check")
		}
		rkHex := ComputeRepoKeyHex(sharedRepo)
		headQ := fmt.Sprintf(
			"GRAPH %s MATCH (r:Repo)-[:HAS_OP_HEAD]->(h:Operation) WHERE r.repo_key = FROM_HEX(%s) RETURN DISTINCT TO_HEX(h.op_id) AS op_id",
			graphName, spanner_cli.EscapeSQLStringLiteral(rkHex),
		)
		hRes, hErr := spanCLI.ExecuteGQL(ctx, headQ)
		if hErr != nil {
			return 0, 0, fmt.Errorf("GQL HAS_OP_HEAD query failed: %w", hErr)
		}
		opDagQ := fmt.Sprintf(
			"GRAPH %s MATCH (r:Repo)-[:HAS_OP_HEAD]->(h:Operation)-[:OP_PARENT_OF]->{0,64}(op:Operation) WHERE r.repo_key = FROM_HEX(%s) RETURN DISTINCT TO_HEX(op.op_id) AS op_id",
			graphName, spanner_cli.EscapeSQLStringLiteral(rkHex),
		)
		opRes, opErr := spanCLI.ExecuteGQL(ctx, opDagQ)
		if opErr != nil {
			return len(hRes.Rows), 0, fmt.Errorf("GQL OP_PARENT_OF query failed: %w", opErr)
		}
		lost := 0
		if len(opRes.Rows) < expectedMinOps {
			lost = expectedMinOps - len(opRes.Rows)
		}
		return len(hRes.Rows), lost, nil
	}
}

func runReconcileOpHeadsWave(
	ctx context.Context,
	cfg config.Config,
	nativeRPC *NativeGRPCClients,
	seedTok string,
	gqlVerify gqlPostReconcileVerifier,
) ReconcileOpHeadsResult {
	writers := cfg.Concurrency
	if writers < 2 {
		writers = 2
	}
	res := ReconcileOpHeadsResult{
		Concurrency:      writers,
		Rounds:           cfg.ReconcileRounds,
		SharedRepoPrefix: fmt.Sprintf("%s-sgrec-%s", cfg.DemoProject, cfg.RunID),
	}
	if nativeRPC == nil || nativeRPC.Backend == nil || nativeRPC.OpStore == nil || nativeRPC.StoreExt == nil {
		res.Error = "native gRPC clients unavailable for ReconcileOpHeads benchmark"
		return res
	}
	baseCommitBytes, err := hex.DecodeString(strings.TrimSpace(cfg.DemoBaseCommit))
	if err != nil || len(baseCommitBytes) == 0 {
		res.Error = fmt.Sprintf("invalid DemoBaseCommit hex %q: %v", cfg.DemoBaseCommit, err)
		return res
	}

	authCtx := withBearerAuth(ctx, seedTok)
	rootOpID := make([]byte, 16)
	var (
		latencies    []float64
		allCommitted []commitRef
		firstErr     string
	)
	postHeadsAllSingle := true
	lastPostHeads := 0
	gqlHeadsAllSingle := true
	lastGQLHeads := 0

	for round := 1; round <= cfg.ReconcileRounds; round++ {
		sharedRepo := fmt.Sprintf("%s-r%d", res.SharedRepoPrefix, round)
		if _, err := nativeRPC.StoreExt.EnsureRepository(authCtx, &jjserverv1.EnsureRepositoryRequest{
			ProjectId: cfg.DemoProject,
			RepoId:    sharedRepo,
		}); err != nil {
			if firstErr == "" {
				firstErr = fmt.Sprintf("EnsureRepository(%s) r%d: %v", sharedRepo, round, err)
			}
			continue
		}

		baseCommitResp, err := nativeRPC.Backend.ReadCommit(authCtx, &backendpb.ReadCommitRequest{
			RepoId:   sharedRepo,
			CommitId: baseCommitBytes,
		})
		if err != nil || baseCommitResp.GetCommit() == nil || len(baseCommitResp.GetCommit().GetRootTreeId()) == 0 {
			if firstErr == "" {
				firstErr = fmt.Sprintf("ReadCommit(base=%s) r%d: %v", shortOID(cfg.DemoBaseCommit), round, err)
			}
			continue
		}
		baseRootTrees := baseCommitResp.GetCommit().GetRootTreeId()

		nowMs := time.Now().UTC().UnixMilli()
		baseViewResp, err := nativeRPC.OpStore.WriteView(authCtx, &opstorepb.WriteViewRequest{
			RepoId: sharedRepo,
			View:   &opstorepb.View{HeadIds: [][]byte{baseCommitBytes}},
		})
		if err != nil || len(baseViewResp.GetViewId()) == 0 {
			if firstErr == "" {
				firstErr = fmt.Sprintf("WriteView(base) r%d: %v", round, err)
			}
			continue
		}
		baseOpResp, err := nativeRPC.OpStore.WriteOperation(authCtx, &opstorepb.WriteOperationRequest{
			RepoId: sharedRepo,
			Operation: &opstorepb.Operation{
				ViewId:  baseViewResp.GetViewId(),
				Parents: [][]byte{rootOpID},
				Metadata: &opstorepb.OperationMetadata{
					StartTimeMillis: nowMs,
					EndTimeMillis:   nowMs,
					Description:     fmt.Sprintf("sg reconcile base r%d", round),
					Hostname:        "spanner-graph-e2e",
					Username:        "sge2e-reconcile",
				},
			},
		})
		if err != nil || len(baseOpResp.GetOperationId()) == 0 {
			if firstErr == "" {
				firstErr = fmt.Sprintf("WriteOperation(base) r%d: %v", round, err)
			}
			continue
		}
		baseOpID := baseOpResp.GetOperationId()
		if _, err := nativeRPC.OpStore.UpdateOpHeads(authCtx, &opstorepb.UpdateOpHeadsRequest{
			RepoId:       sharedRepo,
			OldOpHeadIds: [][]byte{rootOpID},
			NewOpHeadId:  baseOpID,
		}); err != nil {
			if firstErr == "" {
				firstErr = fmt.Sprintf("UpdateOpHeads(base) r%d: %v", round, err)
			}
			continue
		}

		// Phase A: concurrently prepare distinct sibling commits, views, and ops parented on baseOpID.
		type preparedSibling struct {
			workerIdx int
			commitHex string
			opID      []byte
		}
		prepared := make([]preparedSibling, 0, writers)
		var prepMu sync.Mutex
		var prepWG sync.WaitGroup
		var roundPrepErr string
		for w := 0; w < writers; w++ {
			prepWG.Add(1)
			go func(workerIdx int) {
				defer prepWG.Done()
				changeID := make([]byte, 16)
				binary.BigEndian.PutUint64(changeID[0:8], uint64(round))
				binary.BigEndian.PutUint64(changeID[8:16], uint64(workerIdx+1))
				ts := &backendpb.Timestamp{MillisSinceEpoch: nowMs + int64(workerIdx), TzOffset: 0}
				sig := &backendpb.Signature{
					Name:      "sge2e-reconcile",
					Email:     fmt.Sprintf("sge2e-w%02d@jj-server.local", workerIdx),
					Timestamp: ts,
				}
				cResp, cErr := nativeRPC.Backend.WriteCommit(authCtx, &backendpb.WriteCommitRequest{
					RepoId: sharedRepo,
					Commit: &backendpb.Commit{
						ChangeId:        changeID,
						ParentCommitIds: [][]byte{baseCommitBytes},
						RootTreeId:      baseRootTrees,
						Description:     fmt.Sprintf("sg reconcile r%d w%02d (%s)", round, workerIdx, cfg.RunID),
						Author:          sig,
						Committer:       sig,
					},
				})
				if cErr != nil || len(cResp.GetCommitId()) == 0 {
					prepMu.Lock()
					if roundPrepErr == "" {
						roundPrepErr = fmt.Sprintf("WriteCommit r%d w%02d: %v", round, workerIdx, cErr)
					}
					prepMu.Unlock()
					return
				}
				sibCommitID := cResp.GetCommitId()
				wsName := fmt.Sprintf("sgrec-r%d-w%02d", round, workerIdx)
				vResp, vErr := nativeRPC.OpStore.WriteView(authCtx, &opstorepb.WriteViewRequest{
					RepoId: sharedRepo,
					View: &opstorepb.View{
						HeadIds:     [][]byte{sibCommitID},
						WcCommitIds: map[string][]byte{wsName: sibCommitID},
					},
				})
				if vErr != nil || len(vResp.GetViewId()) == 0 {
					prepMu.Lock()
					if roundPrepErr == "" {
						roundPrepErr = fmt.Sprintf("WriteView r%d w%02d: %v", round, workerIdx, vErr)
					}
					prepMu.Unlock()
					return
				}
				oResp, oErr := nativeRPC.OpStore.WriteOperation(authCtx, &opstorepb.WriteOperationRequest{
					RepoId: sharedRepo,
					Operation: &opstorepb.Operation{
						ViewId:  vResp.GetViewId(),
						Parents: [][]byte{baseOpID},
						Metadata: &opstorepb.OperationMetadata{
							StartTimeMillis: nowMs + int64(workerIdx),
							EndTimeMillis:   nowMs + int64(workerIdx),
							Description:     fmt.Sprintf("sg sibling op r%d w%02d", round, workerIdx),
							WorkspaceName:   &wsName,
							Hostname:        "spanner-graph-e2e",
							Username:        "sge2e-reconcile",
						},
					},
				})
				if oErr != nil || len(oResp.GetOperationId()) == 0 {
					prepMu.Lock()
					if roundPrepErr == "" {
						roundPrepErr = fmt.Sprintf("WriteOperation r%d w%02d: %v", round, workerIdx, oErr)
					}
					prepMu.Unlock()
					return
				}
				prepMu.Lock()
				prepared = append(prepared, preparedSibling{
					workerIdx: workerIdx,
					commitHex: hex.EncodeToString(sibCommitID),
					opID:      oResp.GetOperationId(),
				})
				prepMu.Unlock()
			}(w)
		}
		prepWG.Wait()
		if roundPrepErr != "" || len(prepared) != writers {
			if firstErr == "" {
				if roundPrepErr != "" {
					firstErr = roundPrepErr
				} else {
					firstErr = fmt.Sprintf("reconcile r%d prepared %d/%d sibling ops", round, len(prepared), writers)
				}
			}
			continue
		}

		// Phase B: release all writers concurrently to publish divergent sibling op heads.
		startCh := make(chan struct{})
		var pubMu sync.Mutex
		var pubWG sync.WaitGroup
		var roundPubErr string
		roundExpected := make(map[string]bool, len(prepared))
		for _, sib := range prepared {
			roundExpected[sib.commitHex] = true
			allCommitted = append(allCommitted, commitRef{RepoID: sharedRepo, CommitID: sib.commitHex})
			pubWG.Add(1)
			go func(s preparedSibling) {
				defer pubWG.Done()
				<-startCh
				if _, uErr := nativeRPC.OpStore.UpdateOpHeads(authCtx, &opstorepb.UpdateOpHeadsRequest{
					RepoId:       sharedRepo,
					OldOpHeadIds: [][]byte{baseOpID},
					NewOpHeadId:  s.opID,
				}); uErr != nil {
					pubMu.Lock()
					if roundPubErr == "" {
						roundPubErr = fmt.Sprintf("UpdateOpHeads r%d w%02d: %v", round, s.workerIdx, uErr)
					}
					pubMu.Unlock()
				}
			}(sib)
		}
		close(startCh)
		pubWG.Wait()
		if roundPubErr != "" {
			if firstErr == "" {
				firstErr = roundPubErr
			}
			continue
		}

		// Fail-closed GetOpHeads before reconciliation: MUST observe > 1 head.
		preHeads, _, preErr := countOpHeadsNative(ctx, nativeRPC.OpStore, seedTok, sharedRepo)
		if preErr != nil {
			if firstErr == "" {
				firstErr = fmt.Sprintf("GetOpHeads(pre) r%d: %v", round, preErr)
			}
			continue
		}
		if preHeads > res.PreReconcileMaxHeads {
			res.PreReconcileMaxHeads = preHeads
		}
		if preHeads <= 1 {
			if firstErr == "" {
				firstErr = fmt.Sprintf("reconcile r%d did not produce divergent op heads (pre_heads=%d)", round, preHeads)
			}
			continue
		}

		// Time native Go gRPC StoreExt/ReconcileOpHeads.
		t0 := time.Now()
		recResp, recErr := nativeRPC.StoreExt.ReconcileOpHeads(authCtx, &jjserverv1.ReconcileOpHeadsRequest{
			ProjectId: cfg.DemoProject,
			RepoId:    sharedRepo,
		})
		dtMs := Round2(float64(time.Since(t0).Microseconds()) / 1000.0)
		if recErr != nil {
			if firstErr == "" {
				firstErr = fmt.Sprintf("ReconcileOpHeads r%d: %v", round, recErr)
			}
			continue
		}
		latencies = append(latencies, dtMs)

		// Never count single-head no-op fast paths (reconciled=false, merged_head_count=1).
		if recResp.GetReconciled() && recResp.GetMergedHeadCount() >= 2 {
			res.ReconciledRounds++
			res.MergedHeadCount += int(recResp.GetMergedHeadCount())
		} else if firstErr == "" {
			firstErr = fmt.Sprintf("ReconcileOpHeads r%d returned no-op (reconciled=%v, merged_head_count=%d)",
				round, recResp.GetReconciled(), recResp.GetMergedHeadCount())
		}

		postHeads, postHeadIDs, postErr := countOpHeadsNative(ctx, nativeRPC.OpStore, seedTok, sharedRepo)
		if postErr != nil {
			postHeadsAllSingle = false
			lastPostHeads = 0
			if firstErr == "" {
				firstErr = fmt.Sprintf("GetOpHeads(post) r%d: %v", round, postErr)
			}
			continue
		}
		lastPostHeads = postHeads
		if postHeads != 1 {
			postHeadsAllSingle = false
			if firstErr == "" {
				firstErr = fmt.Sprintf("reconcile r%d left %d op heads (want 1)", round, postHeads)
			}
			continue
		}

		// Verify reconciled winning op view retains every sibling commit from this round.
		winningOpID := recResp.GetOpHeadId()
		if len(winningOpID) == 0 && len(postHeadIDs) == 1 {
			winningOpID = postHeadIDs[0]
		}
		opResp, opErr := nativeRPC.OpStore.ReadOperation(authCtx, &opstorepb.ReadOperationRequest{
			RepoId:      sharedRepo,
			OperationId: winningOpID,
		})
		if opErr != nil || opResp.GetOperation() == nil || len(opResp.GetOperation().GetViewId()) == 0 {
			if firstErr == "" {
				firstErr = fmt.Sprintf("ReadOperation(post) r%d: %v", round, opErr)
			}
			continue
		}
		viewResp, viewErr := nativeRPC.OpStore.ReadView(authCtx, &opstorepb.ReadViewRequest{
			RepoId: sharedRepo,
			ViewId: opResp.GetOperation().GetViewId(),
		})
		if viewErr != nil || viewResp.GetView() == nil {
			if firstErr == "" {
				firstErr = fmt.Sprintf("ReadView(post) r%d: %v", round, viewErr)
			}
			continue
		}
		mergedHeads := make(map[string]bool, len(viewResp.GetView().GetHeadIds()))
		for _, hid := range viewResp.GetView().GetHeadIds() {
			mergedHeads[strings.ToLower(hex.EncodeToString(hid))] = true
		}
		for expHex := range roundExpected {
			if !mergedHeads[strings.ToLower(expHex)] {
				if firstErr == "" {
					firstErr = fmt.Sprintf("reconcile r%d reconciled view dropped sibling commit %s", round, shortOID(expHex))
				}
				break
			}
		}

		// Fail-closed live GQL HAS_OP_HEAD + OP_PARENT_OF verification.
		if gqlVerify != nil {
			gHeads, gLost, gErr := gqlVerify(ctx, sharedRepo, writers)
			if gErr != nil {
				gqlHeadsAllSingle = false
				lastGQLHeads = 0
				if firstErr == "" {
					firstErr = fmt.Sprintf("post-reconcile GQL check r%d: %v", round, gErr)
				}
			} else {
				lastGQLHeads = gHeads
				if gHeads != 1 {
					gqlHeadsAllSingle = false
					if firstErr == "" {
						firstErr = fmt.Sprintf("GQL HAS_OP_HEAD r%d returned %d heads (want 1)", round, gHeads)
					}
				}
				res.LostOps += gLost
			}
		}
	}

	if postHeadsAllSingle && cfg.ReconcileRounds > 0 && lastPostHeads == 1 {
		res.PostReconcileHeads = 1
	} else {
		res.PostReconcileHeads = lastPostHeads
	}
	if gqlVerify == nil {
		res.GQLPostOpHeadCount = res.PostReconcileHeads
	} else if gqlHeadsAllSingle && cfg.ReconcileRounds > 0 && lastGQLHeads == 1 {
		res.GQLPostOpHeadCount = 1
	} else {
		res.GQLPostOpHeadCount = lastGQLHeads
	}

	res.ExpectedCommits = writers * cfg.ReconcileRounds
	reachable, verifyErr := verifyCommitsPersistedNative(ctx, nativeRPC.Backend, seedTok, allCommitted)
	res.ReachableCommits = reachable
	res.LostCommits = max(0, res.ExpectedCommits-reachable)
	res.LatencyMs = ComputeStats(latencies)
	if verifyErr != nil && firstErr == "" {
		firstErr = verifyErr.Error()
	}
	res.Error = firstErr
	res.Passed = res.PreReconcileMaxHeads > 1 &&
		res.ReconciledRounds == cfg.ReconcileRounds &&
		len(latencies) == cfg.ReconcileRounds &&
		res.PostReconcileHeads == 1 &&
		res.GQLPostOpHeadCount == 1 &&
		res.LostCommits == 0 &&
		res.LostOps == 0 &&
		res.ReachableCommits == res.ExpectedCommits &&
		firstErr == ""
	return res
}

func runProbe5LargeBlobAndParity(
	ctx context.Context,
	cfg config.Config,
	launcher *K8sSandboxLauncher,
	srvRPC, adminRPC *GRPCClient,
	nativeRPC *NativeGRPCClients,
	seedTok, workDir string,
) LargeBlobAndParityResult {
	res := LargeBlobAndParityResult{}

	res.JJLite = runLargeBlobForFlavor(ctx, cfg, launcher, srvRPC, seedTok, workDir, "jj-lite", "fuse")
	res.JJ = runLargeBlobForFlavor(ctx, cfg, launcher, srvRPC, seedTok, workDir, "jj", "direct")
	if !res.JJLite.Passed {
		res.Reasons = append(res.Reasons, "jj-lite 24MB blob: "+res.JJLite.Error)
	}
	if !res.JJ.Passed {
		res.Reasons = append(res.Reasons, "jj 24MB blob: "+res.JJ.Error)
	}
	if res.JJLite.SHA256 != "" && res.JJ.SHA256 != "" && !strings.EqualFold(res.JJLite.SHA256, res.JJ.SHA256) {
		res.Reasons = append(res.Reasons, fmt.Sprintf("24MB blob SHA-256 mismatch: jj-lite=%s jj=%s", res.JJLite.SHA256, res.JJ.SHA256))
	}

	// Real server-readback SHA-1 and SHA-256 Git OID parity between jj-lite and jj.
	res.OIDParity = runOIDParityProbe(ctx, cfg, launcher, adminRPC, nativeRPC, seedTok)
	if !res.OIDParity.Passed {
		res.Reasons = append(res.Reasons, "oid_parity: "+res.OIDParity.Detail)
	}

	res.Passed = len(res.Reasons) == 0 && res.JJLite.Passed && res.JJ.Passed && res.OIDParity.Passed
	return res
}

func runLargeBlobForFlavor(
	ctx context.Context,
	cfg config.Config,
	launcher *K8sSandboxLauncher,
	srvRPC *GRPCClient,
	seedTok, workDir, flavor, mountMode string,
) LargeBlobFlavorResult {
	res := LargeBlobFlavorResult{
		ClientFlavor:  flavor,
		ProjectID:     cfg.LinuxProject,
		RepoID:        cfg.LinuxRepo,
		CommitID:      cfg.LinuxCommit,
		TreeID:        cfg.LinuxTree,
		BlobPath:      cfg.LargeBlobPath,
		ExpectedBytes: cfg.LargeBlobExpectedSize,
	}

	serverBefore, err := SampleServerVmRSSMiB(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace)
	if err != nil {
		res.Error = "sampling pre-read server VmRSS: " + err.Error()
		return res
	}
	statzBefore, _ := SampleStatzTotals(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, cfg.LinuxProject, workDir)

	tag := strings.ReplaceAll(flavor, "-", "")
	podName := fmt.Sprintf("sg-%s-%s-blob", tag, cfg.RunID)
	blobRepo := fmt.Sprintf("%s-%s", cfg.LinuxRepo, podName)

	if flavor == "jj" {
		if wsOut, _, wsErr := srvRPC.Call(ctx, seedTok, "jjserver.v1.Workspaces/OpenWorkspace", map[string]any{
			"project_id":     cfg.LinuxProject,
			"repo_id":        blobRepo,
			"name":           "seed-idx",
			"base_commit_id": cfg.LinuxCommit,
		}); wsErr == nil {
			var openResp struct {
				WorkspaceID string `json:"workspaceId"`
			}
			if json.Unmarshal([]byte(wsOut), &openResp) == nil && openResp.WorkspaceID != "" {
				defer func(id string) {
					_, _, _ = srvRPC.Call(ctx, seedTok, "jjserver.v1.Workspaces/CloseWorkspace", map[string]any{"workspace_id": id})
				}(openResp.WorkspaceID)
			}
		}
	}

	outcome := launcher.Run(ctx, K8sSandboxRequest{
		Name:             podName,
		Image:            cfg.AgentImageForFlavor(flavor),
		Script:           buildLargeBlobReadScript(flavor, cfg),
		MountCacheSocket: false, // True cold blob read without node cache socket.
		Env: map[string]string{
			"JJ_SERVER_URL":         fmt.Sprintf("http://jj-server.%s.svc.cluster.local:50051", cfg.SystemNamespace),
			"JJ_SERVER_PROJECT":     cfg.LinuxProject,
			"JJ_SERVER_REPO":        blobRepo,
			"JJ_SERVER_CLIENT_MODE": flavor,
			"JJ_SERVER_MOUNT_MODE":  mountMode,
		},
		Timeout: 4 * time.Minute,
	})

	serverAfter, errAfter := SampleServerVmRSSMiB(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace)
	statzAfter, _ := SampleStatzTotals(ctx, cfg.KubectlBin, cfg.ClusterContext, cfg.SystemNamespace, cfg.LinuxProject, workDir)
	res.ServerVmRSSBeforeMiB = serverBefore
	if errAfter == nil {
		res.ServerVmRSSAfterMiB = serverAfter
		res.ServerVmRSSDeltaMiB = Round2(serverAfter - serverBefore)
	}
	res.StatzBlobBytesDelta = statzAfter.BlobBytesServedTotal - statzBefore.BlobBytesServedTotal

	if outcome.Err != nil {
		res.Error = fmt.Sprintf("%v (tail=%q)", outcome.Err, shortTail(outcome.CombinedOutput, 240))
		return res
	}
	var parsed struct {
		ActualBytes       int64   `json:"actual_bytes"`
		SHA256            string  `json:"sha256"`
		ColdReadLatencyMs float64 `json:"cold_read_latency_ms"`
		AgentRSSBeforeKB  int64   `json:"agent_rss_before_kb"`
		AgentRSSAfterKB   int64   `json:"agent_rss_after_kb"`
	}
	if err := extractDelimitedJSON(outcome.CombinedOutput, "===SGE2E_JSON_BEGIN===", "===SGE2E_JSON_END===", &parsed); err != nil {
		res.Error = "parsing large-blob JSON: " + err.Error()
		return res
	}
	res.ActualBytes = parsed.ActualBytes
	res.SHA256 = parsed.SHA256
	res.ColdReadLatencyMs = Round2(parsed.ColdReadLatencyMs)
	res.AgentVmRSSBeforeMiB = KBToMiB(parsed.AgentRSSBeforeKB)
	res.AgentVmRSSAfterMiB = KBToMiB(parsed.AgentRSSAfterKB)
	res.AgentVmRSSDeltaMiB = Round2(res.AgentVmRSSAfterMiB - res.AgentVmRSSBeforeMiB)

	shaOK := cfg.LargeBlobExpectedSHA == "" || strings.EqualFold(res.SHA256, cfg.LargeBlobExpectedSHA)
	res.Passed = res.ActualBytes == res.ExpectedBytes && res.SHA256 != "" && shaOK && res.ColdReadLatencyMs > 0
	if !res.Passed && res.Error == "" {
		res.Error = fmt.Sprintf("bytes=%d (want %d) sha=%s", res.ActualBytes, res.ExpectedBytes, shortOID(res.SHA256))
	}
	return res
}

func runOIDParityProbe(
	ctx context.Context,
	cfg config.Config,
	launcher *K8sSandboxLauncher,
	adminRPC *GRPCClient,
	nativeRPC *NativeGRPCClients,
	seedTok string,
) OIDParityResult {
	sha1Marker := fmt.Sprintf("# spanner-graph-sha1-parity %s\n", cfg.RunID)
	sha256Project := fmt.Sprintf("sg-sha256-%s", cfg.RunID)
	_, _, _ = adminRPC.Call(ctx, seedTok, "jjserver.v1.Admin/RegisterProject", map[string]any{
		"project_id":    sha256Project,
		"object_format": "OBJECT_FORMAT_SHA256",
	})
	sha256Marker := fmt.Sprintf("# spanner-graph-sha256-parity %s\n", cfg.RunID)

	type paritySide struct {
		sha1Blob   string
		sha1Tree   string
		sha256Blob string
		sha256Tree string
		err        string
	}
	runSide := func(flavor, mountMode string) paritySide {
		var side paritySide
		tag := strings.ReplaceAll(flavor, "-", "")
		// SHA-1 deterministic edit on demo-workload; read back committed blob bytes from jj-server.
		pod1 := fmt.Sprintf("sg-%s-%s-p1", tag, cfg.RunID)
		repo1 := fmt.Sprintf("%s-%s", cfg.DemoProject, pod1)
		out1 := launcher.Run(ctx, K8sSandboxRequest{
			Name:   pod1,
			Image:  cfg.AgentImageForFlavor(flavor),
			Script: buildParityCommitScript(flavor, mountMode, "sha1", sha1Marker),
			Env: map[string]string{
				"JJ_SERVER_URL":         fmt.Sprintf("http://jj-server.%s.svc.cluster.local:50051", cfg.SystemNamespace),
				"JJ_SERVER_PROJECT":     cfg.DemoProject,
				"JJ_SERVER_REPO":        repo1,
				"JJ_SERVER_BASE":        cfg.DemoBaseCommit,
				"JJ_SERVER_CLIENT_MODE": flavor,
				"JJ_SERVER_MOUNT_MODE":  mountMode,
			},
			Timeout: 3 * time.Minute,
		})
		if out1.Err != nil {
			side.err = fmt.Sprintf("%s sha1: %v", flavor, out1.Err)
			return side
		}
		var p1 struct {
			CommitOID string `json:"commit_oid"`
			RelPath   string `json:"rel_path"`
		}
		if err := extractDelimitedJSON(out1.CombinedOutput, "===SGE2E_JSON_BEGIN===", "===SGE2E_JSON_END===", &p1); err != nil {
			side.err = fmt.Sprintf("%s sha1 JSON: %v", flavor, err)
			return side
		}
		relPath1 := strings.TrimSpace(p1.RelPath)
		if relPath1 == "" {
			relPath1 = "shop/core/core.py"
		}
		tree1, blob1, _, bErr1 := readCommittedBlobFromServer(
			ctx, nativeRPC, seedTok, cfg.DemoProject, repo1, p1.CommitOID, relPath1, false,
		)
		if bErr1 != nil {
			side.err = fmt.Sprintf("%s sha1 server readback: %v", flavor, bErr1)
			return side
		}
		side.sha1Tree = tree1
		side.sha1Blob = blob1

		// SHA-256 deterministic edit on isolated SHA-256 project; read back committed blob bytes from jj-server.
		pod256 := fmt.Sprintf("sg-%s-%s-p256", tag, cfg.RunID)
		repo256 := fmt.Sprintf("%s-%s", sha256Project, pod256)
		out256 := launcher.Run(ctx, K8sSandboxRequest{
			Name:   pod256,
			Image:  cfg.AgentImageForFlavor(flavor),
			Script: buildParityCommitScript(flavor, mountMode, "sha256", sha256Marker),
			Env: map[string]string{
				"JJ_SERVER_URL":         fmt.Sprintf("http://jj-server.%s.svc.cluster.local:50051", cfg.SystemNamespace),
				"JJ_SERVER_PROJECT":     sha256Project,
				"JJ_SERVER_REPO":        repo256,
				"JJ_SERVER_CLIENT_MODE": flavor,
				"JJ_SERVER_MOUNT_MODE":  mountMode,
			},
			Timeout: 3 * time.Minute,
		})
		if out256.Err != nil {
			side.err = fmt.Sprintf("%s sha256: %v", flavor, out256.Err)
			return side
		}
		var p256 struct {
			CommitOID string `json:"commit_oid"`
			RelPath   string `json:"rel_path"`
		}
		if err := extractDelimitedJSON(out256.CombinedOutput, "===SGE2E_JSON_BEGIN===", "===SGE2E_JSON_END===", &p256); err != nil {
			side.err = fmt.Sprintf("%s sha256 JSON: %v", flavor, err)
			return side
		}
		relPath256 := strings.TrimSpace(p256.RelPath)
		if relPath256 == "" {
			relPath256 = "parity.py"
		}
		tree256, blob256, _, bErr256 := readCommittedBlobFromServer(
			ctx, nativeRPC, seedTok, sha256Project, repo256, p256.CommitOID, relPath256, true,
		)
		if bErr256 != nil {
			side.err = fmt.Sprintf("%s sha256 server readback: %v", flavor, bErr256)
			return side
		}
		side.sha256Tree = tree256
		side.sha256Blob = blob256
		return side
	}

	lite := runSide("jj-lite", "fuse")
	jjSide := runSide("jj", "direct")
	res := OIDParityResult{
		SHA1JJLiteBlobOID: lite.sha1Blob,
		SHA1JJBlobOID:     jjSide.sha1Blob,
		SHA1JJLiteTreeOID: lite.sha1Tree,
		SHA1JJTreeOID:     jjSide.sha1Tree,
		SHA256JJLiteBlob:  lite.sha256Blob,
		SHA256JJBlob:      jjSide.sha256Blob,
		SHA256JJLiteTree:  lite.sha256Tree,
		SHA256JJTree:      jjSide.sha256Tree,
	}
	if lite.err != "" || jjSide.err != "" {
		res.Detail = strings.TrimSpace(lite.err + " " + jjSide.err)
		return res
	}
	res.SHA1Checked = lite.sha1Blob != "" && jjSide.sha1Blob != "" && lite.sha1Tree != "" && jjSide.sha1Tree != ""
	res.SHA1BlobMatch = res.SHA1Checked && strings.EqualFold(lite.sha1Blob, jjSide.sha1Blob)
	res.SHA1TreeMatch = res.SHA1Checked && strings.EqualFold(lite.sha1Tree, jjSide.sha1Tree)
	res.SHA256Checked = lite.sha256Blob != "" && jjSide.sha256Blob != "" && lite.sha256Tree != "" && jjSide.sha256Tree != ""
	res.SHA256BlobMatch = res.SHA256Checked && strings.EqualFold(lite.sha256Blob, jjSide.sha256Blob)
	res.SHA256TreeMatch = res.SHA256Checked && strings.EqualFold(lite.sha256Tree, jjSide.sha256Tree)
	res.Passed = res.SHA1BlobMatch && res.SHA1TreeMatch && res.SHA256BlobMatch && res.SHA256TreeMatch
	if res.Passed {
		res.Detail = fmt.Sprintf("SHA-1 blob=%s tree=%s exact match; SHA-256 blob=%s tree=%s exact match",
			shortOID(lite.sha1Blob), shortOID(lite.sha1Tree), shortOID(lite.sha256Blob), shortOID(lite.sha256Tree))
	} else {
		res.Detail = fmt.Sprintf("mismatch sha1(blob=%v tree=%v) sha256(blob=%v tree=%v)",
			res.SHA1BlobMatch, res.SHA1TreeMatch, res.SHA256BlobMatch, res.SHA256TreeMatch)
	}
	return res
}

func verifyCommitsPersistedNative(ctx context.Context, backend backendpb.BackendServiceClient, token string, refs []commitRef) (int, error) {
	if len(refs) == 0 {
		return 0, nil
	}
	if backend == nil {
		return 0, fmt.Errorf("BackendService client is nil")
	}
	authCtx := withBearerAuth(ctx, token)
	persisted := 0
	var firstErr error
	for _, ref := range refs {
		rawBytes, err := hex.DecodeString(strings.TrimSpace(ref.CommitID))
		if err != nil || len(rawBytes) == 0 {
			if firstErr == nil {
				firstErr = fmt.Errorf("invalid commit hex %q: %v", ref.CommitID, err)
			}
			continue
		}
		_, callErr := backend.ReadCommit(authCtx, &backendpb.ReadCommitRequest{
			RepoId:   ref.RepoID,
			CommitId: rawBytes,
		})
		if callErr != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("ReadCommit(%s, %s): %v", ref.RepoID, shortOID(ref.CommitID), callErr)
			}
			continue
		}
		persisted++
	}
	return persisted, firstErr
}

func countOpHeadsNative(ctx context.Context, opStore opstorepb.OpStoreServiceClient, token, repoID string) (int, [][]byte, error) {
	if opStore == nil {
		return 0, nil, fmt.Errorf("OpStoreService client is nil")
	}
	resp, err := opStore.GetOpHeads(withBearerAuth(ctx, token), &opstorepb.GetOpHeadsRequest{
		RepoId: repoID,
	})
	if err != nil {
		return 0, nil, err
	}
	heads := resp.GetOpHeadIds()
	return len(heads), heads, nil
}

// readCommittedBlobFromServer reads the committed root tree via BackendService/ReadCommit,
// walks relPath via Workspaces/ReadTree, streams the blob bytes via Workspaces/ReadBlob,
// hashes the server-returned bytes, and verifies equality with the tree entry OID.
func readCommittedBlobFromServer(
	ctx context.Context,
	clients *NativeGRPCClients,
	token, projectID, repoID, commitHex, relPath string,
	isSHA256 bool,
) (rootTreeOID, blobOID, contentSHA256 string, err error) {
	if clients == nil || clients.Backend == nil || clients.Workspaces == nil {
		return "", "", "", fmt.Errorf("native gRPC clients unavailable")
	}
	commitBytes, err := hex.DecodeString(strings.TrimSpace(commitHex))
	if err != nil || len(commitBytes) == 0 {
		return "", "", "", fmt.Errorf("invalid commit hex %q: %v", commitHex, err)
	}
	authCtx := withBearerAuth(ctx, token)
	commitResp, err := clients.Backend.ReadCommit(authCtx, &backendpb.ReadCommitRequest{
		RepoId:   repoID,
		CommitId: commitBytes,
	})
	if err != nil {
		return "", "", "", fmt.Errorf("BackendService/ReadCommit(%s, %s): %v", repoID, shortOID(commitHex), err)
	}
	if commitResp.GetCommit() == nil || len(commitResp.GetCommit().GetRootTreeId()) == 0 {
		return "", "", "", fmt.Errorf("commit %s has empty root_tree_id", shortOID(commitHex))
	}
	rootTreeOID = strings.ToLower(hex.EncodeToString(commitResp.GetCommit().GetRootTreeId()[0]))

	parts := strings.Split(strings.Trim(relPath, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		return "", "", "", fmt.Errorf("empty relPath")
	}
	curTreeID := rootTreeOID
	var treeEntryBlobOID string
	for i, part := range parts {
		treeResp, tErr := clients.Workspaces.ReadTree(authCtx, &jjserverv1.ReadTreeRequest{
			ProjectId: projectID,
			TreeId:    curTreeID,
		})
		if tErr != nil {
			return "", "", "", fmt.Errorf("Workspaces/ReadTree(%s, %s): %v", projectID, shortOID(curTreeID), tErr)
		}
		var found *jjserverv1.TreeEntry
		for _, entry := range treeResp.GetEntries() {
			if entry.GetName() == part {
				found = entry
				break
			}
		}
		if found == nil {
			return "", "", "", fmt.Errorf("path component %q not found in tree %s", part, shortOID(curTreeID))
		}
		if i < len(parts)-1 {
			if found.GetKind() != jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_TREE {
				return "", "", "", fmt.Errorf("path component %q is not a tree (kind=%v)", part, found.GetKind())
			}
			curTreeID = strings.ToLower(found.GetObjectId())
		} else {
			if found.GetKind() != jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_FILE &&
				found.GetKind() != jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_EXECUTABLE {
				return "", "", "", fmt.Errorf("path %q is not a file blob (kind=%v)", relPath, found.GetKind())
			}
			treeEntryBlobOID = strings.ToLower(found.GetObjectId())
		}
	}

	stream, err := clients.Workspaces.ReadBlob(authCtx, &jjserverv1.ReadBlobRequest{
		ProjectId: projectID,
		ObjectId:  treeEntryBlobOID,
		Offset:    0,
		Length:    0,
	})
	if err != nil {
		return "", "", "", fmt.Errorf("Workspaces/ReadBlob(%s, %s): %v", projectID, shortOID(treeEntryBlobOID), err)
	}
	var buf bytes.Buffer
	for {
		chunk, rErr := stream.Recv()
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			return "", "", "", fmt.Errorf("Workspaces/ReadBlob(%s, %s) recv: %v", projectID, shortOID(treeEntryBlobOID), rErr)
		}
		buf.Write(chunk.GetChunk())
		if chunk.GetEof() {
			break
		}
	}
	blobBytes := buf.Bytes()
	if isSHA256 {
		blobOID = ComputeGitBlobSHA256Hex(blobBytes)
	} else {
		blobOID = ComputeGitBlobSHA1Hex(blobBytes)
	}
	if !strings.EqualFold(blobOID, treeEntryBlobOID) {
		return "", "", "", fmt.Errorf("server blob bytes hash mismatch for %s: computed %s != tree entry %s",
			relPath, shortOID(blobOID), shortOID(treeEntryBlobOID))
	}
	contentSHA256 = ComputeContentSHA256Hex(blobBytes)
	return rootTreeOID, blobOID, contentSHA256, nil
}

func formatSampleRows(qr spanner_cli.QueryResult, maxRows int) []string {
	limit := min(len(qr.Rows), maxRows)
	out := make([]string, 0, limit)
	for i := 0; i < limit; i++ {
		out = append(out, strings.Join(qr.Rows[i], " | "))
	}
	return out
}

func lowerAll(in []string) []string {
	out := make([]string, len(in))
	for i, s := range in {
		out[i] = strings.ToLower(strings.TrimSpace(s))
	}
	return out
}

func buildClientChainScript(flavor, mountMode string, depth int, marker string) string {
	return fmt.Sprintf(`set -euo pipefail
export SGE2E_FLAVOR=%q
export SGE2E_MOUNT=%q
export SGE2E_DEPTH=%d
export SGE2E_MARKER=%q
WS="/workspace/ws"
mkdir -p "${WS}"

run_chain_inner() {
  python3 - <<'PY'
import json, os, pathlib, re, subprocess

ws = pathlib.Path("/workspace/ws")
depth = int(os.environ["SGE2E_DEPTH"])
marker = os.environ["SGE2E_MARKER"]
init_ms = float(os.environ["SGE2E_INIT_MS"])
hex_re = re.compile(r"\b([0-9a-f]{40}|[0-9a-f]{64})\b")

target = ws / "shop" / "core" / "core.py"
target_rel_path = "shop/core/core.py"
if not target.is_file():
    target = ws / "spanner_graph_chain.py"
    target_rel_path = "spanner_graph_chain.py"
    target.write_text("# spanner-graph-e2e chain root\n", encoding="utf-8")

commit_ids = []
for hop in range(1, depth + 1):
    cur = target.read_bytes()
    updated = cur + f"\n{marker.strip()} hop={hop}\n".encode("utf-8")
    target.write_bytes(updated)
    subprocess.run(["jj", "commit", "-m", f"spanner-graph chain hop {hop}"], cwd=str(ws), check=True, stdout=subprocess.DEVNULL)
    lp = subprocess.run(["jj", "log", "-r", "@-", "--no-graph", "-T", "commit_id"], cwd=str(ws), capture_output=True, text=True, check=True)
    m = hex_re.search(lp.stdout)
    if not m:
        raise RuntimeError(f"missing commit_id on hop {hop}: {lp.stdout!r}")
    commit_ids.append(m.group(1))

print("===SGE2E_JSON_BEGIN===")
print(json.dumps({
    "workspace_init_ms": round(init_ms, 2),
    "commit_ids": commit_ids,
    "target_rel_path": target_rel_path,
}))
print("===SGE2E_JSON_END===")
PY
}

if [[ "${SGE2E_FLAVOR}" == "jj-lite" && "${SGE2E_MOUNT}" == "fuse" ]]; then
  ST="/tmp/jj-vfs-chain"
  mkdir -p "${ST}"
  T0_NS="$(date +%%s%%N)"
  export T0_NS
  vfs_args=(run --mountpoint "${WS}" --server "${JJ_SERVER_URL}" --project "${JJ_SERVER_PROJECT}" --repo "${JJ_SERVER_REPO}" --base-commit "${JJ_SERVER_BASE}" --state-dir "${ST}" --control-socket "${ST}/vfs.sock" --ready-file "${ST}/ready.json")
  if [[ -n "${JJ_SERVER_CACHE_SOCKET:-}" && -S "${JJ_SERVER_CACHE_SOCKET}" ]]; then
    vfs_args+=(--cache-socket "${JJ_SERVER_CACHE_SOCKET}")
  fi
  export -f run_chain_inner
  exec jj-vfs "${vfs_args[@]}" -- bash -lc '
    set -euo pipefail
    stat /workspace/ws/shop/core/core.py >/dev/null 2>&1 || stat /workspace/ws >/dev/null
    T1_NS="$(date +%%s%%N)"
    SGE2E_INIT_MS="$(python3 -c "print(round(max(0, (${T1_NS} - ${T0_NS})) / 1e6, 2))")"
    export SGE2E_INIT_MS
    run_chain_inner
  '
else
  T0_NS="$(date +%%s%%N)"
  init_args=(server init --server "${JJ_SERVER_URL}" --project "${JJ_SERVER_PROJECT}" --repo "${JJ_SERVER_REPO}" --base "${JJ_SERVER_BASE}")
  if [[ -n "${JJ_SERVER_CACHE_SOCKET:-}" && -S "${JJ_SERVER_CACHE_SOCKET}" ]]; then
    init_args+=(--cache-socket "${JJ_SERVER_CACHE_SOCKET}")
  fi
  init_args+=("${WS}")
  jj "${init_args[@]}" >&2
  T1_NS="$(date +%%s%%N)"
  SGE2E_INIT_MS="$(python3 -c "print(round(max(0, (${T1_NS} - ${T0_NS})) / 1e6, 2))")"
  export SGE2E_INIT_MS
  run_chain_inner
fi
`, flavor, mountMode, depth, marker)
}

func buildWaveCommitScript(flavor, mountMode string, workerIdx, commits int) string {
	return fmt.Sprintf(`set -euo pipefail
export WORKER_IDX=%d
export COMMITS_COUNT=%d
export CLIENT_FLAVOR=%q
export MOUNT_MODE=%q
WS="/workspace/ws"
mkdir -p "${WS}"

run_wave_inner() {
  python3 - <<'PY'
import json, os, pathlib, re, subprocess, time

ws = pathlib.Path("/workspace/ws")
w = int(os.environ["WORKER_IDX"])
commits = int(os.environ["COMMITS_COUNT"])
init_ms = float(os.environ["SGE2E_INIT_MS"])
hex_re = re.compile(r"\b([0-9a-f]{40}|[0-9a-f]{64})\b")

target = ws / "shop" / "core" / "core.py"
if not target.is_file():
    target = ws / f"sg_worker_{w:02d}.py"
    target.write_text("# spanner-graph wave init\n", encoding="utf-8")

latencies, commit_ids = [], []
errors = 0
t_commit_start = time.monotonic()
for seq in range(1, commits + 1):
    with open(target, "a", encoding="utf-8") as fh:
        fh.write(f"\n# sg-wave worker={w:02d} seq={seq}\n")
    t0 = time.monotonic()
    cp = subprocess.run(["jj", "commit", "-m", f"sg wave w{w:02d} #{seq}"], cwd=str(ws), capture_output=True, text=True, check=False)
    dt = round((time.monotonic() - t0) * 1000.0, 2)
    if cp.returncode != 0:
        errors += 1
        continue
    lp = subprocess.run(["jj", "log", "-r", "@-", "--no-graph", "-T", "commit_id"], cwd=str(ws), capture_output=True, text=True, check=False)
    m = hex_re.search(lp.stdout) or hex_re.search(cp.stdout + "\n" + cp.stderr)
    if not m:
        errors += 1
        continue
    latencies.append(dt)
    commit_ids.append(m.group(1))

wall_s = round(time.monotonic() - t_commit_start, 3)
print("===SGE2E_JSON_BEGIN===")
print(json.dumps({
    "workspace_init_ms": round(init_ms, 2),
    "commit_latencies_ms": latencies,
    "commit_ids": commit_ids,
    "commit_wall_sec": wall_s,
    "errors": errors,
}))
print("===SGE2E_JSON_END===")
raise SystemExit(0 if errors == 0 and len(commit_ids) == commits else 1)
PY
}

if [[ "${CLIENT_FLAVOR}" == "jj-lite" && "${MOUNT_MODE}" == "fuse" ]]; then
  ST="/tmp/jj-vfs-w${WORKER_IDX}"
  mkdir -p "${ST}"
  T0_NS="$(date +%%s%%N)"
  export T0_NS
  vfs_args=(run --mountpoint "${WS}" --server "${JJ_SERVER_URL}" --project "${JJ_SERVER_PROJECT}" --repo "${JJ_SERVER_REPO}" --base-commit "${JJ_SERVER_BASE}" --state-dir "${ST}" --control-socket "${ST}/vfs.sock" --ready-file "${ST}/ready.json")
  if [[ -n "${JJ_SERVER_CACHE_SOCKET:-}" && -S "${JJ_SERVER_CACHE_SOCKET}" ]]; then
    vfs_args+=(--cache-socket "${JJ_SERVER_CACHE_SOCKET}")
  fi
  export -f run_wave_inner
  exec jj-vfs "${vfs_args[@]}" -- bash -lc '
    set -euo pipefail
    stat /workspace/ws/shop/core/core.py >/dev/null 2>&1 || stat /workspace/ws >/dev/null
    T1_NS="$(date +%%s%%N)"
    SGE2E_INIT_MS="$(python3 -c "print(round(max(0, (${T1_NS} - ${T0_NS})) / 1e6, 2))")"
    export SGE2E_INIT_MS
    run_wave_inner
  '
else
  T0_NS="$(date +%%s%%N)"
  jj server init --server "${JJ_SERVER_URL}" --project "${JJ_SERVER_PROJECT}" --repo "${JJ_SERVER_REPO}" --base "${JJ_SERVER_BASE}" "${WS}" >&2
  T1_NS="$(date +%%s%%N)"
  SGE2E_INIT_MS="$(python3 -c "print(round(max(0, (${T1_NS} - ${T0_NS})) / 1e6, 2))")"
  export SGE2E_INIT_MS
  run_wave_inner
fi
`, workerIdx, commits, flavor, mountMode)
}

func buildLargeBlobReadScript(flavor string, cfg config.Config) string {
	return fmt.Sprintf(`set -euo pipefail
export SGE2E_FLAVOR=%q
export SGE2E_LINUX_COMMIT=%q
export SGE2E_LINUX_TREE=%q
export SGE2E_BLOB_PATH=%q
export SGE2E_WS_TAG=%q

python3 - <<'PY'
import hashlib, json, os, resource, subprocess, time

flavor = os.environ["SGE2E_FLAVOR"]
server = os.environ["JJ_SERVER_URL"]
project = os.environ["JJ_SERVER_PROJECT"]
repo = os.environ["JJ_SERVER_REPO"]
commit = os.environ["SGE2E_LINUX_COMMIT"]
tree = os.environ["SGE2E_LINUX_TREE"]
blob_path = os.environ["SGE2E_BLOB_PATH"]
ws_tag = os.environ["SGE2E_WS_TAG"]

def rss_kb(pid: int) -> int:
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as fh:
            for ln in fh:
                if ln.startswith("VmRSS:"):
                    return int(ln.split()[1])
    except OSError:
        return 0
    return 0

if flavor == "jj-lite":
    mnt, st = "/workspace/linux-mnt", "/tmp/linux-vfs-state"
    sock, ready, out_path = "/tmp/linux-vfs.sock", "/tmp/linux-vfs-ready.json", "/tmp/linux-vfs-res.json"
    os.makedirs(mnt, exist_ok=True)
    os.makedirs(st, exist_ok=True)
    inner = (
        "import hashlib, json, os, sys, time\n"
        "mnt, rel, ready_path, out_path = sys.argv[1:5]\n"
        "def rkb(pid):\n"
        "  try:\n"
        "    for ln in open(f'/proc/{pid}/status'):\n"
        "      if ln.startswith('VmRSS:'): return int(ln.split()[1])\n"
        "  except OSError: return 0\n"
        "  return 0\n"
        "pid = int(json.load(open(ready_path)).get('pid', 0))\n"
        "r0 = rkb(pid); t0 = time.monotonic(); h = hashlib.sha256(); n = 0\n"
        "with open(os.path.join(mnt, rel), 'rb') as f:\n"
        "  while True:\n"
        "    c = f.read(1048576)\n"
        "    if not c: break\n"
        "    n += len(c); h.update(c)\n"
        "dt = (time.monotonic() - t0) * 1000.0; r1 = rkb(pid)\n"
        "open(out_path, 'w').write(json.dumps({'bytes': n, 'sha256': h.hexdigest(), 'ms': dt, 'r0': r0, 'r1': r1}))\n"
    )
    subprocess.run([
        "jj-vfs", "run", "--mountpoint", mnt, "--server", server, "--project", project,
        "--repo", repo, "--workspace-id", f"{repo}/{ws_tag}", "--base-commit", commit,
        "--base-tree", tree, "--state-dir", st, "--control-socket", sock, "--ready-file", ready,
        "--no-flush-on-exit", "--", "python3", "-c", inner, mnt, blob_path, ready, out_path,
    ], check=True, stdout=subprocess.DEVNULL)
    doc = json.load(open(out_path))
    actual_bytes, digest, read_ms, r0, r1 = int(doc["bytes"]), doc["sha256"], float(doc["ms"]), int(doc["r0"]), int(doc["r1"])
else:
    ws = "/workspace/linux-jj"
    os.makedirs(ws, exist_ok=True)
    subprocess.run(["jj", "server", "init", "--server", server, "--project", project, "--repo", repo, "--workspace", ws_tag, "--base", "0" * 40, ws], check=True, stdout=subprocess.DEVNULL)
    subprocess.run(["jj", "-R", ws, "--ignore-working-copy", "log", "-r", "@", "--no-graph", "-T", "commit_id"], check=True, stdout=subprocess.DEVNULL)
    r0 = int(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)
    t0 = time.monotonic()
    p = subprocess.Popen(["jj", "-R", ws, "--ignore-working-copy", "file", "show", "-r", commit, f"root:{blob_path}"], cwd=ws, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    h, actual_bytes, peak = hashlib.sha256(), 0, r0
    assert p.stdout is not None
    while True:
        chunk = p.stdout.read(1048576)
        if not chunk:
            break
        actual_bytes += len(chunk)
        h.update(chunk)
        cur = rss_kb(p.pid)
        if cur > peak:
            peak = cur
    _, err_b = p.communicate()
    read_ms = (time.monotonic() - t0) * 1000.0
    if p.returncode != 0:
        raise RuntimeError(f"jj file show failed ({p.returncode}): {err_b.decode('utf-8', 'replace')}")
    r1 = max(peak, int(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss))
    digest = h.hexdigest()
    subprocess.run(["jj", "-R", ws, "workspace", "forget"], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

print("===SGE2E_JSON_BEGIN===")
print(json.dumps({
    "actual_bytes": actual_bytes,
    "sha256": digest,
    "cold_read_latency_ms": round(read_ms, 2),
    "agent_rss_before_kb": r0,
    "agent_rss_after_kb": r1,
}))
print("===SGE2E_JSON_END===")
PY
`, flavor, cfg.LinuxCommit, cfg.LinuxTree, cfg.LargeBlobPath, fmt.Sprintf("sg-blob-%s-%s", strings.ReplaceAll(flavor, "-", ""), cfg.RunID))
}

func buildParityCommitScript(flavor, mountMode, hashFormat, marker string) string {
	return fmt.Sprintf(`set -euo pipefail
export SGE2E_FLAVOR=%q
export SGE2E_MOUNT=%q
export SGE2E_FORMAT=%q
export SGE2E_MARKER=%q

python3 - <<'PY'
import json, os, pathlib, re, subprocess, sys

flavor = os.environ["SGE2E_FLAVOR"]
mount_mode = os.environ["SGE2E_MOUNT"]
fmt = os.environ["SGE2E_FORMAT"]
marker = os.environ["SGE2E_MARKER"]
server = os.environ["JJ_SERVER_URL"]
project = os.environ["JJ_SERVER_PROJECT"]
repo = os.environ["JJ_SERVER_REPO"]
base = os.environ.get("JJ_SERVER_BASE", "")
hex_len = 64 if fmt == "sha256" else 40
hex_re = re.compile(rf"\b([0-9a-f]{{{hex_len}}})\b")

ws = pathlib.Path(f"/workspace/parity-{fmt}")
ws.mkdir(parents=True, exist_ok=True)
env = dict(os.environ)

def edit_and_commit(ws_dir: pathlib.Path):
    if fmt == "sha1" and (ws_dir / "shop" / "core" / "core.py").is_file():
        target = ws_dir / "shop" / "core" / "core.py"
        rel_path = "shop/core/core.py"
        updated = target.read_bytes() + b"\n" + marker.encode("utf-8")
    else:
        target = ws_dir / "parity.py"
        rel_path = "parity.py"
        updated = (f"# {fmt} parity\n" + marker).encode("utf-8")
    target.write_bytes(updated)
    subprocess.run(["jj", "commit", "-m", f"sg {fmt} parity"], cwd=str(ws_dir), env=env, check=True, stdout=subprocess.DEVNULL)
    lp = subprocess.run(["jj", "log", "-r", "@-", "--no-graph", "-T", "commit_id"], cwd=str(ws_dir), env=env, capture_output=True, text=True, check=True)
    m = hex_re.search(lp.stdout)
    if not m:
        raise RuntimeError(f"missing {fmt} commit_id in {lp.stdout!r}")
    return rel_path, m.group(1)

if flavor == "jj-lite" and mount_mode == "fuse":
    st = f"/tmp/jj-vfs-parity-{fmt}"
    os.makedirs(st, exist_ok=True)
    inner = (
        "import json, os, pathlib, re, subprocess\n"
        f"fmt = {fmt!r}; marker = {marker!r}; ws = pathlib.Path({str(ws)!r}); hex_re = re.compile(r'\\b([0-9a-f]{{{hex_len}}})\\b')\n"
        "if fmt == 'sha1' and (ws / 'shop' / 'core' / 'core.py').is_file():\n"
        "  t = ws / 'shop' / 'core' / 'core.py'; rel_path = 'shop/core/core.py'; u = t.read_bytes() + b'\\n' + marker.encode('utf-8')\n"
        "else:\n"
        "  t = ws / 'parity.py'; rel_path = 'parity.py'; u = (f'# {fmt} parity\\n' + marker).encode('utf-8')\n"
        "t.write_bytes(u)\n"
        "subprocess.run(['jj', 'commit', '-m', f'sg {fmt} parity'], cwd=str(ws), check=True, stdout=subprocess.DEVNULL)\n"
        "lp = subprocess.run(['jj', 'log', '-r', '@-', '--no-graph', '-T', 'commit_id'], cwd=str(ws), capture_output=True, text=True, check=True)\n"
        "m = hex_re.search(lp.stdout)\n"
        "if not m: raise RuntimeError(lp.stdout)\n"
        "print('===SGE2E_JSON_BEGIN===')\n"
        "print(json.dumps({'rel_path': rel_path, 'commit_oid': m.group(1)}))\n"
        "print('===SGE2E_JSON_END===')\n"
    )
    cmd = ["jj-vfs", "run", "--mountpoint", str(ws), "--server", server, "--project", project, "--repo", repo, "--state-dir", st, "--control-socket", f"{st}/vfs.sock", "--ready-file", f"{st}/ready.json"]
    if base:
        cmd += ["--base-commit", base]
    cmd += ["--", "python3", "-c", inner]
    proc = subprocess.run(cmd, env=env, capture_output=True, text=True, check=False)
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    raise SystemExit(proc.returncode)
else:
    init_cmd = ["jj", "server", "init", "--server", server, "--project", project, "--repo", repo]
    if fmt == "sha256":
        init_cmd += ["--format", "sha256"]
    elif base:
        init_cmd += ["--base", base]
    init_cmd.append(str(ws))
    subprocess.run(init_cmd, env=env, check=True, stdout=subprocess.DEVNULL)
    rel_path, commit_oid = edit_and_commit(ws)
    print("===SGE2E_JSON_BEGIN===")
    print(json.dumps({"rel_path": rel_path, "commit_oid": commit_oid}))
    print("===SGE2E_JSON_END===")
PY
`, flavor, mountMode, hashFormat, marker)
}
