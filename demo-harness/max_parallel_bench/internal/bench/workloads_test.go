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
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	backendpb "jjserver.io/jjserver/proto/gen/go/commit_store/backend"
	opstorepb "jjserver.io/jjserver/proto/gen/go/commit_store/op_store"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

type fakeJJServer struct {
	backendpb.UnimplementedBackendServiceServer
	opstorepb.UnimplementedOpStoreServiceServer
	jjserverv1.UnimplementedStoreExtServer

	mu         sync.Mutex
	commits    map[string]*backendpb.Commit
	trees      map[string][]byte
	blobs      map[string][]byte
	symlinks   map[string]string
	opHeads    map[string][][]byte
	viewSeq    int
	opSeq      int
	commitSeq  int
	failCommit string
	failBatch  bool
}

func newFakeJJServer(baseHex string) *fakeJJServer {
	s := &fakeJJServer{
		commits:  make(map[string]*backendpb.Commit),
		trees:    make(map[string][]byte),
		blobs:    make(map[string][]byte),
		symlinks: make(map[string]string),
		opHeads:  make(map[string][][]byte),
	}
	treeBytes, _ := hex.DecodeString("4b825dc642cb6eb9a060e54bf8d69288fbee4904")
	s.commits[baseHex] = &backendpb.Commit{RootTreeId: [][]byte{treeBytes}}
	return s
}

func (s *fakeJJServer) SeedCommit(hexID string, parentHexes []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	treeBytes, _ := hex.DecodeString("4b825dc642cb6eb9a060e54bf8d69288fbee4904")
	parents := make([][]byte, 0, len(parentHexes))
	for _, p := range parentHexes {
		b, _ := hex.DecodeString(p)
		parents = append(parents, b)
	}
	s.commits[hexID] = &backendpb.Commit{
		RootTreeId:      [][]byte{treeBytes},
		ParentCommitIds: parents,
	}
}

func (s *fakeJJServer) EnsureRepository(_ context.Context, _ *jjserverv1.EnsureRepositoryRequest) (*jjserverv1.EnsureRepositoryResponse, error) {
	return &jjserverv1.EnsureRepositoryResponse{ObjectFormat: jjserverv1.ObjectFormat_OBJECT_FORMAT_SHA1}, nil
}

func (s *fakeJJServer) ReadCommit(_ context.Context, req *backendpb.ReadCommitRequest) (*backendpb.ReadCommitResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	h := hex.EncodeToString(req.GetCommitId())
	if s.failCommit != "" && h == s.failCommit {
		return nil, status.Error(codes.NotFound, "commit missing")
	}
	c, ok := s.commits[h]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "commit %s not found", h)
	}
	return &backendpb.ReadCommitResponse{Commit: c}, nil
}

func (s *fakeJJServer) ReadTree(_ context.Context, req *backendpb.ReadTreeRequest) (*backendpb.ReadTreeResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	h := hex.EncodeToString(req.GetTreeId())
	if _, ok := s.trees[h]; !ok {
		return nil, status.Errorf(codes.NotFound, "tree %s not found", h)
	}
	return &backendpb.ReadTreeResponse{TreeId: req.GetTreeId()}, nil
}

func (s *fakeJJServer) BatchWrite(_ context.Context, req *jjserverv1.BatchWriteRequest) (*jjserverv1.BatchWriteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failBatch {
		return nil, status.Error(codes.Internal, "injected batch write failure")
	}
	results := make([]*jjserverv1.BatchWriteResult, 0, len(req.GetItems()))
	for _, it := range req.GetItems() {
		switch v := it.GetItem().(type) {
		case *jjserverv1.BatchWriteItem_File:
			h := hex.EncodeToString(v.File.GetExpectedId())
			s.blobs[h] = append([]byte(nil), v.File.GetRawContent()...)
			results = append(results, &jjserverv1.BatchWriteResult{Result: &jjserverv1.BatchWriteResult_FileId{FileId: v.File.GetExpectedId()}})
		case *jjserverv1.BatchWriteItem_Symlink:
			h := hex.EncodeToString(v.Symlink.GetExpectedId())
			s.symlinks[h] = v.Symlink.GetTarget()
			results = append(results, &jjserverv1.BatchWriteResult{Result: &jjserverv1.BatchWriteResult_SymlinkId{SymlinkId: v.Symlink.GetExpectedId()}})
		case *jjserverv1.BatchWriteItem_Tree:
			h := hex.EncodeToString(v.Tree.GetExpectedId())
			s.trees[h] = append([]byte(nil), v.Tree.GetRawGitTree()...)
			results = append(results, &jjserverv1.BatchWriteResult{Result: &jjserverv1.BatchWriteResult_TreeId{TreeId: v.Tree.GetExpectedId()}})
		case *jjserverv1.BatchWriteItem_Commit:
			h := hex.EncodeToString(v.Commit.GetExpectedId())
			s.commits[h] = &backendpb.Commit{}
			results = append(results, &jjserverv1.BatchWriteResult{Result: &jjserverv1.BatchWriteResult_CommitId{CommitId: v.Commit.GetExpectedId()}})
		}
	}
	return &jjserverv1.BatchWriteResponse{Results: results}, nil
}

func (s *fakeJJServer) WriteCommit(_ context.Context, req *backendpb.WriteCommitRequest) (*backendpb.WriteCommitResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commitSeq++
	sum := sha1.Sum([]byte(fmt.Sprintf("commit-%d-%s", s.commitSeq, req.GetCommit().GetDescription())))
	h := hex.EncodeToString(sum[:])
	s.commits[h] = req.GetCommit()
	return &backendpb.WriteCommitResponse{CommitId: sum[:]}, nil
}

func (s *fakeJJServer) WriteView(_ context.Context, _ *opstorepb.WriteViewRequest) (*opstorepb.WriteViewResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.viewSeq++
	id := []byte(fmt.Sprintf("view-%08d", s.viewSeq))
	return &opstorepb.WriteViewResponse{ViewId: id}, nil
}

func (s *fakeJJServer) WriteOperation(_ context.Context, _ *opstorepb.WriteOperationRequest) (*opstorepb.WriteOperationResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.opSeq++
	id := []byte(fmt.Sprintf("op-%010d", s.opSeq))
	return &opstorepb.WriteOperationResponse{OperationId: id}, nil
}

func (s *fakeJJServer) UpdateOpHeads(_ context.Context, req *opstorepb.UpdateOpHeadsRequest) (*opstorepb.UpdateOpHeadsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	repo := req.GetRepoId()
	oldSet := make(map[string]bool)
	for _, o := range req.GetOldOpHeadIds() {
		oldSet[string(o)] = true
	}
	var kept [][]byte
	for _, h := range s.opHeads[repo] {
		if !oldSet[string(h)] {
			kept = append(kept, h)
		}
	}
	kept = append(kept, req.GetNewOpHeadId())
	s.opHeads[repo] = kept
	return &opstorepb.UpdateOpHeadsResponse{}, nil
}

func (s *fakeJJServer) GetOpHeads(_ context.Context, req *opstorepb.GetOpHeadsRequest) (*opstorepb.GetOpHeadsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &opstorepb.GetOpHeadsResponse{OpHeadIds: s.opHeads[req.GetRepoId()]}, nil
}

func (s *fakeJJServer) ReconcileOpHeads(_ context.Context, req *jjserverv1.ReconcileOpHeadsRequest) (*jjserverv1.ReconcileOpHeadsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	repo := req.GetRepoId()
	n := len(s.opHeads[repo])
	merged := []byte("merged-op-head-01")
	s.opHeads[repo] = [][]byte{merged}
	return &jjserverv1.ReconcileOpHeadsResponse{
		OpHeadId:        merged,
		Reconciled:      n > 1,
		MergedHeadCount: uint32(n),
	}, nil
}

func newFakeCleanK8sClient(t *testing.T) (*K8sClient, func()) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/namespaces/jj-server-system/pods",
			r.URL.Path == "/api/v1/namespaces/jj-server-build/pods":
			_, _ = w.Write([]byte(`{"items":[]}`))
		case strings.HasSuffix(r.URL.Path, "/events"):
			_, _ = w.Write([]byte(`{"items":[{"message":"Started container guest"}]}`))
		default:
			_, _ = w.Write([]byte(`{"items":[]}`))
		}
	}))
	k8s, err := NewK8sClient(K8sClientConfig{BaseURL: srv.URL, HTTPClient: srv.Client()})
	if err != nil {
		srv.Close()
		t.Fatalf("NewK8sClient: %v", err)
	}
	return k8s, srv.Close
}

func startFakeJJClients(t *testing.T, srv *fakeJJServer) (*JJServerClients, func()) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake jj-server: %v", err)
	}
	gs := grpc.NewServer()
	backendpb.RegisterBackendServiceServer(gs, srv)
	opstorepb.RegisterOpStoreServiceServer(gs, srv)
	jjserverv1.RegisterStoreExtServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		gs.Stop()
		t.Fatalf("grpc.NewClient: %v", err)
	}
	clients := &JJServerClients{
		Conn:     conn,
		Backend:  backendpb.NewBackendServiceClient(conn),
		OpStore:  opstorepb.NewOpStoreServiceClient(conn),
		StoreExt: jjserverv1.NewStoreExtClient(conn),
	}
	return clients, func() {
		_ = conn.Close()
		gs.Stop()
	}
}

type fakeWorkerDriver struct {
	mode    string
	client  string
	setupMs float64
	primeMs float64
	runFn   func(ctx context.Context, req WorkerRequest) WorkerOutcome
}

func (d *fakeWorkerDriver) Mode() string                         { return d.mode }
func (d *fakeWorkerDriver) ControlPlaneClient() string           { return d.client }
func (d *fakeWorkerDriver) Prepare(context.Context) error        { return nil }
func (d *fakeWorkerDriver) ControlPlaneSetupMs() float64         { return d.setupMs }
func (d *fakeWorkerDriver) PrimeActorCreateToRunningMs() float64 { return d.primeMs }
func (d *fakeWorkerDriver) Close() error                         { return nil }
func (d *fakeWorkerDriver) Run(ctx context.Context, req WorkerRequest) WorkerOutcome {
	return d.runFn(ctx, req)
}

func writeFakeGitSyncBin(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "fake-git-sync.sh")
	script := `#!/usr/bin/env bash
set -euo pipefail
commit=""
while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --commit) if [[ -z "${commit}" ]]; then commit="$2"; fi; shift 2 ;;
    *) shift ;;
  esac
done
printf '{"project_id":"p","repo_id":"r","commits_synced":40,"objects_synced":120,"bytes_synced":4096,"sync_wall_s":0.5,"sync_commits_per_sec":80.0,"verified_refs":[],"sha1_parity":true,"fsck_ok":true}\n'
`
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatalf("writing fake git-sync: %v", err)
	}
	return bin
}

func TestW1SweepAggregationCeilingAndGitSync(t *testing.T) {
	baseHex := DefaultLinuxEndRef
	jjSrv := newFakeJJServer(baseHex)
	clients, cleanup := startFakeJJClients(t, jjSrv)
	defer cleanup()

	// Mock /statz HTTP server.
	statzCalls := 0
	statzSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		statzCalls++
		if statzCalls%2 == 1 {
			_, _ = w.Write([]byte(`{"logical_commits_total":10,"db_commit_rows_total":20,"rpc_p50_ms":12.5,"rpc_p95_ms":30.2,"all_rpc_p50_ms":2.1,"all_rpc_p95_ms":18.4}`))
			return
		}
		_, _ = w.Write([]byte(`{"logical_commits_total":30,"db_commit_rows_total":60,"rpc_p50_ms":14.2,"rpc_p95_ms":35.8,"all_rpc_p50_ms":2.5,"all_rpc_p95_ms":22.0}`))
	}))
	defer statzSrv.Close()

	// Mock git-server /admin/repos/{repo}/verify endpoint.
	gitSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		want := r.URL.Query().Get("expected_sha")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":            true,
			"sha1":          want,
			"expected_sha1": want,
			"sha1_match":    true,
			"fsck_ok":       true,
			"commit_count":  40,
		})
	}))
	defer gitSrv.Close()

	// Write a sample ingest_summary.json for Step 1.
	ingPath := filepath.Join(t.TempDir(), "ingest_summary.json")
	_ = os.WriteFile(ingPath, []byte(`{"project_id":"linux-max","repo_id":"torvalds-linux","end_commit_oid":"`+baseHex+`","commits_ingested":1509287,"objects_written":1711167,"bytes_written":4660000000,"wall_seconds":290.5,"commits_per_sec":5195.48,"passed":true}`), 0o644)

	drv := &fakeWorkerDriver{
		mode:    TrackSubstrate,
		client:  ControlPlaneDirectGRPC,
		setupMs: 810.5,
		primeMs: 390.2,
		runFn: func(_ context.Context, req WorkerRequest) WorkerOutcome {
			// Enforce jj-server CallerIdentity::Actor ACL (`repo_id.ends_with(actor_name)`).
			if repo := req.Env["JJ_SERVER_REPO"]; !strings.HasSuffix(repo, req.Name) {
				t.Errorf("W1 JJ_SERVER_REPO=%q must end with worker/actor name %q", repo, req.Name)
			}
			// Simulate cluster ceiling at level 8.
			if strings.Contains(req.WaveLabel, "-c8") && req.WorkerIdx >= 6 {
				return WorkerOutcome{
					Name:              req.Name,
					WorkerIdx:         req.WorkerIdx,
					SchedulingFailure: true,
					PolicyKind:        "EgressPolicy",
					PolicyVerified:    true,
					Err:               fmt.Errorf("ResourceExhausted: worker pool saturated"),
				}
			}
			cids := make([]string, 0, 5)
			for i := 0; i < 5; i++ {
				sum := sha1.Sum([]byte(fmt.Sprintf("%s-%d", req.Name, i)))
				h := hex.EncodeToString(sum[:])
				jjSrv.SeedCommit(h, []string{baseHex})
				cids = append(cids, h)
			}
			payload, _ := json.Marshal(WorkerPayload{
				ClientMode:        "jj",
				ClientBin:         "/usr/local/bin/jj-client",
				VFSMounted:        true,
				WorkingCopyType:   ExpectedWorkingCopyType,
				WorkspaceInitMs:   45.0 + float64(req.WorkerIdx),
				CommitLatenciesMs: []float64{20, 22, 25, 24, 21},
				CommitIDs:         cids,
				CommitWallSec:     0.25,
			})
			return WorkerOutcome{
				Name:           req.Name,
				WorkerIdx:      req.WorkerIdx,
				ScheduledNode:  fmt.Sprintf("node-%d", req.WorkerIdx%2),
				BootMs:         950.0,
				ResumeOnlyMs:   380.0,
				ResumeToExecMs: 520.0,
				PolicyKind:     "EgressPolicy",
				PolicyVerified: true,
				CombinedOutput: fmt.Sprintf("entrypoint.sh: client_mode=jj bin=/usr/local/bin/jj-client\n%s\n%s\n%s\n", benchJSONBegin, string(payload), benchJSONEnd),
			}
		},
	}

	gitSync := NewGitSyncClient(GitSyncConfig{
		GitSyncBin:   writeFakeGitSyncBin(t),
		PGDSN:        "postgres://test",
		GitServerURL: gitSrv.URL,
		HTTPClient:   gitSrv.Client(),
	})

	k8s, closeK8s := newFakeCleanK8sClient(t)
	defer closeK8s()

	sweep, verify := RunW1Sweep(context.Background(), W1Config{
		Track:             TrackSubstrate,
		RunID:             "unit01",
		ProjectID:         "linux-max",
		BaseRepoID:        "torvalds-linux",
		BaseCommitID:      baseHex,
		EndRef:            baseHex,
		IngestSummaryPath: ingPath,
		SystemNamespace:   "jj-server-system",
		AgentNamespace:    "jj-server-agents",
		BuildNamespace:    "jj-server-build",
		AdminHTTPURL:      statzSrv.URL,
		Levels:            []int{4, 8, 16},
		CommitsPerWorker:  5,
		ReconcileRounds:   2,
		StopOnCeiling:     true,
		K8s:               k8s,
		Driver:            drv,
		JJClients:         clients,
		GitSync:           gitSync,
		GitRepo:           "torvalds-linux",
	})

	if !sweep.Passed {
		t.Fatalf("expected W1 sweep pass up to ceiling, got err=%q levels=%+v", sweep.Error, sweep.Levels)
	}
	if sweep.Ingest == nil || !sweep.Ingest.Passed || !sweep.Ingest.GitSync.SHA1Parity {
		t.Fatalf("expected W1 ingest + git-sync pass, got %+v", sweep.Ingest)
	}
	if sweep.MaxPassingConcurrency != 4 || sweep.CeilingConcurrency != 8 {
		t.Fatalf("expected max=4 ceiling=8, got max=%d ceiling=%d", sweep.MaxPassingConcurrency, sweep.CeilingConcurrency)
	}
	if len(sweep.Levels) != 2 {
		t.Fatalf("expected StopOnCeiling to stop after level 8 (2 levels), got %d", len(sweep.Levels))
	}
	lvl4 := sweep.Levels[0]
	if lvl4.LostCommits != 0 || lvl4.PersistedCommits != 20 || lvl4.CommitOnlyCommitsPerSec != 80.0 {
		t.Fatalf("unexpected level 4 metrics: %+v", lvl4)
	}
	if !lvl4.Reconcile.Passed || lvl4.Reconcile.PreReconcileMaxHeads <= 1 || lvl4.Reconcile.PostReconcileMaxHeads != 1 {
		t.Fatalf("ReconcileOpHeads gate failed: %+v", lvl4.Reconcile)
	}
	statzSum := ComputeStatzSummary(
		[]PodStatzSnapshot{{Pod: "p0", LogicalCommitsTotal: 10, DBCommitRowsTotal: 20, RPCP50Ms: 12.5, RPCP95Ms: 30.2}},
		[]PodStatzSnapshot{{Pod: "p0", LogicalCommitsTotal: 30, DBCommitRowsTotal: 60, RPCP50Ms: 14.2, RPCP95Ms: 35.8, AllRPCP50Ms: 2.5, AllRPCP95Ms: 22.0}},
	)
	if statzSum.ActionRPCP50MsAvg != 14.2 || statzSum.ActionRPCP95MsMax != 35.8 || statzSum.LogicalCommitsDelta != 20 {
		t.Fatalf("unexpected filtered RPC /statz metrics: %+v", statzSum)
	}
	if !lvl4.GitSync.Passed || !lvl4.GitSync.SHA1Parity || !lvl4.GitSync.FsckOK {
		t.Fatalf("unexpected git-sync result: %+v", lvl4.GitSync)
	}
	if !verify.ZeroKubectlAteInSubstrate {
		t.Fatalf("expected ZeroKubectlAteInSubstrate=true")
	}

	// Verify fail-closed on fsck_skipped=true from git-server /verify.
	skipFsckSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		want := r.URL.Query().Get("expected_sha")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":            false,
			"sha1":          want,
			"expected_sha1": want,
			"sha1_match":    true,
			"fsck_ok":       false,
			"fsck_skipped":  true,
		})
	}))
	defer skipFsckSrv.Close()
	skipClient := NewGitSyncClient(GitSyncConfig{GitServerURL: skipFsckSrv.URL, HTTPClient: skipFsckSrv.Client()})
	if _, err := skipClient.VerifyRef(context.Background(), "torvalds-linux", "refs/heads/main", baseHex); err == nil {
		t.Fatal("expected VerifyRef to fail closed when fsck_skipped=true")
	}

	// Verify fail-closed when a commit is lost (must NOT pass as a graceful capacity ceiling).
	jjSrv.mu.Lock()
	jjSrv.failCommit = "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef"
	jjSrv.mu.Unlock()
	lostDrv := &fakeWorkerDriver{
		mode:   TrackK8s,
		client: ControlPlaneK8sREST,
		runFn: func(_ context.Context, req WorkerRequest) WorkerOutcome {
			payload, _ := json.Marshal(WorkerPayload{
				ClientMode:        "jj",
				ClientBin:         "/usr/local/bin/jj-client",
				VFSMounted:        true,
				WorkingCopyType:   ExpectedWorkingCopyType,
				WorkspaceInitMs:   30.0,
				CommitLatenciesMs: []float64{10},
				CommitIDs:         []string{"deadbeefdeadbeefdeadbeefdeadbeefdeadbeef"},
				CommitWallSec:     0.1,
			})
			return WorkerOutcome{
				Name:           req.Name,
				PolicyKind:     "NetworkPolicy",
				PolicyVerified: true,
				CombinedOutput: fmt.Sprintf("entrypoint.sh: client_mode=jj bin=/usr/local/bin/jj-client\n%s\n%s\n%s\n", benchJSONBegin, string(payload), benchJSONEnd),
			}
		},
	}
	lostSweep, _ := RunW1Sweep(context.Background(), W1Config{
		Track:            TrackK8s,
		RunID:            "lost01",
		ProjectID:        "linux-max",
		BaseRepoID:       "torvalds-linux",
		BaseCommitID:     baseHex,
		SystemNamespace:  "jj-server-system",
		AgentNamespace:   "jj-server-agents",
		BuildNamespace:   "jj-server-build",
		Levels:           []int{2},
		CommitsPerWorker: 1,
		ReconcileRounds:  1,
		StopOnCeiling:    true,
		K8s:              k8s,
		Driver:           lostDrv,
		JJClients:        clients,
		GitSync:          gitSync,
	})
	if lostSweep.Passed || lostSweep.Levels[0].LostCommits == 0 {
		t.Fatalf("expected W1 sweep to fail closed on lost commits, got passed=%v lost=%d", lostSweep.Passed, lostSweep.Levels[0].LostCommits)
	}
}

func TestW2MultiWayOctopusMerge16And32(t *testing.T) {
	baseHex := DefaultLinuxEndRef
	jjSrv := newFakeJJServer(baseHex)
	clients, cleanup := startFakeJJClients(t, jjSrv)
	defer cleanup()

	var (
		mu          sync.Mutex
		branchByArt = make(map[int][]string)
	)

	gitSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		want := r.URL.Query().Get("expected_sha")
		pCount := 16
		if strings.Contains(r.URL.Query().Get("ref"), "32") {
			pCount = 32
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":            true,
			"sha1":          want,
			"expected_sha1": want,
			"sha1_match":    true,
			"fsck_ok":       true,
			"commit_count":  pCount + 2,
			"parent_count":  pCount,
		})
	}))
	defer gitSrv.Close()

	drv := &fakeWorkerDriver{
		mode:   TrackK8s,
		client: ControlPlaneK8sREST,
		runFn: func(_ context.Context, req WorkerRequest) WorkerOutcome {
			// Enforce jj-server CallerIdentity::Actor ACL (`repo_id.ends_with(actor_name)`) for
			// both branch workers and octopus merge coordinator.
			if repo := req.Env["JJ_SERVER_REPO"]; !strings.HasSuffix(repo, req.Name) {
				t.Errorf("W2 JJ_SERVER_REPO=%q must end with worker/actor name %q", repo, req.Name)
			}
			arity := 16
			if strings.Contains(req.WaveLabel, "a32") {
				arity = 32
			}
			if strings.Contains(req.Name, "coord") {
				mu.Lock()
				parents := append([]string(nil), branchByArt[arity]...)
				mu.Unlock()
				sum := sha1.Sum([]byte(fmt.Sprintf("octopus-merge-%d", arity)))
				mergeHex := hex.EncodeToString(sum[:])
				jjSrv.SeedCommit(mergeHex, parents)
				mp, _ := json.Marshal(W2MergePayload{
					MergeCommitID:        mergeHex,
					ParentCommitIDs:      parents,
					DetectedConflicts:    W2ExpectedConflictPaths,
					MarkersVerifiedPaths: W2ExpectedConflictPaths,
					RemainingConflicts:   []string{},
					MarkerLinesLeft:      0,
					ContentChecksPassed:  6 + arity,
					ContentChecksTotal:   6 + arity,
					MergeLatencyMs:       245.5,
					ResolveCommitMs:      112.3,
					VFSMounted:           true,
					WorkingCopyType:      ExpectedWorkingCopyType,
				})
				return WorkerOutcome{
					Name:           req.Name,
					PolicyKind:     "NetworkPolicy",
					PolicyVerified: true,
					CombinedOutput: fmt.Sprintf("entrypoint.sh: client_mode=jj bin=/usr/local/bin/jj-client\n%s\n%s\n%s\n", benchJSONBegin, string(mp), benchJSONEnd),
				}
			}
			sum := sha1.Sum([]byte(fmt.Sprintf("branch-%d-%d", arity, req.WorkerIdx)))
			cid := hex.EncodeToString(sum[:])
			jjSrv.SeedCommit(cid, []string{baseHex})
			mu.Lock()
			branchByArt[arity] = append(branchByArt[arity], cid)
			mu.Unlock()
			bp, _ := json.Marshal(W2BranchPayload{
				WorkerIdx:       req.WorkerIdx,
				CommitID:        cid,
				VFSMounted:      true,
				WorkingCopyType: ExpectedWorkingCopyType,
				WorkspaceInitMs: 42.1,
				CommitMs:        19.4,
			})
			return WorkerOutcome{
				Name:           req.Name,
				PolicyKind:     "NetworkPolicy",
				PolicyVerified: true,
				CombinedOutput: fmt.Sprintf("entrypoint.sh: client_mode=jj bin=/usr/local/bin/jj-client\n%s\n%s\n%s\n", benchJSONBegin, string(bp), benchJSONEnd),
			}
		},
	}

	gitSync := NewGitSyncClient(GitSyncConfig{
		GitSyncBin:   writeFakeGitSyncBin(t),
		PGDSN:        "postgres://test",
		GitServerURL: gitSrv.URL,
		HTTPClient:   gitSrv.Client(),
	})

	k8s, closeK8s := newFakeCleanK8sClient(t)
	defer closeK8s()

	w2Res, w2Ver := RunW2MultiWayMerge(context.Background(), W2Config{
		Track:           TrackK8s,
		RunID:           "w2unit",
		ProjectID:       "linux-max",
		BaseCommitID:    baseHex,
		SystemNamespace: "jj-server-system",
		AgentNamespace:  "jj-server-agents",
		BuildNamespace:  "jj-server-build",
		Arities:         []int{16, 32},
		K8s:             k8s,
		Driver:          drv,
		JJClients:       clients,
		GitSync:         gitSync,
		GitRepo:         "torvalds-linux",
	})
	if !w2Res.Passed || len(w2Res.Cases) != 2 {
		t.Fatalf("expected W2 16-way and 32-way PASS, got err=%q cases=%+v", w2Res.Error, w2Res.Cases)
	}
	if w2Res.Cases[0].VerifiedParentCount != 16 || w2Res.Cases[1].VerifiedParentCount != 32 {
		t.Fatalf("unexpected parent counts: %d, %d", w2Res.Cases[0].VerifiedParentCount, w2Res.Cases[1].VerifiedParentCount)
	}
	if !w2Ver.EntrypointVerified || !w2Ver.VFSMounted || w2Ver.WorkingCopyType != ExpectedWorkingCopyType {
		t.Fatalf("unexpected W2 RuntimeVerify: %+v", w2Ver)
	}
}

func TestW3NoProGuardTelemetryAndGitConflictExtraction(t *testing.T) {
	for _, bad := range []string{"gemini-3-pro", "gemini-2.5-pro-preview", "PRO", "pro-exp", "custom_pro_v1"} {
		if !IsProModel(bad) || ValidateNonProModel(bad) == nil {
			t.Errorf("expected %q to be rejected by No-Pro guard", bad)
		}
	}
	for _, good := range []string{"gemini-4-hydrogen", "gemini-2.5-flash", "hydrogen-l"} {
		if IsProModel(good) || ValidateNonProModel(good) != nil {
			t.Errorf("expected %q to be accepted by No-Pro guard", good)
		}
	}
	if err := ValidateJJClientBinary("/usr/local/bin/jj-lite"); err == nil {
		t.Fatal("expected ValidateJJClientBinary to reject jj-lite")
	}
	if err := ValidateJJClientBinary("/usr/local/bin/jj-client"); err != nil {
		t.Fatalf("expected jj-client accepted, got %v", err)
	}

	// Verify RunW3MarinaJetski rejects *-pro* immediately without touching cluster or launcher.
	w3Res, _ := RunW3MarinaJetski(context.Background(), W3Config{
		Track:   TrackK8s,
		Model:   "gemini-2.5-pro",
		WorkDir: t.TempDir(),
	})
	if w3Res.Passed || !strings.Contains(w3Res.Error, "disallowed *-pro*") {
		t.Fatalf("expected W3 to reject *-pro* model, got %+v", w3Res)
	}

	// Verify ParseJetskiSessionTelemetry extracts model, turns, tokens, and conversation IDs.
	rawTel := []byte(`{"sessions":[
		{"name":"s0","conversation_id":"cid-1","state":"idle","metadata":{"model":"gemini-4-hydrogen","num_turns":4,"usage":{"input_tokens":1200,"output_tokens":340}}},
		{"name":"s1","conversation_id":"cid-2","state":"idle","metadata":{"model":"gemini-4-hydrogen","num_turns":3,"usage":{"input_tokens":800,"output_tokens":210}}}
	]}`)
	model, turns, inTok, outTok, cids, errs, err := ParseJetskiSessionTelemetry(rawTel)
	if err != nil || len(errs) != 0 {
		t.Fatalf("ParseJetskiSessionTelemetry err=%v sessionErrs=%v", err, errs)
	}
	if model != "gemini-4-hydrogen" || turns != 7 || inTok != 2000 || outTok != 550 || len(cids) != 2 {
		t.Fatalf("unexpected telemetry: model=%q turns=%d in=%d out=%d cids=%v", model, turns, inTok, outTok, cids)
	}

	// Verify real ExtractConflictedLinuxMerges against a temporary git repo in t.TempDir()!
	repoDir := t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repoDir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Bench",
			"GIT_AUTHOR_EMAIL=bench@example.com",
			"GIT_COMMITTER_NAME=Bench",
			"GIT_COMMITTER_EMAIL=bench@example.com",
		)
		out, gErr := cmd.CombinedOutput()
		if gErr != nil {
			t.Fatalf("git %v failed: %v\n%s", args, gErr, string(out))
		}
		return strings.TrimSpace(string(out))
	}
	runGit("init", "-b", "main")
	_ = os.WriteFile(filepath.Join(repoDir, "kernel.c"), []byte("int x = 1;\n"), 0o644)
	runGit("add", "kernel.c")
	runGit("commit", "-m", "base")
	baseOID := runGit("rev-parse", "HEAD")

	runGit("checkout", "-b", "side-b")
	_ = os.WriteFile(filepath.Join(repoDir, "kernel.c"), []byte("int x = 2;\n"), 0o644)
	runGit("commit", "-am", "side b")

	runGit("checkout", "main")
	_ = os.WriteFile(filepath.Join(repoDir, "kernel.c"), []byte("int x = 3;\n"), 0o644)
	runGit("commit", "-am", "side a")

	// Perform conflicting merge and resolve it so mainline contains a genuine conflicted merge commit.
	mergeCmd := exec.Command("git", "merge", "--no-commit", "side-b")
	mergeCmd.Dir = repoDir
	mergeCmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Bench",
		"GIT_AUTHOR_EMAIL=bench@example.com",
		"GIT_COMMITTER_NAME=Bench",
		"GIT_COMMITTER_EMAIL=bench@example.com",
	)
	_, _ = mergeCmd.CombinedOutput()
	if _, err := os.Stat(filepath.Join(repoDir, ".git", "MERGE_HEAD")); err != nil {
		t.Fatalf("expected MERGE_HEAD after conflicting merge: %v", err)
	}
	resolvedContent := []byte("int x = 2 + 3;\n")
	_ = os.WriteFile(filepath.Join(repoDir, "kernel.c"), resolvedContent, 0o644)
	runGit("add", "kernel.c")
	runGit("commit", "-m", "Merge side-b into main")
	mergeOID := runGit("rev-parse", "HEAD")

	cases, err := ExtractConflictedLinuxMerges(context.Background(), "git", repoDir, baseOID, mergeOID, nil, 5)
	if err != nil {
		t.Fatalf("ExtractConflictedLinuxMerges: %v", err)
	}
	if len(cases) != 1 || cases[0].MergeOID != mergeOID {
		t.Fatalf("expected 1 merge case %s, got %+v", mergeOID, cases)
	}
	if len(cases[0].ConflictedPaths) != 1 || cases[0].ConflictedPaths[0] != "kernel.c" {
		t.Fatalf("expected kernel.c conflicted, got %+v", cases[0].ConflictedPaths)
	}
	wantBlob := ComputeGitBlobSHA1(resolvedContent)
	if cases[0].UpstreamBlobs["kernel.c"] != wantBlob {
		t.Fatalf("upstream blob=%q want %q", cases[0].UpstreamBlobs["kernel.c"], wantBlob)
	}
	if len(cases[0].MergeBases) != 1 || cases[0].MergeBases[0] != baseOID {
		t.Fatalf("merge_bases=%v want [%s]", cases[0].MergeBases, baseOID)
	}
	if !strings.Contains(w3JJClientDriverPy, `"--extra-head"`) {
		t.Fatal("w3JJClientDriverPy must pass --extra-head for additional merge parents")
	}
	if strings.Contains(w3JJClientDriverPy, `"observed_model": observed_model or model`) {
		t.Fatal("w3JJClientDriverPy must report observed_model honestly without substituting requested model")
	}
	if !strings.Contains(w3JJClientDriverPy, `"observed_model": observed_model,`) {
		t.Fatal("w3JJClientDriverPy missing honest observed_model field")
	}
	if !strings.Contains(w3JJClientDriverPy, "root-base fallback detected") {
		t.Fatal("w3JJClientDriverPy missing fail-fast root-base fallback guard")
	}
	if !strings.Contains(w3JJClientDriverPy, "conflict explosion guard") {
		t.Fatal("w3JJClientDriverPy missing fail-fast conflict explosion guard")
	}
}

func TestW3SealedFrontierAndClosureUpload(t *testing.T) {
	// Build a Git DAG mimicking Linux's side-branch topology:
	//   ancient -> mb (merge_base) -> p1_a -> p1 (merges old_side branched from ancient!)
	//                              -> p2 (conflicts with p1 on kernel.c)
	// Verify computeSealedIndexFrontier includes BOTH `mb` AND `ancient` (sealing off
	// the ancient side-branch root so jj's DefaultIndex walk cannot escape past `mb`),
	// AND verify EnsureW3MergeClosureInJJServer skips unchanged objects already in p1
	// while uploading only the missing diff blobs, symlinks, and bottom-up trees for mb.
	repoDir := t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repoDir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Bench",
			"GIT_AUTHOR_EMAIL=bench@example.com",
			"GIT_COMMITTER_NAME=Bench",
			"GIT_COMMITTER_EMAIL=bench@example.com",
		)
		out, gErr := cmd.CombinedOutput()
		if gErr != nil {
			t.Fatalf("git %v failed: %v\n%s", args, gErr, string(out))
		}
		return strings.TrimSpace(string(out))
	}

	runGit("init", "-b", "main")
	_ = os.MkdirAll(filepath.Join(repoDir, "unchanged"), 0o755)
	_ = os.WriteFile(filepath.Join(repoDir, "unchanged", "keep.c"), []byte("int keep = 42;\n"), 0o644)
	_ = os.WriteFile(filepath.Join(repoDir, "kernel.c"), []byte("int x = 0;\n"), 0o644)
	runGit("add", ".")
	runGit("commit", "-m", "ancient")
	ancientOID := runGit("rev-parse", "HEAD")

	// Pre-mb side branch rooted at `ancient`.
	runGit("checkout", "-b", "old-pr")
	_ = os.WriteFile(filepath.Join(repoDir, "old_pr.c"), []byte("int pr = 1;\n"), 0o644)
	runGit("add", "old_pr.c")
	runGit("commit", "-m", "old pr before mb")

	// Advance main to merge_base `mb` (with a symlink and different kernel.c).
	runGit("checkout", "main")
	_ = os.WriteFile(filepath.Join(repoDir, "kernel.c"), []byte("int x = 1;\n"), 0o644)
	_ = os.Symlink("kernel.c", filepath.Join(repoDir, "kernel_link.c"))
	runGit("add", ".")
	runGit("commit", "-m", "merge base")
	mbOID := runGit("rev-parse", "HEAD")
	mbTreeOID := runGit("rev-parse", mbOID+"^{tree}")
	mbBlobOID := runGit("rev-parse", mbOID+":kernel.c")
	mbSymOID := runGit("rev-parse", mbOID+":kernel_link.c")
	keepBlobOID := runGit("rev-parse", mbOID+":unchanged/keep.c")

	// Side B branched from mb.
	runGit("checkout", "-b", "side-b")
	_ = os.WriteFile(filepath.Join(repoDir, "kernel.c"), []byte("int x = 2;\n"), 0o644)
	runGit("commit", "-am", "side b")
	p2OID := runGit("rev-parse", "HEAD")

	// Side A on main merges `old-pr` (introducing pre-mb root `ancient` as a boundary parent!),
	// retargets kernel_link.c (so mb's symlink OID differs from p1's), and edits kernel.c.
	runGit("checkout", "main")
	runGit("merge", "--no-ff", "-m", "merge old-pr", "old-pr")
	_ = os.Remove(filepath.Join(repoDir, "kernel_link.c"))
	_ = os.Symlink("old_pr.c", filepath.Join(repoDir, "kernel_link.c"))
	_ = os.WriteFile(filepath.Join(repoDir, "kernel.c"), []byte("int x = 3;\n"), 0o644)
	runGit("add", ".")
	runGit("commit", "-m", "side a")
	p1OID := runGit("rev-parse", "HEAD")
	p1TreeOID := runGit("rev-parse", p1OID+"^{tree}")

	// Create final conflicting merge commit (resolved).
	mergeCmd := exec.Command("git", "merge", "--no-commit", "side-b")
	mergeCmd.Dir = repoDir
	mergeCmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Bench",
		"GIT_AUTHOR_EMAIL=bench@example.com",
		"GIT_COMMITTER_NAME=Bench",
		"GIT_COMMITTER_EMAIL=bench@example.com",
	)
	_, _ = mergeCmd.CombinedOutput()
	_ = os.WriteFile(filepath.Join(repoDir, "kernel.c"), []byte("int x = 5;\n"), 0o644)
	runGit("add", "kernel.c")
	runGit("commit", "-m", "merge side-b")
	mergeOID := runGit("rev-parse", "HEAD")

	cases, err := ExtractConflictedLinuxMerges(context.Background(), "git", repoDir, ancientOID, mergeOID, nil, 5)
	if err != nil {
		t.Fatalf("ExtractConflictedLinuxMerges: %v", err)
	}
	if len(cases) != 1 {
		t.Fatalf("expected 1 case, got %d", len(cases))
	}
	mc := cases[0]
	if len(mc.MergeBases) != 1 || mc.MergeBases[0] != mbOID {
		t.Fatalf("MergeBases=%v want [%s]", mc.MergeBases, mbOID)
	}
	// Sealed lower frontier MUST contain BOTH mbOID AND ancientOID!
	hasMB, hasAncient := false, false
	for _, b := range mc.ShallowBoundaries {
		if b == mbOID {
			hasMB = true
		}
		if b == ancientOID {
			hasAncient = true
		}
	}
	if !hasMB || !hasAncient {
		t.Fatalf("ShallowBoundaries=%v missing mb=%v or ancient=%v", mc.ShallowBoundaries, hasMB, hasAncient)
	}
	if mc.IndexWalkCommits < 5 {
		t.Fatalf("unexpectedly small IndexWalkCommits=%d", mc.IndexWalkCommits)
	}

	// Verify EnsureW3MergeClosureInJJServer uploads only missing objects for mb (skipping
	// unchanged/keep.c already present in p1), and does NOT poison knownPresentOIDs on error.
	jjSrv := newFakeJJServer(p1OID)
	jjSrv.SeedCommit(p1OID, []string{mbOID})
	jjSrv.SeedCommit(p2OID, []string{mbOID})
	jjSrv.SeedCommit(mbOID, []string{ancientOID})
	jjSrv.mu.Lock()
	jjSrv.trees[p1TreeOID] = []byte("seeded-p1-root-tree")
	jjSrv.mu.Unlock()
	clients, cleanup := startFakeJJClients(t, jjSrv)
	defer cleanup()

	known := make(map[string]bool)
	if err := EnsureW3MergeClosureInJJServer(
		context.Background(), clients, "", "linux-max", "w3-repo-0", "git", repoDir, p1OID,
		[]string{p1OID, p2OID, mbOID}, known,
	); err != nil {
		t.Fatalf("EnsureW3MergeClosureInJJServer: %v", err)
	}

	jjSrv.mu.Lock()
	_, uploadedMBTree := jjSrv.trees[mbTreeOID]
	_, uploadedMBBlob := jjSrv.blobs[mbBlobOID]
	symTarget, uploadedMBSym := jjSrv.symlinks[mbSymOID]
	_, uploadedKeepBlob := jjSrv.blobs[keepBlobOID]
	jjSrv.mu.Unlock()

	if !uploadedMBTree || !uploadedMBBlob || !uploadedMBSym || symTarget != "kernel.c" {
		t.Fatalf("expected mb tree/blob/symlink uploaded: tree=%v blob=%v sym=%v target=%q",
			uploadedMBTree, uploadedMBBlob, uploadedMBSym, symTarget)
	}
	if uploadedKeepBlob {
		t.Fatalf("expected unchanged/keep.c (%s) already in p1 to be skipped, but it was re-uploaded", keepBlobOID)
	}

	// Verify batch failure does NOT poison knownPresentOIDs.
	jjSrv.mu.Lock()
	jjSrv.failBatch = true
	delete(jjSrv.trees, mbTreeOID)
	jjSrv.mu.Unlock()
	freshKnown := make(map[string]bool)
	if err := EnsureW3MergeClosureInJJServer(
		context.Background(), clients, "", "linux-max", "w3-repo-0", "git", repoDir, p1OID,
		[]string{mbOID}, freshKnown,
	); err == nil {
		t.Fatal("expected EnsureW3MergeClosureInJJServer to fail on BatchWrite error")
	}
	if freshKnown[mbTreeOID] || freshKnown[mbBlobOID] {
		t.Fatalf("failed BatchWrite poisoned knownPresentOIDs: tree=%v blob=%v", freshKnown[mbTreeOID], freshKnown[mbBlobOID])
	}
}

func TestGitSyncRefMappingMatchesToolsGitSync(t *testing.T) {
	var gotRefs []string
	var mu sync.Mutex
	gitSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotRefs = append(gotRefs, r.URL.Query().Get("ref"))
		mu.Unlock()
		want := r.URL.Query().Get("expected_sha")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":            true,
			"sha1":          want,
			"expected_sha1": want,
			"sha1_match":    true,
			"fsck_ok":       true,
			"commit_count":  2,
		})
	}))
	defer gitSrv.Close()

	client := NewGitSyncClient(GitSyncConfig{
		GitSyncBin:   writeFakeGitSyncBin(t),
		PGDSN:        "postgres://test",
		GitServerURL: gitSrv.URL,
		HTTPClient:   gitSrv.Client(),
	})
	// Verify default HTTPClient timeout accommodates 1.51M-commit git-server /verify (~65-90s).
	defaultClient := NewGitSyncClient(GitSyncConfig{GitServerURL: gitSrv.URL})
	if defaultClient.cfg.HTTPClient.Timeout < 10*time.Minute {
		t.Fatalf("default GitSyncClient HTTP timeout=%v, want >= 10m", defaultClient.cfg.HTTPClient.Timeout)
	}

	c1 := "1111111111111111111111111111111111111111"
	c2 := "2222222222222222222222222222222222222222"

	// Case 1: branch="" + 2 commits -> refs/jj/commits/<c1>
	r1 := client.SyncAndVerify(context.Background(), "p", "r", "linux", "", []string{c1, c2})
	if !r1.Passed {
		t.Fatalf("multi-commit empty branch failed: %+v", r1)
	}
	// Case 2: branch="" + 1 commit -> refs/heads/main
	r2 := client.SyncAndVerify(context.Background(), "p", "r", "linux", "", []string{c1})
	if !r2.Passed {
		t.Fatalf("single-commit empty branch failed: %+v", r2)
	}
	// Case 3: branch="feature" + 2 commits -> refs/heads/feature
	r3 := client.SyncAndVerify(context.Background(), "p", "r", "linux", "feature", []string{c1, c2})
	if !r3.Passed {
		t.Fatalf("multi-commit named branch failed: %+v", r3)
	}

	wantRefs := []string{"refs/jj/commits/" + c1, "refs/heads/main", "refs/heads/feature"}
	mu.Lock()
	defer mu.Unlock()
	if len(gotRefs) != len(wantRefs) {
		t.Fatalf("got refs %v want %v", gotRefs, wantRefs)
	}
	for i := range wantRefs {
		if gotRefs[i] != wantRefs[i] {
			t.Errorf("case %d verified ref=%q want %q", i, gotRefs[i], wantRefs[i])
		}
	}
}

func TestEmbeddedPythonSyntaxAndResetStorageScript(t *testing.T) {
	// Verify all embedded Python scripts compile cleanly via `python3 -m py_compile`.
	tmpDir := t.TempDir()
	pyFile := filepath.Join(tmpDir, "w3_driver.py")
	if err := os.WriteFile(pyFile, []byte(w3JJClientDriverPy), 0o644); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("python3", "-m", "py_compile", pyFile).CombinedOutput(); err != nil {
		t.Fatalf("w3JJClientDriverPy syntax error: %v\n%s", err, string(out))
	}

	// Verify W1/W2 shell scripts pass `bash -n` and export shallow index bounds.
	w1Script := BuildW1WorkerScript(0, 10)
	w2BranchScript := BuildW2BranchWorkerScript(16, 0)
	w2CoordScript := BuildW2CoordinatorMergeScript(16, []string{"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"})
	for name, script := range map[string]string{
		"w1":       w1Script,
		"w2branch": w2BranchScript,
		"w2coord":  w2CoordScript,
	} {
		for _, wantEnv := range []string{
			`export JJ_SERVER_SHALLOW_BOUNDARIES="${JJ_SERVER_BASE}"`,
			`export JJ_SERVER_INDEX_MAX_COMMITS=128`,
		} {
			if !strings.Contains(script, wantEnv) {
				t.Errorf("%s script missing %s", name, wantEnv)
			}
		}
		f := filepath.Join(tmpDir, name+".sh")
		if err := os.WriteFile(f, []byte(script), 0o644); err != nil {
			t.Fatal(err)
		}
		if out, err := exec.Command("bash", "-n", f).CombinedOutput(); err != nil {
			t.Fatalf("%s bash -n failed: %v\n%s", name, err, string(out))
		}
	}
	if !strings.Contains(w2CoordScript, `"--extra-head"`) {
		t.Error("w2coord script missing --extra-head")
	}

	// Verify reset_storage.sh --dry-run produces valid JSON.
	resetPath := filepath.Join("..", "..", "reset_storage.sh")
	if out, err := exec.Command("bash", "-n", resetPath).CombinedOutput(); err != nil {
		t.Fatalf("reset_storage.sh bash -n failed: %v\n%s", err, string(out))
	}
	dryOut, err := exec.Command("bash", resetPath, "--dry-run").Output()
	if err != nil {
		t.Fatalf("reset_storage.sh --dry-run failed: %v", err)
	}
	var dryJSON struct {
		OK     bool `json:"ok"`
		DryRun bool `json:"dry_run"`
	}
	if err := json.Unmarshal(dryOut, &dryJSON); err != nil || !dryJSON.OK || !dryJSON.DryRun {
		t.Fatalf("unexpected reset_storage.sh --dry-run JSON: %s (err=%v)", string(dryOut), err)
	}
	seedDryOut, err := exec.Command("bash", resetPath, "--dry-run", "--seed-git-pod-cache", "/var/lib/git/.seed/torvalds-linux.git").Output()
	if err != nil {
		t.Fatalf("reset_storage.sh --dry-run --seed-git-pod-cache failed: %v", err)
	}
	var seedDryJSON struct {
		OK              bool   `json:"ok"`
		DryRun          bool   `json:"dry_run"`
		GitServerSeeded bool   `json:"git_server_seeded"`
		GitSeedRef      string `json:"git_seed_ref"`
		GitSeedOID      string `json:"git_seed_oid"`
	}
	if err := json.Unmarshal(seedDryOut, &seedDryJSON); err != nil || !seedDryJSON.OK || !seedDryJSON.GitServerSeeded ||
		seedDryJSON.GitSeedRef != DefaultLinuxUpstreamBaseRef || seedDryJSON.GitSeedOID != DefaultLinuxUpstreamBaseOID {
		t.Fatalf("unexpected seeded dry-run JSON: %s (err=%v)", string(seedDryOut), err)
	}
}

func TestEmbeddedParseConflictsJj043WarningFormat(t *testing.T) {
	// Execute the EXACT parse_conflicts implementation embedded in BOTH worker_scripts.go (W2)
	// and w3_marina_jetski.go (W3) against real jj 0.43.0 stdout output (including the "Warning:"
	// prefix and single-space column padding on the longest path).
	sampleJj043Status := strings.Join([]string{
		"The working copy has no changes.",
		"Working copy  (@) : mmzosnms 089fa856 (conflict) (empty) w2 16-way octopus merge",
		"Parent commit (@-): mmrzvpwv a34504b4 w0",
		"Warning: There are unresolved conflicts at these paths:",
		"Documentation/admin-guide/README.rst 2-sided conflict including 1 deletion",
		"Documentation/process/deprecated.rst 2-sided conflict including 1 deletion",
		"Kbuild                              16-sided conflict",
		"init/version.c                      16-sided conflict",
	}, "\n") + "\n"

	bareHeaderStatus := strings.Join([]string{
		"There are unresolved conflicts at these paths:",
		"kernel/sched/core.c    2-sided conflict",
		"",
		"Hint: resolve conflicts",
	}, "\n") + "\n"

	cleanStatus := "Working copy changes:\nM Kbuild\nWorking copy  (@) : mmzosnms b5ffade2 octopus\n"

	extractFunc := func(src string) string {
		t.Helper()
		const startMark = `STATUS_HEADER = "There are unresolved conflicts at these paths:"`
		const endMark = `def count_markers(`
		i := strings.Index(src, startMark)
		if i < 0 {
			t.Fatalf("missing %q in script", startMark)
		}
		j := strings.Index(src[i:], endMark)
		if j < 0 {
			t.Fatalf("missing %q after STATUS_HEADER in script", endMark)
		}
		// Keep STATUS_HEADER, CONFLICT_DESC_RE, and parse_conflicts (skip emit/is_pro/git_blob_sha1 if present).
		return "import json, re\n" + src[i:i+j]
	}

	w2Coord := BuildW2CoordinatorMergeScript(16, []string{"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"})
	for label, snippet := range map[string]string{
		"w2_worker_scripts": extractFunc(w2Coord),
		"w3_marina_jetski":  extractFunc(w3JJClientDriverPy),
	} {
		py := snippet + `
import sys
s1, s2, s3 = sys.argv[1], sys.argv[2], sys.argv[3]
print(json.dumps({
    "jj043": parse_conflicts(s1),
    "bare": parse_conflicts(s2),
    "clean": parse_conflicts(s3),
}))
`
		cmd := exec.Command("python3", "-c", py, sampleJj043Status, bareHeaderStatus, cleanStatus)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s python exec failed: %v\n%s", label, err, string(out))
		}
		var res struct {
			JJ043 []string `json:"jj043"`
			Bare  []string `json:"bare"`
			Clean []string `json:"clean"`
		}
		if err := json.Unmarshal(out, &res); err != nil {
			t.Fatalf("%s decode JSON: %v (raw=%s)", label, err, string(out))
		}
		want := W2ExpectedConflictPaths
		if len(res.JJ043) != len(want) {
			t.Fatalf("%s jj 0.43.0 parsed %v, want %v", label, res.JJ043, want)
		}
		for i := range want {
			if res.JJ043[i] != want[i] {
				t.Errorf("%s jj043[%d]=%q want %q", label, i, res.JJ043[i], want[i])
			}
		}
		if len(res.Bare) != 1 || res.Bare[0] != "kernel/sched/core.c" {
			t.Errorf("%s bare header parsed %v, want [kernel/sched/core.c]", label, res.Bare)
		}
		if len(res.Clean) != 0 {
			t.Errorf("%s clean status parsed %v, want []", label, res.Clean)
		}
	}
}

func TestW1UpstreamPreWindowBaselineVerification(t *testing.T) {
	baseHex := DefaultLinuxEndRef
	jjSrv := newFakeJJServer(baseHex)
	clients, cleanup := startFakeJJClients(t, jjSrv)
	defer cleanup()

	k8s, closeK8s := newFakeCleanK8sClient(t)
	defer closeK8s()

	ingPath := filepath.Join(t.TempDir(), "ingest_summary.json")
	_ = os.WriteFile(ingPath, []byte(`{"project_id":"linux-max","repo_id":"torvalds-linux","end_commit_oid":"`+baseHex+`","commits_ingested":1509287,"objects_written":1711167,"bytes_written":4664103418,"wall_seconds":224.06,"commits_per_sec":6736.0,"passed":true}`), 0o644)

	var (
		mu             sync.Mutex
		verifiedRefs   []string
		failBaseVerify bool
	)
	gitSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ref := r.URL.Query().Get("ref")
		want := r.URL.Query().Get("expected_sha")
		mu.Lock()
		verifiedRefs = append(verifiedRefs, ref+"="+want)
		shouldFail := failBaseVerify && ref == DefaultLinuxUpstreamBaseRef
		mu.Unlock()
		if shouldFail {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok": false, "sha1_match": false, "fsck_ok": false, "error": "ref missing",
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok": true, "sha1": want, "expected_sha1": want, "sha1_match": true, "fsck_ok": true, "commit_count": 1509287,
		})
	}))
	defer gitSrv.Close()

	gitSync := NewGitSyncClient(GitSyncConfig{
		GitSyncBin:   writeFakeGitSyncBin(t),
		PGDSN:        "postgres://test",
		GitServerURL: gitSrv.URL,
		HTTPClient:   gitSrv.Client(),
	})

	drv := &fakeWorkerDriver{
		mode:   TrackK8s,
		client: ControlPlaneK8sREST,
		runFn: func(_ context.Context, req WorkerRequest) WorkerOutcome {
			sum := sha1.Sum([]byte(req.Name))
			cid := hex.EncodeToString(sum[:])
			jjSrv.SeedCommit(cid, []string{baseHex})
			p, _ := json.Marshal(WorkerPayload{
				ClientMode: "jj", ClientBin: "/usr/local/bin/jj-client",
				VFSMounted: true, WorkingCopyType: ExpectedWorkingCopyType,
				WorkspaceInitMs: 25, CommitLatenciesMs: []float64{10},
				CommitIDs: []string{cid}, CommitWallSec: 0.1,
			})
			return WorkerOutcome{
				Name: req.Name, PolicyKind: "NetworkPolicy", PolicyVerified: true,
				CombinedOutput: fmt.Sprintf("entrypoint.sh: client_mode=jj bin=/usr/local/bin/jj-client\n%s\n%s\n%s\n", benchJSONBegin, string(p), benchJSONEnd),
			}
		},
	}

	// Case 1: seeded pre-window baseline verified PASS before Step 1 git-sync.
	sweep, _ := RunW1Sweep(context.Background(), W1Config{
		Track:              TrackK8s,
		RunID:              "seedok",
		ProjectID:          "linux-max",
		BaseRepoID:         "torvalds-linux",
		BaseCommitID:       baseHex,
		EndRef:             baseHex,
		IngestSummaryPath:  ingPath,
		SystemNamespace:    "jj-server-system",
		AgentNamespace:     "jj-server-agents",
		BuildNamespace:     "jj-server-build",
		Levels:             []int{1},
		CommitsPerWorker:   1,
		ReconcileRounds:    1,
		K8s:                k8s,
		Driver:             drv,
		JJClients:          clients,
		GitSync:            gitSync,
		GitRepo:            "torvalds-linux",
		GitUpstreamBaseRef: DefaultLinuxUpstreamBaseRef,
		GitUpstreamBaseOID: DefaultLinuxUpstreamBaseOID,
	})
	if !sweep.Passed || sweep.Ingest == nil || !sweep.Ingest.GitUpstreamBaseVerified || sweep.Ingest.GitUpstreamBaseOID != DefaultLinuxUpstreamBaseOID {
		t.Fatalf("expected seeded W1 sweep PASS, got err=%q ingest=%+v", sweep.Error, sweep.Ingest)
	}
	mu.Lock()
	firstVerified := ""
	if len(verifiedRefs) > 0 {
		firstVerified = verifiedRefs[0]
	}
	mu.Unlock()
	if firstVerified != DefaultLinuxUpstreamBaseRef+"="+DefaultLinuxUpstreamBaseOID {
		t.Fatalf("expected first verified ref to be pre-window baseline, got %q", firstVerified)
	}

	// Case 2: missing pre-window baseline must fail closed before launching workers.
	mu.Lock()
	failBaseVerify = true
	mu.Unlock()
	failSweep, _ := RunW1Sweep(context.Background(), W1Config{
		Track:              TrackK8s,
		RunID:              "seedfail",
		ProjectID:          "linux-max",
		BaseRepoID:         "torvalds-linux",
		BaseCommitID:       baseHex,
		EndRef:             baseHex,
		IngestSummaryPath:  ingPath,
		SystemNamespace:    "jj-server-system",
		AgentNamespace:     "jj-server-agents",
		BuildNamespace:     "jj-server-build",
		Levels:             []int{1},
		CommitsPerWorker:   1,
		ReconcileRounds:    1,
		K8s:                k8s,
		Driver:             drv,
		JJClients:          clients,
		GitSync:            gitSync,
		GitRepo:            "torvalds-linux",
		GitUpstreamBaseRef: DefaultLinuxUpstreamBaseRef,
		GitUpstreamBaseOID: DefaultLinuxUpstreamBaseOID,
	})
	if failSweep.Passed || !strings.Contains(failSweep.Error, "pre-window git-server baseline") {
		t.Fatalf("expected fail-closed on missing pre-window baseline, got passed=%v err=%q", failSweep.Passed, failSweep.Error)
	}
}

func TestReportRenderingAndSummaryRoundTrip(t *testing.T) {
	mkTrack := func(track, client string, bootP50, commitRate, waveRate float64) *TrackResult {
		tr := &TrackResult{
			SchemaVersion:      SchemaVersion,
			Track:              track,
			RunID:              "rpt01",
			AgentImage:         "demo-agent-jj:v0.1.0",
			OrchestratorMode:   track,
			BazelEnabled:       false,
			ControlPlaneClient: client,
			Verify: RuntimeVerify{
				ClientMode:                "jj",
				ClientBin:                 "/usr/local/bin/jj-client",
				EntrypointVerified:        true,
				VFSMounted:                true,
				WorkingCopyType:           ExpectedWorkingCopyType,
				BazelDisabledVerified:     true,
				BazelBuildPodsCount:       0,
				ZeroSubstrateInK8s:        track == TrackK8s,
				ZeroKubectlAteInSubstrate: track == TrackSubstrate,
			},
			W1: &W1SweepResult{
				Track:                 track,
				MaxPassingConcurrency: 500,
				Ingest: &W1IngestResult{
					EndRef:                  DefaultLinuxEndRef,
					IngestedCommits:         DefaultLinuxExpectedCommits,
					IngestWallSec:           290.5,
					IngestCommitsPerSec:     5195.48,
					GitUpstreamBaseRef:      DefaultLinuxUpstreamBaseRef,
					GitUpstreamBaseOID:      DefaultLinuxUpstreamBaseOID,
					GitUpstreamBaseVerified: true,
					GitSync:                 GitSyncResult{SyncWallSec: 120.4, SyncCommitsPerSec: 12535.6, SHA1Parity: true, FsckOK: true, Passed: true},
					Passed:                  true,
				},
				Levels: []W1LevelResult{
					{
						Concurrency:             500,
						CommitsPerWorker:        10,
						Launched:                500,
						Succeeded:               500,
						ControlPlaneSetupMs:     120.5,
						ColdBootMs:              Stats{Count: 500, P50: bootP50, P95: bootP50 * 1.5},
						ResumeOnlyMs:            Stats{Count: 500, P50: 380, P95: 720},
						WorkspaceInitMs:         Stats{Count: 500, P50: 65, P95: 140},
						ExpectedCommits:         5000,
						PersistedCommits:        5000,
						LostCommits:             0,
						CommitOnlyCommitsPerSec: commitRate,
						WaveCommitsPerSec:       waveRate,
						Statz:                   StatzSummary{ActionRPCP50MsAvg: 0, ActionRPCP95MsMax: 0, AllRPCP50MsAvg: 8.85, AllRPCP95MsMax: 32.13},
						Reconcile:               ReconcileResult{PreReconcileMaxHeads: 64, PostReconcileMaxHeads: 1, LatencyMs: Stats{P50: 185.0}, Passed: true},
						GitSync:                 GitSyncResult{SyncWallSec: 8.2, SyncCommitsPerSec: 609.76, SHA1Parity: true, FsckOK: true, Passed: true},
						Passed:                  true,
					},
				},
				Passed: true,
			},
			W2: &W2Result{
				Track: track,
				Cases: []W2MergeCaseResult{
					{
						Arity:                  16,
						BranchWorkersLaunched:  16,
						BranchWorkersSucceeded: 16,
						VerifiedParentCount:    16,
						DetectedConflicts:      W2ExpectedConflictPaths,
						MarkersVerifiedPaths:   W2ExpectedConflictPaths,
						ContentChecksPassed:    22,
						ContentChecksTotal:     22,
						MergeLatencyMs:         210.5,
						ResolveCommitMs:        98.2,
						Reconcile:              ReconcileResult{PreReconcileMaxHeads: 16, PostReconcileMaxHeads: 1, Passed: true},
						GitSync:                GitSyncResult{SyncWallSec: 1.4, SHA1Parity: true, FsckOK: true, Passed: true},
						Passed:                 true,
					},
					{
						Arity:                  32,
						BranchWorkersLaunched:  32,
						BranchWorkersSucceeded: 32,
						VerifiedParentCount:    32,
						DetectedConflicts:      W2ExpectedConflictPaths,
						MarkersVerifiedPaths:   W2ExpectedConflictPaths,
						ContentChecksPassed:    38,
						ContentChecksTotal:     38,
						MergeLatencyMs:         340.0,
						ResolveCommitMs:        125.0,
						Reconcile:              ReconcileResult{PreReconcileMaxHeads: 32, PostReconcileMaxHeads: 1, Passed: true},
						GitSync:                GitSyncResult{SyncWallSec: 1.9, SHA1Parity: true, FsckOK: true, Passed: true},
						Passed:                 true,
					},
				},
				Passed: true,
			},
			W3: &W3Result{
				Track:             track,
				RequestedModel:    DefaultJetskiModel,
				TotalSessions:     3,
				TotalTurns:        12,
				TotalInputTokens:  15000,
				TotalOutputTokens: 3200,
				TotalWallSec:      92.4,
				Cases: []W3CaseResult{
					{
						Name:                    "case-01",
						SyntaxChecked:           2,
						UpstreamVerifiableFiles: 2,
						UpstreamExactMatches:    2,
						GitSync:                 GitSyncResult{SHA1Parity: true, FsckOK: true, Passed: true},
						Passed:                  true,
					},
				},
				Passed: true,
			},
		}
		tr.EvaluatePass()
		return tr
	}

	t1 := mkTrack(TrackK8s, ControlPlaneK8sREST, 4200, 480.5, 195.2)
	t2 := mkTrack(TrackSubstrate, ControlPlaneDirectGRPC, 1150, 510.8, 340.6)
	summary := BuildBenchSummary("rpt01", t1, t2)
	if !summary.Passed {
		t.Fatalf("expected summary PASS, got t1=%v t2=%v", t1.FailureReasons, t2.FailureReasons)
	}

	outDir := t.TempDir()
	sumPath := filepath.Join(outDir, "summary.json")
	repPath := filepath.Join(outDir, "REPORT.md")
	if err := WriteSummaryAndReport(summary, sumPath, repPath); err != nil {
		t.Fatalf("WriteSummaryAndReport: %v", err)
	}

	mdBytes, err := os.ReadFile(repPath)
	if err != nil {
		t.Fatalf("reading REPORT.md: %v", err)
	}
	md := string(mdBytes)
	for _, want := range []string{
		"Track 1 (k8s)",
		"Track 2 (substrate)",
		"Commit-Only c/s",
		"Wave c/s",
		"All-RPC p50 / p95 (ms)",
		"8.85 / 32.13",
		"Reconcile Heads",
		"16-way",
		"32-way",
		"gemini-4-hydrogen",
		"1509287",
		"8f89357faa07",
		"refs/heads/upstream-base",
		"21 topological pre-window boundary parents",
		"all 501 live-window commits",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("REPORT.md missing %q", want)
		}
	}
	citcWS := t.TempDir()
	if err := os.Mkdir(filepath.Join(citcWS, ".citc"), 0o755); err != nil {
		t.Fatalf("mkdir .citc: %v", err)
	}
	if err := ValidateNonCitCPath(filepath.Join(citcWS, "out")); err == nil {
		t.Fatal("expected .citc workspace path to be rejected")
	}
}

func TestTokenSourceAutoRefreshAndGRPCInterceptor(t *testing.T) {
	// 1. Verify K8s TokenRequest minting + 5m pre-expiry auto-refresh + concurrent deduplication.
	var (
		mintCalls atomic.Int32
		clockMu   sync.Mutex
		now       = time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	)
	k8sSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/namespaces/jj-server-system/serviceaccounts/seed/token" {
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
			return
		}
		n := mintCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": map[string]any{
				"token": fmt.Sprintf("jwt-token-%d", n),
			},
		})
	}))
	defer k8sSrv.Close()

	k8s, err := NewK8sClient(K8sClientConfig{BaseURL: k8sSrv.URL, HTTPClient: k8sSrv.Client()})
	if err != nil {
		t.Fatalf("NewK8sClient: %v", err)
	}

	ts := NewTokenSourceFunc(func(ctx context.Context) (string, time.Time, error) {
		tok, mErr := k8s.CreateServiceAccountToken(ctx, "jj-server-system", "seed", "jj-server", 3600)
		if mErr != nil {
			return "", time.Time{}, mErr
		}
		clockMu.Lock()
		exp := now.Add(time.Hour)
		clockMu.Unlock()
		return tok, exp, nil
	}, 5*time.Minute)
	ts.now = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	// At t=0: mints jwt-token-1.
	tok, err := ts.Token(context.Background())
	if err != nil || tok != "jwt-token-1" || mintCalls.Load() != 1 {
		t.Fatalf("t=0 tok=%q calls=%d err=%v", tok, mintCalls.Load(), err)
	}

	// At t=54m: still cached (before 5m pre-expiry window).
	clockMu.Lock()
	now = now.Add(54 * time.Minute)
	clockMu.Unlock()
	tok, err = ts.Token(context.Background())
	if err != nil || tok != "jwt-token-1" || mintCalls.Load() != 1 {
		t.Fatalf("t=54m tok=%q calls=%d err=%v", tok, mintCalls.Load(), err)
	}

	// At t=55m01s (inside 5m refresh window): 32 concurrent callers trigger exactly 1 refresh -> jwt-token-2.
	clockMu.Lock()
	now = now.Add(1*time.Minute + time.Second)
	clockMu.Unlock()
	var wg sync.WaitGroup
	toks := make([]string, 32)
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			v, gErr := ts.Token(context.Background())
			if gErr != nil {
				t.Errorf("concurrent Token(%d): %v", idx, gErr)
				return
			}
			toks[idx] = v
		}(i)
	}
	wg.Wait()
	if mintCalls.Load() != 2 {
		t.Fatalf("expected exactly 2 mint calls after concurrent refresh, got %d", mintCalls.Load())
	}
	for i, v := range toks {
		if v != "jwt-token-2" {
			t.Fatalf("goroutine %d got %q, want jwt-token-2", i, v)
		}
	}

	// 2. Verify DialJJServerWithTokenSource attaches refreshed Bearer token on real gRPC calls
	// and replaces any stale authorization header attached to ctx.
	var (
		authMu    sync.Mutex
		seenAuths []string
	)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gs := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		authMu.Lock()
		if vals := md.Get("authorization"); len(vals) > 0 {
			seenAuths = append(seenAuths, vals[0])
		}
		authMu.Unlock()
		return handler(ctx, req)
	}))
	jjSrv := newFakeJJServer(DefaultLinuxEndRef)
	backendpb.RegisterBackendServiceServer(gs, jjSrv)
	opstorepb.RegisterOpStoreServiceServer(gs, jjSrv)
	jjserverv1.RegisterStoreExtServer(gs, jjSrv)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	clients, err := DialJJServerWithTokenSource(lis.Addr().String(), ts)
	if err != nil {
		t.Fatalf("DialJJServerWithTokenSource: %v", err)
	}
	defer clients.Close()

	// Call 1 (with stale header on ctx): interceptor must send Bearer jwt-token-2.
	staleCtx := withBearerAuth(context.Background(), "stale-expired-jwt")
	if _, err := clients.StoreExt.EnsureRepository(staleCtx, &jjserverv1.EnsureRepositoryRequest{ProjectId: "p", RepoId: "r"}); err != nil {
		t.Fatalf("EnsureRepository call 1: %v", err)
	}

	// Advance clock another 56m -> Call 2 must auto-refresh and send Bearer jwt-token-3!
	clockMu.Lock()
	now = now.Add(56 * time.Minute)
	clockMu.Unlock()
	if _, err := clients.StoreExt.EnsureRepository(context.Background(), &jjserverv1.EnsureRepositoryRequest{ProjectId: "p", RepoId: "r"}); err != nil {
		t.Fatalf("EnsureRepository call 2: %v", err)
	}

	authMu.Lock()
	defer authMu.Unlock()
	if len(seenAuths) != 2 || seenAuths[0] != "Bearer jwt-token-2" || seenAuths[1] != "Bearer jwt-token-3" {
		t.Fatalf("gRPC interceptor seen authorization headers=%v, want [Bearer jwt-token-2 Bearer jwt-token-3]", seenAuths)
	}
}
