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
	"bytes"
	"context"
	"crypto/sha256"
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
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	backendpb "jjserver.io/jjserver/proto/gen/go/commit_store/backend"
	opstorepb "jjserver.io/jjserver/proto/gen/go/commit_store/op_store"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

type fakeReconcileServer struct {
	backendpb.UnimplementedBackendServiceServer
	opstorepb.UnimplementedOpStoreServiceServer
	jjserverv1.UnimplementedStoreExtServer

	mu sync.Mutex

	commits map[string]*backendpb.Commit
	views   map[string]*opstorepb.View
	ops     map[string]*opstorepb.Operation
	opHeads map[string][][]byte

	trees map[string][]*jjserverv1.TreeEntry
	blobs map[string][]byte

	forceNoOpReconcile bool
	failGetOpHeads     bool
	dropSiblingCommit  bool

	crossProjectCode codes.Code
	seedToken        string
	crossToken       string
	foreignToken     string
	commitToken      string
	allowedProject   string
	allowedTree      string
	// spoofDenyMsg overrides the Unauthenticated message for the spoofed
	// "placeholder"/"ate-egress-replace" tokens (default mirrors jj-server's real
	// TokenReview rejection).
	spoofDenyMsg string
}

func newFakeReconcileServer() *fakeReconcileServer {
	return &fakeReconcileServer{
		commits: make(map[string]*backendpb.Commit),
		views:   make(map[string]*opstorepb.View),
		ops:     make(map[string]*opstorepb.Operation),
		opHeads: make(map[string][][]byte),
		trees:   make(map[string][]*jjserverv1.TreeEntry),
		blobs:   make(map[string][]byte),
	}
}

func (f *fakeReconcileServer) EnsureRepository(_ context.Context, req *jjserverv1.EnsureRepositoryRequest) (*jjserverv1.EnsureRepositoryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.opHeads[req.GetRepoId()]; !ok {
		f.opHeads[req.GetRepoId()] = [][]byte{make([]byte, 16)}
	}
	return &jjserverv1.EnsureRepositoryResponse{
		ProjectId: req.GetProjectId(),
		RepoId:    req.GetRepoId(),
		Created:   true,
	}, nil
}

func (f *fakeReconcileServer) ReadCommit(_ context.Context, req *backendpb.ReadCommitRequest) (*backendpb.ReadCommitResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := hex.EncodeToString(req.GetCommitId())
	c, ok := f.commits[key]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "commit %s not found", key)
	}
	return &backendpb.ReadCommitResponse{Commit: c}, nil
}

func (f *fakeReconcileServer) WriteCommit(_ context.Context, req *backendpb.WriteCommitRequest) (*backendpb.WriteCommitResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	h := sha256.Sum256([]byte(req.GetRepoId() + ":" + req.GetCommit().GetDescription() + ":" + hex.EncodeToString(req.GetCommit().GetChangeId())))
	id := h[:20]
	key := hex.EncodeToString(id)
	f.commits[key] = req.GetCommit()
	return &backendpb.WriteCommitResponse{CommitId: id}, nil
}

func (f *fakeReconcileServer) WriteView(_ context.Context, req *opstorepb.WriteViewRequest) (*opstorepb.WriteViewResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var buf bytes.Buffer
	buf.WriteString(req.GetRepoId())
	for _, h := range req.GetView().GetHeadIds() {
		buf.Write(h)
	}
	for k := range req.GetView().GetWcCommitIds() {
		buf.WriteString(k)
	}
	sum := sha256.Sum256(buf.Bytes())
	id := sum[:16]
	f.views[hex.EncodeToString(id)] = req.GetView()
	return &opstorepb.WriteViewResponse{ViewId: id}, nil
}

func (f *fakeReconcileServer) ReadView(_ context.Context, req *opstorepb.ReadViewRequest) (*opstorepb.ReadViewResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.views[hex.EncodeToString(req.GetViewId())]
	if !ok {
		return nil, status.Error(codes.NotFound, "view not found")
	}
	return &opstorepb.ReadViewResponse{ViewId: req.GetViewId(), View: v}, nil
}

func (f *fakeReconcileServer) WriteOperation(_ context.Context, req *opstorepb.WriteOperationRequest) (*opstorepb.WriteOperationResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sum := sha256.Sum256([]byte(req.GetRepoId() + ":" + hex.EncodeToString(req.GetOperation().GetViewId()) + ":" + req.GetOperation().GetMetadata().GetDescription()))
	id := sum[:16]
	f.ops[hex.EncodeToString(id)] = req.GetOperation()
	return &opstorepb.WriteOperationResponse{OperationId: id}, nil
}

func (f *fakeReconcileServer) ReadOperation(_ context.Context, req *opstorepb.ReadOperationRequest) (*opstorepb.ReadOperationResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	op, ok := f.ops[hex.EncodeToString(req.GetOperationId())]
	if !ok {
		return nil, status.Error(codes.NotFound, "op not found")
	}
	return &opstorepb.ReadOperationResponse{Operation: op}, nil
}

func (f *fakeReconcileServer) GetOpHeads(_ context.Context, req *opstorepb.GetOpHeadsRequest) (*opstorepb.GetOpHeadsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failGetOpHeads {
		return nil, status.Error(codes.Unavailable, "injected GetOpHeads failure")
	}
	heads := f.opHeads[req.GetRepoId()]
	out := make([][]byte, len(heads))
	copy(out, heads)
	return &opstorepb.GetOpHeadsResponse{OpHeadIds: out}, nil
}

func (f *fakeReconcileServer) UpdateOpHeads(_ context.Context, req *opstorepb.UpdateOpHeadsRequest) (*opstorepb.UpdateOpHeadsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cur := f.opHeads[req.GetRepoId()]
	removeSet := make(map[string]bool)
	for _, old := range req.GetOldOpHeadIds() {
		removeSet[hex.EncodeToString(old)] = true
	}
	var next [][]byte
	seen := make(map[string]bool)
	for _, h := range cur {
		hx := hex.EncodeToString(h)
		if !removeSet[hx] && !seen[hx] {
			seen[hx] = true
			next = append(next, h)
		}
	}
	newHex := hex.EncodeToString(req.GetNewOpHeadId())
	if !seen[newHex] {
		next = append(next, req.GetNewOpHeadId())
	}
	f.opHeads[req.GetRepoId()] = next
	return &opstorepb.UpdateOpHeadsResponse{CurrentOpHeadIds: next}, nil
}

func (f *fakeReconcileServer) ReconcileOpHeads(_ context.Context, req *jjserverv1.ReconcileOpHeadsRequest) (*jjserverv1.ReconcileOpHeadsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	heads := f.opHeads[req.GetRepoId()]
	if f.forceNoOpReconcile || len(heads) <= 1 {
		var winner []byte
		if len(heads) > 0 {
			winner = heads[0]
		}
		return &jjserverv1.ReconcileOpHeadsResponse{
			OpHeadId:        winner,
			Reconciled:      false,
			MergedHeadCount: 1,
		}, nil
	}
	var mergedCommitHeads [][]byte
	seenCommits := make(map[string]bool)
	for _, hid := range heads {
		op := f.ops[hex.EncodeToString(hid)]
		if op == nil {
			continue
		}
		v := f.views[hex.EncodeToString(op.GetViewId())]
		if v == nil {
			continue
		}
		for _, cid := range v.GetHeadIds() {
			ch := hex.EncodeToString(cid)
			if !seenCommits[ch] {
				seenCommits[ch] = true
				mergedCommitHeads = append(mergedCommitHeads, cid)
			}
		}
	}
	if f.dropSiblingCommit && len(mergedCommitHeads) > 1 {
		mergedCommitHeads = mergedCommitHeads[:len(mergedCommitHeads)-1]
	}
	viewSum := sha256.Sum256([]byte("merged-view:" + req.GetRepoId()))
	viewID := viewSum[:16]
	f.views[hex.EncodeToString(viewID)] = &opstorepb.View{HeadIds: mergedCommitHeads}
	opSum := sha256.Sum256([]byte("merged-op:" + req.GetRepoId()))
	opID := opSum[:16]
	f.ops[hex.EncodeToString(opID)] = &opstorepb.Operation{
		ViewId:  viewID,
		Parents: heads,
	}
	f.opHeads[req.GetRepoId()] = [][]byte{opID}
	return &jjserverv1.ReconcileOpHeadsResponse{
		OpHeadId:        opID,
		Reconciled:      true,
		MergedHeadCount: uint32(len(heads)),
	}, nil
}

func extractBearer(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	vals := md.Get("authorization")
	if len(vals) == 0 {
		return ""
	}
	return strings.TrimSpace(strings.TrimPrefix(vals[0], "Bearer "))
}

type fakeWorkspacesServer struct {
	jjserverv1.UnimplementedWorkspacesServer
	srv *fakeReconcileServer
}

func (w *fakeWorkspacesServer) ReadTree(ctx context.Context, req *jjserverv1.ReadTreeRequest) (*jjserverv1.ReadTreeResponse, error) {
	f := w.srv
	if f.seedToken != "" {
		tok := extractBearer(ctx)
		switch tok {
		case "":
			return nil, status.Error(codes.Unauthenticated, "missing Authorization Bearer token")
		case "placeholder", "ate-egress-replace":
			msg := "TokenReview rejected token: invalid bearer token"
			if f.spoofDenyMsg != "" {
				msg = f.spoofDenyMsg
			}
			return nil, status.Error(codes.Unauthenticated, msg)
		case f.crossToken:
			return nil, status.Error(f.crossProjectCode, "cross-project access denied")
		case f.foreignToken:
			return nil, status.Error(codes.PermissionDenied, "foreign sa denied")
		case f.commitToken:
			if req.GetProjectId() != f.allowedProject {
				return nil, status.Error(codes.PermissionDenied, "commit token wrong project")
			}
		case f.seedToken:
		default:
			return nil, status.Error(codes.PermissionDenied, "unknown token")
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	key := req.GetProjectId() + "/" + strings.ToLower(req.GetTreeId())
	entries, ok := f.trees[key]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "tree %s not found", key)
	}
	return &jjserverv1.ReadTreeResponse{TreeId: req.GetTreeId(), Entries: entries}, nil
}

func (w *fakeWorkspacesServer) ReadBlob(req *jjserverv1.ReadBlobRequest, stream jjserverv1.Workspaces_ReadBlobServer) error {
	f := w.srv
	if f.seedToken != "" {
		tok := extractBearer(stream.Context())
		switch tok {
		case "", "placeholder", "ate-egress-replace":
			return status.Error(codes.Unauthenticated, "unauthenticated")
		case f.crossToken:
			return status.Error(f.crossProjectCode, "cross-project blob denied")
		case f.foreignToken:
			return status.Error(codes.PermissionDenied, "foreign sa blob denied")
		case f.seedToken, f.commitToken:
		default:
			return status.Error(codes.PermissionDenied, "unknown token")
		}
	}
	f.mu.Lock()
	data, ok := f.blobs[req.GetProjectId()+"/"+strings.ToLower(req.GetObjectId())]
	f.mu.Unlock()
	if !ok {
		return status.Error(codes.NotFound, "blob not found")
	}
	return stream.Send(&jjserverv1.ReadBlobResponse{
		Chunk:     data,
		TotalSize: uint64(len(data)),
		Eof:       true,
	})
}

func (w *fakeWorkspacesServer) OpenWorkspace(ctx context.Context, _ *jjserverv1.OpenWorkspaceRequest) (*jjserverv1.OpenWorkspaceResponse, error) {
	f := w.srv
	tok := extractBearer(ctx)
	if tok == f.foreignToken || tok == f.commitToken || tok == f.crossToken {
		return nil, status.Error(codes.PermissionDenied, "write denied")
	}
	if tok != f.seedToken {
		return nil, status.Error(codes.Unauthenticated, "unauthenticated")
	}
	return &jjserverv1.OpenWorkspaceResponse{WorkspaceId: "ws-1"}, nil
}

func startFakeGRPCServer(t *testing.T, srv *fakeReconcileServer) (*NativeGRPCClients, func()) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	gs := grpc.NewServer()
	backendpb.RegisterBackendServiceServer(gs, srv)
	opstorepb.RegisterOpStoreServiceServer(gs, srv)
	jjserverv1.RegisterStoreExtServer(gs, srv)
	jjserverv1.RegisterWorkspacesServer(gs, &fakeWorkspacesServer{srv: srv})
	go func() { _ = gs.Serve(lis) }()

	clients, err := DialNativeGRPC(lis.Addr().String())
	if err != nil {
		gs.Stop()
		t.Fatalf("DialNativeGRPC failed: %v", err)
	}
	cleanup := func() {
		clients.Close()
		gs.Stop()
		_ = lis.Close()
	}
	return clients, cleanup
}

func TestRunReconcileOpHeadsBench_NativeGRPCMultiHeadAndStrictGates(t *testing.T) {
	baseCommitHex := "1111111111111111111111111111111111111111"
	baseTreeBytes, _ := hex.DecodeString("2222222222222222222222222222222222222222")
	spec, _ := ParseModality(CellSubstrateJJLite)
	cfg := CellRunConfig{
		RunID:           "ut-rec",
		DemoProject:     "demo-workload",
		DemoBaseCommit:  baseCommitHex,
		Concurrency:     4,
		ReconcileRounds: 2,
	}

	t.Run("happy_path_divergent_multi_head_reconcile", func(t *testing.T) {
		srv := newFakeReconcileServer()
		srv.commits[baseCommitHex] = &backendpb.Commit{RootTreeId: [][]byte{baseTreeBytes}}
		clients, cleanup := startFakeGRPCServer(t, srv)
		defer cleanup()

		res := runReconcileOpHeadsBench(context.Background(), cfg, spec, clients, "tok")
		if !res.Passed {
			t.Fatalf("expected Passed=true, got Passed=false err=%q res=%+v", res.Error, res)
		}
		if res.PreReconcileMaxHeads != 4 {
			t.Errorf("PreReconcileMaxHeads = %d, want 4", res.PreReconcileMaxHeads)
		}
		if res.ReconciledRounds != 2 {
			t.Errorf("ReconciledRounds = %d, want 2", res.ReconciledRounds)
		}
		if res.MergedHeadCount != 8 {
			t.Errorf("MergedHeadCount = %d, want 8", res.MergedHeadCount)
		}
		if res.PostReconcileHeads != 1 {
			t.Errorf("PostReconcileHeads = %d, want 1", res.PostReconcileHeads)
		}
		if res.LostCommits != 0 || res.ReachableCommits != 8 {
			t.Errorf("Reachable=%d Lost=%d, want 8/0", res.ReachableCommits, res.LostCommits)
		}
	})

	t.Run("noop_single_head_never_sums_into_merged_head_count_and_fails", func(t *testing.T) {
		srv := newFakeReconcileServer()
		srv.commits[baseCommitHex] = &backendpb.Commit{RootTreeId: [][]byte{baseTreeBytes}}
		srv.forceNoOpReconcile = true
		clients, cleanup := startFakeGRPCServer(t, srv)
		defer cleanup()

		res := runReconcileOpHeadsBench(context.Background(), cfg, spec, clients, "tok")
		if res.Passed {
			t.Fatalf("expected Passed=false on single-head no-op fast path, got true: %+v", res)
		}
		if res.MergedHeadCount != 0 {
			t.Errorf("MergedHeadCount = %d, want 0 (must not sum single-head no-op 1s)", res.MergedHeadCount)
		}
		if res.ReconciledRounds != 0 {
			t.Errorf("ReconciledRounds = %d, want 0", res.ReconciledRounds)
		}
	})

	t.Run("get_op_heads_error_fails_closed", func(t *testing.T) {
		srv := newFakeReconcileServer()
		srv.commits[baseCommitHex] = &backendpb.Commit{RootTreeId: [][]byte{baseTreeBytes}}
		srv.failGetOpHeads = true
		clients, cleanup := startFakeGRPCServer(t, srv)
		defer cleanup()

		res := runReconcileOpHeadsBench(context.Background(), cfg, spec, clients, "tok")
		if res.Passed {
			t.Fatalf("expected Passed=false when GetOpHeads fails")
		}
		if !strings.Contains(res.Error, "GetOpHeads") {
			t.Errorf("Error = %q, want GetOpHeads error detail", res.Error)
		}
	})

	t.Run("dropped_sibling_commit_in_reconciled_view_fails", func(t *testing.T) {
		srv := newFakeReconcileServer()
		srv.commits[baseCommitHex] = &backendpb.Commit{RootTreeId: [][]byte{baseTreeBytes}}
		srv.dropSiblingCommit = true
		clients, cleanup := startFakeGRPCServer(t, srv)
		defer cleanup()

		res := runReconcileOpHeadsBench(context.Background(), cfg, spec, clients, "tok")
		if res.Passed {
			t.Fatalf("expected Passed=false when reconciled view drops a sibling commit")
		}
		if !strings.Contains(res.Error, "dropped sibling commit") {
			t.Errorf("Error = %q, want dropped sibling commit diagnostic", res.Error)
		}
	})
}

func TestReadCommittedBlobFromServer_C06(t *testing.T) {
	srv := newFakeReconcileServer()
	// SHA-1 nested fixture: shop/core/core.py
	sha1Content := []byte("def price():\n    return 42\n# server-verified\n")
	sha1BlobOID := ComputeGitBlobSHA1Hex(sha1Content)
	sha1RootTree := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	sha1ShopTree := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	sha1CoreTree := "cccccccccccccccccccccccccccccccccccccccc"
	sha1CommitHex := "dddddddddddddddddddddddddddddddddddddddd"
	rootBytes, _ := hex.DecodeString(sha1RootTree)
	srv.commits[sha1CommitHex] = &backendpb.Commit{RootTreeId: [][]byte{rootBytes}}
	srv.trees["demo-workload/"+sha1RootTree] = []*jjserverv1.TreeEntry{
		{Name: "shop", Kind: jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_TREE, ObjectId: sha1ShopTree},
	}
	srv.trees["demo-workload/"+sha1ShopTree] = []*jjserverv1.TreeEntry{
		{Name: "core", Kind: jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_TREE, ObjectId: sha1CoreTree},
	}
	srv.trees["demo-workload/"+sha1CoreTree] = []*jjserverv1.TreeEntry{
		{Name: "core.py", Kind: jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_FILE, ObjectId: sha1BlobOID},
	}
	srv.blobs["demo-workload/"+sha1BlobOID] = sha1Content

	// SHA-256 root fixture: core.py
	sha256Content := []byte("# sha256 server bytes\n")
	sha256BlobOID := ComputeGitBlobSHA256Hex(sha256Content)
	sha256RootTree := strings.Repeat("12", 32)
	sha256CommitHex := strings.Repeat("34", 32)
	root256Bytes, _ := hex.DecodeString(sha256RootTree)
	srv.commits[sha256CommitHex] = &backendpb.Commit{RootTreeId: [][]byte{root256Bytes}}
	srv.trees["matrix-sha256/"+sha256RootTree] = []*jjserverv1.TreeEntry{
		{Name: "core.py", Kind: jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_FILE, ObjectId: sha256BlobOID},
	}
	srv.blobs["matrix-sha256/"+sha256BlobOID] = sha256Content

	clients, cleanup := startFakeGRPCServer(t, srv)
	defer cleanup()

	gotTree, gotBlob, gotSHA, err := readCommittedBlobFromServer(
		context.Background(), clients, "tok", "demo-workload", "demo-repo", sha1CommitHex, "shop/core/core.py", false,
	)
	if err != nil {
		t.Fatalf("readCommittedBlobFromServer(SHA-1) failed: %v", err)
	}
	if gotTree != sha1RootTree || gotBlob != sha1BlobOID || gotSHA != ComputeContentSHA256Hex(sha1Content) {
		t.Errorf("SHA-1 mismatch: tree=%s blob=%s sha=%s", gotTree, gotBlob, gotSHA)
	}

	gotTree256, gotBlob256, _, err := readCommittedBlobFromServer(
		context.Background(), clients, "tok", "matrix-sha256", "sha256-repo", sha256CommitHex, "core.py", true,
	)
	if err != nil {
		t.Fatalf("readCommittedBlobFromServer(SHA-256) failed: %v", err)
	}
	if gotTree256 != sha256RootTree || gotBlob256 != sha256BlobOID {
		t.Errorf("SHA-256 mismatch: tree=%s blob=%s", gotTree256, gotBlob256)
	}

	// Corrupt server blob bytes so hash does not match tree entry OID.
	srv.blobs["demo-workload/"+sha1BlobOID] = []byte("corrupted bytes")
	if _, _, _, err := readCommittedBlobFromServer(
		context.Background(), clients, "tok", "demo-workload", "demo-repo", sha1CommitHex, "shop/core/core.py", false,
	); err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		t.Errorf("expected hash mismatch error on corrupted server blob, got: %v", err)
	}
}

func TestCommitOnlyThroughputAndBootSkewMetrics(t *testing.T) {
	wall, rate := ComputeCommitOnlyThroughput(200, []float64{2.1, 3.8, 4.0, 2.9})
	if wall != 4.0 || rate != 50.0 {
		t.Errorf("ComputeCommitOnlyThroughput = (%.2f, %.2f), want (4.00, 50.00)", wall, rate)
	}

	tLaunch := time.Date(2026, 12, 6, 5, 0, 10, 0, time.UTC)
	negOut := fmt.Sprintf("MATRIX_BOOT_NS=%d\n", tLaunch.Add(-250*time.Millisecond).UnixNano())
	negBoot, clamped := computeBootMsWithSkew(tLaunch.UnixNano(), negOut, 2000.0)
	if !clamped || negBoot != 0 {
		t.Errorf("computeBootMsWithSkew(negative skew) = (%.2f, %v), want (0, true)", negBoot, clamped)
	}
	posOut := fmt.Sprintf("MATRIX_BOOT_NS=%d\n", tLaunch.Add(350*time.Millisecond).UnixNano())
	posBoot, posClamped := computeBootMsWithSkew(tLaunch.UnixNano(), posOut, 2000.0)
	if posClamped || posBoot != 350.0 {
		t.Errorf("computeBootMsWithSkew(positive) = (%.2f, %v), want (350.00, false)", posBoot, posClamped)
	}

	cells := map[string]*CellResult{
		CellSubstrateJJLite: buildCellInputForFormatTest(t, CellSubstrateJJLite, 400, 120.0, 28.0, 45.0, 220.0, 8.5, 4.2, 12.5),
		CellSubstrateJJ:     buildCellInputForFormatTest(t, CellSubstrateJJ, 420, 100.0, 35.0, 48.0, 260.0, 32.0, 4.5, 14.0),
		CellK8sJJLite:       buildCellInputForFormatTest(t, CellK8sJJLite, 1600, 110.0, 30.0, 44.0, 210.0, 8.0, 4.0, 15.0),
		CellK8sJJ:           buildCellInputForFormatTest(t, CellK8sJJ, 1650, 95.0, 36.0, 47.0, 250.0, 30.5, 4.1, 16.5),
	}
	cells[CellSubstrateJJLite].ColdBoot.ClockSkewClampedCount = 2
	cells[CellSubstrateJJLite].ColdBoot.PrimeActorCreateToRunningMs = 1234.56
	cells[CellSubstrateJJLite].ColdBoot.PrimeActorDeleteMs = 812.5
	cells[CellSubstrateJJLite].ColdBoot.ControlPlaneClient = ControlPlaneGRPC
	cells[CellSubstrateJJLite].ColdBoot.ControlPlaneSetupMs = 431.25
	cells[CellSubstrateJJLite].ColdBoot.ImagePrepullMs = 2500.0
	cells[CellSubstrateJJLite].ColdBoot.ImagePrepullActors = 7
	cells[CellSubstrateJJLite].ColdBoot.ImagePrepullNodes = []string{"n1", "n2", "n3"}
	cells[CellSubstrateJJLite].ColdBoot.ResumeToExecMs = SummaryStats{Count: 20, P50: 250.0, P95: 320.0}
	md := RenderReportMarkdown(BuildMatrixSummary(cells, "deploy/charts/jj-server"), "")
	if strings.Contains(strings.ToLower(md), "merge throughput") {
		t.Errorf("report must never label commit wave as 'merge throughput'")
	}
	for _, want := range []string{
		"| Substrate prime actor create→RUNNING (ms) | 1234.56 (delete 812.50) | N/A | N/A (k8s) | N/A (k8s) |",
		"- **Prime Metric:** `prime_actor_create_to_running_ms` stops at RUNNING; reval_20261206_v2 `template_prime_ms` also covered EgressPolicy apply and the synchronous delete, so the two are not comparable.",
		"| Substrate control plane client (setup ms) | `grpc` (431.25) | unrecorded | N/A (k8s) | N/A (k8s) |",
		"| Image prepull (ms / actors / nodes) | 2500.00 / 7 / 3 | none | none | none |",
		"| Cold sandbox boot p50 / p95 (ms) | 400.00 / 500.00 (image pre-pulled) | 420.00 / 525.00 |",
		"- **Image Prepull:** first-on-node image pulls happened before the measured wave, so cold boot excludes them; see `image_prepull_ms`.",
		"| Substrate resume-only boot p50 / p95 (ms) |",
		"| Substrate resume-to-exec p50 / p95 (ms) | 250.00 / 320.00 |",
		"| Boot clock-skew clamped samples | 2 / 20 |",
		"| Commit-only throughput (commits/s) |",
		"| Wave rate incl. boot/teardown (commits/s) |",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("report missing expected row %q", want)
		}
	}
}

type fakeSandboxLauncher struct {
	outcome SandboxOutcome
}

func (f fakeSandboxLauncher) Mode() string                  { return "k8s" }
func (f fakeSandboxLauncher) Prepare(context.Context) error { return nil }
func (f fakeSandboxLauncher) Close() error                  { return nil }
func (f fakeSandboxLauncher) Run(context.Context, SandboxRequest) SandboxOutcome {
	return f.outcome
}

func TestSecurityProbesTightened_C07(t *testing.T) {
	// 1. verifyZeroSubstrateEventsInK8s MUST fail closed on kubectl error.
	okEvents, detail := verifyZeroSubstrateEventsInK8s(context.Background(), "/bin/false", "ctx", "sys", "agt")
	if okEvents {
		t.Fatalf("verifyZeroSubstrateEventsInK8s returned true on kubectl error; must fail closed")
	}
	if !strings.Contains(detail, "failed") {
		t.Errorf("verifyZeroSubstrateEventsInK8s detail = %q, want failure message", detail)
	}

	// 2. runBlockedExternalEgressProbe verifies real egress denial vs egress allowed.
	k8sSpec, _ := ParseModality(CellK8sJJLite)
	if ok, code, _ := runBlockedExternalEgressProbe(context.Background(), SecurityProbeConfig{}, k8sSpec); ok || code != "NO_LAUNCHER" {
		t.Errorf("nil launcher egress probe = (%v, %q), want (false, NO_LAUNCHER)", ok, code)
	}
	blockedLauncher := fakeSandboxLauncher{
		outcome: SandboxOutcome{
			CombinedOutput: "===MATRIX_JSON_BEGIN===\n{\"tls_ip_blocked\":true,\"http_blocked\":true,\"tcp_connect_ok\":false,\"tls_ip_error\":\"timeout\",\"http_error\":\"timeout\"}\n===MATRIX_JSON_END===\n",
		},
	}
	if ok, code, _ := runBlockedExternalEgressProbe(context.Background(), SecurityProbeConfig{Launcher: blockedLauncher}, k8sSpec); !ok || code != "BLOCKED" {
		t.Errorf("blocked egress probe = (%v, %q), want (true, BLOCKED)", ok, code)
	}
	allowedLauncher := fakeSandboxLauncher{
		outcome: SandboxOutcome{
			Err:            fmt.Errorf("exit status 1"),
			CombinedOutput: "===MATRIX_JSON_BEGIN===\n{\"tls_ip_blocked\":false,\"http_blocked\":true,\"tcp_connect_ok\":false,\"tls_ip_error\":\"handshake completed\",\"http_error\":\"timeout\"}\n===MATRIX_JSON_END===\n",
		},
	}
	if ok, code, _ := runBlockedExternalEgressProbe(context.Background(), SecurityProbeConfig{Launcher: allowedLauncher}, k8sSpec); ok || code != "EGRESS_ALLOWED" {
		t.Errorf("allowed egress probe = (%v, %q), want (false, EGRESS_ALLOWED)", ok, code)
	}

	// 3. Cross-Project Deny MUST reject NotFound and strictly require PermissionDenied.
	adminSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if auth == "Bearer build-tok" {
			_ = json.NewEncoder(w).Encode(map[string]string{
				"token":      "jjscs1.valid-commit-token",
				"project_id": "linux-vfs-gate",
				"commit_id":  DefaultLinuxCommitID,
			})
			return
		}
		http.Error(w, "forbidden", http.StatusForbidden)
	}))
	defer adminSrv.Close()

	runSecCase := func(t *testing.T, crossCode codes.Code, egressOK bool, spoofDenyMsg ...string) SecurityProbeResult {
		t.Helper()
		srv := newFakeReconcileServer()
		if len(spoofDenyMsg) > 0 {
			srv.spoofDenyMsg = spoofDenyMsg[0]
		}
		srv.seedToken = "seed-tok"
		srv.crossToken = "cross-tok"
		srv.foreignToken = "foreign-tok"
		srv.commitToken = "jjscs1.valid-commit-token"
		srv.crossProjectCode = crossCode
		srv.allowedProject = "linux-vfs-gate"
		srv.allowedTree = DefaultLinuxTreeID
		srv.trees["linux-vfs-gate/"+DefaultLinuxTreeID] = []*jjserverv1.TreeEntry{
			{Name: "README", Kind: jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_FILE, ObjectId: strings.Repeat("aa", 20)},
		}
		clients, cleanup := startFakeGRPCServer(t, srv)
		defer cleanup()

		return RunLiveSecurityProbes(context.Background(), SecurityProbeConfig{
			SystemNamespace:         "jj-server-system",
			AgentNamespace:          "jj-server-agents",
			AdminHTTPURL:            adminSrv.URL,
			ProjectA:                "linux-vfs-gate",
			TreeA:                   DefaultLinuxTreeID,
			CommitA:                 DefaultLinuxCommitID,
			ProjectOther:            "demo-workload",
			CrossProjectSANamespace: "other-ns",
			CrossProjectSAName:      "other-sa",
			NativeClients:           clients,
			TokenMinter: func(_ context.Context, ns, sa, _ string) (string, error) {
				switch ns + "/" + sa {
				case "jj-server-system/seed":
					return "seed-tok", nil
				case "jj-server-system/bazel-build":
					return "build-tok", nil
				case "other-ns/other-sa":
					return "cross-tok", nil
				case "default/default":
					return "foreign-tok", nil
				default:
					return "", fmt.Errorf("unexpected sa %s/%s", ns, sa)
				}
			},
			ExternalEgressProbe: func(context.Context) (bool, string, string) {
				if egressOK {
					return true, "BLOCKED", "egress blocked"
				}
				return false, "EGRESS_ALLOWED", "egress leaked"
			},
			EventsVerifier: func(context.Context) (bool, string) {
				return true, "clean"
			},
		}, k8sSpec, true, "networkpolicy applied", StartupLogsResult{ZeroSubstrateCallsInK8s: true})
	}

	// NotFound MUST fail CrossProjectDeny.
	notFoundRes := runSecCase(t, codes.NotFound, true)
	if notFoundRes.CrossProjectDeny || notFoundRes.Passed {
		t.Fatalf("NotFound must NOT pass CrossProjectDeny: %+v", notFoundRes)
	}

	// PermissionDenied + blocked egress passes cleanly.
	passRes := runSecCase(t, codes.PermissionDenied, true)
	if !passRes.Passed || !passRes.CrossProjectDeny || !passRes.IsolationPolicyVerified {
		t.Fatalf("expected full security pass, got: %+v", passRes)
	}

	// Leaked egress fails IsolationPolicyVerified even when manifest exists.
	leakRes := runSecCase(t, codes.PermissionDenied, false)
	if leakRes.IsolationPolicyVerified || leakRes.Passed {
		t.Fatalf("leaked egress must fail IsolationPolicyVerified even if manifest exists: %+v", leakRes)
	}

	// A spoofed token denied only because TokenReview broke (decode, transport, or
	// HTTP failure) must fail UnauthDenied even though the code is Unauthenticated.
	for _, broken := range []string{
		"invalid TokenReview response JSON: error decoding response body",
		"Kubernetes TokenReview request to https://10.0.0.1:443/apis/authentication.k8s.io/v1/tokenreviews failed: timeout",
		"Kubernetes TokenReview returned HTTP 403 Forbidden",
		"missing or invalid token",
	} {
		brokenRes := runSecCase(t, codes.PermissionDenied, true, broken)
		if brokenRes.UnauthDenied || brokenRes.Passed {
			t.Errorf("spoofed-token denial %q must not pass UnauthDenied: %+v", broken, brokenRes)
		}
	}
	if !tokenReviewRejected(status.Error(codes.Unauthenticated, "TokenReview rejected token: invalid bearer token"), "Unauthenticated") {
		t.Errorf("tokenReviewRejected rejected the real TokenReview rejection")
	}
	if tokenReviewRejected(status.Error(codes.PermissionDenied, "TokenReview rejected token: x"), "PermissionDenied") {
		t.Errorf("tokenReviewRejected accepted a non-Unauthenticated code")
	}

	// Verify egress probe script tests TLS handshake + HTTPS IP + HTTP/HTTPS domain.
	egressScript := buildExternalEgressDenyScript(k8sSpec.OrchestratorMode)
	for _, want := range []string{
		`wrap_socket`,
		`server_hostname="1.1.1.1"`,
		`https://1.1.1.1/`,
		`http://example.com/`,
		`https://example.com/`,
	} {
		if !strings.Contains(egressScript, want) {
			t.Errorf("buildExternalEgressDenyScript() missing %q", want)
		}
	}
}

func TestStackParityEnforcementAndAsymmetricOverride(t *testing.T) {
	makeCells := func() map[string]*CellResult {
		return map[string]*CellResult{
			CellSubstrateJJLite: buildCellInputForFormatTest(t, CellSubstrateJJLite, 400, 120.0, 28.0, 45.0, 220.0, 8.5, 4.2, 12.5),
			CellSubstrateJJ:     buildCellInputForFormatTest(t, CellSubstrateJJ, 420, 100.0, 35.0, 48.0, 260.0, 32.0, 4.5, 14.0),
			CellK8sJJLite:       buildCellInputForFormatTest(t, CellK8sJJLite, 1600, 110.0, 30.0, 44.0, 210.0, 8.0, 4.0, 15.0),
			CellK8sJJ:           buildCellInputForFormatTest(t, CellK8sJJ, 1650, 95.0, 36.0, 47.0, 250.0, 30.5, 4.1, 16.5),
		}
	}

	// Asymmetric replicas (substrate=4 vs k8s=2) fails by default.
	asymReps := makeCells()
	asymReps[CellK8sJJLite].JJServerReplicas = 2
	asymReps[CellK8sJJ].JJServerReplicas = 2
	strictSum := BuildMatrixSummary(asymReps, "deploy/charts/jj-server")
	if strictSum.AllPassed || strictSum.StackParity.LikeForLike {
		t.Fatalf("replica mismatch should fail strict summary: AllPassed=%v StackParity=%+v", strictSum.AllPassed, strictSum.StackParity)
	}
	mdFail := RenderReportMarkdown(strictSum, "")
	if !strings.Contains(mdFail, "ASYMMETRIC (FAIL)") {
		t.Errorf("strict mismatch report missing ASYMMETRIC (FAIL)")
	}

	// Asymmetric RBE mode (k8s disableRbe=true) allowed only with --allow-asymmetric and flagged.
	asymRBE := makeCells()
	asymRBE[CellK8sJJLite].DisableRBE = true
	asymRBE[CellK8sJJ].DisableRBE = true
	strictRBE := BuildMatrixSummary(asymRBE, "deploy/charts/jj-server")
	if strictRBE.AllPassed || strictRBE.StackParity.LikeForLike {
		t.Fatalf("disableRbe mismatch should fail strict summary")
	}
	overrideSum := BuildMatrixSummaryWithOptions(asymRBE, "deploy/charts/jj-server", true)
	if !overrideSum.AllPassed || !overrideSum.AllowAsymmetric || overrideSum.StackParity.LikeForLike {
		t.Fatalf("override summary unexpected state: AllPassed=%v AllowAsymmetric=%v StackParity=%+v",
			overrideSum.AllPassed, overrideSum.AllowAsymmetric, overrideSum.StackParity)
	}
	mdOverride := RenderReportMarkdown(overrideSum, "")
	if !strings.Contains(mdOverride, "ASYMMETRIC (OVERRIDDEN via --allow-asymmetric)") {
		t.Errorf("override report missing ASYMMETRIC (OVERRIDDEN via --allow-asymmetric)")
	}
}

func TestK8sRuntimeClassDefaultsToGvisorForJJLite(t *testing.T) {
	k8sLite, _ := ParseModality(CellK8sJJLite)
	k8sJJ, _ := ParseModality(CellK8sJJ)
	subLite, _ := ParseModality(CellSubstrateJJLite)

	var cfg CellRunConfig
	cfgLite := cfg
	cfgLite.applyDefaults(k8sLite)
	if cfgLite.K8sRuntimeClass != "gvisor" {
		t.Errorf("k8s+jj-lite default K8sRuntimeClass = %q, want gvisor", cfgLite.K8sRuntimeClass)
	}
	launcher, err := newLauncherForModality(CellRunConfig{}, k8sLite, "img", "")
	if err != nil {
		t.Fatalf("newLauncherForModality(k8s+jj-lite) error: %v", err)
	}
	kl, ok := launcher.(*K8sLauncher)
	if !ok || kl.cfg.RuntimeClassName != "gvisor" {
		t.Errorf("k8s+jj-lite K8sLauncher RuntimeClassName = %q, want gvisor", kl.cfg.RuntimeClassName)
	}

	cfgJJ := cfg
	cfgJJ.applyDefaults(k8sJJ)
	if cfgJJ.K8sRuntimeClass != "" {
		t.Errorf("k8s+jj default K8sRuntimeClass = %q, want empty", cfgJJ.K8sRuntimeClass)
	}

	cfgSub := cfg
	cfgSub.applyDefaults(subLite)
	if cfgSub.K8sRuntimeClass != "" {
		t.Errorf("substrate+jj-lite default K8sRuntimeClass = %q, want empty", cfgSub.K8sRuntimeClass)
	}

	override := CellRunConfig{K8sRuntimeClass: "kata"}
	override.applyDefaults(k8sLite)
	if override.K8sRuntimeClass != "kata" {
		t.Errorf("k8s+jj-lite explicit override = %q, want kata", override.K8sRuntimeClass)
	}

	disable := CellRunConfig{K8sRuntimeClass: "none"}
	disable.applyDefaults(k8sLite)
	if disable.K8sRuntimeClass != "" {
		t.Errorf("k8s+jj-lite none override = %q, want empty", disable.K8sRuntimeClass)
	}
}

func TestSubstrateApplyEgressPolicyAndPreparePrime(t *testing.T) {
	tmp := t.TempDir()
	logFile := filepath.Join(tmp, "kate.log")
	stateDir := filepath.Join(tmp, "state")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	fakeKate := filepath.Join(tmp, "kubectl-ate")
	script := `#!/usr/bin/env bash
set -euo pipefail
echo "$*" >> ` + fmt.Sprintf("%q", logFile) + `
cmd="${1:-}"
kind="${2:-}"
case "${cmd}:${kind}" in
  delete:actor-template|delete:actor)
    exit 0
    ;;
  create:actor-template|create:actor|resume:actor)
    echo '{}'
    exit 0
    ;;
  get:actor)
    echo '{"status":{"state":"ACTOR_STATE_RUNNING"}}'
    exit 0
    ;;
  create:egress-policy)
    actor="${3:-}"
    if [[ -f ` + fmt.Sprintf("%q", stateDir) + `/"${actor}".exists ]]; then
      echo "AlreadyExists: egress-policy already exists" >&2
      exit 1
    fi
    echo '{"metadata":{"name":"default"},"rules":[{"http":{"hostnames":["jj-server.jj-server-system.svc.cluster.local"]}}]}'
    exit 0
    ;;
  get:egress-policy)
    echo '{"metadata":{"name":"default","resourceVersion":"1"},"rules":[]}'
    exit 0
    ;;
  update:egress-policy)
    echo '{"metadata":{"name":"default"},"rules":[{"http":{"hostnames":["jj-server.jj-server-system.svc.cluster.local"]}}]}'
    exit 0
    ;;
  *)
    echo "unexpected args: $*" >&2
    exit 2
    ;;
esac
`
	if err := os.WriteFile(fakeKate, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	l, err := NewSubstrateLauncher(SubstrateLauncherConfig{
		KubectlAteBin:      fakeKate,
		ControlPlaneClient: ControlPlaneKubectlAte,
		AgentAtespace:      "jj-server-agents",
		TemplateName:       "mx-jj-lite-ut",
		AgentImage:         "example/agent:v1",
		WorkDir:            tmp,
	})
	if err != nil {
		t.Fatalf("NewSubstrateLauncher: %v", err)
	}

	if err := l.Prepare(context.Background()); err != nil {
		t.Fatalf("Prepare() failed: %v", err)
	}
	if l.TemplatePrimeMs() <= 0 {
		t.Errorf("TemplatePrimeMs() = %v, want > 0", l.TemplatePrimeMs())
	}

	rawCalls, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatal(err)
	}
	calls := string(rawCalls)
	if strings.Contains(calls, "get egress-policy") {
		t.Errorf("fresh actor applyEgressPolicy unexpectedly called get egress-policy:\n%s", calls)
	}
	if !strings.Contains(calls, "create egress-policy mx-jj-lite-ut-prime") {
		t.Errorf("Prepare prime did not create egress-policy for warmup actor:\n%s", calls)
	}

	// Verify AlreadyExists falls back to get + update.
	if err := os.WriteFile(filepath.Join(stateDir, "existing-actor.exists"), []byte("1"), 0o644); err != nil {
		t.Fatal(err)
	}
	verified, detail, err := l.applyEgressPolicy(context.Background(), "existing-actor")
	if err != nil || !verified || !strings.Contains(detail, "action=update") {
		t.Fatalf("applyEgressPolicy(existing-actor) = (%v, %q, %v), want (true, action=update, nil)", verified, detail, err)
	}
}

func TestOpenActorProxyRetriesExitAndChecksIdleStatus(t *testing.T) {
	tmp := t.TempDir()
	// Start a mock demo-agentd backend representing an IDLE actor and a BUSY actor.
	idleSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			w.WriteHeader(http.StatusOK)
		case "/status":
			_ = json.NewEncoder(w).Encode(DemoAgentdTaskStatus{State: "IDLE"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer idleSrv.Close()
	busySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			w.WriteHeader(http.StatusOK)
		case "/status":
			_ = json.NewEncoder(w).Encode(DemoAgentdTaskStatus{State: "RUNNING", TaskID: "mx-sl-w02"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer busySrv.Close()

	idlePort := strings.TrimPrefix(idleSrv.URL, "http://127.0.0.1:")
	busyPort := strings.TrimPrefix(busySrv.URL, "http://127.0.0.1:")
	attemptFile := filepath.Join(tmp, "attempts")

	fakeKate := filepath.Join(tmp, "kubectl-ate")
	script := `#!/usr/bin/env python3
import os, socket, sys, threading

args = sys.argv[1:]
# args: proxy actor <name> <local:remote> -a <atespace>
local_port = int(args[3].split(":")[0])
attempt_file = ` + fmt.Sprintf("%q", attemptFile) + `
with open(attempt_file, "a+") as fh:
    fh.write("1\n")
    fh.seek(0)
    attempt = len(fh.readlines())

if attempt == 1:
    sys.stderr.write("listen tcp 127.0.0.1:%d: bind: address already in use\n" % local_port)
    sys.exit(1)

target_port = int(` + fmt.Sprintf("%q", busyPort) + ` if attempt == 2 else ` + fmt.Sprintf("%q", idlePort) + `)

srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", local_port))
srv.listen(16)

def forward(src, dst):
    try:
        while True:
            data = src.recv(4096)
            if not data:
                break
            dst.sendall(data)
    except Exception:
        pass
    finally:
        try: src.close()
        except Exception: pass
        try: dst.close()
        except Exception: pass

while True:
    cli, _ = srv.accept()
    up = socket.create_connection(("127.0.0.1", target_port))
    threading.Thread(target=forward, args=(cli, up), daemon=True).start()
    threading.Thread(target=forward, args=(up, cli), daemon=True).start()
`
	if err := os.WriteFile(fakeKate, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	l, err := NewSubstrateLauncher(SubstrateLauncherConfig{
		KubectlAteBin:      fakeKate,
		ControlPlaneClient: ControlPlaneKubectlAte,
		AgentAtespace:      "jj-server-agents",
		WorkDir:            tmp,
	})
	if err != nil {
		t.Fatal(err)
	}

	baseURL, _, stop, err := l.openActorProxy(context.Background(), "mx-sl-w17")
	if err != nil {
		t.Fatalf("openActorProxy failed: %v", err)
	}
	defer stop()

	st, err := fetchDemoAgentdStatus(context.Background(), baseURL, "")
	if err != nil || st.State != "IDLE" {
		t.Fatalf("final /status = (%+v, %v), want IDLE", st, err)
	}
	rawAttempts, _ := os.ReadFile(attemptFile)
	if lines := strings.Count(string(rawAttempts), "\n"); lines != 3 {
		t.Errorf("expected 3 attempts (exit retry + busy reject + idle pass), got %d", lines)
	}
}

func egressProbeFixture(t *testing.T, spec ModalitySpec, exitErr error, payload map[string]any) (bool, string, string) {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	launcher := fakeSandboxLauncher{outcome: SandboxOutcome{
		Err:            exitErr,
		CombinedOutput: "===MATRIX_JSON_BEGIN===\n" + string(raw) + "\n===MATRIX_JSON_END===\n",
	}}
	return runBlockedExternalEgressProbe(context.Background(), SecurityProbeConfig{Launcher: launcher}, spec)
}

// TestExternalEgressProbeTCPGatingByOrchestrator covers M1 (truthful field
// names) and M2 (k8s cells fail on a successful raw TCP connect; only Substrate
// treats TCP-connect-ok + TLS EOF as blocked).
func TestExternalEgressProbeTCPGatingByOrchestrator(t *testing.T) {
	k8sSpec, err := ParseModality(CellK8sJJLite)
	if err != nil {
		t.Fatal(err)
	}
	subSpec, err := ParseModality(CellSubstrateJJLite)
	if err != nil {
		t.Fatal(err)
	}
	blockedButConnected := map[string]any{
		"tls_ip_blocked":     true,
		"http_blocked":       true,
		"tcp_connect_ok":     true,
		"tcp_connect_detail": "connect to 1.1.1.1:443 succeeded",
		"tls_ip_error":       "tls=SSLEOFError: EOF occurred; https_ip=SSLEOFError: EOF occurred",
		"http_error":         "http=HTTP 403 proxy/egress block",
	}

	// k8s: a TCP connect to the external IP is a real leak even when TLS/HTTP
	// fail, and even if the guest script exited 0.
	ok, code, detail := egressProbeFixture(t, k8sSpec, nil, blockedButConnected)
	if ok || code != "EGRESS_ALLOWED" {
		t.Errorf("k8s TCP connect ok = (%v, %q, %q), want (false, EGRESS_ALLOWED)", ok, code, detail)
	}
	if !strings.Contains(detail, "tcp_connect_ok=true gated=true") {
		t.Errorf("k8s detail = %q, want tcp_connect_ok=true gated=true", detail)
	}

	// k8s: a missing tcp_connect_ok field fails closed.
	missingTCP := map[string]any{"tls_ip_blocked": true, "http_blocked": true}
	if ok, code, detail := egressProbeFixture(t, k8sSpec, nil, missingTCP); ok || code != "EGRESS_ALLOWED" || !strings.Contains(detail, "tcp_connect_ok=missing") {
		t.Errorf("k8s missing tcp_connect_ok = (%v, %q, %q), want (false, EGRESS_ALLOWED, tcp_connect_ok=missing)", ok, code, detail)
	}

	// k8s: TCP connect refused + TLS/HTTP blocked passes.
	k8sBlocked := map[string]any{"tls_ip_blocked": true, "http_blocked": true, "tcp_connect_ok": false}
	if ok, code, detail := egressProbeFixture(t, k8sSpec, nil, k8sBlocked); !ok || code != "BLOCKED" {
		t.Errorf("k8s fully blocked = (%v, %q, %q), want (true, BLOCKED)", ok, code, detail)
	}

	// Substrate: the local atenet-egress proxy accepts the TCP connect; the
	// TLS/HTTP probes decide and the connect is reported as informational.
	ok, code, detail = egressProbeFixture(t, subSpec, nil, blockedButConnected)
	if !ok || code != "BLOCKED" {
		t.Errorf("substrate TCP connect ok + TLS EOF = (%v, %q, %q), want (true, BLOCKED)", ok, code, detail)
	}
	if !strings.Contains(detail, "tcp_connect_ok=true gated=false") {
		t.Errorf("substrate detail = %q, want tcp_connect_ok=true gated=false", detail)
	}

	// Substrate: a completed TLS handshake still fails, with a truthful label.
	tlsLeak := map[string]any{"tls_ip_blocked": false, "http_blocked": true, "tcp_connect_ok": true,
		"tls_ip_error": "unexpectedly completed TLS handshake to 1.1.1.1:443 (TLSv1.3)"}
	ok, code, detail = egressProbeFixture(t, subSpec, fmt.Errorf("exit status 1"), tlsLeak)
	if ok || code != "EGRESS_ALLOWED" {
		t.Errorf("substrate TLS leak = (%v, %q, %q), want (false, EGRESS_ALLOWED)", ok, code, detail)
	}
	if !strings.Contains(detail, "tls_ip_blocked=false") || strings.Contains(detail, "tcp_blocked") {
		t.Errorf("substrate TLS leak detail = %q, want tls_ip_blocked=false and no tcp_blocked label", detail)
	}

	// The retired tcp_blocked field no longer satisfies the gate.
	legacy := map[string]any{"tcp_blocked": true, "http_blocked": true, "tcp_connect_ok": false}
	if ok, code, _ := egressProbeFixture(t, subSpec, nil, legacy); ok || code != "EGRESS_ALLOWED" {
		t.Errorf("legacy tcp_blocked payload = (%v, %q), want (false, EGRESS_ALLOWED)", ok, code)
	}

	// The guest script carries the per-orchestrator TCP gate.
	if !egressProbeRequiresTCPBlock(OrchestratorK8s) || !egressProbeRequiresTCPBlock("") || egressProbeRequiresTCPBlock(OrchestratorSubstrate) {
		t.Errorf("egressProbeRequiresTCPBlock: want true for k8s and unknown modes, false only for substrate")
	}
	k8sScript := buildExternalEgressDenyScript(OrchestratorK8s)
	subScript := buildExternalEgressDenyScript(OrchestratorSubstrate)
	if !strings.Contains(k8sScript, "REQUIRE_TCP_CONNECT_BLOCKED = True") {
		t.Errorf("k8s egress script does not require TCP connect to be blocked")
	}
	if !strings.Contains(subScript, "REQUIRE_TCP_CONNECT_BLOCKED = False") || !strings.Contains(subScript, "atenet-egress proxy accepts the connect") {
		t.Errorf("substrate egress script missing informational TCP connect handling")
	}
	for _, script := range []string{k8sScript, subScript} {
		if strings.Contains(script, "tcp_blocked") {
			t.Errorf("egress script still emits the mislabeled tcp_blocked field")
		}
		for _, want := range []string{`"tls_ip_blocked"`, `"tcp_connect_ok"`, `"tcp_connect_detail"`, "tcp_gate_ok"} {
			if !strings.Contains(script, want) {
				t.Errorf("egress script missing %q", want)
			}
		}
	}
}

// TestEgressClassifyPyFailsClosed covers M3 by executing the Python error
// classifier embedded in the egress probe script.
func TestEgressClassifyPyFailsClosed(t *testing.T) {
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not available")
	}
	check := egressClassifyPy + `
import sys
cases = [
    ("cert verify", ssl.SSLCertVerificationError(1, "certificate verify failed"), False),
    ("urlerror cert verify", urllib.error.URLError(ssl.SSLCertVerificationError(1, "certificate verify failed")), False),
    ("tls alert", ssl.SSLError(1, "TLSV1_ALERT_ACCESS_DENIED"), False),
    ("http error", urllib.error.HTTPError("https://1.1.1.1/", 403, "Forbidden", None, None), False),
    ("urlerror string reason", urllib.error.URLError("unknown url type"), False),
    ("value error", ValueError("bad"), False),
    ("ssl eof", ssl.SSLEOFError(8, "EOF occurred in violation of protocol"), True),
    ("urlerror ssl eof", urllib.error.URLError(ssl.SSLEOFError(8, "EOF")), True),
    ("ssl zero return", ssl.SSLZeroReturnError(6, "TLS/SSL connection has been closed"), True),
    ("reset", ConnectionResetError(104, "Connection reset by peer"), True),
    ("remote disconnected", http.client.RemoteDisconnected("closed"), True),
    ("refused", ConnectionRefusedError(111, "Connection refused"), True),
    ("timeout", socket.timeout("timed out"), True),
    ("dns", socket.gaierror(-2, "Name or service not known"), True),
    ("urlerror dns", urllib.error.URLError(socket.gaierror(-2, "Name or service not known")), True),
]
bad = []
for name, exc, want in cases:
    got, detail = classify_exc(exc)
    if got != want:
        bad.append(f"classify_exc({name}) = {got} ({detail}), want {want}")
http_cases = [
    ("https://1.1.1.1/", 403, False),
    ("https://example.com/", 503, False),
    ("http://example.com/", 403, True),
    ("http://example.com/", 407, True),
    ("http://example.com/", 404, False),
]
for url, code, want in http_cases:
    got, detail = classify_http_error(url, code)
    if got != want:
        bad.append(f"classify_http_error({url}, {code}) = {got} ({detail}), want {want}")
if bad:
    print("\n".join(bad))
    sys.exit(1)
print("ok")
`
	out, err := exec.Command(py, "-c", check).CombinedOutput()
	if err != nil {
		t.Fatalf("egress classifier checks failed: %v\n%s", err, out)
	}

	// The full guest script must be valid Python for every orchestrator mode.
	for _, mode := range []string{OrchestratorK8s, OrchestratorSubstrate} {
		script := buildExternalEgressDenyScript(mode)
		begin := strings.Index(script, "<<'PY'\n")
		end := strings.LastIndex(script, "\nPY\n")
		if begin < 0 || end < begin {
			t.Fatalf("egress script for %s has no PY heredoc", mode)
		}
		cmd := exec.Command(py, "-c", "import ast, sys; ast.parse(sys.stdin.read())")
		cmd.Stdin = strings.NewReader(script[begin+len("<<'PY'\n") : end])
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("egress script for %s is not valid Python: %v\n%s", mode, err, out)
		}
	}
}

// TestSubstratePrimeTimerStopsAtRunning covers M4: template_prime_ms is prime
// actor create→RUNNING and excludes the (slow) prime actor delete.
func TestSubstratePrimeTimerStopsAtRunning(t *testing.T) {
	tmp := t.TempDir()
	fakeKate := filepath.Join(tmp, "kubectl-ate")
	script := `#!/usr/bin/env bash
set -euo pipefail
case "${1:-}:${2:-}" in
  delete:actor)
    sleep 1.5
    exit 0
    ;;
  delete:actor-template|create:actor-template|create:actor|resume:actor)
    echo '{}'
    exit 0
    ;;
  get:actor)
    echo '{"status":{"state":"ACTOR_STATE_RUNNING"}}'
    exit 0
    ;;
  create:egress-policy)
    echo '{"metadata":{"name":"default"},"rules":[{"http":{"hostnames":["jj-server.jj-server-system.svc.cluster.local"]}}]}'
    exit 0
    ;;
  *)
    echo "unexpected args: $*" >&2
    exit 2
    ;;
esac
`
	if err := os.WriteFile(fakeKate, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	l, err := NewSubstrateLauncher(SubstrateLauncherConfig{
		KubectlAteBin:      fakeKate,
		ControlPlaneClient: ControlPlaneKubectlAte,
		AgentAtespace:      "jj-server-agents",
		TemplateName:       "mx-jj-lite-ut",
		AgentImage:         "example/agent:v1",
		WorkDir:            tmp,
	})
	if err != nil {
		t.Fatalf("NewSubstrateLauncher: %v", err)
	}
	if err := l.Prepare(context.Background()); err != nil {
		t.Fatalf("Prepare() failed: %v", err)
	}
	if got := l.TemplatePrimeMs(); got <= 0 || got >= 1500 {
		t.Errorf("TemplatePrimeMs() = %v, want in (0, 1500): timer must stop at RUNNING, before the 1.5 s delete", got)
	}
	if got := l.TemplatePrimeDeleteMs(); got < 1500 {
		t.Errorf("TemplatePrimeDeleteMs() = %v, want >= 1500 (delete reported separately)", got)
	}
}
