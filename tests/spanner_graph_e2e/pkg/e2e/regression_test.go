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
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	backendpb "jjserver.io/jjserver/proto/gen/go/commit_store/backend"
	opstorepb "jjserver.io/jjserver/proto/gen/go/commit_store/op_store"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/config"
)

func TestProbe3ServerGraphEndpoints(t *testing.T) {
	c1 := strings.Repeat("11", 20)
	c2 := strings.Repeat("22", 20)
	c3 := strings.Repeat("33", 20)
	rootTree := strings.Repeat("44", 20)
	blobOID := strings.Repeat("55", 20)

	var seenPaths []string
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-sa-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		mu.Lock()
		seenPaths = append(seenPaths, r.URL.Path)
		mu.Unlock()
		switch r.URL.Path {
		case "/graph/ancestors":
			if r.URL.Query().Get("project_id") != "demo-workload" || r.URL.Query().Get("commit_id") != c3 {
				http.Error(w, "bad query params", http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(ServerGraphResponse{
				Backend:  "spanner-graph",
				Query:    "ancestors",
				QueryMs:  3.45,
				RowCount: 2,
				IDs:      []string{c1, c2},
			})
		case "/graph/tree-objects":
			if r.URL.Query().Get("project_id") != "demo-workload" || r.URL.Query().Get("tree_id") != rootTree {
				http.Error(w, "bad tree params", http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(ServerGraphResponse{
				Backend:  "spanner-graph",
				Query:    "tree_objects",
				QueryMs:  5.12,
				RowCount: 2,
				IDs:      []string{rootTree, blobOID},
			})
		case "/graph/commit-parents":
			if r.URL.Query().Get("project_id") != "demo-workload" || r.URL.Query().Get("commit_id") != c3 {
				http.Error(w, "bad parent params", http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(ServerGraphResponse{
				Backend:  "spanner-graph",
				Query:    "commit_parents",
				QueryMs:  1.87,
				RowCount: 1,
				IDs:      []string{c2},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	probes, reasons := runProbe3ServerGraphTraversals(
		context.Background(), srv.URL, "test-sa-token",
		"JjServerMetadataGraph", "demo-workload", c3, rootTree,
		[]string{c1, c2, c3}, blobOID,
	)
	if len(reasons) != 0 {
		t.Fatalf("expected 0 reasons, got: %v", reasons)
	}
	if len(probes) != 3 {
		t.Fatalf("expected 3 server graph probes, got %d", len(probes))
	}
	if probes[0].Name != "server_graph_ancestors" || !probes[0].Passed || probes[0].LatencyMs != 3.45 {
		t.Errorf("unexpected ancestors probe: %+v", probes[0])
	}
	if probes[1].Name != "server_graph_tree_objects" || !probes[1].Passed || probes[1].LatencyMs != 5.12 {
		t.Errorf("unexpected tree_objects probe: %+v", probes[1])
	}
	if probes[2].Name != "server_graph_commit_parents" || !probes[2].Passed || probes[2].LatencyMs != 1.87 {
		t.Errorf("unexpected commit_parents probe: %+v", probes[2])
	}

	// Missing expected blob OID MUST fail /graph/tree-objects.
	badProbes, badReasons := runProbe3ServerGraphTraversals(
		context.Background(), srv.URL, "test-sa-token",
		"JjServerMetadataGraph", "demo-workload", c3, rootTree,
		[]string{c1, c2, c3}, strings.Repeat("ff", 20),
	)
	if badProbes[1].Passed || len(badReasons) == 0 {
		t.Fatalf("expected tree_objects probe to fail when committed blob OID missing: probe=%+v reasons=%v", badProbes[1], badReasons)
	}

	// Bad auth token MUST fail all 3 endpoints closed.
	unauthProbes, unauthReasons := runProbe3ServerGraphTraversals(
		context.Background(), srv.URL, "wrong-token",
		"JjServerMetadataGraph", "demo-workload", c3, rootTree,
		[]string{c1, c2, c3}, blobOID,
	)
	for _, p := range unauthProbes {
		if p.Passed {
			t.Errorf("probe %s unexpectedly passed with bad auth token", p.Name)
		}
	}
	if len(unauthReasons) != 3 {
		t.Errorf("expected 3 failure reasons on 401, got %d: %v", len(unauthReasons), unauthReasons)
	}
}

type fakeSpannerGRPCServer struct {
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
}

type fakeSpannerWorkspacesServer struct {
	jjserverv1.UnimplementedWorkspacesServer
	srv *fakeSpannerGRPCServer
}

func newFakeSpannerGRPCServer() *fakeSpannerGRPCServer {
	return &fakeSpannerGRPCServer{
		commits: make(map[string]*backendpb.Commit),
		views:   make(map[string]*opstorepb.View),
		ops:     make(map[string]*opstorepb.Operation),
		opHeads: make(map[string][][]byte),
		trees:   make(map[string][]*jjserverv1.TreeEntry),
		blobs:   make(map[string][]byte),
	}
}

func (f *fakeSpannerGRPCServer) EnsureRepository(_ context.Context, req *jjserverv1.EnsureRepositoryRequest) (*jjserverv1.EnsureRepositoryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.opHeads[req.GetRepoId()]; !ok {
		f.opHeads[req.GetRepoId()] = [][]byte{make([]byte, 16)}
	}
	return &jjserverv1.EnsureRepositoryResponse{ProjectId: req.GetProjectId(), RepoId: req.GetRepoId(), Created: true}, nil
}

func (f *fakeSpannerGRPCServer) ReadCommit(_ context.Context, req *backendpb.ReadCommitRequest) (*backendpb.ReadCommitResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.commits[hex.EncodeToString(req.GetCommitId())]
	if !ok {
		return nil, status.Error(codes.NotFound, "commit not found")
	}
	return &backendpb.ReadCommitResponse{Commit: c}, nil
}

func (f *fakeSpannerGRPCServer) WriteCommit(_ context.Context, req *backendpb.WriteCommitRequest) (*backendpb.WriteCommitResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sum := sha256.Sum256([]byte(req.GetRepoId() + ":" + req.GetCommit().GetDescription() + ":" + hex.EncodeToString(req.GetCommit().GetChangeId())))
	id := sum[:20]
	f.commits[hex.EncodeToString(id)] = req.GetCommit()
	return &backendpb.WriteCommitResponse{CommitId: id}, nil
}

func (f *fakeSpannerGRPCServer) WriteView(_ context.Context, req *opstorepb.WriteViewRequest) (*opstorepb.WriteViewResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var buf bytes.Buffer
	buf.WriteString(req.GetRepoId())
	for _, h := range req.GetView().GetHeadIds() {
		buf.Write(h)
	}
	sum := sha256.Sum256(buf.Bytes())
	id := sum[:16]
	f.views[hex.EncodeToString(id)] = req.GetView()
	return &opstorepb.WriteViewResponse{ViewId: id}, nil
}

func (f *fakeSpannerGRPCServer) ReadView(_ context.Context, req *opstorepb.ReadViewRequest) (*opstorepb.ReadViewResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.views[hex.EncodeToString(req.GetViewId())]
	if !ok {
		return nil, status.Error(codes.NotFound, "view not found")
	}
	return &opstorepb.ReadViewResponse{ViewId: req.GetViewId(), View: v}, nil
}

func (f *fakeSpannerGRPCServer) WriteOperation(_ context.Context, req *opstorepb.WriteOperationRequest) (*opstorepb.WriteOperationResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sum := sha256.Sum256([]byte(req.GetRepoId() + ":" + hex.EncodeToString(req.GetOperation().GetViewId()) + ":" + req.GetOperation().GetMetadata().GetDescription()))
	id := sum[:16]
	f.ops[hex.EncodeToString(id)] = req.GetOperation()
	return &opstorepb.WriteOperationResponse{OperationId: id}, nil
}

func (f *fakeSpannerGRPCServer) ReadOperation(_ context.Context, req *opstorepb.ReadOperationRequest) (*opstorepb.ReadOperationResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	op, ok := f.ops[hex.EncodeToString(req.GetOperationId())]
	if !ok {
		return nil, status.Error(codes.NotFound, "op not found")
	}
	return &opstorepb.ReadOperationResponse{Operation: op}, nil
}

func (f *fakeSpannerGRPCServer) GetOpHeads(_ context.Context, req *opstorepb.GetOpHeadsRequest) (*opstorepb.GetOpHeadsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failGetOpHeads {
		return nil, status.Error(codes.Unavailable, "injected GetOpHeads error")
	}
	heads := f.opHeads[req.GetRepoId()]
	out := make([][]byte, len(heads))
	copy(out, heads)
	return &opstorepb.GetOpHeadsResponse{OpHeadIds: out}, nil
}

func (f *fakeSpannerGRPCServer) UpdateOpHeads(_ context.Context, req *opstorepb.UpdateOpHeadsRequest) (*opstorepb.UpdateOpHeadsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cur := f.opHeads[req.GetRepoId()]
	remove := make(map[string]bool)
	for _, o := range req.GetOldOpHeadIds() {
		remove[hex.EncodeToString(o)] = true
	}
	var next [][]byte
	seen := make(map[string]bool)
	for _, h := range cur {
		hx := hex.EncodeToString(h)
		if !remove[hx] && !seen[hx] {
			seen[hx] = true
			next = append(next, h)
		}
	}
	nh := hex.EncodeToString(req.GetNewOpHeadId())
	if !seen[nh] {
		next = append(next, req.GetNewOpHeadId())
	}
	f.opHeads[req.GetRepoId()] = next
	return &opstorepb.UpdateOpHeadsResponse{CurrentOpHeadIds: next}, nil
}

func (f *fakeSpannerGRPCServer) ReconcileOpHeads(_ context.Context, req *jjserverv1.ReconcileOpHeadsRequest) (*jjserverv1.ReconcileOpHeadsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	heads := f.opHeads[req.GetRepoId()]
	if f.forceNoOpReconcile || len(heads) <= 1 {
		var winner []byte
		if len(heads) > 0 {
			winner = heads[0]
		}
		return &jjserverv1.ReconcileOpHeadsResponse{OpHeadId: winner, Reconciled: false, MergedHeadCount: 1}, nil
	}
	var merged [][]byte
	seen := make(map[string]bool)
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
			if !seen[ch] {
				seen[ch] = true
				merged = append(merged, cid)
			}
		}
	}
	if f.dropSiblingCommit && len(merged) > 1 {
		merged = merged[:len(merged)-1]
	}
	vSum := sha256.Sum256([]byte("sg-merged-v:" + req.GetRepoId()))
	vID := vSum[:16]
	f.views[hex.EncodeToString(vID)] = &opstorepb.View{HeadIds: merged}
	oSum := sha256.Sum256([]byte("sg-merged-o:" + req.GetRepoId()))
	oID := oSum[:16]
	f.ops[hex.EncodeToString(oID)] = &opstorepb.Operation{ViewId: vID, Parents: heads}
	f.opHeads[req.GetRepoId()] = [][]byte{oID}
	return &jjserverv1.ReconcileOpHeadsResponse{
		OpHeadId:        oID,
		Reconciled:      true,
		MergedHeadCount: uint32(len(heads)),
	}, nil
}

func (w *fakeSpannerWorkspacesServer) ReadTree(_ context.Context, req *jjserverv1.ReadTreeRequest) (*jjserverv1.ReadTreeResponse, error) {
	w.srv.mu.Lock()
	defer w.srv.mu.Unlock()
	entries, ok := w.srv.trees[req.GetProjectId()+"/"+strings.ToLower(req.GetTreeId())]
	if !ok {
		return nil, status.Error(codes.NotFound, "tree not found")
	}
	return &jjserverv1.ReadTreeResponse{TreeId: req.GetTreeId(), Entries: entries}, nil
}

func (w *fakeSpannerWorkspacesServer) ReadBlob(req *jjserverv1.ReadBlobRequest, stream jjserverv1.Workspaces_ReadBlobServer) error {
	w.srv.mu.Lock()
	data, ok := w.srv.blobs[req.GetProjectId()+"/"+strings.ToLower(req.GetObjectId())]
	w.srv.mu.Unlock()
	if !ok {
		return status.Error(codes.NotFound, "blob not found")
	}
	return stream.Send(&jjserverv1.ReadBlobResponse{Chunk: data, TotalSize: uint64(len(data)), Eof: true})
}

func startFakeSpannerGRPC(t *testing.T, srv *fakeSpannerGRPCServer) (*NativeGRPCClients, func()) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	gs := grpc.NewServer()
	backendpb.RegisterBackendServiceServer(gs, srv)
	opstorepb.RegisterOpStoreServiceServer(gs, srv)
	jjserverv1.RegisterStoreExtServer(gs, srv)
	jjserverv1.RegisterWorkspacesServer(gs, &fakeSpannerWorkspacesServer{srv: srv})
	go func() { _ = gs.Serve(lis) }()

	clients, err := DialNativeGRPC(lis.Addr().String())
	if err != nil {
		gs.Stop()
		t.Fatalf("DialNativeGRPC failed: %v", err)
	}
	return clients, func() {
		clients.Close()
		gs.Stop()
		_ = lis.Close()
	}
}

func TestRunReconcileOpHeadsWave_NativeGRPCAndStrictGates(t *testing.T) {
	baseCommitHex := "1111111111111111111111111111111111111111"
	baseTreeBytes, _ := hex.DecodeString("2222222222222222222222222222222222222222")
	cfg := config.Config{
		RunID:           "sg-ut",
		DemoProject:     "demo-workload",
		DemoBaseCommit:  baseCommitHex,
		Concurrency:     4,
		ReconcileRounds: 2,
	}
	okGQL := func(context.Context, string, int) (int, int, error) { return 1, 0, nil }

	t.Run("happy_path", func(t *testing.T) {
		srv := newFakeSpannerGRPCServer()
		srv.commits[baseCommitHex] = &backendpb.Commit{RootTreeId: [][]byte{baseTreeBytes}}
		clients, cleanup := startFakeSpannerGRPC(t, srv)
		defer cleanup()

		res := runReconcileOpHeadsWave(context.Background(), cfg, clients, "tok", okGQL)
		if !res.Passed {
			t.Fatalf("expected Passed=true, got err=%q res=%+v", res.Error, res)
		}
		if res.PreReconcileMaxHeads != 4 || res.ReconciledRounds != 2 || res.MergedHeadCount != 8 ||
			res.PostReconcileHeads != 1 || res.GQLPostOpHeadCount != 1 || res.LostCommits != 0 || res.LostOps != 0 {
			t.Errorf("unexpected reconcile metrics: %+v", res)
		}
	})

	t.Run("single_head_noop_fails_and_does_not_sum", func(t *testing.T) {
		srv := newFakeSpannerGRPCServer()
		srv.commits[baseCommitHex] = &backendpb.Commit{RootTreeId: [][]byte{baseTreeBytes}}
		srv.forceNoOpReconcile = true
		clients, cleanup := startFakeSpannerGRPC(t, srv)
		defer cleanup()

		res := runReconcileOpHeadsWave(context.Background(), cfg, clients, "tok", okGQL)
		if res.Passed || res.MergedHeadCount != 0 || res.ReconciledRounds != 0 {
			t.Fatalf("no-op fast path must fail with 0 merged heads & 0 reconciled rounds: %+v", res)
		}
	})

	t.Run("gql_error_fails_closed", func(t *testing.T) {
		srv := newFakeSpannerGRPCServer()
		srv.commits[baseCommitHex] = &backendpb.Commit{RootTreeId: [][]byte{baseTreeBytes}}
		clients, cleanup := startFakeSpannerGRPC(t, srv)
		defer cleanup()

		errGQL := func(context.Context, string, int) (int, int, error) {
			return 0, 0, fmt.Errorf("spanner gql timeout")
		}
		res := runReconcileOpHeadsWave(context.Background(), cfg, clients, "tok", errGQL)
		if res.Passed {
			t.Fatalf("GQL verification error must fail closed")
		}
	})

	t.Run("get_op_heads_error_fails_closed", func(t *testing.T) {
		srv := newFakeSpannerGRPCServer()
		srv.commits[baseCommitHex] = &backendpb.Commit{RootTreeId: [][]byte{baseTreeBytes}}
		srv.failGetOpHeads = true
		clients, cleanup := startFakeSpannerGRPC(t, srv)
		defer cleanup()

		res := runReconcileOpHeadsWave(context.Background(), cfg, clients, "tok", okGQL)
		if res.Passed || !strings.Contains(res.Error, "GetOpHeads") {
			t.Fatalf("GetOpHeads error must fail closed: %+v", res)
		}
	})
}

func TestReadCommittedBlobFromServer_C06(t *testing.T) {
	srv := newFakeSpannerGRPCServer()
	sha1Bytes := []byte("print('spanner-graph sha1')\n")
	sha1BlobOID := ComputeGitBlobSHA1Hex(sha1Bytes)
	sha1RootTree := strings.Repeat("aa", 20)
	sha1ShopTree := strings.Repeat("bb", 20)
	sha1CoreTree := strings.Repeat("cc", 20)
	sha1Commit := strings.Repeat("dd", 20)
	rBytes, _ := hex.DecodeString(sha1RootTree)
	srv.commits[sha1Commit] = &backendpb.Commit{RootTreeId: [][]byte{rBytes}}
	srv.trees["demo-workload/"+sha1RootTree] = []*jjserverv1.TreeEntry{{Name: "shop", Kind: jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_TREE, ObjectId: sha1ShopTree}}
	srv.trees["demo-workload/"+sha1ShopTree] = []*jjserverv1.TreeEntry{{Name: "core", Kind: jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_TREE, ObjectId: sha1CoreTree}}
	srv.trees["demo-workload/"+sha1CoreTree] = []*jjserverv1.TreeEntry{{Name: "core.py", Kind: jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_FILE, ObjectId: sha1BlobOID}}
	srv.blobs["demo-workload/"+sha1BlobOID] = sha1Bytes

	sha256Bytes := []byte("print('spanner-graph sha256')\n")
	sha256BlobOID := ComputeGitBlobSHA256Hex(sha256Bytes)
	sha256RootTree := strings.Repeat("12", 32)
	sha256Commit := strings.Repeat("34", 32)
	r256Bytes, _ := hex.DecodeString(sha256RootTree)
	srv.commits[sha256Commit] = &backendpb.Commit{RootTreeId: [][]byte{r256Bytes}}
	srv.trees["sg-sha256/"+sha256RootTree] = []*jjserverv1.TreeEntry{{Name: "parity.py", Kind: jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_FILE, ObjectId: sha256BlobOID}}
	srv.blobs["sg-sha256/"+sha256BlobOID] = sha256Bytes

	clients, cleanup := startFakeSpannerGRPC(t, srv)
	defer cleanup()

	tree1, blob1, contentSHA1, err := readCommittedBlobFromServer(context.Background(), clients, "tok", "demo-workload", "repo1", sha1Commit, "shop/core/core.py", false)
	if err != nil {
		t.Fatalf("SHA-1 readCommittedBlobFromServer failed: %v", err)
	}
	if tree1 != sha1RootTree || blob1 != sha1BlobOID || contentSHA1 != ComputeContentSHA256Hex(sha1Bytes) {
		t.Errorf("SHA-1 readback mismatch: tree=%s blob=%s sha=%s", tree1, blob1, contentSHA1)
	}

	tree256, blob256, _, err := readCommittedBlobFromServer(context.Background(), clients, "tok", "sg-sha256", "repo256", sha256Commit, "parity.py", true)
	if err != nil {
		t.Fatalf("SHA-256 readCommittedBlobFromServer failed: %v", err)
	}
	if tree256 != sha256RootTree || blob256 != sha256BlobOID {
		t.Errorf("SHA-256 readback mismatch: tree=%s blob=%s", tree256, blob256)
	}

	// Corrupt server blob bytes -> must reject with hash mismatch.
	srv.blobs["sg-sha256/"+sha256BlobOID] = []byte("tampered")
	if _, _, _, err := readCommittedBlobFromServer(context.Background(), clients, "tok", "sg-sha256", "repo256", sha256Commit, "parity.py", true); err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		t.Errorf("expected hash mismatch on tampered server blob, got: %v", err)
	}
}
