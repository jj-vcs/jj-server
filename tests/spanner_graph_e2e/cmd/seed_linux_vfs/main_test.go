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

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

type fakeSeedServer struct {
	jjserverv1.UnimplementedAdminServer
	jjserverv1.UnimplementedStoreExtServer
	jjserverv1.UnimplementedWorkspacesServer

	mu         sync.Mutex
	projects   map[string]jjserverv1.ObjectFormat
	repos      map[string]bool
	blobs      map[string][]byte
	symlinks   map[string]string
	trees      map[string][]lsTreeEntry
	commits    map[string][]byte
	uploads    map[string]*stagedUpload
	uploadSeq  int
	chunkCalls int
	batchCalls int
}

type stagedUpload struct {
	project string
	chunks  map[uint64][]byte
}

func newFakeSeedServer() *fakeSeedServer {
	return &fakeSeedServer{
		projects: make(map[string]jjserverv1.ObjectFormat),
		repos:    make(map[string]bool),
		blobs:    make(map[string][]byte),
		symlinks: make(map[string]string),
		trees:    make(map[string][]lsTreeEntry),
		commits:  make(map[string][]byte),
		uploads:  make(map[string]*stagedUpload),
	}
}

func requireBearerAuth(ctx context.Context) error {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing metadata")
	}
	for _, v := range md.Get("authorization") {
		if strings.HasPrefix(v, "Bearer ") && strings.TrimSpace(strings.TrimPrefix(v, "Bearer ")) != "" {
			return nil
		}
	}
	return status.Error(codes.Unauthenticated, "missing bearer token")
}

func (f *fakeSeedServer) RegisterProject(ctx context.Context, req *jjserverv1.RegisterProjectRequest) (*jjserverv1.RegisterProjectResponse, error) {
	if err := requireBearerAuth(ctx); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	_, exists := f.projects[req.GetProjectId()]
	f.projects[req.GetProjectId()] = req.GetObjectFormat()
	return &jjserverv1.RegisterProjectResponse{
		ProjectId:    req.GetProjectId(),
		ObjectFormat: req.GetObjectFormat(),
		Created:      !exists,
	}, nil
}

func (f *fakeSeedServer) EnsureRepository(ctx context.Context, req *jjserverv1.EnsureRepositoryRequest) (*jjserverv1.EnsureRepositoryResponse, error) {
	if err := requireBearerAuth(ctx); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	fmtVal, ok := f.projects[req.GetProjectId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "project %q not found", req.GetProjectId())
	}
	key := req.GetProjectId() + "/" + req.GetRepoId()
	created := !f.repos[key]
	f.repos[key] = true
	return &jjserverv1.EnsureRepositoryResponse{
		ProjectId:    req.GetProjectId(),
		RepoId:       req.GetRepoId(),
		ObjectFormat: fmtVal,
		Created:      created,
	}, nil
}

func (f *fakeSeedServer) InitiateChunkedFileWrite(ctx context.Context, req *jjserverv1.InitiateChunkedFileWriteRequest) (*jjserverv1.InitiateChunkedFileWriteResponse, error) {
	if err := requireBearerAuth(ctx); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.uploadSeq++
	key := fmt.Sprintf("upload-%d", f.uploadSeq)
	f.uploads[key] = &stagedUpload{
		project: req.GetProjectId(),
		chunks:  make(map[uint64][]byte),
	}
	return &jjserverv1.InitiateChunkedFileWriteResponse{
		UploadKey:     key,
		MaxChunkBytes: 1 << 20,
		MaxChunks:     10000,
	}, nil
}

func (f *fakeSeedServer) WriteFileChunk(ctx context.Context, req *jjserverv1.WriteFileChunkRequest) (*jjserverv1.WriteFileChunkResponse, error) {
	if err := requireBearerAuth(ctx); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	up, ok := f.uploads[req.GetUploadKey()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "upload %q not found", req.GetUploadKey())
	}
	cp := append([]byte(nil), req.GetContent()...)
	up.chunks[req.GetOffset()] = cp
	f.chunkCalls++
	return &jjserverv1.WriteFileChunkResponse{BytesWritten: uint64(len(cp))}, nil
}

func (f *fakeSeedServer) FinalizeChunkedFileWrite(ctx context.Context, req *jjserverv1.FinalizeChunkedFileWriteRequest) (*jjserverv1.FinalizeChunkedFileWriteResponse, error) {
	if err := requireBearerAuth(ctx); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	up, ok := f.uploads[req.GetUploadKey()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "upload %q not found", req.GetUploadKey())
	}
	var assembled bytes.Buffer
	var off uint64
	for len(up.chunks) > 0 {
		c, ok := up.chunks[off]
		if !ok {
			break
		}
		assembled.Write(c)
		delete(up.chunks, off)
		off += uint64(len(c))
	}
	if len(up.chunks) != 0 {
		return nil, status.Error(codes.InvalidArgument, "non-contiguous chunks")
	}
	data := assembled.Bytes()
	oid := gitSHA1("blob", data)
	if len(req.GetExpectedFileId()) > 0 && !bytes.Equal(oid[:], req.GetExpectedFileId()) {
		return nil, status.Errorf(codes.InvalidArgument, "expected_file_id mismatch")
	}
	f.blobs[up.project+"/"+hex.EncodeToString(oid[:])] = data
	delete(f.uploads, req.GetUploadKey())
	sum := sha256.Sum256(data)
	return &jjserverv1.FinalizeChunkedFileWriteResponse{
		FileId:    oid[:],
		SizeBytes: uint64(len(data)),
		Sha256:    sum[:],
	}, nil
}

func (f *fakeSeedServer) BatchWrite(ctx context.Context, req *jjserverv1.BatchWriteRequest) (*jjserverv1.BatchWriteResponse, error) {
	if err := requireBearerAuth(ctx); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.repos[req.GetProjectId()+"/"+req.GetRepoId()] {
		return nil, status.Errorf(codes.NotFound, "repo %s/%s not found", req.GetProjectId(), req.GetRepoId())
	}
	f.batchCalls++
	results := make([]*jjserverv1.BatchWriteResult, 0, len(req.GetItems()))
	for _, it := range req.GetItems() {
		switch v := it.GetItem().(type) {
		case *jjserverv1.BatchWriteItem_File:
			raw := v.File.GetRawContent()
			oid := gitSHA1("blob", raw)
			if exp := v.File.GetExpectedId(); len(exp) > 0 && !bytes.Equal(oid[:], exp) {
				return nil, status.Errorf(codes.InvalidArgument, "file expected_id mismatch")
			}
			f.blobs[req.GetProjectId()+"/"+hex.EncodeToString(oid[:])] = append([]byte(nil), raw...)
			results = append(results, &jjserverv1.BatchWriteResult{
				Result: &jjserverv1.BatchWriteResult_FileId{FileId: oid[:]},
			})
		case *jjserverv1.BatchWriteItem_Symlink:
			target := v.Symlink.GetTarget()
			oid := gitSHA1("blob", []byte(target))
			if exp := v.Symlink.GetExpectedId(); len(exp) > 0 && !bytes.Equal(oid[:], exp) {
				return nil, status.Errorf(codes.InvalidArgument, "symlink expected_id mismatch")
			}
			f.symlinks[req.GetProjectId()+"/"+hex.EncodeToString(oid[:])] = target
			results = append(results, &jjserverv1.BatchWriteResult{
				Result: &jjserverv1.BatchWriteResult_SymlinkId{SymlinkId: oid[:]},
			})
		case *jjserverv1.BatchWriteItem_Tree:
			raw := v.Tree.GetRawGitTree()
			oid := gitSHA1("tree", raw)
			if exp := v.Tree.GetExpectedId(); len(exp) > 0 && !bytes.Equal(oid[:], exp) {
				return nil, status.Errorf(codes.InvalidArgument, "tree expected_id mismatch")
			}
			entries, err := parseRawGitTree(raw)
			if err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "parse raw git tree: %v", err)
			}
			f.trees[req.GetProjectId()+"/"+hex.EncodeToString(oid[:])] = entries
			results = append(results, &jjserverv1.BatchWriteResult{
				Result: &jjserverv1.BatchWriteResult_TreeId{TreeId: oid[:]},
			})
		case *jjserverv1.BatchWriteItem_Commit:
			raw := v.Commit.GetRawGitCommit()
			oid := gitSHA1("commit", raw)
			if exp := v.Commit.GetExpectedId(); len(exp) > 0 && !bytes.Equal(oid[:], exp) {
				return nil, status.Errorf(codes.InvalidArgument, "commit expected_id mismatch")
			}
			f.commits[req.GetProjectId()+"/"+hex.EncodeToString(oid[:])] = append([]byte(nil), raw...)
			results = append(results, &jjserverv1.BatchWriteResult{
				Result: &jjserverv1.BatchWriteResult_CommitId{CommitId: oid[:]},
			})
		default:
			return nil, status.Errorf(codes.InvalidArgument, "unsupported batch item")
		}
	}
	return &jjserverv1.BatchWriteResponse{Results: results}, nil
}

// ReadTree mirrors jj-server/src/workspaces/mod.rs::do_read_tree by failing with
// NotFound if ANY direct file blob or symlink entry in the tree is absent.
func (f *fakeSeedServer) ReadTree(ctx context.Context, req *jjserverv1.ReadTreeRequest) (*jjserverv1.ReadTreeResponse, error) {
	if err := requireBearerAuth(ctx); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	tid := strings.ToLower(strings.TrimSpace(req.GetTreeId()))
	entries, ok := f.trees[req.GetProjectId()+"/"+tid]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "tree %s not found", tid)
	}
	out := make([]*jjserverv1.TreeEntry, 0, len(entries))
	for _, e := range entries {
		switch e.mode {
		case "40000", "040000":
			out = append(out, &jjserverv1.TreeEntry{
				Name:     e.name,
				Kind:     jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_TREE,
				ObjectId: e.oid,
			})
		case "120000":
			target, ok := f.symlinks[req.GetProjectId()+"/"+e.oid]
			if !ok {
				return nil, status.Errorf(codes.NotFound, "symlink %s referenced by tree entry %q not found", e.oid, e.name)
			}
			out = append(out, &jjserverv1.TreeEntry{
				Name:          e.name,
				Kind:          jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_SYMLINK,
				ObjectId:      e.oid,
				SizeBytes:     uint64(len(target)),
				SymlinkTarget: target,
			})
		default:
			blob, ok := f.blobs[req.GetProjectId()+"/"+e.oid]
			if !ok {
				return nil, status.Errorf(codes.NotFound, "blob %s referenced by tree entry %q not found", e.oid, e.name)
			}
			kind := jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_FILE
			execBit := e.mode == "100755"
			if execBit {
				kind = jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_EXECUTABLE
			}
			out = append(out, &jjserverv1.TreeEntry{
				Name:       e.name,
				Kind:       kind,
				ObjectId:   e.oid,
				SizeBytes:  uint64(len(blob)),
				Executable: execBit,
			})
		}
	}
	return &jjserverv1.ReadTreeResponse{TreeId: tid, Entries: out}, nil
}

func parseRawGitTree(raw []byte) ([]lsTreeEntry, error) {
	var out []lsTreeEntry
	pos := 0
	for pos < len(raw) {
		sp := bytes.IndexByte(raw[pos:], ' ')
		if sp < 0 {
			return nil, fmt.Errorf("missing space at offset %d", pos)
		}
		mode := string(raw[pos : pos+sp])
		pos += sp + 1
		nul := bytes.IndexByte(raw[pos:], 0)
		if nul < 0 {
			return nil, fmt.Errorf("missing NUL at offset %d", pos)
		}
		name := string(raw[pos : pos+nul])
		pos += nul + 1
		if pos+20 > len(raw) {
			return nil, fmt.Errorf("truncated SHA-1 for %q", name)
		}
		oid := hex.EncodeToString(raw[pos : pos+20])
		pos += 20
		out = append(out, lsTreeEntry{mode: mode, oid: oid, name: name})
	}
	return out, nil
}

func runGitCmd(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func buildTestLinuxRepo(t *testing.T) (repoDir, commitOID string, largeBytes []byte) {
	t.Helper()
	work := t.TempDir()
	runGitCmd(t, work, "init", "--object-format=sha1")
	runGitCmd(t, work, "config", "user.email", "seed-test@example.com")
	runGitCmd(t, work, "config", "user.name", "Seed Test")

	targetRel := "drivers/gpu/drm/amd/include/asic_reg/dcn/dcn_3_2_0_sh_mask.h"
	files := map[string]string{
		"Makefile":                  "all:\n\techo ok\n",
		"README":                    "Linux test\n",
		"drivers/Kconfig":           "menu \"Drivers\"\nendmenu\n",
		"drivers/gpu/Makefile":      "obj-y += drm/\n",
		"drivers/gpu/drm/drm_drv.c": "int drm_drv_init(void) { return 0; }\n",
		"drivers/gpu/drm/amd/include/amd_shared.h":                    "#define AMD_SHARED 1\n",
		"drivers/gpu/drm/amd/include/asic_reg/dcn/dcn_3_2_0_offset.h": "#define DCN_OFFSET 0x10\n",
		"arch/x86/kernel/setup.c":                                     "void setup_arch(void) {}\n",
	}
	for rel, content := range files {
		p := filepath.Join(work, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// Add an executable script in drivers/gpu/ and a symlink at root (mode 120000).
	execFile := filepath.Join(work, "drivers/gpu/check.sh")
	if err := os.WriteFile(execFile, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("Documentation/process/agents.rst", filepath.Join(work, "AGENTS.md")); err != nil {
		t.Fatal(err)
	}

	// Create >1 MiB target header blob (~1.2 MiB).
	largeBytes = bytes.Repeat([]byte("#define REG_DCN_3_2_0 0x12345678\n"), 40000)
	targetPath := filepath.Join(work, targetRel)
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(targetPath, largeBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	runGitCmd(t, work, "add", "-A")
	runGitCmd(t, work, "commit", "-m", "seed linux vfs fixture")
	commitOID = runGitCmd(t, work, "rev-parse", "HEAD")

	bare := filepath.Join(t.TempDir(), "linux.git")
	runGitCmd(t, work, "clone", "--bare", work, bare)
	return bare, commitOID, largeBytes
}

func TestSeedLinuxVFS_UploadsAllTreeBlobsAndSymlinks(t *testing.T) {
	bareRepo, commitOID, largeBytes := buildTestLinuxRepo(t)

	srv := newFakeSeedServer()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gs := grpc.NewServer()
	jjserverv1.RegisterAdminServer(gs, srv)
	jjserverv1.RegisterStoreExtServer(gs, srv)
	jjserverv1.RegisterWorkspacesServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	cfg, err := parseFlags([]string{
		"--server", lis.Addr().String(),
		"--admin", lis.Addr().String(),
		"--token", "test-seed-jwt",
		"--git-dir", bareRepo,
		"--commit", commitOID,
		"--seed-demo-base",
	}, nil)
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}

	sum, err := run(context.Background(), cfg)
	if err != nil {
		t.Fatalf("run failed: %v", err)
	}

	if sum.TreeCount != 8 {
		t.Errorf("TreeCount = %d, want 8", sum.TreeCount)
	}
	if sum.VerifiedTrees != 8 {
		t.Errorf("VerifiedTrees = %d, want 8", sum.VerifiedTrees)
	}
	if sum.ChunkedBlobs != 1 {
		t.Errorf("ChunkedBlobs = %d, want 1", sum.ChunkedBlobs)
	}
	// 8 direct sibling blobs across the 8 trees (arch/x86/kernel/setup.c is skipped because arch/ is not opened).
	if sum.InlineBlobs != 8 {
		t.Errorf("InlineBlobs = %d, want 8", sum.InlineBlobs)
	}
	if sum.Symlinks != 1 {
		t.Errorf("Symlinks = %d, want 1", sum.Symlinks)
	}
	if sum.TargetBlobSize != int64(len(largeBytes)) {
		t.Errorf("TargetBlobSize = %d, want %d", sum.TargetBlobSize, len(largeBytes))
	}
	if sum.DemoBaseCommit == "" {
		t.Errorf("expected non-empty DemoBaseCommit when --seed-demo-base=true")
	}

	srv.mu.Lock()
	if srv.projects[defaultDemoProject] != jjserverv1.ObjectFormat_OBJECT_FORMAT_SHA1 {
		t.Errorf("demo project format = %v, want SHA1", srv.projects[defaultDemoProject])
	}
	if srv.projects[defaultProject] != jjserverv1.ObjectFormat_OBJECT_FORMAT_SHA1 {
		t.Errorf("linux project format = %v, want SHA1", srv.projects[defaultProject])
	}
	if !srv.repos[defaultDemoProject+"/"+defaultDemoRepo] || !srv.repos[defaultProject+"/"+defaultRepo] {
		t.Errorf("expected both demo and linux repos to be ensured, got %+v", srv.repos)
	}
	if srv.chunkCalls < 2 {
		t.Errorf("expected >= 2 WriteFileChunk calls for >1 MiB blob, got %d", srv.chunkCalls)
	}
	if _, ok := srv.commits[defaultProject+"/"+commitOID]; !ok {
		t.Errorf("target commit %s not stored", commitOID)
	}
	// Confirm arch/x86/kernel/setup.c blob was NOT needlessly uploaded.
	archBlobOID := gitSHA1("blob", []byte("void setup_arch(void) {}\n"))
	if _, ok := srv.blobs[defaultProject+"/"+hex.EncodeToString(archBlobOID[:])]; ok {
		t.Errorf("unexpected blob upload outside 8-tree chain")
	}
	srv.mu.Unlock()

	// Confirm root tree ReadTree passes after seeding.
	rootResp, err := srv.ReadTree(
		metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer test-seed-jwt")),
		&jjserverv1.ReadTreeRequest{ProjectId: defaultProject, TreeId: sum.RootTreeOID},
	)
	if err != nil {
		t.Fatalf("ReadTree(root) failed: %v", err)
	}
	if len(rootResp.GetEntries()) != 5 {
		t.Errorf("ReadTree(root) entries = %d, want 5", len(rootResp.GetEntries()))
	}
}

func TestSeedLinuxVFS_DryRunAndValidation(t *testing.T) {
	bareRepo, commitOID, _ := buildTestLinuxRepo(t)
	cfg, err := parseFlags([]string{
		"--git-dir", bareRepo,
		"--commit", commitOID,
		"--dry-run",
	}, nil)
	if err != nil {
		t.Fatalf("parseFlags(--dry-run): %v", err)
	}
	sum, err := run(context.Background(), cfg)
	if err != nil {
		t.Fatalf("run(--dry-run): %v", err)
	}
	if !sum.DryRun || sum.TreeCount != 8 || sum.ChunkedBlobs != 1 || sum.InlineBlobs != 8 || sum.Symlinks != 1 {
		t.Errorf("unexpected dry-run summary: %+v", sum)
	}

	if _, err := parseFlags([]string{"--git-dir", bareRepo}, nil); err == nil {
		t.Errorf("expected error when --token omitted without --dry-run")
	}
}
