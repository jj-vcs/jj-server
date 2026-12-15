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

package syncer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"jjserver.io/jjserver/tools/git-sync/internal/gitobj"
	"jjserver.io/jjserver/tools/git-sync/internal/store"
)

// startRealGitServer compiles and runs the real deploy/git-server binary backed
// by real git-http-backend on an ephemeral loopback TCP port (ZERO mocks).
func startRealGitServer(t *testing.T) string {
	t.Helper()
	serverMainDir, err := filepath.Abs(filepath.Join("..", "..", "..", "..", "deploy", "git-server"))
	if err != nil {
		t.Fatalf("resolve deploy/git-server path: %v", err)
	}
	if _, err := os.Stat(filepath.Join(serverMainDir, "cmd", "git-server", "main.go")); err != nil {
		t.Fatalf("deploy/git-server not found at %s: %v", serverMainDir, err)
	}

	binPath := filepath.Join(t.TempDir(), "git-server")
	buildCmd := exec.Command("go", "build", "-o", binPath, "./cmd/git-server")
	buildCmd.Dir = serverMainDir
	buildCmd.Env = append(os.Environ(), "GOPROXY=off")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build deploy/git-server: %v\n%s", err, string(out))
	}

	gitRoot := filepath.Join(t.TempDir(), "git-root")
	readyFile := filepath.Join(t.TempDir(), "ready.addr")
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, binPath,
		"--listen", "127.0.0.1:0",
		"--git-root", gitRoot,
		"--ready-file", readyFile,
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start git-server: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		_ = cmd.Wait()
	})

	deadline := time.Now().Add(10 * time.Second)
	var addr string
	for time.Now().Before(deadline) {
		if data, err := os.ReadFile(readyFile); err == nil {
			addr = strings.TrimSpace(string(data))
			if addr != "" {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if addr == "" {
		t.Fatalf("git-server failed to become ready (stderr=%s)", stderr.String())
	}
	baseURL := "http://" + addr

	resp, err := http.Get(baseURL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("git-server /healthz failed: err=%v resp=%v stderr=%s", err, resp, stderr.String())
	}
	resp.Body.Close()
	return baseURL
}

// seededObjectStore stores real Git objects extracted from a real Git repo,
// spilling large blobs (>16 KiB) through a real MinIO/S3 HTTP server just like
// jj-server's PostgresStore + S3BlobClient.
type seededObjectStore struct {
	mu           sync.RWMutex
	format       string
	inline       map[gitobj.OID]store.RawObject
	spilledKeys  map[gitobj.OID]spilledMeta
	bookmarks    map[string]gitobj.OID
	heads        []gitobj.OID
	blobs        store.BlobFetcher
	verifyHashes bool
}

type spilledMeta struct {
	kind      string
	objType   gitobj.ObjectType
	blobKey   string
	sizeBytes int64
}

func (s *seededObjectStore) ProjectFormat(_ context.Context, _ string) (string, error) {
	return s.format, nil
}

func (s *seededObjectStore) DiscoverRefs(_ context.Context, _, _, branch string, allBookmarks, syncHeads bool) (map[string]gitobj.OID, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]gitobj.OID)
	want := strings.TrimPrefix(strings.TrimSpace(branch), "refs/heads/")
	for name, oid := range s.bookmarks {
		if want != "" && !allBookmarks && name != want {
			continue
		}
		out["refs/heads/"+name] = oid
	}
	if syncHeads || (len(out) == 0 && want == "") {
		for _, h := range s.heads {
			out["refs/jj/heads/"+h.Hex()] = h
		}
	}
	return out, nil
}

func (s *seededObjectStore) GetObjectsBatch(ctx context.Context, _ string, oids []gitobj.OID) ([]store.RawObject, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]store.RawObject, 0, len(oids))
	for _, oid := range oids {
		if obj, ok := s.inline[oid]; ok {
			if s.verifyHashes {
				if got := gitobj.HashObject(obj.Type, obj.Body); got != oid {
					return nil, fmt.Errorf("object %s sha1 mismatch: got %s", oid.Hex(), got.Hex())
				}
			}
			out = append(out, obj)
			continue
		}
		if sp, ok := s.spilledKeys[oid]; ok {
			body, err := s.blobs.Fetch(ctx, sp.blobKey)
			if err != nil {
				return nil, err
			}
			if int64(len(body)) != sp.sizeBytes {
				return nil, fmt.Errorf("spilled object %s size mismatch", oid.Hex())
			}
			if s.verifyHashes {
				if got := gitobj.HashObject(sp.objType, body); got != oid {
					return nil, fmt.Errorf("spilled object %s sha1 mismatch: got %s", oid.Hex(), got.Hex())
				}
			}
			out = append(out, store.RawObject{
				OID:       oid,
				Type:      sp.objType,
				CCKind:    sp.kind,
				Body:      body,
				SizeBytes: sp.sizeBytes,
				Spilled:   true,
			})
		}
	}
	return out, nil
}

func (s *seededObjectStore) StreamAllObjects(ctx context.Context, projectID string, batchSize int, fn func([]store.RawObject) error) error {
	s.mu.RLock()
	allOIDs := make([]gitobj.OID, 0, len(s.inline)+len(s.spilledKeys))
	for oid := range s.inline {
		allOIDs = append(allOIDs, oid)
	}
	for oid := range s.spilledKeys {
		allOIDs = append(allOIDs, oid)
	}
	s.mu.RUnlock()

	slices.SortFunc(allOIDs, func(a, b gitobj.OID) int {
		return bytes.Compare(a[:], b[:])
	})
	if batchSize <= 0 {
		batchSize = 100
	}
	for i := 0; i < len(allOIDs); i += batchSize {
		end := min(i+batchSize, len(allOIDs))
		batch, err := s.GetObjectsBatch(ctx, projectID, allOIDs[i:end])
		if err != nil {
			return err
		}
		if err := fn(batch); err != nil {
			return err
		}
	}
	return nil
}

func (s *seededObjectStore) Close() {}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = append(os.Environ(),
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_AUTHOR_NAME=jj-server",
		"GIT_AUTHOR_EMAIL=sync@jjserver.dev",
		"GIT_COMMITTER_NAME=jj-server",
		"GIT_COMMITTER_EMAIL=sync@jjserver.dev",
		"GIT_AUTHOR_DATE=1700000100 +0000",
		"GIT_COMMITTER_DATE=1700000100 +0000",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v (dir=%s): %v\n%s", args, dir, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func extractRepoIntoSeededStore(t *testing.T, srcDir string, s3Objects map[string][]byte, st *seededObjectStore) {
	t.Helper()
	// Find which blob OIDs are symlinks so we store them as kind="symlink" just like jj-server.
	symlinkOIDs := make(map[string]bool)
	lsTree := runGit(t, srcDir, "rev-list", "--all")
	for _, commitHex := range strings.Fields(lsTree) {
		treeListing := runGit(t, srcDir, "ls-tree", "-r", commitHex)
		for _, line := range strings.Split(treeListing, "\n") {
			fields := strings.Fields(line)
			if len(fields) >= 3 && fields[0] == "120000" {
				symlinkOIDs[fields[2]] = true
			}
		}
	}

	rawList := runGit(t, srcDir, "rev-list", "--objects", "--all")
	seen := make(map[string]bool)
	st.mu.Lock()
	defer st.mu.Unlock()
	for _, line := range strings.Split(rawList, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		hexOID := fields[0]
		if seen[hexOID] {
			continue
		}
		seen[hexOID] = true
		oid := gitobj.MustParseOID(hexOID)
		kind := runGit(t, srcDir, "cat-file", "-t", hexOID)
		catCmd := exec.Command("git", "cat-file", kind, hexOID)
		catCmd.Dir = srcDir
		body, err := catCmd.Output()
		if err != nil {
			t.Fatalf("git cat-file %s %s: %v", kind, hexOID, err)
		}
		ccKind := kind
		if kind == "blob" && symlinkOIDs[hexOID] {
			ccKind = "symlink"
		}
		objType, err := gitobj.CCKindToGitType(ccKind)
		if err != nil {
			t.Fatalf("CCKindToGitType(%q): %v", ccKind, err)
		}
		// Mirror jj-server BLOB_INLINE_THRESHOLD_BYTES=16384: spill large blobs to MinIO S3!
		if ccKind == "blob" && len(body) > 16384 {
			sum := sha256.Sum256(body)
			h := hex.EncodeToString(sum[:])
			key := fmt.Sprintf("blobs/%s/%s/%s", h[0:2], h[2:4], h)
			s3Objects[key] = body
			st.spilledKeys[oid] = spilledMeta{
				kind:      ccKind,
				objType:   objType,
				blobKey:   key,
				sizeBytes: int64(len(body)),
			}
		} else {
			st.inline[oid] = store.RawObject{
				OID:       oid,
				Type:      objType,
				CCKind:    ccKind,
				Body:      body,
				SizeBytes: int64(len(body)),
			}
		}
	}
}

func buildOctopusRepo(t *testing.T, parentCount int) (srcDir string, octopusSHA string, largeBlob []byte) {
	t.Helper()
	srcDir = t.TempDir()
	runGit(t, srcDir, "init", "-b", "main")

	if err := os.MkdirAll(filepath.Join(srcDir, "kernel", "sched"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(srcDir, "scripts"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	largeBlob = bytes.Repeat([]byte("linux-kernel-spilled-blob-line-0123456789abcdef\n"), 2000) // ~96 KiB > 16 KiB spill threshold
	if err := os.WriteFile(filepath.Join(srcDir, "kernel", "sched", "core.c"), largeBlob, 0o644); err != nil {
		t.Fatalf("write core.c: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "empty.txt"), nil, 0o644); err != nil {
		t.Fatalf("write empty.txt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "scripts", "build.sh"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("write build.sh: %v", err)
	}
	if err := os.Symlink("scripts/build.sh", filepath.Join(srcDir, "build-link")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	runGit(t, srcDir, "add", ".")
	runGit(t, srcDir, "commit", "-q", "-m", "initial linux seed commit")
	baseSHA := runGit(t, srcDir, "rev-parse", "HEAD")

	parentSHAs := make([]string, 0, parentCount)
	for i := 0; i < parentCount; i++ {
		branch := fmt.Sprintf("worker-%02d", i)
		runGit(t, srcDir, "checkout", "-q", "-b", branch, baseSHA)
		p := filepath.Join(srcDir, "kernel", fmt.Sprintf("patch_%02d.c", i))
		if err := os.WriteFile(p, []byte(fmt.Sprintf("int patch_%02d(void) { return %d; }\n", i, i)), 0o644); err != nil {
			t.Fatalf("write patch: %v", err)
		}
		runGit(t, srcDir, "add", p)
		runGit(t, srcDir, "commit", "-q", "-m", fmt.Sprintf("worker %02d change", i))
		parentSHAs = append(parentSHAs, runGit(t, srcDir, "rev-parse", "HEAD"))
	}

	runGit(t, srcDir, "checkout", "-q", "main")
	for i := 0; i < parentCount; i++ {
		p := filepath.Join(srcDir, "kernel", fmt.Sprintf("patch_%02d.c", i))
		if err := os.WriteFile(p, []byte(fmt.Sprintf("int patch_%02d(void) { return %d; }\n", i, i)), 0o644); err != nil {
			t.Fatalf("write merged patch: %v", err)
		}
	}
	runGit(t, srcDir, "add", ".")
	mergedTree := runGit(t, srcDir, "write-tree")
	args := []string{"commit-tree", mergedTree}
	for _, p := range parentSHAs {
		args = append(args, "-p", p)
	}
	args = append(args, "-m", fmt.Sprintf("%d-parent octopus merge", parentCount))
	octopusSHA = runGit(t, srcDir, args...)
	runGit(t, srcDir, "update-ref", "refs/heads/main", octopusSHA)
	return srcDir, octopusSHA, largeBlob
}

func TestEndToEndHTTPPushOctopusMergeIncrementalAndCloneParity(t *testing.T) {
	gitServerURL := startRealGitServer(t)

	// Start a real path-style S3/MinIO HTTP server for spilled >16 KiB blobs.
	var s3Mu sync.RWMutex
	s3Objects := make(map[string][]byte)
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/jjserver-blobs/")
		s3Mu.RLock()
		data, ok := s3Objects[key]
		s3Mu.RUnlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
		w.Header().Set("ETag", `"spilled-etag"`)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	}))
	defer s3Srv.Close()

	blobFetcher, err := store.NewMinIOBlobStore(s3Srv.URL, "jjserver-blobs", "ak", "sk", false)
	if err != nil {
		t.Fatalf("NewMinIOBlobStore: %v", err)
	}

	srcDir, octopusSHA, largeBlob := buildOctopusRepo(t, 16)
	st := &seededObjectStore{
		format:       "sha1",
		inline:       make(map[gitobj.OID]store.RawObject),
		spilledKeys:  make(map[gitobj.OID]spilledMeta),
		bookmarks:    map[string]gitobj.OID{"main": gitobj.MustParseOID(octopusSHA)},
		heads:        []gitobj.OID{gitobj.MustParseOID(octopusSHA)},
		blobs:        blobFetcher,
		verifyHashes: true,
	}
	s3Mu.Lock()
	extractRepoIntoSeededStore(t, srcDir, s3Objects, st)
	s3Mu.Unlock()
	if len(st.spilledKeys) == 0 {
		t.Fatalf("expected at least one >16 KiB blob spilled to S3")
	}

	s, err := New(st, "git", nil)
	if err != nil {
		t.Fatalf("syncer.New: %v", err)
	}

	workDir := filepath.Join(t.TempDir(), "warm-cache.git")
	// Wave 1: full initial sync via real git index-pack + git push over git-http-backend.
	rep1, err := s.Run(context.Background(), Config{
		ProjectID:        "linux-demo",
		RepoID:           "linux-demo-integration",
		GitServerURL:     gitServerURL,
		GitRepo:          "linux-wave",
		Branch:           "main",
		Transport:        TransportHTTPPush,
		WorkDir:          workDir,
		InitRemote:       true,
		Verify:           true,
		PackWorkers:      4,
		PackChunkObjects: 10, // Force multi-pack chunking!
		PackWindow:       10,
		BatchSize:        8,
		HTTPPostBuffer:   4096, // Force chunked HTTP push!
	})
	if err != nil {
		t.Fatalf("Wave 1 sync failed: %v (report=%+v)", err, rep1)
	}
	if !rep1.SHA1Parity || !rep1.FsckOK {
		t.Fatalf("Wave 1 verification failed: %+v", rep1)
	}
	if rep1.Incremental {
		t.Fatalf("Wave 1 against empty repo should have Incremental=false")
	}
	if rep1.CommitsSynced != 18 { // 1 base + 16 worker commits + 1 octopus merge
		t.Fatalf("Wave 1 commits_synced = %d, want 18", rep1.CommitsSynced)
	}
	if rep1.PackFilesWritten < 2 {
		t.Fatalf("expected multi-pack chunking, got PackFilesWritten=%d", rep1.PackFilesWritten)
	}
	if len(rep1.VerifiedRefs) != 1 || rep1.VerifiedRefs[0].ActualSHA1 != octopusSHA || rep1.VerifiedRefs[0].ParentCount != 16 {
		t.Fatalf("unexpected Wave 1 VerifiedRefs: %+v", rep1.VerifiedRefs)
	}

	// Clone back from real git-server and verify byte-exact SHA-1, spilled blob, executable bit, symlink!
	cloneDir := filepath.Join(t.TempDir(), "cloned")
	runGit(t, "", "clone", "-q", gitServerURL+"/linux-wave.git", cloneDir)
	if gotHead := runGit(t, cloneDir, "rev-parse", "HEAD"); gotHead != octopusSHA {
		t.Fatalf("cloned HEAD = %s, want %s", gotHead, octopusSHA)
	}
	gotCore, err := os.ReadFile(filepath.Join(cloneDir, "kernel", "sched", "core.c"))
	if err != nil || !bytes.Equal(gotCore, largeBlob) {
		t.Fatalf("cloned spilled blob mismatch (err=%v, len=%d)", err, len(gotCore))
	}
	if link, err := os.Readlink(filepath.Join(cloneDir, "build-link")); err != nil || link != "scripts/build.sh" {
		t.Fatalf("cloned symlink = %q (err=%v), want scripts/build.sh", link, err)
	}
	if info, err := os.Stat(filepath.Join(cloneDir, "scripts", "build.sh")); err != nil || info.Mode()&0o111 == 0 {
		t.Fatalf("cloned scripts/build.sh missing executable bit (err=%v, mode=%v)", err, info)
	}

	// Wave 2: add 2 new commits touching only scripts/ and verify incremental delta sync!
	runGit(t, srcDir, "checkout", "-q", "main")
	for i := 1; i <= 2; i++ {
		if err := os.WriteFile(filepath.Join(srcDir, "scripts", fmt.Sprintf("wave2_%d.sh", i)), []byte(fmt.Sprintf("#!/bin/sh\necho %d\n", i)), 0o755); err != nil {
			t.Fatalf("write wave2: %v", err)
		}
		runGit(t, srcDir, "add", "scripts")
		runGit(t, srcDir, "commit", "-q", "-m", fmt.Sprintf("wave2 commit %d", i))
	}
	wave2SHA := runGit(t, srcDir, "rev-parse", "HEAD")
	s3Mu.Lock()
	extractRepoIntoSeededStore(t, srcDir, s3Objects, st)
	s3Mu.Unlock()
	st.mu.Lock()
	st.bookmarks["main"] = gitobj.MustParseOID(wave2SHA)
	st.mu.Unlock()

	rep2, err := s.Run(context.Background(), Config{
		ProjectID:    "linux-demo",
		RepoID:       "linux-demo-integration",
		GitServerURL: gitServerURL,
		GitRepo:      "linux-wave",
		Branch:       "main",
		Transport:    TransportHTTPPush,
		WorkDir:      workDir,
		InitRemote:   true,
		Verify:       true,
	})
	if err != nil {
		t.Fatalf("Wave 2 incremental sync failed: %v (report=%+v)", err, rep2)
	}
	if !rep2.Incremental || !rep2.SHA1Parity || !rep2.FsckOK {
		t.Fatalf("Wave 2 unexpected flags: %+v", rep2)
	}
	if rep2.CommitsSynced != 2 {
		t.Fatalf("Wave 2 commits_synced = %d, want 2 (delta only)", rep2.CommitsSynced)
	}
	if rep2.ObjectsSynced >= rep1.ObjectsSynced {
		t.Fatalf("Wave 2 should sync only delta objects (%d vs Wave 1 %d)", rep2.ObjectsSynced, rep1.ObjectsSynced)
	}
	if rep2.VerifiedRefs[0].ActualSHA1 != wave2SHA || rep2.VerifiedRefs[0].CommitCount != 20 {
		t.Fatalf("Wave 2 verify mismatch: %+v", rep2.VerifiedRefs[0])
	}

	// Wave 3: identical ref -> fast no-op with 0 objects synced, still verified!
	rep3, err := s.Run(context.Background(), Config{
		ProjectID:    "linux-demo",
		RepoID:       "linux-demo-integration",
		GitServerURL: gitServerURL,
		GitRepo:      "linux-wave",
		Branch:       "main",
		Transport:    TransportHTTPPush,
		WorkDir:      workDir,
		InitRemote:   true,
		Verify:       true,
	})
	if err != nil {
		t.Fatalf("Wave 3 no-op sync failed: %v", err)
	}
	if !rep3.Incremental || rep3.ObjectsSynced != 0 || !rep3.SHA1Parity || !rep3.FsckOK {
		t.Fatalf("Wave 3 no-op mismatch: %+v", rep3)
	}
}

func TestEndToEndPackStream32ParentOctopusAndAllMode(t *testing.T) {
	gitServerURL := startRealGitServer(t)

	var s3Mu sync.RWMutex
	s3Objects := make(map[string][]byte)
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/jjserver-blobs/")
		s3Mu.RLock()
		data, ok := s3Objects[key]
		s3Mu.RUnlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
		w.Header().Set("ETag", `"spilled-etag"`)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	}))
	defer s3Srv.Close()

	blobFetcher, err := store.NewMinIOBlobStore(s3Srv.URL, "jjserver-blobs", "ak", "sk", false)
	if err != nil {
		t.Fatalf("NewMinIOBlobStore: %v", err)
	}

	srcDir, octopus32SHA, _ := buildOctopusRepo(t, 32)
	st := &seededObjectStore{
		format:       "sha1",
		inline:       make(map[gitobj.OID]store.RawObject),
		spilledKeys:  make(map[gitobj.OID]spilledMeta),
		bookmarks:    map[string]gitobj.OID{},
		blobs:        blobFetcher,
		verifyHashes: true,
	}
	s3Mu.Lock()
	extractRepoIntoSeededStore(t, srcDir, s3Objects, st)
	s3Mu.Unlock()

	s, err := New(st, "git", nil)
	if err != nil {
		t.Fatalf("syncer.New: %v", err)
	}

	// Sync 32-parent octopus merge via --transport=pack-stream and explicit --commit!
	rep, err := s.Run(context.Background(), Config{
		ProjectID:    "linux-32",
		GitServerURL: gitServerURL,
		GitRepo:      "linux-32-stream",
		Commits:      []string{octopus32SHA},
		Branch:       "refs/heads/octopus-32",
		SyncMode:     SyncModeAll,
		Transport:    TransportPackStream,
		InitRemote:   true,
		Verify:       true,
	})
	if err != nil {
		t.Fatalf("32-parent pack-stream sync failed: %v (rep=%+v)", err, rep)
	}
	if !rep.SHA1Parity || !rep.FsckOK {
		t.Fatalf("32-parent verify failed: %+v", rep)
	}
	if len(rep.VerifiedRefs) != 1 || rep.VerifiedRefs[0].ActualSHA1 != octopus32SHA || rep.VerifiedRefs[0].ParentCount != 32 || rep.VerifiedRefs[0].CommitCount != 34 {
		t.Fatalf("unexpected 32-parent verify result: %+v", rep.VerifiedRefs)
	}

	// Incremental wave via pack-stream (no local cache dir at all — uses /admin/repos/{repo}/has-objects!).
	runGit(t, srcDir, "checkout", "-q", "main")
	if err := os.WriteFile(filepath.Join(srcDir, "post_merge.txt"), []byte("after 32-way merge\n"), 0o644); err != nil {
		t.Fatalf("write post_merge.txt: %v", err)
	}
	runGit(t, srcDir, "add", "post_merge.txt")
	runGit(t, srcDir, "commit", "-q", "-m", "post 32-way merge commit")
	postSHA := runGit(t, srcDir, "rev-parse", "HEAD")
	s3Mu.Lock()
	extractRepoIntoSeededStore(t, srcDir, s3Objects, st)
	s3Mu.Unlock()

	rep2, err := s.Run(context.Background(), Config{
		ProjectID:    "linux-32",
		GitServerURL: gitServerURL,
		GitRepo:      "linux-32-stream",
		Commits:      []string{postSHA},
		Branch:       "refs/heads/octopus-32",
		SyncMode:     SyncModeReachable,
		Transport:    TransportPackStream,
		InitRemote:   true,
		Verify:       true,
	})
	if err != nil {
		t.Fatalf("pack-stream incremental failed: %v", err)
	}
	if !rep2.Incremental || rep2.CommitsSynced != 1 || !rep2.SHA1Parity || !rep2.FsckOK {
		t.Fatalf("unexpected pack-stream incremental report: %+v", rep2)
	}
}

func TestSyncFailsClosedOnCorruptedObjectHash(t *testing.T) {
	gitServerURL := startRealGitServer(t)

	srcDir := t.TempDir()
	runGit(t, srcDir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(srcDir, "a.txt"), []byte("original\n"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	runGit(t, srcDir, "add", "a.txt")
	runGit(t, srcDir, "commit", "-q", "-m", "clean")
	headSHA := runGit(t, srcDir, "rev-parse", "HEAD")

	st := &seededObjectStore{
		format:       "sha1",
		inline:       make(map[gitobj.OID]store.RawObject),
		spilledKeys:  make(map[gitobj.OID]spilledMeta),
		verifyHashes: true,
	}
	extractRepoIntoSeededStore(t, srcDir, map[string][]byte{}, st)

	// Tamper with the blob body in storage without changing its object_id.
	for oid, obj := range st.inline {
		if obj.Type == gitobj.OBJBlob {
			tampered := append([]byte(nil), obj.Body...)
			tampered[0] ^= 0xff
			obj.Body = tampered
			st.inline[oid] = obj
			break
		}
	}

	s, err := New(st, "git", nil)
	if err != nil {
		t.Fatalf("syncer.New: %v", err)
	}
	_, err = s.Run(context.Background(), Config{
		ProjectID:    "corrupt-proj",
		GitServerURL: gitServerURL,
		GitRepo:      "corrupt-repo",
		Commits:      []string{headSHA},
		InitRemote:   true,
		Verify:       true,
	})
	if err == nil || !strings.Contains(err.Error(), "sha1 mismatch") {
		t.Fatalf("expected fail-closed sha1 mismatch error, got: %v", err)
	}
}

func TestMultiRefBatchOverFourRefsRunsRealFsckAndVerifiesAll(t *testing.T) {
	gitServerURL := startRealGitServer(t)

	srcDir := t.TempDir()
	runGit(t, srcDir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(srcDir, "base.txt"), []byte("base\n"), 0o644); err != nil {
		t.Fatalf("write base: %v", err)
	}
	runGit(t, srcDir, "add", "base.txt")
	runGit(t, srcDir, "commit", "-q", "-m", "base")
	baseSHA := runGit(t, srcDir, "rev-parse", "HEAD")

	refsMap := make(map[string]string, 16)
	for i := 0; i < 16; i++ {
		branch := fmt.Sprintf("wave-%02d", i)
		runGit(t, srcDir, "checkout", "-q", "-b", branch, baseSHA)
		fname := fmt.Sprintf("f_%02d.txt", i)
		if err := os.WriteFile(filepath.Join(srcDir, fname), []byte(fmt.Sprintf("payload %d\n", i)), 0o644); err != nil {
			t.Fatalf("write %s: %v", fname, err)
		}
		runGit(t, srcDir, "add", fname)
		runGit(t, srcDir, "commit", "-q", "-m", fmt.Sprintf("commit %02d", i))
		refsMap["refs/heads/"+branch] = runGit(t, srcDir, "rev-parse", "HEAD")
	}

	st := &seededObjectStore{
		format:       "sha1",
		inline:       make(map[gitobj.OID]store.RawObject),
		spilledKeys:  make(map[gitobj.OID]spilledMeta),
		verifyHashes: true,
	}
	extractRepoIntoSeededStore(t, srcDir, map[string][]byte{}, st)

	s, err := New(st, "git", nil)
	if err != nil {
		t.Fatalf("syncer.New: %v", err)
	}
	rep, err := s.Run(context.Background(), Config{
		ProjectID:    "multi-ref-proj",
		GitServerURL: gitServerURL,
		GitRepo:      "multi-ref-repo",
		Refs:         refsMap,
		Transport:    TransportHTTPPush,
		InitRemote:   true,
		Verify:       true,
	})
	if err != nil {
		t.Fatalf("16-ref sync failed: %v (rep=%+v)", err, rep)
	}
	if !rep.SHA1Parity || !rep.FsckOK {
		t.Fatalf("expected sha1_parity=true and fsck_ok=true, got %+v", rep)
	}
	if len(rep.VerifiedRefs) != 16 {
		t.Fatalf("len(VerifiedRefs) = %d, want 16", len(rep.VerifiedRefs))
	}
	for i, rv := range rep.VerifiedRefs {
		if !rv.SHA1Match || !rv.FsckOK || rv.ActualSHA1 != refsMap[rv.Ref] || rv.ParentCount != 1 {
			t.Fatalf("ref %s verification mismatch: %+v", rv.Ref, rv)
		}
		if i == 0 && rv.CommitCount != 2 {
			t.Fatalf("ref 0 must run full rev-list --count (want 2, got %d)", rv.CommitCount)
		}
		if i > 0 && rv.CommitCount != 0 {
			t.Fatalf("ref %d should skip redundant rev-list --count (got %d)", i, rv.CommitCount)
		}
	}
}

func TestPreSeededGitServerWindowClosurePruning(t *testing.T) {
	gitServerURL := startRealGitServer(t)

	// Start a real path-style S3/MinIO HTTP server for spilled >16 KiB blobs.
	var s3Mu sync.RWMutex
	s3Objects := make(map[string][]byte)
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/jjserver-blobs/")
		s3Mu.RLock()
		data, ok := s3Objects[key]
		s3Mu.RUnlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
		w.Header().Set("ETag", `"spilled-etag"`)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	}))
	defer s3Srv.Close()

	blobFetcher, err := store.NewMinIOBlobStore(s3Srv.URL, "jjserver-blobs", "ak", "sk", false)
	if err != nil {
		t.Fatalf("NewMinIOBlobStore: %v", err)
	}

	// Build a multi-branch repo mirroring Linux --objects=window-closure:
	//   Pre-window (5 commits across 2 divergent branches): C0 -> PA1 -> PA2 (branch A) and C0 -> PB1 -> PB2 (branch B)
	//   Live window (3 commits): M = merge(PA2, PB2) -> W2 (large spilled blob + symlink) -> W3 (tip)
	srcDir := t.TempDir()
	runGit(t, srcDir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(srcDir, "root.txt"), []byte("root file\n"), 0o644); err != nil {
		t.Fatalf("write root: %v", err)
	}
	runGit(t, srcDir, "add", "root.txt")
	runGit(t, srcDir, "commit", "-q", "-m", "C0 root")
	c0 := runGit(t, srcDir, "rev-parse", "HEAD")

	// Branch A pre-window: PA1 -> PA2
	if err := os.WriteFile(filepath.Join(srcDir, "old_a.txt"), []byte("pre-window branch A v1\n"), 0o644); err != nil {
		t.Fatalf("write old_a v1: %v", err)
	}
	runGit(t, srcDir, "add", "old_a.txt")
	runGit(t, srcDir, "commit", "-q", "-m", "PA1")
	pa1 := runGit(t, srcDir, "rev-parse", "HEAD")

	if err := os.WriteFile(filepath.Join(srcDir, "old_a.txt"), []byte("pre-window branch A v2\n"), 0o644); err != nil {
		t.Fatalf("write old_a v2: %v", err)
	}
	runGit(t, srcDir, "add", "old_a.txt")
	runGit(t, srcDir, "commit", "-q", "-m", "PA2")
	pa2 := runGit(t, srcDir, "rev-parse", "HEAD")

	// Branch B pre-window (side branch NOT an ancestor of PA2!): PB1 -> PB2
	runGit(t, srcDir, "checkout", "-q", "-b", "side-pr", c0)
	if err := os.WriteFile(filepath.Join(srcDir, "old_b.txt"), []byte("pre-window branch B v1\n"), 0o644); err != nil {
		t.Fatalf("write old_b v1: %v", err)
	}
	runGit(t, srcDir, "add", "old_b.txt")
	runGit(t, srcDir, "commit", "-q", "-m", "PB1")
	pb1 := runGit(t, srcDir, "rev-parse", "HEAD")

	if err := os.WriteFile(filepath.Join(srcDir, "old_b.txt"), []byte("pre-window branch B v2\n"), 0o644); err != nil {
		t.Fatalf("write old_b v2: %v", err)
	}
	runGit(t, srcDir, "add", "old_b.txt")
	runGit(t, srcDir, "commit", "-q", "-m", "PB2")
	pb2 := runGit(t, srcDir, "rev-parse", "HEAD")

	// Live window: M merges PA2 + PB2, followed by W2 (spilled blob + symlink) and W3 (tip).
	runGit(t, srcDir, "checkout", "-q", "main")
	runGit(t, srcDir, "merge", "-q", "--no-ff", "side-pr", "-m", "M merge side-pr into window")
	mCommit := runGit(t, srcDir, "rev-parse", "HEAD")

	spilledData := bytes.Repeat([]byte("window-spilled-payload-0123456789\n"), 1200) // ~41 KiB > 16 KiB
	if err := os.WriteFile(filepath.Join(srcDir, "win_large.bin"), spilledData, 0o644); err != nil {
		t.Fatalf("write win_large.bin: %v", err)
	}
	if err := os.Symlink("old_b.txt", filepath.Join(srcDir, "win_link")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	runGit(t, srcDir, "add", ".")
	runGit(t, srcDir, "commit", "-q", "-m", "W2 spilled blob + symlink")
	w2 := runGit(t, srcDir, "rev-parse", "HEAD")

	if err := os.WriteFile(filepath.Join(srcDir, "win_tip.txt"), []byte("window tip\n"), 0o644); err != nil {
		t.Fatalf("write win_tip.txt: %v", err)
	}
	runGit(t, srcDir, "add", "win_tip.txt")
	runGit(t, srcDir, "commit", "-q", "-m", "W3 tip")
	w3 := runGit(t, srcDir, "rev-parse", "HEAD")

	// Populate PG+MinIO store with ALL commits, then INTENTIONALLY REMOVE all pre-window
	// trees and unique pre-window blobs (simulating --objects=window-closure!).
	st := &seededObjectStore{
		format:       "sha1",
		inline:       make(map[gitobj.OID]store.RawObject),
		spilledKeys:  make(map[gitobj.OID]spilledMeta),
		blobs:        blobFetcher,
		verifyHashes: true,
	}
	s3Mu.Lock()
	extractRepoIntoSeededStore(t, srcDir, s3Objects, st)
	s3Mu.Unlock()

	preWindowCommits := []string{c0, pa1, pa2, pb1, pb2}
	windowTrees := make(map[gitobj.OID]bool)
	for _, wc := range []string{mCommit, w2, w3} {
		treeHex := runGit(t, srcDir, "rev-parse", wc+"^{tree}")
		windowTrees[gitobj.MustParseOID(treeHex)] = true
	}
	removedPreTrees := 0
	for _, pc := range preWindowCommits {
		treeHex := runGit(t, srcDir, "rev-parse", pc+"^{tree}")
		tOID := gitobj.MustParseOID(treeHex)
		if !windowTrees[tOID] {
			delete(st.inline, tOID)
			removedPreTrees++
		}
	}
	if removedPreTrees < 4 {
		t.Fatalf("expected >=4 pre-window trees deleted from PG fixture, got %d", removedPreTrees)
	}

	s, err := New(st, "git", nil)
	if err != nil {
		t.Fatalf("syncer.New: %v", err)
	}

	// Sanity check: against an EMPTY git-server, syncing W3 MUST fail closed on the missing pre-window tree.
	if _, emptyErr := s.Run(context.Background(), Config{
		ProjectID:    "window-closure-proj",
		GitServerURL: gitServerURL,
		GitRepo:      "empty-should-fail",
		Commits:      []string{w3},
		InitRemote:   true,
		Verify:       true,
	}); emptyErr == nil || !strings.Contains(emptyErr.Error(), "missing from cc_objects") {
		t.Fatalf("expected missing pre-window tree error against empty repo, got: %v", emptyErr)
	}

	// Subtest 1: Default TransportAuto against pre-seeded git-server (PA2 + PB2 pushed as upstream boundaries).
	// Must select pack-stream (zero 3.5 GB git fetch), prune at PA2 & PB2 via /has-objects, sync ONLY M/W2/W3!
	resp, err := http.Post(gitServerURL+"/admin/repos/preseeded-auto/init", "", nil)
	if err != nil {
		t.Fatalf("init preseeded-auto: %v", err)
	}
	resp.Body.Close()
	runGit(t, srcDir, "push", "-q", gitServerURL+"/preseeded-auto.git",
		pa2+":refs/heads/upstream-base",
		pb2+":refs/upstream-parents/0",
	)

	repAuto, err := s.Run(context.Background(), Config{
		ProjectID:    "window-closure-proj",
		GitServerURL: gitServerURL,
		GitRepo:      "preseeded-auto",
		Commits:      []string{w3},
		Branch:       "main",
		// Transport omitted -> defaults to TransportAuto!
		InitRemote: true,
		Verify:     true,
	})
	if err != nil {
		t.Fatalf("TransportAuto pre-seeded sync failed: %v (rep=%+v)", err, repAuto)
	}
	if repAuto.Transport != TransportPackStream {
		t.Fatalf("TransportAuto on cold pre-seeded repo = %q, want %q", repAuto.Transport, TransportPackStream)
	}
	if !repAuto.Incremental || !repAuto.SHA1Parity || !repAuto.FsckOK {
		t.Fatalf("TransportAuto unexpected report: %+v", repAuto)
	}
	if repAuto.CommitsSynced != 3 {
		t.Fatalf("TransportAuto commits_synced = %d, want 3 (M, W2, W3 only)", repAuto.CommitsSynced)
	}
	if len(repAuto.VerifiedRefs) != 1 || repAuto.VerifiedRefs[0].ActualSHA1 != w3 || repAuto.VerifiedRefs[0].CommitCount != 8 {
		t.Fatalf("TransportAuto verified refs mismatch: %+v", repAuto.VerifiedRefs)
	}

	// Clone back from git-server and verify files from BOTH pre-seed branches AND window PG+MinIO!
	cloneDir := filepath.Join(t.TempDir(), "clone-preseeded")
	runGit(t, "", "clone", "-q", gitServerURL+"/preseeded-auto.git", cloneDir)
	if got := runGit(t, cloneDir, "rev-parse", "HEAD"); got != w3 {
		t.Fatalf("cloned HEAD = %s, want %s", got, w3)
	}
	if b, err := os.ReadFile(filepath.Join(cloneDir, "old_b.txt")); err != nil || string(b) != "pre-window branch B v2\n" {
		t.Fatalf("old_b.txt mismatch: err=%v content=%q", err, string(b))
	}
	if b, err := os.ReadFile(filepath.Join(cloneDir, "win_large.bin")); err != nil || !bytes.Equal(b, spilledData) {
		t.Fatalf("win_large.bin mismatch: err=%v len=%d", err, len(b))
	}
	if link, err := os.Readlink(filepath.Join(cloneDir, "win_link")); err != nil || link != "old_b.txt" {
		t.Fatalf("win_link = %q (err=%v), want old_b.txt", link, err)
	}

	// Subtest 2: Explicit TransportHTTPPush against pre-seeded git-server also prunes pre-window trees cleanly.
	resp2, err := http.Post(gitServerURL+"/admin/repos/preseeded-http/init", "", nil)
	if err != nil {
		t.Fatalf("init preseeded-http: %v", err)
	}
	resp2.Body.Close()
	runGit(t, srcDir, "push", "-q", gitServerURL+"/preseeded-http.git",
		pa2+":refs/heads/upstream-base",
		pb2+":refs/upstream-parents/0",
	)

	repHTTP, err := s.Run(context.Background(), Config{
		ProjectID:    "window-closure-proj",
		GitServerURL: gitServerURL,
		GitRepo:      "preseeded-http",
		Commits:      []string{w3},
		Branch:       "main",
		Transport:    TransportHTTPPush,
		InitRemote:   true,
		Verify:       true,
	})
	if err != nil {
		t.Fatalf("TransportHTTPPush pre-seeded sync failed: %v (rep=%+v)", err, repHTTP)
	}
	if repHTTP.Transport != TransportHTTPPush || !repHTTP.Incremental || repHTTP.CommitsSynced != 3 || !repHTTP.SHA1Parity || !repHTTP.FsckOK {
		t.Fatalf("TransportHTTPPush pre-seeded report mismatch: %+v", repHTTP)
	}

	// Subtest 3: TransportPackStream against a git-server seeded with objects/pack/ ONLY (0 refs!).
	resp3, err := http.Post(gitServerURL+"/admin/repos/preseeded-norefs/init", "", nil)
	if err != nil {
		t.Fatalf("init preseeded-norefs: %v", err)
	}
	resp3.Body.Close()
	revObjs := runGit(t, srcDir, "rev-list", "--objects", pa2, pb2)
	packCmd := exec.Command("git", "pack-objects", "--stdout", "--quiet")
	packCmd.Dir = srcDir
	packCmd.Stdin = strings.NewReader(revObjs + "\n")
	prePack, err := packCmd.Output()
	if err != nil {
		t.Fatalf("pack pre-window objects: %v", err)
	}
	// Stream pre-window pack with ZERO ref updates (git ls-remote stays empty!).
	psResp, err := http.Post(gitServerURL+"/admin/repos/preseeded-norefs/receive-pack-stream", "application/x-git-packfile", bytes.NewReader(prePack))
	if err != nil || psResp.StatusCode != http.StatusOK {
		t.Fatalf("seed zero-ref pack: err=%v resp=%v", err, psResp)
	}
	psResp.Body.Close()

	repNoRefs, err := s.Run(context.Background(), Config{
		ProjectID:    "window-closure-proj",
		GitServerURL: gitServerURL,
		GitRepo:      "preseeded-norefs",
		Commits:      []string{w3},
		Branch:       "main",
		Transport:    TransportPackStream,
		InitRemote:   true,
		Verify:       true,
	})
	if err != nil {
		t.Fatalf("TransportPackStream zero-ref pre-seeded sync failed: %v (rep=%+v)", err, repNoRefs)
	}
	if !repNoRefs.Incremental || repNoRefs.CommitsSynced != 3 || !repNoRefs.SHA1Parity || !repNoRefs.FsckOK {
		t.Fatalf("TransportPackStream zero-ref report mismatch: %+v", repNoRefs)
	}
}

func TestVerifyRemoteRefsFailsClosedOnHTTP500AndRefError(t *testing.T) {
	oid := gitobj.MustParseOID(strings.Repeat("a", 40))
	targetRefs := make(map[string]gitobj.OID, 6)
	for i := 0; i < 6; i++ {
		targetRefs[fmt.Sprintf("refs/heads/r%02d", i)] = oid
	}

	st := &seededObjectStore{format: "sha1"}
	s, err := New(st, "git", nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Case 1: Ref 0 returns 200 OK with real fsck_ok=true; ref 3 returns HTTP 500 with sha1_match=true.
	srv500 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ref := r.URL.Query().Get("ref")
		w.Header().Set("Content-Type", "application/json")
		if ref == "refs/heads/r03" {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = fmt.Fprintf(w, `{"ok":false,"ref":%q,"sha1":%q,"expected_sha1":%q,"sha1_match":true,"fsck_ok":false,"error":"rev-list parents failed"}`, ref, oid.Hex(), oid.Hex())
			return
		}
		w.WriteHeader(http.StatusOK)
		if r.URL.Query().Get("skip_fsck") == "1" {
			_, _ = fmt.Fprintf(w, `{"ok":false,"ref":%q,"sha1":%q,"expected_sha1":%q,"sha1_match":true,"fsck_ok":false,"fsck_skipped":true,"count_skipped":true}`, ref, oid.Hex(), oid.Hex())
			return
		}
		_, _ = fmt.Fprintf(w, `{"ok":true,"ref":%q,"sha1":%q,"expected_sha1":%q,"sha1_match":true,"fsck_ok":true,"commit_count":1}`, ref, oid.Hex(), oid.Hex())
	}))
	defer srv500.Close()

	_, sha1OK, fsckOK, vErr := s.verifyRemoteRefs(context.Background(), srv500.URL, "repo", targetRefs)
	if vErr == nil || !strings.Contains(vErr.Error(), "HTTP 500") || sha1OK || fsckOK {
		t.Fatalf("expected fail-closed HTTP 500 error, got sha1OK=%v fsckOK=%v err=%v", sha1OK, fsckOK, vErr)
	}

	// Case 2: Ref 0 returns 200 OK with real fsck_ok=true; ref 4 returns HTTP 200 with non-empty error.
	srv200Err := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ref := r.URL.Query().Get("ref")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if ref == "refs/heads/r04" {
			_, _ = fmt.Fprintf(w, `{"ok":false,"ref":%q,"sha1":%q,"expected_sha1":%q,"sha1_match":true,"fsck_ok":false,"fsck_skipped":true,"count_skipped":true,"error":"corrupt ref"}`, ref, oid.Hex(), oid.Hex())
			return
		}
		if r.URL.Query().Get("skip_fsck") == "1" {
			_, _ = fmt.Fprintf(w, `{"ok":false,"ref":%q,"sha1":%q,"expected_sha1":%q,"sha1_match":true,"fsck_ok":false,"fsck_skipped":true,"count_skipped":true}`, ref, oid.Hex(), oid.Hex())
			return
		}
		_, _ = fmt.Fprintf(w, `{"ok":true,"ref":%q,"sha1":%q,"expected_sha1":%q,"sha1_match":true,"fsck_ok":true,"commit_count":1}`, ref, oid.Hex(), oid.Hex())
	}))
	defer srv200Err.Close()

	_, sha1OK, fsckOK, vErr = s.verifyRemoteRefs(context.Background(), srv200Err.URL, "repo", targetRefs)
	if vErr == nil || !strings.Contains(vErr.Error(), "corrupt ref") || sha1OK || fsckOK {
		t.Fatalf("expected fail-closed ref error on HTTP 200, got sha1OK=%v fsckOK=%v err=%v", sha1OK, fsckOK, vErr)
	}
}
