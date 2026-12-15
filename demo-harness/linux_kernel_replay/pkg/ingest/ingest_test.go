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

package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/config"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/gitwalk"
	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/grpcwire"
)

func TestParseGraphzJSON(t *testing.T) {
	raw := []byte(`{
		"enabled": true,
		"backend": "spanner-graph",
		"graph_name": "JjServerMetadataGraph",
		"database": "instances/spanner-a/databases/jjserver",
		"projects": 2,
		"repos": 4,
		"objects": 10500000,
		"commits": 1350000,
		"commit_parent_edges": 1480000,
		"tree_entry_edges": 62000000,
		"gql_queries_total": 420,
		"gql_errors_total": 0,
		"gql_p50_ms": 8.45,
		"gql_p95_ms": 21.30
	}`)
	got, err := ParseGraphzJSON(raw)
	if err != nil {
		t.Fatalf("ParseGraphzJSON() error: %v", err)
	}
	if !got.Enabled || got.Backend != "spanner-graph" || got.Commits != 1350000 || got.TreeEntryEdges != 62000000 || got.GQLP95Ms != 21.3 {
		t.Errorf("ParseGraphzJSON() = %+v, want enabled=true spanner-graph 1350000 commits 62M tree edges", got)
	}
}

func TestParseDFOutput(t *testing.T) {
	rawBytes := "Filesystem     1-blocks        Used   Available Capacity Mounted on\n/dev/sdb   107374182400 21474836480 85899345920      20% /var/lib/spanner\n"
	got, ok := ParseDFOutput("spanner-a-rt-0", rawBytes)
	if !ok {
		t.Fatalf("ParseDFOutput(1-blocks) ok = false, want true")
	}
	if got.PodName != "spanner-a-rt-0" || got.MountPath != "/var/lib/spanner" || got.UsedPct != 20 || got.TotalBytes != 107374182400 {
		t.Errorf("ParseDFOutput(1-blocks) = %+v, want pod=spanner-a-rt-0 mount=/var/lib/spanner usedPct=20 totalBytes=107374182400", got)
	}

	rawKiB := "Filesystem     1024-blocks     Used Available Capacity Mounted on\n/dev/sdc         102626232 12730076  89879772      13% /spanner\n"
	gotKiB, ok := ParseDFOutput("spanner-a-rt-0", rawKiB)
	if !ok {
		t.Fatalf("ParseDFOutput(1024-blocks) ok = false, want true")
	}
	if gotKiB.MountPath != "/spanner" || gotKiB.TotalBytes != 102626232*1024 || gotKiB.UsedBytes != 12730076*1024 || gotKiB.UsedPct != 12.4 {
		t.Errorf("ParseDFOutput(1024-blocks) = %+v, want mount=/spanner totalBytes=%d usedBytes=%d usedPct=12.4", gotKiB, int64(102626232)*1024, int64(12730076)*1024)
	}
}

func TestRunParallelCancelsOnFirstError(t *testing.T) {
	wantErr := errors.New("boom")
	var ran atomic.Int32
	err := runParallel(t.Context(), 4, 100, func(_ context.Context, idx int) error {
		ran.Add(1)
		if idx == 5 {
			return wantErr
		}
		return nil
	})
	if !errors.Is(err, wantErr) {
		t.Errorf("runParallel() err = %v, want %v", err, wantErr)
	}
}

func TestNextWaveEndAdaptiveSizing(t *testing.T) {
	commits := make([]gitwalk.OID, 200)
	for i := range commits {
		commits[i] = gitwalk.ComputeGitObjectSHA1("commit", []byte(fmt.Sprintf("c-%d", i)))
	}
	closure := map[gitwalk.OID]struct{}{
		commits[0]:   {}, // root milestone
		commits[120]: {}, // octopus milestone
	}
	for i := 130; i < 200; i++ {
		closure[commits[i]] = struct{}{} // consecutive live window
	}
	// Cursor at root milestone 0 -> isolated 1-commit snapshot wave.
	if got := nextWaveEnd(commits, 0, closure, 512); got != 1 {
		t.Errorf("nextWaveEnd(cursor=0, root snapshot) = %d, want 1", got)
	}
	// Cursor at commit 1 (non-closure) -> stops right before closure milestone 120.
	if got := nextWaveEnd(commits, 1, closure, 512); got != 120 {
		t.Errorf("nextWaveEnd(cursor=1, before milestone 120) = %d, want 120", got)
	}
	// Cursor at commit 120 (isolated milestone) -> isolated 1-commit snapshot wave.
	if got := nextWaveEnd(commits, 120, closure, 512); got != 121 {
		t.Errorf("nextWaveEnd(cursor=120, octopus snapshot) = %d, want 121", got)
	}
	// Cursor at live-window base 130 (entering closure) -> isolated 1-commit base snapshot wave.
	if got := nextWaveEnd(commits, 130, closure, 512); got != 131 {
		t.Errorf("nextWaveEnd(cursor=130, window base) = %d, want 131", got)
	}
	// Cursor at commit 131 (consecutive closure delta) -> 64-commit closure wave (195).
	if got := nextWaveEnd(commits, 131, closure, 512); got != 195 {
		t.Errorf("nextWaveEnd(cursor=131, consecutive deltas) = %d, want 195", got)
	}
	// --objects=all (nil closure) starts small at root commit 0 (32).
	if got := nextWaveEnd(commits, 0, nil, 512); got != 32 {
		t.Errorf("nextWaveEnd(cursor=0, objects=all) = %d, want 32", got)
	}
}

func TestBuildClosureCommitSet(t *testing.T) {
	commits := make([]gitwalk.OID, 10)
	for i := range commits {
		commits[i] = gitwalk.ComputeGitObjectSHA1("commit", []byte(fmt.Sprintf("k-%d", i)))
	}
	inv := gitwalk.RepoInventory{
		RootCommitOID:     commits[0].Hex(),
		RootCommitOIDs:    []string{commits[0].Hex()},
		LargestOctopusOID: commits[3].Hex(),
	}

	// Small repo (10 commits) with LiveWindowCommits=500 -> all 10 commits in closure.
	cfgSmall := config.Config{LiveWindowCommits: 500}
	gotSmall := buildClosureCommitSet(t.Context(), cfgSmall, inv, commits)
	if len(gotSmall) != 10 {
		t.Errorf("len(buildClosureCommitSet(10 commits, win=500)) = %d, want 10", len(gotSmall))
	}

	// Narrow window (2 commits -> base + 2 = commits[7..9]) + root[0] + octopus[3] = 5 commits.
	cfgWin := config.Config{LiveWindowCommits: 2}
	gotWin := buildClosureCommitSet(t.Context(), cfgWin, inv, commits)
	if len(gotWin) != 5 {
		t.Errorf("len(buildClosureCommitSet(10 commits, win=2)) = %d, want 5", len(gotWin))
	}
	for _, idx := range []int{0, 3, 7, 8, 9} {
		if _, ok := gotWin[commits[idx]]; !ok {
			t.Errorf("expected commit[%d] in closure set", idx)
		}
	}
}

// recordingUploader counts what an upload sends, in place of jj-server.
type recordingUploader struct {
	mu         sync.Mutex
	batchItems int
	largeBlobs int
	repos      map[string]bool
	failBatch  error
	// readTrees records the probes; readTreeErr is what the server answers to them.
	readTrees   []string
	readTreeErr error
	ensured     []string
	ensureErr   error
}

func (r *recordingUploader) EnsureRepository(_ context.Context, projectID, repoID string) (grpcwire.EnsureRepositoryResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensured = append(r.ensured, projectID+"/"+repoID)
	return grpcwire.EnsureRepositoryResponse{ProjectID: projectID, RepoID: repoID}, r.ensureErr
}

func (r *recordingUploader) ReadTree(_ context.Context, _, treeHex string) (grpcwire.ReadTreeResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.readTrees = append(r.readTrees, treeHex)
	return grpcwire.ReadTreeResult{TreeID: treeHex}, r.readTreeErr
}

func (r *recordingUploader) BatchWrite(_ context.Context, projectID, repoID string, items []grpcwire.BatchItem) ([]grpcwire.BatchResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failBatch != nil {
		return nil, r.failBatch
	}
	r.batchItems += len(items)
	r.repos[projectID+"/"+repoID] = true
	return make([]grpcwire.BatchResult, len(items)), nil
}

func (r *recordingUploader) UploadLargeBlob(_ context.Context, projectID, repoID, _ string, _, _ []byte) (grpcwire.FinalizedChunkedFile, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.largeBlobs++
	r.repos[projectID+"/"+repoID] = true
	return grpcwire.FinalizedChunkedFile{}, nil
}

func TestUploadCommitClosuresUploadsEachTreeOnce(t *testing.T) {
	repo := filepath.Join(t.TempDir(), "repo")
	if err := os.MkdirAll(filepath.Join(repo, "dir"), 0o755); err != nil {
		t.Fatalf("os.MkdirAll() failed: %v", err)
	}
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "git", append([]string{"-C", repo}, args...)...)
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null",
			"GIT_AUTHOR_NAME=Dev", "GIT_AUTHOR_EMAIL=dev@kernel.example", "GIT_COMMITTER_NAME=Dev", "GIT_COMMITTER_EMAIL=dev@kernel.example")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	write := func(rel string, content []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, rel), content, 0o644); err != nil {
			t.Fatalf("os.WriteFile(%q) failed: %v", rel, err)
		}
	}
	git("init", "-q", "-b", "main")
	write("a.txt", []byte("a1\n"))
	write("dir/b.txt", []byte("b1\n"))
	if err := os.Symlink("a.txt", filepath.Join(repo, "link")); err != nil {
		t.Fatalf("os.Symlink() failed: %v", err)
	}
	git("add", "-A")
	git("commit", "-q", "-m", "first")
	first := git("rev-parse", "HEAD")
	write("a.txt", []byte("a2\n"))
	write("big.bin", bytes.Repeat([]byte("0123456789abcdef"), 512))
	git("add", "-A")
	git("commit", "-q", "-m", "second")
	second := git("rev-parse", "HEAD")

	cfg := config.DefaultConfig(func(string) string { return "" })
	cfg.ProjectID, cfg.RepoID, cfg.Workers = "proj", "repo", 4
	// An 8 KiB file is above this threshold, so it must take the chunked path.
	cfg.ChunkThreshold = 4096
	gitDir := filepath.Join(repo, ".git")
	dedupDir := filepath.Join(t.TempDir(), "closure-dedup")

	up := &recordingUploader{repos: map[string]bool{}}
	got, err := UploadCommitClosures(t.Context(), cfg, up, gitDir, first, []string{first, second}, dedupDir)
	if err != nil {
		t.Fatalf("UploadCommitClosures() error: %v", err)
	}
	// first: commit, root tree, dir tree, a.txt, b.txt, link. second: commit, new root tree, new a.txt, chunked big.bin.
	got.WallSeconds, got.PayloadBytes, got.BatchRPCs = 0, 0, 0
	want := ClosureUploadStats{Commits: 2, Trees: 3, Blobs: 3, Symlinks: 1, ChunkedBlobs: 1}
	if got != want {
		t.Errorf("UploadCommitClosures() stats = %+v, want %+v", got, want)
	}
	if up.batchItems != 9 || up.largeBlobs != 1 || len(up.repos) != 1 || !up.repos["proj/repo"] {
		t.Errorf("uploader saw %d batch items, %d large blobs, repos %v; want 9, 1, only proj/repo", up.batchItems, up.largeBlobs, up.repos)
	}

	if len(up.readTrees) != 0 {
		t.Errorf("first UploadCommitClosures() probed the server for %v, want no probe because the dedup store was new", up.readTrees)
	}

	// A kept store is trusted only after the server returned the root tree of the probe commit.
	firstTree := git("rev-parse", first+"^{tree}")
	again := &recordingUploader{repos: map[string]bool{}}
	got, err = UploadCommitClosures(t.Context(), cfg, again, gitDir, first, []string{first, second}, dedupDir)
	if err != nil || got.Commits != 0 || again.batchItems != 0 || again.largeBlobs != 0 || got.DedupStoreDiscarded {
		t.Errorf("second UploadCommitClosures() = (%+v, %v) with %d batch items, want nothing uploaded because the dedup store persists",
			got, err, again.batchItems)
	}
	if len(again.readTrees) != 1 || again.readTrees[0] != firstTree {
		t.Errorf("second UploadCommitClosures() probed %v, want one read of the root tree %s", again.readTrees, firstTree)
	}

	// The server answers the probe with another error: the run fails and the store stays.
	down := &recordingUploader{repos: map[string]bool{}, readTreeErr: &grpcwire.StatusError{Method: "ReadTree", Code: grpcwire.CodeUnavailable, Message: "connection refused"}}
	if _, err := UploadCommitClosures(t.Context(), cfg, down, gitDir, first, []string{first, second}, dedupDir); err == nil || !strings.Contains(err.Error(), "probing the server for tree "+firstTree) || down.batchItems != 0 {
		t.Errorf("UploadCommitClosures(probe unavailable) = (err %v, %d batch items), want a probe error and no upload", err, down.batchItems)
	}
	kept := &recordingUploader{repos: map[string]bool{}}
	if got, err := UploadCommitClosures(t.Context(), cfg, kept, gitDir, first, []string{first, second}, dedupDir); err != nil || got.Commits != 0 || kept.batchItems != 0 {
		t.Errorf("UploadCommitClosures(after a failed probe) = (%+v, %v) with %d batch items, want the store kept and nothing uploaded", got, err, kept.batchItems)
	}

	// The server no longer holds the tree, for example after a reset: the store is discarded and all is uploaded again.
	lost := &recordingUploader{repos: map[string]bool{}, readTreeErr: fmt.Errorf("read failed: %w", &grpcwire.StatusError{Method: "ReadTree", Code: grpcwire.CodeNotFound, Message: "tree not found"})}
	got, err = UploadCommitClosures(t.Context(), cfg, lost, gitDir, first, []string{first, second}, dedupDir)
	if err != nil || got.Commits != 2 || lost.batchItems != 9 || !got.DedupStoreDiscarded {
		t.Errorf("UploadCommitClosures(server lost the tree) = (%+v, %v) with %d batch items, want a fresh upload of 2 commits and 9 batch items with dedup_store_discarded", got, err, lost.batchItems)
	}

	// Another server gets its own store, so everything is uploaded to it.
	otherCfg := cfg
	otherCfg.ServerAddr = "http://other-jj-server:50051"
	if ClosureDedupDir(dedupDir, otherCfg) == ClosureDedupDir(dedupDir, cfg) {
		t.Fatalf("ClosureDedupDir() is the same for two server addresses")
	}
	other := &recordingUploader{repos: map[string]bool{}}
	got, err = UploadCommitClosures(t.Context(), otherCfg, other, gitDir, first, []string{first, second}, dedupDir)
	if err != nil || got.Commits != 2 || other.batchItems != 9 {
		t.Errorf("UploadCommitClosures(other server) = (%+v, %v) with %d batch items, want 2 commits and 9 batch items", got, err, other.batchItems)
	}

	// A store whose identity file does not match is discarded, not trusted.
	if err := os.WriteFile(filepath.Join(ClosureDedupDir(dedupDir, cfg), "identity"), []byte("some other server\n"), 0o644); err != nil {
		t.Fatalf("os.WriteFile(identity) failed: %v", err)
	}
	fresh := &recordingUploader{repos: map[string]bool{}}
	got, err = UploadCommitClosures(t.Context(), cfg, fresh, gitDir, first, []string{first, second}, dedupDir)
	if err != nil || got.Commits != 2 || fresh.batchItems != 9 {
		t.Errorf("UploadCommitClosures(identity mismatch) = (%+v, %v) with %d batch items, want a fresh upload of 2 commits and 9 batch items", got, err, fresh.batchItems)
	}

	if len(up.ensured) != 1 || up.ensured[0] != "proj/repo" {
		t.Errorf("EnsureRepository calls = %v, want [proj/repo]", up.ensured)
	}
	if _, err := UploadCommitClosures(t.Context(), cfg, &recordingUploader{ensureErr: errors.New("denied")}, gitDir, first, []string{first}, filepath.Join(t.TempDir(), "e")); err == nil || !strings.Contains(err.Error(), "EnsureRepository") {
		t.Errorf("UploadCommitClosures(EnsureRepository error) = %v, want EnsureRepository error", err)
	}
	if _, err := UploadCommitClosures(t.Context(), cfg, up, gitDir, first, []string{"not-an-oid"}, filepath.Join(t.TempDir(), "d")); err == nil {
		t.Errorf("UploadCommitClosures(bad OID) = nil error, want error")
	}
	citcWS := t.TempDir()
	if err := os.Mkdir(filepath.Join(citcWS, ".citc"), 0o755); err != nil {
		t.Fatalf("mkdir .citc: %v", err)
	}
	if _, err := UploadCommitClosures(t.Context(), cfg, up, gitDir, first, []string{first}, filepath.Join(citcWS, "dedup")); !errors.Is(err, config.ErrCitCPath) {
		t.Errorf("UploadCommitClosures(.citc dedup dir) err = %v, want errors.Is(ErrCitCPath)", err)
	}
	failing := &recordingUploader{repos: map[string]bool{}, failBatch: errors.New("server unavailable")}
	if _, err := UploadCommitClosures(t.Context(), cfg, failing, gitDir, first, []string{first}, filepath.Join(t.TempDir(), "d2")); err == nil || !strings.Contains(err.Error(), "server unavailable") {
		t.Errorf("UploadCommitClosures(failing uploader) err = %v, want the uploader error", err)
	}
}

func TestUploadCommitClosuresUploadsConnectingCommitDAGWithoutExtraTrees(t *testing.T) {
	repo := filepath.Join(t.TempDir(), "repo-dag")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatalf("os.MkdirAll() failed: %v", err)
	}
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "git", append([]string{"-C", repo}, args...)...)
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null",
			"GIT_AUTHOR_NAME=Dev", "GIT_AUTHOR_EMAIL=dev@kernel.example", "GIT_COMMITTER_NAME=Dev", "GIT_COMMITTER_EMAIL=dev@kernel.example")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	write := func(rel string, content []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, rel), content, 0o644); err != nil {
			t.Fatalf("os.WriteFile(%q) failed: %v", rel, err)
		}
	}

	// Build ancestor -> base -> mid1 -> mid2 -> tip, plus a side branch from base -> side1 -> sideTip.
	// Only base, tip, and sideTip are in closure oids; ancestor must stay excluded, while mid1, mid2,
	// and side1 must upload as commit-only headers with zero extra trees or ephemeral blobs.
	git("init", "-q", "-b", "main")
	write("a.txt", []byte("anc\n"))
	git("add", "-A")
	git("commit", "-q", "-m", "ancestor")

	write("a.txt", []byte("base\n"))
	git("add", "-A")
	git("commit", "-q", "-m", "base")
	base := git("rev-parse", "HEAD")

	write("ephemeral1.txt", []byte("only-in-mid1\n"))
	git("add", "-A")
	git("commit", "-q", "-m", "mid1")
	mid1 := git("rev-parse", "HEAD")

	if err := os.Remove(filepath.Join(repo, "ephemeral1.txt")); err != nil {
		t.Fatalf("os.Remove() failed: %v", err)
	}
	write("ephemeral2.txt", []byte("only-in-mid2\n"))
	git("add", "-A")
	git("commit", "-q", "-m", "mid2")

	if err := os.Remove(filepath.Join(repo, "ephemeral2.txt")); err != nil {
		t.Fatalf("os.Remove() failed: %v", err)
	}
	write("a.txt", []byte("tip\n"))
	git("add", "-A")
	git("commit", "-q", "-m", "tip")
	tip := git("rev-parse", "HEAD")

	git("checkout", "-q", "-b", "side", base)
	write("ephemeral_side.txt", []byte("only-in-side1\n"))
	git("add", "-A")
	git("commit", "-q", "-m", "side1")

	if err := os.Remove(filepath.Join(repo, "ephemeral_side.txt")); err != nil {
		t.Fatalf("os.Remove() failed: %v", err)
	}
	write("side.txt", []byte("side-final\n"))
	git("add", "-A")
	git("commit", "-q", "-m", "sideTip")
	sideTip := git("rev-parse", "HEAD")

	cfg := config.DefaultConfig(func(string) string { return "" })
	cfg.ProjectID, cfg.RepoID, cfg.Workers = "proj", "repo", 4
	gitDir := filepath.Join(repo, ".git")
	dedupDir := filepath.Join(t.TempDir(), "closure-dag-dedup")

	up := &recordingUploader{repos: map[string]bool{}}
	got, err := UploadCommitClosures(t.Context(), cfg, up, gitDir, tip, []string{base, tip, sideTip}, dedupDir)
	if err != nil {
		t.Fatalf("UploadCommitClosures() error: %v", err)
	}
	// Commits: base, mid1, mid2, tip, side1, sideTip = 6 (ancestor excluded).
	// Trees: only root trees of base, tip, sideTip = 3 (none for mid1, mid2, side1).
	// Blobs: base a.txt, tip a.txt, sideTip side.txt = 3 (none of ephemeral1/ephemeral2/ephemeral_side).
	if got.Commits != 6 || got.Trees != 3 || got.Blobs != 3 {
		t.Errorf("UploadCommitClosures(DAG) = {Commits:%d Trees:%d Blobs:%d}, want {6 3 3}", got.Commits, got.Trees, got.Blobs)
	}

	// Promoting formerly commit-only mid1 into oids must upload its unseen tree and ephemeral1.txt
	// blob without re-uploading any already-uploaded commit object.
	up2 := &recordingUploader{repos: map[string]bool{}}
	got2, err := UploadCommitClosures(t.Context(), cfg, up2, gitDir, tip, []string{base, mid1, tip, sideTip}, dedupDir)
	if err != nil {
		t.Fatalf("UploadCommitClosures(promote mid1) error: %v", err)
	}
	if got2.Commits != 0 || got2.Trees != 1 || got2.Blobs != 1 {
		t.Errorf("UploadCommitClosures(promote mid1) = {Commits:%d Trees:%d Blobs:%d}, want {0 1 1}", got2.Commits, got2.Trees, got2.Blobs)
	}

	// Disjoint orphan histories without a common octopus merge-base must fail closed.
	git("checkout", "-q", "--orphan", "unrelated")
	git("rm", "-rf", "-q", ".")
	write("orphan.txt", []byte("orphan\n"))
	git("add", "-A")
	git("commit", "-q", "-m", "orphan")
	orphan := git("rev-parse", "HEAD")
	if _, err := UploadCommitClosures(t.Context(), cfg, up2, gitDir, tip, []string{tip, orphan}, filepath.Join(t.TempDir(), "disjoint")); err == nil || !strings.Contains(err.Error(), "no common octopus merge-base") {
		t.Errorf("UploadCommitClosures(disjoint) err = %v, want fail-closed merge-base error", err)
	}
}

func TestDescribeResourceTelemetry(t *testing.T) {
	if got := DescribeResourceTelemetry(""); ResourceTelemetrySampled(got) {
		t.Errorf("DescribeResourceTelemetry(\"\") = %q, want a not-sampled label", got)
	}
	if got := DescribeResourceTelemetry("kubectl-binary-that-does-not-exist-xyz"); ResourceTelemetrySampled(got) {
		t.Errorf("DescribeResourceTelemetry(missing) = %q, want a not-sampled label", got)
	}
	if got := DescribeResourceTelemetry("sh"); !ResourceTelemetrySampled(got) {
		t.Errorf("DescribeResourceTelemetry(sh) = %q, want a sampled label", got)
	}
	if !ResourceTelemetrySampled("") {
		t.Error("ResourceTelemetrySampled(\"\") = false, want true for legacy summaries")
	}
}
