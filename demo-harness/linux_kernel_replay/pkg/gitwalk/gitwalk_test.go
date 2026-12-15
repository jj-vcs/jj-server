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

package gitwalk

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"jjserver.io/jjserver/demo-harness/linux_kernel_replay/pkg/grpcwire"
)

func buildRawTreeBytes(entries []struct {
	mode string
	name string
	oid  OID
}) []byte {
	var buf bytes.Buffer
	for _, e := range entries {
		buf.WriteString(e.mode)
		buf.WriteByte(' ')
		buf.WriteString(e.name)
		buf.WriteByte(0)
		buf.Write(e.oid[:])
	}
	return buf.Bytes()
}

func TestParseRawGitTreeAllModes(t *testing.T) {
	oidFile := ComputeGitObjectSHA1("blob", []byte("hello"))
	oidOld := ComputeGitObjectSHA1("blob", []byte("legacy-2005"))
	oidExec := ComputeGitObjectSHA1("blob", []byte("#!/bin/sh\n"))
	oidSym := ComputeGitObjectSHA1("blob", []byte("../arch/x86"))
	oidSub := EmptyTreeOID
	oidGitlink := ComputeGitObjectSHA1("commit", []byte("tree "+EmptyTreeOID.Hex()+"\n\nsubmod\n"))

	raw := buildRawTreeBytes([]struct {
		mode string
		name string
		oid  OID
	}{
		{"100644", "README", oidFile},
		{"100664", "OLD_2005", oidOld},
		{"100755", "run.sh", oidExec},
		{"120000", "asm", oidSym},
		{"40000", "drivers", oidSub},
		{"040000", "include", oidSub},
		{"160000", "ext_submod", oidGitlink},
	})

	entries, err := ParseRawGitTree(raw)
	if err != nil {
		t.Fatalf("ParseRawGitTree() unexpected error: %v", err)
	}
	wantKinds := []TreeEntryKind{
		EntryFile, EntryFile, EntryExecutable, EntrySymlink, EntryTree, EntryTree, EntryGitlink,
	}
	if len(entries) != len(wantKinds) {
		t.Fatalf("ParseRawGitTree() len = %d, want %d", len(entries), len(wantKinds))
	}
	for i, wantKind := range wantKinds {
		if entries[i].Kind != wantKind {
			t.Errorf("ParseRawGitTree() entry[%d] (%s mode=%s) kind = %v, want %v",
				i, entries[i].Name, entries[i].Mode, entries[i].Kind, wantKind)
		}
	}
	if entries[0].OID != oidFile || entries[6].OID != oidGitlink {
		t.Errorf("ParseRawGitTree() OID mismatch: first=%s last=%s", entries[0].OID.Hex(), entries[6].OID.Hex())
	}

	// Empty tree parses cleanly and hashes to Git's canonical empty tree SHA-1.
	emptyEntries, err := ParseRawGitTree(nil)
	if err != nil || len(emptyEntries) != 0 {
		t.Errorf("ParseRawGitTree(nil) = (%v, %v), want empty nil error", emptyEntries, err)
	}
	if got := ComputeGitObjectSHA1("tree", nil); got != EmptyTreeOID {
		t.Errorf("ComputeGitObjectSHA1(tree, nil) = %s, want %s", got.Hex(), EmptyTreeOID.Hex())
	}
}

func TestParseRawGitTreeMalformed(t *testing.T) {
	tests := []struct {
		name string
		raw  []byte
	}{
		{name: "missing_space", raw: []byte("100644README")},
		{name: "missing_nul", raw: []byte("100644 README")},
		{name: "truncated_oid", raw: []byte("100644 README\x0012345")},
		{name: "bad_octal_mode", raw: []byte("999999 README\x0012345678901234567890")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseRawGitTree(tc.raw); err == nil {
				t.Errorf("ParseRawGitTree(%q) = nil error, want error", tc.name)
			}
		})
	}
}

func TestParseRawGitCommitOctopusMergetagAndLatin1(t *testing.T) {
	var b bytes.Buffer
	fmt.Fprintf(&b, "tree %s\n", EmptyTreeOID.Hex())
	var wantParents []OID
	for i := range 66 {
		p := ComputeGitObjectSHA1("commit", []byte(fmt.Sprintf("parent-%d", i)))
		wantParents = append(wantParents, p)
		fmt.Fprintf(&b, "parent %s\n", p.Hex())
	}
	b.WriteString("author J\xfcrgen <j@example.org> 1400000000 +0200\n")
	b.WriteString("committer Linus Torvalds <torvalds@linux-foundation.org> 1400000100 -0700\n")
	b.WriteString("encoding ISO-8859-1\n")
	b.WriteString("mergetag object 1111111111111111111111111111111111111111\n")
	b.WriteString(" parent 2222222222222222222222222222222222222222\n")
	b.WriteString(" type commit\n")
	b.WriteString("gpgsig -----BEGIN PGP SIGNATURE-----\n")
	b.WriteString(" iQEzBAABCAAdFiEE\n")
	b.WriteString(" -----END PGP SIGNATURE-----\n")
	b.WriteString("\nMerge 66 subsystem branches\n\nBody details.\n")

	parsed, err := ParseRawGitCommit(b.Bytes())
	if err != nil {
		t.Fatalf("ParseRawGitCommit() unexpected error: %v", err)
	}
	if parsed.Tree != EmptyTreeOID {
		t.Errorf("parsed.Tree = %s, want %s", parsed.Tree.Hex(), EmptyTreeOID.Hex())
	}
	if len(parsed.Parents) != 66 {
		t.Fatalf("len(parsed.Parents) = %d, want 66 (must ignore indented mergetag parent line)", len(parsed.Parents))
	}
	if parsed.Parents[0] != wantParents[0] || parsed.Parents[65] != wantParents[65] {
		t.Errorf("parsed.Parents boundaries mismatch")
	}
	if !parsed.HasMergeTag || !parsed.HasGPGSig || parsed.Encoding != "ISO-8859-1" {
		t.Errorf("parsed headers = (mergetag=%v gpgsig=%v enc=%q), want (true, true, ISO-8859-1)",
			parsed.HasMergeTag, parsed.HasGPGSig, parsed.Encoding)
	}
	if parsed.Subject != "Merge 66 subsystem branches" {
		t.Errorf("parsed.Subject = %q, want %q", parsed.Subject, "Merge 66 subsystem branches")
	}
}

func TestDedupStoreConcurrentAndResume(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ckpt")
	ds, state, err := OpenDedupStore(dir, 1024)
	if err != nil {
		t.Fatalf("OpenDedupStore() error: %v", err)
	}
	if state.LastCommitIndex != 0 {
		t.Errorf("initial checkpoint LastCommitIndex = %d, want 0", state.LastCommitIndex)
	}

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			var batch []OID
			for i := range 50 {
				batch = append(batch, ComputeGitObjectSHA1("blob", []byte(fmt.Sprintf("w%d-%d", worker, i))))
			}
			if mErr := ds.MarkUploaded(KindTagBlob, batch); mErr != nil {
				t.Errorf("MarkUploaded(worker=%d) error: %v", worker, mErr)
			}
		}(g)
	}
	wg.Wait()

	commitOID := ComputeGitObjectSHA1("commit", []byte("c1"))
	if err := ds.MarkUploaded(KindTagCommit, []OID{commitOID}); err != nil {
		t.Fatalf("MarkUploaded(commit) error: %v", err)
	}
	if err := ds.SaveCheckpoint(CheckpointState{
		SchemaVersion:   "1",
		Backend:         "spanner-graph",
		LastCommitIndex: 42,
		LastCommitOID:   commitOID.Hex(),
		CommitsIngested: 42,
		BlobsIngested:   400,
	}); err != nil {
		t.Fatalf("SaveCheckpoint() error: %v", err)
	}
	if err := ds.Close(); err != nil {
		t.Fatalf("Close() error: %v", err)
	}

	// Re-open from disk and verify exact OID & checkpoint recovery.
	ds2, state2, err := OpenDedupStore(dir, 1024)
	if err != nil {
		t.Fatalf("OpenDedupStore(resume) error: %v", err)
	}
	defer ds2.Close()

	if ds2.Blobs.Len() != 400 || !ds2.Commits.Contains(commitOID) {
		t.Errorf("resumed dedup counts = (blobs=%d, hasCommit=%v), want (400, true)",
			ds2.Blobs.Len(), ds2.Commits.Contains(commitOID))
	}
	if state2.LastCommitIndex != 42 || state2.LastCommitOID != commitOID.Hex() {
		t.Errorf("resumed checkpoint = (%d, %q), want (42, %q)",
			state2.LastCommitIndex, state2.LastCommitOID, commitOID.Hex())
	}
}

func TestCatFilePoolAndWavePlannerOnRealBareRepo(t *testing.T) {
	gitBin, err := exec.LookPath("git")
	if err != nil {
		t.Skip("git binary not found on PATH")
	}

	repoDir := filepath.Join(t.TempDir(), "real.git")
	runGitMust(t, gitBin, "", "init", "--bare", repoDir)

	// Populate real Git objects: empty file, shared blob, large blob, symlink, nested tree, and 3-parent octopus merge.
	emptyBlob := writeGitBlob(t, gitBin, repoDir, nil)
	sharedBlob := writeGitBlob(t, gitBin, repoDir, []byte("shared kernel header\n"))
	largePayload := bytes.Repeat([]byte("A"), 128*1024) // > 64 KiB custom test chunk threshold
	largeBlob := writeGitBlob(t, gitBin, repoDir, largePayload)
	symBlob := writeGitBlob(t, gitBin, repoDir, []byte("../shared.h"))

	subTree := writeGitTree(t, gitBin, repoDir, fmt.Sprintf(
		"100644 blob %s\tempty.c\n120000 blob %s\tlink.h\n100644 blob %s\tbig_reg.h\n",
		emptyBlob, symBlob, largeBlob,
	))
	rootTree1 := writeGitTree(t, gitBin, repoDir, fmt.Sprintf(
		"100644 blob %s\tshared.h\n040000 tree %s\tdrivers\n",
		sharedBlob, subTree,
	))
	c1 := writeGitCommit(t, gitBin, repoDir, rootTree1, nil, "Initial Linux commit")

	// Branch A, B, C modifying different files while reusing sharedBlob and largeBlob!
	blobA := writeGitBlob(t, gitBin, repoDir, []byte("mm change\n"))
	treeA := writeGitTree(t, gitBin, repoDir, fmt.Sprintf(
		"100644 blob %s\tshared.h\n100644 blob %s\tmm.c\n040000 tree %s\tdrivers\n",
		sharedBlob, blobA, subTree,
	))
	cA := writeGitCommit(t, gitBin, repoDir, treeA, []string{c1}, "mm: tweak allocator")

	blobB := writeGitBlob(t, gitBin, repoDir, []byte("net change\n"))
	treeB := writeGitTree(t, gitBin, repoDir, fmt.Sprintf(
		"100644 blob %s\tshared.h\n100644 blob %s\tnet.c\n040000 tree %s\tdrivers\n",
		sharedBlob, blobB, subTree,
	))
	cB := writeGitCommit(t, gitBin, repoDir, treeB, []string{c1}, "net: tweak tcp")

	blobC := writeGitBlob(t, gitBin, repoDir, []byte("fs change\n"))
	treeC := writeGitTree(t, gitBin, repoDir, fmt.Sprintf(
		"100644 blob %s\tshared.h\n100644 blob %s\tfs.c\n040000 tree %s\tdrivers\n",
		sharedBlob, blobC, subTree,
	))
	cC := writeGitCommit(t, gitBin, repoDir, treeC, []string{c1}, "fs: tweak vfs")

	mergeTree := writeGitTree(t, gitBin, repoDir, fmt.Sprintf(
		"100644 blob %s\tshared.h\n100644 blob %s\tmm.c\n100644 blob %s\tnet.c\n100644 blob %s\tfs.c\n040000 tree %s\tdrivers\n",
		sharedBlob, blobA, blobB, blobC, subTree,
	))
	cMerge := writeGitCommit(t, gitBin, repoDir, mergeTree, []string{cA, cB, cC}, "Merge 3 branches (octopus)")
	runGitMust(t, gitBin, repoDir, "update-ref", "HEAD", cMerge)

	commits, err := ListCommitsTopoReverse(t.Context(), gitBin, repoDir, "", "HEAD")
	if err != nil {
		t.Fatalf("ListCommitsTopoReverse() error: %v", err)
	}
	if len(commits) != 5 {
		t.Fatalf("ListCommitsTopoReverse() count = %d, want 5", len(commits))
	}
	if commits[0].Hex() != c1 || commits[4].Hex() != cMerge {
		t.Errorf("topo order endpoints = (%s, %s), want (%s, %s)", commits[0].Hex(), commits[4].Hex(), c1, cMerge)
	}

	pool, err := NewCatFilePool(gitBin, repoDir, 2)
	if err != nil {
		t.Fatalf("NewCatFilePool() error: %v", err)
	}
	defer pool.Close()

	ds, _, err := OpenDedupStore(filepath.Join(t.TempDir(), "wave-ckpt"), 64)
	if err != nil {
		t.Fatalf("OpenDedupStore() error: %v", err)
	}
	defer ds.Close()

	opts := WaveOptions{
		MaxBatchItems:          16,
		MaxBatchBytes:          4 << 20,
		ChunkThresholdBytes:    64 << 10, // force 128 KiB largeBlob onto chunked path
		MaxTreeEntriesPerBatch: 100,
	}
	// Wave 1: root commit c1.
	plan1, err := PlanWave(t.Context(), commits[:1], pool, ds, opts)
	if err != nil {
		t.Fatalf("PlanWave(wave1) error: %v", err)
	}
	if len(plan1.ChunkedBlobs) != 1 || plan1.ChunkedBlobs[0].OID.Hex() != largeBlob {
		t.Fatalf("wave1 ChunkedBlobs = %+v, want 1 entry for %s", plan1.ChunkedBlobs, largeBlob)
	}
	if plan1.UniqueSymlinks != 1 {
		t.Errorf("wave1 UniqueSymlinks = %d, want 1", plan1.UniqueSymlinks)
	}
	if plan1.UniqueTrees != 2 {
		t.Errorf("wave1 UniqueTrees = %d, want 2 (rootTree1 + subTree)", plan1.UniqueTrees)
	}
	// Simulate successful wave1 upload marking OIDs in dedup store.
	for _, cb := range plan1.ChunkedBlobs {
		_ = ds.MarkUploaded(KindTagBlob, []OID{cb.OID})
	}
	for _, bg := range plan1.BlobAndSymlinkBatches {
		_ = ds.MarkUploaded(KindTagBlob, bg.BlobOIDs)
		_ = ds.MarkUploaded(KindTagSymlink, bg.SymlinkOIDs)
	}
	for _, tg := range plan1.TreeBatches {
		_ = ds.MarkUploaded(KindTagTree, tg.TreeOIDs)
	}
	for _, cg := range plan1.CommitBatches {
		_ = ds.MarkUploaded(KindTagCommit, cg.CommitOIDs)
	}

	// Wave 2: remaining 4 commits MUST NOT re-upload sharedBlob, largeBlob, symBlob, or subTree!
	plan2, err := PlanWave(t.Context(), commits[1:], pool, ds, opts)
	if err != nil {
		t.Fatalf("PlanWave(wave2) error: %v", err)
	}
	if len(plan2.ChunkedBlobs) != 0 {
		t.Errorf("wave2 ChunkedBlobs = %d, want 0 (already deduped)", len(plan2.ChunkedBlobs))
	}
	if plan2.UniqueBlobs != 3 {
		t.Errorf("wave2 UniqueBlobs = %d, want 3 (blobA, blobB, blobC only)", plan2.UniqueBlobs)
	}
	if plan2.UniqueSymlinks != 0 {
		t.Errorf("wave2 UniqueSymlinks = %d, want 0 (already deduped)", plan2.UniqueSymlinks)
	}
	if plan2.UniqueTrees != 4 {
		t.Errorf("wave2 UniqueTrees = %d, want 4 (treeA, treeB, treeC, mergeTree; subTree deduped)", plan2.UniqueTrees)
	}
	if plan2.UniqueCommits != 4 {
		t.Errorf("wave2 UniqueCommits = %d, want 4", plan2.UniqueCommits)
	}
	// Verify every tree & commit item carries verbatim raw_git_tree/raw_git_commit and exact expected_id.
	for _, cg := range plan2.CommitBatches {
		for _, it := range cg.Items {
			if it.Kind != grpcwire.BatchItemCommit || len(it.RawGitCommit) == 0 || len(it.ExpectedID) != 20 {
				t.Errorf("unexpected commit batch item: kind=%d rawLen=%d expLen=%d", it.Kind, len(it.RawGitCommit), len(it.ExpectedID))
			}
			computed := ComputeGitObjectSHA1("commit", it.RawGitCommit)
			if hex.EncodeToString(it.ExpectedID) != computed.Hex() {
				t.Errorf("commit SHA-1 mismatch: expected_id=%x computed=%s", it.ExpectedID, computed.Hex())
			}
		}
	}

	// Verify DiscoverRepoInventory finds the 3-parent octopus merge and large blob.
	inv, err := DiscoverRepoInventory(t.Context(), gitBin, repoDir, "", "HEAD", "drivers/big_reg.h")
	if err != nil {
		t.Fatalf("DiscoverRepoInventory() error: %v", err)
	}
	if inv.TotalCommits != 5 || inv.LargestOctopusOID != cMerge || inv.LargestOctopusParents != 3 || inv.LargeBlobOID != largeBlob {
		t.Errorf("DiscoverRepoInventory() = %+v, want total=5 octopus=%s(3) largeBlob=%s",
			inv, cMerge, largeBlob)
	}

	// Verify selective ClosureCommits (--objects=window-closure) uploads ALL 5 commits verbatim
	// while walking trees/blobs ONLY for the designated closure commit(s).
	closureDS, _, err := OpenDedupStore(filepath.Join(t.TempDir(), "closure-ckpt"), 64)
	if err != nil {
		t.Fatalf("OpenDedupStore(closure) error: %v", err)
	}
	defer closureDS.Close()

	closureOpts := opts
	closureOpts.ClosureCommits = map[OID]struct{}{commits[4]: {}} // only HEAD merge in closure
	closurePlan, err := PlanWave(t.Context(), commits, pool, closureDS, closureOpts)
	if err != nil {
		t.Fatalf("PlanWave(window-closure) error: %v", err)
	}
	if closurePlan.UniqueCommits != 5 {
		t.Errorf("window-closure UniqueCommits = %d, want 5 (100%% of commits verbatim)", closurePlan.UniqueCommits)
	}
	if closurePlan.UniqueTrees != 2 {
		t.Errorf("window-closure UniqueTrees = %d, want 2 (mergeTree + subTree only; skipped non-closure rootTree1/treeA/treeB/treeC)", closurePlan.UniqueTrees)
	}
	if len(closurePlan.ChunkedBlobs) != 1 || closurePlan.ChunkedBlobs[0].OID.Hex() != largeBlob {
		t.Errorf("window-closure ChunkedBlobs = %d, want 1 (%s)", len(closurePlan.ChunkedBlobs), largeBlob)
	}
}

func runGitMust(t *testing.T, gitBin, repoDir string, args ...string) string {
	t.Helper()
	var full []string
	if repoDir != "" {
		full = append(full, "--git-dir="+repoDir)
	}
	full = append(full, args...)
	cmd := exec.CommandContext(t.Context(), gitBin, full...)
	cmd.Env = append(cmd.Env,
		"GIT_AUTHOR_NAME=Linux Dev",
		"GIT_AUTHOR_EMAIL=dev@kernel.org",
		"GIT_AUTHOR_DATE=1700000000 +0000",
		"GIT_COMMITTER_NAME=Linus Torvalds",
		"GIT_COMMITTER_EMAIL=torvalds@linux-foundation.org",
		"GIT_COMMITTER_DATE=1700000000 +0000",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", full, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func writeGitBlob(t *testing.T, gitBin, repoDir string, data []byte) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), gitBin, "--git-dir="+repoDir, "hash-object", "-w", "--stdin")
	cmd.Stdin = bytes.NewReader(data)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git hash-object failed: %v\n%s", err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func writeGitTree(t *testing.T, gitBin, repoDir, spec string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), gitBin, "--git-dir="+repoDir, "mktree")
	cmd.Stdin = strings.NewReader(spec)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git mktree failed: %v\n%s", err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func writeGitCommit(t *testing.T, gitBin, repoDir, tree string, parents []string, msg string) string {
	t.Helper()
	args := []string{"commit-tree", tree}
	for _, p := range parents {
		args = append(args, "-p", p)
	}
	args = append(args, "-m", msg)
	return runGitMust(t, gitBin, repoDir, args...)
}

func TestReadRepoRefStorage(t *testing.T) {
	gitBin, err := exec.LookPath("git")
	if err != nil {
		t.Skip("git binary not found")
	}
	filesRepo := filepath.Join(t.TempDir(), "files.git")
	runGitMust(t, gitBin, "", "init", "--bare", "--ref-format=files", filesRepo)
	gotFiles, err := ReadRepoRefStorage(t.Context(), gitBin, filesRepo)
	if err != nil {
		t.Fatalf("ReadRepoRefStorage(files) failed: %v", err)
	}
	if gotFiles != "" {
		t.Errorf("ReadRepoRefStorage(files) = %q, want empty", gotFiles)
	}

	rtRepo := filepath.Join(t.TempDir(), "reftable.git")
	cmd := exec.CommandContext(t.Context(), gitBin, "init", "--bare", "--ref-format=reftable", rtRepo)
	if out, initErr := cmd.CombinedOutput(); initErr != nil {
		t.Skipf("git does not support --ref-format=reftable (%v): %s", initErr, string(out))
	}
	gotRT, err := ReadRepoRefStorage(t.Context(), gitBin, rtRepo)
	if err != nil {
		t.Fatalf("ReadRepoRefStorage(reftable) failed: %v", err)
	}
	if gotRT != "reftable" {
		t.Errorf("ReadRepoRefStorage(reftable) = %q, want reftable", gotRT)
	}
}
