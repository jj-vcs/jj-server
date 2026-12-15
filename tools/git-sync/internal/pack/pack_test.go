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

package pack

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"

	"jjserver.io/jjserver/tools/git-sync/internal/gitobj"
)

func TestChunkerAndWritePackVerifiedByGitIndexPack(t *testing.T) {
	bareDir := t.TempDir()
	initCmd := exec.Command("git", "init", "--bare", bareDir)
	if out, err := initCmd.CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v\n%s", err, string(out))
	}

	// Build real Git objects: small blob, empty blob, >128 KiB blob, tree, commit.
	smallBlob := []byte("hello packfile v2\n")
	emptyBlob := []byte{}
	largeBlob := bytes.Repeat([]byte("0123456789abcdef\n"), 9000) // ~153 KiB

	smallOID := gitobj.HashObject(gitobj.OBJBlob, smallBlob)
	emptyOID := gitobj.HashObject(gitobj.OBJBlob, emptyBlob)
	largeOID := gitobj.HashObject(gitobj.OBJBlob, largeBlob)

	var treeBody bytes.Buffer
	treeBody.WriteString("100644 empty.txt\x00")
	treeBody.Write(emptyOID[:])
	treeBody.WriteString("100644 large.bin\x00")
	treeBody.Write(largeOID[:])
	treeBody.WriteString("100644 small.txt\x00")
	treeBody.Write(smallOID[:])
	treeOID := gitobj.HashObject(gitobj.OBJTree, treeBody.Bytes())

	commitBody := []byte("tree " + treeOID.Hex() + "\n" +
		"author Test <test@jjserver.dev> 1700000000 +0000\n" +
		"committer Test <test@jjserver.dev> 1700000000 +0000\n\n" +
		"packfile v2 test commit\n")
	commitOID := gitobj.HashObject(gitobj.OBJCommit, commitBody)

	// Force multiple pack chunks (maxObjects=2) and parallel compression (workers=4).
	chunker := NewChunker(2, 1<<20, 4, func(packStream io.Reader, objectCount int, rawBytes int64) error {
		cmd := exec.Command("git", "--git-dir", bareDir, "index-pack", "--stdin")
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
		cmd.Stdin = packStream
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git index-pack --stdin (count=%d raw=%d): %v\n%s", objectCount, rawBytes, err, string(out))
		}
		return nil
	})

	for _, e := range []Entry{
		{Type: gitobj.OBJCommit, Body: commitBody},
		{Type: gitobj.OBJTree, Body: treeBody.Bytes()},
		{Type: gitobj.OBJBlob, Body: smallBlob},
		{Type: gitobj.OBJBlob, Body: emptyBlob},
		{Type: gitobj.OBJBlob, Body: largeBlob},
	} {
		if err := chunker.Add(e.Type, e.Body); err != nil {
			t.Fatalf("chunker.Add: %v", err)
		}
	}
	if err := chunker.Flush(); err != nil {
		t.Fatalf("chunker.Flush: %v", err)
	}
	if chunker.PacksWritten != 3 || chunker.TotalObjects != 5 {
		t.Fatalf("unexpected chunk stats: packs=%d objects=%d", chunker.PacksWritten, chunker.TotalObjects)
	}

	// Update ref and run git fsck --full + cat-file verification.
	upd := exec.Command("git", "--git-dir", bareDir, "update-ref", "refs/heads/main", commitOID.Hex())
	if out, err := upd.CombinedOutput(); err != nil {
		t.Fatalf("git update-ref: %v\n%s", err, string(out))
	}
	fsck := exec.Command("git", "--git-dir", bareDir, "fsck", "--full", "--strict")
	if out, err := fsck.CombinedOutput(); err != nil {
		t.Fatalf("git fsck --full --strict failed: %v\n%s", err, string(out))
	}
	catOut, err := exec.Command("git", "--git-dir", bareDir, "cat-file", "blob", largeOID.Hex()).Output()
	if err != nil {
		t.Fatalf("git cat-file blob: %v", err)
	}
	if !bytes.Equal(catOut, largeBlob) {
		t.Fatalf("large blob mismatch: got %d bytes want %d", len(catOut), len(largeBlob))
	}
	revOut, err := exec.Command("git", "--git-dir", bareDir, "rev-parse", "refs/heads/main").Output()
	if err != nil || strings.TrimSpace(string(revOut)) != commitOID.Hex() {
		t.Fatalf("rev-parse = %q (err=%v), want %s", strings.TrimSpace(string(revOut)), err, commitOID.Hex())
	}
}
