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

package gitvectors

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func isolatedTempDir(t *testing.T) string {
	t.Helper()
	base := filepath.Join(os.TempDir(), "jj-server-work", "gitvec")
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", base, err)
	}
	dir, err := os.MkdirTemp(base, "gitvec-test-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestGoldenVectors(t *testing.T) {
	vs, err := LoadVectors()
	if err != nil {
		t.Fatalf("LoadVectors: %v", err)
	}
	if len(vs.Blobs) < 5 || len(vs.Trees) < 5 || len(vs.Commits) < 5 {
		t.Fatalf("unexpectedly small golden vector set: blobs=%d trees=%d commits=%d",
			len(vs.Blobs), len(vs.Trees), len(vs.Commits))
	}

	for _, bv := range vs.Blobs {
		t.Run("blob/"+bv.Name, func(t *testing.T) {
			var raw []byte
			if bv.ContentHex != "" {
				raw, err = hex.DecodeString(bv.ContentHex)
				if err != nil {
					t.Fatalf("DecodeString: %v", err)
				}
			} else {
				raw = []byte(bv.ContentUTF8)
			}
			gotSHA1 := HashBlobHex(raw)
			if gotSHA1 != bv.ExpectedSHA {
				t.Errorf("HashBlobHex(%q) = %s, want %s", bv.Name, gotSHA1, bv.ExpectedSHA)
			}
			if bv.ExpectedCAS != "" {
				gotSHA256 := HashBlobSHA256Hex(raw)
				if gotSHA256 != bv.ExpectedCAS {
					t.Errorf("HashBlobSHA256Hex(%q) = %s, want %s", bv.Name, gotSHA256, bv.ExpectedCAS)
				}
			}
		})
	}

	for _, tv := range vs.Trees {
		t.Run("tree/"+tv.Name, func(t *testing.T) {
			sorted := SortTreeEntries(tv.Entries)
			gotNames := make([]string, len(sorted))
			for i, e := range sorted {
				gotNames[i] = e.Name
			}
			if !slices.Equal(gotNames, tv.SortedNames) {
				t.Errorf("SortTreeEntries(%q) = %v, want %v", tv.Name, gotNames, tv.SortedNames)
			}
			_, gotSHA1, err := HashTree(tv.Entries)
			if err != nil {
				t.Fatalf("HashTree(%q): %v", tv.Name, err)
			}
			if gotSHA1 != tv.ExpectedSHA {
				t.Errorf("HashTree(%q) = %s, want %s", tv.Name, gotSHA1, tv.ExpectedSHA)
			}
		})
	}

	for _, cv := range vs.Commits {
		t.Run("commit/"+cv.Name, func(t *testing.T) {
			_, gotSHA1, err := HashCommit(cv.Spec)
			if err != nil {
				t.Fatalf("HashCommit(%q): %v", cv.Name, err)
			}
			if gotSHA1 != cv.ExpectedSHA {
				t.Errorf("HashCommit(%q) = %s, want %s", cv.Name, gotSHA1, cv.ExpectedSHA)
			}
		})
	}
}

func TestReverseHexChangeID(t *testing.T) {
	var zero [16]byte
	if got := EncodeChangeIDReverseHex(zero[:]); got != RootChangeIDReverseHex {
		t.Fatalf("zero change id = %q, want %q", got, RootChangeIDReverseHex)
	}
	sample, err := hex.DecodeString("4e9d34e045a4d0ba75cf992d4d17bded")
	if err != nil {
		t.Fatal(err)
	}
	const wantRev = "vlqmwvlzvupvmzopsunkqqxmvmysomlm"
	gotRev := EncodeChangeIDReverseHex(sample)
	if gotRev != wantRev {
		t.Fatalf("EncodeChangeIDReverseHex = %q, want %q", gotRev, wantRev)
	}
	roundTrip, err := DecodeChangeIDReverseHex(gotRev)
	if err != nil {
		t.Fatalf("DecodeChangeIDReverseHex: %v", err)
	}
	if !bytes.Equal(roundTrip, sample) {
		t.Fatalf("roundTrip = %x, want %x", roundTrip, sample)
	}
}

func TestLiveGitCrossCheck(t *testing.T) {
	if _, err := exec.LookPath("/usr/bin/git"); err != nil {
		t.Skip("/usr/bin/git not installed")
	}
	repoDir := isolatedTempDir(t)
	runGit := func(stdin []byte, args ...string) string {
		t.Helper()
		cmd := exec.Command("/usr/bin/git", args...)
		cmd.Dir = repoDir
		cmd.Env = append(os.Environ(),
			"GIT_CONFIG_NOSYSTEM=1",
			"HOME="+repoDir,
		)
		if stdin != nil {
			cmd.Stdin = bytes.NewReader(stdin)
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}

	runGit(nil, "init", "-q", ".")

	vs, err := LoadVectors()
	if err != nil {
		t.Fatalf("LoadVectors: %v", err)
	}

	// 1. Verify every golden blob against `git hash-object -w --stdin`.
	for _, bv := range vs.Blobs {
		var raw []byte
		if bv.ContentHex != "" {
			raw, _ = hex.DecodeString(bv.ContentHex)
		} else {
			raw = []byte(bv.ContentUTF8)
		}
		gitSHA := runGit(raw, "hash-object", "-w", "--stdin")
		if gitSHA != bv.ExpectedSHA {
			t.Fatalf("git hash-object(%q) = %s, golden = %s", bv.Name, gitSHA, bv.ExpectedSHA)
		}
	}

	// 2. Verify every golden tree against `git mktree` and `git cat-file -p`.
	for _, tv := range vs.Trees {
		var mktreeIn bytes.Buffer
		for _, e := range tv.Entries {
			objType := "blob"
			mode := string(e.Mode)
			if e.Mode.IsDir() {
				objType = "tree"
				mode = "040000"
			}
			fmt.Fprintf(&mktreeIn, "%s %s %s\t%s\n", mode, objType, e.OIDHex, e.Name)
		}
		gitSHA := runGit(mktreeIn.Bytes(), "mktree")
		if gitSHA != tv.ExpectedSHA {
			t.Fatalf("git mktree(%q) = %s, golden = %s", tv.Name, gitSHA, tv.ExpectedSHA)
		}
		lsOut := runGit(nil, "ls-tree", gitSHA)
		var lsNames []string
		if lsOut != "" {
			for _, line := range strings.Split(lsOut, "\n") {
				parts := strings.SplitN(line, "\t", 2)
				lsNames = append(lsNames, parts[1])
			}
		}
		if !slices.Equal(lsNames, tv.SortedNames) {
			t.Fatalf("git ls-tree(%q) names = %v, want %v", tv.Name, lsNames, tv.SortedNames)
		}
	}

	// 3. Verify Jujutsu-header commits via `git hash-object -t commit` + `git cat-file -p`,
	// then verify standard multi-parent commits via `git commit-tree`.
	for _, cv := range vs.Commits {
		body, _, err := SerializeCommit(cv.Spec)
		if err != nil {
			t.Fatalf("SerializeCommit(%q): %v", cv.Name, err)
		}
		gitCommitSHA := runGit(body, "hash-object", "-t", "commit", "-w", "--stdin")
		if gitCommitSHA != cv.ExpectedSHA {
			t.Fatalf("git hash-object commit(%q) = %s, want %s", cv.Name, gitCommitSHA, cv.ExpectedSHA)
		}
		// Ensure git parses the commit headers and body cleanly.
		catCmd := exec.Command("/usr/bin/git", "cat-file", "-p", gitCommitSHA)
		catCmd.Dir = repoDir
		catOut, err := catCmd.Output()
		if err != nil {
			t.Fatalf("git cat-file -p %s: %v", gitCommitSHA, err)
		}
		if !bytes.Equal(catOut, body) {
			t.Fatalf("git cat-file -p mismatch for %q:\ngot:\n%s\nwant:\n%s", cv.Name, string(catOut), string(body))
		}
	}

	plainSpec := CommitSpec{
		Tree:    vs.Trees[3].ExpectedSHA,
		Parents: []string{vs.Commits[0].ExpectedSHA, vs.Commits[2].ExpectedSHA},
		Author: Signature{
			Name:            "Plain Git",
			Email:           "git@example.com",
			UnixSeconds:     1710000000,
			TZOffsetMinutes: -300,
		},
		Committer: Signature{
			Name:            "Plain Git",
			Email:           "git@example.com",
			UnixSeconds:     1710000010,
			TZOffsetMinutes: 120,
		},
		Message: "Standard multi-parent git commit\n",
	}
	_, ourPlainSHA, err := HashCommit(plainSpec)
	if err != nil {
		t.Fatalf("HashCommit plain: %v", err)
	}
	cmd := exec.Command("/usr/bin/git", "commit-tree", plainSpec.Tree,
		"-p", plainSpec.Parents[0],
		"-p", plainSpec.Parents[1],
	)
	cmd.Dir = repoDir
	cmd.Stdin = strings.NewReader(plainSpec.Message)
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Plain Git",
		"GIT_AUTHOR_EMAIL=git@example.com",
		"GIT_AUTHOR_DATE=1710000000 -0500",
		"GIT_COMMITTER_NAME=Plain Git",
		"GIT_COMMITTER_EMAIL=git@example.com",
		"GIT_COMMITTER_DATE=1710000010 +0200",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git commit-tree: %v\n%s", err, string(out))
	}
	if got := strings.TrimSpace(string(out)); got != ourPlainSHA {
		t.Fatalf("git commit-tree SHA = %s, HashCommit = %s", got, ourPlainSHA)
	}
}

func TestLiveJujutsuCompatibility(t *testing.T) {
	if _, err := exec.LookPath("/usr/bin/jj"); err != nil {
		t.Skip("/usr/bin/jj not installed")
	}
	if _, err := exec.LookPath("/usr/bin/git"); err != nil {
		t.Skip("/usr/bin/git not installed")
	}

	repoDir := isolatedTempDir(t)
	shortStateDir, err := os.MkdirTemp("/tmp", "jjst-*")
	if err != nil {
		shortStateDir = repoDir
	} else {
		t.Cleanup(func() { _ = os.RemoveAll(shortStateDir) })
	}
	runJJ := func(args ...string) string {
		t.Helper()
		fullArgs := append([]string{
			"--no-pager",
			"--color=never",
			"--config", `user.name="JJ Server Test"`,
			"--config", `user.email="jjserver@example.com"`,
		}, args...)
		cmd := exec.Command("/usr/bin/jj", fullArgs...)
		cmd.Dir = repoDir
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		cmd.Env = append(os.Environ(),
			"HOME="+repoDir,
			"XDG_STATE_HOME="+shortStateDir,
			"JJ_USER=JJ Server Test",
			"JJ_EMAIL=jjserver@example.com",
			"JJ_TIMESTAMP=2026-11-26T00:00:00Z",
			"JJ_OP_TIMESTAMP=2026-11-26T00:00:00Z",
		)
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("jj %v failed: %v\nstdout: %s\nstderr: %s", args, err, string(out), stderr.String())
		}
		return strings.TrimSpace(string(out))
	}
	runGitRaw := func(args ...string) []byte {
		t.Helper()
		cmd := exec.Command("/usr/bin/git", args...)
		cmd.Dir = repoDir
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("git %v failed: %v", args, err)
		}
		return out
	}

	runJJ("git", "init", "--colocate", ".")

	// Populate tricky paths: directory "foo" alongside "foo-bar" and "foo.txt",
	// directory "a" alongside "a-b" and "a.txt", executable script, and symlink!
	files := map[string]LeafFile{
		"a/sub.txt": {Mode: ModeFile, Content: []byte("inside a\n")},
		"a-b":       {Mode: ModeFile, Content: []byte("a dash b\n")},
		"a.txt":     {Mode: ModeFile, Content: []byte("a dot txt\n")},
		"foo/x.py":  {Mode: ModeFile, Content: []byte("print('x')\n")},
		"foo-bar":   {Mode: ModeFile, Content: []byte("foo dash bar\n")},
		"foo.txt":   {Mode: ModeFile, Content: []byte("foo dot txt\n")},
		"run.sh":    {Mode: ModeExecutable, Content: []byte("#!/bin/sh\necho hi\n")},
		"sym.lnk":   {Mode: ModeSymlink, SymlinkTarget: "foo/x.py"},
	}

	for rel, lf := range files {
		abs := filepath.Join(repoDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
			t.Fatal(err)
		}
		switch lf.Mode {
		case ModeFile:
			if err := os.WriteFile(abs, lf.Content, 0o644); err != nil {
				t.Fatal(err)
			}
		case ModeExecutable:
			if err := os.WriteFile(abs, lf.Content, 0o755); err != nil {
				t.Fatal(err)
			}
		case ModeSymlink:
			if err := os.Symlink(lf.SymlinkTarget, abs); err != nil {
				t.Fatal(err)
			}
		}
	}

	runJJ("commit", "-m", "base commit")
	baseCommitID := runJJ("log", "-r", "@-", "--no-graph", "-T", "commit_id")
	baseChangeID := runJJ("log", "-r", "@-", "--no-graph", "-T", "change_id")
	baseTreeID := strings.TrimSpace(string(runGitRaw("rev-parse", baseCommitID+"^{tree}")))

	ourRootTreeHex, _, _, err := BuildTreeFromFiles(files)
	if err != nil {
		t.Fatalf("BuildTreeFromFiles: %v", err)
	}
	if ourRootTreeHex != baseTreeID {
		t.Fatalf("BuildTreeFromFiles root tree = %s, jj/git tree = %s", ourRootTreeHex, baseTreeID)
	}

	// Reconstruct baseCommitID from parsed Git commit headers and verify exact commit SHA-1 match!
	verifyJJCommitMatchesOurs := func(commitID, expectedChangeID string) {
		t.Helper()
		raw := string(runGitRaw("cat-file", "-p", commitID))
		spec := parseGitCommitForTest(t, raw)
		if spec.ChangeID != expectedChangeID {
			t.Fatalf("commit %s change-id header = %q, jj change_id = %q", commitID, spec.ChangeID, expectedChangeID)
		}
		_, ourCommitHex, err := HashCommit(spec)
		if err != nil {
			t.Fatalf("HashCommit(%s): %v", commitID, err)
		}
		if ourCommitHex != commitID {
			t.Fatalf("HashCommit = %s, jj commit_id = %s\nraw:\n%s", ourCommitHex, commitID, raw)
		}
	}

	verifyJJCommitMatchesOurs(baseCommitID, baseChangeID)

	// Create two non-conflicting branches and merge them via `jj new`.
	runJJ("new", baseCommitID, "-m", "branch 1")
	if err := os.WriteFile(filepath.Join(repoDir, "branch1.txt"), []byte("b1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	b1CommitID := runJJ("log", "-r", "@", "--no-graph", "-T", "commit_id")

	runJJ("new", baseCommitID, "-m", "branch 2")
	if err := os.WriteFile(filepath.Join(repoDir, "branch2.txt"), []byte("b2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	b2CommitID := runJJ("log", "-r", "@", "--no-graph", "-T", "commit_id")

	runJJ("new", b1CommitID, b2CommitID, "-m", "clean merge")
	mergeCommitID := runJJ("log", "-r", "@", "--no-graph", "-T", "commit_id")
	mergeChangeID := runJJ("log", "-r", "@", "--no-graph", "-T", "change_id")
	mergeTreeID := strings.TrimSpace(string(runGitRaw("rev-parse", mergeCommitID+"^{tree}")))

	mergedFiles := make(map[string]LeafFile, len(files)+2)
	for k, v := range files {
		mergedFiles[k] = v
	}
	mergedFiles["branch1.txt"] = LeafFile{Mode: ModeFile, Content: []byte("b1\n")}
	mergedFiles["branch2.txt"] = LeafFile{Mode: ModeFile, Content: []byte("b2\n")}
	ourMergedTreeHex, _, _, err := BuildTreeFromFiles(mergedFiles)
	if err != nil {
		t.Fatalf("BuildTreeFromFiles merged: %v", err)
	}
	if ourMergedTreeHex != mergeTreeID {
		t.Fatalf("merged tree = %s, jj merge tree = %s", ourMergedTreeHex, mergeTreeID)
	}
	verifyJJCommitMatchesOurs(mergeCommitID, mergeChangeID)

	// Also verify conflicted merge commit with `jj:trees` and `jj:conflict-labels`!
	runJJ("new", baseCommitID, "-m", "conflict left")
	if err := os.WriteFile(filepath.Join(repoDir, "a.txt"), []byte("left version\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	leftID := runJJ("log", "-r", "@", "--no-graph", "-T", "commit_id")

	runJJ("new", baseCommitID, "-m", "conflict right")
	if err := os.WriteFile(filepath.Join(repoDir, "a.txt"), []byte("right version\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	rightID := runJJ("log", "-r", "@", "--no-graph", "-T", "commit_id")

	runJJ("new", leftID, rightID, "-m", "conflicted merge")
	conflictID := runJJ("log", "-r", "@", "--no-graph", "-T", "commit_id")
	conflictChangeID := runJJ("log", "-r", "@", "--no-graph", "-T", "change_id")
	verifyJJCommitMatchesOurs(conflictID, conflictChangeID)
}

func parseGitCommitForTest(t *testing.T, raw string) CommitSpec {
	t.Helper()
	headerPart, msg, ok := strings.Cut(raw, "\n\n")
	if !ok {
		t.Fatalf("invalid git commit without header/body separator:\n%s", raw)
	}
	var spec CommitSpec
	spec.Message = msg

	lines := strings.Split(headerPart, "\n")
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		key, val, ok := strings.Cut(line, " ")
		if !ok {
			t.Fatalf("malformed header line %q", line)
		}
		for i+1 < len(lines) && strings.HasPrefix(lines[i+1], " ") {
			i++
			val += "\n" + strings.TrimPrefix(lines[i], " ")
		}
		switch key {
		case "tree":
			spec.Tree = val
		case "parent":
			spec.Parents = append(spec.Parents, val)
		case "author":
			spec.Author = parseGitSigForTest(t, val)
		case "committer":
			spec.Committer = parseGitSigForTest(t, val)
		case "change-id":
			spec.ChangeID = val
		case "jj:trees":
			spec.JJTrees = strings.Fields(val)
		case "jj:conflict-labels":
			spec.ConflictLabels = strings.Split(val, "\n")
		default:
			spec.ExtraHeaders = append(spec.ExtraHeaders, Header{Key: key, Value: val})
		}
	}
	return spec
}

func parseGitSigForTest(t *testing.T, val string) Signature {
	t.Helper()
	lt := strings.IndexByte(val, '<')
	gt := strings.IndexByte(val, '>')
	if lt < 0 || gt < lt {
		t.Fatalf("malformed signature %q", val)
	}
	name := strings.TrimSuffix(val[:lt], " ")
	email := val[lt+1 : gt]
	rest := strings.Fields(val[gt+1:])
	if len(rest) != 2 {
		t.Fatalf("malformed signature timestamp %q", val)
	}
	secs, err := strconv.ParseInt(rest[0], 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	tzStr := rest[1]
	sign := 1
	if tzStr[0] == '-' {
		sign = -1
	}
	hh, _ := strconv.Atoi(tzStr[1:3])
	mm, _ := strconv.Atoi(tzStr[3:5])
	return Signature{
		Name:            name,
		Email:           email,
		UnixSeconds:     secs,
		TZOffsetMinutes: sign * (hh*60 + mm),
	}
}
