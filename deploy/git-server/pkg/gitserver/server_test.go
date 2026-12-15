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

package gitserver

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func runGitCmd(t *testing.T, dir string, stdin []byte, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = append(os.Environ(),
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_AUTHOR_NAME=JJ Server Test",
		"GIT_AUTHOR_EMAIL=test@jjserver.dev",
		"GIT_COMMITTER_NAME=JJ Server Test",
		"GIT_COMMITTER_EMAIL=test@jjserver.dev",
		"GIT_AUTHOR_DATE=1700000000 +0000",
		"GIT_COMMITTER_DATE=1700000000 +0000",
	)
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v (dir=%s) failed: %v\n%s", args, dir, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func newTestServer(t *testing.T) (*Server, *httptest.Server, string) {
	t.Helper()
	root := t.TempDir()
	srv, err := New(Config{GitRoot: root})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return srv, ts, root
}

func TestHealthzAndRepoValidation(t *testing.T) {
	_, ts, _ := newTestServer(t)

	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz status = %d, want 200", resp.StatusCode)
	}
	var hr HealthResponse
	if err := json.NewDecoder(resp.Body).Decode(&hr); err != nil {
		t.Fatalf("decode healthz: %v", err)
	}
	if !hr.OK || hr.GitRoot == "" || hr.HTTPBackend == "" {
		t.Fatalf("unexpected healthz response: %+v", hr)
	}

	for _, bad := range []string{"", "..", "../etc", "a/b", "-bad", ".hidden", "bad$name"} {
		if _, err := ValidateRepoName(bad); err == nil {
			t.Errorf("ValidateRepoName(%q) unexpectedly succeeded", bad)
		}
	}
	for _, good := range []string{"linux", "linux.git", "jj-server_demo.1", "repo123"} {
		norm, err := ValidateRepoName(good)
		if err != nil {
			t.Errorf("ValidateRepoName(%q) failed: %v", good, err)
		}
		if strings.HasSuffix(norm, ".git") {
			t.Errorf("ValidateRepoName(%q) did not strip .git: %q", good, norm)
		}
	}

	for _, badRef := range []string{"", "-foo", "refs/../heads/main", "refs/heads/a b", "refs/heads/foo~1"} {
		if _, err := ValidateRef(badRef); err == nil {
			t.Errorf("ValidateRef(%q) unexpectedly succeeded", badRef)
		}
	}
}

func TestSmartHTTPChunkedPushOctopusMergeVerifyAndReset(t *testing.T) {
	_, ts, _ := newTestServer(t)

	// 1. Initialize bare repo idempotently.
	for i := 0; i < 2; i++ {
		resp, err := http.Post(ts.URL+"/admin/repos/linux-test/init", "", nil)
		if err != nil {
			t.Fatalf("POST init #%d: %v", i, err)
		}
		var ir InitResponse
		if err := json.NewDecoder(resp.Body).Decode(&ir); err != nil {
			resp.Body.Close()
			t.Fatalf("decode init #%d: %v", i, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !ir.OK {
			t.Fatalf("init #%d failed: status=%d body=%+v", i, resp.StatusCode, ir)
		}
		if i == 0 && !ir.Created {
			t.Fatalf("first init should report created=true")
		}
		if i == 1 && ir.Created {
			t.Fatalf("second init should report created=false")
		}
	}

	// 2. Build a real local Git repo with >256 KiB blob (forces chunked transfer when postBuffer=4096),
	// executable script, symlink, and a 16-parent octopus merge commit.
	srcDir := t.TempDir()
	runGitCmd(t, srcDir, nil, "init", "-b", "main")

	largeBlob := bytes.Repeat([]byte("jj-server-chunked-smart-http-payload-0123456789\n"), 8000) // ~376 KiB
	if err := os.WriteFile(filepath.Join(srcDir, "large.bin"), largeBlob, 0o644); err != nil {
		t.Fatalf("write large.bin: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "run.sh"), []byte("#!/bin/sh\necho ok\n"), 0o755); err != nil {
		t.Fatalf("write run.sh: %v", err)
	}
	if err := os.Symlink("run.sh", filepath.Join(srcDir, "run-link")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	runGitCmd(t, srcDir, nil, "add", ".")
	runGitCmd(t, srcDir, nil, "commit", "-m", "base commit")
	baseSHA := runGitCmd(t, srcDir, nil, "rev-parse", "HEAD")

	// Create 16 divergent parent commits branching off baseSHA.
	const parentCount = 16
	parentSHAs := make([]string, 0, parentCount)
	for i := 0; i < parentCount; i++ {
		branch := fmt.Sprintf("w-%02d", i)
		runGitCmd(t, srcDir, nil, "checkout", "-q", "-b", branch, baseSHA)
		fname := fmt.Sprintf("worker_%02d.txt", i)
		if err := os.WriteFile(filepath.Join(srcDir, fname), []byte(fmt.Sprintf("worker %d payload\n", i)), 0o644); err != nil {
			t.Fatalf("write %s: %v", fname, err)
		}
		runGitCmd(t, srcDir, nil, "add", fname)
		runGitCmd(t, srcDir, nil, "commit", "-q", "-m", fmt.Sprintf("worker %02d commit", i))
		parentSHAs = append(parentSHAs, runGitCmd(t, srcDir, nil, "rev-parse", "HEAD"))
	}

	// Materialize combined tree and create a real 16-parent octopus merge commit via commit-tree.
	runGitCmd(t, srcDir, nil, "checkout", "-q", "main")
	for i := 0; i < parentCount; i++ {
		fname := fmt.Sprintf("worker_%02d.txt", i)
		if err := os.WriteFile(filepath.Join(srcDir, fname), []byte(fmt.Sprintf("worker %d payload\n", i)), 0o644); err != nil {
			t.Fatalf("write merged %s: %v", fname, err)
		}
	}
	runGitCmd(t, srcDir, nil, "add", ".")
	mergedTree := runGitCmd(t, srcDir, nil, "write-tree")
	commitTreeArgs := []string{"commit-tree", mergedTree}
	for _, p := range parentSHAs {
		commitTreeArgs = append(commitTreeArgs, "-p", p)
	}
	commitTreeArgs = append(commitTreeArgs, "-m", "16-way octopus merge commit")
	octopusSHA := runGitCmd(t, srcDir, nil, commitTreeArgs...)
	runGitCmd(t, srcDir, nil, "update-ref", "refs/heads/main", octopusSHA)

	// 3. Push over real Git Smart HTTP with tiny http.postBuffer=4096 to force Transfer-Encoding: chunked!
	remoteURL := ts.URL + "/linux-test.git"
	runGitCmd(t, srcDir, nil, "-c", "http.postBuffer=4096", "push", "--force", remoteURL, "refs/heads/main:refs/heads/main")

	// 4. Verify via /admin/repos/{repo}/verify -> exact 1:1 SHA-1 parity + 16 parents + fsck_ok.
	verifyURL := fmt.Sprintf("%s/admin/repos/linux-test/verify?ref=refs/heads/main&expected_sha=%s", ts.URL, octopusSHA)
	vResp, err := http.Get(verifyURL)
	if err != nil {
		t.Fatalf("GET verify: %v", err)
	}
	var vr VerifyResponse
	if err := json.NewDecoder(vResp.Body).Decode(&vr); err != nil {
		vResp.Body.Close()
		t.Fatalf("decode verify: %v", err)
	}
	vResp.Body.Close()
	if vResp.StatusCode != http.StatusOK || !vr.OK || !vr.SHA1Match || !vr.FsckOK {
		t.Fatalf("verify failed: status=%d resp=%+v", vResp.StatusCode, vr)
	}
	if vr.SHA1 != octopusSHA {
		t.Fatalf("verify sha1 = %s, want %s", vr.SHA1, octopusSHA)
	}
	if vr.ParentCount != parentCount || len(vr.Parents) != parentCount {
		t.Fatalf("verify parent_count = %d (%v), want %d", vr.ParentCount, vr.Parents, parentCount)
	}
	// 1 base + 16 branch commits + 1 octopus merge = 18 reachable commits.
	if vr.CommitCount != parentCount+2 {
		t.Fatalf("verify commit_count = %d, want %d", vr.CommitCount, parentCount+2)
	}

	// Verify mismatch is caught fail-closed.
	wrongSHA := strings.Repeat("a", 40)
	if wrongSHA == octopusSHA {
		wrongSHA = strings.Repeat("b", 40)
	}
	badResp, err := http.Get(fmt.Sprintf("%s/admin/repos/linux-test/verify?ref=refs/heads/main&expected_sha=%s", ts.URL, wrongSHA))
	if err != nil {
		t.Fatalf("GET mismatch verify: %v", err)
	}
	var badVR VerifyResponse
	_ = json.NewDecoder(badResp.Body).Decode(&badVR)
	badResp.Body.Close()
	if badVR.OK || badVR.SHA1Match || !badVR.FsckOK {
		t.Fatalf("expected sha1 mismatch with fsck_ok=true, got %+v", badVR)
	}

	// 5. Real git clone back over Smart HTTP and confirm byte-exact HEAD + large blob + symlink.
	cloneDir := filepath.Join(t.TempDir(), "clone")
	runGitCmd(t, "", nil, "clone", "-q", remoteURL, cloneDir)
	clonedHead := runGitCmd(t, cloneDir, nil, "rev-parse", "HEAD")
	if clonedHead != octopusSHA {
		t.Fatalf("cloned HEAD = %s, want %s", clonedHead, octopusSHA)
	}
	gotLarge, err := os.ReadFile(filepath.Join(cloneDir, "large.bin"))
	if err != nil || !bytes.Equal(gotLarge, largeBlob) {
		t.Fatalf("large.bin content mismatch (err=%v, len=%d)", err, len(gotLarge))
	}
	linkTarget, err := os.Readlink(filepath.Join(cloneDir, "run-link"))
	if err != nil || linkTarget != "run.sh" {
		t.Fatalf("run-link target = %q (err=%v), want run.sh", linkTarget, err)
	}

	// 6. Test has-objects endpoint.
	missingSHA := strings.Repeat("f", 40)
	hasReqBody, _ := json.Marshal(HasObjectsRequest{OIDs: []string{octopusSHA, baseSHA, missingSHA}})
	hResp, err := http.Post(ts.URL+"/admin/repos/linux-test/has-objects", "application/json", bytes.NewReader(hasReqBody))
	if err != nil {
		t.Fatalf("POST has-objects: %v", err)
	}
	var hr HasObjectsResponse
	_ = json.NewDecoder(hResp.Body).Decode(&hr)
	hResp.Body.Close()
	if hResp.StatusCode != http.StatusOK || !hr.OK || len(hr.Present) != 2 || len(hr.Missing) != 1 || hr.Missing[0] != missingSHA {
		t.Fatalf("unexpected has-objects response: status=%d resp=%+v", hResp.StatusCode, hr)
	}

	// 7. Test concurrent verify + ls-remote calls under -race.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := http.Get(verifyURL)
			if err != nil {
				t.Errorf("concurrent verify: %v", err)
				return
			}
			defer r.Body.Close()
			var out VerifyResponse
			if err := json.NewDecoder(r.Body).Decode(&out); err != nil || !out.OK {
				t.Errorf("concurrent verify failed: err=%v out=%+v", err, out)
			}
		}()
	}
	wg.Wait()

	// 8. Reset repo cleanly and assert old ref is gone.
	resetResp, err := http.Post(ts.URL+"/admin/repos/linux-test/reset", "", nil)
	if err != nil {
		t.Fatalf("POST reset: %v", err)
	}
	var rr ResetResponse
	_ = json.NewDecoder(resetResp.Body).Decode(&rr)
	resetResp.Body.Close()
	if resetResp.StatusCode != http.StatusOK || !rr.OK || !rr.Reset {
		t.Fatalf("reset failed: status=%d resp=%+v", resetResp.StatusCode, rr)
	}

	afterResetResp, err := http.Get(verifyURL)
	if err != nil {
		t.Fatalf("GET verify after reset: %v", err)
	}
	var afterVR VerifyResponse
	_ = json.NewDecoder(afterResetResp.Body).Decode(&afterVR)
	afterResetResp.Body.Close()
	if afterVR.OK {
		t.Fatalf("expected verify after reset to fail, got %+v", afterVR)
	}
}

func TestReceivePackStream(t *testing.T) {
	_, ts, _ := newTestServer(t)

	// Init repo.
	resp, err := http.Post(ts.URL+"/admin/repos/bulk-stream/init", "", nil)
	if err != nil {
		t.Fatalf("init: %v", err)
	}
	resp.Body.Close()

	// Create a real local repo and generate a real packfile via git pack-objects --stdout.
	srcDir := t.TempDir()
	runGitCmd(t, srcDir, nil, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(srcDir, "hello.txt"), []byte("bulk pack stream\n"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	runGitCmd(t, srcDir, nil, "add", "hello.txt")
	runGitCmd(t, srcDir, nil, "commit", "-m", "streamed commit")
	headSHA := runGitCmd(t, srcDir, nil, "rev-parse", "HEAD")

	revObjects := runGitCmd(t, srcDir, nil, "rev-list", "--objects", "--all")
	packCmd := exec.Command("git", "pack-objects", "--stdout", "--quiet")
	packCmd.Dir = srcDir
	packCmd.Stdin = strings.NewReader(revObjects + "\n")
	packBytes, err := packCmd.Output()
	if err != nil {
		t.Fatalf("git pack-objects: %v", err)
	}

	reqURL := fmt.Sprintf("%s/admin/repos/bulk-stream/receive-pack-stream?ref=refs/heads/main&sha1=%s", ts.URL, headSHA)
	streamResp, err := http.Post(reqURL, "application/x-git-packfile", bytes.NewReader(packBytes))
	if err != nil {
		t.Fatalf("POST receive-pack-stream: %v", err)
	}
	bodyBytes, _ := io.ReadAll(streamResp.Body)
	streamResp.Body.Close()
	var sr ReceivePackStreamResponse
	if err := json.Unmarshal(bodyBytes, &sr); err != nil {
		t.Fatalf("decode stream resp (%s): %v", string(bodyBytes), err)
	}
	if streamResp.StatusCode != http.StatusOK || !sr.OK || sr.PackHash == "" {
		t.Fatalf("receive-pack-stream failed: status=%d resp=%+v", streamResp.StatusCode, sr)
	}

	// Verify via /verify and real git ls-remote.
	vResp, err := http.Get(fmt.Sprintf("%s/admin/repos/bulk-stream/verify?ref=refs/heads/main&expected_sha=%s", ts.URL, headSHA))
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	var vr VerifyResponse
	_ = json.NewDecoder(vResp.Body).Decode(&vr)
	vResp.Body.Close()
	if !vr.OK || !vr.SHA1Match || !vr.FsckOK || vr.CommitCount != 1 {
		t.Fatalf("verify after pack stream failed: %+v", vr)
	}

	lsOut := runGitCmd(t, "", nil, "ls-remote", ts.URL+"/bulk-stream.git", "refs/heads/main")
	if !strings.HasPrefix(lsOut, headSHA+"\trefs/heads/main") {
		t.Fatalf("git ls-remote = %q, want prefix %s\\trefs/heads/main", lsOut, headSHA)
	}

	// Verify skip_fsck=1 fails closed: never fabricates fsck_ok=true or ok=true.
	skipResp, err := http.Get(fmt.Sprintf("%s/admin/repos/bulk-stream/verify?ref=refs/heads/main&expected_sha=%s&skip_fsck=1", ts.URL, headSHA))
	if err != nil {
		t.Fatalf("verify skip_fsck=1: %v", err)
	}
	var skipVR VerifyResponse
	if err := json.NewDecoder(skipResp.Body).Decode(&skipVR); err != nil {
		skipResp.Body.Close()
		t.Fatalf("decode skip_fsck verify: %v", err)
	}
	skipResp.Body.Close()
	if skipResp.StatusCode != http.StatusOK {
		t.Fatalf("skip_fsck verify status = %d, want 200", skipResp.StatusCode)
	}
	if !skipVR.SHA1Match || skipVR.FsckOK || !skipVR.FsckSkipped || !skipVR.CountSkipped || skipVR.CommitCount != 0 || skipVR.OK {
		t.Fatalf("skip_fsck=1 must fail closed and skip count (sha1_match=true, fsck_ok=false, fsck_skipped=true, count_skipped=true, commit_count=0, ok=false); got %+v", skipVR)
	}

	// Verify skip_count=1 alone still runs real git fsck and returns ok=true.
	skipCountResp, err := http.Get(fmt.Sprintf("%s/admin/repos/bulk-stream/verify?ref=refs/heads/main&expected_sha=%s&skip_count=1", ts.URL, headSHA))
	if err != nil {
		t.Fatalf("verify skip_count=1: %v", err)
	}
	var skipCountVR VerifyResponse
	if err := json.NewDecoder(skipCountResp.Body).Decode(&skipCountVR); err != nil {
		skipCountResp.Body.Close()
		t.Fatalf("decode skip_count verify: %v", err)
	}
	skipCountResp.Body.Close()
	if !skipCountVR.OK || !skipCountVR.SHA1Match || !skipCountVR.FsckOK || skipCountVR.FsckSkipped || !skipCountVR.CountSkipped || skipCountVR.CommitCount != 0 {
		t.Fatalf("skip_count=1 must still run fsck and set count_skipped=true; got %+v", skipCountVR)
	}
}

func TestCGIPrematureEOFReturns502(t *testing.T) {
	failScript := filepath.Join(t.TempDir(), "fail-cgi.sh")
	if err := os.WriteFile(failScript, []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatalf("write fail script: %v", err)
	}
	srv, err := New(Config{
		GitRoot:        t.TempDir(),
		GitHTTPBackend: failScript,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/broken.git/info/refs?service=git-upload-pack")
	if err != nil {
		t.Fatalf("GET broken CGI: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 Bad Gateway on CGI exit without headers, got %d", resp.StatusCode)
	}
}
