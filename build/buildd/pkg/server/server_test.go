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

package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"jjserver.io/jjserver/build/buildd/pkg/bep"
)

func newDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func writeExecutable(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
		t.Fatalf("write script %s: %v", path, err)
	}
}

func TestReadyEndpoint(t *testing.T) {
	srv := New(Config{
		Workspace: t.TempDir(),
		BEPFile:   filepath.Join(t.TempDir(), "bep.json"),
		Logger:    newDiscardLogger(),
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/ready")
	if err != nil {
		t.Fatalf("GET /ready error: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var body map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode ready JSON: %v", err)
	}
	if body["status"] != "ready" {
		t.Fatalf("body = %+v, want status=ready", body)
	}
}

func TestWarmAndBuildExactCLIArgsAndModes(t *testing.T) {
	tmp := t.TempDir()
	workspace := filepath.Join(tmp, "workspace")
	bepFile := filepath.Join(tmp, "bep.json")
	jjLog := filepath.Join(tmp, "jj.log")
	bazelLog := filepath.Join(tmp, "bazel.log")
	failLog := filepath.Join(tmp, "failed_test.log")
	if err := os.WriteFile(failLog, []byte("E   AssertionError: tax calculation mismatch\n"), 0o644); err != nil {
		t.Fatalf("write failLog: %v", err)
	}

	jjBin := filepath.Join(tmp, "mock-jj.sh")
	writeExecutable(t, jjBin, fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
printf 'PWD=%%s ARGS=%%s\n' "$PWD" "$*" >> %q
`, jjLog))

	bazelBin := filepath.Join(tmp, "mock-bazel.sh")
	writeExecutable(t, bazelBin, fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
printf 'PWD=%%s ARGS=%%s\n' "$PWD" "$*" >> %q

bep_path=""
for arg in "$@"; do
  case "$arg" in
    --build_event_json_file=*)
      bep_path="${arg#*=}"
      ;;
  esac
done

# Fail if stale BEP file was not removed prior to invocation.
if [[ -f "$bep_path" ]]; then
  echo "stale BEP file was not removed: $bep_path" >&2
  exit 99
fi

subcmd="$1"
last_arg="${@: -1}"

if [[ "$last_arg" == "//shop/failing:failing_test" ]]; then
  cat > "$bep_path" <<EOF
{"id":{"started":{}},"started":{"uuid":"inv-fail-3"}}
{"id":{"testSummary":{"label":"//shop/failing:failing_test"}},"testSummary":{"overallStatus":"FAILED","totalRunDurationMillis":"88","failed":[{"name":"test.log","uri":"file://%s"}]}}
{"id":{"buildMetrics":{}},"buildMetrics":{"actionSummary":{"actionsExecuted":"4","runnerCount":[{"name":"remote cache hit","count":"2"},{"name":"remote","count":"2"}]}}}
EOF
  exit 3
fi

if [[ "$last_arg" == "//shop/broken:broken_lib" ]]; then
  cat > "$bep_path" <<'EOF'
{"id":{"started":{}},"started":{"uuid":"inv-build-err-1"}}
{"id":{"targetCompleted":{"label":"//shop/broken:broken_lib"}},"completed":{"success":false,"failureDetail":{"message":"compilation failed"}}}
{"id":{"buildMetrics":{}},"buildMetrics":{"actionSummary":{"actionsExecuted":"2","runnerCount":[{"name":"remote","count":"2"}]}}}
EOF
  exit 1
fi

if [[ "$subcmd" == "build" ]]; then
  cat > "$bep_path" <<EOF
{"id":{"started":{}},"started":{"uuid":"inv-build-ok"}}
{"id":{"targetCompleted":{"label":"$last_arg"}},"completed":{"success":true}}
{"id":{"buildMetrics":{}},"buildMetrics":{"actionSummary":{"actionsExecuted":"6","runnerCount":[{"name":"remote cache hit","count":"5"},{"name":"remote","count":"1"}]}}}
EOF
  exit 0
fi

cat > "$bep_path" <<EOF
{"id":{"started":{}},"started":{"uuid":"inv-test-ok","serverPid":"4242"}}
{"id":{"testSummary":{"label":"$last_arg"}},"testSummary":{"overallStatus":"PASSED","totalRunDurationMillis":"42"}}
{"id":{"buildMetrics":{}},"buildMetrics":{"actionSummary":{"actionsExecuted":"10","runnerCount":[{"name":"remote cache hit","count":"7"},{"name":"remote","count":"3"}]},"packageMetrics":{"packagesLoaded":"17"}}}
EOF
`, bazelLog, failLog))

	// Pre-populate stale BEP file to verify /warm removes it before invoking Bazel.
	if err := os.WriteFile(bepFile, []byte("STALE_BEP"), 0o644); err != nil {
		t.Fatalf("seed stale bep: %v", err)
	}

	srv := New(Config{
		Workspace:     workspace,
		JJBin:         jjBin,
		BazelBin:      bazelBin,
		BEPFile:       bepFile,
		JJServerURL:   DefaultJJServerURL,
		BESResultsURL: DefaultBESResultsURL,
		Logger:        newDiscardLogger(),
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. POST /warm with empty targets -> defaults to //... and uses --remote_instance_name=jj-server.
	warmCommit := "87933c75c0ac11223344556677889900aabbccdd"
	warmResp := postJSON[WarmResponse](t, ts.URL+"/warm", map[string]any{
		"project_id":     "demo-workload",
		"base_commit_id": warmCommit,
	}, http.StatusOK)

	if warmResp.WarmTag != "bazel-warm-87933c75c0ac" {
		t.Fatalf("WarmTag = %q, want bazel-warm-87933c75c0ac", warmResp.WarmTag)
	}
	if !warmResp.Passed {
		t.Fatalf("expected WarmResponse.Passed = true")
	}
	if warmResp.InvocationID != "inv-test-ok" {
		t.Fatalf("InvocationID = %q, want inv-test-ok", warmResp.InvocationID)
	}
	if warmResp.ServerPID != 4242 || warmResp.PackagesLoaded == nil || *warmResp.PackagesLoaded != 17 {
		t.Fatalf("warm server_pid/packages_loaded = %d/%v, want 4242/17", warmResp.ServerPID, warmResp.PackagesLoaded)
	}
	wantPortal := "http://bazel-build-portal.jj-server-build.svc.cluster.local:8081/bazel-invocations/inv-test-ok"
	if warmResp.PortalURL != wantPortal {
		t.Fatalf("PortalURL = %q, want %q", warmResp.PortalURL, wantPortal)
	}
	if warmResp.Stats.RemoteCacheHits != 7 || warmResp.Stats.RemoteExecutions != 3 || warmResp.Stats.TotalActions != 10 {
		t.Fatalf("unexpected warm Stats: %+v", warmResp.Stats)
	}

	// 2. POST /build in default "test" mode -> jj server materialize + --remote_instance_name=jj-server/agents AFTER --config=rbe.
	taskCommit := "fedcba9876543210fedcba9876543210fedcba98"
	testResp := postJSON[BuildResponse](t, ts.URL+"/build", map[string]any{
		"project_id": "demo-workload",
		"commit_id":  taskCommit,
		"targets":    []string{"//shop/currency:currency_test"},
	}, http.StatusOK)
	if !testResp.Passed || !testResp.Succeeded || testResp.Mode != "test" {
		t.Fatalf("unexpected test BuildResponse: %+v", testResp)
	}

	// 3. POST /build in "build" mode -> bazel build --config=rbe --remote_instance_name=jj-server/agents.
	buildResp := postJSON[BuildResponse](t, ts.URL+"/build", map[string]any{
		"project_id": "demo-workload",
		"commit_id":  taskCommit,
		"targets":    []string{"//shop/currency:currency"},
		"mode":       "build",
	}, http.StatusOK)
	if !buildResp.Passed || !buildResp.Succeeded || buildResp.Mode != "build" {
		t.Fatalf("unexpected build BuildResponse: %+v", buildResp)
	}

	// 4. POST /build when bazel test exits 3 -> HTTP 200 with passed=false and log_excerpt.
	failTestResp := postJSON[BuildResponse](t, ts.URL+"/build", map[string]any{
		"project_id": "demo-workload",
		"commit_id":  taskCommit,
		"targets":    []string{"//shop/failing:failing_test"},
		"mode":       "test",
	}, http.StatusOK)
	if failTestResp.Passed || failTestResp.Succeeded {
		t.Fatalf("expected Passed=false and Succeeded=false on exit 3: %+v", failTestResp)
	}
	if len(failTestResp.TargetResults) != 1 || failTestResp.TargetResults[0].Status != bep.TargetStatusFailed || !strings.Contains(failTestResp.TargetResults[0].LogExcerpt, "tax calculation mismatch") {
		t.Fatalf("unexpected failed TargetResults: %+v", failTestResp.TargetResults)
	}

	// 5. POST /build when bazel build exits 1 -> HTTP 200 with passed=false, succeeded=false, TARGET_STATUS_BUILD_ERROR.
	failBuildResp := postJSON[BuildResponse](t, ts.URL+"/build", map[string]any{
		"project_id": "demo-workload",
		"commit_id":  taskCommit,
		"targets":    []string{"//shop/broken:broken_lib"},
		"mode":       "build",
	}, http.StatusOK)
	if failBuildResp.Passed || failBuildResp.Succeeded {
		t.Fatalf("expected Passed=false and Succeeded=false on exit 1: %+v", failBuildResp)
	}
	if len(failBuildResp.TargetResults) != 1 || failBuildResp.TargetResults[0].Status != bep.TargetStatusBuildError {
		t.Fatalf("expected TARGET_STATUS_BUILD_ERROR, got %+v", failBuildResp.TargetResults)
	}

	// Verify exact recorded jj and bazel command lines.
	jjLines := readLines(t, jjLog)
	wantJJWarm := fmt.Sprintf("ARGS=server init --no-sync --server %s --project demo-workload --repo demo-workload-warm-87933c75c0ac --base %s %s", DefaultJJServerURL, warmCommit, workspace)
	if len(jjLines) < 2 || !strings.HasSuffix(jjLines[0], wantJJWarm) {
		t.Fatalf("jj warm line = %q, want suffix %q", jjLines, wantJJWarm)
	}
	wantJJMat := fmt.Sprintf("PWD=%s ARGS=server materialize %s", workspace, taskCommit)
	if jjLines[1] != wantJJMat {
		t.Fatalf("jj materialize line = %q, want %q", jjLines[1], wantJJMat)
	}

	bazelLines := readLines(t, bazelLog)
	wantBazelWarm := fmt.Sprintf("PWD=%s ARGS=test --config=rbe --remote_instance_name=jj-server --build_event_json_file=%s //...", workspace, bepFile)
	if bazelLines[0] != wantBazelWarm {
		t.Fatalf("bazel[0] = %q, want %q", bazelLines[0], wantBazelWarm)
	}
	wantBazelTest := fmt.Sprintf("PWD=%s ARGS=test --config=rbe --remote_instance_name=jj-server/agents --build_event_json_file=%s //shop/currency:currency_test", workspace, bepFile)
	if bazelLines[1] != wantBazelTest {
		t.Fatalf("bazel[1] = %q, want %q", bazelLines[1], wantBazelTest)
	}
	wantBazelBuild := fmt.Sprintf("PWD=%s ARGS=build --config=rbe --remote_instance_name=jj-server/agents --build_event_json_file=%s //shop/currency:currency", workspace, bepFile)
	if bazelLines[2] != wantBazelBuild {
		t.Fatalf("bazel[2] = %q, want %q", bazelLines[2], wantBazelBuild)
	}
}

func TestDisableRBEAndOmitEmptyServerAndNoShippedStub(t *testing.T) {
	// Ensure jj-stub.sh is not shipped and the builder Dockerfile requires real binaries.
	if _, err := os.Stat("../../image/jj-stub.sh"); !os.IsNotExist(err) {
		t.Fatalf("build/buildd/image/jj-stub.sh must not exist (stat err=%v)", err)
	}
	dockerfileBytes, err := os.ReadFile("../../image/Dockerfile")
	if err != nil {
		t.Fatalf("read image/Dockerfile: %v", err)
	}
	dockerfileText := string(dockerfileBytes)
	if strings.Contains(dockerfileText, "jj-stub") {
		t.Fatalf("image/Dockerfile must not reference jj-stub:\n%s", dockerfileText)
	}
	if !strings.Contains(dockerfileText, "test -x /ctx/bin/jj") || !strings.Contains(dockerfileText, "test -x /ctx/bin/jj-sync") {
		t.Fatalf("image/Dockerfile must unconditionally require /ctx/bin/jj and /ctx/bin/jj-sync:\n%s", dockerfileText)
	}

	tmp := t.TempDir()
	workspace := filepath.Join(tmp, "workspace")
	bepFile := filepath.Join(tmp, "bep.json")
	jjLog := filepath.Join(tmp, "jj-offline.log")
	bazelLog := filepath.Join(tmp, "bazel-offline.log")
	failFlag := filepath.Join(tmp, "jj.fail")

	bazelBin := filepath.Join(tmp, "mock-bazel-offline.sh")
	writeExecutable(t, bazelBin, fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
printf 'ARGS=%%s\n' "$*" >> %q
for arg in "$@"; do
  case "$arg" in
    --build_event_json_file=*) bep_path="${arg#*=}" ;;
  esac
done
cat > "$bep_path" <<'EOF'
{"id":{"started":{}},"started":{"uuid":"offline-inv"}}
{"id":{"testSummary":{"label":"//..."}},"testSummary":{"overallStatus":"PASSED","totalRunDurationMillis":5}}
EOF
`, bazelLog))

	// Explicit unit-test-only jj test double written into t.TempDir() (never shipped in images).
	jjBin := filepath.Join(tmp, "unit-test-jj.sh")
	writeExecutable(t, jjBin, fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
printf 'ARGS=%%s\n' "$*" >> %q
if [[ -f %q ]]; then
  echo "simulated jj failure" >&2
  exit 2
fi
if [[ "$1" == "server" && "$2" == "init" ]]; then
  ws="${@: -1}"
  mkdir -p "$ws"
  printf 'base\n' > "$ws/hello.txt"
elif [[ "$1" == "server" && "$2" == "materialize" ]]; then
  rm -f "$PWD/hello.txt"
  printf 'feature\n' > "$PWD/feature.txt"
fi
`, jjLog, failFlag))

	srv := New(Config{
		Workspace:     workspace,
		JJBin:         jjBin,
		BazelBin:      bazelBin,
		BEPFile:       bepFile,
		JJServerURL:   "", // empty -> --server omitted
		BESResultsURL: "",
		DisableRBE:    true,
		Logger:        newDiscardLogger(),
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Non-zero jj exit must fail closed with HTTP 500.
	if err := os.WriteFile(failFlag, []byte("1"), 0o644); err != nil {
		t.Fatalf("write failFlag: %v", err)
	}
	_ = postJSON[map[string]any](t, ts.URL+"/warm", map[string]any{
		"project_id":     "demo-workload",
		"base_commit_id": "1111111111111111111111111111111111111111",
	}, http.StatusInternalServerError)
	if err := os.Remove(failFlag); err != nil {
		t.Fatalf("remove failFlag: %v", err)
	}

	warmResp := postJSON[WarmResponse](t, ts.URL+"/warm", map[string]any{
		"project_id":     "demo-workload",
		"base_commit_id": "1111111111111111111111111111111111111111",
	}, http.StatusOK)
	if !warmResp.Passed {
		t.Fatalf("expected offline warm pass")
	}
	if _, err := os.Stat(filepath.Join(workspace, "hello.txt")); err != nil {
		t.Fatalf("expected base hello.txt materialized: %v", err)
	}

	buildResp := postJSON[BuildResponse](t, ts.URL+"/build", map[string]any{
		"project_id": "demo-workload",
		"commit_id":  "2222222222222222222222222222222222222222",
	}, http.StatusOK)
	if !buildResp.Passed {
		t.Fatalf("expected offline build pass")
	}
	if _, err := os.Stat(filepath.Join(workspace, "hello.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected deleted hello.txt removed during materialize")
	}
	if _, err := os.Stat(filepath.Join(workspace, "feature.txt")); err != nil {
		t.Fatalf("expected feature.txt materialized: %v", err)
	}

	jjLines := readLines(t, jjLog)
	if len(jjLines) != 3 || strings.Contains(jjLines[1], "--server") {
		t.Fatalf("expected --server omitted when JJServerURL is empty, got %v", jjLines)
	}

	bazelLines := readLines(t, bazelLog)
	wantOfflineArgs := fmt.Sprintf("ARGS=test --build_event_json_file=%s //...", bepFile)
	if len(bazelLines) != 2 || bazelLines[0] != wantOfflineArgs || bazelLines[1] != wantOfflineArgs {
		t.Fatalf("expected RBE flags omitted when DisableRBE=true, got %v", bazelLines)
	}
}

func TestFlagInjectionAndInputValidationRejected(t *testing.T) {
	srv := New(Config{
		Workspace: t.TempDir(),
		JJBin:     "/nonexistent/jj", // Validation must fail with 400 before touching binaries.
		BazelBin:  "/nonexistent/bazel",
		BEPFile:   filepath.Join(t.TempDir(), "bep.json"),
		Logger:    newDiscardLogger(),
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	badWarmPayloads := []map[string]any{
		{"project_id": "", "base_commit_id": "abcdef123456"},
		{"project_id": "-bad", "base_commit_id": "abcdef123456"},
		{"project_id": "demo/bad", "base_commit_id": "abcdef123456"},
		{"project_id": "demo-workload", "base_commit_id": "--help"},
		{"project_id": "demo-workload", "base_commit_id": "abcdef123456", "server": "--evil"},
		{"project_id": "demo-workload", "base_commit_id": "abcdef123456", "targets": []string{"--remote_instance_name=jj-server"}},
		{"project_id": "demo-workload", "base_commit_id": "abcdef123456", "targets": []string{"//shop/core:core_test", "-c"}},
		{"project_id": "demo-workload", "base_commit_id": "abcdef123456", "targets": []string{""}},
	}
	for i, payload := range badWarmPayloads {
		_ = postJSON[map[string]string](t, ts.URL+"/warm", payload, http.StatusBadRequest)
		_ = i
	}

	badBuildPayloads := []map[string]any{
		{"project_id": "demo-workload", "commit_id": ""},
		{"project_id": "demo-workload", "commit_id": "-rf"},
		{"project_id": "demo-workload", "commit_id": "abcdef123456", "mode": "shutdown"},
		{"project_id": "demo-workload", "commit_id": "abcdef123456", "targets": []string{"--remote_instance_name=jj-server"}},
		{"project_id": "demo-workload", "commit_id": "abcdef123456", "targets": []string{"//shop/... --config=evil"}},
	}
	for _, payload := range badBuildPayloads {
		_ = postJSON[map[string]string](t, ts.URL+"/build", payload, http.StatusBadRequest)
	}
}

func TestConcurrentRequestsAreSerialized(t *testing.T) {
	tmp := t.TempDir()
	workspace := filepath.Join(tmp, "workspace")
	bepFile := filepath.Join(tmp, "bep.json")
	activeLockDir := filepath.Join(tmp, "active.lock")

	jjBin := filepath.Join(tmp, "jj-serial.sh")
	writeExecutable(t, jjBin, fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
if ! mkdir %q 2>/dev/null; then
  echo "CONCURRENCY VIOLATION in jj" >&2
  exit 91
fi
trap 'rmdir %q' EXIT
echo "$3" > "$PWD/current_commit.txt"
sleep 0.03
`, activeLockDir, activeLockDir))

	bazelBin := filepath.Join(tmp, "bazel-serial.sh")
	writeExecutable(t, bazelBin, fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
if ! mkdir %q 2>/dev/null; then
  echo "CONCURRENCY VIOLATION in bazel" >&2
  exit 92
fi
trap 'rmdir %q' EXIT
commit="$(cat "$PWD/current_commit.txt")"
sleep 0.03
for arg in "$@"; do
  case "$arg" in
    --build_event_json_file=*) bep_path="${arg#*=}" ;;
  esac
done
cat > "$bep_path" <<EOF
{"id":{"started":{}},"started":{"uuid":"uuid-$commit"}}
{"id":{"testSummary":{"label":"//shop/core:core_test"}},"testSummary":{"overallStatus":"PASSED","totalRunDurationMillis":"15"}}
EOF
`, activeLockDir, activeLockDir))

	srv := New(Config{
		Workspace: workspace,
		JJBin:     jjBin,
		BazelBin:  bazelBin,
		BEPFile:   bepFile,
		Logger:    newDiscardLogger(),
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	const workers = 6
	var wg sync.WaitGroup
	errCh := make(chan error, workers+1)

	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			commit := fmt.Sprintf("commit%02d00000000000000000000000000000000", idx)
			body, _ := json.Marshal(BuildRequest{
				ProjectID: "demo-workload",
				CommitID:  commit,
				Targets:   []string{"//shop/core:core_test"},
			})
			resp, err := http.Post(ts.URL+"/build", "application/json", bytes.NewReader(body))
			if err != nil {
				errCh <- err
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				raw, _ := io.ReadAll(resp.Body)
				errCh <- fmt.Errorf("worker %d status %d: %s", idx, resp.StatusCode, string(raw))
				return
			}
			var br BuildResponse
			if err := json.NewDecoder(resp.Body).Decode(&br); err != nil {
				errCh <- err
				return
			}
			wantUUID := "uuid-" + commit
			if br.InvocationID != wantUUID || !br.Passed {
				errCh <- fmt.Errorf("worker %d got InvocationID=%q Passed=%v, want %q/true (BEP clobbered!)", idx, br.InvocationID, br.Passed, wantUUID)
			}
		}(i)
	}

	// Verify GET /ready remains immediately responsive while builds are queued/executing.
	wg.Add(1)
	go func() {
		defer wg.Done()
		resp, err := http.Get(ts.URL + "/ready")
		if err != nil {
			errCh <- err
			return
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			errCh <- fmt.Errorf("GET /ready status %d during active build", resp.StatusCode)
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestCommitTokenForwardedToJJAndStrippedFromBazel(t *testing.T) {
	// Ensure bazel.bazelrc no longer carries a stale "Bearer placeholder" header.
	bazelrcBytes, err := os.ReadFile("../../image/bazel.bazelrc")
	if err != nil {
		t.Fatalf("read image/bazel.bazelrc: %v", err)
	}
	if strings.Contains(strings.ToLower(string(bazelrcBytes)), "placeholder") {
		t.Fatalf("image/bazel.bazelrc must not contain placeholder auth header:\n%s", string(bazelrcBytes))
	}

	tmp := t.TempDir()
	workspace := filepath.Join(tmp, "workspace")
	bepFile := filepath.Join(tmp, "bep.json")
	jjEnvLog := filepath.Join(tmp, "jj-env.log")
	bazelEnvLog := filepath.Join(tmp, "bazel-env.log")

	// Seed ambient env to verify stale parent tokens are stripped from BOTH jj (when absent)
	// and bazel (always).
	t.Setenv("JJ_SERVER_COMMIT_TOKEN", "ambient-stale-leak")
	t.Setenv("JJ_SERVER_TOKEN", "ambient-stale-leak")

	jjBin := filepath.Join(tmp, "mock-jj-token.sh")
	writeExecutable(t, jjBin, fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
printf 'ARGS=%%s COMMIT=%%s TOKEN=%%s\n' "$*" "${JJ_SERVER_COMMIT_TOKEN:-}" "${JJ_SERVER_TOKEN:-}" >> %q
`, jjEnvLog))

	bazelBin := filepath.Join(tmp, "mock-bazel-token.sh")
	writeExecutable(t, bazelBin, fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
printf 'COMMIT=%%s TOKEN=%%s\n' "${JJ_SERVER_COMMIT_TOKEN:-}" "${JJ_SERVER_TOKEN:-}" >> %q
for arg in "$@"; do
  case "$arg" in
    --build_event_json_file=*) bep_path="${arg#*=}" ;;
  esac
done
cat > "$bep_path" <<'EOF'
{"id":{"started":{}},"started":{"uuid":"tok-inv"}}
{"id":{"testSummary":{"label":"//..."}},"testSummary":{"overallStatus":"PASSED","totalRunDurationMillis":5}}
EOF
`, bazelEnvLog))

	srv := New(Config{
		Workspace:          workspace,
		JJBin:              jjBin,
		BazelBin:           bazelBin,
		BEPFile:            bepFile,
		JJServerURL:        DefaultJJServerURL,
		DisableRBE:         true,
		RequireCommitToken: true,
		Logger:             newDiscardLogger(),
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	doPost := func(path string, payload any, tokenHeader string, wantStatus int) {
		t.Helper()
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequest(http.MethodPost, ts.URL+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		if tokenHeader != "" {
			req.Header.Set(CommitTokenHeader, tokenHeader)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != wantStatus {
			t.Fatalf("POST %s (hdr=%q) status=%d, want %d; body=%s", path, tokenHeader, resp.StatusCode, wantStatus, string(body))
		}
	}

	warmBody := map[string]any{
		"project_id":     "demo-workload",
		"base_commit_id": "1111111111111111111111111111111111111111",
	}
	buildBody := map[string]any{
		"project_id": "demo-workload",
		"commit_id":  "2222222222222222222222222222222222222222",
	}

	// Missing token rejected with 401 when RequireCommitToken=true.
	doPost("/warm", warmBody, "", http.StatusUnauthorized)
	doPost("/build", buildBody, "", http.StatusUnauthorized)

	// Placeholder and whitespace-containing tokens rejected with 400.
	doPost("/warm", warmBody, "placeholder", http.StatusBadRequest)
	doPost("/build", buildBody, "jjscs1.bad token", http.StatusBadRequest)

	// Valid tokens:
	// - POST /warm uses read-only .jj/jj-server.json + `jj server materialize <base>` (NEVER `jj server init` / OpenWorkspace!)
	// - POST /build runs `jj server materialize <commit>`
	// - Both forward token to jj and strip it from bazel.
	warmTok := "jjscs1.warmpayload.warmsig"
	buildTok := "jjscs1.buildpayload.buildsig"
	doPost("/warm", warmBody, warmTok, http.StatusOK)

	// Verify `.jj/jj-server.json` was bootstrapped with SHA-1 empty tree ID and empty repo_id.
	metaBytes, err := os.ReadFile(filepath.Join(workspace, ".jj", "jj-server.json"))
	if err != nil {
		t.Fatalf("read bootstrapped .jj/jj-server.json: %v", err)
	}
	var meta map[string]string
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		t.Fatalf("parse .jj/jj-server.json: %v", err)
	}
	if meta["project_id"] != "demo-workload" || meta["repo_id"] != "" || meta["tree_id"] != emptyTreeSHA1Hex {
		t.Fatalf("unexpected bootstrapped workspace meta: %+v", meta)
	}

	doPost("/build", buildBody, buildTok, http.StatusOK)

	jjLines := readLines(t, jjEnvLog)
	wantWarmLine := "ARGS=server materialize 1111111111111111111111111111111111111111 COMMIT=" + warmTok + " TOKEN=" + warmTok
	wantBuildLine := "ARGS=server materialize 2222222222222222222222222222222222222222 COMMIT=" + buildTok + " TOKEN=" + buildTok
	if len(jjLines) != 2 || jjLines[0] != wantWarmLine || jjLines[1] != wantBuildLine {
		t.Fatalf("unexpected jj commit token lines:\ngot:  %v\nwant: [%q, %q]", jjLines, wantWarmLine, wantBuildLine)
	}
	bazelLines := readLines(t, bazelEnvLog)
	if len(bazelLines) != 2 ||
		bazelLines[0] != "COMMIT= TOKEN=" ||
		bazelLines[1] != "COMMIT= TOKEN=" {
		t.Fatalf("bazel must never receive commit tokens (or ambient leaks), got: %v", bazelLines)
	}

	// Verify SHA-256 64-char base_commit_id uses SHA-256 empty tree sentinel.
	if got := emptyTreeHexForCommit(strings.Repeat("a", 64)); got != emptyTreeSHA256Hex {
		t.Fatalf("emptyTreeHexForCommit(sha256) = %q, want %q", got, emptyTreeSHA256Hex)
	}
}

func TestColdBuildBootstrapsReadOnlyWorkspaceMeta(t *testing.T) {
	tmp := t.TempDir()
	workspace := filepath.Join(tmp, "cold-workspace")
	bepFile := filepath.Join(tmp, "bep.json")

	jjBin := filepath.Join(tmp, "mock-jj-cold.sh")
	writeExecutable(t, jjBin, `#!/usr/bin/env bash
set -euo pipefail
if [[ ! -f "$PWD/.jj/jj-server.json" ]]; then
  echo "Error: There is no jj repo in \"$PWD\"" >&2
  exit 1
fi
`)

	bazelBin := filepath.Join(tmp, "mock-bazel-cold.sh")
	writeExecutable(t, bazelBin, `#!/usr/bin/env bash
set -euo pipefail
for arg in "$@"; do
  case "$arg" in
    --build_event_json_file=*) bep_path="${arg#*=}" ;;
  esac
done
cat > "$bep_path" <<'EOF'
{"id":{"started":{}},"started":{"uuid":"cold-inv-1"}}
{"id":{"testSummary":{"label":"//shop/core:core_test"}},"testSummary":{"overallStatus":"PASSED","totalRunDurationMillis":"12"}}
EOF
`)

	srv := New(Config{
		Workspace:          workspace,
		JJBin:              jjBin,
		BazelBin:           bazelBin,
		BEPFile:            bepFile,
		JJServerURL:        "http://jj-server.mx-k8s.svc.cluster.local:50051",
		DisableRBE:         true,
		RequireCommitToken: true,
		Logger:             newDiscardLogger(),
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	commitID := "ccb49b39e1a4e74aa64cf57e25202854fe7b5b77"
	raw, err := json.Marshal(BuildRequest{
		ProjectID: "demo-workload",
		CommitID:  commitID,
		Targets:   []string{"//shop/core:core_test"},
		Mode:      "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/build", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(CommitTokenHeader, "jjscs1.coldpayload.coldsig")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /build: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /build cold status = %d, want 200; body=%s", resp.StatusCode, string(body))
	}
	var br BuildResponse
	if err := json.Unmarshal(body, &br); err != nil {
		t.Fatalf("decode BuildResponse: %v", err)
	}
	if !br.Passed || br.InvocationID != "cold-inv-1" {
		t.Fatalf("unexpected cold BuildResponse: %+v", br)
	}

	metaBytes, err := os.ReadFile(filepath.Join(workspace, ".jj", "jj-server.json"))
	if err != nil {
		t.Fatalf("read cold .jj/jj-server.json: %v", err)
	}
	var meta map[string]string
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		t.Fatalf("parse cold .jj/jj-server.json: %v", err)
	}
	if meta["server_url"] != "http://jj-server.mx-k8s.svc.cluster.local:50051" ||
		meta["project_id"] != "demo-workload" ||
		meta["repo_id"] != "" ||
		meta["wc_commit_id"] != commitID ||
		meta["tree_id"] != emptyTreeSHA1Hex {
		t.Fatalf("unexpected cold workspace meta: %+v", meta)
	}
}

func postJSON[T any](t *testing.T, url string, payload any, wantStatus int) T {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	resp, err := http.Post(url, "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if resp.StatusCode != wantStatus {
		t.Fatalf("POST %s status = %d, want %d; body = %s", url, resp.StatusCode, wantStatus, string(body))
	}
	var out T
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("unmarshal response %s: %v", string(body), err)
	}
	return out
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	raw := strings.TrimSpace(string(b))
	if raw == "" {
		return nil
	}
	return strings.Split(raw, "\n")
}

func TestRBETokenFileOverridesPlaceholderBazelrc(t *testing.T) {
	tmp := t.TempDir()
	workspace := filepath.Join(tmp, "ws")
	if err := os.MkdirAll(workspace, 0o755); err != nil {
		t.Fatal(err)
	}
	origRC := "try-import %workspace%/python.bazelrc\nbuild:rbe --remote_executor=grpc://bazel-build-frontend:8980\nbuild:rbe --remote_header=\"authorization=Bearer placeholder\"\nbuild:rbe --jobs=300\n"
	rcPath := filepath.Join(workspace, ".bazelrc")
	if err := os.WriteFile(rcPath, []byte(origRC), 0o644); err != nil {
		t.Fatal(err)
	}
	tokenSecret := "jwt.header.sig"
	tokenFile := filepath.Join(tmp, "rbe-token")
	if err := os.WriteFile(tokenFile, []byte(tokenSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	credHelperBin := filepath.Join(tmp, "mock-cred-helper.sh")
	writeExecutable(t, credHelperBin, "#!/bin/sh\nprintf '{\"headers\":{\"Authorization\":[\"Bearer ok\"]}}\\n'\n")
	bepFile := filepath.Join(tmp, "bep.json")
	argsLog := filepath.Join(tmp, "bazel-args.log")

	jjBin := filepath.Join(tmp, "mock-jj.sh")
	writeExecutable(t, jjBin, "#!/usr/bin/env bash\nexit 0\n")

	bazelBin := filepath.Join(tmp, "mock-bazel.sh")
	writeExecutable(t, bazelBin, fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
printf '%%s\n' "$@" > %q
for arg in "$@"; do
  case "$arg" in
    --bazelrc=/tmp/*|--bazelrc=/*buildd-ws-*)
      cp "${arg#--bazelrc=}" %q
      ;;
    --build_event_json_file=*) bep_path="${arg#*=}" ;;
  esac
done
cat > "$bep_path" <<'EOF'
{"id":{"started":{}},"started":{"uuid":"rbe-tok-inv"}}
{"id":{"testSummary":{"label":"//shop/core:core_test"}},"testSummary":{"overallStatus":"PASSED","totalRunDurationMillis":"9"}}
EOF
`, argsLog, filepath.Join(tmp, "captured.bazelrc")))

	srv := New(Config{
		Workspace:     workspace,
		JJBin:         jjBin,
		BazelBin:      bazelBin,
		BEPFile:       bepFile,
		JJServerURL:   "http://jj-server:50051",
		RBETokenFile:  tokenFile,
		RBECredHelper: credHelperBin,
		Logger:        newDiscardLogger(),
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	resp := postJSON[BuildResponse](t, ts.URL+"/build", BuildRequest{
		ProjectID: "demo-workload",
		CommitID:  "ccb49b39e1a4e74aa64cf57e25202854fe7b5b77",
		Targets:   []string{"//shop/core:core_test"},
	}, http.StatusOK)
	if !resp.Passed || resp.InvocationID != "rbe-tok-inv" {
		t.Fatalf("unexpected BuildResponse: %+v", resp)
	}

	args := readLines(t, argsLog)
	var sawNoWSRC, sawFrontendCred, sawAssetCred bool
	for _, a := range args {
		if strings.Contains(a, tokenSecret) {
			t.Fatalf("RBE bearer token must NEVER appear in bazel argv (would leak to BEP/bazel-build-portal): %q", a)
		}
		if strings.HasPrefix(a, "--remote_header=") {
			t.Fatalf("unexpected --remote_header on bazel argv: %q", a)
		}
		if a == "--bazelrc=/etc/bazel.bazelrc" {
			t.Fatalf("redundant --bazelrc=/etc/bazel.bazelrc must not be passed alongside --noworkspace_rc")
		}
		if a == "--noworkspace_rc" {
			sawNoWSRC = true
		}
		if strings.HasPrefix(a, "--credential_helper=bazel-build-frontend.jj-server-build.svc.cluster.local=") {
			sawFrontendCred = true
		}
		if strings.HasPrefix(a, "--credential_helper=bazel-build-remote-asset.jj-server-build.svc.cluster.local=") {
			sawAssetCred = true
		}
	}
	if !sawNoWSRC || !sawFrontendCred || !sawAssetCred {
		t.Fatalf("missing expected flags in bazel args: %v", args)
	}

	capturedRCBytes, err := os.ReadFile(filepath.Join(tmp, "captured.bazelrc"))
	if err != nil {
		t.Fatalf("read captured filtered bazelrc: %v", err)
	}
	capturedRC := string(capturedRCBytes)
	if strings.Contains(capturedRC, "placeholder") {
		t.Fatalf("filtered bazelrc must strip Bearer placeholder:\n%s", capturedRC)
	}
	if !strings.Contains(capturedRC, "--remote_executor=grpc://bazel-build-frontend:8980") {
		t.Fatalf("filtered bazelrc lost non-auth flags:\n%s", capturedRC)
	}

	// Workspace .bazelrc must remain untouched on disk.
	afterOrig, err := os.ReadFile(rcPath)
	if err != nil || string(afterOrig) != origRC {
		t.Fatalf("workspace .bazelrc modified on disk")
	}
}
