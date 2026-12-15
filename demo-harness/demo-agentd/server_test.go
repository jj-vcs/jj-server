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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func newTestDemoAgentd(t *testing.T, cfg Config) *httptest.Server {
	t.Helper()
	if cfg.DefaultWorkdir == "" {
		cfg.DefaultWorkdir = t.TempDir()
	}
	srv := NewServer(cfg)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(func() {
		ts.Close()
	})
	return ts
}

func postJSON(t *testing.T, url string, payload any) *http.Response {
	t.Helper()
	var body bytes.Buffer
	if payload != nil {
		if err := json.NewEncoder(&body).Encode(payload); err != nil {
			t.Fatalf("encode JSON: %v", err)
		}
	}
	resp, err := http.Post(url, "application/json", &body)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	return resp
}

func TestResolveListenAddr(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want string
	}{
		{name: "default", want: ":8090"},
		{name: "port_env", env: map[string]string{"DEMO_AGENTD_PORT": "9091"}, want: ":9091"},
		{name: "addr_overrides_port", env: map[string]string{"DEMO_AGENTD_ADDR": "127.0.0.1:9999", "DEMO_AGENTD_PORT": "9091"}, want: "127.0.0.1:9999"},
		{name: "invalid_port_falls_back", env: map[string]string{"DEMO_AGENTD_PORT": "notanumber"}, want: ":8090"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveListenAddr(func(k string) string { return tc.env[k] })
			if got != tc.want {
				t.Errorf("resolveListenAddr(%v) = %q, want %q", tc.env, got, tc.want)
			}
		})
	}
}

func TestHealthzAndInitialStatus(t *testing.T) {
	t.Setenv("JJ_SERVER_CLIENT_MODE", "")
	ts := newTestDemoAgentd(t, Config{})

	for _, path := range []string{"/healthz", "/readyz"} {
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", path, resp.StatusCode)
		}
		var h HealthResponse
		if err := json.NewDecoder(resp.Body).Decode(&h); err != nil {
			t.Fatalf("decode %s: %v", path, err)
		}
		if h.Status != "ok" || h.ClientMode != "jj" {
			t.Fatalf("GET %s = %+v, want status=ok client_mode=jj", path, h)
		}
	}

	// Explicit opt-in to jj-lite via Config and via JJ_SERVER_CLIENT_MODE env.
	liteTS := newTestDemoAgentd(t, Config{ClientMode: "jj-lite"})
	liteResp, err := http.Get(liteTS.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz (jj-lite): %v", err)
	}
	defer liteResp.Body.Close()
	var liteHealth HealthResponse
	if err := json.NewDecoder(liteResp.Body).Decode(&liteHealth); err != nil {
		t.Fatalf("decode /healthz (jj-lite): %v", err)
	}
	if liteHealth.Status != "ok" || liteHealth.ClientMode != "jj-lite" {
		t.Fatalf("GET /healthz (jj-lite) = %+v, want status=ok client_mode=jj-lite", liteHealth)
	}

	t.Setenv("JJ_SERVER_CLIENT_MODE", "jj-lite")
	envLiteTS := newTestDemoAgentd(t, Config{})
	envLiteResp, err := http.Get(envLiteTS.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz (env jj-lite): %v", err)
	}
	defer envLiteResp.Body.Close()
	var envLiteHealth HealthResponse
	if err := json.NewDecoder(envLiteResp.Body).Decode(&envLiteHealth); err != nil {
		t.Fatalf("decode /healthz (env jj-lite): %v", err)
	}
	if envLiteHealth.Status != "ok" || envLiteHealth.ClientMode != "jj-lite" {
		t.Fatalf("GET /healthz (env jj-lite) = %+v, want status=ok client_mode=jj-lite", envLiteHealth)
	}

	stResp, err := http.Get(ts.URL + "/status")
	if err != nil {
		t.Fatalf("GET /status: %v", err)
	}
	defer stResp.Body.Close()
	var st TaskStatus
	if err := json.NewDecoder(stResp.Body).Decode(&st); err != nil {
		t.Fatalf("decode /status: %v", err)
	}
	if st.State != StateIdle || st.StartedAt != nil || st.FinishedAt != nil {
		t.Fatalf("initial /status = %+v, want IDLE without timestamps", st)
	}
}

func TestRunSyncAndEnvAndWorkdirAndExitCodes(t *testing.T) {
	t.Setenv("ATE_TRUST_BUNDLE", "")
	t.Setenv("SSL_CERT_FILE", "")
	t.Setenv("REQUESTS_CA_BUNDLE", "")
	t.Setenv("NODE_EXTRA_CA_CERTS", "")
	trustFile := filepath.Join(t.TempDir(), "trust-bundle.pem")
	if err := os.WriteFile(trustFile, []byte("-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	customWorkdir := filepath.Join(t.TempDir(), "nested", "work")
	ts := newTestDemoAgentd(t, Config{ClientMode: "jj-lite", TrustBundle: trustFile})

	// 1. Successful sync run capturing stdout, stderr, env overrides, workdir, and trust bundle env.
	resp := postJSON(t, ts.URL+"/run", RunRequest{
		TaskID:   "sync-ok",
		Commands: []string{"/bin/sh", "-c", `printf 'out:%s:%s:%s\n' "$FOO" "$(pwd)" "$SSL_CERT_FILE"; printf 'err-line\n' >&2`},
		Env:      map[string]string{"FOO": "bar"},
		Workdir:  customWorkdir,
		Sync:     true,
	})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /run (sync) status = %d, want 200", resp.StatusCode)
	}
	var st TaskStatus
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatalf("decode /run: %v", err)
	}
	if st.TaskID != "sync-ok" || st.State != StateCompleted || st.ExitCode != 0 {
		t.Fatalf("sync-ok status = %+v, want COMPLETED exit_code=0", st)
	}
	if !strings.Contains(st.Output, "out:bar:"+customWorkdir+":"+trustFile) || !strings.Contains(st.Output, "err-line") {
		t.Fatalf("unexpected captured output: %q", st.Output)
	}
	if st.StartedAt == nil || st.FinishedAt == nil || st.FinishedAt.Before(*st.StartedAt) {
		t.Fatalf("invalid timestamps: started=%v finished=%v", st.StartedAt, st.FinishedAt)
	}

	// 2. Non-zero exit code recorded verbatim.
	failResp := postJSON(t, ts.URL+"/run", RunRequest{
		TaskID:   "sync-fail-42",
		Commands: []string{"/bin/sh", "-c", "echo failing; exit 42"},
		Sync:     true,
	})
	defer failResp.Body.Close()
	if failResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /run (exit 42) status = %d, want 200", failResp.StatusCode)
	}
	var failSt TaskStatus
	if err := json.NewDecoder(failResp.Body).Decode(&failSt); err != nil {
		t.Fatalf("decode fail status: %v", err)
	}
	if failSt.State != StateFailed || failSt.ExitCode != 42 || !strings.Contains(failSt.Output, "failing") {
		t.Fatalf("fail status = %+v, want FAILED exit_code=42", failSt)
	}

	// 3. Missing executable records FAILED exit 127.
	missingResp := postJSON(t, ts.URL+"/run", RunRequest{
		TaskID:   "missing-bin",
		Commands: []string{"/nonexistent/path/to/binary-does-not-exist"},
		Sync:     true,
	})
	defer missingResp.Body.Close()
	var missingSt TaskStatus
	if err := json.NewDecoder(missingResp.Body).Decode(&missingSt); err != nil {
		t.Fatalf("decode missing status: %v", err)
	}
	if missingSt.State != StateFailed || missingSt.ExitCode != 127 || missingSt.Error == "" {
		t.Fatalf("missing binary status = %+v, want FAILED exit_code=127", missingSt)
	}
}

func TestRunAsyncIdempotencyConflictAndCancel(t *testing.T) {
	ts := newTestDemoAgentd(t, Config{CancelGrace: 300 * time.Millisecond})

	// Launch a long-running command that traps SIGTERM so we verify SIGTERM -> SIGKILL escalation.
	resp := postJSON(t, ts.URL+"/run", RunRequest{
		TaskID:   "long-task",
		Commands: []string{"/bin/sh", "-c", "trap '' TERM; echo started; sleep 30"},
	})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /run (async) status = %d, want 202", resp.StatusCode)
	}
	var initSt TaskStatus
	if err := json.NewDecoder(resp.Body).Decode(&initSt); err != nil {
		t.Fatalf("decode async status: %v", err)
	}
	if initSt.TaskID != "long-task" || initSt.State != StateRunning {
		t.Fatalf("initial async status = %+v, want RUNNING", initSt)
	}

	// Idempotent retry with identical task_id + commands returns 202 (not 409).
	retryResp := postJSON(t, ts.URL+"/run", RunRequest{
		TaskID:   "long-task",
		Commands: []string{"/bin/sh", "-c", "trap '' TERM; echo started; sleep 30"},
	})
	defer retryResp.Body.Close()
	if retryResp.StatusCode != http.StatusAccepted {
		t.Fatalf("idempotent retry status = %d, want 202", retryResp.StatusCode)
	}

	// Conflicting task_id while running returns 409 Conflict.
	conflictResp := postJSON(t, ts.URL+"/run", RunRequest{
		TaskID:   "other-task",
		Commands: []string{"/bin/echo", "nope"},
	})
	defer conflictResp.Body.Close()
	if conflictResp.StatusCode != http.StatusConflict {
		t.Fatalf("conflicting task status = %d, want 409", conflictResp.StatusCode)
	}

	// Poll /status briefly until "started" appears, proving live output capture works while RUNNING.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		stResp, err := http.Get(ts.URL + "/status")
		if err != nil {
			t.Fatal(err)
		}
		var st TaskStatus
		_ = json.NewDecoder(stResp.Body).Decode(&st)
		stResp.Body.Close()
		if strings.Contains(st.Output, "started") {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// POST /cancel must SIGTERM -> SIGKILL the trapped process quickly and record CANCELLED.
	t0 := time.Now()
	cancelResp := postJSON(t, ts.URL+"/cancel", nil)
	defer cancelResp.Body.Close()
	if cancelResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /cancel status = %d, want 200", cancelResp.StatusCode)
	}
	var cancelSt TaskStatus
	if err := json.NewDecoder(cancelResp.Body).Decode(&cancelSt); err != nil {
		t.Fatalf("decode /cancel: %v", err)
	}
	if cancelSt.State != StateCancelled || cancelSt.FinishedAt == nil {
		t.Fatalf("cancel status = %+v, want CANCELLED with finished_at", cancelSt)
	}
	if elapsed := time.Since(t0); elapsed > 5*time.Second {
		t.Fatalf("POST /cancel took %v, expected prompt SIGKILL escalation", elapsed)
	}
}

func TestRunTimeoutAndBoundedOutput(t *testing.T) {
	ts := newTestDemoAgentd(t, Config{
		MaxOutputBytes: 1024,
		CancelGrace:    200 * time.Millisecond,
	})

	// 1. Bounded output capture truncates cleanly at 1024 bytes without deadlocking subprocess.
	outResp := postJSON(t, ts.URL+"/run", RunRequest{
		TaskID:   "big-output",
		Commands: []string{"/bin/sh", "-c", "head -c 65536 /dev/zero | tr '\\0' 'A'"},
		Sync:     true,
	})
	defer outResp.Body.Close()
	var outSt TaskStatus
	if err := json.NewDecoder(outResp.Body).Decode(&outSt); err != nil {
		t.Fatalf("decode big-output: %v", err)
	}
	if outSt.State != StateCompleted || outSt.ExitCode != 0 || !outSt.OutputTruncated || len(outSt.Output) != 1024 {
		t.Fatalf("big-output status = (state=%s exit=%d trunc=%v len=%d), want (COMPLETED, 0, true, 1024)",
			outSt.State, outSt.ExitCode, outSt.OutputTruncated, len(outSt.Output))
	}

	// 2. Timeout enforcement terminates subprocess and records exit_code 124.
	toResp := postJSON(t, ts.URL+"/run", RunRequest{
		TaskID:     "timeout-task",
		Commands:   []string{"/bin/sh", "-c", "sleep 30"},
		TimeoutSec: 1,
		Sync:       true,
	})
	defer toResp.Body.Close()
	var toSt TaskStatus
	if err := json.NewDecoder(toResp.Body).Decode(&toSt); err != nil {
		t.Fatalf("decode timeout status: %v", err)
	}
	if toSt.State != StateFailed || toSt.ExitCode != 124 {
		t.Fatalf("timeout status = %+v, want FAILED exit_code=124", toSt)
	}

	// 3. Invalid request (empty commands) returns 400 Bad Request.
	badResp := postJSON(t, ts.URL+"/run", RunRequest{TaskID: "empty"})
	defer badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("empty commands status = %d, want 400", badResp.StatusCode)
	}
}
