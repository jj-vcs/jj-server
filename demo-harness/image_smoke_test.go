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

package demoharness_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

func newScratchDir(t *testing.T, prefix string) string {
	t.Helper()
	if base := strings.TrimSpace(os.Getenv("JJ_SERVER_WP75_SCRATCH")); base != "" {
		if err := os.MkdirAll(base, 0o755); err != nil {
			t.Fatalf("MkdirAll(%s): %v", base, err)
		}
		dir, err := os.MkdirTemp(base, prefix+"-*")
		if err != nil {
			t.Fatalf("MkdirTemp(%s): %v", base, err)
		}
		t.Cleanup(func() {
			_ = os.RemoveAll(dir)
		})
		return dir
	}
	return t.TempDir()
}

func demoHarnessRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	return wd
}

func buildDemoMetaBinary(t *testing.T, outDir string) string {
	t.Helper()
	binPath := filepath.Join(outDir, "demo-meta")
	cmd := exec.Command("go", "build", "-o", binPath, "./cmd/demo-meta")
	cmd.Dir = demoHarnessRoot(t)
	cmd.Env = append(os.Environ(), "GOPROXY=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build demo-meta failed: %v\n%s", err, string(out))
	}
	return binPath
}

type lockedBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func waitTCP(t *testing.T, addr string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", addr)
}

func TestDockerfileContractAndZeroPipeToShell(t *testing.T) {
	root := demoHarnessRoot(t)
	dockerfileBytes, err := os.ReadFile(filepath.Join(root, "Dockerfile"))
	if err != nil {
		t.Fatalf("ReadFile(Dockerfile): %v", err)
	}
	content := string(dockerfileBytes)

	requiredSubstrings := []string{
		"node:22-bookworm-slim",
		"python3.11",
		"python3-pytest",
		"python3-yaml",
		"/usr/local/bin/jj",
		"/usr/local/bin/jj-lite",
		"/usr/local/bin/jj-client",
		"DEFAULT_CLIENT_MODE=jj",
		"DEFAULT_ACTOR_SUBAGENTS=0",
		"ENABLE_LINUX_KBUILD=0",
		"REQUIRE_JJ_CLIENT=1",
		"REQUIRE_JJ_VFS=1",
		"/usr/local/bin/jj-sync",
		"/usr/local/bin/demo-meta",
		"/usr/local/bin/demo-agentd",
		"/usr/local/bin/demo-subagent-mcp",
		"/usr/local/bin/demo-init",
		"/usr/local/bin/demo-load",
		"/usr/local/bin/demo-feature",
		"/usr/local/bin/entrypoint.sh",
		"DEMO_AGENTD_PORT=8090",
		"EXPOSE 8090",
		"WORKDIR /workspace",
	}
	for _, want := range requiredSubstrings {
		if !strings.Contains(content, want) {
			t.Errorf("Dockerfile missing required directive/token %q", want)
		}
	}
	for _, forbidden := range []string{
		"/opt/jj-server/seed",
		"SnapshotSeed",
		"jj-th" + "in",
		"jj-thi" + "ck",
		"REQUIRE_THI" + "CK_CLIENT",
		"jj-" + "full",
		"REQUIRE_JJ_" + "FULL",
		"/opt/" + "ax",
		"ax" + "-runner",
		"ax" + "-task-runner",
		"MODEL_" + "GATEWAY",
		"model-" + "gateway",
		"GATEWAY_" + "PROXY",
		"REQUIRE_AGY_BIN",
		"/usr/local/bin/agy",
		"agy-bin",
		"agy-native",
		"/etc/antigravity",
		"/home/node/.gemini",
		"AGY_MODEL",
		"AGY_LLM_ROUTE",
		"AGY_CLI_DISABLE_AUTO_UPDATE",
	} {
		if strings.Contains(content, forbidden) {
			t.Errorf("Dockerfile contains forbidden token %q", forbidden)
		}
	}
	epBytes, err := os.ReadFile(filepath.Join(root, "entrypoint.sh"))
	if err != nil {
		t.Fatalf("ReadFile(entrypoint.sh): %v", err)
	}
	for _, forbidden := range []string{
		"/opt/" + "ax",
		"ax" + "-task-runner",
		"ax" + "-runner",
		"MODEL_" + "GATEWAY",
		"model-" + "gateway",
		"GATEWAY_" + "PROXY",
		"/usr/local/bin/agy",
		"/etc/antigravity",
		"AGY_MODEL",
		"AGY_LLM_ROUTE",
	} {
		if strings.Contains(string(epBytes), forbidden) {
			t.Errorf("entrypoint.sh contains forbidden token %q", forbidden)
		}
	}
	if !strings.Contains(string(epBytes), "/usr/local/bin/demo-agentd") {
		t.Errorf("entrypoint.sh missing default /usr/local/bin/demo-agentd exec")
	}
	if !strings.Contains(content, "/usr/local/bin/jj-vfs") {
		t.Errorf("Dockerfile missing optional /usr/local/bin/jj-vfs staging directive")
	}

	initScript, err := os.ReadFile(filepath.Join(root, "bin", "demo-init"))
	if err != nil {
		t.Fatalf("ReadFile(bin/demo-init): %v", err)
	}
	for _, forbidden := range []string{"/opt/jj-server/seed", "cp -a", "SnapshotSeed"} {
		if strings.Contains(string(initScript), forbidden) {
			t.Errorf("bin/demo-init contains forbidden baked-seed token %q", forbidden)
		}
	}

	// Build pattern dynamically so even raw text scans find zero pipe-to-shell strings.
	forbiddenRe := regexp.MustCompile(`(?i)\b` + "cu" + "rl" + `\b[^\n]*\|[^\n]*\b(?:ba|da|z)?` + "sh" + `\b`)

	err = filepath.WalkDir(root, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		raw, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		if loc := forbiddenRe.FindIndex(raw); loc != nil {
			t.Errorf("forbidden remote pipe-to-shell pattern in %s: %q", path, string(raw[loc[0]:loc[1]]))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir(%s): %v", root, err)
	}
}

func TestBashSyntaxAllScripts(t *testing.T) {
	root := demoHarnessRoot(t)
	scripts := []string{
		"entrypoint.sh",
		"stage_and_build.sh",
		"bin/demo-init",
		"bin/demo-load",
		"bin/demo-feature",
	}
	for _, rel := range scripts {
		full := filepath.Join(root, rel)
		info, err := os.Stat(full)
		if err != nil {
			t.Fatalf("Stat(%s): %v", full, err)
		}
		if info.Mode()&0o111 == 0 {
			t.Errorf("script %s is not executable (mode %v)", rel, info.Mode())
		}
		cmd := exec.Command("bash", "-n", full)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("bash -n %s failed: %v\n%s", rel, err, string(out))
		}
	}
}

func TestDemoScriptValidationAndFailClosedContracts(t *testing.T) {
	root := demoHarnessRoot(t)
	scratch := newScratchDir(t, "contracts")
	metaBin := buildDemoMetaBinary(t, scratch)

	// 1. demo-init rejects missing required variables and unsupported client/mount modes.
	failCmd := exec.Command(filepath.Join(root, "bin/demo-init"))
	failCmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"JJ_SERVER_URL=http://jj-server:50051",
		"JJ_SERVER_PROJECT=demo-workload",
	}
	var failStdout, failStderr bytes.Buffer
	failCmd.Stdout = &failStdout
	failCmd.Stderr = &failStderr
	if err := failCmd.Run(); err == nil {
		t.Fatalf("expected demo-init to fail when JJ_SERVER_REPO is missing")
	}
	if failStdout.Len() != 0 {
		t.Fatalf("expected empty stdout on validation failure, got %q", failStdout.String())
	}

	for _, tc := range []struct {
		name string
		env  []string
	}{
		{"init_snapshot_seed", []string{"JJ_SERVER_MOUNT_MODE=SnapshotSeed"}},
		{"init_invalid_client_mode", []string{"JJ_SERVER_CLIENT_MODE=unsupported"}},
	} {
		cmd := exec.Command(filepath.Join(root, "bin/demo-init"))
		cmd.Env = append(os.Environ(),
			"JJ_SERVER_URL=http://jj-server:50051",
			"JJ_SERVER_PROJECT=demo-workload",
			"JJ_SERVER_REPO=demo-workload-actor-bad",
		)
		cmd.Env = append(cmd.Env, tc.env...)
		if err := cmd.Run(); err == nil {
			t.Fatalf("%s: expected demo-init to fail fast", tc.name)
		}
	}

	// 2. demo-load and demo-feature reject unsupported client/mount modes and missing task specs.
	for _, tc := range []struct {
		name string
		env  []string
	}{
		{"load_snapshot_seed", []string{"JJ_SERVER_MOUNT_MODE=SnapshotSeed"}},
		{"load_invalid_client_mode", []string{"JJ_SERVER_CLIENT_MODE=unsupported"}},
	} {
		cmd := exec.Command(filepath.Join(root, "bin/demo-load"))
		cmd.Env = append(os.Environ(), tc.env...)
		if err := cmd.Run(); err == nil {
			t.Fatalf("%s: expected demo-load to fail fast", tc.name)
		}
	}

	tasksYAML := filepath.Join(scratch, "tasks.yaml")
	if err := os.WriteFile(tasksYAML, []byte("- id: t01\n  title: Sample\n  prompt: Edit a.py\n  paths:\n    - a.py\n  test: //a:test\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	featBadTask := exec.Command(filepath.Join(root, "bin/demo-feature"))
	featBadTask.Env = append(os.Environ(),
		"TASK_ID=t99",
		"TASKS_MANIFEST="+tasksYAML,
	)
	if outBytes, err := featBadTask.CombinedOutput(); err == nil || !strings.Contains(string(outBytes), "not found") {
		t.Fatalf("expected demo-feature to reject unknown TASK_ID=t99, err=%v out=%s", err, string(outBytes))
	}

	// 3. Fail-closed checks on `demo-meta`.
	emptyBundle := filepath.Join(scratch, "empty-bundle.pem")
	if err := os.WriteFile(emptyBundle, nil, 0o644); err != nil {
		t.Fatal(err)
	}

	closedLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedAddr := closedLis.Addr().String()
	_ = closedLis.Close()

	for _, extra := range [][]string{
		{"JJ_SERVER_ACTOR_TOKEN="},
		{"JJ_SERVER_ACTOR_TOKEN=", "HTTP_PROXY=http://127.0.0.1:8080", "HTTPS_PROXY=http://127.0.0.1:8080"},
		{"JJ_SERVER_ACTOR_TOKEN=", "ATE_TRUST_BUNDLE=" + emptyBundle},
	} {
		metaCmd := exec.Command(metaBin, "--endpoint", "http://"+closedAddr, "--project", "demo-workload", "--commit", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
		metaCmd.Env = append(os.Environ(), extra...)
		if outBytes, err := metaCmd.CombinedOutput(); err == nil || !strings.Contains(string(outBytes), "JJ_SERVER_ACTOR_TOKEN") {
			t.Fatalf("expected demo-meta to fail closed (%v), err=%v out=%s", extra, err, string(outBytes))
		}
	}
	metaBypass := exec.Command(metaBin, "--allow-insecure-test-token", "--endpoint", "http://"+closedAddr, "--project", "demo-workload", "--commit", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	if err := metaBypass.Run(); err == nil {
		t.Fatal("expected demo-meta to reject removed --allow-insecure-test-token flag")
	}
}

func TestDemoFeatureLiveAgainstRealJJServerAndAgentCLI(t *testing.T) {
	jjServerBin := strings.TrimSpace(os.Getenv("JJ_SERVER_BIN"))
	agentCLIBin := strings.TrimSpace(os.Getenv("AGENT_CLI_BIN"))
	if agentCLIBin == "" {
		agentCLIBin = strings.TrimSpace(os.Getenv("AGY_REAL_BIN"))
	}
	if jjServerBin == "" || agentCLIBin == "" {
		t.Skip("live binaries JJ_SERVER_BIN and AGENT_CLI_BIN/AGY_REAL_BIN not set")
	}
	if _, err := os.Stat(jjServerBin); err != nil {
		t.Fatalf("JJ_SERVER_BIN %q not accessible: %v", jjServerBin, err)
	}
	if _, err := os.Stat(agentCLIBin); err != nil {
		t.Fatalf("agent CLI binary %q not accessible: %v", agentCLIBin, err)
	}

	root := demoHarnessRoot(t)
	scratch := newScratchDir(t, "feature-live")
	metaBin := buildDemoMetaBinary(t, scratch)

	grpcPort := freeTCPPort(t)
	adminPort := freeTCPPort(t)
	indexDir := filepath.Join(scratch, "jj-index")
	var serverLogs lockedBuf
	srvCmd := exec.CommandContext(t.Context(), jjServerBin,
		"--host", "127.0.0.1",
		"--grpc-port", fmt.Sprintf("%d", grpcPort),
		"--admin-port", fmt.Sprintf("%d", adminPort),
		"--store-backend", "memory",
		"--auth-mode", "permissive",
		"--index-cache-dir", indexDir,
	)
	srvCmd.Stdout = &serverLogs
	srvCmd.Stderr = &serverLogs
	if err := srvCmd.Start(); err != nil {
		t.Fatalf("start jj-server: %v", err)
	}
	t.Cleanup(func() {
		if srvCmd.Process != nil {
			_ = srvCmd.Process.Kill()
			_, _ = srvCmd.Process.Wait()
		}
		if t.Failed() {
			t.Logf("jj-server logs:\n%s", serverLogs.String())
		}
	})

	grpcAddr := fmt.Sprintf("127.0.0.1:%d", grpcPort)
	adminAddr := fmt.Sprintf("127.0.0.1:%d", adminPort)
	waitTCP(t, adminAddr, 10*time.Second)
	waitTCP(t, grpcAddr, 10*time.Second)

	adminConn, err := grpc.NewClient(adminAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial admin: %v", err)
	}
	defer adminConn.Close()
	if _, err := jjserverv1.NewAdminClient(adminConn).RegisterProject(t.Context(), &jjserverv1.RegisterProjectRequest{
		ProjectId:    "demo-workload",
		ObjectFormat: jjserverv1.ObjectFormat_OBJECT_FORMAT_SHA1,
	}); err != nil {
		t.Fatalf("RegisterProject: %v", err)
	}

	wsDir := filepath.Join(scratch, "workspace")
	cmd := exec.Command(filepath.Join(root, "bin/demo-feature"))
	cmd.Env = append(os.Environ(),
		"AGENT_CLI_BIN="+agentCLIBin,
		"DEMO_META_BIN="+metaBin,
		"WORKSPACE_DIR="+wsDir,
		"JJ_SERVER_URL=http://"+grpcAddr,
		"JJ_SERVER_PROJECT=demo-workload",
		"JJ_SERVER_REPO=demo-workload-live-01",
		"TASK_ID=t01",
		"TASK_TITLE=Add currency",
		"TASK_PROMPT=Create shop/currency",
		"TASK_PATHS=shop/currency/BUILD.bazel,shop/currency/currency.py,shop/currency/currency_test.py",
		"TASK_TEST=//shop/currency:currency_test",
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("demo-feature live run failed: %v\nstderr:\n%s\nstdout:\n%s", err, stderr.String(), stdout.String())
	}
	if !strings.Contains(stdout.String(), `"event":"done"`) {
		t.Fatalf("expected done event from demo-feature live run, got:\n%s", stdout.String())
	}
}

func TestEntrypointAndStageAndBuildOffline(t *testing.T) {
	root := demoHarnessRoot(t)
	scratch := newScratchDir(t, "stage")

	// Verify entrypoint.sh wires ATE_TRUST_BUNDLE to SSL_CERT_FILE and NODE_EXTRA_CA_CERTS.
	caBundle := filepath.Join(scratch, "trust-bundle.pem")
	if err := os.WriteFile(caBundle, []byte("-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	epCmd := exec.Command(
		filepath.Join(root, "entrypoint.sh"),
		"bash", "-c",
		`printf '%s|%s|%s|%s\n' "$SSL_CERT_FILE" "$NODE_EXTRA_CA_CERTS" "$JJ_SERVER_CLIENT_MODE" "${AGENT_CLI_BIN:-}"`,
	)
	epCmd.Env = append(os.Environ(),
		"SSL_CERT_FILE=",
		"REQUESTS_CA_BUNDLE=",
		"NODE_EXTRA_CA_CERTS=",
		"AGENT_CLI_BIN=",
		"AGY_BIN=/custom/agent-cli",
		"JJ_SERVER_CLIENT_MODE=",
		"ATE_TRUST_BUNDLE="+caBundle,
		"WORKSPACE_DIR="+filepath.Join(scratch, "ws"),
	)
	var epStdout, epStderr bytes.Buffer
	epCmd.Stdout = &epStdout
	epCmd.Stderr = &epStderr
	if err := epCmd.Run(); err != nil {
		t.Fatalf("entrypoint.sh failed: %v\nstdout: %s\nstderr: %s", err, epStdout.String(), epStderr.String())
	}
	wantPrefix := caBundle + "|" + caBundle + "|jj|/custom/agent-cli"
	if strings.TrimSpace(epStdout.String()) != wantPrefix {
		t.Fatalf("unexpected entrypoint env output: %q, want %q", strings.TrimSpace(epStdout.String()), wantPrefix)
	}
	if !strings.Contains(epStderr.String(), "entrypoint.sh: client_mode=jj bin=") {
		t.Fatalf("expected entrypoint startup client_mode=jj log on stderr, got: %q", epStderr.String())
	}

	// Verify entrypoint.sh toggles jj-lite vs jj-client and fails fast on unknown mode or missing binary.
	flavorDir := filepath.Join(scratch, "flavor-bin")
	if err := os.MkdirAll(flavorDir, 0o755); err != nil {
		t.Fatal(err)
	}
	trueBytes, err := os.ReadFile("/bin/true")
	if err != nil {
		t.Fatalf("ReadFile(/bin/true): %v", err)
	}
	jjLiteBin := filepath.Join(flavorDir, "jj-lite")
	jjClientBin := filepath.Join(flavorDir, "jj-client")
	for _, p := range []string{jjLiteBin, jjClientBin} {
		if err := os.WriteFile(p, trueBytes, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		mode    string
		wantBin string
	}{
		{"jj-lite", jjLiteBin},
		{"jj", jjClientBin},
	} {
		cmd := exec.Command(
			filepath.Join(root, "entrypoint.sh"),
			"bash", "-c", `printf '%s|%s\n' "$JJ_BIN" "$(readlink -f "$JJ_SERVER_CLIENT_BIN_DIR/jj")"`,
		)
		cmd.Env = append(os.Environ(),
			"JJ_SERVER_CLIENT_MODE="+tc.mode,
			"JJ_SERVER_CLIENT_BIN_DIR="+flavorDir,
			"JJ_BIN=",
			"WORKSPACE_DIR="+filepath.Join(scratch, "ws-"+tc.mode),
		)
		var outBuf, errBuf bytes.Buffer
		cmd.Stdout = &outBuf
		cmd.Stderr = &errBuf
		if err := cmd.Run(); err != nil {
			t.Fatalf("entrypoint.sh mode=%s failed: %v\nstderr: %s", tc.mode, err, errBuf.String())
		}
		wantReal, _ := filepath.EvalSymlinks(tc.wantBin)
		wantOut := tc.wantBin + "|" + wantReal
		if strings.TrimSpace(outBuf.String()) != wantOut {
			t.Fatalf("mode=%s got %q, want %q", tc.mode, strings.TrimSpace(outBuf.String()), wantOut)
		}
		wantLog := "entrypoint.sh: client_mode=" + tc.mode + " bin=" + tc.wantBin
		if !strings.Contains(errBuf.String(), wantLog) {
			t.Fatalf("mode=%s missing startup log %q in stderr: %q", tc.mode, wantLog, errBuf.String())
		}
	}
	badEp := exec.Command(filepath.Join(root, "entrypoint.sh"), "true")
	badEp.Env = append(os.Environ(), "JJ_SERVER_CLIENT_MODE=unsupported")
	if err := badEp.Run(); err == nil {
		t.Fatal("expected entrypoint.sh to reject unsupported JJ_SERVER_CLIENT_MODE")
	}

	// Verify entrypoint.sh with zero args execs embedded demo-agentd and serves /healthz + /run.
	demoAgentdBin := filepath.Join(scratch, "demo-agentd")
	buildDemoAgentd := exec.Command("go", "build", "-o", demoAgentdBin, ".")
	buildDemoAgentd.Dir = filepath.Join(root, "demo-agentd")
	buildDemoAgentd.Env = append(os.Environ(), "GOPROXY=off")
	if out, err := buildDemoAgentd.CombinedOutput(); err != nil {
		t.Fatalf("go build demo-agentd failed: %v\n%s", err, string(out))
	}
	freeLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	demoAgentdAddr := freeLis.Addr().String()
	_ = freeLis.Close()

	epAgentdCtx, epAgentdCancel := context.WithCancel(context.Background())
	defer epAgentdCancel()
	epAgentd := exec.CommandContext(epAgentdCtx, filepath.Join(root, "entrypoint.sh"))
	epAgentd.Env = append(os.Environ(),
		"DEMO_AGENTD_BIN="+demoAgentdBin,
		"DEMO_AGENTD_ADDR="+demoAgentdAddr,
		"JJ_SERVER_CLIENT_MODE=jj-lite",
		"JJ_SERVER_CLIENT_BIN_DIR="+flavorDir,
		"WORKSPACE_DIR="+filepath.Join(scratch, "ws-demo-agentd"),
	)
	if err := epAgentd.Start(); err != nil {
		t.Fatalf("start entrypoint.sh -> demo-agentd: %v", err)
	}
	defer func() {
		epAgentdCancel()
		_ = epAgentd.Wait()
	}()

	agentdReady := false
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(25 * time.Millisecond) {
		resp, reqErr := http.Get("http://" + demoAgentdAddr + "/healthz")
		if reqErr == nil {
			var h struct {
				Status     string `json:"status"`
				ClientMode string `json:"client_mode"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&h)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK && h.Status == "ok" && h.ClientMode == "jj-lite" {
				agentdReady = true
				break
			}
		}
	}
	if !agentdReady {
		t.Fatalf("entrypoint.sh did not bring up demo-agentd /healthz on %s", demoAgentdAddr)
	}
	runResp, err := http.Post(
		"http://"+demoAgentdAddr+"/run",
		"application/json",
		strings.NewReader(`{"task_id":"ep-smoke","commands":["/bin/sh","-c","echo demo-agentd-ok"],"sync":true}`),
	)
	if err != nil {
		t.Fatalf("POST /run to entrypoint demo-agentd: %v", err)
	}
	var runSt struct {
		State    string `json:"state"`
		ExitCode int    `json:"exit_code"`
		Output   string `json:"output"`
	}
	_ = json.NewDecoder(runResp.Body).Decode(&runSt)
	runResp.Body.Close()
	if runResp.StatusCode != http.StatusOK || runSt.State != "COMPLETED" || runSt.ExitCode != 0 || !strings.Contains(runSt.Output, "demo-agentd-ok") {
		t.Fatalf("unexpected entrypoint demo-agentd /run result: code=%d status=%+v", runResp.StatusCode, runSt)
	}

	// Verify stage_and_build.sh --stage-only populates a clean Docker build context (jj-lite + demo-agentd + jj-vfs).
	stagedJJLite := filepath.Join(scratch, "jj-lite")
	stagedJJClient := filepath.Join(scratch, "jj")
	stagedSync := filepath.Join(scratch, "jj-sync")
	stagedVfs := filepath.Join(scratch, "jj-vfs")
	for _, p := range []string{stagedJJLite, stagedJJClient, stagedSync, stagedVfs} {
		if err := os.WriteFile(p, trueBytes, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	stagedCtx := filepath.Join(scratch, "docker-ctx")
	stageCmd := exec.Command(
		filepath.Join(root, "stage_and_build.sh"),
		"--flavor", "jj-lite",
		"--jj-lite-bin", stagedJJLite,
		"--sync-bin", stagedSync,
		"--vfs-bin", stagedVfs,
		"--stage-only", stagedCtx,
	)
	if out, err := stageCmd.CombinedOutput(); err != nil {
		t.Fatalf("stage_and_build.sh --flavor jj-lite --stage-only failed: %v\n%s", err, string(out))
	}
	dfLite, err := os.ReadFile(filepath.Join(stagedCtx, "Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(dfLite), "ARG DEFAULT_CLIENT_MODE=jj-lite") ||
		!strings.Contains(string(dfLite), "ARG REQUIRE_JJ_CLIENT=0") ||
		!strings.Contains(string(dfLite), "ARG REQUIRE_JJ_VFS=1") {
		t.Fatalf("staged jj-lite Dockerfile did not bake DEFAULT_CLIENT_MODE=jj-lite, REQUIRE_JJ_CLIENT=0, and REQUIRE_JJ_VFS=1")
	}
	for _, rel := range []string{
		"Dockerfile",
		"entrypoint.sh",
		"bin/demo-init",
		"bin/demo-load",
		"bin/demo-feature",
		"staged/bin/jj-lite",
		"staged/bin/jj-sync",
		"staged/bin/jj-vfs",
		"staged/bin/demo-meta",
		"staged/bin/demo-agentd",
		"staged/bin/demo-subagent-mcp",
	} {
		fi, statErr := os.Stat(filepath.Join(stagedCtx, rel))
		if statErr != nil {
			t.Errorf("staged context missing %s: %v", rel, statErr)
			continue
		}
		if rel != "Dockerfile" && fi.Mode()&0o111 == 0 {
			t.Errorf("staged file %s is not executable", rel)
		}
	}
	for _, absent := range []string{"bin/agy", "config", "staged/bin/agy-bin", "staged/bin/agy-native"} {
		if _, statErr := os.Stat(filepath.Join(stagedCtx, absent)); !os.IsNotExist(statErr) {
			t.Errorf("staged context unexpectedly contains %s", absent)
		}
	}

	// Verify --flavor jj stages jj-lite, jj-client, and jj-vfs (plus explicit demo-* flags) and bakes Kaniko defaults into Dockerfile.
	stagedCtxClient := filepath.Join(scratch, "docker-ctx-jj")
	stageClientCmd := exec.Command(
		filepath.Join(root, "stage_and_build.sh"),
		"--flavor", "jj",
		"--jj-lite-bin", stagedJJLite,
		"--jj-bin", stagedJJClient,
		"--vfs-bin", stagedVfs,
		"--sync-bin", stagedSync,
		"--demo-meta-bin", filepath.Join(stagedCtx, "staged/bin/demo-meta"),
		"--demo-agentd-bin", demoAgentdBin,
		"--demo-subagent-mcp-bin", filepath.Join(stagedCtx, "staged/bin/demo-subagent-mcp"),
		"--stage-only", stagedCtxClient,
	)
	stageClientCmd.Env = append(os.Environ(),
		"M3_RESULT_JSON="+filepath.Join(scratch, "nonexistent-m3.json"),
		"M3_WORK_DIR="+filepath.Join(scratch, "nonexistent-m3-work"),
	)
	if out, err := stageClientCmd.CombinedOutput(); err != nil {
		t.Fatalf("stage_and_build.sh --flavor jj --stage-only failed: %v\n%s", err, string(out))
	}
	for _, rel := range []string{"staged/bin/jj-lite", "staged/bin/jj-client", "staged/bin/jj-vfs"} {
		if fi, statErr := os.Stat(filepath.Join(stagedCtxClient, rel)); statErr != nil || fi.Mode()&0o111 == 0 {
			t.Errorf("staged jj context missing executable %s: %v", rel, statErr)
		}
	}
	dfClient, err := os.ReadFile(filepath.Join(stagedCtxClient, "Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(dfClient), "ARG DEFAULT_CLIENT_MODE=jj") ||
		!strings.Contains(string(dfClient), "ARG REQUIRE_JJ_CLIENT=1") ||
		!strings.Contains(string(dfClient), "ARG REQUIRE_JJ_VFS=1") {
		t.Fatalf("staged jj Dockerfile did not bake DEFAULT_CLIENT_MODE=jj, REQUIRE_JJ_CLIENT=1, and REQUIRE_JJ_VFS=1")
	}

	// Verify stage_and_build.sh --flavor jj fails fast when jj-vfs binary is omitted.
	stagedCtxNoVfs := filepath.Join(scratch, "docker-ctx-no-vfs")
	stageNoVfsCmd := exec.Command(
		filepath.Join(root, "stage_and_build.sh"),
		"--flavor", "jj",
		"--jj-lite-bin", stagedJJLite,
		"--jj-bin", stagedJJClient,
		"--sync-bin", stagedSync,
		"--stage-only", stagedCtxNoVfs,
	)
	stageNoVfsCmd.Env = append(os.Environ(),
		"M3_RESULT_JSON="+filepath.Join(scratch, "nonexistent-m3.json"),
		"M3_WORK_DIR="+filepath.Join(scratch, "nonexistent-m3-work"),
	)
	if out, err := stageNoVfsCmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "jj-vfs") {
		t.Fatalf("expected stage_and_build.sh --flavor jj without --vfs-bin to fail, err=%v out=%s", err, string(out))
	}
}
