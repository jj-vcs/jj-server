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

package livewindow

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// DemoAgentdHealthResponse matches demo-agentd GET /healthz (and /readyz) JSON schema (#390).
type DemoAgentdHealthResponse struct {
	Status     string `json:"status"`
	ClientMode string `json:"client_mode"`
}

// DemoAgentdRunRequest matches demo-agentd POST /run JSON schema (#390).
type DemoAgentdRunRequest struct {
	TaskID     string            `json:"task_id"`
	Commands   []string          `json:"commands"`
	Env        map[string]string `json:"env,omitempty"`
	Workdir    string            `json:"workdir,omitempty"`
	TimeoutSec int               `json:"timeout_sec,omitempty"`
	Sync       bool              `json:"sync,omitempty"`
}

// DemoAgentdTaskStatus matches demo-agentd POST /run, GET /status, and POST /cancel JSON schema (#390).
type DemoAgentdTaskStatus struct {
	TaskID          string `json:"task_id"`
	State           string `json:"state"`
	ExitCode        int    `json:"exit_code"`
	Output          string `json:"output"`
	OutputTruncated bool   `json:"output_truncated"`
	Error           string `json:"error,omitempty"`
	StartedAt       string `json:"started_at,omitempty"`
	FinishedAt      string `json:"finished_at,omitempty"`
}

// IsTerminal reports whether demo-agentd has reached a terminal task state.
func (s DemoAgentdTaskStatus) IsTerminal() bool {
	switch strings.ToUpper(strings.TrimSpace(s.State)) {
	case "COMPLETED", "FAILED", "CANCELLED":
		return true
	default:
		return false
	}
}

// DemoAgentdHTTPError captures a non-2xx HTTP status from demo-agentd or atenet-router.
type DemoAgentdHTTPError struct {
	Status  int
	Message string
}

// Error implements error.
func (e *DemoAgentdHTTPError) Error() string {
	return fmt.Sprintf("demo-agentd HTTP %d: %s", e.Status, e.Message)
}

type targetActorCtxKey struct{}

type bufferedNetConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedNetConn) Read(p []byte) (int, error) { return c.r.Read(p) }

// DemoAgentdClient invokes demo-agentd (:8090) directly through atenet-router mTLS TLS HTTP CONNECT
// (matching demo-harness/demo-subagent-broker and build/bazel-build/pkg/builds/clients.go)
// or direct HTTP with the `ate-target-actor: <atespace>/<actor>` header when routerURL is http://.
type DemoAgentdClient struct {
	baseURL    string
	port       int
	useConnect bool
	client     *http.Client
	retries    int
	retryDelay time.Duration
	tlsMu      sync.RWMutex
}

// NewDemoAgentdClient creates a direct-Substrate demo-agentd HTTP client (zero AX).
func NewDemoAgentdClient(routerURL, certBundlePath, caFilePath string, demoAgentdPort int) (*DemoAgentdClient, error) {
	rawURL := strings.TrimRight(strings.TrimSpace(routerURL), "/")
	if rawURL == "" {
		rawURL = "https://atenet-router.ate-system.svc"
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Hostname() == "" {
		return nil, fmt.Errorf("invalid substrate router URL %q", routerURL)
	}
	if demoAgentdPort <= 0 {
		demoAgentdPort = 8090
	}

	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	tr.MaxIdleConnsPerHost = 128

	ac := &DemoAgentdClient{
		baseURL:    rawURL,
		port:       demoAgentdPort,
		useConnect: u.Scheme == "https",
		client:     &http.Client{Transport: tr},
		retries:    12,
		retryDelay: 500 * time.Millisecond,
	}

	if u.Scheme == "https" {
		tlsCfg := &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: u.Hostname(),
			NextProtos: []string{"http/1.1"},
		}
		if strings.TrimSpace(caFilePath) != "" {
			pemBytes, rErr := os.ReadFile(caFilePath)
			if rErr != nil {
				return nil, fmt.Errorf("reading atenet-router CA %q: %v", caFilePath, rErr)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemBytes) {
				return nil, fmt.Errorf("no PEM certificates in %q", caFilePath)
			}
			tlsCfg.RootCAs = pool
		}
		if strings.TrimSpace(certBundlePath) != "" {
			bundle := strings.TrimSpace(certBundlePath)
			if _, lErr := tls.LoadX509KeyPair(bundle, bundle); lErr != nil {
				return nil, fmt.Errorf("loading PodCertificate bundle %q: %v", bundle, lErr)
			}
			tlsCfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
				cert, lErr := tls.LoadX509KeyPair(bundle, bundle)
				if lErr != nil {
					return nil, lErr
				}
				return &cert, nil
			}
		}

		dialPort := u.Port()
		if dialPort == "" {
			dialPort = "8444"
		}
		dialAddr := net.JoinHostPort(u.Hostname(), dialPort)
		authority := fmt.Sprintf("demo-agentd:%d", demoAgentdPort)

		tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			actorRef, _ := ctx.Value(targetActorCtxKey{}).(string)
			ac.tlsMu.RLock()
			connectTLS := tlsCfg.Clone()
			ac.tlsMu.RUnlock()

			dialCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			conn, dErr := (&tls.Dialer{Config: connectTLS}).DialContext(dialCtx, "tcp", dialAddr)
			if dErr != nil {
				return nil, dErr
			}
			if dlErr := conn.SetDeadline(time.Now().Add(30 * time.Second)); dlErr != nil {
				_ = conn.Close()
				return nil, dlErr
			}
			var b strings.Builder
			fmt.Fprintf(&b, "CONNECT %s HTTP/1.1\r\n", authority)
			fmt.Fprintf(&b, "Host: %s\r\n", authority)
			if actorRef != "" {
				fmt.Fprintf(&b, "ate-target-actor: %s\r\n", actorRef)
			}
			b.WriteString("\r\n")
			if _, wErr := io.WriteString(conn, b.String()); wErr != nil {
				_ = conn.Close()
				return nil, wErr
			}
			br := bufio.NewReader(conn)
			resp, rErr := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
			if rErr != nil {
				_ = conn.Close()
				return nil, rErr
			}
			if resp.StatusCode != http.StatusOK {
				raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
				_ = resp.Body.Close()
				_ = conn.Close()
				return nil, &DemoAgentdHTTPError{Status: resp.StatusCode, Message: strings.TrimSpace(string(raw))}
			}
			_ = resp.Body.Close()
			if dlErr := conn.SetDeadline(time.Time{}); dlErr != nil {
				_ = conn.Close()
				return nil, dlErr
			}
			return &bufferedNetConn{Conn: conn, r: br}, nil
		}
	}

	return ac, nil
}

// Healthz calls GET /healthz on the target actor's demo-agentd.
func (a *DemoAgentdClient) Healthz(ctx context.Context, atespace, actor string) (DemoAgentdHealthResponse, error) {
	var out DemoAgentdHealthResponse
	err := a.doJSON(ctx, atespace, actor, http.MethodGet, "/healthz", nil, &out, a.retries)
	return out, err
}

// Run calls POST /run on the target actor's demo-agentd.
func (a *DemoAgentdClient) Run(ctx context.Context, atespace, actor string, req DemoAgentdRunRequest) (DemoAgentdTaskStatus, error) {
	var out DemoAgentdTaskStatus
	err := a.doJSON(ctx, atespace, actor, http.MethodPost, "/run", req, &out, a.retries)
	return out, err
}

// RunOnce calls POST /run exactly once. A retry after a 502, 503, 504, or a broken
// connection could start a long command a second time, so the caller gets the error.
func (a *DemoAgentdClient) RunOnce(ctx context.Context, atespace, actor string, req DemoAgentdRunRequest) (DemoAgentdTaskStatus, error) {
	var out DemoAgentdTaskStatus
	err := a.doJSON(ctx, atespace, actor, http.MethodPost, "/run", req, &out, 0)
	return out, err
}

// Status calls GET /status on the target actor's demo-agentd.
func (a *DemoAgentdClient) Status(ctx context.Context, atespace, actor string) (DemoAgentdTaskStatus, error) {
	var out DemoAgentdTaskStatus
	err := a.doJSON(ctx, atespace, actor, http.MethodGet, "/status", nil, &out, a.retries)
	return out, err
}

// Cancel calls POST /cancel on the target actor's demo-agentd.
func (a *DemoAgentdClient) Cancel(ctx context.Context, atespace, actor string) (DemoAgentdTaskStatus, error) {
	var out DemoAgentdTaskStatus
	err := a.doJSON(ctx, atespace, actor, http.MethodPost, "/cancel", nil, &out, a.retries)
	return out, err
}

func (a *DemoAgentdClient) doJSON(ctx context.Context, atespace, actor, method, path string, in, out any, retries int) error {
	var bodyBytes []byte
	if in != nil {
		var err error
		bodyBytes, err = json.Marshal(in)
		if err != nil {
			return fmt.Errorf("marshaling demo-agentd %s %s request: %v", method, path, err)
		}
	}
	actorRef := strings.TrimSpace(atespace) + "/" + strings.TrimSpace(actor)
	var lastErr error
	for attempt := 0; attempt <= retries; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(a.retryDelay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return errors.Join(ctx.Err(), lastErr)
			}
		}
		reqCtx := ctx
		reqURL := a.baseURL + path
		if a.useConnect {
			reqCtx = context.WithValue(ctx, targetActorCtxKey{}, actorRef)
			reqURL = fmt.Sprintf("http://%s.%s:%d%s", actor, atespace, a.port, path)
		}
		var bodyReader io.Reader
		if bodyBytes != nil {
			bodyReader = bytes.NewReader(bodyBytes)
		}
		req, err := http.NewRequestWithContext(reqCtx, method, reqURL, bodyReader)
		if err != nil {
			return err
		}
		if bodyBytes != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set("ate-target-actor", actorRef)
		if a.useConnect {
			req.Host = fmt.Sprintf("demo-agentd:%d", a.port)
		}

		resp, err := a.client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return err
			}
			var httpErr *DemoAgentdHTTPError
			if errors.As(err, &httpErr) && !isTransientHTTP(httpErr.Status) {
				return httpErr
			}
			lastErr = err
			continue
		}
		raw, rErr := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		_ = resp.Body.Close()
		if rErr != nil {
			lastErr = rErr
			continue
		}
		if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusAccepted {
			if out != nil && len(bytes.TrimSpace(raw)) > 0 {
				if uErr := json.Unmarshal(raw, out); uErr != nil {
					return fmt.Errorf("decoding demo-agentd %s %s JSON: %v", method, path, uErr)
				}
			}
			return nil
		}
		if isTransientHTTP(resp.StatusCode) {
			lastErr = &DemoAgentdHTTPError{Status: resp.StatusCode, Message: strings.TrimSpace(string(raw))}
			continue
		}
		return &DemoAgentdHTTPError{Status: resp.StatusCode, Message: strings.TrimSpace(string(raw))}
	}
	return fmt.Errorf("demo-agentd %s %s on %s exhausted retries: %v", method, path, actorRef, lastErr)
}

func isTransientHTTP(code int) bool {
	return code == http.StatusBadGateway || code == http.StatusServiceUnavailable || code == http.StatusGatewayTimeout
}

// SubstrateController manages direct-Substrate ActorTemplates, Actors, EgressPolicies,
// and warm snapshot Tags via kubectl-ate (zero AX).
type SubstrateController struct {
	KubectlAteBin   string
	KubeContext     string
	Atespace        string
	SystemNamespace string
	WorkDir         string
	DemoAgentdPort  int
}

func (s *SubstrateController) kateArgs(extra ...string) []string {
	var args []string
	if strings.TrimSpace(s.KubeContext) != "" {
		args = append(args, "--context="+strings.TrimSpace(s.KubeContext))
	}
	return append(args, extra...)
}

func (s *SubstrateController) bin() string {
	if strings.TrimSpace(s.KubectlAteBin) == "" {
		return "kubectl-ate"
	}
	return s.KubectlAteBin
}

func (s *SubstrateController) runKate(ctx context.Context, extra ...string) (string, error) {
	cmd := exec.CommandContext(ctx, s.bin(), s.kateArgs(extra...)...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("kubectl-ate %v: %v (%s)", extra, err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

// BuildActorTemplateDoc returns the AX-free direct-Substrate ActorTemplate manifest
// matching #390: command ["/usr/local/bin/entrypoint.sh"], wakeupProbe /healthz:8090,
// no ax-runner volume, and no SETUID/SETGID/CHOWN capabilities.
func BuildActorTemplateDoc(atespace, name, image, clientMode string, demoAgentdPort int, cpuMillicores, memoryBytes int64) map[string]any {
	if demoAgentdPort <= 0 {
		demoAgentdPort = 8090
	}
	if cpuMillicores <= 0 {
		cpuMillicores = 2000
	}
	if memoryBytes < 512<<20 {
		memoryBytes = 2 << 30
	}
	if strings.TrimSpace(clientMode) == "" {
		clientMode = "jj-lite"
	}
	return map[string]any{
		"metadata": map[string]any{
			"atespace": atespace,
			"name":     name,
		},
		"workerSelector": map[string]any{
			"matchLabels": map[string]string{
				"jj-server/workload": "agents",
			},
		},
		"containers": []map[string]any{
			{
				"name":    "guest",
				"image":   image,
				"command": []string{"/usr/local/bin/entrypoint.sh"},
				"env": []map[string]string{
					{"name": "JJ_SERVER_CLIENT_MODE", "value": clientMode},
					{"name": "DEMO_AGENTD_PORT", "value": fmt.Sprintf("%d", demoAgentdPort)},
				},
				"volumeMounts": []map[string]any{
					{"name": "workspace", "mountPath": "/workspace"},
					{"name": "egress-trust-bundle", "mountPath": "/run/ate/egress-trust-bundle"},
				},
				"wakeupProbe": map[string]any{
					"httpGet":        map[string]any{"path": "/healthz", "port": demoAgentdPort},
					"timeoutSeconds": 30,
				},
			},
		},
		"volumes": []map[string]any{
			{"name": "workspace", "durableDir": map[string]any{}},
			{
				"name": "egress-trust-bundle",
				"systemInfo": map[string]any{
					"dataSources": []map[string]any{
						{
							"trustBundle": map[string]any{
								"names": []string{"egress-mitm.ate.dev", "system-roots.ate.dev"},
								"path":  "trust-bundle.pem",
							},
						},
					},
				},
			},
		},
		"snapshotConfig": map[string]any{
			"preferredFidelity":    "SNAPSHOT_FIDELITY_ROOTFS",
			"goldenSnapshotConfig": map[string]any{"mode": "GOLDEN_SNAPSHOT_MODE_ENABLED"},
		},
		"resources": map[string]any{
			"limits": map[string]any{
				"cpuMillicores": cpuMillicores,
				"memoryBytes":   memoryBytes,
			},
		},
	}
}

// BuildStrictEgressPolicyDoc returns a least-privilege Substrate EgressPolicy allowing
// ONLY jj-server.<systemNS>.svc.cluster.local:50051 with ES256 actorJwt injection (zero AX rules).
func BuildStrictEgressPolicyDoc(atespace, systemNS string) map[string]any {
	return map[string]any{
		"metadata": map[string]any{
			"atespace": atespace,
			"name":     "default",
		},
		"rules": []map[string]any{
			{
				"http": map[string]any{
					"hostnames": []string{fmt.Sprintf("jj-server.%s.svc.cluster.local", systemNS)},
					"ports":     map[string]any{"numbers": []int{50051}},
					"effects": map[string]any{
						"replaceHeaders": []map[string]any{
							{
								"header":   "authorization",
								"prefix":   "Bearer ",
								"actorJwt": map[string]any{"audiences": []string{"jj-server"}, "expirationSeconds": 900},
							},
						},
					},
				},
			},
		},
	}
}

// ReconcileActorTemplate creates or replaces an AX-free direct-Substrate ActorTemplate.
func (s *SubstrateController) ReconcileActorTemplate(ctx context.Context, name, image, clientMode string, cpuMillis, memBytes int64) error {
	doc := BuildActorTemplateDoc(s.Atespace, name, image, clientMode, s.DemoAgentdPort, cpuMillis, memBytes)
	_, _ = s.runKate(ctx, "delete", "actor-template", name, "-a", s.Atespace)
	return s.applyJSONFile(ctx, "actor-template-*.json", doc, "create", "actor-template")
}

// BuildCreateActorArgs builds exact CLI arguments for `kubectl-ate create actor`
// (which accepts positional <actor-name>, -a, --template=, optional --tag=, and -o json; no -f flag).
func BuildCreateActorArgs(atespace, actorName, templateName, sourceTag string) []string {
	args := []string{"create", "actor", actorName, "-a", atespace, "--template=" + templateName}
	if tag := strings.TrimSpace(sourceTag); tag != "" {
		args = append(args, "--tag="+tag)
	}
	return append(args, "-o", "json")
}

// BuildSuspendActorArgs builds exact CLI arguments for `kubectl-ate suspend actor`.
// When syncMode is true, passes --mode=sync so object-storage snapshot upload completes
// before returning (required prior to CreateTag).
func BuildSuspendActorArgs(atespace, actorName string, syncMode bool) []string {
	args := []string{"suspend", "actor", actorName, "-a", atespace}
	if syncMode {
		args = append(args, "--mode=sync")
	}
	return args
}

// BuildProxyActorArgs builds exact CLI arguments for `kubectl-ate proxy actor`
// (positional <local-port>:<remote-port> argument; no --port flag).
func BuildProxyActorArgs(atespace, actorName string, localPort, remotePort int) []string {
	return []string{"proxy", "actor", actorName, fmt.Sprintf("%d:%d", localPort, remotePort), "-a", atespace}
}

// CreateActor creates a direct-Substrate Actor from templateName (and optional sourceTag).
func (s *SubstrateController) CreateActor(ctx context.Context, actorName, templateName, sourceTag string) error {
	_, err := s.runKate(ctx, BuildCreateActorArgs(s.Atespace, actorName, templateName, sourceTag)...)
	return err
}

// ApplyStrictEgressPolicy idempotently installs or updates the strict jj-server-only
// EgressPolicy on actorName, checking `get egress-policy` first and preserving
// metadata.uid/metadata.version on `update` (matching Agent Substrate preconditions).
func (s *SubstrateController) ApplyStrictEgressPolicy(ctx context.Context, actorName string) error {
	desired := BuildStrictEgressPolicyDoc(s.Atespace, s.SystemNamespace)
	rules := desired["rules"]

	var lastErr error
	for attempt := 1; attempt <= 4; attempt++ {
		action := "create"
		doc := desired
		if existing, gErr := s.runKate(ctx, "get", "egress-policy", actorName, "-a", s.Atespace, "-o", "json"); gErr == nil && strings.TrimSpace(existing) != "" {
			var parsed map[string]any
			if uErr := json.Unmarshal([]byte(existing), &parsed); uErr == nil {
				parsed["rules"] = rules
				doc = parsed
				action = "update"
			}
		}
		err := s.applyJSONFile(ctx, "egress-policy-*.json", doc, action, "egress-policy", actorName, "-a", s.Atespace)
		if err == nil {
			if verifyOut, vErr := s.runKate(ctx, "get", "egress-policy", actorName, "-a", s.Atespace, "-o", "json"); vErr == nil && strings.Contains(verifyOut, "jj-server") {
				return nil
			}
		} else {
			lastErr = err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt) * time.Second):
		}
	}
	if lastErr != nil {
		return fmt.Errorf("applying EgressPolicy for %s/%s: %v", s.Atespace, actorName, lastErr)
	}
	return fmt.Errorf("verifying EgressPolicy for %s/%s after apply", s.Atespace, actorName)
}

// ResumeActor resumes actorName on Agent Substrate.
func (s *SubstrateController) ResumeActor(ctx context.Context, actorName string) error {
	_, err := s.runKate(ctx, "resume", "actor", actorName, "-a", s.Atespace)
	return err
}

// SuspendActor suspends actorName on Agent Substrate (async snapshot upload).
func (s *SubstrateController) SuspendActor(ctx context.Context, actorName string) error {
	_, err := s.runKate(ctx, BuildSuspendActorArgs(s.Atespace, actorName, false)...)
	return err
}

// SuspendActorSync suspends actorName with --mode=sync so the external snapshot is
// durably uploaded to object storage before returning (required prior to CreateTag).
func (s *SubstrateController) SuspendActorSync(ctx context.Context, actorName string) error {
	_, err := s.runKate(ctx, BuildSuspendActorArgs(s.Atespace, actorName, true)...)
	return err
}

// DeleteActor deletes actorName from Agent Substrate.
func (s *SubstrateController) DeleteActor(ctx context.Context, actorName string) error {
	_, err := s.runKate(ctx, "delete", "actor", actorName, "-a", s.Atespace)
	return err
}

// CreateTag creates a warm snapshot Tag from actorName.
func (s *SubstrateController) CreateTag(ctx context.Context, tagName, actorName string) error {
	_, err := s.runKate(ctx, "create", "tag", tagName, "--actor", actorName, "-a", s.Atespace)
	return err
}

// DeleteTag deletes a warm snapshot Tag from Agent Substrate.
func (s *SubstrateController) DeleteTag(ctx context.Context, tagName string) error {
	_, err := s.runKate(ctx, "delete", "tag", tagName, "-a", s.Atespace)
	return err
}

// ActorProxy manages a local `kubectl-ate proxy actor` fallback tunnel when PodCertificate
// mTLS is not mounted directly in the runner environment.
type ActorProxy struct {
	BaseURL string
	cmd     *exec.Cmd
	cancel  context.CancelFunc
}

// Close shuts down the kubectl-ate proxy subprocess.
func (p *ActorProxy) Close() {
	if p == nil {
		return
	}
	if p.cancel != nil {
		p.cancel()
	}
	if p.cmd != nil && p.cmd.Process != nil {
		_ = p.cmd.Process.Kill()
		_ = p.cmd.Wait()
	}
}

// OpenActorProxy starts a local `kubectl-ate proxy actor` tunnel to actorName:demoAgentdPort.
func (s *SubstrateController) OpenActorProxy(ctx context.Context, actorName string) (*ActorProxy, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("allocating local port for actor proxy: %v", err)
	}
	localPort := lis.Addr().(*net.TCPAddr).Port
	_ = lis.Close()

	port := s.DemoAgentdPort
	if port <= 0 {
		port = 8090
	}
	pCtx, cancel := context.WithCancel(context.Background())
	args := s.kateArgs(BuildProxyActorArgs(s.Atespace, actorName, localPort, port)...)
	cmd := exec.CommandContext(pCtx, s.bin(), args...)
	var logBuf bytes.Buffer
	cmd.Stdout = &logBuf
	cmd.Stderr = &logBuf
	if err := cmd.Start(); err != nil {
		cancel()
		return nil, fmt.Errorf("starting kubectl-ate proxy actor %s: %v", actorName, err)
	}
	proxy := &ActorProxy{
		BaseURL: fmt.Sprintf("http://127.0.0.1:%d", localPort),
		cmd:     cmd,
		cancel:  cancel,
	}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		conn, dErr := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", localPort), 300*time.Millisecond)
		if dErr == nil {
			_ = conn.Close()
			return proxy, nil
		}
		select {
		case <-ctx.Done():
			proxy.Close()
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	proxy.Close()
	return nil, fmt.Errorf("timed out waiting for kubectl-ate proxy actor %s: %s", actorName, strings.TrimSpace(logBuf.String()))
}

func (s *SubstrateController) applyJSONFile(ctx context.Context, pattern string, doc map[string]any, katePrefix ...string) error {
	if s.WorkDir != "" {
		if err := os.MkdirAll(s.WorkDir, 0o755); err != nil {
			return fmt.Errorf("creating substrate work dir %q: %v", s.WorkDir, err)
		}
	}
	tmp, err := os.CreateTemp(s.WorkDir, pattern)
	if err != nil {
		return fmt.Errorf("creating temp substrate manifest: %v", err)
	}
	defer os.Remove(tmp.Name())
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	args := append(katePrefix, "-f", tmp.Name(), "-o", "json")
	_, err = s.runKate(ctx, args...)
	return err
}
