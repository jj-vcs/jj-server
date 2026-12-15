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

package e2e

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	backendpb "jjserver.io/jjserver/proto/gen/go/commit_store/backend"
	opstorepb "jjserver.io/jjserver/proto/gen/go/commit_store/op_store"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
	"jjserver.io/jjserver/tests/spanner_graph_e2e/pkg/config"
)

// ExecCommand executes a real external command and captures stdout, stderr, and exit code.
func ExecCommand(ctx context.Context, extraEnv []string, name string, args ...string) (string, string, int, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	exitCode := 0
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			exitCode = -1
		}
	}
	return stdout.String(), stderr.String(), exitCode, err
}

func kubectlBaseArgs(kubeContext string) []string {
	if strings.TrimSpace(kubeContext) == "" {
		return nil
	}
	return []string{"--context", strings.TrimSpace(kubeContext)}
}

// LocalPortForward manages a live `kubectl port-forward` subprocess.
type LocalPortForward struct {
	LocalPort int
	cmd       *exec.Cmd
	cancel    context.CancelFunc
	logPath   string
}

// Close terminates the port-forward process and deletes its temporary log file.
func (pf *LocalPortForward) Close() {
	if pf == nil {
		return
	}
	if pf.cancel != nil {
		pf.cancel()
	}
	if pf.cmd != nil && pf.cmd.Process != nil {
		_ = pf.cmd.Process.Kill()
		_ = pf.cmd.Wait()
	}
	if pf.logPath != "" {
		_ = os.Remove(pf.logPath)
	}
}

// StartPortForward opens a real kubectl port-forward to target:remotePort.
func StartPortForward(ctx context.Context, kubectlBin, kubeContext, namespace, target string, remotePort int, workDir string) (*LocalPortForward, error) {
	if strings.TrimSpace(kubectlBin) == "" {
		kubectlBin = "kubectl"
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("allocating free local port: %w", err)
	}
	localPort := lis.Addr().(*net.TCPAddr).Port
	_ = lis.Close()

	if workDir != "" {
		if err := config.ValidateRawOutputPath(workDir); err != nil {
			return nil, err
		}
		if err := os.MkdirAll(workDir, 0o755); err != nil {
			return nil, err
		}
	}
	logFile, err := os.CreateTemp(workDir, "sge2e-pf-*.log")
	if err != nil {
		return nil, err
	}
	pfCtx, pfCancel := context.WithCancel(context.Background())
	args := append(kubectlBaseArgs(kubeContext), "-n", namespace, "port-forward", target, fmt.Sprintf("%d:%d", localPort, remotePort))
	cmd := exec.CommandContext(pfCtx, kubectlBin, args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		pfCancel()
		_ = logFile.Close()
		_ = os.Remove(logFile.Name())
		return nil, fmt.Errorf("starting port-forward %s/%s:%d: %w", namespace, target, remotePort, err)
	}
	_ = logFile.Close()

	pf := &LocalPortForward{
		LocalPort: localPort,
		cmd:       cmd,
		cancel:    pfCancel,
		logPath:   logFile.Name(),
	}
	addr := fmt.Sprintf("127.0.0.1:%d", localPort)
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		conn, dErr := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if dErr == nil {
			_ = conn.Close()
			return pf, nil
		}
		select {
		case <-ctx.Done():
			pf.Close()
			return nil, ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
	raw, _ := os.ReadFile(pf.logPath)
	pf.Close()
	return nil, fmt.Errorf("timed out waiting for port-forward %s/%s:%d: %s", namespace, target, remotePort, strings.TrimSpace(string(raw)))
}

// NativeGRPCClients holds a single multiplexed native Go gRPC connection and typed
// clients for BackendService, OpStoreService, StoreExt, and Workspaces (no subprocess overhead).
type NativeGRPCClients struct {
	Conn       *grpc.ClientConn
	Backend    backendpb.BackendServiceClient
	OpStore    opstorepb.OpStoreServiceClient
	StoreExt   jjserverv1.StoreExtClient
	Workspaces jjserverv1.WorkspacesClient
}

// DialNativeGRPC dials a plaintext native Go gRPC connection to jj-server.
func DialNativeGRPC(addr string) (*NativeGRPCClients, error) {
	conn, err := grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(64*1024*1024),
			grpc.MaxCallSendMsgSize(64*1024*1024),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("dialing native gRPC %s: %w", addr, err)
	}
	return &NativeGRPCClients{
		Conn:       conn,
		Backend:    backendpb.NewBackendServiceClient(conn),
		OpStore:    opstorepb.NewOpStoreServiceClient(conn),
		StoreExt:   jjserverv1.NewStoreExtClient(conn),
		Workspaces: jjserverv1.NewWorkspacesClient(conn),
	}, nil
}

// Close closes the underlying gRPC client connection.
func (c *NativeGRPCClients) Close() {
	if c != nil && c.Conn != nil {
		_ = c.Conn.Close()
	}
}

func withBearerAuth(ctx context.Context, bearerToken string) context.Context {
	if strings.TrimSpace(bearerToken) == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+strings.TrimSpace(bearerToken))
}

func nativeGRPCCode(err error) string {
	if err == nil {
		return "OK"
	}
	return status.Code(err).String()
}

// ServerGraphResponse models the JSON payload returned by jj-server admin
// `/graph/ancestors`, `/graph/tree-objects`, and `/graph/commit-parents` endpoints.
type ServerGraphResponse struct {
	Backend  string   `json:"backend"`
	Query    string   `json:"query"`
	QueryMs  float64  `json:"query_ms"`
	RowCount int      `json:"row_count"`
	IDs      []string `json:"ids"`
}

// QueryServerGraphEndpoint queries a jj-server admin `/graph/*` endpoint over HTTP
// using an authenticated ServiceAccount bearer token and returns the server-timed response.
func QueryServerGraphEndpoint(
	ctx context.Context,
	adminURL, bearerToken, endpointPath string,
	params map[string]string,
) (ServerGraphResponse, string, error) {
	base := strings.TrimRight(strings.TrimSpace(adminURL), "/")
	if base == "" {
		return ServerGraphResponse{}, "", fmt.Errorf("adminURL must not be empty")
	}
	q := url.Values{}
	for _, k := range slices.Sorted(maps.Keys(params)) {
		if v := strings.TrimSpace(params[k]); v != "" {
			q.Set(k, v)
		}
	}
	fullURL := base + endpointPath
	if encoded := q.Encode(); encoded != "" {
		fullURL += "?" + encoded
	}
	reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, fullURL, nil)
	if err != nil {
		return ServerGraphResponse{}, fullURL, err
	}
	if strings.TrimSpace(bearerToken) != "" {
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(bearerToken))
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return ServerGraphResponse{}, fullURL, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return ServerGraphResponse{}, fullURL, err
	}
	if resp.StatusCode != http.StatusOK {
		return ServerGraphResponse{}, fullURL, fmt.Errorf("GET %s returned HTTP %d: %s", endpointPath, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var parsed ServerGraphResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return ServerGraphResponse{}, fullURL, fmt.Errorf("decoding %s JSON: %w", endpointPath, err)
	}
	parsed.QueryMs = Round2(parsed.QueryMs)
	return parsed, fullURL, nil
}

// ComputeGitBlobSHA1Hex computes the standard Git SHA-1 blob OID (`blob <len>\0<data>`).
func ComputeGitBlobSHA1Hex(data []byte) string {
	header := fmt.Sprintf("blob %d\x00", len(data))
	h := sha1.New()
	h.Write([]byte(header))
	h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}

// ComputeGitBlobSHA256Hex computes the standard Git SHA-256 blob OID (`blob <len>\0<data>`).
func ComputeGitBlobSHA256Hex(data []byte) string {
	header := fmt.Sprintf("blob %d\x00", len(data))
	h := sha256.New()
	h.Write([]byte(header))
	h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}

// ComputeContentSHA256Hex computes the raw SHA-256 digest of data.
func ComputeContentSHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// GRPCClient wraps real `grpcurl` invocations against jj-server protos.
type GRPCClient struct {
	GrpcurlBin string
	ProtoDir   string
	ServerAddr string
}

// Call invokes a real gRPC method on ServerAddr using jj-server proto files.
func (g *GRPCClient) Call(ctx context.Context, bearerToken, method string, payload any) (string, string, error) {
	bin := g.GrpcurlBin
	if strings.TrimSpace(bin) == "" {
		bin = "grpcurl"
	}
	rawPayload, err := json.Marshal(payload)
	if err != nil {
		return "", "", fmt.Errorf("marshaling gRPC request for %s: %w", method, err)
	}
	args := []string{
		"-plaintext",
		"-max-msg-sz", "67108864",
		"-import-path", g.ProtoDir,
		"-proto", "jjserver/v1/workspaces.proto",
		"-proto", "jjserver/v1/store_ext.proto",
		"-proto", "jjserver/v1/admin.proto",
		"-proto", "jjserver/v1/provenance.proto",
		"-proto", "commit_store/backend.proto",
		"-proto", "commit_store/op_store.proto",
	}
	if bearerToken != "" {
		args = append(args, "-H", "authorization: Bearer "+bearerToken)
	}
	args = append(args, "-d", string(rawPayload), g.ServerAddr, method)

	stdout, stderr, code, runErr := ExecCommand(ctx, nil, bin, args...)
	if runErr != nil || code != 0 {
		return stdout, stderr, fmt.Errorf("%s failed (exit %d): %s", method, code, strings.TrimSpace(stderr))
	}
	return stdout, stderr, nil
}

// ExtractGRPCCode extracts the canonical gRPC status code from grpcurl stderr.
func ExtractGRPCCode(stderr string) string {
	for _, line := range strings.Split(stderr, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "Code:") {
			return strings.TrimSpace(strings.TrimPrefix(trimmed, "Code:"))
		}
	}
	lower := strings.ToLower(stderr)
	switch {
	case strings.Contains(lower, "unauthenticated"):
		return "Unauthenticated"
	case strings.Contains(lower, "permissiondenied") || strings.Contains(lower, "permission denied"):
		return "PermissionDenied"
	case strings.Contains(lower, "notfound") || strings.Contains(lower, "not found"):
		return "NotFound"
	case strings.Contains(lower, "failedprecondition"):
		return "FailedPrecondition"
	case strings.Contains(lower, "aborted"):
		return "Aborted"
	default:
		return "Unknown"
	}
}

// MintServiceAccountToken mints a real short-lived Kubernetes ServiceAccount JWT.
func MintServiceAccountToken(ctx context.Context, kubectlBin, kubeContext, namespace, serviceAccount, audience string) (string, error) {
	if strings.TrimSpace(kubectlBin) == "" {
		kubectlBin = "kubectl"
	}
	args := append(kubectlBaseArgs(kubeContext), "-n", namespace,
		"create", "token", serviceAccount, "--audience", audience, "--duration", "15m")
	stdout, stderr, code, err := ExecCommand(ctx, nil, kubectlBin, args...)
	if err != nil || code != 0 {
		return "", fmt.Errorf("creating SA token for %s/%s: %s", namespace, serviceAccount, strings.TrimSpace(stderr))
	}
	tok := strings.TrimSpace(stdout)
	if tok == "" {
		return "", fmt.Errorf("empty token returned for %s/%s", namespace, serviceAccount)
	}
	return tok, nil
}

// RunningPodNames returns all Running pod names matching labelSelector in namespace.
func RunningPodNames(ctx context.Context, kubectlBin, kubeContext, namespace, labelSelector string) ([]string, error) {
	if strings.TrimSpace(kubectlBin) == "" {
		kubectlBin = "kubectl"
	}
	args := append(kubectlBaseArgs(kubeContext), "-n", namespace, "get", "pods",
		"-l", labelSelector, "--field-selector=status.phase=Running", "-o", "json")
	stdout, stderr, code, err := ExecCommand(ctx, nil, kubectlBin, args...)
	if err != nil || code != 0 {
		return nil, fmt.Errorf("listing pods %s/%s: %s", namespace, labelSelector, strings.TrimSpace(stderr))
	}
	var list struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(stdout), &list); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(list.Items))
	for _, it := range list.Items {
		if it.Metadata.Name != "" {
			out = append(out, it.Metadata.Name)
		}
	}
	return out, nil
}

// SampleServerVmRSSMiB sums live kernel VmRSS across all running jj-server pods.
func SampleServerVmRSSMiB(ctx context.Context, kubectlBin, kubeContext, systemNS string) (float64, error) {
	pods, err := RunningPodNames(ctx, kubectlBin, kubeContext, systemNS, "app=jj-server")
	if err != nil {
		return 0, err
	}
	if len(pods) == 0 {
		return 0, fmt.Errorf("no running jj-server pods in %q", systemNS)
	}
	var totalKB int64
	sampled := 0
	for _, pod := range pods {
		args := append(kubectlBaseArgs(kubeContext), "-n", systemNS, "exec", pod, "--",
			"awk", "/^VmRSS:/ {print $2; exit}", "/proc/1/status")
		stdout, _, code, execErr := ExecCommand(ctx, nil, kubectlBin, args...)
		if execErr == nil && code == 0 {
			if kb, parseErr := strconv.ParseInt(strings.TrimSpace(stdout), 10, 64); parseErr == nil && kb > 0 {
				totalKB += kb
				sampled++
			}
		}
	}
	if sampled > 0 {
		return KBToMiB(totalKB), nil
	}
	topArgs := append(kubectlBaseArgs(kubeContext), "-n", systemNS, "top", "pods", "-l", "app=jj-server", "--no-headers")
	stdout, stderr, code, topErr := ExecCommand(ctx, nil, kubectlBin, topArgs...)
	if topErr != nil || code != 0 {
		return 0, fmt.Errorf("sampling jj-server VmRSS failed: %s", strings.TrimSpace(stderr))
	}
	var totalMiB float64
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 3 {
			totalMiB += parseK8sMemoryMiB(fields[2])
		}
	}
	return Round2(totalMiB), nil
}

func parseK8sMemoryMiB(raw string) float64 {
	s := strings.TrimSpace(raw)
	switch {
	case strings.HasSuffix(s, "Ki"):
		v, _ := strconv.ParseFloat(strings.TrimSuffix(s, "Ki"), 64)
		return v / 1024.0
	case strings.HasSuffix(s, "Mi"):
		v, _ := strconv.ParseFloat(strings.TrimSuffix(s, "Mi"), 64)
		return v
	case strings.HasSuffix(s, "Gi"):
		v, _ := strconv.ParseFloat(strings.TrimSuffix(s, "Gi"), 64)
		return v * 1024.0
	default:
		v, _ := strconv.ParseFloat(s, 64)
		return v / (1024.0 * 1024.0)
	}
}

// StatzTotals sums jj-server /statz counters across all running replicas.
type StatzTotals struct {
	PodCount             int   `json:"pod_count"`
	TotalCommits         int64 `json:"total_commits"`
	BlobReadsTotal       int64 `json:"blob_reads_total"`
	BlobBytesServedTotal int64 `json:"blob_bytes_served_total"`
}

// SampleStatzTotals scrapes /statz?project_id=<projectID> across every running jj-server pod.
func SampleStatzTotals(ctx context.Context, kubectlBin, kubeContext, systemNS, projectID, workDir string) (StatzTotals, error) {
	pods, err := RunningPodNames(ctx, kubectlBin, kubeContext, systemNS, "app=jj-server")
	if err != nil {
		return StatzTotals{}, err
	}
	if len(pods) == 0 {
		return StatzTotals{}, fmt.Errorf("no running jj-server pods in %q", systemNS)
	}
	totals := StatzTotals{PodCount: len(pods)}
	for _, pod := range pods {
		pf, pfErr := StartPortForward(ctx, kubectlBin, kubeContext, systemNS, "pod/"+pod, 50052, workDir)
		if pfErr != nil {
			return StatzTotals{}, pfErr
		}
		url := fmt.Sprintf("http://127.0.0.1:%d/statz", pf.LocalPort)
		if projectID != "" {
			url += "?project_id=" + projectID
		}
		reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		req, _ := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
		resp, reqErr := http.DefaultClient.Do(req)
		cancel()
		pf.Close()
		if reqErr != nil {
			return StatzTotals{}, reqErr
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return StatzTotals{}, fmt.Errorf("GET %s returned HTTP %d", url, resp.StatusCode)
		}
		var snap StatzTotals
		if json.Unmarshal(body, &snap) == nil {
			totals.TotalCommits += snap.TotalCommits
			totals.BlobReadsTotal += snap.BlobReadsTotal
			totals.BlobBytesServedTotal += snap.BlobBytesServedTotal
		}
	}
	return totals, nil
}

// FetchGraphz performs a live HTTP GET to jj-server :50052/graphz and parses
// both canonical and alias field names into GraphzSnapshot.
func FetchGraphz(ctx context.Context, adminURL, podName string) GraphzSnapshot {
	snap := GraphzSnapshot{PodName: podName}
	t0 := time.Now()
	reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	url := strings.TrimRight(adminURL, "/") + "/graphz"
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		snap.Detail = err.Error()
		return snap
	}
	resp, err := http.DefaultClient.Do(req)
	snap.LatencyMs = Round2(float64(time.Since(t0).Microseconds()) / 1000.0)
	if err != nil {
		snap.Detail = err.Error()
		return snap
	}
	defer resp.Body.Close()
	snap.HTTPStatus = resp.StatusCode
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		snap.Detail = err.Error()
		return snap
	}
	if resp.StatusCode != http.StatusOK {
		snap.Detail = fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		return snap
	}
	parsed, err := ParseGraphzJSON(body)
	if err != nil {
		snap.Detail = err.Error()
		return snap
	}
	parsed.PodName = podName
	parsed.HTTPStatus = resp.StatusCode
	parsed.LatencyMs = snap.LatencyMs
	return parsed
}

// ParseGraphzJSON decodes a live jj-server /graphz JSON response into GraphzSnapshot.
func ParseGraphzJSON(raw []byte) (GraphzSnapshot, error) {
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		return GraphzSnapshot{}, fmt.Errorf("decoding /graphz JSON: %w", err)
	}
	snap := GraphzSnapshot{
		HTTPStatus: http.StatusOK,
		RawFields:  fields,
	}
	// Flatten optional nested "counts" / "graph" / "stats" maps for flexible field extraction.
	lookup := make(map[string]any, len(fields))
	maps.Copy(lookup, fields)
	for _, nestedKey := range []string{"counts", "graph", "stats", "metrics"} {
		if sub, ok := fields[nestedKey].(map[string]any); ok {
			for k, v := range sub {
				if _, exists := lookup[k]; !exists {
					lookup[k] = v
				}
			}
		}
	}

	if b, ok := lookup["enabled"].(bool); ok {
		snap.Enabled = b
	}
	snap.GraphName = firstStringField(lookup, "graph_name", "property_graph", "graph")
	snap.StoreBackend = firstStringField(lookup, "backend", "store_backend", "datastore")
	snap.Database = firstStringField(lookup, "database", "spanner_database")
	snap.Projects = firstIntField(lookup, "projects", "project_count", "projects_count")
	snap.Repos = firstIntField(lookup, "repos", "repo_count", "repos_count")
	snap.Objects = firstIntField(lookup, "objects", "object_count")
	snap.Commits = firstIntField(lookup, "commits", "commit_count", "commits_count")
	snap.CommitParents = firstIntField(lookup, "commit_parent_edges", "commit_parents", "parent_edges", "commit_parents_count")
	snap.CommitTreeEdges = firstIntField(lookup, "commit_tree_edges")
	snap.TreeEntryEdges = firstIntField(lookup, "tree_entry_edges")
	snap.Operations = firstIntField(lookup, "operations", "operation_count", "operations_count")
	snap.OperationParentEdges = firstIntField(lookup, "operation_parent_edges")
	snap.OpHeads = firstIntField(lookup, "op_heads", "op_head_count", "op_heads_count")
	snap.Workspaces = firstIntField(lookup, "workspaces", "workspace_count", "workspaces_count")
	snap.GQLQueriesTotal = firstIntField(lookup, "gql_queries_total", "gql_query_count", "spanner_gql_queries_total")
	snap.GQLErrorsTotal = firstIntField(lookup, "gql_errors_total")
	snap.GQLP50Ms = firstFloatField(lookup, "gql_p50_ms")
	snap.GQLP95Ms = firstFloatField(lookup, "gql_p95_ms")

	if snap.GraphName == "" && snap.StoreBackend == "" && len(fields) == 0 {
		snap.Passed = false
		snap.Detail = "empty /graphz JSON payload"
		return snap, nil
	}
	if enabledVal, hasEnabled := lookup["enabled"].(bool); hasEnabled && !enabledVal {
		snap.Passed = false
		snap.Detail = fmt.Sprintf("graphz reported enabled=false (backend=%s)", snap.StoreBackend)
		return snap, nil
	}
	snap.Passed = true
	snap.Detail = fmt.Sprintf("graph=%s backend=%s projects=%d repos=%d commits=%d ops=%d workspaces=%d gql_queries=%d",
		snap.GraphName, snap.StoreBackend, snap.Projects, snap.Repos, snap.Commits, snap.Operations, snap.Workspaces, snap.GQLQueriesTotal)
	return snap, nil
}

// FetchMetaGraphz performs a live HTTP GET to jj-meta :8080/graphz.
func FetchMetaGraphz(ctx context.Context, metaHTTPURL string) MetaGraphzSnapshot {
	snap := MetaGraphzSnapshot{}
	t0 := time.Now()
	reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, strings.TrimRight(metaHTTPURL, "/")+"/graphz", nil)
	if err != nil {
		snap.Detail = err.Error()
		return snap
	}
	resp, err := http.DefaultClient.Do(req)
	snap.LatencyMs = Round2(float64(time.Since(t0).Microseconds()) / 1000.0)
	if err != nil {
		snap.Detail = err.Error()
		return snap
	}
	defer resp.Body.Close()
	snap.HTTPStatus = resp.StatusCode
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		snap.Detail = err.Error()
		return snap
	}
	if resp.StatusCode != http.StatusOK {
		snap.Detail = fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		return snap
	}
	var fields map[string]any
	if err := json.Unmarshal(body, &fields); err != nil {
		snap.Detail = err.Error()
		return snap
	}
	snap.GraphName = firstStringField(fields, "graph_name", "property_graph")
	snap.Database = firstStringField(fields, "database")
	snap.Entities = firstIntField(fields, "entities")
	snap.Contexts = firstIntField(fields, "contexts")
	snap.HasContextEdges = firstIntField(fields, "has_context_edges")
	snap.Associations = firstIntField(fields, "associations")
	snap.Passed = snap.GraphName != ""
	snap.Detail = fmt.Sprintf("graph=%s entities=%d contexts=%d associations=%d", snap.GraphName, snap.Entities, snap.Contexts, snap.Associations)
	return snap
}

func firstFloatField(m map[string]any, keys ...string) float64 {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch x := v.(type) {
		case float64:
			return Round2(x)
		case string:
			if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil {
				return Round2(f)
			}
		}
	}
	return 0
}

func firstStringField(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func firstIntField(m map[string]any, keys ...string) int64 {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch x := v.(type) {
		case float64:
			return int64(x)
		case int64:
			return x
		case string:
			if n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64); err == nil {
				return n
			}
		}
	}
	return 0
}

// K8sSandboxRequest describes one real isolated Kubernetes Pod execution.
type K8sSandboxRequest struct {
	Name                string
	Script              string
	Env                 map[string]string
	Image               string
	CPULimit            string
	MemoryLimit         string
	MountCacheSocket    bool
	CacheSocketHostPath string
	Timeout             time.Duration
	Labels              map[string]string
}

// K8sSandboxOutcome records the real execution output and timing of a sandbox Pod.
type K8sSandboxOutcome struct {
	Name             string
	ExitCode         int
	CombinedOutput   string
	BootMs           float64
	TotalMs          float64
	ClockSkewClamped bool
	PolicyVerified   bool
	PolicyDetail     string
	Err              error
}

// K8sSandboxLauncher runs real Kubernetes Pods with projected SA tokens and
// per-pod networking.k8s.io/v1 NetworkPolicies.
type K8sSandboxLauncher struct {
	KubectlBin       string
	KubeContext      string
	AgentNamespace   string
	SystemNamespace  string
	BuildNamespace   string
	ServiceAccount   string
	TokenAudience    string
	RuntimeClassName string
	NodeSelector     map[string]string
}

var reBootNS = regexp.MustCompile(`SGE2E_BOOT_NS=(\d+)`)

// Run launches a real Kubernetes Pod + NetworkPolicy, waits for completion,
// collects logs, and tears down both resources cleanly.
func (l *K8sSandboxLauncher) Run(ctx context.Context, req K8sSandboxRequest) K8sSandboxOutcome {
	out := K8sSandboxOutcome{Name: req.Name}
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	kubectlBin := l.KubectlBin
	if strings.TrimSpace(kubectlBin) == "" {
		kubectlBin = "kubectl"
	}
	npName := sandboxNetPolName(req.Name)
	defer func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanCancel()
		delPod := append(kubectlBaseArgs(l.KubeContext), "-n", l.AgentNamespace,
			"delete", "pod", req.Name, "--ignore-not-found", "--wait=false")
		_, _, _, _ = ExecCommand(cleanCtx, nil, kubectlBin, delPod...)
		delNP := append(kubectlBaseArgs(l.KubeContext), "-n", l.AgentNamespace,
			"delete", "networkpolicy", npName, "--ignore-not-found", "--wait=false")
		_, _, _, _ = ExecCommand(cleanCtx, nil, kubectlBin, delNP...)
	}()

	tLaunch := time.Now()
	launchNs := tLaunch.UnixNano()

	npObj := buildSandboxNetworkPolicy(l.AgentNamespace, req.Name, l.SystemNamespace, l.BuildNamespace)
	if err := applyJSONManifest(runCtx, kubectlBin, l.KubeContext, npObj); err != nil {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		out.Err = fmt.Errorf("applying NetworkPolicy %s: %w", npName, err)
		return out
	}
	checkArgs := append(kubectlBaseArgs(l.KubeContext), "-n", l.AgentNamespace, "get", "networkpolicy", npName, "-o", "name")
	npOut, npErr, npCode, err := ExecCommand(runCtx, nil, kubectlBin, checkArgs...)
	if err == nil && npCode == 0 && strings.Contains(npOut, npName) {
		out.PolicyVerified = true
		out.PolicyDetail = fmt.Sprintf("NetworkPolicy %s/%s active", l.AgentNamespace, npName)
	} else {
		out.PolicyDetail = fmt.Sprintf("NetworkPolicy check failed: %s", strings.TrimSpace(npErr))
	}

	wrappedScript := "printf 'SGE2E_BOOT_NS=%s\\n' \"$(date +%s%N)\" >&2\n" +
		"if [[ -z \"${JJ_SERVER_TOKEN:-}\" && -n \"${JJ_SERVER_TOKEN_FILE:-}\" && -r \"${JJ_SERVER_TOKEN_FILE}\" ]]; then\n" +
		"  export JJ_SERVER_TOKEN=\"$(tr -d '\\r\\n' < \"${JJ_SERVER_TOKEN_FILE}\")\"\n" +
		"fi\n" +
		req.Script

	envMap := map[string]string{
		"JJ_SERVER_TOKEN_FILE": "/var/run/secrets/jjserver/token",
		"ORCHESTRATOR_BACKEND": "k8s",
	}
	maps.Copy(envMap, req.Env)
	envList := make([]map[string]any, 0, len(envMap))
	for _, k := range slices.Sorted(maps.Keys(envMap)) {
		envList = append(envList, map[string]any{"name": k, "value": envMap[k]})
	}

	cpuLimit := req.CPULimit
	if cpuLimit == "" {
		cpuLimit = "1000m"
	}
	memLimit := req.MemoryLimit
	if memLimit == "" {
		memLimit = "1280Mi"
	}

	volumeMounts := []map[string]any{
		{"name": "workspace", "mountPath": "/workspace"},
		{"name": "jjserver-token", "mountPath": "/var/run/secrets/jjserver", "readOnly": true},
	}
	volumes := []map[string]any{
		{"name": "workspace", "emptyDir": map[string]any{}},
		{
			"name": "jjserver-token",
			"projected": map[string]any{
				"defaultMode": 0o440,
				"sources": []map[string]any{
					{
						"serviceAccountToken": map[string]any{
							"audience":          nonEmptyOr(l.TokenAudience, "jj-server"),
							"expirationSeconds": 3600,
							"path":              "token",
						},
					},
				},
			},
		},
	}
	if req.MountCacheSocket && l.RuntimeClassName != "gvisor" {
		hostDir := req.CacheSocketHostPath
		if hostDir == "" {
			hostDir = "/run/jj-cache"
		}
		if strings.HasSuffix(hostDir, ".sock") {
			hostDir = filepath.Dir(hostDir)
		}
		volumeMounts = append(volumeMounts, map[string]any{"name": "jj-cache-socket", "mountPath": hostDir})
		volumes = append(volumes, map[string]any{
			"name": "jj-cache-socket",
			"hostPath": map[string]any{
				"path": hostDir,
				"type": "DirectoryOrCreate",
			},
		})
	}

	labels := map[string]string{
		"app.kubernetes.io/managed-by": "spanner-graph-e2e",
		"jj-server/sandbox":            req.Name,
		"jj-server/workload":           "agents",
	}
	maps.Copy(labels, req.Labels)

	podSpec := map[string]any{
		"serviceAccountName":           nonEmptyOr(l.ServiceAccount, "jj-server-agent"),
		"automountServiceAccountToken": false,
		"enableServiceLinks":           false,
		"restartPolicy":                "Never",
		"securityContext": map[string]any{
			"runAsNonRoot":   true,
			"runAsUser":      1000,
			"runAsGroup":     1000,
			"fsGroup":        1000,
			"seccompProfile": map[string]any{"type": "RuntimeDefault"},
		},
		"containers": []map[string]any{
			{
				"name":    "guest",
				"image":   req.Image,
				"command": []string{"/usr/local/bin/entrypoint.sh", "bash", "-lc", wrappedScript},
				"env":     envList,
				"resources": map[string]any{
					"requests": map[string]string{"cpu": "250m", "memory": "256Mi"},
					"limits":   map[string]string{"cpu": cpuLimit, "memory": memLimit},
				},
				"securityContext": map[string]any{
					"allowPrivilegeEscalation": false,
					"capabilities":             map[string]any{"drop": []string{"ALL"}},
				},
				"volumeMounts": volumeMounts,
			},
		},
		"volumes": volumes,
	}
	if l.RuntimeClassName != "" {
		podSpec["runtimeClassName"] = l.RuntimeClassName
	}
	if len(l.NodeSelector) > 0 {
		podSpec["nodeSelector"] = maps.Clone(l.NodeSelector)
	}

	podObj := map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":      req.Name,
			"namespace": l.AgentNamespace,
			"labels":    labels,
		},
		"spec": podSpec,
	}

	if err := applyJSONManifest(runCtx, kubectlBin, l.KubeContext, podObj); err != nil {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		out.Err = fmt.Errorf("creating sandbox Pod %s: %w", req.Name, err)
		return out
	}

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	var phase string
	var exitCode int
	for {
		getArgs := append(kubectlBaseArgs(l.KubeContext), "-n", l.AgentNamespace, "get", "pod", req.Name, "-o", "json")
		pOut, _, pCode, pErr := ExecCommand(runCtx, nil, kubectlBin, getArgs...)
		if pErr == nil && pCode == 0 {
			var pod struct {
				Status struct {
					Phase             string `json:"phase"`
					ContainerStatuses []struct {
						State struct {
							Terminated *struct {
								ExitCode int `json:"exitCode"`
							} `json:"terminated"`
						} `json:"state"`
					} `json:"containerStatuses"`
				} `json:"status"`
			}
			if json.Unmarshal([]byte(pOut), &pod) == nil {
				phase = pod.Status.Phase
				for _, cs := range pod.Status.ContainerStatuses {
					if cs.State.Terminated != nil {
						exitCode = cs.State.Terminated.ExitCode
					}
				}
				if phase == "Succeeded" || phase == "Failed" {
					break
				}
			}
		}
		select {
		case <-runCtx.Done():
			out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
			out.Err = fmt.Errorf("sandbox Pod %s timed out (phase=%q): %w", req.Name, phase, runCtx.Err())
			return out
		case <-ticker.C:
		}
	}

	out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
	out.ExitCode = exitCode
	logArgs := append(kubectlBaseArgs(l.KubeContext), "-n", l.AgentNamespace, "logs", req.Name, "-c", "guest")
	logOut, logErr, _, _ := ExecCommand(runCtx, nil, kubectlBin, logArgs...)
	out.CombinedOutput = logOut + "\n" + logErr
	out.BootMs, out.ClockSkewClamped = computeBootMsWithSkew(launchNs, out.CombinedOutput, out.TotalMs)

	if phase != "Succeeded" || exitCode != 0 {
		out.Err = fmt.Errorf("sandbox Pod %s failed (phase=%s exit=%d)", req.Name, phase, exitCode)
	}
	return out
}

func buildSandboxNetworkPolicy(agentNS, podName, systemNS, buildNS string) map[string]any {
	egress := []map[string]any{
		{
			"to": []map[string]any{
				{"namespaceSelector": map[string]any{"matchLabels": map[string]string{"kubernetes.io/metadata.name": "kube-system"}}},
				{"ipBlock": map[string]any{"cidr": "169.254.20.10/32"}},
			},
			"ports": []map[string]any{
				{"protocol": "UDP", "port": 53},
				{"protocol": "TCP", "port": 53},
			},
		},
		{
			"to": []map[string]any{
				{"namespaceSelector": map[string]any{"matchLabels": map[string]string{"kubernetes.io/metadata.name": systemNS}}},
			},
			"ports": []map[string]any{
				{"protocol": "TCP", "port": 50051},
				{"protocol": "TCP", "port": 50053},
				{"protocol": "TCP", "port": 50056},
			},
		},
	}
	if buildNS != "" {
		egress = append(egress, map[string]any{
			"to":    []map[string]any{{"namespaceSelector": map[string]any{"matchLabels": map[string]string{"kubernetes.io/metadata.name": buildNS}}}},
			"ports": []map[string]any{{"protocol": "TCP", "port": 8980}, {"protocol": "TCP", "port": 8081}},
		})
	}
	return map[string]any{
		"apiVersion": "networking.k8s.io/v1",
		"kind":       "NetworkPolicy",
		"metadata": map[string]any{
			"name":      sandboxNetPolName(podName),
			"namespace": agentNS,
			"labels": map[string]string{
				"app.kubernetes.io/managed-by": "spanner-graph-e2e",
				"jj-server/sandbox":            podName,
			},
		},
		"spec": map[string]any{
			"podSelector": map[string]any{"matchLabels": map[string]string{"jj-server/sandbox": podName}},
			"policyTypes": []string{"Ingress", "Egress"},
			"ingress":     []any{},
			"egress":      egress,
		},
	}
}

func sandboxNetPolName(podName string) string {
	name := podName + "-egress"
	if len(name) > 63 {
		name = strings.TrimRight(podName[:56], "-") + "-egress"
	}
	return name
}

func applyJSONManifest(ctx context.Context, kubectlBin, kubeContext string, obj map[string]any) error {
	raw, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	args := append(kubectlBaseArgs(kubeContext), "apply", "-f", "-")
	cmd := exec.CommandContext(ctx, kubectlBin, args...)
	cmd.Stdin = bytes.NewReader(raw)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("kubectl apply: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func computeBootMsWithSkew(launchUnixNs int64, output string, fallbackMs float64) (float64, bool) {
	m := reBootNS.FindStringSubmatch(output)
	if len(m) != 2 {
		return fallbackMs, false
	}
	bootNs, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil || bootNs <= 0 {
		return fallbackMs, false
	}
	delta := bootNs - launchUnixNs
	if delta < 0 {
		return 0, true
	}
	return Round2(float64(delta) / 1e6), false
}

func computeBootMs(launchUnixNs int64, output string, fallbackMs float64) float64 {
	ms, _ := computeBootMsWithSkew(launchUnixNs, output, fallbackMs)
	return ms
}

func extractDelimitedJSON(raw, beginMarker, endMarker string, dst any) error {
	cleaned := strings.ReplaceAll(raw, "\r\n", "\n")
	start := strings.Index(cleaned, beginMarker)
	if start < 0 {
		return fmt.Errorf("delimiter %q not found in output", beginMarker)
	}
	rest := cleaned[start+len(beginMarker):]
	end := strings.Index(rest, endMarker)
	if end < 0 {
		return fmt.Errorf("delimiter %q not found after %q", endMarker, beginMarker)
	}
	payload := strings.TrimSpace(rest[:end])
	if err := json.Unmarshal([]byte(payload), dst); err != nil {
		return fmt.Errorf("decoding delimited JSON: %w", err)
	}
	return nil
}

func buildReadCommitPayload(repoID, commitHex string) (map[string]any, error) {
	rawBytes, err := hex.DecodeString(strings.TrimSpace(commitHex))
	if err != nil || len(rawBytes) == 0 {
		return nil, fmt.Errorf("invalid commit hex %q: %w", commitHex, err)
	}
	return map[string]any{
		"repo_id":   strings.TrimSpace(repoID),
		"commit_id": base64.StdEncoding.EncodeToString(rawBytes),
	}, nil
}

func decodeBase64OID(b64 string) string {
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64))
	if err != nil {
		return ""
	}
	return hex.EncodeToString(raw)
}

func nonEmptyOr(v, fallback string) string {
	if strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return fallback
}

func shortOID(oid string) string {
	if len(oid) > 12 {
		return oid[:12]
	}
	return oid
}

func shortTail(s string, max int) string {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) <= max {
		return trimmed
	}
	return "..." + trimmed[len(trimmed)-max:]
}
