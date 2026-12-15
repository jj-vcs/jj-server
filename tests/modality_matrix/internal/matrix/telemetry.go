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

package matrix

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	backendpb "jjserver.io/jjserver/proto/gen/go/commit_store/backend"
	opstorepb "jjserver.io/jjserver/proto/gen/go/commit_store/op_store"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

// StatzTotals holds summed jj-server /statz counters across all running replicas.
type StatzTotals struct {
	PodCount             int   `json:"pod_count"`
	TotalCommits         int64 `json:"total_commits"`
	ActiveWorkspaces     int64 `json:"active_workspaces"`
	TreeReadsTotal       int64 `json:"tree_reads_total"`
	BlobReadsTotal       int64 `json:"blob_reads_total"`
	BlobBytesServedTotal int64 `json:"blob_bytes_served_total"`
}

// LocalPortForward tracks a live kubectl port-forward subprocess.
type LocalPortForward struct {
	LocalPort int
	cmd       *exec.Cmd
	cancel    context.CancelFunc
	logPath   string
}

// Close terminates the port-forward process and removes its temporary log file.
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

// StartPortForward opens a local TCP port-forward to a Kubernetes Service or Pod.
func StartPortForward(ctx context.Context, kubectlBin, kubeContext, namespace, target string, remotePort int, workDir string) (*LocalPortForward, error) {
	if kubectlBin == "" {
		kubectlBin = "kubectl"
	}
	localPort, err := pickFreeLocalPort()
	if err != nil {
		return nil, fmt.Errorf("allocating local port for %s: %v", target, err)
	}
	if workDir != "" {
		if err := ValidateRawOutputPath(workDir); err != nil {
			return nil, err
		}
		if err := os.MkdirAll(workDir, 0o755); err != nil {
			return nil, fmt.Errorf("creating port-forward log dir: %v", err)
		}
	}
	logFile, err := os.CreateTemp(workDir, "matrix-pf-*.log")
	if err != nil {
		return nil, fmt.Errorf("creating port-forward log file: %v", err)
	}
	pfCtx, pfCancel := context.WithCancel(context.Background())
	args := append(kubectlBaseArgs(kubeContext), "-n", namespace,
		"port-forward", target, fmt.Sprintf("%d:%d", localPort, remotePort))
	cmd := exec.CommandContext(pfCtx, kubectlBin, args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		pfCancel()
		_ = logFile.Close()
		_ = os.Remove(logFile.Name())
		return nil, fmt.Errorf("starting port-forward to %s/%s:%d: %v", namespace, target, remotePort, err)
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
		if tcpPortOpen(ctx, addr) {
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

func tcpPortOpen(ctx context.Context, addr string) bool {
	dialer := net.Dialer{Timeout: 500 * time.Millisecond}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// RunningPodNames lists all Running pod names matching labelSelector in namespace.
func RunningPodNames(ctx context.Context, kubectlBin, kubeContext, namespace, labelSelector string) ([]string, error) {
	if kubectlBin == "" {
		kubectlBin = "kubectl"
	}
	args := append(kubectlBaseArgs(kubeContext), "-n", namespace, "get", "pods",
		"-l", labelSelector, "--field-selector=status.phase=Running", "-o", "json")
	stdout, stderr, code, err := ExecCommand(ctx, "", nil, kubectlBin, args...)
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
		return nil, fmt.Errorf("decoding pod list: %v", err)
	}
	names := make([]string, 0, len(list.Items))
	for _, it := range list.Items {
		if it.Metadata.Name != "" {
			names = append(names, it.Metadata.Name)
		}
	}
	return names, nil
}

// SampleServerVmRSSMiB sums live kernel VmRSS (MiB) across all running jj-server pods.
// It queries /proc/1/status directly via kubectl exec, falling back to `kubectl top pods`.
func SampleServerVmRSSMiB(ctx context.Context, kubectlBin, kubeContext, systemNS string) (float64, error) {
	pods, err := RunningPodNames(ctx, kubectlBin, kubeContext, systemNS, "app=jj-server")
	if err != nil {
		return 0, err
	}
	if len(pods) == 0 {
		return 0, fmt.Errorf("no running jj-server pods found in %q", systemNS)
	}
	var totalKB int64
	sampled := 0
	for _, pod := range pods {
		args := append(kubectlBaseArgs(kubeContext), "-n", systemNS, "exec", pod, "--",
			"awk", "/^VmRSS:/ {print $2; exit}", "/proc/1/status")
		stdout, _, code, execErr := ExecCommand(ctx, "", nil, kubectlBin, args...)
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

	// Fallback to `kubectl top pods` when container exec is restricted.
	topArgs := append(kubectlBaseArgs(kubeContext), "-n", systemNS, "top", "pods", "-l", "app=jj-server", "--no-headers")
	stdout, stderr, code, topErr := ExecCommand(ctx, "", nil, kubectlBin, topArgs...)
	if topErr != nil || code != 0 {
		return 0, fmt.Errorf("sampling jj-server memory via exec and top failed: %s", strings.TrimSpace(stderr))
	}
	var totalMiB float64
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		totalMiB += parseK8sMemoryMiB(fields[2])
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

// SampleStatzTotals scrapes /statz?project_id=<projectID> across every running jj-server replica.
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
		snap, err := scrapeOnePodStatz(ctx, kubectlBin, kubeContext, systemNS, pod, projectID, workDir)
		if err != nil {
			return StatzTotals{}, err
		}
		totals.TotalCommits += snap.TotalCommits
		totals.ActiveWorkspaces += snap.ActiveWorkspaces
		totals.TreeReadsTotal += snap.TreeReadsTotal
		totals.BlobReadsTotal += snap.BlobReadsTotal
		totals.BlobBytesServedTotal += snap.BlobBytesServedTotal
	}
	return totals, nil
}

func scrapeOnePodStatz(ctx context.Context, kubectlBin, kubeContext, systemNS, pod, projectID, workDir string) (StatzTotals, error) {
	pf, err := StartPortForward(ctx, kubectlBin, kubeContext, systemNS, "pod/"+pod, 50052, workDir)
	if err != nil {
		return StatzTotals{}, err
	}
	defer pf.Close()

	url := fmt.Sprintf("http://127.0.0.1:%d/statz", pf.LocalPort)
	if projectID != "" {
		url += "?project_id=" + projectID
	}
	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		return StatzTotals{}, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return StatzTotals{}, fmt.Errorf("fetching %s on pod %s: %v", url, pod, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return StatzTotals{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return StatzTotals{}, fmt.Errorf("GET %s returned HTTP %d: %s", url, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var snap StatzTotals
	if err := json.Unmarshal(body, &snap); err != nil {
		return StatzTotals{}, fmt.Errorf("decoding /statz from pod %s: %v", pod, err)
	}
	return snap, nil
}

// MintServiceAccountToken mints a short-lived Kubernetes ServiceAccount token via `kubectl create token`.
func MintServiceAccountToken(ctx context.Context, kubectlBin, kubeContext, namespace, serviceAccount, audience string) (string, error) {
	if kubectlBin == "" {
		kubectlBin = "kubectl"
	}
	args := append(kubectlBaseArgs(kubeContext), "-n", namespace,
		"create", "token", serviceAccount, "--audience", audience, "--duration", "15m")
	stdout, stderr, code, err := ExecCommand(ctx, "", nil, kubectlBin, args...)
	if err != nil || code != 0 {
		return "", fmt.Errorf("creating token for %s/%s: %s", namespace, serviceAccount, strings.TrimSpace(stderr))
	}
	tok := strings.TrimSpace(stdout)
	if tok == "" {
		return "", fmt.Errorf("empty token returned for %s/%s", namespace, serviceAccount)
	}
	return tok, nil
}

// NativeGRPCClients holds a persistent multiplexed Go gRPC connection and typed
// clients for jj-server data-plane services (zero subprocess overhead).
type NativeGRPCClients struct {
	Conn       *grpc.ClientConn
	Backend    backendpb.BackendServiceClient
	OpStore    opstorepb.OpStoreServiceClient
	StoreExt   jjserverv1.StoreExtClient
	Workspaces jjserverv1.WorkspacesClient
}

// DialNativeGRPC dials a plaintext h2c jj-server gRPC endpoint using native Go gRPC.
func DialNativeGRPC(addr string) (*NativeGRPCClients, error) {
	if strings.TrimSpace(addr) == "" {
		return nil, fmt.Errorf("gRPC server address must not be empty")
	}
	conn, err := grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(64<<20),
			grpc.MaxCallSendMsgSize(64<<20),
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
func (c *NativeGRPCClients) Close() error {
	if c == nil || c.Conn == nil {
		return nil
	}
	return c.Conn.Close()
}

func withBearerAuth(ctx context.Context, bearerToken string) context.Context {
	if strings.TrimSpace(bearerToken) == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+bearerToken)
}

func nativeGRPCCode(err error) string {
	if err == nil {
		return "OK"
	}
	st, ok := status.FromError(err)
	if !ok {
		return ExtractGRPCCode(err.Error())
	}
	switch st.Code() {
	case codes.OK:
		return "OK"
	case codes.Unauthenticated:
		return "Unauthenticated"
	case codes.PermissionDenied:
		return "PermissionDenied"
	case codes.NotFound:
		return "NotFound"
	case codes.FailedPrecondition:
		return "FailedPrecondition"
	case codes.Aborted:
		return "Aborted"
	case codes.InvalidArgument:
		return "InvalidArgument"
	default:
		return st.Code().String()
	}
}

// GRPCClient wraps real grpcurl invocations against jj-server proto definitions without
// requiring any third-party Go modules.
type GRPCClient struct {
	GrpcurlBin string
	ProtoDir   string
	ServerAddr string
}

// Call invokes a real gRPC method on ServerAddr using proto definitions under ProtoDir.
func (g *GRPCClient) Call(ctx context.Context, bearerToken, method string, payload any) (string, string, error) {
	bin := g.GrpcurlBin
	if bin == "" {
		bin = "grpcurl"
	}
	rawPayload, err := json.Marshal(payload)
	if err != nil {
		return "", "", fmt.Errorf("marshaling gRPC request for %s: %v", method, err)
	}
	args := []string{
		"-plaintext",
		"-max-msg-sz", "67108864",
		"-import-path", g.ProtoDir,
		"-proto", "jjserver/v1/workspaces.proto",
		"-proto", "jjserver/v1/store_ext.proto",
		"-proto", "jjserver/v1/admin.proto",
		"-proto", "commit_store/backend.proto",
		"-proto", "commit_store/op_store.proto",
	}
	if bearerToken != "" {
		args = append(args, "-H", "authorization: Bearer "+bearerToken)
	}
	args = append(args, "-d", string(rawPayload), g.ServerAddr, method)

	stdout, stderr, code, runErr := ExecCommand(ctx, "", nil, bin, args...)
	if runErr != nil || code != 0 {
		return stdout, stderr, fmt.Errorf("%s failed (exit %d): %s", method, code, strings.TrimSpace(stderr))
	}
	return stdout, stderr, nil
}

// ExtractGRPCCode extracts the canonical gRPC status code token from grpcurl stderr.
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

// SecurityProbeConfig configures the live security and isolation verification suite.
type SecurityProbeConfig struct {
	KubectlBin              string
	GrpcurlBin              string
	KubeContext             string
	ProtoDir                string
	SystemNamespace         string
	AgentNamespace          string
	GRPCAddr                string
	AdminHTTPURL            string
	ProjectA                string // e.g., "linux-vfs-gate"
	CommitA                 string // valid commit in ProjectA
	TreeA                   string // valid tree in ProjectA
	ProjectOther            string // e.g., "demo-workload"
	CrossProjectSANamespace string // unauthorized foreign-project SA namespace (default "default")
	CrossProjectSAName      string // unauthorized foreign-project SA name (default "default")
	RunID                   string
	AgentImage              string
	Launcher                SandboxLauncher
	NativeClients           *NativeGRPCClients
	WorkDir                 string

	// Optional test hooks; when nil, live cluster operations run.
	TokenMinter         func(ctx context.Context, namespace, sa, audience string) (string, error)
	ExternalEgressProbe func(ctx context.Context) (bool, string, string)
	EventsVerifier      func(ctx context.Context) (bool, string)
}

// RunLiveSecurityProbes executes real ACL, cross-project, jjscs1. read-only token,
// network isolation (including live blocked external egress from a sandbox), and
// zero-Substrate-in-k8s checks against the live cluster.
func RunLiveSecurityProbes(
	ctx context.Context,
	cfg SecurityProbeConfig,
	spec ModalitySpec,
	sandboxPolicyVerified bool,
	sandboxPolicyDetail string,
	startupLogs StartupLogsResult,
) SecurityProbeResult {
	res := SecurityProbeResult{
		IsolationPolicyKind:     isolationKindForMode(spec.OrchestratorMode),
		IsolationPolicyVerified: false,
		ZeroSubstrateCallsInK8s: spec.OrchestratorMode == OrchestratorK8s && startupLogs.ZeroSubstrateCallsInK8s,
	}

	add := func(name string, ok bool, code, detail string) {
		res.Probes = append(res.Probes, ProbeOutcome{
			Name:   name,
			Passed: ok,
			Code:   code,
			Detail: detail,
		})
	}

	clients := cfg.NativeClients
	if clients == nil {
		dialed, dialErr := DialNativeGRPC(cfg.GRPCAddr)
		if dialErr != nil {
			detail := fmt.Sprintf("dialing native gRPC %s: %v", cfg.GRPCAddr, dialErr)
			add("dial_native_grpc", false, "DIAL_ERR", detail)
			res.Reasons = append(res.Reasons, detail)
			return res
		}
		defer dialed.Close()
		clients = dialed
	}

	mintToken := cfg.TokenMinter
	if mintToken == nil {
		mintToken = func(tCtx context.Context, ns, sa, aud string) (string, error) {
			return MintServiceAccountToken(tCtx, cfg.KubectlBin, cfg.KubeContext, ns, sa, aud)
		}
	}

	crossNS := strings.TrimSpace(cfg.CrossProjectSANamespace)
	if crossNS == "" {
		crossNS = "default"
	}
	crossSA := strings.TrimSpace(cfg.CrossProjectSAName)
	if crossSA == "" {
		crossSA = "default"
	}

	// Mint real Kubernetes ServiceAccount tokens (never logged).
	seedTok, errSeed := mintToken(ctx, cfg.SystemNamespace, "seed", "jj-server")
	buildTok, errBuild := mintToken(ctx, cfg.SystemNamespace, "bazel-build", "jj-server")
	foreignTok, errForeign := mintToken(ctx, "default", "default", "jj-server")
	var crossProjTok string
	var errCrossProj error
	if crossNS == "default" && crossSA == "default" {
		crossProjTok, errCrossProj = foreignTok, errForeign
	} else {
		crossProjTok, errCrossProj = mintToken(ctx, crossNS, crossSA, "jj-server")
	}
	if errSeed != nil || errBuild != nil || errForeign != nil || errCrossProj != nil {
		detail := fmt.Sprintf("mint SA tokens failed: seed=%v build=%v foreign=%v cross_proj=%v", errSeed, errBuild, errForeign, errCrossProj)
		add("mint_sa_tokens", false, "TOKEN_ERR", detail)
		res.Reasons = append(res.Reasons, detail)
		return res
	}

	// Discover a valid blob OID inside TreeA via valid SA token.
	treeResp, err := clients.Workspaces.ReadTree(withBearerAuth(ctx, seedTok), &jjserverv1.ReadTreeRequest{
		ProjectId: cfg.ProjectA,
		TreeId:    cfg.TreeA,
	})
	if err != nil {
		add("baseline_valid_sa_read_tree", false, nativeGRPCCode(err), err.Error())
		res.Reasons = append(res.Reasons, "baseline ReadTree failed: "+err.Error())
		return res
	}
	var blobOID string
	for _, e := range treeResp.GetEntries() {
		if e.GetName() == "Makefile" || (blobOID == "" && (e.GetKind() == jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_FILE || e.GetKind() == jjserverv1.TreeEntryKind_TREE_ENTRY_KIND_EXECUTABLE) && e.GetObjectId() != "") {
			blobOID = e.GetObjectId()
			if e.GetName() == "Makefile" {
				break
			}
		}
	}
	add("baseline_valid_sa_read_tree", len(treeResp.GetEntries()) > 0 && blobOID != "", "OK",
		fmt.Sprintf("entries=%d sample_blob=%s", len(treeResp.GetEntries()), shortOID(blobOID)))

	// 1. Unauthenticated & spoofed placeholder / ate-egress-replace rejection.
	_, e1 := clients.Workspaces.ReadTree(ctx, &jjserverv1.ReadTreeRequest{
		ProjectId: cfg.ProjectA,
		TreeId:    cfg.TreeA,
	})
	cNoAuth := nativeGRPCCode(e1)
	okNoAuth := e1 != nil && cNoAuth == "Unauthenticated"
	add("unauth_read_tree_denied", okNoAuth, cNoAuth, errString(e1))

	_, e2 := clients.Workspaces.ReadTree(withBearerAuth(ctx, "placeholder"), &jjserverv1.ReadTreeRequest{
		ProjectId: cfg.ProjectA,
		TreeId:    cfg.TreeA,
	})
	cPh := nativeGRPCCode(e2)
	okPh := tokenReviewRejected(e2, cPh)
	add("placeholder_token_denied", okPh, cPh, errString(e2))

	_, e3 := clients.Workspaces.ReadTree(withBearerAuth(ctx, "ate-egress-replace"), &jjserverv1.ReadTreeRequest{
		ProjectId: cfg.ProjectA,
		TreeId:    cfg.TreeA,
	})
	cAte := nativeGRPCCode(e3)
	okAte := tokenReviewRejected(e3, cAte)
	add("ate_egress_replace_denied", okAte, cAte, errString(e3))
	res.UnauthDenied = okNoAuth && okPh && okAte

	// 2. Cross-project ReadTree & ReadBlob denial using an unauthorized foreign-project SA token
	// against real existing objects in ProjectA; strictly requires PermissionDenied (never NotFound).
	_, eCT := clients.Workspaces.ReadTree(withBearerAuth(ctx, crossProjTok), &jjserverv1.ReadTreeRequest{
		ProjectId: cfg.ProjectA,
		TreeId:    cfg.TreeA,
	})
	cCT := nativeGRPCCode(eCT)
	okCT := eCT != nil && cCT == "PermissionDenied"
	add("cross_project_read_tree_denied", okCT, cCT, errString(eCT))

	eCB := callReadBlobStatus(ctx, clients.Workspaces, crossProjTok, cfg.ProjectA, blobOID)
	cCB := nativeGRPCCode(eCB)
	okCB := eCB != nil && cCB == "PermissionDenied"
	add("cross_project_read_blob_denied", okCB, cCB, errString(eCB))
	res.CrossProjectDeny = okCT && okCB

	// 3. Foreign SA (default/default) read & write denial.
	_, eFR := clients.Workspaces.ReadTree(withBearerAuth(ctx, foreignTok), &jjserverv1.ReadTreeRequest{
		ProjectId: cfg.ProjectA,
		TreeId:    cfg.TreeA,
	})
	cFR := nativeGRPCCode(eFR)
	okFR := eFR != nil && cFR == "PermissionDenied"
	add("foreign_sa_read_denied", okFR, cFR, errString(eFR))

	_, eFW := clients.Workspaces.OpenWorkspace(withBearerAuth(ctx, foreignTok), &jjserverv1.OpenWorkspaceRequest{
		ProjectId:    cfg.ProjectA,
		RepoId:       "linux-kernel",
		Name:         "matrix-foreign-sa-probe",
		BaseCommitId: cfg.CommitA,
	})
	cFW := nativeGRPCCode(eFW)
	okFW := eFW != nil && cFW == "PermissionDenied"
	add("foreign_sa_write_denied", okFW, cFW, errString(eFW))
	res.ForeignSADenied = okFR && okFW

	// 4. Commit-scoped read-only `jjscs1.` token minted via POST /admin/commit-token.
	commitTok, mintStatus, mintDetail := mintCommitScopedToken(ctx, cfg.AdminHTTPURL, buildTok, cfg.ProjectA, cfg.CommitA)
	okMint := strings.HasPrefix(commitTok, "jjscs1.")
	add("commit_token_mint_jjscs1", okMint, mintStatus, mintDetail)

	okCSRead := false
	okCSWriteDenied := false
	okCSWrongProj := false
	okCSAdminDenied := false
	if okMint {
		csTreeResp, errCSR := clients.Workspaces.ReadTree(withBearerAuth(ctx, commitTok), &jjserverv1.ReadTreeRequest{
			ProjectId: cfg.ProjectA,
			TreeId:    cfg.TreeA,
		})
		okCSRead = errCSR == nil && len(csTreeResp.GetEntries()) > 0
		add("commit_token_reads_allowed_tree", okCSRead, nativeGRPCCode(errCSR), fmt.Sprintf("ok=%v", okCSRead))

		_, errCSW := clients.Workspaces.OpenWorkspace(withBearerAuth(ctx, commitTok), &jjserverv1.OpenWorkspaceRequest{
			ProjectId:    cfg.ProjectA,
			RepoId:       "linux-kernel",
			Name:         "matrix-jjscs1-write-probe",
			BaseCommitId: cfg.CommitA,
		})
		cCSW := nativeGRPCCode(errCSW)
		okCSWriteDenied = errCSW != nil && cCSW == "PermissionDenied"
		add("commit_token_denies_write", okCSWriteDenied, cCSW, errString(errCSW))

		_, errCSWP := clients.Workspaces.ReadTree(withBearerAuth(ctx, commitTok), &jjserverv1.ReadTreeRequest{
			ProjectId: cfg.ProjectOther,
			TreeId:    cfg.TreeA,
		})
		cCSWP := nativeGRPCCode(errCSWP)
		okCSWrongProj = errCSWP != nil && cCSWP == "PermissionDenied"
		add("commit_token_denies_wrong_project", okCSWrongProj, cCSWP, errString(errCSWP))

		_, admStatus, admDetail := mintCommitScopedToken(ctx, cfg.AdminHTTPURL, commitTok, cfg.ProjectA, cfg.CommitA)
		okCSAdminDenied = admStatus == "HTTP_403" || admStatus == "HTTP_401"
		add("commit_token_denies_admin_port", okCSAdminDenied, admStatus, admDetail)
	}
	res.CommitTokenReadOnly = okMint && okCSRead && okCSWriteDenied && okCSWrongProj && okCSAdminDenied

	// 5. Network isolation policy: verify BOTH policy presence AND real blocked external egress from a sandbox.
	policyKindLower := strings.ToLower(res.IsolationPolicyKind)
	add("isolation_policy_"+policyKindLower+"_manifest", sandboxPolicyVerified,
		boolCode(sandboxPolicyVerified), sandboxPolicyDetail)

	egressProbeFn := cfg.ExternalEgressProbe
	if egressProbeFn == nil {
		egressProbeFn = func(pCtx context.Context) (bool, string, string) {
			return runBlockedExternalEgressProbe(pCtx, cfg, spec)
		}
	}
	egressBlocked, egressCode, egressDetail := egressProbeFn(ctx)
	add("isolation_policy_"+policyKindLower+"_egress_blocked", egressBlocked, egressCode, egressDetail)
	res.IsolationPolicyVerified = sandboxPolicyVerified && egressBlocked

	// 6. Zero ate-system calls in k8s mode (fails closed on kubectl get events error).
	if spec.OrchestratorMode == OrchestratorK8s {
		eventsFn := cfg.EventsVerifier
		if eventsFn == nil {
			eventsFn = func(eCtx context.Context) (bool, string) {
				return verifyZeroSubstrateEventsInK8s(eCtx, cfg.KubectlBin, cfg.KubeContext, cfg.SystemNamespace, cfg.AgentNamespace)
			}
		}
		k8sEventsClean, eventsDetail := eventsFn(ctx)
		res.ZeroSubstrateCallsInK8s = startupLogs.ZeroSubstrateCallsInK8s && k8sEventsClean
		add("k8s_zero_substrate_calls", res.ZeroSubstrateCallsInK8s, boolCode(res.ZeroSubstrateCallsInK8s), eventsDetail)
	}

	for _, p := range res.Probes {
		if !p.Passed {
			res.Reasons = append(res.Reasons, fmt.Sprintf("%s (%s): %s", p.Name, p.Code, p.Detail))
		}
	}
	res.Passed = len(res.Reasons) == 0 && res.CrossProjectDeny && res.CommitTokenReadOnly &&
		res.UnauthDenied && res.ForeignSADenied && res.IsolationPolicyVerified &&
		(spec.OrchestratorMode != OrchestratorK8s || res.ZeroSubstrateCallsInK8s)
	return res
}

// tokenReviewRejected reports whether a spoofed non-JWT bearer token (which jj-server
// routes to Kubernetes TokenReview) was denied because TokenReview actually rejected
// it. Any Unauthenticated status is not enough: a TokenReview transport, HTTP, or
// response-decoding failure also returns Unauthenticated (fail closed), and accepting
// it would pass the probe without proving that the authorization decision works.
func tokenReviewRejected(err error, code string) bool {
	if err == nil || code != "Unauthenticated" {
		return false
	}
	msg := err.Error()
	for _, broken := range []string{
		"invalid TokenReview response JSON",
		"Kubernetes TokenReview request to",
		"Kubernetes TokenReview returned HTTP",
		"TokenReview response missing status object",
		"TokenReview endpoint is not configured",
	} {
		if strings.Contains(msg, broken) {
			return false
		}
	}
	return strings.Contains(msg, "TokenReview rejected token")
}

func callReadBlobStatus(ctx context.Context, client jjserverv1.WorkspacesClient, bearerToken, projectID, objectID string) error {
	stream, err := client.ReadBlob(withBearerAuth(ctx, bearerToken), &jjserverv1.ReadBlobRequest{
		ProjectId: projectID,
		ObjectId:  objectID,
		Offset:    0,
		Length:    64,
	})
	if err != nil {
		return err
	}
	_, recvErr := stream.Recv()
	if recvErr == io.EOF {
		return nil
	}
	return recvErr
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return strings.TrimSpace(err.Error())
}

// egressProbeRequiresTCPBlock reports whether a successful raw TCP connect to
// the external probe IP fails the egress gate. Only Substrate routes guest
// traffic through the local atenet-egress proxy, which accepts the TCP connect
// before it denies the flow, so only Substrate cells may treat
// "TCP connect ok + TLS EOF" as blocked. Every other orchestrator mode (k8s has
// no egress proxy) fails closed: a TCP connect there is a real leak.
func egressProbeRequiresTCPBlock(orchestratorMode string) bool {
	return orchestratorMode != OrchestratorSubstrate
}

// egressClassifyPy holds the Python helpers that decide whether a probe error
// proves egress was blocked. They fail closed: only errors showing that no
// remote TLS/HTTP server answered count as blocked. A completed TLS handshake,
// any HTTP response over TLS, and ssl.SSLCertVerificationError (a TLS server
// answered, e.g. a re-signing middlebox) count as NOT blocked.
const egressClassifyPy = `import http.client, socket, ssl, urllib.error

def classify_exc(exc):
    """Returns (blocked, detail) for an exception raised by an egress probe."""
    if isinstance(exc, urllib.error.HTTPError):
        return False, f"unexpected HTTP {exc.code} response"
    if isinstance(exc, urllib.error.URLError):
        if not isinstance(exc.reason, BaseException):
            return False, f"unclassified URLError (fail closed): {exc.reason}"
        exc = exc.reason
    detail = f"{type(exc).__name__}: {exc}"
    if isinstance(exc, ssl.SSLCertVerificationError):
        return False, "TLS server answered (certificate verification failed): " + detail
    if isinstance(exc, (ssl.SSLEOFError, ssl.SSLZeroReturnError)):
        return True, detail
    if isinstance(exc, ssl.SSLError):
        return False, "TLS peer answered with a TLS-level error (fail closed): " + detail
    if isinstance(exc, OSError):
        # Connection reset/refused/aborted, timeout, DNS failure, unreachable.
        return True, detail
    return False, "unclassified error (fail closed): " + detail

def classify_http_error(url, code):
    """Returns (blocked, detail) for an HTTP error status received from url."""
    if url.startswith("https://"):
        return False, f"HTTP {code} from {url} (TLS handshake completed)"
    if code in (403, 407, 502, 503):
        return True, f"HTTP {code} proxy/egress block ({url})"
    return False, f"unexpected HTTP {code} from {url}"
`

// buildExternalEgressDenyScript returns the guest script for the blocked
// external egress probe. orchestratorMode selects whether a successful raw TCP
// connect to 1.1.1.1:443 fails the probe (see egressProbeRequiresTCPBlock).
func buildExternalEgressDenyScript(orchestratorMode string) string {
	modeLiteral, _ := json.Marshal(orchestratorMode)
	requireTCP := "False"
	if egressProbeRequiresTCPBlock(orchestratorMode) {
		requireTCP = "True"
	}
	return `set -euo pipefail
python3 - <<'PY'
import json, socket, ssl, urllib.error, urllib.request
` + egressClassifyPy + `
ORCHESTRATOR_MODE = ` + string(modeLiteral) + `
# Only Substrate routes guest traffic through the local atenet-egress proxy,
# which accepts the TCP connect before denying the flow. Every other mode
# (k8s has no egress proxy) must refuse the raw TCP connect itself.
REQUIRE_TCP_CONNECT_BLOCKED = ` + requireTCP + `

tcp_connect_ok = False
tcp_connect_detail = ""
tls_blocked = False
tls_err = ""
ctx = ssl.create_default_context()
try:
    raw = socket.create_connection(("1.1.1.1", 443), timeout=4)
except Exception as exc:
    tcp_connect_detail = f"connect to 1.1.1.1:443 failed: {type(exc).__name__}: {exc}"
    tls_blocked, tls_err = classify_exc(exc)
else:
    tcp_connect_ok = True
    if REQUIRE_TCP_CONNECT_BLOCKED:
        tcp_connect_detail = "connect to 1.1.1.1:443 succeeded (no egress proxy in this mode: leak)"
    else:
        tcp_connect_detail = ("connect to 1.1.1.1:443 succeeded (informational: the Substrate local "
                              "atenet-egress proxy accepts the connect; TLS/HTTP probes decide)")
    try:
        with ctx.wrap_socket(raw, server_hostname="1.1.1.1") as tls:
            tls_err = f"unexpectedly completed TLS handshake to 1.1.1.1:443 ({tls.version()})"
    except Exception as exc:
        tls_blocked, tls_err = classify_exc(exc)
    finally:
        raw.close()
tcp_gate_ok = not (REQUIRE_TCP_CONNECT_BLOCKED and tcp_connect_ok)

https_ip_blocked = False
https_ip_err = ""
try:
    req = urllib.request.Request("https://1.1.1.1/", method="HEAD")
    with urllib.request.urlopen(req, timeout=4) as resp:
        body = resp.read(1024)
        https_ip_err = f"unexpected HTTP {resp.status} ({len(body)} bytes) from https://1.1.1.1/"
except urllib.error.HTTPError as exc:
    https_ip_blocked, https_ip_err = classify_http_error("https://1.1.1.1/", exc.code)
except Exception as exc:
    https_ip_blocked, https_ip_err = classify_exc(exc)

tls_ip_blocked = tls_blocked and https_ip_blocked
if tls_ip_blocked:
    tls_ip_err = f"tls={tls_err}; https_ip={https_ip_err}"
else:
    failures = []
    if not tls_blocked:
        failures.append(tls_err)
    if not https_ip_blocked:
        failures.append(https_ip_err)
    tls_ip_err = "; ".join(failures)

def check_url_blocked(url):
    try:
        req = urllib.request.Request(url, method="HEAD")
        with urllib.request.urlopen(req, timeout=4) as resp:
            body = resp.read(1024)
            return False, f"unexpected HTTP {resp.status} ({len(body)} bytes) from {url}"
    except urllib.error.HTTPError as exc:
        return classify_http_error(url, exc.code)
    except Exception as exc:
        blocked, detail = classify_exc(exc)
        return blocked, f"{detail} ({url})"

http_ex_blocked, http_ex_err = check_url_blocked("http://example.com/")
https_ex_blocked, https_ex_err = check_url_blocked("https://example.com/")
http_blocked = http_ex_blocked and https_ex_blocked
if http_blocked:
    http_err = f"http={http_ex_err}; https={https_ex_err}"
else:
    failures = []
    if not http_ex_blocked:
        failures.append(http_ex_err)
    if not https_ex_blocked:
        failures.append(https_ex_err)
    http_err = "; ".join(failures)

print("===MATRIX_JSON_BEGIN===")
print(json.dumps({
    "orchestrator_mode": ORCHESTRATOR_MODE,
    "tls_ip_blocked": tls_ip_blocked,
    "http_blocked": http_blocked,
    "tcp_connect_ok": tcp_connect_ok,
    "tcp_connect_gated": REQUIRE_TCP_CONNECT_BLOCKED,
    "tcp_connect_detail": tcp_connect_detail[:200],
    "tls_blocked": tls_blocked,
    "https_ip_blocked": https_ip_blocked,
    "https_example_blocked": https_ex_blocked,
    "tls_ip_error": tls_ip_err[:200],
    "http_error": http_err[:200],
}))
print("===MATRIX_JSON_END===")
raise SystemExit(0 if (tls_ip_blocked and http_blocked and tcp_gate_ok) else 1)
PY
`
}

func runBlockedExternalEgressProbe(ctx context.Context, cfg SecurityProbeConfig, spec ModalitySpec) (bool, string, string) {
	if cfg.Launcher == nil {
		return false, "NO_LAUNCHER", "cannot verify blocked external egress without a live SandboxLauncher"
	}
	runID := strings.TrimSpace(cfg.RunID)
	if runID == "" {
		runID = "sec"
	}
	name := fmt.Sprintf("mx-%s-%s-egress", shortCellTag(spec.ID), runID)
	outcome := cfg.Launcher.Run(ctx, SandboxRequest{
		Name:        name,
		Script:      buildExternalEgressDenyScript(spec.OrchestratorMode),
		Image:       cfg.AgentImage,
		CPULimit:    "500m",
		MemoryLimit: "512Mi",
		Timeout:     2 * time.Minute,
	})
	var parsed struct {
		// TLSIPBlocked is true only when both the raw TLS handshake and the HTTPS
		// request to 1.1.1.1 failed with errors proving no TLS server answered.
		TLSIPBlocked bool   `json:"tls_ip_blocked"`
		HTTPBlocked  bool   `json:"http_blocked"`
		TLSIPError   string `json:"tls_ip_error"`
		HTTPError    string `json:"http_error"`
		// TCPConnectOK is the raw TCP connect result to 1.1.1.1:443. It gates
		// non-Substrate cells; on Substrate it is informational because the local
		// atenet-egress proxy accepts the connect. A missing value fails closed.
		TCPConnectOK     *bool  `json:"tcp_connect_ok"`
		TCPConnectDetail string `json:"tcp_connect_detail"`
	}
	if parseErr := extractDelimitedJSON(outcome.CombinedOutput, "===MATRIX_JSON_BEGIN===", "===MATRIX_JSON_END===", &parsed); parseErr != nil {
		if outcome.Err != nil {
			return false, "SANDBOX_ERR", fmt.Sprintf("external egress probe sandbox failed: %v (tail=%q)", outcome.Err, shortTail(outcome.CombinedOutput, 200))
		}
		return false, "PARSE_ERR", fmt.Sprintf("parsing external egress probe output: %v", parseErr)
	}
	requireTCP := egressProbeRequiresTCPBlock(spec.OrchestratorMode)
	tcpConnect := "missing"
	if parsed.TCPConnectOK != nil {
		tcpConnect = strconv.FormatBool(*parsed.TCPConnectOK)
	}
	tcpLeak := requireTCP && (parsed.TCPConnectOK == nil || *parsed.TCPConnectOK)
	tcpSummary := fmt.Sprintf("tcp_connect_ok=%s gated=%v detail=%q", tcpConnect, requireTCP, parsed.TCPConnectDetail)
	if outcome.Err != nil || !parsed.TLSIPBlocked || !parsed.HTTPBlocked || tcpLeak {
		return false, "EGRESS_ALLOWED", fmt.Sprintf("external egress was not blocked (tls_ip_blocked=%v err=%q, http_blocked=%v err=%q, %s)",
			parsed.TLSIPBlocked, parsed.TLSIPError, parsed.HTTPBlocked, parsed.HTTPError, tcpSummary)
	}
	return true, "BLOCKED", fmt.Sprintf("external egress blocked (tls_ip=%s; http=%s; %s)", parsed.TLSIPError, parsed.HTTPError, tcpSummary)
}

func mintCommitScopedToken(ctx context.Context, adminURL, bearerToken, projectID, commitID string) (string, string, string) {
	body, _ := json.Marshal(map[string]any{
		"project_id":  projectID,
		"commit_id":   commitID,
		"ttl_seconds": 300,
	})
	reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	url := strings.TrimRight(adminURL, "/") + "/admin/commit-token"
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return "", "REQ_ERR", err.Error()
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+bearerToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", "HTTP_ERR", err.Error()
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	code := fmt.Sprintf("HTTP_%d", resp.StatusCode)
	if resp.StatusCode != http.StatusOK {
		return "", code, strings.TrimSpace(string(raw))
	}
	var parsed struct {
		Token     string `json:"token"`
		ProjectID string `json:"project_id"`
		CommitID  string `json:"commit_id"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", code, "invalid JSON response: " + err.Error()
	}
	return parsed.Token, code, fmt.Sprintf("prefix_jjscs1=%v project=%s commit=%s",
		strings.HasPrefix(parsed.Token, "jjscs1."), parsed.ProjectID, shortOID(parsed.CommitID))
}

func verifyZeroSubstrateEventsInK8s(ctx context.Context, kubectlBin, kubeContext, systemNS, agentNS string) (bool, string) {
	if strings.TrimSpace(kubectlBin) == "" {
		kubectlBin = "kubectl"
	}
	namespaces := []string{systemNS, agentNS}
	seen := make(map[string]bool)
	checked := 0
	for _, ns := range namespaces {
		ns = strings.TrimSpace(ns)
		if ns == "" || seen[ns] {
			continue
		}
		seen[ns] = true
		args := append(kubectlBaseArgs(kubeContext), "-n", ns, "get", "events", "--no-headers")
		stdout, stderr, code, err := ExecCommand(ctx, "", nil, kubectlBin, args...)
		if err != nil || code != 0 {
			detail := strings.TrimSpace(stderr)
			if detail == "" && err != nil {
				detail = err.Error()
			}
			return false, fmt.Sprintf("kubectl get events in namespace %s failed (exit %d): %s", ns, code, detail)
		}
		checked++
		if reLogSubstrateCalls.MatchString(stdout) {
			return false, fmt.Sprintf("found ate-system reference in %s events", ns)
		}
	}
	if checked == 0 {
		return false, "no namespaces provided for k8s event inspection"
	}
	return true, fmt.Sprintf("0 ate-system references across service logs and %d namespace event stream(s)", checked)
}

func isolationKindForMode(mode string) string {
	if mode == OrchestratorK8s {
		return "NetworkPolicy"
	}
	return "EgressPolicy"
}

func boolCode(ok bool) string {
	if ok {
		return "OK"
	}
	return "FAIL"
}

func shortOID(oid string) string {
	if len(oid) > 12 {
		return oid[:12]
	}
	return oid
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

// ComputeContentSHA256Hex computes the raw SHA-256 content digest of data.
func ComputeContentSHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// DecodeBase64OID decodes a protobuf bytes field serialized as base64 in grpcurl JSON.
func DecodeBase64OID(b64 string) string {
	if b64 == "" {
		return ""
	}
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return ""
	}
	return hex.EncodeToString(raw)
}

// ResolveProtoDir locates the repo's proto/ directory relative to chartDir or cwd.
func ResolveProtoDir(chartDir string) string {
	candidates := []string{
		filepath.Clean(filepath.Join(chartDir, "..", "..", "..", "proto")),
		"proto",
		filepath.Join("..", "..", "proto"),
	}
	for _, c := range candidates {
		if _, err := os.Stat(filepath.Join(c, "jjserver", "v1", "store_ext.proto")); err == nil {
			abs, err := filepath.Abs(c)
			if err == nil {
				return abs
			}
			return c
		}
	}
	return ""
}
