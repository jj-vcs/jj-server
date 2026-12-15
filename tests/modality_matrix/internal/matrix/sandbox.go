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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	substratev1 "jjserver.io/jjserver/tests/modality_matrix/internal/wireproto/substrate/v1"
)

// SandboxRequest describes one real isolated agent sandbox invocation.
type SandboxRequest struct {
	Name                string
	Script              string
	Env                 map[string]string
	Image               string
	CPULimit            string
	MemoryLimit         string
	MemoryBytes         int64
	CPUMillicores       int64
	MountCacheSocket    bool
	CacheSocketHostPath string
	Timeout             time.Duration
	Labels              map[string]string
}

// SandboxOutcome holds the real execution output, timing, and isolation policy verification.
type SandboxOutcome struct {
	Name             string
	ExitCode         int
	CombinedOutput   string
	BootMs           float64
	ResumeOnlyMs     float64
	ResumeToExecMs   float64
	TotalMs          float64
	ClockSkewClamped bool
	PolicyKind       string
	PolicyVerified   bool
	PolicyDetail     string
	Err              error
}

// SandboxLauncher launches real sandboxes against either native Kubernetes or Agent Substrate.
type SandboxLauncher interface {
	Mode() string
	Prepare(ctx context.Context) error
	Run(ctx context.Context, req SandboxRequest) SandboxOutcome
	Close() error
}

// K8sLauncherConfig configures real Kubernetes Pod + NetworkPolicy sandbox execution.
type K8sLauncherConfig struct {
	KubectlBin       string
	KubeContext      string
	AgentNamespace   string
	SystemNamespace  string
	BuildNamespace   string
	ServiceAccount   string
	TokenAudience    string
	RuntimeClassName string
	NodeSelector     map[string]string
	WorkDir          string
}

// K8sLauncher runs real Kubernetes Pods with projected ServiceAccount tokens and
// per-sandbox networking.k8s.io/v1 NetworkPolicies (zero Substrate calls).
type K8sLauncher struct {
	cfg K8sLauncherConfig
}

// NewK8sLauncher creates a real Kubernetes sandbox launcher.
func NewK8sLauncher(cfg K8sLauncherConfig) (*K8sLauncher, error) {
	if strings.TrimSpace(cfg.AgentNamespace) == "" {
		cfg.AgentNamespace = "jj-server-agents"
	}
	if strings.TrimSpace(cfg.SystemNamespace) == "" {
		cfg.SystemNamespace = "jj-server-system"
	}
	if strings.TrimSpace(cfg.BuildNamespace) == "" {
		cfg.BuildNamespace = "jj-server-build"
	}
	if strings.TrimSpace(cfg.ServiceAccount) == "" {
		cfg.ServiceAccount = "jj-server-agent"
	}
	if strings.TrimSpace(cfg.TokenAudience) == "" {
		cfg.TokenAudience = "jj-server"
	}
	if strings.TrimSpace(cfg.KubectlBin) == "" {
		cfg.KubectlBin = "kubectl"
	}
	if cfg.WorkDir != "" {
		if err := ValidateRawOutputPath(cfg.WorkDir); err != nil {
			return nil, err
		}
	}
	return &K8sLauncher{cfg: cfg}, nil
}

// Mode returns "k8s".
func (l *K8sLauncher) Mode() string { return OrchestratorK8s }

// Prepare verifies namespace and ServiceAccount accessibility on the live cluster.
func (l *K8sLauncher) Prepare(ctx context.Context) error {
	args := append(kubectlBaseArgs(l.cfg.KubeContext), "get", "namespace", l.cfg.AgentNamespace)
	_, stderr, code, err := ExecCommand(ctx, "", nil, l.cfg.KubectlBin, args...)
	if err != nil || code != 0 {
		return fmt.Errorf("k8s namespace %q unavailable: %s", l.cfg.AgentNamespace, strings.TrimSpace(stderr))
	}
	if l.cfg.WorkDir != "" {
		if err := os.MkdirAll(l.cfg.WorkDir, 0o755); err != nil {
			return fmt.Errorf("creating k8s work dir %q: %v", l.cfg.WorkDir, err)
		}
	}
	return nil
}

// Close satisfies SandboxLauncher.
func (l *K8sLauncher) Close() error { return nil }

// BuildK8sNetworkPolicy builds the strict networking.k8s.io/v1 NetworkPolicy isolating a sandbox Pod.
func BuildK8sNetworkPolicy(agentNS, podName, systemNS, buildNS string) map[string]any {
	npName := k8sNetworkPolicyName(podName)
	egress := []map[string]any{
		{
			"to": []map[string]any{
				{
					"namespaceSelector": map[string]any{
						"matchLabels": map[string]string{"kubernetes.io/metadata.name": "kube-system"},
					},
				},
				{
					"ipBlock": map[string]any{"cidr": "169.254.20.10/32"},
				},
			},
			"ports": []map[string]any{
				{"protocol": "UDP", "port": 53},
				{"protocol": "TCP", "port": 53},
			},
		},
		{
			"to": []map[string]any{
				{
					"namespaceSelector": map[string]any{
						"matchLabels": map[string]string{"kubernetes.io/metadata.name": systemNS},
					},
				},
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
			"to": []map[string]any{
				{
					"namespaceSelector": map[string]any{
						"matchLabels": map[string]string{"kubernetes.io/metadata.name": buildNS},
					},
				},
			},
			"ports": []map[string]any{
				{"protocol": "TCP", "port": 8980},
				{"protocol": "TCP", "port": 8081},
			},
		})
	}
	return map[string]any{
		"apiVersion": "networking.k8s.io/v1",
		"kind":       "NetworkPolicy",
		"metadata": map[string]any{
			"name":      npName,
			"namespace": agentNS,
			"labels": map[string]string{
				"app.kubernetes.io/managed-by": "modality-matrix",
				"jj-server/sandbox":            podName,
			},
		},
		"spec": map[string]any{
			"podSelector": map[string]any{
				"matchLabels": map[string]string{"jj-server/sandbox": podName},
			},
			"policyTypes": []string{"Ingress", "Egress"},
			"ingress":     []any{},
			"egress":      egress,
		},
	}
}

func k8sNetworkPolicyName(podName string) string {
	name := podName + "-egress"
	if len(name) > 63 {
		name = strings.TrimRight(podName[:56], "-") + "-egress"
	}
	return name
}

// Run launches a real Kubernetes Pod + NetworkPolicy, waits for completion, captures logs
// and boot timing, and deletes both the Pod and NetworkPolicy before returning.
func (l *K8sLauncher) Run(ctx context.Context, req SandboxRequest) SandboxOutcome {
	out := SandboxOutcome{
		Name:       req.Name,
		PolicyKind: "NetworkPolicy",
	}
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	npName := k8sNetworkPolicyName(req.Name)
	defer func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanCancel()
		delPod := append(kubectlBaseArgs(l.cfg.KubeContext), "-n", l.cfg.AgentNamespace,
			"delete", "pod", req.Name, "--ignore-not-found", "--wait=false")
		_, _, _, _ = ExecCommand(cleanCtx, "", nil, l.cfg.KubectlBin, delPod...)
		delNP := append(kubectlBaseArgs(l.cfg.KubeContext), "-n", l.cfg.AgentNamespace,
			"delete", "networkpolicy", npName, "--ignore-not-found", "--wait=false")
		_, _, _, _ = ExecCommand(cleanCtx, "", nil, l.cfg.KubectlBin, delNP...)
	}()

	// Start end-to-end launch clock before NetworkPolicy and Pod creation so K8s
	// and Substrate cold-boot measurements cover the exact same lifecycle.
	tLaunch := time.Now()
	launchUnixNs := tLaunch.UnixNano()

	// 1. Install and verify strict networking.k8s.io/v1 NetworkPolicy before Pod creation.
	npObj := BuildK8sNetworkPolicy(l.cfg.AgentNamespace, req.Name, l.cfg.SystemNamespace, l.cfg.BuildNamespace)
	if err := l.applyJSONObject(runCtx, npObj); err != nil {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		out.Err = fmt.Errorf("applying NetworkPolicy %s: %v", npName, err)
		return out
	}
	checkNP := append(kubectlBaseArgs(l.cfg.KubeContext), "-n", l.cfg.AgentNamespace, "get", "networkpolicy", npName, "-o", "name")
	npStdout, npStderr, npCode, npErr := ExecCommand(runCtx, "", nil, l.cfg.KubectlBin, checkNP...)
	if npErr == nil && npCode == 0 && strings.Contains(npStdout, npName) {
		out.PolicyVerified = true
		out.PolicyDetail = fmt.Sprintf("NetworkPolicy %s/%s active", l.cfg.AgentNamespace, npName)
	} else {
		out.PolicyDetail = fmt.Sprintf("NetworkPolicy verification failed: %s", strings.TrimSpace(npStderr))
	}

	// 2. Build and create the real Pod manifest.
	wrappedScript := "printf 'MATRIX_BOOT_NS=%s\\n' \"$(date +%s%N)\" >&2\n" +
		"if [[ -z \"${JJ_SERVER_TOKEN:-}\" && -n \"${JJ_SERVER_TOKEN_FILE:-}\" && -r \"${JJ_SERVER_TOKEN_FILE}\" ]]; then\n" +
		"  export JJ_SERVER_TOKEN=\"$(tr -d '\\r\\n' < \"${JJ_SERVER_TOKEN_FILE}\")\"\n" +
		"fi\n" +
		req.Script
	envMap := map[string]string{
		"JJ_SERVER_TOKEN_FILE": "/var/run/secrets/jjserver/token",
		"ORCHESTRATOR_BACKEND": OrchestratorK8s,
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
							"audience":          l.cfg.TokenAudience,
							"expirationSeconds": 3600,
							"path":              "token",
						},
					},
				},
			},
		},
	}
	if req.MountCacheSocket && l.cfg.RuntimeClassName != "gvisor" {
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
		"app.kubernetes.io/managed-by": "modality-matrix",
		"jj-server/sandbox":            req.Name,
		"jj-server/workload":           "agents",
	}
	maps.Copy(labels, req.Labels)

	podSpec := map[string]any{
		"serviceAccountName":           l.cfg.ServiceAccount,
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
	if l.cfg.RuntimeClassName != "" {
		podSpec["runtimeClassName"] = l.cfg.RuntimeClassName
		if l.cfg.RuntimeClassName == "gvisor" {
			podSpec["tolerations"] = []map[string]any{
				{
					"key":      "sandbox.gke.io/runtime",
					"operator": "Equal",
					"value":    "gvisor",
					"effect":   "NoSchedule",
				},
			}
		}
	}
	if len(l.cfg.NodeSelector) > 0 {
		podSpec["nodeSelector"] = maps.Clone(l.cfg.NodeSelector)
	}

	podObj := map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":      req.Name,
			"namespace": l.cfg.AgentNamespace,
			"labels":    labels,
		},
		"spec": podSpec,
	}

	if err := l.applyJSONObject(runCtx, podObj); err != nil {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		out.Err = fmt.Errorf("creating k8s Pod %s: %v", req.Name, err)
		return out
	}

	// 3. Poll real Pod status until terminal (Succeeded / Failed).
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	var phase string
	var exitCode int
	for {
		getArgs := append(kubectlBaseArgs(l.cfg.KubeContext), "-n", l.cfg.AgentNamespace, "get", "pod", req.Name, "-o", "json")
		pOut, _, pCode, pErr := ExecCommand(runCtx, "", nil, l.cfg.KubectlBin, getArgs...)
		if pErr == nil && pCode == 0 {
			var pod struct {
				Status struct {
					Phase             string `json:"phase"`
					ContainerStatuses []struct {
						Name  string `json:"name"`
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
			out.Err = fmt.Errorf("k8s Pod %s timed out (last phase=%q): %v", req.Name, phase, runCtx.Err())
			return out
		case <-ticker.C:
		}
	}

	out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
	out.ExitCode = exitCode

	logArgs := append(kubectlBaseArgs(l.cfg.KubeContext), "-n", l.cfg.AgentNamespace, "logs", req.Name, "-c", "guest")
	logStdout, logStderr, _, _ := ExecCommand(runCtx, "", nil, l.cfg.KubectlBin, logArgs...)
	out.CombinedOutput = logStdout + "\n" + logStderr
	out.BootMs, out.ClockSkewClamped = computeBootMsWithSkew(launchUnixNs, out.CombinedOutput, out.TotalMs)

	if phase != "Succeeded" || exitCode != 0 {
		out.Err = fmt.Errorf("k8s Pod %s failed (phase=%s exit=%d)", req.Name, phase, exitCode)
	}
	return out
}

func (l *K8sLauncher) applyJSONObject(ctx context.Context, obj map[string]any) error {
	raw, err := json.Marshal(obj)
	if err != nil {
		return fmt.Errorf("marshaling manifest: %v", err)
	}
	args := append(kubectlBaseArgs(l.cfg.KubeContext), "apply", "-f", "-")
	cmd := exec.CommandContext(ctx, l.cfg.KubectlBin, args...)
	cmd.Stdin = strings.NewReader(string(raw))
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("kubectl apply: %v: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// DefaultDemoAgentdPort is the in-actor demo-agentd HTTP port exposed over atenet-router.
const DefaultDemoAgentdPort = 8090

// DemoAgentdRunRequest matches the POST /run payload of demo-harness demo-agentd (:8090).
type DemoAgentdRunRequest struct {
	TaskID     string            `json:"task_id"`
	Commands   []string          `json:"commands"`
	Env        map[string]string `json:"env,omitempty"`
	Workdir    string            `json:"workdir,omitempty"`
	TimeoutSec int               `json:"timeout_sec,omitempty"`
	Sync       bool              `json:"sync,omitempty"`
}

// DemoAgentdTaskStatus holds parsed status fields from demo-agentd GET /status and POST /run JSON.
type DemoAgentdTaskStatus struct {
	TaskID          string `json:"task_id"`
	State           string `json:"state"`
	ExitCode        int    `json:"exit_code"`
	Output          string `json:"output"`
	OutputTruncated bool   `json:"output_truncated"`
	Error           string `json:"error"`
	StartedAt       string `json:"started_at"`
	FinishedAt      string `json:"finished_at"`
}

// IsTerminal reports whether the demo-agentd task has reached a terminal state.
func (s DemoAgentdTaskStatus) IsTerminal() bool {
	switch strings.ToUpper(strings.TrimSpace(s.State)) {
	case "COMPLETED", "FAILED", "CANCELLED":
		return true
	default:
		return false
	}
}

// Succeeded reports whether the demo-agentd task completed cleanly with exit code 0.
func (s DemoAgentdTaskStatus) Succeeded() bool {
	return strings.EqualFold(strings.TrimSpace(s.State), "COMPLETED") && s.ExitCode == 0
}

// ParseDemoAgentdStatusJSON parses a demo-agentd JSON status payload.
func ParseDemoAgentdStatusJSON(raw []byte) (DemoAgentdTaskStatus, error) {
	var st DemoAgentdTaskStatus
	if err := json.Unmarshal(raw, &st); err != nil {
		return DemoAgentdTaskStatus{}, err
	}
	return st, nil
}

// SubstrateLauncherConfig configures direct Agent Substrate Actor + demo-agentd execution.
type SubstrateLauncherConfig struct {
	KubectlBin        string
	KubectlAteBin     string
	KubeContext       string
	AgentAtespace     string
	SystemNamespace   string
	BuildNamespace    string
	TemplateName      string
	AgentImage        string
	DemoAgentdPort    int
	DemoAgentdBaseURL string // optional direct HTTP override for offline tests
	CPUMillicores     int64
	MemoryBytes       int64
	WorkDir           string
	// ControlPlaneClient selects how the launcher talks to Substrate:
	// ControlPlaneGRPC (default) keeps one gRPC Control client and one
	// atenet-router tunnel for the cell; ControlPlaneKubectlAte runs one
	// kubectl-ate process per operation (the reval_20261206_v2 path).
	ControlPlaneClient string
	// PrepullActors, when > 0, launches that many concurrent warmup actors in
	// Prepare after the prime actor so atelet pulls the image on more worker
	// nodes before the measured wave. The time is reported as image_prepull_ms
	// with the nodes reached; 0 (default) leaves first-on-node pulls inside the
	// measured cold boot.
	PrepullActors int
}

// SubstrateLauncher runs real Agent Substrate Actors (`ActorTemplate` + create
// actor + per-actor `EgressPolicy` with ES256 `actorJwt` injection + resume)
// and reaches in-actor `demo-agentd` `:8090` through `atenet-router`, either over a
// long-lived gRPC Control client and shared router tunnel (ControlPlaneGRPC)
// or through kubectl-ate processes (ControlPlaneKubectlAte).
type SubstrateLauncher struct {
	cfg SubstrateLauncherConfig
	mu  sync.Mutex
	// cp, ctl and agentHTTP are set in Prepare for ControlPlaneGRPC (tests may
	// inject ctl and agentHTTP directly).
	cp        *substrateControlPlane
	ctl       substratev1.ControlClient
	agentHTTP *http.Client
	// controlPlaneSetupMs is the one-time gRPC/router setup time in Prepare.
	controlPlaneSetupMs float64
	// imagePrepullMs is the PrepullActors wave create→all RUNNING time.
	imagePrepullMs     float64
	imagePrepullNodes  []string
	imagePrepullActors int
	// templatePrimeMs is the prime actor create→RUNNING time (create, egress
	// policy, resume, wait RUNNING). It excludes teardown and does not prove that
	// a golden snapshot was produced.
	templatePrimeMs float64
	// templatePrimeDeleteMs is the synchronous prime actor delete time, reported
	// separately from templatePrimeMs.
	templatePrimeDeleteMs float64
}

// NewSubstrateLauncher creates a direct Agent Substrate sandbox launcher.
func NewSubstrateLauncher(cfg SubstrateLauncherConfig) (*SubstrateLauncher, error) {
	if strings.TrimSpace(cfg.KubectlBin) == "" {
		cfg.KubectlBin = "kubectl"
	}
	if strings.TrimSpace(cfg.KubectlAteBin) == "" {
		cfg.KubectlAteBin = "kubectl-ate"
	}
	if strings.TrimSpace(cfg.AgentAtespace) == "" {
		cfg.AgentAtespace = "jj-server-agents"
	}
	if strings.TrimSpace(cfg.SystemNamespace) == "" {
		cfg.SystemNamespace = "jj-server-system"
	}
	if strings.TrimSpace(cfg.BuildNamespace) == "" {
		cfg.BuildNamespace = "jj-server-build"
	}
	if cfg.DemoAgentdPort <= 0 {
		cfg.DemoAgentdPort = DefaultDemoAgentdPort
	}
	if cfg.CPUMillicores <= 0 {
		cfg.CPUMillicores = 1000
	}
	if cfg.MemoryBytes < 536870912 {
		cfg.MemoryBytes = 1280 * 1024 * 1024
	}
	if cfg.WorkDir != "" {
		if err := ValidateRawOutputPath(cfg.WorkDir); err != nil {
			return nil, err
		}
	}
	switch strings.TrimSpace(cfg.ControlPlaneClient) {
	case "", ControlPlaneGRPC:
		cfg.ControlPlaneClient = ControlPlaneGRPC
	case ControlPlaneKubectlAte:
		cfg.ControlPlaneClient = ControlPlaneKubectlAte
	default:
		return nil, fmt.Errorf("unknown substrate control plane client %q (want %q or %q)", cfg.ControlPlaneClient, ControlPlaneGRPC, ControlPlaneKubectlAte)
	}
	if cfg.PrepullActors < 0 {
		return nil, fmt.Errorf("PrepullActors must be >= 0, got %d", cfg.PrepullActors)
	}
	return &SubstrateLauncher{cfg: cfg}, nil
}

// Mode returns "substrate".
func (l *SubstrateLauncher) Mode() string { return OrchestratorSubstrate }

// Prepare ensures the work directory exists, reconciles the real Substrate
// ActorTemplate (running demo-agentd on port 8090) via kubectl-ate, and runs one
// warmup (prime) actor through create→RUNNING→delete, recording the prime actor
// create→RUNNING time as template_prime_ms. Nothing here verifies that the
// warmup produced a golden snapshot.
func (l *SubstrateLauncher) Prepare(ctx context.Context) error {
	if l.cfg.WorkDir != "" {
		if err := os.MkdirAll(l.cfg.WorkDir, 0o755); err != nil {
			return fmt.Errorf("creating substrate work dir %q: %v", l.cfg.WorkDir, err)
		}
	}
	if err := l.ensureControlPlane(ctx); err != nil {
		return err
	}
	if l.cfg.TemplateName != "" && l.cfg.AgentImage != "" {
		// Callers only defer Close after a successful Prepare, so stop the
		// shared port-forwards here when a later step fails.
		if err := l.reconcileActorTemplate(ctx); err != nil {
			_ = l.Close()
			return err
		}
		if err := l.primeActorTemplate(ctx); err != nil {
			_ = l.Close()
			return err
		}
		if err := l.prepullImage(ctx); err != nil {
			_ = l.Close()
			return err
		}
	}
	return nil
}

// TemplatePrimeMs returns the prime actor create→RUNNING time recorded in
// Prepare. It excludes the prime actor delete and does not claim a snapshot.
func (l *SubstrateLauncher) TemplatePrimeMs() float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.templatePrimeMs
}

// TemplatePrimeDeleteMs returns the synchronous prime actor delete time
// recorded in Prepare (0 if the delete failed or Prepare did not prime).
func (l *SubstrateLauncher) TemplatePrimeDeleteMs() float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.templatePrimeDeleteMs
}

func (l *SubstrateLauncher) primeActorTemplate(ctx context.Context) error {
	base := l.cfg.TemplateName
	if len(base) > 57 {
		base = strings.TrimRight(base[:57], "-")
	}
	primeName := base + "-prime"
	deleted := false
	defer func() {
		if deleted {
			return
		}
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanCancel()
		_ = l.deleteActor(cleanCtx, primeName)
	}()

	tPrime := time.Now()
	if err := l.createActor(ctx, primeName); err != nil {
		return fmt.Errorf("priming actor template %s/%s (create %s): %v", l.cfg.AgentAtespace, l.cfg.TemplateName, primeName, err)
	}
	if _, _, epErr := l.applyEgressPolicy(ctx, primeName); epErr != nil {
		return fmt.Errorf("priming actor template %s/%s (policy %s): %w", l.cfg.AgentAtespace, l.cfg.TemplateName, primeName, epErr)
	}
	running, err := l.resumeActor(ctx, primeName)
	if err != nil {
		return fmt.Errorf("priming actor template %s/%s (resume %s): %v", l.cfg.AgentAtespace, l.cfg.TemplateName, primeName, err)
	}
	if !running {
		if err := l.waitActorRunning(ctx, primeName); err != nil {
			return fmt.Errorf("priming actor template %s/%s (wait %s): %w", l.cfg.AgentAtespace, l.cfg.TemplateName, primeName, err)
		}
	}
	// Stop the prime timer at RUNNING: template_prime_ms is prime actor
	// create→RUNNING and must not include teardown.
	primeMs := Round2(float64(time.Since(tPrime).Microseconds()) / 1000.0)

	tDelete := time.Now()
	deleteMs := 0.0
	if delErr := l.deleteActor(ctx, primeName); delErr == nil {
		deleted = true
		deleteMs = Round2(float64(time.Since(tDelete).Microseconds()) / 1000.0)
	}

	l.mu.Lock()
	l.templatePrimeMs = primeMs
	l.templatePrimeDeleteMs = deleteMs
	l.mu.Unlock()
	return nil
}

// Close stops the shared gRPC connection and port-forwards (ControlPlaneGRPC).
func (l *SubstrateLauncher) Close() error {
	l.mu.Lock()
	cp := l.cp
	l.cp = nil
	l.mu.Unlock()
	cp.close()
	return nil
}

func (l *SubstrateLauncher) kateArgs(extra ...string) []string {
	var args []string
	if strings.TrimSpace(l.cfg.KubeContext) != "" {
		args = append(args, "--context="+strings.TrimSpace(l.cfg.KubeContext))
	}
	return append(args, extra...)
}

func (l *SubstrateLauncher) reconcileActorTemplate(ctx context.Context) error {
	doc := l.actorTemplateDoc()
	if l.ctl != nil {
		return l.reconcileActorTemplateGRPC(ctx, doc)
	}

	// Delete any stale template with different image/limits before recreating.
	_, _, _, _ = ExecCommand(ctx, "", nil, l.cfg.KubectlAteBin,
		l.kateArgs("delete", "actor-template", l.cfg.TemplateName, "-a", l.cfg.AgentAtespace)...)

	tmp, err := os.CreateTemp(l.cfg.WorkDir, "actor-template-*.json")
	if err != nil {
		return fmt.Errorf("creating actor template file: %v", err)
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
	_ = tmp.Close()

	_, stderr, code, err := ExecCommand(ctx, "", nil, l.cfg.KubectlAteBin,
		l.kateArgs("create", "actor-template", "-f", tmp.Name(), "-o", "json")...)
	if err != nil || code != 0 {
		return fmt.Errorf("creating ActorTemplate %s/%s: %s", l.cfg.AgentAtespace, l.cfg.TemplateName, strings.TrimSpace(stderr))
	}
	return nil
}

// actorTemplateDoc is the ActorTemplate spec shared by both control-plane paths.
func (l *SubstrateLauncher) actorTemplateDoc() map[string]any {
	return map[string]any{
		"metadata": map[string]any{
			"atespace": l.cfg.AgentAtespace,
			"name":     l.cfg.TemplateName,
		},
		"workerSelector": map[string]any{
			"matchLabels": map[string]string{
				"jj-server/workload": "agents",
			},
		},
		"containers": []map[string]any{
			{
				"name":    "guest",
				"image":   l.cfg.AgentImage,
				"command": []string{"/usr/local/bin/entrypoint.sh"},
				"env": []map[string]any{
					{"name": "DEMO_AGENTD_PORT", "value": strconv.Itoa(l.cfg.DemoAgentdPort)},
				},
				"volumeMounts": []map[string]any{
					{"name": "workspace", "mountPath": "/workspace"},
					{"name": "egress-trust-bundle", "mountPath": "/run/ate/egress-trust-bundle"},
				},
				"wakeupProbe": map[string]any{
					"httpGet":        map[string]any{"path": "/healthz", "port": l.cfg.DemoAgentdPort},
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
				"cpuMillicores": l.cfg.CPUMillicores,
				"memoryBytes":   l.cfg.MemoryBytes,
			},
		},
	}
}

func (l *SubstrateLauncher) applyEgressPolicy(ctx context.Context, actorName string) (bool, string, error) {
	rules := l.egressRuleDocs()
	if l.ctl != nil {
		return l.applyEgressPolicyGRPC(ctx, actorName, rules)
	}

	tmp, err := os.CreateTemp(l.cfg.WorkDir, "egress-policy-*.json")
	if err != nil {
		return false, "", err
	}
	defer os.Remove(tmp.Name())

	baseDoc := map[string]any{
		"metadata": map[string]any{"atespace": l.cfg.AgentAtespace, "name": "default"},
		"rules":    rules,
	}
	baseRaw, _ := json.MarshalIndent(baseDoc, "", "  ")

	var lastErr string
	tryUpdate := false
	for attempt := 1; attempt <= 4; attempt++ {
		action := "create"
		rawToWrite := baseRaw
		if tryUpdate {
			action = "update"
			existing, _, getCode, getErr := ExecCommand(ctx, "", nil, l.cfg.KubectlAteBin,
				l.kateArgs("get", "egress-policy", actorName, "-a", l.cfg.AgentAtespace, "-o", "json")...)
			if getErr == nil && getCode == 0 && strings.TrimSpace(existing) != "" {
				var parsed map[string]any
				if json.Unmarshal([]byte(existing), &parsed) == nil {
					parsed["rules"] = rules
					rawToWrite, _ = json.MarshalIndent(parsed, "", "  ")
				}
			}
		}
		if wErr := os.WriteFile(tmp.Name(), rawToWrite, 0o600); wErr != nil {
			return false, "", wErr
		}
		stdout, stderr, code, runErr := ExecCommand(ctx, "", nil, l.cfg.KubectlAteBin,
			l.kateArgs(action, "egress-policy", actorName, "-a", l.cfg.AgentAtespace, "-f", tmp.Name(), "-o", "json")...)
		if runErr == nil && code == 0 {
			verified := strings.Contains(stdout, "jj-server")
			return verified, fmt.Sprintf("EgressPolicy %s/%s active (action=%s)", l.cfg.AgentAtespace, actorName, action), nil
		}
		lastErr = strings.TrimSpace(stderr)
		lowerErr := strings.ToLower(lastErr)
		if !tryUpdate && (strings.Contains(lowerErr, "alreadyexists") || strings.Contains(lowerErr, "already exists")) {
			tryUpdate = true
			continue
		}
		time.Sleep(time.Duration(attempt) * time.Second)
	}
	return false, lastErr, fmt.Errorf("applying EgressPolicy for %s: %s", actorName, lastErr)
}

// egressRuleDocs is the per-actor EgressPolicy rule set shared by both paths.
func (l *SubstrateLauncher) egressRuleDocs() []map[string]any {
	return []map[string]any{
		{
			"http": map[string]any{
				"hostnames": []string{fmt.Sprintf("jj-server.%s.svc.cluster.local", l.cfg.SystemNamespace)},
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
		{
			"http": map[string]any{
				"hostnames": []string{fmt.Sprintf("jj-meta.%s.svc.cluster.local", l.cfg.SystemNamespace)},
				"ports":     map[string]any{"numbers": []int{50053}},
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
		{
			"http": map[string]any{
				"hostnames": []string{fmt.Sprintf("bazel-build.%s.svc.cluster.local", l.cfg.SystemNamespace)},
				"ports":     map[string]any{"numbers": []int{50056}},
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
	}
}

func (l *SubstrateLauncher) waitActorRunning(ctx context.Context, actorName string) error {
	if l.ctl != nil {
		return l.waitActorRunningGRPC(ctx, actorName)
	}
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	var lastState string
	for {
		stdout, _, code, err := ExecCommand(ctx, "", nil, l.cfg.KubectlAteBin,
			l.kateArgs("get", "actor", actorName, "-a", l.cfg.AgentAtespace, "-o", "json")...)
		if err == nil && code == 0 && strings.TrimSpace(stdout) != "" {
			var actor struct {
				Status struct {
					State string `json:"state"`
				} `json:"status"`
			}
			if json.Unmarshal([]byte(stdout), &actor) == nil {
				lastState = actor.Status.State
				switch lastState {
				case "ACTOR_STATE_RUNNING":
					return nil
				case "ACTOR_STATE_CRASHED", "ACTOR_STATE_DELETING":
					return fmt.Errorf("actor %s/%s entered %s", l.cfg.AgentAtespace, actorName, lastState)
				}
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for actor %s/%s RUNNING (last state=%q): %w", l.cfg.AgentAtespace, actorName, lastState, ctx.Err())
		case <-ticker.C:
		}
	}
}

var (
	proxyPortMu        sync.Mutex
	reservedProxyPorts = make(map[int]bool)
)

func reserveFreeProxyPortLocked() (int, error) {
	for i := 0; i < 32; i++ {
		port, err := pickFreeLocalPort()
		if err != nil {
			return 0, err
		}
		if !reservedProxyPorts[port] {
			reservedProxyPorts[port] = true
			return port, nil
		}
	}
	return 0, fmt.Errorf("exhausted attempts to reserve an unused local proxy port")
}

func releaseProxyPort(port int) {
	if port <= 0 {
		return
	}
	proxyPortMu.Lock()
	delete(reservedProxyPorts, port)
	proxyPortMu.Unlock()
}

func (l *SubstrateLauncher) openActorProxy(ctx context.Context, actorName string) (string, string, func(), error) {
	if base := strings.TrimRight(strings.TrimSpace(l.cfg.DemoAgentdBaseURL), "/"); base != "" {
		return base, l.cfg.AgentAtespace + "/" + actorName, func() {}, nil
	}
	if l.agentHTTP != nil {
		return l.openActorRouter(ctx, actorName)
	}
	overallCtx, overallCancel := context.WithTimeout(ctx, 60*time.Second)
	defer overallCancel()

	const maxAttempts = 5
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		baseURL, stop, retry, err := l.startActorProxyAttempt(overallCtx, actorName)
		if err == nil {
			return baseURL, "", stop, nil
		}
		lastErr = err
		if !retry || overallCtx.Err() != nil {
			break
		}
	}
	return "", "", nil, lastErr
}

func (l *SubstrateLauncher) startActorProxyAttempt(ctx context.Context, actorName string) (string, func(), bool, error) {
	proxyPortMu.Lock()
	port, err := reserveFreeProxyPortLocked()
	if err != nil {
		proxyPortMu.Unlock()
		return "", nil, false, fmt.Errorf("picking free local port for actor %s proxy: %v", actorName, err)
	}
	logFile, err := os.CreateTemp(l.cfg.WorkDir, "actor-proxy-*.log")
	if err != nil {
		proxyPortMu.Unlock()
		releaseProxyPort(port)
		return "", nil, false, fmt.Errorf("creating actor proxy log: %v", err)
	}
	logPath := logFile.Name()
	proxyCtx, proxyCancel := context.WithCancel(context.Background())
	args := l.kateArgs("proxy", "actor", actorName, fmt.Sprintf("%d:%d", port, l.cfg.DemoAgentdPort), "-a", l.cfg.AgentAtespace)
	cmd := exec.CommandContext(proxyCtx, l.cfg.KubectlAteBin, args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		proxyPortMu.Unlock()
		proxyCancel()
		_ = logFile.Close()
		_ = os.Remove(logPath)
		releaseProxyPort(port)
		return "", nil, false, fmt.Errorf("starting kubectl-ate proxy actor %s: %v", actorName, err)
	}
	proxyPortMu.Unlock()
	_ = logFile.Close()

	cmdExited := make(chan error, 1)
	cmdDone := make(chan struct{})
	go func() {
		cmdExited <- cmd.Wait()
		close(cmdDone)
	}()

	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			proxyCancel()
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			<-cmdDone
			releaseProxyPort(port)
			_ = os.Remove(logPath)
		})
	}

	baseURL := fmt.Sprintf("http://127.0.0.1:%d", port)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case waitErr := <-cmdExited:
			rawLog, _ := os.ReadFile(logPath)
			stop()
			return "", nil, true, fmt.Errorf("kubectl-ate proxy actor %s exited on port %d (%v): %s",
				actorName, port, waitErr, strings.TrimSpace(string(rawLog)))
		case <-ctx.Done():
			rawLog, _ := os.ReadFile(logPath)
			stop()
			return "", nil, false, fmt.Errorf("timed out waiting for %s/healthz on actor %s: %s",
				baseURL, actorName, strings.TrimSpace(string(rawLog)))
		case <-ticker.C:
		}

		if !checkHTTPReady(ctx, baseURL+"/healthz", "") {
			continue
		}
		st, statusErr := fetchDemoAgentdStatus(ctx, baseURL, "")
		if statusErr != nil {
			select {
			case waitErr := <-cmdExited:
				rawLog, _ := os.ReadFile(logPath)
				stop()
				return "", nil, true, fmt.Errorf("kubectl-ate proxy actor %s exited after /healthz on port %d (%v): %s",
					actorName, port, waitErr, strings.TrimSpace(string(rawLog)))
			default:
				continue
			}
		}
		select {
		case waitErr := <-cmdExited:
			rawLog, _ := os.ReadFile(logPath)
			stop()
			return "", nil, true, fmt.Errorf("kubectl-ate proxy actor %s exited during readiness check on port %d (%v): %s",
				actorName, port, waitErr, strings.TrimSpace(string(rawLog)))
		default:
		}
		if !strings.EqualFold(strings.TrimSpace(st.State), "IDLE") || (st.TaskID != "" && st.TaskID != actorName) {
			stop()
			return "", nil, true, fmt.Errorf("actor %s proxy %s returned unexpected /status state=%q task_id=%q (expected IDLE)",
				actorName, baseURL, st.State, st.TaskID)
		}
		return baseURL, stop, false, nil
	}
}

// Run creates a direct Agent Substrate Actor, attaches its EgressPolicy before
// resuming, tunnels over atenet-router (`kubectl-ate proxy actor`) to in-actor
// demo-agentd (:8090), executes the workload through entrypoint.sh so client_mode
// selection and logging match k8s mode identically, and deletes the actor.
func (l *SubstrateLauncher) Run(ctx context.Context, req SandboxRequest) SandboxOutcome {
	out := SandboxOutcome{
		Name:       req.Name,
		PolicyKind: "EgressPolicy",
	}
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	defer func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanCancel()
		_ = l.deleteActor(cleanCtx, req.Name)
	}()

	// Start end-to-end launch clock before Actor creation and EgressPolicy attachment
	// so cold-boot timing is symmetric with K8sLauncher.Run (before kubectl apply).
	tLaunch := time.Now()
	launchUnixNs := tLaunch.UnixNano()

	// 1. Create the Substrate Actor (suspended initially).
	if err := l.createActor(runCtx, req.Name); err != nil {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		out.Err = err
		return out
	}

	// 2. Attach EgressPolicy before resume (policy-before-resume invariant).
	verified, detail, epErr := l.applyEgressPolicy(runCtx, req.Name)
	out.PolicyVerified = verified
	out.PolicyDetail = detail
	if epErr != nil {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		out.Err = epErr
		return out
	}

	// 3. Resume the actor and wait for ACTOR_STATE_RUNNING (tracked separately as ResumeOnlyMs).
	// On the gRPC path ResumeActor returns the actor; when it is already
	// RUNNING no GetActor poll is needed. RUNNING is always the server's state.
	tResume := time.Now()
	resumeUnixNs := tResume.UnixNano()
	running, err := l.resumeActor(runCtx, req.Name)
	if err != nil {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		out.Err = err
		return out
	}
	if !running {
		if err := l.waitActorRunning(runCtx, req.Name); err != nil {
			out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
			out.Err = err
			return out
		}
	}
	out.ResumeOnlyMs = Round2(float64(time.Since(tResume).Microseconds()) / 1000.0)

	// 4. Open tunnel to in-actor demo-agentd :8090 over atenet-router.
	baseURL, targetActorHdr, stopProxy, err := l.openActorProxy(runCtx, req.Name)
	if err != nil {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		out.Err = err
		return out
	}
	defer stopProxy()

	// 5. Execute through /usr/local/bin/entrypoint.sh so client_mode selection
	// (jj-lite vs jj) and startup logs match k8s mode identically.
	wrappedScript := "set -euo pipefail\n" +
		"printf 'MATRIX_BOOT_NS=%s\\n' \"$(date +%s%N)\" >&2\n" +
		req.Script
	runPayload := DemoAgentdRunRequest{
		TaskID:     req.Name,
		Commands:   []string{"/usr/local/bin/entrypoint.sh", "bash", "-lc", wrappedScript},
		Env:        maps.Clone(req.Env),
		Workdir:    "/workspace",
		TimeoutSec: int(timeout.Seconds()),
		Sync:       false,
	}
	runBody, err := json.Marshal(runPayload)
	if err != nil {
		out.Err = fmt.Errorf("marshaling demo-agentd /run request: %v", err)
		return out
	}
	runReq, err := http.NewRequestWithContext(runCtx, http.MethodPost, baseURL+"/run", strings.NewReader(string(runBody)))
	if err != nil {
		out.Err = err
		return out
	}
	runReq.Header.Set("Content-Type", "application/json")
	if targetActorHdr != "" {
		runReq.Header.Set("ate-target-actor", targetActorHdr)
	}
	resp, err := l.httpClient().Do(runReq)
	if err != nil {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		out.Err = fmt.Errorf("demo-agentd POST /run %s: %v", req.Name, err)
		return out
	}
	respBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		out.Err = fmt.Errorf("demo-agentd POST /run %s returned HTTP %d: %s", req.Name, resp.StatusCode, strings.TrimSpace(string(respBytes)))
		return out
	}

	// 6. Poll demo-agentd GET /status until terminal state.
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	var parsed DemoAgentdTaskStatus
	for {
		statusReq, sErr := http.NewRequestWithContext(runCtx, http.MethodGet, baseURL+"/status", nil)
		if sErr == nil {
			if targetActorHdr != "" {
				statusReq.Header.Set("ate-target-actor", targetActorHdr)
			}
			sResp, doErr := l.httpClient().Do(statusReq)
			if doErr == nil {
				sRaw, _ := io.ReadAll(io.LimitReader(sResp.Body, 8<<20))
				_ = sResp.Body.Close()
				if sResp.StatusCode == http.StatusOK {
					if st, pErr := ParseDemoAgentdStatusJSON(sRaw); pErr == nil {
						parsed = st
						if parsed.IsTerminal() {
							break
						}
					}
				}
			}
		}
		select {
		case <-runCtx.Done():
			cancelCtx, cancelDone := context.WithTimeout(context.Background(), 5*time.Second)
			if cReq, cErr := http.NewRequestWithContext(cancelCtx, http.MethodPost, baseURL+"/cancel", nil); cErr == nil {
				if targetActorHdr != "" {
					cReq.Header.Set("ate-target-actor", targetActorHdr)
				}
				if cResp, err := l.httpClient().Do(cReq); err == nil {
					_ = cResp.Body.Close()
				}
			}
			cancelDone()
			out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
			out.Err = fmt.Errorf("substrate actor %s timed out (state=%q): %v", req.Name, parsed.State, runCtx.Err())
			return out
		case <-ticker.C:
		}
	}

	out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
	resumeTotalMs := Round2(float64(time.Since(tResume).Microseconds()) / 1000.0)
	out.CombinedOutput = parsed.Output
	out.ExitCode = parsed.ExitCode
	bootMs, bootSkewClamped := computeBootMsWithSkew(launchUnixNs, out.CombinedOutput, out.TotalMs)
	resumeToExecMs, resumeSkewClamped := computeBootMsWithSkew(resumeUnixNs, out.CombinedOutput, resumeTotalMs)
	out.BootMs = bootMs
	out.ResumeToExecMs = resumeToExecMs
	out.ClockSkewClamped = bootSkewClamped || resumeSkewClamped

	if !parsed.Succeeded() {
		if out.ExitCode == 0 {
			out.ExitCode = 1
		}
		out.Err = fmt.Errorf("substrate actor %s failed (state=%s exit=%d error=%q)", req.Name, parsed.State, parsed.ExitCode, parsed.Error)
	}
	return out
}

var reBootNS = regexp.MustCompile(`MATRIX_BOOT_NS=(\d+)`)

func computeBootMsWithSkew(launchUnixNs int64, output string, fallbackMs float64) (float64, bool) {
	m := reBootNS.FindStringSubmatch(output)
	if len(m) != 2 {
		return fallbackMs, false
	}
	bootNs, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil || bootNs <= 0 {
		return fallbackMs, false
	}
	deltaNs := bootNs - launchUnixNs
	if deltaNs < 0 {
		// Cross-host clock skew clamped to 0; caller records ClockSkewClampedCount.
		return 0, true
	}
	return Round2(float64(deltaNs) / 1e6), false
}

func computeBootMs(launchUnixNs int64, output string, fallbackMs float64) float64 {
	ms, _ := computeBootMsWithSkew(launchUnixNs, output, fallbackMs)
	return ms
}

func pickFreeLocalPort() (int, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer lis.Close()
	addr, ok := lis.Addr().(*net.TCPAddr)
	if !ok {
		return 0, fmt.Errorf("unexpected listener address %T", lis.Addr())
	}
	return addr.Port, nil
}

func checkHTTPReady(ctx context.Context, url, targetActor string) bool {
	return checkHTTPReadyWith(ctx, http.DefaultClient, url, targetActor)
}

func checkHTTPReadyWith(ctx context.Context, client *http.Client, url, targetActor string) bool {
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	if targetActor != "" {
		req.Header.Set("ate-target-actor", targetActor)
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}

func fetchDemoAgentdStatus(ctx context.Context, baseURL, targetActor string) (DemoAgentdTaskStatus, error) {
	return fetchDemoAgentdStatusWith(ctx, http.DefaultClient, baseURL, targetActor)
}

func fetchDemoAgentdStatusWith(ctx context.Context, client *http.Client, baseURL, targetActor string) (DemoAgentdTaskStatus, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/status", nil)
	if err != nil {
		return DemoAgentdTaskStatus{}, err
	}
	if targetActor != "" {
		req.Header.Set("ate-target-actor", targetActor)
	}
	resp, err := client.Do(req)
	if err != nil {
		return DemoAgentdTaskStatus{}, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return DemoAgentdTaskStatus{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return DemoAgentdTaskStatus{}, fmt.Errorf("GET /status returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return ParseDemoAgentdStatusJSON(raw)
}
