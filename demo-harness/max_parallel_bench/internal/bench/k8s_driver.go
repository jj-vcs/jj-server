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

package bench

import (
	"context"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// WorkerRequest describes one isolated worker execution on Track 1 (K8s Pod) or Track 2 (Substrate Actor).
type WorkerRequest struct {
	Name          string
	WorkerIdx     int
	WaveLabel     string
	Script        string
	Env           map[string]string
	Image         string
	CPURequest    string
	MemoryRequest string
	CPULimit      string
	MemoryLimit   string
	CPUMillicores int64
	MemoryBytes   int64
	Timeout       time.Duration
	Labels        map[string]string
}

// WorkerOutcome holds execution output, timings, node placement, and policy proof.
type WorkerOutcome struct {
	Name              string
	WorkerIdx         int
	ExitCode          int
	CombinedOutput    string
	ScheduledNode     string
	SchedulingFailure bool
	BootMs            float64
	ResumeOnlyMs      float64
	ResumeToExecMs    float64
	TotalMs           float64
	ClockSkewClamped  bool
	PolicyKind        string
	PolicyVerified    bool
	PolicyDetail      string
	Err               error
}

// WorkerDriver runs isolated jj + jj-vfs workers for a benchmark track.
type WorkerDriver interface {
	Mode() string
	ControlPlaneClient() string
	Prepare(ctx context.Context) error
	Run(ctx context.Context, req WorkerRequest) WorkerOutcome
	ControlPlaneSetupMs() float64
	PrimeActorCreateToRunningMs() float64
	Close() error
}

// TolerationSpec represents a Kubernetes Pod toleration.
type TolerationSpec struct {
	Key      string
	Operator string
	Value    string
	Effect   string
}

// K8sDriverConfig configures Track 1: pure Kubernetes gVisor Pods (zero Substrate, zero bazel-build).
type K8sDriverConfig struct {
	K8s                 *K8sClient
	AgentNamespace      string
	SystemNamespace     string
	ServiceAccount      string
	TokenAudience       string
	RuntimeClassName    string
	NodeSelector        map[string]string
	Tolerations         []TolerationSpec
	CPURequest          string
	MemoryRequest       string
	CPULimit            string
	MemoryLimit         string
	PollInterval        time.Duration
	SchedulingFailAfter time.Duration
	WaveNetworkPolicy   string
	WaveLabel           string
	SkipNetworkPolicy   bool
}

// K8sDriver runs jj + jj-vfs workers inside real Kubernetes gVisor Pods
// using pure Kubernetes REST API (or kubectl fallback), with zero ate-system calls.
type K8sDriver struct {
	cfg             K8sDriverConfig
	mu              sync.Mutex
	setupMs         float64
	policyInstalled bool
	policyName      string
}

// NewK8sDriver validates and constructs a Track 1 Kubernetes-only gVisor Pod driver.
func NewK8sDriver(cfg K8sDriverConfig) (*K8sDriver, error) {
	if cfg.K8s == nil {
		return nil, fmt.Errorf("K8sDriver requires a non-nil K8sClient")
	}
	if strings.TrimSpace(cfg.AgentNamespace) == "" {
		cfg.AgentNamespace = "jj-server-agents"
	}
	if strings.TrimSpace(cfg.SystemNamespace) == "" {
		cfg.SystemNamespace = "jj-server-system"
	}
	if strings.Contains(strings.ToLower(cfg.AgentNamespace), "ate-system") ||
		strings.Contains(strings.ToLower(cfg.SystemNamespace), "ate-system") {
		return nil, fmt.Errorf("Track 1 K8sDriver forbids ate-system namespaces")
	}
	if strings.TrimSpace(cfg.ServiceAccount) == "" {
		cfg.ServiceAccount = "jj-server-agent"
	}
	if strings.TrimSpace(cfg.TokenAudience) == "" {
		cfg.TokenAudience = "jj-server"
	}
	if strings.TrimSpace(cfg.RuntimeClassName) == "" {
		cfg.RuntimeClassName = "gvisor"
	}
	if strings.TrimSpace(cfg.CPURequest) == "" {
		cfg.CPURequest = "500m"
	}
	if strings.TrimSpace(cfg.MemoryRequest) == "" {
		cfg.MemoryRequest = "512Mi"
	}
	if strings.TrimSpace(cfg.CPULimit) == "" {
		cfg.CPULimit = "1000m"
	}
	if strings.TrimSpace(cfg.MemoryLimit) == "" {
		cfg.MemoryLimit = "1536Mi"
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}
	if cfg.SchedulingFailAfter <= 0 {
		cfg.SchedulingFailAfter = 90 * time.Second
	}
	if strings.TrimSpace(cfg.WaveLabel) == "" {
		cfg.WaveLabel = "max-parallel-bench"
	}
	if strings.TrimSpace(cfg.WaveNetworkPolicy) == "" {
		cfg.WaveNetworkPolicy = fmt.Sprintf("mpb-%s-egress", sanitizeK8sName(cfg.WaveLabel, 48))
	}
	return &K8sDriver{cfg: cfg}, nil
}

// Mode returns "k8s".
func (d *K8sDriver) Mode() string { return TrackK8s }

// ControlPlaneClient returns "k8s-rest" when using direct REST or "kubectl" on out-of-cluster fallback.
func (d *K8sDriver) ControlPlaneClient() string {
	if d.cfg.K8s.UsingREST() {
		return ControlPlaneK8sREST
	}
	return "kubectl"
}

// ControlPlaneSetupMs returns the one-time namespace + NetworkPolicy setup latency in Prepare.
func (d *K8sDriver) ControlPlaneSetupMs() float64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.setupMs
}

// PrimeActorCreateToRunningMs returns 0 for Track 1 (no Substrate ActorTemplate priming).
func (d *K8sDriver) PrimeActorCreateToRunningMs() float64 { return 0 }

// Prepare verifies namespace accessibility and installs the strict wave NetworkPolicy
// (DNS + jj-server-system jj-server/jj-meta only; zero bazel-build, zero ate-system).
func (d *K8sDriver) Prepare(ctx context.Context) error {
	t0 := time.Now()
	if err := d.cfg.K8s.CheckNamespace(ctx, d.cfg.AgentNamespace); err != nil {
		return fmt.Errorf("k8s namespace %q unavailable: %w", d.cfg.AgentNamespace, err)
	}
	if !d.cfg.SkipNetworkPolicy {
		np := BuildWaveNetworkPolicy(d.cfg.AgentNamespace, d.cfg.WaveNetworkPolicy, d.cfg.WaveLabel, d.cfg.SystemNamespace)
		if err := d.cfg.K8s.ApplyNetworkPolicy(ctx, d.cfg.AgentNamespace, d.cfg.WaveNetworkPolicy, np); err != nil {
			return fmt.Errorf("installing wave NetworkPolicy %s/%s: %w", d.cfg.AgentNamespace, d.cfg.WaveNetworkPolicy, err)
		}
		if err := d.cfg.K8s.GetNetworkPolicy(ctx, d.cfg.AgentNamespace, d.cfg.WaveNetworkPolicy); err != nil {
			return fmt.Errorf("verifying wave NetworkPolicy %s/%s: %w", d.cfg.AgentNamespace, d.cfg.WaveNetworkPolicy, err)
		}
		d.mu.Lock()
		d.policyInstalled = true
		d.policyName = d.cfg.WaveNetworkPolicy
		d.mu.Unlock()
	}
	d.mu.Lock()
	d.setupMs = Round2(float64(time.Since(t0).Microseconds()) / 1000.0)
	d.mu.Unlock()
	return nil
}

// Close removes the wave NetworkPolicy installed during Prepare.
func (d *K8sDriver) Close() error {
	d.mu.Lock()
	installed := d.policyInstalled
	name := d.policyName
	d.policyInstalled = false
	d.mu.Unlock()
	if installed && name != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return d.cfg.K8s.DeleteNetworkPolicy(ctx, d.cfg.AgentNamespace, name)
	}
	return nil
}

// BuildWaveNetworkPolicy builds a strict networking.k8s.io/v1 NetworkPolicy for Track 1
// gVisor Pods allowing DNS and jj-server/jj-meta in systemNS only (zero bazel-build, zero ate-system).
func BuildWaveNetworkPolicy(agentNS, npName, waveLabel, systemNS string) map[string]any {
	return map[string]any{
		"apiVersion": "networking.k8s.io/v1",
		"kind":       "NetworkPolicy",
		"metadata": map[string]any{
			"name":      npName,
			"namespace": agentNS,
			"labels": map[string]string{
				"app.kubernetes.io/managed-by": "max-parallel-bench",
				"jj-server/bench-wave":         waveLabel,
			},
		},
		"spec": map[string]any{
			"podSelector": map[string]any{
				"matchLabels": map[string]string{
					"jj-server/bench-wave": waveLabel,
				},
			},
			"policyTypes": []string{"Ingress", "Egress"},
			"ingress":     []any{},
			"egress": []map[string]any{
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
						{"protocol": "TCP", "port": 50052},
						{"protocol": "TCP", "port": 50053},
					},
				},
			},
		},
	}
}

// BuildPodManifest constructs the hardened gVisor Pod manifest for Track 1.
func (d *K8sDriver) BuildPodManifest(req WorkerRequest) map[string]any {
	// Use non-login `bash -c` so Debian ~/.bash_logout (`clear_console -q`) never overrides exit 0.
	wrappedScript := "set -euo pipefail\n" +
		"printf 'BENCH_BOOT_NS=%s\\n' \"$(date +%s%N)\" >&2\n" +
		"if [[ -z \"${JJ_SERVER_TOKEN:-}\" && -n \"${JJ_SERVER_TOKEN_FILE:-}\" && -r \"${JJ_SERVER_TOKEN_FILE}\" ]]; then\n" +
		"  export JJ_SERVER_TOKEN=\"$(tr -d '\\r\\n' < \"${JJ_SERVER_TOKEN_FILE}\")\"\n" +
		"fi\n" +
		req.Script

	envMap := map[string]string{
		"JJ_SERVER_TOKEN_FILE":    "/var/run/secrets/jjserver/token",
		"JJ_SERVER_CLIENT_MODE":   "jj",
		"JJ_SERVER_MOUNT_MODE":    "fuse",
		"JJ_SERVER_VFS_JJ_CLIENT": "1",
		"ORCHESTRATOR_BACKEND":    TrackK8s,
	}
	maps.Copy(envMap, req.Env)
	envList := make([]map[string]any, 0, len(envMap))
	for _, k := range slices.Sorted(maps.Keys(envMap)) {
		envList = append(envList, map[string]any{"name": k, "value": envMap[k]})
	}

	cpuReq := firstNonEmpty(req.CPURequest, d.cfg.CPURequest, "500m")
	memReq := firstNonEmpty(req.MemoryRequest, d.cfg.MemoryRequest, "512Mi")
	cpuLim := firstNonEmpty(req.CPULimit, d.cfg.CPULimit, "1000m")
	memLim := firstNonEmpty(req.MemoryLimit, d.cfg.MemoryLimit, "1536Mi")

	stageLabel := firstNonEmpty(req.WaveLabel, d.cfg.WaveLabel)
	labels := map[string]string{
		"app.kubernetes.io/managed-by": "max-parallel-bench",
		"jj-server/bench-stage":        stageLabel,
		"jj-server/sandbox":            req.Name,
		"jj-server/workload":           "agents",
	}
	maps.Copy(labels, req.Labels)
	// Always keep jj-server/bench-wave equal to the installed wave NetworkPolicy selector.
	labels["jj-server/bench-wave"] = d.cfg.WaveLabel

	podSpec := map[string]any{
		"serviceAccountName":           d.cfg.ServiceAccount,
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
				"command": []string{"/usr/local/bin/entrypoint.sh", "bash", "-c", wrappedScript},
				"env":     envList,
				"resources": map[string]any{
					"requests": map[string]string{"cpu": cpuReq, "memory": memReq},
					"limits":   map[string]string{"cpu": cpuLim, "memory": memLim},
				},
				"securityContext": map[string]any{
					"allowPrivilegeEscalation": false,
					"capabilities":             map[string]any{"drop": []string{"ALL"}},
				},
				"volumeMounts": []map[string]any{
					{"name": "workspace", "mountPath": "/workspace"},
					{"name": "jjserver-token", "mountPath": "/var/run/secrets/jjserver", "readOnly": true},
				},
			},
		},
		"volumes": []map[string]any{
			{"name": "workspace", "emptyDir": map[string]any{}},
			{
				"name": "jjserver-token",
				"projected": map[string]any{
					"defaultMode": 0o440,
					"sources": []map[string]any{
						{
							"serviceAccountToken": map[string]any{
								"audience":          d.cfg.TokenAudience,
								"expirationSeconds": 3600,
								"path":              "token",
							},
						},
					},
				},
			},
		},
	}

	var tolerations []map[string]any
	if d.cfg.RuntimeClassName != "" && !strings.EqualFold(d.cfg.RuntimeClassName, "none") {
		podSpec["runtimeClassName"] = d.cfg.RuntimeClassName
		if d.cfg.RuntimeClassName == "gvisor" {
			tolerations = append(tolerations, map[string]any{
				"key":      "sandbox.gke.io/runtime",
				"operator": "Equal",
				"value":    "gvisor",
				"effect":   "NoSchedule",
			})
		}
	}
	for _, t := range d.cfg.Tolerations {
		op := firstNonEmpty(t.Operator, "Equal")
		entry := map[string]any{
			"key":      t.Key,
			"operator": op,
		}
		if t.Value != "" && op == "Equal" {
			entry["value"] = t.Value
		}
		if t.Effect != "" {
			entry["effect"] = t.Effect
		}
		tolerations = append(tolerations, entry)
	}
	if len(tolerations) > 0 {
		podSpec["tolerations"] = tolerations
	}
	if len(d.cfg.NodeSelector) > 0 {
		podSpec["nodeSelector"] = maps.Clone(d.cfg.NodeSelector)
	}

	return map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":      req.Name,
			"namespace": d.cfg.AgentNamespace,
			"labels":    labels,
		},
		"spec": podSpec,
	}
}

// Run launches one real gVisor Pod, tracks scheduling and cold-boot latency, captures logs, and deletes the Pod.
func (d *K8sDriver) Run(ctx context.Context, req WorkerRequest) WorkerOutcome {
	out := WorkerOutcome{
		Name:       req.Name,
		WorkerIdx:  req.WorkerIdx,
		PolicyKind: "NetworkPolicy",
	}
	d.mu.Lock()
	out.PolicyVerified = d.policyInstalled
	if d.policyInstalled {
		out.PolicyDetail = fmt.Sprintf("NetworkPolicy %s/%s active", d.cfg.AgentNamespace, d.policyName)
	} else if d.cfg.SkipNetworkPolicy {
		out.PolicyDetail = "NetworkPolicy skipped by flag"
	} else {
		out.PolicyDetail = "NetworkPolicy not installed"
	}
	d.mu.Unlock()

	timeout := req.Timeout
	if timeout <= 0 {
		timeout = 8 * time.Minute
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	defer func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanCancel()
		_ = d.cfg.K8s.DeletePod(cleanCtx, d.cfg.AgentNamespace, req.Name)
	}()

	tLaunch := time.Now()
	launchUnixNs := tLaunch.UnixNano()

	podObj := d.BuildPodManifest(req)
	if err := d.cfg.K8s.CreatePod(runCtx, d.cfg.AgentNamespace, podObj); err != nil {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		if isSchedulingOrQuotaErr(err.Error()) {
			out.SchedulingFailure = true
		}
		out.Err = fmt.Errorf("creating k8s Pod %s: %w", req.Name, err)
		return out
	}

	ticker := time.NewTicker(d.cfg.PollInterval)
	defer ticker.Stop()

	var (
		lastPod            K8sPodSummary
		firstUnschedulable time.Time
	)
	for {
		pod, err := d.cfg.K8s.GetPod(runCtx, d.cfg.AgentNamespace, req.Name)
		if err == nil {
			lastPod = pod
			if pod.NodeName != "" {
				out.ScheduledNode = pod.NodeName
			}
			if pod.Phase == "Succeeded" || pod.Phase == "Failed" {
				break
			}
			if pod.Unschedulable {
				if firstUnschedulable.IsZero() {
					firstUnschedulable = time.Now()
				} else if time.Since(firstUnschedulable) >= d.cfg.SchedulingFailAfter {
					out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
					out.SchedulingFailure = true
					out.Err = fmt.Errorf("k8s Pod %s unschedulable for %s: %s", req.Name, d.cfg.SchedulingFailAfter, pod.UnschedulableMsg)
					return out
				}
			} else {
				firstUnschedulable = time.Time{}
			}
		}
		select {
		case <-runCtx.Done():
			out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
			if lastPod.Unschedulable || (lastPod.Phase == "Pending" && lastPod.NodeName == "") {
				out.SchedulingFailure = true
			}
			out.Err = fmt.Errorf("k8s Pod %s timed out (phase=%q node=%q unsched=%v): %w",
				req.Name, lastPod.Phase, lastPod.NodeName, lastPod.Unschedulable, runCtx.Err())
			return out
		case <-ticker.C:
		}
	}

	out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
	out.ExitCode = lastPod.ExitCode
	logs, logErr := d.cfg.K8s.PodLogs(runCtx, d.cfg.AgentNamespace, req.Name, "guest")
	if logErr == nil {
		out.CombinedOutput = logs
	}
	out.BootMs, out.ClockSkewClamped = computeBootMsWithSkew(launchUnixNs, out.CombinedOutput, out.TotalMs)

	if lastPod.Phase != "Succeeded" || lastPod.ExitCode != 0 {
		if strings.EqualFold(lastPod.TerminatedReason, "OOMKilled") || strings.EqualFold(lastPod.Phase, "Failed") && lastPod.NodeName == "" {
			out.SchedulingFailure = true
		}
		out.Err = fmt.Errorf("k8s Pod %s failed (phase=%s exit=%d reason=%q)", req.Name, lastPod.Phase, lastPod.ExitCode, lastPod.TerminatedReason)
	}
	return out
}

var reBenchBootNS = regexp.MustCompile(`BENCH_BOOT_NS=(\d+)`)

func computeBootMsWithSkew(launchUnixNs int64, output string, fallbackMs float64) (float64, bool) {
	m := reBenchBootNS.FindStringSubmatch(output)
	if len(m) != 2 {
		return fallbackMs, false
	}
	bootNs, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil || bootNs <= 0 {
		return fallbackMs, false
	}
	deltaNs := bootNs - launchUnixNs
	if deltaNs < 0 {
		return 0, true
	}
	return Round2(float64(deltaNs) / 1e6), false
}

func isSchedulingOrQuotaErr(msg string) bool {
	lower := strings.ToLower(msg)
	return strings.Contains(lower, "exceeded quota") ||
		strings.Contains(lower, "unschedulable") ||
		strings.Contains(lower, "insufficient cpu") ||
		strings.Contains(lower, "insufficient memory") ||
		strings.Contains(lower, "too many pods")
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func sanitizeK8sName(s string, maxLen int) string {
	var b strings.Builder
	for _, r := range strings.ToLower(strings.TrimSpace(s)) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		out = "bench"
	}
	if maxLen > 0 && len(out) > maxLen {
		out = strings.TrimRight(out[:maxLen], "-")
	}
	return out
}
