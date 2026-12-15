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
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	substratev1 "jjserver.io/jjserver/demo-harness/max_parallel_bench/internal/wireproto/substrate/v1"
)

const (
	ateSystemNamespace      = "ate-system"
	ateAPIService           = "api"
	ateAPIServicePort       = 443
	ateAPIServerName        = "api.ate-system.svc"
	ateClientServiceAccount = "ate-client"
	atenetRouterService     = "atenet-router"
	atenetRouterServerName  = "atenet-router.ate-system.svc"
	atenetRouterConnectPort = 8444
	atenetClientSA          = "atenet-client"
	serviceDNSSignerName    = "servicedns.podcert.ate.dev/identity"
	podIdentitySignerName   = "podidentity.podcert.ate.dev/identity"
	liveTrustBundleSelector = "podcert.ate.dev/canarying=live"
	routerCertRequester     = "jj-server-max-parallel"
	ateTargetActorHeader    = "ate-target-actor"
	actorHostSuffix         = ".actor.invalid"
	ateTokenTTL             = time.Hour
	ateTokenRefreshMargin   = 10 * time.Minute
)

// DemoAgentdRunRequest matches POST /run on demo-harness demo-agentd (:8090).
type DemoAgentdRunRequest struct {
	TaskID     string            `json:"task_id"`
	Commands   []string          `json:"commands"`
	Env        map[string]string `json:"env,omitempty"`
	Workdir    string            `json:"workdir,omitempty"`
	TimeoutSec int               `json:"timeout_sec,omitempty"`
	Sync       bool              `json:"sync,omitempty"`
}

// DemoAgentdTaskStatus holds parsed JSON from demo-agentd GET /status and POST /run.
type DemoAgentdTaskStatus struct {
	TaskID          string `json:"task_id"`
	State           string `json:"state"`
	ExitCode        int    `json:"exit_code"`
	Output          string `json:"output"`
	OutputTruncated bool   `json:"output_truncated"`
	Error           string `json:"error"`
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

// Succeeded reports whether demo-agentd finished cleanly with exit code 0.
func (s DemoAgentdTaskStatus) Succeeded() bool {
	return strings.EqualFold(strings.TrimSpace(s.State), "COMPLETED") && s.ExitCode == 0
}

// SubstrateDriverConfig configures Track 2: Direct-gRPC Agent Substrate Actors (ZERO kubectl-ate!).
type SubstrateDriverConfig struct {
	K8s             *K8sClient
	KubectlBin      string
	KubeContext     string
	InCluster       bool
	APIEndpoint     string // default api.ate-system.svc:443 in-cluster
	RouterEndpoint  string // default atenet-router.ate-system.svc:8444 in-cluster
	ATETokenFile    string // optional projected SA token file with audience api.ate-system.svc
	AgentAtespace   string
	SystemNamespace string
	TemplateName    string
	AgentImage      string
	DemoAgentdPort  int
	CPUMillicores   int64
	MemoryBytes     int64
	WorkerSelector  map[string]string
	PollInterval    time.Duration
	SkipPrime       bool

	// Optional injected clients for offline unit tests (never set in production paths).
	ControlClient substratev1.ControlClient
	AgentHTTP     *http.Client
}

// SubstrateDriver launches and drives Agent Substrate Actors strictly via direct gRPC
// to ate-api-server and TLS CONNECT tunnels through atenet-router (ZERO kubectl-ate!).
type SubstrateDriver struct {
	cfg SubstrateDriverConfig

	mu                  sync.Mutex
	ctl                 substratev1.ControlClient
	agentHTTP           *http.Client
	closers             []func()
	controlPlaneSetupMs float64
	primeCreateToRunMs  float64
	primeDeleteMs       float64
}

// NewSubstrateDriver creates a Track 2 direct-gRPC Substrate driver.
func NewSubstrateDriver(cfg SubstrateDriverConfig) (*SubstrateDriver, error) {
	if cfg.ControlClient == nil && cfg.K8s == nil {
		return nil, errors.New("SubstrateDriver requires a non-nil K8sClient")
	}
	if strings.TrimSpace(cfg.KubectlBin) == "" {
		cfg.KubectlBin = "kubectl"
	}
	if strings.TrimSpace(cfg.AgentAtespace) == "" {
		cfg.AgentAtespace = "jj-server-agents"
	}
	if strings.TrimSpace(cfg.SystemNamespace) == "" {
		cfg.SystemNamespace = "jj-server-system"
	}
	if cfg.DemoAgentdPort <= 0 {
		cfg.DemoAgentdPort = DefaultDemoAgentdPort
	}
	if cfg.CPUMillicores <= 0 {
		cfg.CPUMillicores = 1000
	}
	if cfg.MemoryBytes < 512*1024*1024 {
		cfg.MemoryBytes = 1536 * 1024 * 1024
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}
	if !cfg.InCluster && cfg.K8s != nil && cfg.K8s.UsingREST() && strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST")) != "" {
		cfg.InCluster = true
	}
	if strings.TrimSpace(cfg.APIEndpoint) == "" {
		cfg.APIEndpoint = fmt.Sprintf("%s:%d", ateAPIServerName, ateAPIServicePort)
	}
	if strings.TrimSpace(cfg.RouterEndpoint) == "" {
		cfg.RouterEndpoint = fmt.Sprintf("%s:%d", atenetRouterServerName, atenetRouterConnectPort)
	}
	if len(cfg.WorkerSelector) == 0 {
		cfg.WorkerSelector = map[string]string{"jj-server/workload": "agents"}
	}
	return &SubstrateDriver{
		cfg:       cfg,
		ctl:       cfg.ControlClient,
		agentHTTP: cfg.AgentHTTP,
	}, nil
}

// Mode returns "substrate".
func (d *SubstrateDriver) Mode() string { return TrackSubstrate }

// ControlPlaneClient always returns "direct-grpc" (zero kubectl-ate path exists).
func (d *SubstrateDriver) ControlPlaneClient() string { return ControlPlaneDirectGRPC }

// ControlPlaneSetupMs returns the one-time gRPC + atenet-router setup latency recorded in Prepare.
func (d *SubstrateDriver) ControlPlaneSetupMs() float64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.controlPlaneSetupMs
}

// PrimeActorCreateToRunningMs returns the prime actor create->RUNNING time recorded in Prepare.
func (d *SubstrateDriver) PrimeActorCreateToRunningMs() float64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.primeCreateToRunMs
}

// Prepare initializes the direct gRPC Control client and atenet-router TLS CONNECT client,
// reconciles the ActorTemplate, and primes it with one warmup actor (timed separately).
func (d *SubstrateDriver) Prepare(ctx context.Context) error {
	if d.ctl == nil {
		tSetup := time.Now()
		if err := d.setupControlPlane(ctx); err != nil {
			return fmt.Errorf("setting up direct-gRPC Substrate control plane: %w", err)
		}
		d.mu.Lock()
		d.controlPlaneSetupMs = Round2(float64(time.Since(tSetup).Microseconds()) / 1000.0)
		d.mu.Unlock()
	}
	if d.cfg.TemplateName != "" && d.cfg.AgentImage != "" {
		if err := d.reconcileActorTemplate(ctx); err != nil {
			_ = d.Close()
			return err
		}
		if !d.cfg.SkipPrime {
			if err := d.primeActorTemplate(ctx); err != nil {
				_ = d.Close()
				return err
			}
		}
	}
	return nil
}

// Close releases gRPC connections, HTTP idle tunnels, and any out-of-cluster fallback port-forwards.
func (d *SubstrateDriver) Close() error {
	d.mu.Lock()
	closers := d.closers
	d.closers = nil
	d.mu.Unlock()
	for i := len(closers) - 1; i >= 0; i-- {
		closers[i]()
	}
	return nil
}

func (d *SubstrateDriver) setupControlPlane(ctx context.Context) error {
	ok := false
	defer func() {
		if !ok {
			_ = d.Close()
		}
	}()

	roots, err := fetchServiceDNSRoots(ctx, d.cfg.K8s)
	if err != nil {
		return err
	}

	tokens := &ateTokenSource{
		mint: func(ctx context.Context) (string, error) {
			if d.cfg.ATETokenFile != "" {
				raw, rErr := os.ReadFile(d.cfg.ATETokenFile)
				if rErr == nil && strings.TrimSpace(string(raw)) != "" {
					return strings.TrimSpace(string(raw)), nil
				}
			}
			return d.cfg.K8s.CreateServiceAccountToken(ctx, ateSystemNamespace, ateClientServiceAccount, ateAPIServerName, int64(ateTokenTTL.Seconds()))
		},
	}
	if _, err := tokens.get(ctx); err != nil {
		return fmt.Errorf("minting ate-client token: %w", err)
	}

	var (
		apiDialer  func(ctx context.Context, _ string) (net.Conn, error)
		routerAddr func(ctx context.Context) (string, error)
	)
	if d.cfg.InCluster {
		// Direct in-cluster dialing to api.ate-system.svc:443 & atenet-router.ate-system.svc:8444
		// (zero kubectl port-forward, zero workstation WAN hop!).
		endpoint := d.cfg.APIEndpoint
		apiDialer = func(ctx context.Context, _ string) (net.Conn, error) {
			var nd net.Dialer
			return nd.DialContext(ctx, "tcp", endpoint)
		}
		rEndpoint := d.cfg.RouterEndpoint
		routerAddr = func(_ context.Context) (string, error) {
			return rEndpoint, nil
		}
	} else {
		// Out-of-cluster fallback: supervised kubectl port-forward (still zero kubectl-ate!).
		apiPF, err := startPortForward(d.cfg.KubectlBin, d.cfg.KubeContext, ateSystemNamespace, "svc/"+ateAPIService, ateAPIServicePort)
		if err != nil {
			return err
		}
		d.addCloser(apiPF.Close)
		routerPF, err := startPortForward(d.cfg.KubectlBin, d.cfg.KubeContext, ateSystemNamespace, "svc/"+atenetRouterService, atenetRouterConnectPort)
		if err != nil {
			return err
		}
		d.addCloser(routerPF.Close)
		apiDialer = func(ctx context.Context, _ string) (net.Conn, error) {
			return dialForwarded(ctx, apiPF)
		}
		routerAddr = routerPF.Addr
	}

	conn, err := grpc.NewClient(
		"passthrough:///"+ateAPIServerName,
		grpc.WithContextDialer(apiDialer),
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			MinVersion: tls.VersionTLS13,
			RootCAs:    roots,
			ServerName: ateAPIServerName,
		})),
		grpc.WithPerRPCCredentials(tokens),
	)
	if err != nil {
		return fmt.Errorf("dialing ate-api-server: %w", err)
	}
	d.addCloser(func() { _ = conn.Close() })

	cert, err := requestRouterClientCert(ctx, d.cfg.K8s)
	if err != nil {
		return err
	}

	routerDialer := &actorRouterDialer{
		addr:     routerAddr,
		atespace: d.cfg.AgentAtespace,
		tlsConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			RootCAs:      roots,
			ServerName:   atenetRouterServerName,
			Certificates: []tls.Certificate{cert},
		},
	}
	agentHTTP := newActorHTTPClient(routerDialer)
	d.addCloser(agentHTTP.CloseIdleConnections)

	d.mu.Lock()
	d.ctl = substratev1.NewControlClient(conn)
	if d.agentHTTP == nil {
		d.agentHTTP = agentHTTP
	}
	d.mu.Unlock()
	ok = true
	return nil
}

func (d *SubstrateDriver) addCloser(fn func()) {
	d.mu.Lock()
	d.closers = append(d.closers, fn)
	d.mu.Unlock()
}

func (d *SubstrateDriver) actorRef(name string) *substratev1.ObjectRef {
	return &substratev1.ObjectRef{Atespace: d.cfg.AgentAtespace, Name: name}
}

// ActorTemplateDoc builds the ActorTemplate specification matching ate-api-server wire schema.
func (d *SubstrateDriver) ActorTemplateDoc() map[string]any {
	return map[string]any{
		"metadata": map[string]any{
			"atespace": d.cfg.AgentAtespace,
			"name":     d.cfg.TemplateName,
		},
		"workerSelector": map[string]any{
			"matchLabels": maps.Clone(d.cfg.WorkerSelector),
		},
		"containers": []map[string]any{
			{
				"name":    "guest",
				"image":   d.cfg.AgentImage,
				"command": []string{"/usr/local/bin/entrypoint.sh"},
				"env": []map[string]any{
					{"name": "DEMO_AGENTD_PORT", "value": strconv.Itoa(d.cfg.DemoAgentdPort)},
					{"name": "JJ_SERVER_CLIENT_MODE", "value": "jj"},
					{"name": "JJ_SERVER_MOUNT_MODE", "value": "fuse"},
					{"name": "JJ_SERVER_VFS_JJ_CLIENT", "value": "1"},
				},
				"volumeMounts": []map[string]any{
					{"name": "workspace", "mountPath": "/workspace"},
					{"name": "egress-trust-bundle", "mountPath": "/run/ate/egress-trust-bundle"},
				},
				"wakeupProbe": map[string]any{
					"httpGet":        map[string]any{"path": "/healthz", "port": d.cfg.DemoAgentdPort},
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
				"cpuMillicores": d.cfg.CPUMillicores,
				"memoryBytes":   d.cfg.MemoryBytes,
			},
		},
	}
}

// EgressRuleDocs builds the per-actor EgressPolicy rules (jj-server + jj-meta ONLY; zero bazel-build because bazel.enabled=false).
func (d *SubstrateDriver) EgressRuleDocs() []map[string]any {
	return []map[string]any{
		{
			"http": map[string]any{
				"hostnames": []string{fmt.Sprintf("jj-server.%s.svc.cluster.local", d.cfg.SystemNamespace)},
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
				"hostnames": []string{fmt.Sprintf("jj-meta.%s.svc.cluster.local", d.cfg.SystemNamespace)},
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
	}
}

func (d *SubstrateDriver) reconcileActorTemplate(ctx context.Context) error {
	tpl, err := actorTemplateFromDoc(d.ActorTemplateDoc())
	if err != nil {
		return err
	}
	if _, err := d.ctl.DeleteActorTemplate(ctx, &substratev1.DeleteActorTemplateRequest{
		ActorTemplate: d.actorRef(d.cfg.TemplateName),
	}); err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("deleting ActorTemplate %s/%s: %w", d.cfg.AgentAtespace, d.cfg.TemplateName, err)
	}
	if _, err := d.ctl.CreateActorTemplate(ctx, &substratev1.CreateActorTemplateRequest{ActorTemplate: tpl}); err != nil {
		return fmt.Errorf("creating ActorTemplate %s/%s: %w", d.cfg.AgentAtespace, d.cfg.TemplateName, err)
	}
	return nil
}

func (d *SubstrateDriver) primeActorTemplate(ctx context.Context) error {
	base := d.cfg.TemplateName
	if len(base) > 57 {
		base = strings.TrimRight(base[:57], "-")
	}
	primeName := base + "-prime"
	deleted := false
	defer func() {
		if deleted {
			return
		}
		cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = d.deleteActor(cleanCtx, primeName)
	}()

	tPrime := time.Now()
	if _, err := d.ctl.CreateActor(ctx, &substratev1.CreateActorRequest{Actor: &substratev1.Actor{
		Metadata:      &substratev1.ResourceMetadata{Atespace: d.cfg.AgentAtespace, Name: primeName},
		ActorTemplate: d.actorRef(d.cfg.TemplateName),
	}}); err != nil {
		return fmt.Errorf("priming template %s (CreateActor): %w", primeName, err)
	}
	if _, _, err := d.applyEgressPolicy(ctx, primeName); err != nil {
		return fmt.Errorf("priming template %s (EgressPolicy): %w", primeName, err)
	}
	resp, err := d.ctl.ResumeActor(ctx, &substratev1.ResumeActorRequest{Actor: d.actorRef(primeName)})
	if err != nil {
		return fmt.Errorf("priming template %s (ResumeActor): %w", primeName, err)
	}
	if resp.GetActor().GetStatus().GetState() != substratev1.ActorState_ACTOR_STATE_RUNNING {
		if _, err := d.waitActorRunning(ctx, primeName); err != nil {
			return fmt.Errorf("priming template %s (wait RUNNING): %w", primeName, err)
		}
	}
	primeMs := Round2(float64(time.Since(tPrime).Microseconds()) / 1000.0)

	tDel := time.Now()
	delMs := 0.0
	if d.deleteActor(ctx, primeName) == nil {
		deleted = true
		delMs = Round2(float64(time.Since(tDel).Microseconds()) / 1000.0)
	}
	d.mu.Lock()
	d.primeCreateToRunMs = primeMs
	d.primeDeleteMs = delMs
	d.mu.Unlock()
	return nil
}

func (d *SubstrateDriver) applyEgressPolicy(ctx context.Context, actorName string) (bool, string, error) {
	rules, err := egressRulesFromDoc(d.EgressRuleDocs())
	if err != nil {
		return false, "", err
	}
	ref := d.actorRef(actorName)
	action := "create"
	got, err := d.ctl.CreateActorEgressPolicy(ctx, &substratev1.CreateActorEgressPolicyRequest{
		Actor: ref,
		EgressPolicy: &substratev1.EgressPolicy{
			Metadata: &substratev1.ResourceMetadata{Atespace: d.cfg.AgentAtespace, Name: "default"},
			Rules:    rules,
		},
	})
	if status.Code(err) == codes.AlreadyExists {
		action = "update"
		existing, getErr := d.ctl.GetActorEgressPolicy(ctx, &substratev1.GetActorEgressPolicyRequest{Actor: ref, Name: "default"})
		if getErr != nil {
			err = fmt.Errorf("fetching existing EgressPolicy: %w", getErr)
		} else {
			got, err = d.ctl.UpdateActorEgressPolicy(ctx, &substratev1.UpdateActorEgressPolicyRequest{
				Actor: ref,
				EgressPolicy: &substratev1.EgressPolicy{
					Metadata: &substratev1.ResourceMetadata{
						Atespace: d.cfg.AgentAtespace,
						Name:     "default",
						Uid:      existing.GetMetadata().GetUid(),
						Version:  existing.GetMetadata().GetVersion(),
					},
					Rules: rules,
				},
			})
		}
	}
	if err != nil {
		return false, err.Error(), fmt.Errorf("applying EgressPolicy %s: %w", actorName, err)
	}
	verified := false
	for _, r := range got.GetRules() {
		for _, h := range r.GetHttp().GetHostnames() {
			if strings.HasPrefix(h, "jj-server.") {
				verified = true
			}
		}
	}
	return verified, fmt.Sprintf("EgressPolicy %s/%s active (action=%s, client=%s)", d.cfg.AgentAtespace, actorName, action, ControlPlaneDirectGRPC), nil
}

func (d *SubstrateDriver) waitActorRunning(ctx context.Context, actorName string) (string, error) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	var lastState substratev1.ActorState
	for {
		actor, err := d.ctl.GetActor(ctx, &substratev1.GetActorRequest{Actor: d.actorRef(actorName)})
		if err == nil {
			lastState = actor.GetStatus().GetState()
			switch lastState {
			case substratev1.ActorState_ACTOR_STATE_RUNNING:
				return actor.GetStatus().GetAssignedNode(), nil
			case substratev1.ActorState_ACTOR_STATE_CRASHED, substratev1.ActorState_ACTOR_STATE_DELETING:
				crashMsg := actor.GetStatus().GetCrash().GetMessage()
				return actor.GetStatus().GetAssignedNode(), fmt.Errorf("actor %s/%s entered %s (%s)", d.cfg.AgentAtespace, actorName, lastState, crashMsg)
			}
		}
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("waiting for actor %s/%s RUNNING (last=%s): %w", d.cfg.AgentAtespace, actorName, lastState, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (d *SubstrateDriver) deleteActor(ctx context.Context, name string) error {
	_, err := d.ctl.DeleteActor(ctx, &substratev1.DeleteActorRequest{Actor: d.actorRef(name)})
	if err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("DeleteActor %s: %w", name, err)
	}
	return nil
}

func (d *SubstrateDriver) waitDemoAgentdReady(ctx context.Context, actorName string) (string, error) {
	baseURL := actorDemoAgentdURL(actorName, d.cfg.DemoAgentdPort)
	waitCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	var lastErr error
	for {
		if checkHTTPReadyWith(waitCtx, d.agentHTTP, baseURL+"/healthz") {
			st, err := fetchDemoAgentdStatusWith(waitCtx, d.agentHTTP, baseURL)
			if err == nil {
				if !strings.EqualFold(strings.TrimSpace(st.State), "IDLE") || (st.TaskID != "" && st.TaskID != actorName) {
					return "", fmt.Errorf("actor %s demo-agentd unexpected /status state=%q task_id=%q", actorName, st.State, st.TaskID)
				}
				return baseURL, nil
			}
			lastErr = err
		}
		select {
		case <-waitCtx.Done():
			return "", fmt.Errorf("timed out waiting for demo-agentd on actor %s (last=%v): %w", actorName, lastErr, waitCtx.Err())
		case <-ticker.C:
		}
	}
}

// Run creates an Agent Substrate Actor via direct gRPC, attaches EgressPolicy before resume,
// resumes the actor, executes the worker script through demo-agentd over atenet-router TLS CONNECT,
// and deletes the actor on exit.
func (d *SubstrateDriver) Run(ctx context.Context, req WorkerRequest) WorkerOutcome {
	out := WorkerOutcome{
		Name:       req.Name,
		WorkerIdx:  req.WorkerIdx,
		PolicyKind: "EgressPolicy",
	}
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = 8 * time.Minute
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	defer func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanCancel()
		_ = d.deleteActor(cleanCtx, req.Name)
	}()

	tLaunch := time.Now()
	launchUnixNs := tLaunch.UnixNano()

	// 1. Create suspended Actor via direct gRPC.
	if _, err := d.ctl.CreateActor(runCtx, &substratev1.CreateActorRequest{Actor: &substratev1.Actor{
		Metadata:      &substratev1.ResourceMetadata{Atespace: d.cfg.AgentAtespace, Name: req.Name},
		ActorTemplate: d.actorRef(d.cfg.TemplateName),
	}}); err != nil {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		if isSubstrateCapacityErr(err) {
			out.SchedulingFailure = true
		}
		out.Err = fmt.Errorf("substrate CreateActor %s: %w", req.Name, err)
		return out
	}

	// 2. Attach EgressPolicy strictly before resume (policy-before-resume invariant).
	verified, detail, epErr := d.applyEgressPolicy(runCtx, req.Name)
	out.PolicyVerified = verified
	out.PolicyDetail = detail
	if epErr != nil {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		out.Err = epErr
		return out
	}

	// 3. Resume Actor and wait for RUNNING (measured separately as ResumeOnlyMs).
	tResume := time.Now()
	resumeUnixNs := tResume.UnixNano()
	resumeResp, err := d.ctl.ResumeActor(runCtx, &substratev1.ResumeActorRequest{Actor: d.actorRef(req.Name)})
	if err != nil {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		if isSubstrateCapacityErr(err) {
			out.SchedulingFailure = true
		}
		out.Err = fmt.Errorf("substrate ResumeActor %s: %w", req.Name, err)
		return out
	}
	node := resumeResp.GetActor().GetStatus().GetAssignedNode()
	switch st := resumeResp.GetActor().GetStatus().GetState(); st {
	case substratev1.ActorState_ACTOR_STATE_RUNNING:
	case substratev1.ActorState_ACTOR_STATE_CRASHED, substratev1.ActorState_ACTOR_STATE_DELETING:
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		out.Err = fmt.Errorf("actor %s/%s entered %s", d.cfg.AgentAtespace, req.Name, st)
		return out
	default:
		wNode, wErr := d.waitActorRunning(runCtx, req.Name)
		if wNode != "" {
			node = wNode
		}
		if wErr != nil {
			out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
			if isSubstrateCapacityErr(wErr) {
				out.SchedulingFailure = true
			}
			out.Err = wErr
			return out
		}
	}
	out.ScheduledNode = node
	out.ResumeOnlyMs = Round2(float64(time.Since(tResume).Microseconds()) / 1000.0)

	// 4. Wait for demo-agentd /healthz + IDLE /status over direct atenet-router TLS CONNECT.
	baseURL, err := d.waitDemoAgentdReady(runCtx, req.Name)
	if err != nil {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		out.Err = err
		return out
	}

	// 5. Execute through /usr/local/bin/entrypoint.sh bash -c (non-login!) so client_mode=jj
	// verification is symmetric with Track 1 K8s Pods.
	wrappedScript := "set -euo pipefail\n" +
		"printf 'BENCH_BOOT_NS=%s\\n' \"$(date +%s%N)\" >&2\n" +
		req.Script
	env := map[string]string{
		"JJ_SERVER_CLIENT_MODE":   "jj",
		"JJ_SERVER_MOUNT_MODE":    "fuse",
		"JJ_SERVER_VFS_JJ_CLIENT": "1",
		"ORCHESTRATOR_BACKEND":    TrackSubstrate,
	}
	maps.Copy(env, req.Env)
	payload := DemoAgentdRunRequest{
		TaskID:     req.Name,
		Commands:   []string{"/usr/local/bin/entrypoint.sh", "bash", "-c", wrappedScript},
		Env:        env,
		Workdir:    "/workspace",
		TimeoutSec: int(timeout.Seconds()),
		Sync:       false,
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		out.Err = err
		return out
	}
	runReq, err := http.NewRequestWithContext(runCtx, http.MethodPost, baseURL+"/run", bytes.NewReader(bodyBytes))
	if err != nil {
		out.Err = err
		return out
	}
	runReq.Header.Set("Content-Type", "application/json")
	resp, err := d.agentHTTP.Do(runReq)
	if err != nil {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		out.Err = fmt.Errorf("demo-agentd POST /run %s: %w", req.Name, err)
		return out
	}
	respBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
		out.Err = fmt.Errorf("demo-agentd POST /run %s HTTP %d: %s", req.Name, resp.StatusCode, strings.TrimSpace(string(respBytes)))
		return out
	}

	// 6. Poll demo-agentd GET /status until terminal.
	ticker := time.NewTicker(d.cfg.PollInterval)
	defer ticker.Stop()
	var parsed DemoAgentdTaskStatus
	for {
		st, sErr := fetchDemoAgentdStatusWith(runCtx, d.agentHTTP, baseURL)
		if sErr == nil {
			parsed = st
			if parsed.IsTerminal() {
				break
			}
		}
		select {
		case <-runCtx.Done():
			cancelCtx, cancelDone := context.WithTimeout(context.Background(), 5*time.Second)
			if cReq, cErr := http.NewRequestWithContext(cancelCtx, http.MethodPost, baseURL+"/cancel", nil); cErr == nil {
				if cResp, err := d.agentHTTP.Do(cReq); err == nil {
					_ = cResp.Body.Close()
				}
			}
			cancelDone()
			out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
			out.Err = fmt.Errorf("substrate actor %s timed out (state=%q): %w", req.Name, parsed.State, runCtx.Err())
			return out
		case <-ticker.C:
		}
	}

	out.TotalMs = Round2(float64(time.Since(tLaunch).Microseconds()) / 1000.0)
	resumeTotalMs := Round2(float64(time.Since(tResume).Microseconds()) / 1000.0)
	out.CombinedOutput = parsed.Output
	out.ExitCode = parsed.ExitCode
	bootMs, bootSkew := computeBootMsWithSkew(launchUnixNs, out.CombinedOutput, out.TotalMs)
	resumeToExecMs, resumeSkew := computeBootMsWithSkew(resumeUnixNs, out.CombinedOutput, resumeTotalMs)
	out.BootMs = bootMs
	out.ResumeToExecMs = resumeToExecMs
	out.ClockSkewClamped = bootSkew || resumeSkew

	if !parsed.Succeeded() {
		if out.ExitCode == 0 {
			out.ExitCode = 1
		}
		out.Err = fmt.Errorf("substrate actor %s failed (state=%s exit=%d error=%q)", req.Name, parsed.State, parsed.ExitCode, parsed.Error)
	}
	return out
}

func isSubstrateCapacityErr(err error) bool {
	if err == nil {
		return false
	}
	if code := status.Code(err); code == codes.ResourceExhausted {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "resourceexhausted") ||
		strings.Contains(lower, "no available worker") ||
		strings.Contains(lower, "capacity") ||
		strings.Contains(lower, "quota") ||
		strings.Contains(lower, "unschedulable")
}

// --- Direct-gRPC Substrate TLS, Token, PodCertificateRequest, and atenet-router helpers ---

func fetchServiceDNSRoots(ctx context.Context, k8s *K8sClient) (*x509.CertPool, error) {
	raw, err := k8s.GetClusterTrustBundlesRaw(ctx, liveTrustBundleSelector)
	if err != nil {
		return nil, fmt.Errorf("reading servicedns ClusterTrustBundles: %w", err)
	}
	return parseServiceDNSRoots(raw)
}

func parseServiceDNSRoots(raw []byte) (*x509.CertPool, error) {
	var list struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec struct {
				SignerName  string `json:"signerName"`
				TrustBundle string `json:"trustBundle"`
			} `json:"spec"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, fmt.Errorf("parsing ClusterTrustBundle list: %w", err)
	}
	pool := x509.NewCertPool()
	found := false
	for _, it := range list.Items {
		if it.Spec.SignerName != serviceDNSSignerName {
			continue
		}
		if !pool.AppendCertsFromPEM([]byte(it.Spec.TrustBundle)) {
			return nil, fmt.Errorf("ClusterTrustBundle %q has no valid certificates", it.Metadata.Name)
		}
		found = true
	}
	if !found {
		return nil, fmt.Errorf("no live ClusterTrustBundle for signer %q", serviceDNSSignerName)
	}
	return pool, nil
}

type ateTokenSource struct {
	mint func(ctx context.Context) (string, error)
	now  func() time.Time

	mu     sync.Mutex
	token  string
	expiry time.Time
}

func (t *ateTokenSource) clock() time.Time {
	if t.now != nil {
		return t.now()
	}
	return time.Now()
}

func (t *ateTokenSource) get(ctx context.Context) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.token != "" && t.clock().Add(ateTokenRefreshMargin).Before(t.expiry) {
		return t.token, nil
	}
	tok, err := t.mint(ctx)
	if err != nil {
		return "", err
	}
	if tok == "" {
		return "", errors.New("empty ate-client token")
	}
	exp, err := jwtExpiry(tok)
	if err != nil {
		return "", err
	}
	t.token, t.expiry = tok, exp
	return tok, nil
}

func (t *ateTokenSource) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	tok, err := t.get(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Unauthenticated, "ate-client token: %v", err)
	}
	return map[string]string{"authorization": "Bearer " + tok}, nil
}

func (t *ateTokenSource) RequireTransportSecurity() bool { return true }

func jwtExpiry(tok string) (time.Time, error) {
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		return time.Time{}, errors.New("token is not a JWT")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, fmt.Errorf("decoding JWT payload: %w", err)
	}
	var claims struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return time.Time{}, fmt.Errorf("parsing JWT claims: %w", err)
	}
	if claims.Exp <= 0 {
		return time.Time{}, errors.New("JWT has no exp claim")
	}
	return time.Unix(claims.Exp, 0), nil
}

func podCertificateRequestDoc(apiVersion, namespace, requester, signerName, serviceAccount string, csrDER []byte) map[string]any {
	return map[string]any{
		"apiVersion": apiVersion,
		"kind":       "PodCertificateRequest",
		"metadata": map[string]any{
			"generateName": requester + "-",
			"namespace":    namespace,
		},
		"spec": map[string]any{
			"signerName":           signerName,
			"podName":              requester,
			"podUID":               newUUID(),
			"serviceAccountName":   serviceAccount,
			"serviceAccountUID":    newUUID(),
			"nodeName":             requester,
			"nodeUID":              newUUID(),
			"maxExpirationSeconds": 24 * 60 * 60,
			"stubPKCS10Request":    base64.StdEncoding.EncodeToString(csrDER),
		},
	}
}

func requestRouterClientCert(ctx context.Context, k8s *K8sClient) (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	if err != nil {
		return tls.Certificate{}, err
	}
	name, ver, err := k8s.CreatePodCertificateRequest(ctx, ateSystemNamespace, csr, routerCertRequester, podIdentitySignerName, atenetClientSA)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("creating PodCertificateRequest for %s/%s: %w", ateSystemNamespace, atenetClientSA, err)
	}
	defer func() {
		delCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = k8s.DeletePodCertificateRequest(delCtx, ver, ateSystemNamespace, name)
	}()

	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for {
		raw, gErr := k8s.GetPodCertificateRequestRaw(waitCtx, ver, ateSystemNamespace, name)
		if gErr == nil {
			chain, done, pErr := parsePodCertificateRequestStatus(raw)
			if pErr != nil {
				return tls.Certificate{}, fmt.Errorf("PodCertificateRequest %s/%s: %w", ateSystemNamespace, name, pErr)
			}
			if done {
				return tlsCertFromChain(chain, key)
			}
		}
		select {
		case <-waitCtx.Done():
			return tls.Certificate{}, fmt.Errorf("waiting for PodCertificateRequest %s/%s: %w", ateSystemNamespace, name, waitCtx.Err())
		case <-time.After(300 * time.Millisecond):
		}
	}
}

func parsePodCertificateRequestStatus(raw []byte) (string, bool, error) {
	var pcr struct {
		Status struct {
			Conditions []struct {
				Type    string `json:"type"`
				Status  string `json:"status"`
				Reason  string `json:"reason"`
				Message string `json:"message"`
			} `json:"conditions"`
			CertificateChain string `json:"certificateChain"`
		} `json:"status"`
	}
	if err := json.Unmarshal(raw, &pcr); err != nil {
		return "", false, err
	}
	for _, c := range pcr.Status.Conditions {
		if c.Status != "True" {
			continue
		}
		switch c.Type {
		case "Issued":
			return pcr.Status.CertificateChain, true, nil
		case "Denied", "Failed":
			return "", true, fmt.Errorf("%s: %s: %s", c.Type, c.Reason, c.Message)
		}
	}
	return "", false, nil
}

func tlsCertFromChain(chainPEM string, key *ecdsa.PrivateKey) (tls.Certificate, error) {
	cert := tls.Certificate{PrivateKey: key}
	for rest := []byte(chainPEM); ; {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		cert.Certificate = append(cert.Certificate, block.Bytes)
	}
	if len(cert.Certificate) == 0 {
		return tls.Certificate{}, errors.New("issued with no certificates")
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("parsing issued leaf: %w", err)
	}
	if !key.PublicKey.Equal(leaf.PublicKey) {
		return tls.Certificate{}, errors.New("issued certificate does not carry the requested public key")
	}
	cert.Leaf = leaf
	return cert, nil
}

func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

type addrSource interface {
	Addr(ctx context.Context) (string, error)
}

type addrFunc func(ctx context.Context) (string, error)

func (f addrFunc) Addr(ctx context.Context) (string, error) { return f(ctx) }

type portForward struct {
	bin     string
	argv    []string
	cancel  context.CancelFunc
	done    chan struct{}
	mu      sync.Mutex
	addr    string
	changed chan struct{}
	lastErr string
}

var rePortForwardLine = regexp.MustCompile(`Forwarding from 127\.0\.0\.1:(\d+) ->`)

func startPortForward(kubectlBin, kubeContext, namespace, target string, remotePort int) (*portForward, error) {
	if _, err := exec.LookPath(kubectlBin); err != nil {
		return nil, fmt.Errorf("port-forward %s/%s: %w", namespace, target, err)
	}
	var argv []string
	if strings.TrimSpace(kubeContext) != "" {
		argv = append(argv, "--context="+strings.TrimSpace(kubeContext))
	}
	argv = append(argv, "-n", namespace, "port-forward", "--address=127.0.0.1", target, fmt.Sprintf(":%d", remotePort))
	ctx, cancel := context.WithCancel(context.Background())
	p := &portForward{
		bin:     kubectlBin,
		argv:    argv,
		cancel:  cancel,
		done:    make(chan struct{}),
		changed: make(chan struct{}),
	}
	go p.loop(ctx)
	return p, nil
}

func (p *portForward) setAddr(addr, errText string) {
	p.mu.Lock()
	p.addr = addr
	if errText != "" {
		p.lastErr = errText
	}
	close(p.changed)
	p.changed = make(chan struct{})
	p.mu.Unlock()
}

func (p *portForward) loop(ctx context.Context) {
	defer close(p.done)
	backoff := 250 * time.Millisecond
	for ctx.Err() == nil {
		cmd := exec.CommandContext(ctx, p.bin, p.argv...)
		bindChildToParent(cmd)
		stdout, err := cmd.StdoutPipe()
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err == nil {
			err = cmd.Start()
		}
		if err == nil {
			sc := bufio.NewScanner(stdout)
			for sc.Scan() {
				if m := rePortForwardLine.FindStringSubmatch(sc.Text()); m != nil {
					p.setAddr("127.0.0.1:"+m[1], "")
					backoff = 250 * time.Millisecond
				}
			}
			err = cmd.Wait()
		}
		p.setAddr("", fmt.Sprintf("%v: %s", err, strings.TrimSpace(stderr.String())))
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
}

func (p *portForward) Addr(ctx context.Context) (string, error) {
	for {
		p.mu.Lock()
		addr, ch, lastErr := p.addr, p.changed, p.lastErr
		p.mu.Unlock()
		if addr != "" {
			return addr, nil
		}
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("port-forward not ready (last error: %s): %w", lastErr, ctx.Err())
		case <-p.done:
			return "", fmt.Errorf("port-forward stopped (last error: %s)", lastErr)
		case <-ch:
		}
	}
}

func (p *portForward) Close() {
	p.cancel()
	<-p.done
}

func dialForwarded(ctx context.Context, src addrSource) (net.Conn, error) {
	deadline := time.Now().Add(15 * time.Second)
	var lastErr error
	for {
		waitCtx, cancel := context.WithDeadline(ctx, deadline)
		addr, err := src.Addr(waitCtx)
		cancel()
		if err == nil {
			var d net.Dialer
			conn, dErr := d.DialContext(ctx, "tcp", addr)
			if dErr == nil {
				return conn, nil
			}
			err = dErr
		}
		lastErr = err
		if ctx.Err() != nil || time.Now().After(deadline) {
			return nil, lastErr
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

type actorRouterDialer struct {
	addr      func(ctx context.Context) (string, error)
	tlsConfig *tls.Config
	atespace  string
}

func actorDemoAgentdURL(actorName string, port int) string {
	return fmt.Sprintf("http://%s%s:%d", actorName, actorHostSuffix, port)
}

func actorFromDialAddr(address string) (string, string, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", "", err
	}
	name, ok := strings.CutSuffix(host, actorHostSuffix)
	if !ok || name == "" {
		return "", "", fmt.Errorf("address %q is not an actor URL host (*%s)", address, actorHostSuffix)
	}
	if _, err := strconv.Atoi(port); err != nil {
		return "", "", fmt.Errorf("address %q has invalid port", address)
	}
	return name, port, nil
}

func (d *actorRouterDialer) DialContext(ctx context.Context, _, address string) (net.Conn, error) {
	actor, port, err := actorFromDialAddr(address)
	if err != nil {
		return nil, err
	}
	raw, err := dialForwarded(ctx, addrFunc(d.addr))
	if err != nil {
		return nil, fmt.Errorf("dialing atenet-router: %w", err)
	}
	conn := raw
	if d.tlsConfig != nil {
		tc := tls.Client(raw, d.tlsConfig.Clone())
		if err := tc.HandshakeContext(ctx); err != nil {
			_ = raw.Close()
			return nil, fmt.Errorf("TLS handshake with atenet-router: %w", err)
		}
		conn = tc
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	} else {
		_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	}
	dest := net.JoinHostPort(actor, port)
	req := fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\n%s: %s/%s\r\n\r\n", dest, dest, ateTargetActorHeader, d.atespace, actor)
	if _, err := io.WriteString(conn, req); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("writing CONNECT for %s: %w", dest, err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("reading CONNECT response for %s: %w", dest, err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		_ = resp.Body.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("atenet-router rejected CONNECT %s: %s: %s", dest, resp.Status, strings.TrimSpace(string(body)))
	}
	_ = conn.SetDeadline(time.Time{})
	return &routerTunnelConn{Conn: conn, r: br}, nil
}

type routerTunnelConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *routerTunnelConn) Read(p []byte) (int, error) { return c.r.Read(p) }

func newActorHTTPClient(d *actorRouterDialer) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy:               nil,
			DialContext:         d.DialContext,
			MaxIdleConns:        1024,
			MaxIdleConnsPerHost: 4,
			IdleConnTimeout:     45 * time.Second,
			ForceAttemptHTTP2:   false,
		},
	}
}

func checkHTTPReadyWith(ctx context.Context, client *http.Client, targetURL string) bool {
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
	if err != nil {
		return false
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}

func fetchDemoAgentdStatusWith(ctx context.Context, client *http.Client, baseURL string) (DemoAgentdTaskStatus, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/status", nil)
	if err != nil {
		return DemoAgentdTaskStatus{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return DemoAgentdTaskStatus{}, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return DemoAgentdTaskStatus{}, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return DemoAgentdTaskStatus{}, fmt.Errorf("GET /status HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var st DemoAgentdTaskStatus
	if err := json.Unmarshal(raw, &st); err != nil {
		return DemoAgentdTaskStatus{}, err
	}
	return st, nil
}

func actorTemplateFromDoc(doc map[string]any) (*substratev1.ActorTemplate, error) {
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	tpl := &substratev1.ActorTemplate{}
	if err := protojson.Unmarshal(raw, tpl); err != nil {
		return nil, fmt.Errorf("ActorTemplate document does not match Control API: %w", err)
	}
	return tpl, nil
}

func egressRulesFromDoc(rules []map[string]any) ([]*substratev1.EgressRule, error) {
	raw, err := json.Marshal(map[string]any{"rules": rules})
	if err != nil {
		return nil, err
	}
	policy := &substratev1.EgressPolicy{}
	if err := protojson.Unmarshal(raw, policy); err != nil {
		return nil, fmt.Errorf("EgressPolicy rules do not match Control API: %w", err)
	}
	return policy.GetRules(), nil
}
