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
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	substratev1 "jjserver.io/jjserver/demo-harness/max_parallel_bench/internal/wireproto/substrate/v1"
)

type fakeControlServer struct {
	substratev1.UnimplementedControlServer
	mu               sync.Mutex
	calls            []string
	failCreatePrefix string
	failResumePrefix string
	egressOrderOK    bool
	actors           map[string]substratev1.ActorState
	egressPolicies   map[string]*substratev1.EgressPolicy
}

func newFakeControlServer() *fakeControlServer {
	return &fakeControlServer{
		egressOrderOK:  true,
		actors:         make(map[string]substratev1.ActorState),
		egressPolicies: make(map[string]*substratev1.EgressPolicy),
	}
}

func (s *fakeControlServer) DeleteActorTemplate(_ context.Context, _ *substratev1.DeleteActorTemplateRequest) (*substratev1.ActorTemplate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, "DeleteActorTemplate")
	return nil, status.Error(codes.NotFound, "not found")
}

func (s *fakeControlServer) CreateActorTemplate(_ context.Context, req *substratev1.CreateActorTemplateRequest) (*substratev1.ActorTemplate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, "CreateActorTemplate")
	return req.GetActorTemplate(), nil
}

func (s *fakeControlServer) CreateActor(_ context.Context, req *substratev1.CreateActorRequest) (*substratev1.Actor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	name := req.GetActor().GetMetadata().GetName()
	s.calls = append(s.calls, "CreateActor:"+name)
	if s.failCreatePrefix != "" && strings.HasPrefix(name, s.failCreatePrefix) {
		return nil, status.Error(codes.ResourceExhausted, "no available worker capacity")
	}
	s.actors[name] = substratev1.ActorState_ACTOR_STATE_SUSPENDED
	return req.GetActor(), nil
}

func (s *fakeControlServer) CreateActorEgressPolicy(_ context.Context, req *substratev1.CreateActorEgressPolicyRequest) (*substratev1.EgressPolicy, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	name := req.GetActor().GetName()
	s.calls = append(s.calls, "CreateActorEgressPolicy:"+name)
	s.egressPolicies[name] = req.GetEgressPolicy()
	return req.GetEgressPolicy(), nil
}

func (s *fakeControlServer) ResumeActor(_ context.Context, req *substratev1.ResumeActorRequest) (*substratev1.ResumeActorResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	name := req.GetActor().GetName()
	s.calls = append(s.calls, "ResumeActor:"+name)
	if s.egressPolicies[name] == nil {
		s.egressOrderOK = false
	}
	if s.failResumePrefix != "" && strings.HasPrefix(name, s.failResumePrefix) {
		return nil, status.Error(codes.ResourceExhausted, "worker pool saturated")
	}
	s.actors[name] = substratev1.ActorState_ACTOR_STATE_RUNNING
	return &substratev1.ResumeActorResponse{
		Resumed: true,
		Actor: &substratev1.Actor{
			Metadata: &substratev1.ResourceMetadata{Atespace: req.GetActor().GetAtespace(), Name: name},
			Status: &substratev1.ActorStatus{
				State:        substratev1.ActorState_ACTOR_STATE_RUNNING,
				AssignedNode: "gke-workers-node-2",
			},
		},
	}, nil
}

func (s *fakeControlServer) GetActor(_ context.Context, req *substratev1.GetActorRequest) (*substratev1.Actor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	name := req.GetActor().GetName()
	return &substratev1.Actor{
		Metadata: &substratev1.ResourceMetadata{Atespace: req.GetActor().GetAtespace(), Name: name},
		Status: &substratev1.ActorStatus{
			State:        s.actors[name],
			AssignedNode: "gke-workers-node-2",
		},
	}, nil
}

func (s *fakeControlServer) DeleteActor(_ context.Context, req *substratev1.DeleteActorRequest) (*substratev1.Actor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	name := req.GetActor().GetName()
	s.calls = append(s.calls, "DeleteActor:"+name)
	delete(s.actors, name)
	return &substratev1.Actor{}, nil
}

func TestSubstrateDriverDirectGRPCAndRouterConnect(t *testing.T) {
	// Start mock Substrate gRPC Control server.
	ctlSrv := newFakeControlServer()
	ctlSrv.failCreatePrefix = "cap-fail"
	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen gRPC: %v", err)
	}
	gSrv := grpc.NewServer()
	substratev1.RegisterControlServer(gSrv, ctlSrv)
	go func() { _ = gSrv.Serve(grpcLis) }()
	defer gSrv.Stop()

	conn, err := grpc.NewClient(grpcLis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()

	// Start mock in-actor demo-agentd HTTP server.
	var (
		agentMu     sync.Mutex
		runCommands []string
		taskDone    = make(map[string]bool)
	)
	nowNs := time.Now().Add(20 * time.Millisecond).UnixNano()
	demoAgentdSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		agentMu.Lock()
		defer agentMu.Unlock()
		switch r.URL.Path {
		case "/healthz":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/status":
			if len(runCommands) == 0 {
				_, _ = w.Write([]byte(`{"state":"IDLE"}`))
				return
			}
			out := fmt.Sprintf("entrypoint.sh: client_mode=jj bin=/usr/local/bin/jj-client\nBENCH_BOOT_NS=%d\n===BENCH_JSON_BEGIN===\n{\"ok\":true}\n===BENCH_JSON_END===\n", nowNs)
			_ = json.NewEncoder(w).Encode(DemoAgentdTaskStatus{
				TaskID:   "actor-ok",
				State:    "COMPLETED",
				ExitCode: 0,
				Output:   out,
			})
		case "/run":
			var req DemoAgentdRunRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			runCommands = req.Commands
			taskDone[req.TaskID] = true
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"state":"RUNNING"}`))
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer demoAgentdSrv.Close()
	demoAgentdAddr := strings.TrimPrefix(demoAgentdSrv.URL, "http://")

	// Start mock atenet-router HTTP CONNECT proxy forwarding tunnels to demoAgentdSrv.
	var (
		routerMu      sync.Mutex
		connectHeader string
	)
	routerLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen router: %v", err)
	}
	defer routerLis.Close()
	go func() {
		for {
			clientConn, aErr := routerLis.Accept()
			if aErr != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				br := bufio.NewReader(c)
				req, rErr := http.ReadRequest(br)
				if rErr != nil || req.Method != http.MethodConnect {
					return
				}
				routerMu.Lock()
				connectHeader = req.Header.Get(ateTargetActorHeader)
				routerMu.Unlock()
				backend, bErr := net.Dial("tcp", demoAgentdAddr)
				if bErr != nil {
					return
				}
				defer backend.Close()
				_, _ = io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
				go func() { _, _ = io.Copy(backend, br) }()
				_, _ = io.Copy(c, backend)
			}(clientConn)
		}
	}()

	routerDialer := &actorRouterDialer{
		addr:     func(context.Context) (string, error) { return routerLis.Addr().String(), nil },
		atespace: "jj-server-agents",
	}

	drv, err := NewSubstrateDriver(SubstrateDriverConfig{
		AgentAtespace:   "jj-server-agents",
		SystemNamespace: "jj-server-system",
		TemplateName:    "mpb-jj-unit",
		AgentImage:      "demo-agent-jj:test",
		ControlClient:   substratev1.NewControlClient(conn),
		AgentHTTP:       newActorHTTPClient(routerDialer),
		PollInterval:    10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewSubstrateDriver: %v", err)
	}
	if drv.Mode() != TrackSubstrate || drv.ControlPlaneClient() != ControlPlaneDirectGRPC {
		t.Fatalf("unexpected mode/client: %q / %q", drv.Mode(), drv.ControlPlaneClient())
	}

	// Verify EgressPolicy omits bazel-build (bazel.enabled=false) and allows jj-server + jj-meta.
	rulesRaw, _ := json.Marshal(drv.EgressRuleDocs())
	rulesStr := string(rulesRaw)
	if !strings.Contains(rulesStr, "jj-server.jj-server-system.svc.cluster.local") || strings.Contains(rulesStr, "bazel-build") {
		t.Fatalf("unexpected EgressPolicy rules: %s", rulesStr)
	}

	if err := drv.Prepare(context.Background()); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if drv.PrimeActorCreateToRunningMs() < 0 {
		t.Fatalf("unexpected negative PrimeActorCreateToRunningMs: %v", drv.PrimeActorCreateToRunningMs())
	}

	out := drv.Run(context.Background(), WorkerRequest{
		Name:   "actor-ok",
		Image:  "demo-agent-jj:test",
		Script: "echo hello",
	})
	if out.Err != nil {
		t.Fatalf("Run actor-ok failed: %v", out.Err)
	}
	if !out.PolicyVerified || out.ScheduledNode != "gke-workers-node-2" || !VerifyEntrypointLog(out.CombinedOutput) {
		t.Fatalf("unexpected actor outcome: %+v", out)
	}
	ctlSrv.mu.Lock()
	orderOK := ctlSrv.egressOrderOK
	ctlSrv.mu.Unlock()
	if !orderOK {
		t.Fatal("policy-before-resume invariant violated")
	}
	routerMu.Lock()
	gotHdr := connectHeader
	routerMu.Unlock()
	if gotHdr != "jj-server-agents/actor-ok" {
		t.Fatalf("atenet-router ate-target-actor header=%q want %q", gotHdr, "jj-server-agents/actor-ok")
	}
	agentMu.Lock()
	cmds := append([]string(nil), runCommands...)
	agentMu.Unlock()
	if len(cmds) < 3 || cmds[0] != "/usr/local/bin/entrypoint.sh" || cmds[1] != "bash" || cmds[2] != "-c" {
		t.Fatalf("expected non-login entrypoint bash -c command, got %v", cmds)
	}

	// Capacity exhaustion maps to SchedulingFailure = true.
	capOut := drv.Run(context.Background(), WorkerRequest{
		Name:   "cap-fail-01",
		Image:  "demo-agent-jj:test",
		Script: "true",
	})
	if capOut.Err == nil || !capOut.SchedulingFailure {
		t.Fatalf("expected SchedulingFailure on ResourceExhausted, got err=%v sched=%v", capOut.Err, capOut.SchedulingFailure)
	}

	// Static check: substrate_driver.go must contain ZERO kubectl-ate invocations.
	src, err := os.ReadFile("substrate_driver.go")
	if err != nil {
		t.Fatalf("reading substrate_driver.go: %v", err)
	}
	if strings.Contains(string(src), `"kubectl-ate"`) || strings.Contains(string(src), "KubectlAte") {
		t.Fatal("substrate_driver.go must have zero kubectl-ate subprocess code paths")
	}
}

func TestSubstrateAuthAndCertHelpers(t *testing.T) {
	// Generate self-signed cert for ClusterTrustBundle and PodCertificateRequest helpers.
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test-ate"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IsCA:         true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	certPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))

	bundleJSON, _ := json.Marshal(map[string]any{
		"items": []map[string]any{
			{
				"metadata": map[string]any{"name": "servicedns-live"},
				"spec": map[string]any{
					"signerName":  serviceDNSSignerName,
					"trustBundle": certPEM,
				},
			},
		},
	})
	pool, err := parseServiceDNSRoots(bundleJSON)
	if err != nil || pool == nil {
		t.Fatalf("parseServiceDNSRoots failed: %v", err)
	}

	pcrJSON, _ := json.Marshal(map[string]any{
		"status": map[string]any{
			"certificateChain": certPEM,
			"conditions":       []map[string]any{{"type": "Issued", "status": "True"}},
		},
	})
	chain, done, err := parsePodCertificateRequestStatus(pcrJSON)
	if err != nil || !done || chain == "" {
		t.Fatalf("parsePodCertificateRequestStatus: done=%v err=%v", done, err)
	}
	tlsCert, err := tlsCertFromChain(chain, key)
	if err != nil || tlsCert.Leaf == nil {
		t.Fatalf("tlsCertFromChain: %v", err)
	}

	// JWT token source refresh test.
	exp := time.Now().Add(30 * time.Minute).Unix()
	payload, _ := json.Marshal(map[string]any{"exp": exp})
	jwtTok := "hdr." + base64.RawURLEncoding.EncodeToString(payload) + ".sig"
	mints := 0
	ts := &ateTokenSource{
		mint: func(context.Context) (string, error) {
			mints++
			return jwtTok, nil
		},
		now: func() time.Time { return time.Now() },
	}
	md1, err := ts.GetRequestMetadata(context.Background())
	if err != nil || md1["authorization"] != "Bearer "+jwtTok {
		t.Fatalf("GetRequestMetadata: md=%v err=%v", md1, err)
	}
	_, _ = ts.GetRequestMetadata(context.Background())
	if mints != 1 {
		t.Fatalf("expected cached token reuse (mints=1), got %d", mints)
	}
}
