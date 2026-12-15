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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	substratev1 "jjserver.io/jjserver/tests/modality_matrix/internal/wireproto/substrate/v1"
)

// fakeControl is an in-process Substrate Control API that records calls.
type fakeControl struct {
	substratev1.UnimplementedControlServer

	mu            sync.Mutex
	calls         []string
	resumeState   substratev1.ActorState
	getBeforeRun  int // GetActor returns RESUMING this many times, then RUNNING
	gets          map[string]int
	policyExists  bool
	nodes         []string
	nodeIdx       int
	assigned      map[string]string
	templates     []*substratev1.ActorTemplate
	policies      map[string]*substratev1.EgressPolicy
	deletedActors []string
}

func newFakeControl() *fakeControl {
	return &fakeControl{
		resumeState: substratev1.ActorState_ACTOR_STATE_RUNNING,
		gets:        map[string]int{},
		assigned:    map[string]string{},
		policies:    map[string]*substratev1.EgressPolicy{},
	}
}

func (f *fakeControl) record(s string) {
	f.mu.Lock()
	f.calls = append(f.calls, s)
	f.mu.Unlock()
}

func (f *fakeControl) callList() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func (f *fakeControl) DeleteActorTemplate(_ context.Context, r *substratev1.DeleteActorTemplateRequest) (*substratev1.ActorTemplate, error) {
	f.record("DeleteActorTemplate " + r.GetActorTemplate().GetName())
	return nil, status.Error(codes.NotFound, "no template")
}

func (f *fakeControl) CreateActorTemplate(_ context.Context, r *substratev1.CreateActorTemplateRequest) (*substratev1.ActorTemplate, error) {
	f.record("CreateActorTemplate " + r.GetActorTemplate().GetMetadata().GetName())
	f.mu.Lock()
	f.templates = append(f.templates, r.GetActorTemplate())
	f.mu.Unlock()
	return r.GetActorTemplate(), nil
}

func (f *fakeControl) CreateActor(_ context.Context, r *substratev1.CreateActorRequest) (*substratev1.Actor, error) {
	f.record("CreateActor " + r.GetActor().GetMetadata().GetName() + " template=" + r.GetActor().GetActorTemplate().GetName())
	return r.GetActor(), nil
}

func (f *fakeControl) CreateActorEgressPolicy(_ context.Context, r *substratev1.CreateActorEgressPolicyRequest) (*substratev1.EgressPolicy, error) {
	f.record("CreateActorEgressPolicy " + r.GetActor().GetName())
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.policyExists {
		return nil, status.Error(codes.AlreadyExists, "exists")
	}
	f.policies[r.GetActor().GetName()] = r.GetEgressPolicy()
	return r.GetEgressPolicy(), nil
}

func (f *fakeControl) GetActorEgressPolicy(_ context.Context, r *substratev1.GetActorEgressPolicyRequest) (*substratev1.EgressPolicy, error) {
	f.record("GetActorEgressPolicy " + r.GetActor().GetName())
	return &substratev1.EgressPolicy{Metadata: &substratev1.ResourceMetadata{Name: "default", Uid: "u1", Version: 7}}, nil
}

func (f *fakeControl) UpdateActorEgressPolicy(_ context.Context, r *substratev1.UpdateActorEgressPolicyRequest) (*substratev1.EgressPolicy, error) {
	f.record(fmt.Sprintf("UpdateActorEgressPolicy %s uid=%s version=%d", r.GetActor().GetName(), r.GetEgressPolicy().GetMetadata().GetUid(), r.GetEgressPolicy().GetMetadata().GetVersion()))
	return r.GetEgressPolicy(), nil
}

func (f *fakeControl) ResumeActor(_ context.Context, r *substratev1.ResumeActorRequest) (*substratev1.ResumeActorResponse, error) {
	name := r.GetActor().GetName()
	f.record("ResumeActor " + name)
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.nodes) > 0 {
		f.assigned[name] = f.nodes[f.nodeIdx%len(f.nodes)]
		f.nodeIdx++
	}
	return &substratev1.ResumeActorResponse{Actor: &substratev1.Actor{
		Metadata: &substratev1.ResourceMetadata{Name: name},
		Status:   &substratev1.ActorStatus{State: f.resumeState},
	}, Resumed: true}, nil
}

func (f *fakeControl) GetActor(_ context.Context, r *substratev1.GetActorRequest) (*substratev1.Actor, error) {
	name := r.GetActor().GetName()
	f.record("GetActor " + name)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gets[name]++
	st := substratev1.ActorState_ACTOR_STATE_RUNNING
	if f.gets[name] <= f.getBeforeRun {
		st = substratev1.ActorState_ACTOR_STATE_RESUMING
	}
	return &substratev1.Actor{
		Metadata: &substratev1.ResourceMetadata{Name: name},
		Status:   &substratev1.ActorStatus{State: st, AssignedNode: f.assigned[name]},
	}, nil
}

func (f *fakeControl) DeleteActor(_ context.Context, r *substratev1.DeleteActorRequest) (*substratev1.Actor, error) {
	f.record("DeleteActor " + r.GetActor().GetName())
	f.mu.Lock()
	f.deletedActors = append(f.deletedActors, r.GetActor().GetName())
	f.mu.Unlock()
	return &substratev1.Actor{}, nil
}

func startFakeControl(t *testing.T, f *fakeControl) substratev1.ControlClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	substratev1.RegisterControlServer(srv, f)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return substratev1.NewControlClient(conn)
}

// fakeDemoAgentd emulates demo-agentd: IDLE until /run, then COMPLETED with MATRIX_BOOT_NS.
type fakeDemoAgentd struct {
	mu    sync.Mutex
	ran   map[string]bool
	hosts []string
}

func (a *fakeDemoAgentd) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	a.hosts = append(a.hosts, r.Host)
	actor := strings.Split(r.Host, ".")[0]
	ran := a.ran[actor]
	a.mu.Unlock()
	switch r.URL.Path {
	case "/healthz":
		_, _ = io.WriteString(w, `{"status":"ok"}`)
	case "/status":
		if ran {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"task_id": actor, "state": "COMPLETED", "exit_code": 0,
				"output": fmt.Sprintf("MATRIX_BOOT_NS=%d\nok\n", time.Now().UnixNano()),
			})
			return
		}
		_, _ = io.WriteString(w, `{"state":"IDLE"}`)
	case "/run":
		a.mu.Lock()
		a.ran[actor] = true
		a.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"state":"RUNNING"}`)
	default:
		http.NotFound(w, r)
	}
}

// fakeRouter is a plain-TCP CONNECT proxy in front of fakeDemoAgentd that records
// the CONNECT target and ate-target-actor header.
type fakeRouter struct {
	mu       sync.Mutex
	connects []string
	reject   bool
}

func startFakeRouter(t *testing.T, fr *fakeRouter, upstream string) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				br := bufio.NewReader(c)
				req, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				fr.mu.Lock()
				fr.connects = append(fr.connects, req.Method+" "+req.Host+" "+req.Header.Get(ateTargetActorHeader))
				reject := fr.reject
				fr.mu.Unlock()
				if reject || req.Method != http.MethodConnect {
					_, _ = io.WriteString(c, "HTTP/1.1 403 Forbidden\r\nContent-Length: 6\r\n\r\ndenied")
					return
				}
				up, err := net.Dial("tcp", upstream)
				if err != nil {
					return
				}
				defer up.Close()
				_, _ = io.WriteString(c, "HTTP/1.1 200 OK\r\n\r\n")
				go func() { _, _ = io.Copy(up, br) }()
				_, _ = io.Copy(c, up)
			}(c)
		}
	}()
	return lis.Addr().String()
}

func (fr *fakeRouter) connectList() []string {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	return slices.Clone(fr.connects)
}

type grpcHarness struct {
	ctl        *fakeControl
	router     *fakeRouter
	demoAgentd *fakeDemoAgentd
	l          *SubstrateLauncher
}

func newGRPCHarness(t *testing.T, cfg SubstrateLauncherConfig) *grpcHarness {
	t.Helper()
	h := &grpcHarness{ctl: newFakeControl(), router: &fakeRouter{}, demoAgentd: &fakeDemoAgentd{ran: map[string]bool{}}}
	agentSrv := httptest.NewServer(h.demoAgentd)
	t.Cleanup(agentSrv.Close)
	routerAddr := startFakeRouter(t, h.router, strings.TrimPrefix(agentSrv.URL, "http://"))
	if cfg.AgentAtespace == "" {
		cfg.AgentAtespace = "jj-server-agents"
	}
	cfg.ControlPlaneClient = ControlPlaneGRPC
	// Any kubectl/kubectl-ate invocation fails the test: the gRPC path must not fork them.
	cfg.KubectlBin = "/nonexistent/kubectl"
	cfg.KubectlAteBin = "/nonexistent/kubectl-ate"
	l, err := NewSubstrateLauncher(cfg)
	if err != nil {
		t.Fatal(err)
	}
	l.ctl = startFakeControl(t, h.ctl)
	l.agentHTTP = newActorHTTPClient(&actorRouterDialer{
		addr:     func(context.Context) (string, error) { return routerAddr, nil },
		atespace: cfg.AgentAtespace,
	})
	h.l = l
	return h
}

func TestNewSubstrateLauncherControlPlaneDefault(t *testing.T) {
	l, err := NewSubstrateLauncher(SubstrateLauncherConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if got := l.ControlPlaneClient(); got != ControlPlaneGRPC {
		t.Errorf("default ControlPlaneClient = %q, want %q", got, ControlPlaneGRPC)
	}
	if _, err := NewSubstrateLauncher(SubstrateLauncherConfig{ControlPlaneClient: "ssh"}); err == nil {
		t.Error("unknown control plane client accepted")
	}
	if _, err := NewSubstrateLauncher(SubstrateLauncherConfig{PrepullActors: -1}); err == nil {
		t.Error("negative PrepullActors accepted")
	}
}

func TestSubstrateSpecDocsMatchControlAPI(t *testing.T) {
	l, err := NewSubstrateLauncher(SubstrateLauncherConfig{TemplateName: "mx-t", AgentImage: "example/agent@sha256:abc", SystemNamespace: "jj-server-system"})
	if err != nil {
		t.Fatal(err)
	}
	tpl, err := actorTemplateFromDoc(l.actorTemplateDoc())
	if err != nil {
		t.Fatalf("actorTemplateFromDoc: %v", err)
	}
	if got := tpl.GetContainers()[0].GetImage(); got != "example/agent@sha256:abc" {
		t.Errorf("image = %q", got)
	}
	if got := tpl.GetContainers()[0].GetWakeupProbe().GetHttpGet().GetPort(); got != DefaultDemoAgentdPort {
		t.Errorf("wakeupProbe port = %d", got)
	}
	if got := tpl.GetSnapshotConfig().GetPreferredFidelity(); got != substratev1.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS {
		t.Errorf("fidelity = %v", got)
	}
	if got := tpl.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode(); got != substratev1.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_ENABLED {
		t.Errorf("golden mode = %v", got)
	}
	if got := tpl.GetWorkerSelector().GetMatchLabels()["jj-server/workload"]; got != "agents" {
		t.Errorf("worker selector = %q", got)
	}
	if tpl.GetResources().GetLimits().GetCpuMillicores() != 1000 || tpl.GetResources().GetLimits().GetMemoryBytes() != 1280*1024*1024 {
		t.Errorf("limits = %v", tpl.GetResources().GetLimits())
	}
	if len(tpl.GetVolumes()) != 2 || tpl.GetVolumes()[0].GetDurableDir() == nil || tpl.GetVolumes()[1].GetSystemInfo() == nil {
		t.Errorf("volumes = %v", tpl.GetVolumes())
	}
	rules, err := egressRulesFromDoc(l.egressRuleDocs())
	if err != nil {
		t.Fatalf("egressRulesFromDoc: %v", err)
	}
	if len(rules) != 3 {
		t.Fatalf("rules = %d, want 3", len(rules))
	}
	r0 := rules[0].GetHttp()
	if r0.GetHostnames()[0] != "jj-server.jj-server-system.svc.cluster.local" || r0.GetPorts().GetNumbers()[0] != 50051 {
		t.Errorf("rule0 = %v", r0)
	}
	jwt := r0.GetEffects().GetReplaceHeaders()[0].GetActorJwt()
	if jwt.GetAudiences()[0] != "jj-server" || jwt.GetExpirationSeconds() != 900 {
		t.Errorf("actorJwt = %v", jwt)
	}
	if _, err := actorTemplateFromDoc(map[string]any{"bogusField": 1}); err == nil {
		t.Error("unknown template field accepted")
	}
}

func TestSubstrateGRPCPrepareAndRun(t *testing.T) {
	h := newGRPCHarness(t, SubstrateLauncherConfig{TemplateName: "mx-ut", AgentImage: "example/agent:v1", WorkDir: t.TempDir()})
	ctx := context.Background()
	if err := h.l.Prepare(ctx); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if h.l.TemplatePrimeMs() <= 0 {
		t.Errorf("TemplatePrimeMs = %v", h.l.TemplatePrimeMs())
	}
	prep := h.ctl.callList()
	wantPrep := []string{
		"DeleteActorTemplate mx-ut",
		"CreateActorTemplate mx-ut",
		"CreateActor mx-ut-prime template=mx-ut",
		"CreateActorEgressPolicy mx-ut-prime",
		"ResumeActor mx-ut-prime",
		"DeleteActor mx-ut-prime",
	}
	if !slices.Equal(prep, wantPrep) {
		t.Fatalf("Prepare calls =\n%s\nwant\n%s", strings.Join(prep, "\n"), strings.Join(wantPrep, "\n"))
	}

	out := h.l.Run(ctx, SandboxRequest{Name: "mx-ut-w00", Script: "echo ok", Timeout: 30 * time.Second})
	if out.Err != nil {
		t.Fatalf("Run: %v", out.Err)
	}
	if !out.PolicyVerified || !strings.Contains(out.PolicyDetail, "client=grpc") {
		t.Errorf("policy verified=%v detail=%q", out.PolicyVerified, out.PolicyDetail)
	}
	if out.ResumeOnlyMs <= 0 || out.BootMs <= 0 || out.ResumeToExecMs <= 0 {
		t.Errorf("timings resume_only=%v boot=%v resume_to_exec=%v", out.ResumeOnlyMs, out.BootMs, out.ResumeToExecMs)
	}
	if out.ResumeOnlyMs > out.BootMs {
		t.Errorf("resume_only %v > boot %v: boot must start before create", out.ResumeOnlyMs, out.BootMs)
	}
	all := h.ctl.callList()
	runCalls := all[len(wantPrep):]
	wantRun := []string{
		"CreateActor mx-ut-w00 template=mx-ut",
		"CreateActorEgressPolicy mx-ut-w00",
		"ResumeActor mx-ut-w00",
		"DeleteActor mx-ut-w00",
	}
	if !slices.Equal(runCalls, wantRun) {
		t.Errorf("Run calls (ResumeActor already RUNNING, so no GetActor) =\n%s\nwant\n%s", strings.Join(runCalls, "\n"), strings.Join(wantRun, "\n"))
	}
	for _, c := range h.router.connectList() {
		if c != "CONNECT mx-ut-w00:8090 jj-server-agents/mx-ut-w00" {
			t.Errorf("router CONNECT = %q", c)
		}
	}
	if len(h.router.connectList()) == 0 {
		t.Error("demo-agentd traffic did not go through the router CONNECT tunnel")
	}
}

func TestSubstrateGRPCResumeNotRunningPolls(t *testing.T) {
	h := newGRPCHarness(t, SubstrateLauncherConfig{TemplateName: "mx-ut", WorkDir: t.TempDir()})
	h.ctl.resumeState = substratev1.ActorState_ACTOR_STATE_RESUMING
	h.ctl.getBeforeRun = 1
	out := h.l.Run(context.Background(), SandboxRequest{Name: "mx-ut-w01", Script: "true", Timeout: 30 * time.Second})
	if out.Err != nil {
		t.Fatalf("Run: %v", out.Err)
	}
	h.ctl.mu.Lock()
	gets := h.ctl.gets["mx-ut-w01"]
	h.ctl.mu.Unlock()
	if gets != 2 {
		t.Errorf("GetActor polls = %d, want 2 (RESUMING then RUNNING)", gets)
	}
	if out.ResumeOnlyMs < 200 {
		t.Errorf("ResumeOnlyMs = %v, want >= one 250 ms poll interval", out.ResumeOnlyMs)
	}
}

func TestSubstrateGRPCCrashedResumeFails(t *testing.T) {
	h := newGRPCHarness(t, SubstrateLauncherConfig{TemplateName: "mx-ut", WorkDir: t.TempDir()})
	h.ctl.resumeState = substratev1.ActorState_ACTOR_STATE_CRASHED
	out := h.l.Run(context.Background(), SandboxRequest{Name: "mx-ut-w02", Script: "true", Timeout: 10 * time.Second})
	if out.Err == nil || !strings.Contains(out.Err.Error(), "ACTOR_STATE_CRASHED") {
		t.Fatalf("Run err = %v, want crashed", out.Err)
	}
}

func TestSubstrateGRPCEgressPolicyAlreadyExistsUpdates(t *testing.T) {
	h := newGRPCHarness(t, SubstrateLauncherConfig{TemplateName: "mx-ut", WorkDir: t.TempDir()})
	h.ctl.policyExists = true
	verified, detail, err := h.l.applyEgressPolicy(context.Background(), "mx-ut-w03")
	if err != nil {
		t.Fatal(err)
	}
	if !verified || !strings.Contains(detail, "action=update") {
		t.Errorf("verified=%v detail=%q", verified, detail)
	}
	if !slices.Contains(h.ctl.callList(), "UpdateActorEgressPolicy mx-ut-w03 uid=u1 version=7") {
		t.Errorf("calls = %v", h.ctl.callList())
	}
}

func TestSubstrateGRPCRouterRejectFailsReadiness(t *testing.T) {
	h := newGRPCHarness(t, SubstrateLauncherConfig{TemplateName: "mx-ut", WorkDir: t.TempDir()})
	h.router.reject = true
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if _, _, _, err := h.l.openActorProxy(ctx, "mx-ut-w04"); err == nil {
		t.Fatal("openActorProxy succeeded through a rejecting router")
	}
}

func TestSubstrateGRPCPrepullRecordsNodes(t *testing.T) {
	h := newGRPCHarness(t, SubstrateLauncherConfig{TemplateName: "mx-ut", AgentImage: "example/agent:v1", WorkDir: t.TempDir(), PrepullActors: 3})
	h.ctl.nodes = []string{"node-b", "node-a"}
	if err := h.l.Prepare(context.Background()); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if h.l.ImagePrepullMs() <= 0 || h.l.ImagePrepullActors() != 3 {
		t.Errorf("prepull ms=%v actors=%d", h.l.ImagePrepullMs(), h.l.ImagePrepullActors())
	}
	if got := h.l.ImagePrepullNodes(); !slices.Equal(got, []string{"node-a", "node-b"}) {
		t.Errorf("prepull nodes = %v", got)
	}
	h.ctl.mu.Lock()
	deleted := slices.Clone(h.ctl.deletedActors)
	h.ctl.mu.Unlock()
	for i := 0; i < 3; i++ {
		if name := fmt.Sprintf("mx-ut-pp%02d", i); !slices.Contains(deleted, name) {
			t.Errorf("prepull actor %s not deleted (deleted=%v)", name, deleted)
		}
	}
}

func TestActorFromDialAddr(t *testing.T) {
	if a, p, err := actorFromDialAddr("mx-sl-w00.actor.invalid:8090"); err != nil || a != "mx-sl-w00" || p != "8090" {
		t.Errorf("got %q %q %v", a, p, err)
	}
	for _, bad := range []string{"127.0.0.1:8090", ".actor.invalid:8090", "x.actor.invalid"} {
		if _, _, err := actorFromDialAddr(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	if got := actorDemoAgentdURL("mx-a", 8090); got != "http://mx-a.actor.invalid:8090" {
		t.Errorf("actorDemoAgentdURL = %q", got)
	}
}

func fakeJWT(exp time.Time) string {
	enc := base64.RawURLEncoding
	payload, _ := json.Marshal(map[string]any{"exp": exp.Unix(), "aud": []string{ateAPIServerName}})
	return enc.EncodeToString([]byte(`{"alg":"RS256"}`)) + "." + enc.EncodeToString(payload) + ".sig"
}

func TestATETokenSourceCachesAndRefreshes(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	mints := 0
	ts := &ateTokenSource{
		now: func() time.Time { return now },
		mint: func(context.Context) (string, error) {
			mints++
			return fakeJWT(now.Add(time.Hour)), nil
		},
	}
	md, err := ts.GetRequestMetadata(context.Background())
	if err != nil || !strings.HasPrefix(md["authorization"], "Bearer ") {
		t.Fatalf("md=%v err=%v", md, err)
	}
	now = now.Add(45 * time.Minute)
	_, _ = ts.get(context.Background())
	if mints != 1 {
		t.Errorf("mints after 45 min = %d, want 1 (cached)", mints)
	}
	now = now.Add(6 * time.Minute)
	_, _ = ts.get(context.Background())
	if mints != 2 {
		t.Errorf("mints inside refresh margin = %d, want 2", mints)
	}
	if !ts.RequireTransportSecurity() {
		t.Error("token must require transport security")
	}
	if _, err := jwtExpiry("not-a-jwt"); err == nil {
		t.Error("non-JWT accepted")
	}
}

func selfSignedPEM(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "servicedns"}, NotBefore: time.Now(), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func TestParseServiceDNSRoots(t *testing.T) {
	pemText := selfSignedPEM(t)
	list := func(signer, bundle string) []byte {
		raw, _ := json.Marshal(map[string]any{"items": []any{map[string]any{
			"metadata": map[string]any{"name": "b1"},
			"spec":     map[string]any{"signerName": signer, "trustBundle": bundle},
		}}})
		return raw
	}
	if _, err := parseServiceDNSRoots(list(serviceDNSSignerName, pemText)); err != nil {
		t.Errorf("valid bundle: %v", err)
	}
	if _, err := parseServiceDNSRoots(list(podIdentitySignerName, pemText)); err == nil {
		t.Error("bundle for another signer accepted")
	}
	if _, err := parseServiceDNSRoots(list(serviceDNSSignerName, "garbage")); err == nil {
		t.Error("bundle without certificates accepted")
	}
}

func TestPodCertificateRequestManifestAndStatus(t *testing.T) {
	raw, err := podCertificateRequestManifest("certificates.k8s.io/v1", []byte{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Kind     string `json:"kind"`
		Metadata struct {
			GenerateName string `json:"generateName"`
			Namespace    string `json:"namespace"`
		} `json:"metadata"`
		Spec map[string]any `json:"spec"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Kind != "PodCertificateRequest" || doc.Metadata.Namespace != ateSystemNamespace || doc.Metadata.GenerateName != routerCertRequester+"-" {
		t.Errorf("doc = %+v", doc)
	}
	if doc.Spec["signerName"] != podIdentitySignerName || doc.Spec["serviceAccountName"] != atenetClientSA || doc.Spec["stubPKCS10Request"] != "AQID" {
		t.Errorf("spec = %v", doc.Spec)
	}
	if _, done, err := parsePodCertificateRequestStatus([]byte(`{"status":{}}`)); done || err != nil {
		t.Errorf("pending: done=%v err=%v", done, err)
	}
	if chain, done, err := parsePodCertificateRequestStatus([]byte(`{"status":{"conditions":[{"type":"Issued","status":"True"}],"certificateChain":"PEM"}}`)); !done || err != nil || chain != "PEM" {
		t.Errorf("issued: chain=%q done=%v err=%v", chain, done, err)
	}
	if _, done, err := parsePodCertificateRequestStatus([]byte(`{"status":{"conditions":[{"type":"Denied","status":"True","reason":"Nope"}]}}`)); !done || err == nil {
		t.Errorf("denied: done=%v err=%v", done, err)
	}
}

func TestPortForwardLineParse(t *testing.T) {
	m := rePortForwardLine.FindStringSubmatch("Forwarding from 127.0.0.1:41235 -> 443")
	if len(m) != 2 || m[1] != "41235" {
		t.Errorf("match = %v", m)
	}
	if rePortForwardLine.MatchString("Forwarding from [::1]:41235 -> 443") {
		t.Error("IPv6 line must not be used (port-forward binds --address=127.0.0.1)")
	}
}
