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

package substrate_test

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"jjserver.io/jjserver/demo-harness/demo-subagent-broker/internal/substrate"
	substratev1 "jjserver.io/jjserver/demo-harness/demo-subagent-broker/internal/substrate/wireproto"
)

type fakeControlServer struct {
	substratev1.UnimplementedControlServer
	mu       sync.Mutex
	actors   map[string]*substratev1.Actor
	policies map[string]*substratev1.EgressPolicy
}

func newFakeControlServer() *fakeControlServer {
	return &fakeControlServer{
		actors:   make(map[string]*substratev1.Actor),
		policies: make(map[string]*substratev1.EgressPolicy),
	}
}

func (s *fakeControlServer) CreateActor(_ context.Context, req *substratev1.CreateActorRequest) (*substratev1.Actor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := req.GetActor().GetMetadata().GetAtespace() + "/" + req.GetActor().GetMetadata().GetName()
	a := &substratev1.Actor{
		Metadata: &substratev1.ResourceMetadata{
			Atespace: req.GetActor().GetMetadata().GetAtespace(),
			Name:     req.GetActor().GetMetadata().GetName(),
			Uid:      "uid-" + req.GetActor().GetMetadata().GetName(),
			Version:  1,
		},
		ActorTemplate: req.GetActor().GetActorTemplate(),
		Status:        &substratev1.ActorStatus{State: substratev1.ActorState_ACTOR_STATE_SUSPENDED},
	}
	s.actors[key] = a
	return a, nil
}

func (s *fakeControlServer) GetActor(_ context.Context, req *substratev1.GetActorRequest) (*substratev1.Actor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := req.GetActor().GetAtespace() + "/" + req.GetActor().GetName()
	a, ok := s.actors[key]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "actor %s not found", key)
	}
	return a, nil
}

func (s *fakeControlServer) ResumeActor(_ context.Context, req *substratev1.ResumeActorRequest) (*substratev1.ResumeActorResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := req.GetActor().GetAtespace() + "/" + req.GetActor().GetName()
	a, ok := s.actors[key]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "actor %s not found", key)
	}
	a.Status = &substratev1.ActorStatus{State: substratev1.ActorState_ACTOR_STATE_RUNNING}
	return &substratev1.ResumeActorResponse{Actor: a, Resumed: true}, nil
}

func (s *fakeControlServer) DeleteActor(_ context.Context, req *substratev1.DeleteActorRequest) (*substratev1.Actor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := req.GetActor().GetAtespace() + "/" + req.GetActor().GetName()
	a, ok := s.actors[key]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "actor %s not found", key)
	}
	delete(s.actors, key)
	return a, nil
}

func (s *fakeControlServer) CreateActorEgressPolicy(_ context.Context, req *substratev1.CreateActorEgressPolicyRequest) (*substratev1.EgressPolicy, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := req.GetActor().GetAtespace() + "/" + req.GetActor().GetName()
	if _, exists := s.policies[key]; exists {
		return nil, status.Errorf(codes.AlreadyExists, "policy already exists")
	}
	pol := &substratev1.EgressPolicy{
		Metadata: &substratev1.ResourceMetadata{
			Atespace: req.GetActor().GetAtespace(),
			Name:     req.GetEgressPolicy().GetMetadata().GetName(),
			Uid:      "pol-" + req.GetActor().GetName(),
			Version:  1,
		},
		Rules: req.GetEgressPolicy().GetRules(),
	}
	s.policies[key] = pol
	return pol, nil
}

func (s *fakeControlServer) GetActorEgressPolicy(_ context.Context, req *substratev1.GetActorEgressPolicyRequest) (*substratev1.EgressPolicy, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := req.GetActor().GetAtespace() + "/" + req.GetActor().GetName()
	pol, ok := s.policies[key]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "policy not found")
	}
	return pol, nil
}

func (s *fakeControlServer) UpdateActorEgressPolicy(_ context.Context, req *substratev1.UpdateActorEgressPolicyRequest) (*substratev1.EgressPolicy, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := req.GetActor().GetAtespace() + "/" + req.GetActor().GetName()
	pol := req.GetEgressPolicy()
	pol.Metadata.Version++
	s.policies[key] = pol
	return pol, nil
}

func TestGRPCControlClientLifecycle(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() failed: %v", err)
	}
	gs := grpc.NewServer()
	substratev1.RegisterControlServer(gs, newFakeControlServer())
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.GracefulStop)

	client, err := substrate.Dial(substrate.DialOptions{
		Endpoint:  lis.Addr().String(),
		Plaintext: true,
	})
	if err != nil {
		t.Fatalf("substrate.Dial() failed: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	ctx := t.Context()
	actor, err := client.CreateActor(ctx, "jj-server-agents", "sub-test-1", "demo-agent-agy")
	if err != nil {
		t.Fatalf("CreateActor() failed: %v", err)
	}
	if actor.GetMetadata().GetUid() != "uid-sub-test-1" {
		t.Errorf("CreateActor() uid = %q, want %q", actor.GetMetadata().GetUid(), "uid-sub-test-1")
	}

	rules := []*substratev1.EgressRule{
		substrate.ActorJWTHTTPRule("jj-server.jj-server-system.svc.cluster.local", 50051, "jj-server", 900),
	}
	if _, err := client.CreateActorEgressPolicy(ctx, "jj-server-agents", "sub-test-1", rules); err != nil {
		t.Fatalf("CreateActorEgressPolicy(create) failed: %v", err)
	}
	// Second call exercises AlreadyExists -> Get -> Update path.
	pol, err := client.CreateActorEgressPolicy(ctx, "jj-server-agents", "sub-test-1", rules)
	if err != nil {
		t.Fatalf("CreateActorEgressPolicy(update) failed: %v", err)
	}
	if pol.GetMetadata().GetVersion() != 2 {
		t.Errorf("CreateActorEgressPolicy(update) version = %d, want 2", pol.GetMetadata().GetVersion())
	}

	resumed, err := client.ResumeActor(ctx, "jj-server-agents", "sub-test-1")
	if err != nil {
		t.Fatalf("ResumeActor() failed: %v", err)
	}
	if resumed.GetStatus().GetState() != substratev1.ActorState_ACTOR_STATE_RUNNING {
		t.Errorf("ResumeActor() state = %v, want RUNNING", resumed.GetStatus().GetState())
	}

	if err := client.DeleteActor(ctx, "jj-server-agents", "sub-test-1"); err != nil {
		t.Fatalf("DeleteActor() failed: %v", err)
	}
	// Deleting an already-deleted actor ignores NotFound.
	if err := client.DeleteActor(ctx, "jj-server-agents", "sub-test-1"); err != nil {
		t.Fatalf("DeleteActor(idempotent) failed: %v", err)
	}
}

func TestRouterClientTLSHTTPConnectMTLS(t *testing.T) {
	// Start local fake demo-agentd HTTP server.
	var lastTargetActor string
	demoAgentdSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastTargetActor = r.Header.Get(substrate.TargetActorHeader)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/healthz":
			_ = json.NewEncoder(w).Encode(substrate.HealthResponse{Status: "ok", ClientMode: "jj-lite"})
		case r.Method == http.MethodPost && r.URL.Path == "/run":
			var req substrate.RunRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			_ = json.NewEncoder(w).Encode(substrate.TaskStatus{TaskID: req.TaskID, State: substrate.AgentStateRunning})
		case r.Method == http.MethodGet && r.URL.Path == "/status":
			_ = json.NewEncoder(w).Encode(substrate.TaskStatus{State: substrate.AgentStateCompleted, Output: `{"summary":"ok"}`})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(demoAgentdSrv.Close)

	caFile, serverCert, clientBundleFile := generateTestMTLSPKI(t)

	// Start in-process mTLS HTTP CONNECT router forwarding to demoAgentdSrv.
	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		t.Fatalf("read CA file: %v", err)
	}
	clientCAPool := x509.NewCertPool()
	clientCAPool.AppendCertsFromPEM(caPEM)

	var (
		mu             sync.Mutex
		gotConnectHost string
		gotConnectAct  string
		gotClientCN    string
	)
	tlsLis, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    clientCAPool,
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("tls.Listen() failed: %v", err)
	}
	t.Cleanup(func() { _ = tlsLis.Close() })

	go func() {
		for {
			conn, err := tlsLis.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				tc := c.(*tls.Conn)
				if err := tc.Handshake(); err != nil {
					return
				}
				br := bufio.NewReader(tc)
				req, err := http.ReadRequest(br)
				if err != nil || req.Method != http.MethodConnect {
					return
				}
				mu.Lock()
				gotConnectHost = req.Host
				gotConnectAct = req.Header.Get(substrate.TargetActorHeader)
				if len(tc.ConnectionState().PeerCertificates) > 0 {
					gotClientCN = tc.ConnectionState().PeerCertificates[0].Subject.CommonName
				}
				mu.Unlock()

				upstream, err := net.Dial("tcp", strings.TrimPrefix(demoAgentdSrv.URL, "http://"))
				if err != nil {
					_, _ = io.WriteString(tc, "HTTP/1.1 502 Bad Gateway\r\n\r\n")
					return
				}
				defer upstream.Close()
				_, _ = io.WriteString(tc, "HTTP/1.1 200 Connection Established\r\n\r\n")

				done := make(chan struct{}, 2)
				go func() { _, _ = io.Copy(upstream, br); done <- struct{}{} }()
				go func() { _, _ = io.Copy(tc, upstream); done <- struct{}{} }()
				<-done
			}(conn)
		}
	}()

	rc, err := substrate.NewRouterClient(substrate.RouterConfig{
		RouterURL:      "https://" + tlsLis.Addr().String(),
		TargetPort:     8090,
		ClientCertFile: clientBundleFile,
		CAFile:         caFile,
		Retries:        1,
		RetryDelay:     10 * time.Millisecond,
		StrictStartup:  true,
	})
	if err != nil {
		t.Fatalf("NewRouterClient() failed: %v", err)
	}
	t.Cleanup(func() { _ = rc.Close() })

	health, err := rc.Health(t.Context(), "jj-server-agents", "sub-mtls-1")
	if err != nil {
		t.Fatalf("RouterClient.Health() failed: %v", err)
	}
	if health.Status != "ok" {
		t.Errorf("RouterClient.Health().Status = %q, want %q", health.Status, "ok")
	}

	st, err := rc.StartRun(t.Context(), "jj-server-agents", "sub-mtls-1", substrate.RunRequest{
		TaskID:   "t1",
		Commands: []string{"echo", "hi"},
	})
	if err != nil {
		t.Fatalf("RouterClient.StartRun() failed: %v", err)
	}
	if st.State != substrate.AgentStateRunning {
		t.Errorf("RouterClient.StartRun().State = %q, want %q", st.State, substrate.AgentStateRunning)
	}

	polled, err := rc.Status(t.Context(), "jj-server-agents", "sub-mtls-1")
	if err != nil {
		t.Fatalf("RouterClient.Status() failed: %v", err)
	}
	if polled.State != substrate.AgentStateCompleted {
		t.Errorf("RouterClient.Status().State = %q, want %q", polled.State, substrate.AgentStateCompleted)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotConnectHost != "demo-agentd:8090" {
		t.Errorf("CONNECT authority = %q, want %q", gotConnectHost, "demo-agentd:8090")
	}
	if gotConnectAct != "jj-server-agents/sub-mtls-1" || lastTargetActor != "jj-server-agents/sub-mtls-1" {
		t.Errorf("ate-target-actor = (%q, %q), want jj-server-agents/sub-mtls-1", gotConnectAct, lastTargetActor)
	}
	if gotClientCN != "demo-subagent-broker-podcert" {
		t.Errorf("mTLS client cert CN = %q, want %q", gotClientCN, "demo-subagent-broker-podcert")
	}
}

func generateTestMTLSPKI(t *testing.T) (caFile string, serverCert tls.Certificate, clientBundleFile string) {
	t.Helper()
	dir := t.TempDir()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ate-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile = filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	// Server cert for 127.0.0.1.
	srvKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caTmpl, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	srvKeyDER, _ := x509.MarshalECPrivateKey(srvKey)
	serverCert, err = tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER}),
	)
	if err != nil {
		t.Fatal(err)
	}

	// Client PodCertificate combined PEM bundle (cert + private key in one file).
	cliKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	cliTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "demo-subagent-broker-podcert"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	cliDER, err := x509.CreateCertificate(rand.Reader, cliTmpl, caTmpl, &cliKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	cliKeyDER, _ := x509.MarshalECPrivateKey(cliKey)
	bundle := append(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cliDER}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: cliKeyDER})...,
	)
	clientBundleFile = filepath.Join(dir, "credential-bundle.pem")
	if err := os.WriteFile(clientBundleFile, bundle, 0o600); err != nil {
		t.Fatal(err)
	}
	return caFile, serverCert, clientBundleFile
}
