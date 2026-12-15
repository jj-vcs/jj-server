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

package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"jjserver.io/jjserver/build/bazel-build-rbe/scheduler/bazel-build-admin/internal/proto/buildqueuestate"
	"jjserver.io/jjserver/build/bazel-build-rbe/scheduler/bazel-build-admin/internal/proto/remoteexecution"
)

type fakeWorkerEntry struct {
	key       string
	id        map[string]string
	currentOp *buildqueuestate.OperationState
}

type fakeSizeClassQueue struct {
	sizeClass uint32
	workers   map[string]*fakeWorkerEntry
	drains    map[string]map[string]string
}

type fakeBuildQueueStateServer struct {
	buildqueuestate.UnimplementedBuildQueueStateServer

	mu            sync.Mutex
	instance      string
	runnerImage   string
	queues        map[uint32]*fakeSizeClassQueue
	addDrainCalls int
	remDrainCalls int
}

func newFakeBuildQueueStateServer(smallCount, largeCount int, runnerImage string) *fakeBuildQueueStateServer {
	s := &fakeBuildQueueStateServer{
		instance:    defaultInstanceName,
		runnerImage: runnerImage,
		queues: map[uint32]*fakeSizeClassQueue{
			1: {
				sizeClass: 1,
				workers:   make(map[string]*fakeWorkerEntry, smallCount),
				drains:    make(map[string]map[string]string),
			},
			8: {
				sizeClass: 8,
				workers:   make(map[string]*fakeWorkerEntry, largeCount),
				drains:    make(map[string]map[string]string),
			},
		},
	}
	for i := 0; i < smallCount; i++ {
		node := fmt.Sprintf("gke-jj-server-build-%02d", i/15)
		pod := fmt.Sprintf("bazel-build-worker-%03d", i)
		s.upsertWorkerLocked(1, map[string]string{"node": node, "pod": pod}, nil)
	}
	for i := 0; i < largeCount; i++ {
		node := fmt.Sprintf("gke-jj-server-build-large-%02d", i/2)
		pod := fmt.Sprintf("bazel-build-worker-large-%02d", i)
		s.upsertWorkerLocked(8, map[string]string{"node": node, "pod": pod}, nil)
	}
	return s
}

func canonicalWorkerKey(id map[string]string) string {
	b, _ := json.Marshal(id)
	return string(b)
}

func (s *fakeBuildQueueStateServer) upsertWorkerLocked(sc uint32, id map[string]string, op *buildqueuestate.OperationState) {
	cp := make(map[string]string, len(id))
	for k, v := range id {
		cp[k] = v
	}
	key := canonicalWorkerKey(cp)
	s.queues[sc].workers[key] = &fakeWorkerEntry{
		key:       key,
		id:        cp,
		currentOp: op,
	}
}

func (s *fakeBuildQueueStateServer) setWorkerOperation(sc uint32, id map[string]string, opName string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := canonicalWorkerKey(id)
	w, ok := s.queues[sc].workers[key]
	if !ok {
		return
	}
	if opName == "" {
		w.currentOp = nil
	} else {
		w.currentOp = &buildqueuestate.OperationState{Name: opName}
	}
}

func (s *fakeBuildQueueStateServer) addWorker(sc uint32, id map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.upsertWorkerLocked(sc, id, nil)
}

func (s *fakeBuildQueueStateServer) isDrainedLocked(q *fakeSizeClassQueue, workerID map[string]string) bool {
	for _, pat := range q.drains {
		if workerMatchesPattern(workerID, pat) {
			return true
		}
	}
	return false
}

func (s *fakeBuildQueueStateServer) platformNameLocked() *buildqueuestate.PlatformQueueName {
	return &buildqueuestate.PlatformQueueName{
		InstanceNamePrefix: s.instance,
		Platform: &remoteexecution.Platform{
			Properties: []*remoteexecution.Platform_Property{
				{Name: "OSFamily", Value: "linux"},
				{Name: "container-image", Value: s.runnerImage},
			},
		},
	}
}

func (s *fakeBuildQueueStateServer) ListPlatformQueues(ctx context.Context, _ *emptypb.Empty) (*buildqueuestate.ListPlatformQueuesResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	sizeClasses := make([]int, 0, len(s.queues))
	for sc := range s.queues {
		sizeClasses = append(sizeClasses, int(sc))
	}
	sort.Ints(sizeClasses)

	scStates := make([]*buildqueuestate.SizeClassQueueState, 0, len(sizeClasses))
	for _, scInt := range sizeClasses {
		q := s.queues[uint32(scInt)]
		scStates = append(scStates, &buildqueuestate.SizeClassQueueState{
			SizeClass:    q.sizeClass,
			WorkersCount: uint32(len(q.workers)),
			DrainsCount:  uint32(len(q.drains)),
		})
	}
	return &buildqueuestate.ListPlatformQueuesResponse{
		PlatformQueues: []*buildqueuestate.PlatformQueueState{
			{
				Name:            s.platformNameLocked(),
				SizeClassQueues: scStates,
			},
		},
	}, nil
}

func (s *fakeBuildQueueStateServer) ListWorkers(ctx context.Context, req *buildqueuestate.ListWorkersRequest) (*buildqueuestate.ListWorkersResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	allFilter := req.GetFilter().GetAll()
	if allFilter == nil {
		return nil, status.Error(codes.InvalidArgument, "expected Filter.All")
	}
	q, ok := s.queues[allFilter.GetSizeClass()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "unknown size class %d", allFilter.GetSizeClass())
	}

	keys := make([]string, 0, len(q.workers))
	for k := range q.workers {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	startIdx := 0
	if sa := req.GetStartAfter(); sa != nil {
		afterKey := canonicalWorkerKey(sa.GetWorkerId())
		startIdx = sort.Search(len(keys), func(i int) bool {
			return keys[i] > afterKey
		})
	}

	pageSize := int(req.GetPageSize())
	if pageSize <= 0 {
		pageSize = len(keys)
	}
	endIdx := startIdx + pageSize
	if endIdx > len(keys) {
		endIdx = len(keys)
	}

	workers := make([]*buildqueuestate.WorkerState, 0, endIdx-startIdx)
	for _, k := range keys[startIdx:endIdx] {
		entry := q.workers[k]
		idCopy := make(map[string]string, len(entry.id))
		for ik, iv := range entry.id {
			idCopy[ik] = iv
		}
		var opCopy *buildqueuestate.OperationState
		if entry.currentOp != nil {
			opCopy = proto.Clone(entry.currentOp).(*buildqueuestate.OperationState)
		}
		workers = append(workers, &buildqueuestate.WorkerState{
			Id:               idCopy,
			CurrentOperation: opCopy,
			Drained:          s.isDrainedLocked(q, entry.id),
		})
	}
	return &buildqueuestate.ListWorkersResponse{
		Workers: workers,
		PaginationInfo: &buildqueuestate.PaginationInfo{
			StartIndex:   uint32(startIdx),
			TotalEntries: uint32(len(keys)),
		},
	}, nil
}

func (s *fakeBuildQueueStateServer) AddDrain(ctx context.Context, req *buildqueuestate.AddOrRemoveDrainRequest) (*emptypb.Empty, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	q, ok := s.queues[req.GetSizeClassQueueName().GetSizeClass()]
	if !ok {
		return nil, status.Error(codes.NotFound, "unknown size class queue")
	}
	pat := make(map[string]string, len(req.GetWorkerIdPattern()))
	for k, v := range req.GetWorkerIdPattern() {
		pat[k] = v
	}
	q.drains[canonicalWorkerKey(pat)] = pat
	s.addDrainCalls++
	return &emptypb.Empty{}, nil
}

func (s *fakeBuildQueueStateServer) RemoveDrain(ctx context.Context, req *buildqueuestate.AddOrRemoveDrainRequest) (*emptypb.Empty, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	q, ok := s.queues[req.GetSizeClassQueueName().GetSizeClass()]
	if !ok {
		return nil, status.Error(codes.NotFound, "unknown size class queue")
	}
	delete(q.drains, canonicalWorkerKey(req.GetWorkerIdPattern()))
	s.remDrainCalls++
	return &emptypb.Empty{}, nil
}

func (s *fakeBuildQueueStateServer) ListDrains(ctx context.Context, req *buildqueuestate.ListDrainsRequest) (*buildqueuestate.ListDrainsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	q, ok := s.queues[req.GetSizeClassQueueName().GetSizeClass()]
	if !ok {
		return nil, status.Error(codes.NotFound, "unknown size class queue")
	}
	out := make([]*buildqueuestate.DrainState, 0, len(q.drains))
	for _, pat := range q.drains {
		out = append(out, &buildqueuestate.DrainState{
			WorkerIdPattern:  pat,
			CreatedTimestamp: timestamppb.Now(),
		})
	}
	return &buildqueuestate.ListDrainsResponse{Drains: out}, nil
}

func startTestServer(t *testing.T, svc buildqueuestate.BuildQueueStateServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	srv := grpc.NewServer()
	buildqueuestate.RegisterBuildQueueStateServer(srv, svc)
	go func() {
		_ = srv.Serve(lis)
	}()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

func TestDrainWaitsForInFlightOperationsThenUndrain(t *testing.T) {
	fake := newFakeBuildQueueStateServer(240, 8, defaultRunnerImage)
	targetNode := "gke-jj-server-build-03"
	busyPod1 := map[string]string{"node": targetNode, "pod": "bazel-build-worker-045"}
	busyPod2 := map[string]string{"node": targetNode, "pod": "bazel-build-worker-046"}
	fake.setWorkerOperation(1, busyPod1, "op-uuid-1")
	fake.setWorkerOperation(1, busyPod2, "op-uuid-2")

	addr := startTestServer(t, fake)

	doneRelease := make(chan struct{})
	go func() {
		defer close(doneRelease)
		time.Sleep(45 * time.Millisecond)
		fake.setWorkerOperation(1, busyPod1, "")
		time.Sleep(30 * time.Millisecond)
		fake.setWorkerOperation(1, busyPod2, "")
	}()

	var drainOut, drainErr bytes.Buffer
	err := runCLI(context.Background(), []string{
		"drain",
		"--scheduler=" + addr,
		"--node=" + targetNode,
		"--wait=true",
		"--poll-interval=15ms",
		"--page-size=50",
		"--timeout=5s",
	}, &drainOut, &drainErr)
	if err != nil {
		t.Fatalf("drain failed: %v (stderr=%s)", err, drainErr.String())
	}
	<-doneRelease

	var summary map[string]any
	if err := json.Unmarshal(drainOut.Bytes(), &summary); err != nil {
		t.Fatalf("unmarshal drain output %q: %v", drainOut.String(), err)
	}
	if got := int(summary["matched_idle_count"].(float64)); got != 15 {
		t.Fatalf("expected 15 drained idle workers on %s, got %d", targetNode, got)
	}
	if got := int(summary["queues_updated"].(float64)); got != 2 {
		t.Fatalf("expected 2 sizeClass queues updated, got %d", got)
	}

	// Verify verify-fleet fails immediately while 15 workers on targetNode are drained.
	var vfOut, vfErr bytes.Buffer
	if err := runCLI(context.Background(), []string{
		"verify-fleet",
		"--scheduler=" + addr,
		"--expected-small=240",
		"--expected-large=8",
		"--timeout=0s",
		"--page-size=64",
	}, &vfOut, &vfErr); err == nil {
		t.Fatalf("expected verify-fleet to fail while %s is drained", targetNode)
	}

	// RemoveDrain restores all 15 workers on targetNode to undrained state.
	var undrainOut, undrainErr bytes.Buffer
	if err := runCLI(context.Background(), []string{
		"undrain",
		"--scheduler=" + addr,
		"--node=" + targetNode,
	}, &undrainOut, &undrainErr); err != nil {
		t.Fatalf("undrain failed: %v (stderr=%s)", err, undrainErr.String())
	}

	// Now verify-fleet passes across paginated ListWorkers!
	vfOut.Reset()
	vfErr.Reset()
	if err := runCLI(context.Background(), []string{
		"verify-fleet",
		"--scheduler=" + addr,
		"--expected-small=240",
		"--expected-large=8",
		"--timeout=5s",
		"--page-size=64",
	}, &vfOut, &vfErr); err != nil {
		t.Fatalf("verify-fleet after undrain failed: %v", err)
	}
	var report fleetReport
	if err := json.Unmarshal(vfOut.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal fleet report: %v", err)
	}
	if report.SmallUndrained != 240 || report.LargeUndrained != 8 {
		t.Fatalf("unexpected fleet report: %+v", report)
	}
}

func TestVerifyFleetWaitsForLateWorkerAndChecksRunnerDigest(t *testing.T) {
	fake := newFakeBuildQueueStateServer(239, 8, defaultRunnerImage)
	addr := startTestServer(t, fake)

	go func() {
		time.Sleep(40 * time.Millisecond)
		fake.addWorker(1, map[string]string{
			"node": "gke-jj-server-build-15",
			"pod":  "bazel-build-worker-239",
		})
	}()

	var out, stderr bytes.Buffer
	if err := runCLI(context.Background(), []string{
		"verify-fleet",
		"--scheduler=" + addr,
		"--instance-name-prefix=jj-server",
		"--runner-image=" + defaultRunnerImage,
		"--expected-small=240",
		"--expected-large=8",
		"--timeout=2s",
		"--poll-interval=15ms",
		"--page-size=70",
	}, &out, &stderr); err != nil {
		t.Fatalf("verify-fleet with --timeout failed: %v", err)
	}

	// Mismatched runner image digest must fail closed.
	out.Reset()
	err := runCLI(context.Background(), []string{
		"verify-fleet",
		"--scheduler=" + addr,
		"--runner-image=docker://us-central1-docker.pkg.dev/my-gcp-project/jj-server/bazel-build-runner@sha256:0000000000000000000000000000000000000000000000000000000000000000",
		"--timeout=0s",
	}, &out, &stderr)
	if err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("expected runner image mismatch error, got: %v", err)
	}
}

func TestRefusesEmptyDrainPatternWithoutExplicitFlag(t *testing.T) {
	fake := newFakeBuildQueueStateServer(10, 2, defaultRunnerImage)
	addr := startTestServer(t, fake)

	var out, stderr bytes.Buffer
	err := runCLI(context.Background(), []string{
		"drain",
		"--scheduler=" + addr,
	}, &out, &stderr)
	if err == nil || !strings.Contains(err.Error(), "--all-workers") {
		t.Fatalf("expected empty pattern refusal error, got: %v", err)
	}
}

type fakeHealthServer struct {
	grpc_health_v1.UnimplementedHealthServer
}

func (fakeHealthServer) Check(ctx context.Context, _ *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	return &grpc_health_v1.HealthCheckResponse{
		Status: grpc_health_v1.HealthCheckResponse_SERVING,
	}, nil
}

func generateTestCAPairAndServerCert(t *testing.T, dnsName string) (caPEM []byte, serverCert tls.Certificate) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "bazel-build-internal-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate server key: %v", err)
	}
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: dnsName},
		DNSNames:     []string{dnsName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create server cert: %v", err)
	}
	srvKeyDER, err := x509.MarshalECPrivateKey(srvKey)
	if err != nil {
		t.Fatalf("marshal server key: %v", err)
	}
	srvCertPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER})
	srvKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER})
	pair, err := tls.X509KeyPair(srvCertPEM, srvKeyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	return caPEM, pair
}

func TestVerifyMTLSReject(t *testing.T) {
	sni := "bazel-build-storage-0.bazel-build-storage.jj-server-build.svc.cluster.local"
	caPEM, srvCert := generateTestCAPairAndServerCert(t, sni)
	caFile := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatalf("write ca.crt: %v", err)
	}

	rootPool := x509.NewCertPool()
	rootPool.AppendCertsFromPEM(caPEM)

	// Match bazel-build's tlsClientCertificateAuthenticator: TLS handshake allows
	// connection without client cert (VerifyClientCertIfGiven), then gRPC unary
	// interceptor rejects empty PeerCertificates with codes.Unauthenticated.
	requireClientCertInterceptor := func(
		ctx context.Context,
		req any,
		_ *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		p, ok := peer.FromContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing peer")
		}
		ti, ok := p.AuthInfo.(credentials.TLSInfo)
		if !ok || len(ti.State.PeerCertificates) == 0 {
			return nil, status.Error(codes.Unauthenticated, "No client certificate was presented")
		}
		return handler(ctx, req)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer(
		grpc.Creds(credentials.NewTLS(&tls.Config{
			Certificates: []tls.Certificate{srvCert},
			ClientCAs:    rootPool,
			ClientAuth:   tls.VerifyClientCertIfGiven,
			MinVersion:   tls.VersionTLS12,
		})),
		grpc.UnaryInterceptor(requireClientCertInterceptor),
	)
	grpc_health_v1.RegisterHealthServer(srv, fakeHealthServer{})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})

	var out, stderr bytes.Buffer
	if err := runCLI(context.Background(), []string{
		"verify-mtls-reject",
		"--storage=" + lis.Addr().String(),
		"--server-name=" + sni,
		"--ca-cert=" + caFile,
		"--timeout=5s",
	}, &out, &stderr); err != nil {
		t.Fatalf("verify-mtls-reject failed: %v (stderr=%s)", err, stderr.String())
	}
	var got map[string]any
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}
	if got["grpc_code"] != "Unauthenticated" {
		t.Fatalf("expected grpc_code=Unauthenticated, got %v", got)
	}

	// Also confirm verify-mtls-reject FAILS if the server mistakenly allows unauthenticated clients!
	openLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen open: %v", err)
	}
	openSrv := grpc.NewServer(
		grpc.Creds(credentials.NewTLS(&tls.Config{
			Certificates: []tls.Certificate{srvCert},
			MinVersion:   tls.VersionTLS12,
		})),
	)
	grpc_health_v1.RegisterHealthServer(openSrv, fakeHealthServer{})
	go func() { _ = openSrv.Serve(openLis) }()
	t.Cleanup(func() {
		openSrv.Stop()
		_ = openLis.Close()
	})

	out.Reset()
	if err := runCLI(context.Background(), []string{
		"verify-mtls-reject",
		"--storage=" + openLis.Addr().String(),
		"--server-name=" + sni,
		"--ca-cert=" + caFile,
		"--timeout=5s",
	}, &out, &stderr); err == nil || !strings.Contains(err.Error(), "SECURITY FAILURE") {
		t.Fatalf("expected SECURITY FAILURE when server allows unauthenticated client, got: %v", err)
	}
}
