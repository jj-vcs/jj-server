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

package buildv1_test

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	buildv1 "jjserver.io/jjserver/proto/gen/go/jjserver/build/v1"
)

func TestBuildsServiceDesc(t *testing.T) {
	t.Parallel()

	if got, want := buildv1.Builds_ServiceDesc.ServiceName, "jjserver.build.v1.Builds"; got != want {
		t.Fatalf("ServiceName = %q, want %q", got, want)
	}
	if got, want := buildv1.Builds_Warm_FullMethodName, "/jjserver.build.v1.Builds/Warm"; got != want {
		t.Fatalf("Builds_Warm_FullMethodName = %q, want %q", got, want)
	}
	if got, want := buildv1.Builds_Test_FullMethodName, "/jjserver.build.v1.Builds/Test"; got != want {
		t.Fatalf("Builds_Test_FullMethodName = %q, want %q", got, want)
	}
	if got, want := buildv1.Builds_Build_FullMethodName, "/jjserver.build.v1.Builds/Build"; got != want {
		t.Fatalf("Builds_Build_FullMethodName = %q, want %q", got, want)
	}

	wantMethods := []string{"Warm", "Test", "Build"}
	if len(buildv1.Builds_ServiceDesc.Methods) != len(wantMethods) {
		t.Fatalf("len(Methods) = %d, want %d", len(buildv1.Builds_ServiceDesc.Methods), len(wantMethods))
	}
	for i, want := range wantMethods {
		if got := buildv1.Builds_ServiceDesc.Methods[i].MethodName; got != want {
			t.Errorf("Methods[%d].MethodName = %q, want %q", i, got, want)
		}
		if buildv1.Builds_ServiceDesc.Methods[i].Handler == nil {
			t.Errorf("Methods[%d] (%s) Handler is nil", i, want)
		}
	}
	if len(buildv1.Builds_ServiceDesc.Streams) != 0 {
		t.Fatalf("len(Streams) = %d, want 0", len(buildv1.Builds_ServiceDesc.Streams))
	}

	fd := buildv1.File_jjserver_build_v1_builds_proto
	if fd == nil {
		t.Fatal("File_jjserver_build_v1_builds_proto is nil")
	}
	if got, want := string(fd.Package()), "jjserver.build.v1"; got != want {
		t.Fatalf("Package() = %q, want %q", got, want)
	}

	services := fd.Services()
	if services.Len() != 1 {
		t.Fatalf("Services().Len() = %d, want 1", services.Len())
	}
	sd := services.Get(0)
	if got, want := string(sd.FullName()), "jjserver.build.v1.Builds"; got != want {
		t.Fatalf("Service FullName = %q, want %q", got, want)
	}

	wantRPCIO := []struct {
		name string
		in   protoreflect.FullName
		out  protoreflect.FullName
	}{
		{name: "Warm", in: "jjserver.build.v1.WarmRequest", out: "jjserver.build.v1.WarmResponse"},
		{name: "Test", in: "jjserver.build.v1.TestRequest", out: "jjserver.build.v1.TestResponse"},
		{name: "Build", in: "jjserver.build.v1.BuildRequest", out: "jjserver.build.v1.BuildResponse"},
	}
	methods := sd.Methods()
	if methods.Len() != len(wantRPCIO) {
		t.Fatalf("Service Methods().Len() = %d, want %d", methods.Len(), len(wantRPCIO))
	}
	for i, want := range wantRPCIO {
		md := methods.Get(i)
		if got := string(md.Name()); got != want.name {
			t.Errorf("method[%d].Name() = %q, want %q", i, got, want.name)
		}
		if got := md.Input().FullName(); got != want.in {
			t.Errorf("method[%d].Input() = %q, want %q", i, got, want.in)
		}
		if got := md.Output().FullName(); got != want.out {
			t.Errorf("method[%d].Output() = %q, want %q", i, got, want.out)
		}
	}
}

func TestTargetStatusEnumValues(t *testing.T) {
	t.Parallel()

	cases := []struct {
		val  buildv1.TargetStatus
		num  int32
		name string
	}{
		{buildv1.TargetStatus_TARGET_STATUS_UNSPECIFIED, 0, "TARGET_STATUS_UNSPECIFIED"},
		{buildv1.TargetStatus_TARGET_STATUS_PASSED, 1, "TARGET_STATUS_PASSED"},
		{buildv1.TargetStatus_TARGET_STATUS_FAILED, 2, "TARGET_STATUS_FAILED"},
		{buildv1.TargetStatus_TARGET_STATUS_FLAKY, 3, "TARGET_STATUS_FLAKY"},
		{buildv1.TargetStatus_TARGET_STATUS_TIMEOUT, 4, "TARGET_STATUS_TIMEOUT"},
		{buildv1.TargetStatus_TARGET_STATUS_BUILD_ERROR, 5, "TARGET_STATUS_BUILD_ERROR"},
	}
	for _, tc := range cases {
		if int32(tc.val) != tc.num {
			t.Errorf("%s numeric value = %d, want %d", tc.name, tc.val, tc.num)
		}
		if got := tc.val.String(); got != tc.name {
			t.Errorf("TargetStatus(%d).String() = %q, want %q", tc.num, got, tc.name)
		}
	}
}

func TestWarmRoundTrip(t *testing.T) {
	t.Parallel()

	req := &buildv1.WarmRequest{
		ProjectId:    "demo-workload",
		BaseCommitId: "0123456789abcdef0123456789abcdef01234567",
		Targets:      []string{"//..."},
	}
	assertRoundTrip(t, req, &buildv1.WarmRequest{})

	resp := &buildv1.WarmResponse{
		WarmTag:      "bazel-warm-0123456789ab",
		BaseCommitId: "0123456789abcdef0123456789abcdef01234567",
		InvocationId: "550e8400-e29b-41d4-a716-446655440000",
		PortalUrl:    "http://bazel-build-portal.jj-server-build.svc.cluster.local:8081/bazel-invocations/550e8400-e29b-41d4-a716-446655440000",
		DurationMs:   14250,
		Stats: &buildv1.BuildStats{
			TotalActions:     48,
			RemoteCacheHits:  12,
			RemoteExecutions: 36,
			LocalExecutions:  0,
		},
		TargetResults: []*buildv1.TargetResult{
			{
				Target:     "//shop/core:core_test",
				Status:     buildv1.TargetStatus_TARGET_STATUS_PASSED,
				Passed:     true,
				DurationMs: 420,
			},
		},
	}
	assertRoundTrip(t, resp, &buildv1.WarmResponse{})
}

func TestTestRoundTrip(t *testing.T) {
	t.Parallel()

	req := &buildv1.TestRequest{
		ProjectId: "demo-workload",
		CommitId:  "fedcba9876543210fedcba9876543210fedcba98",
		Targets:   []string{"//shop/currency:currency_test", "//shop/tax:tax_test"},
		WarmTag:   "bazel-warm-0123456789ab",
	}
	assertRoundTrip(t, req, &buildv1.TestRequest{})

	resp := &buildv1.TestResponse{
		Passed:       false,
		InvocationId: "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
		PortalUrl:    "http://bazel-build-portal.jj-server-build.svc.cluster.local:8081/bazel-invocations/6ba7b810-9dad-11d1-80b4-00c04fd430c8",
		DurationMs:   3810,
		WarmTagUsed:  "bazel-warm-0123456789ab",
		Stats: &buildv1.BuildStats{
			TotalActions:     18,
			RemoteCacheHits:  16,
			RemoteExecutions: 2,
			LocalExecutions:  0,
		},
		TargetResults: []*buildv1.TargetResult{
			{
				Target:     "//shop/currency:currency_test",
				Status:     buildv1.TargetStatus_TARGET_STATUS_PASSED,
				Passed:     true,
				DurationMs: 310,
			},
			{
				Target:     "//shop/tax:tax_test",
				Status:     buildv1.TargetStatus_TARGET_STATUS_FAILED,
				Passed:     false,
				DurationMs: 590,
				LogExcerpt: "AssertionError: expected 825, got 800",
			},
			{
				Target:     "//shop/flaky:flaky_test",
				Status:     buildv1.TargetStatus_TARGET_STATUS_FLAKY,
				Passed:     true,
				DurationMs: 1100,
			},
			{
				Target:     "//shop/slow:slow_test",
				Status:     buildv1.TargetStatus_TARGET_STATUS_TIMEOUT,
				Passed:     false,
				DurationMs: 60000,
				LogExcerpt: "TIMEOUT in 60.0s",
			},
			{
				Target:     "//shop/broken:broken_test",
				Status:     buildv1.TargetStatus_TARGET_STATUS_BUILD_ERROR,
				Passed:     false,
				DurationMs: 95,
				LogExcerpt: "SyntaxError: invalid syntax",
			},
		},
	}
	assertRoundTrip(t, resp, &buildv1.TestResponse{})
}

func TestBuildRoundTrip(t *testing.T) {
	t.Parallel()

	req := &buildv1.BuildRequest{
		ProjectId: "demo-workload",
		CommitId:  "abcdef0123456789abcdef0123456789abcdef01",
		Targets:   []string{"//shop/..."},
		WarmTag:   "bazel-warm-0123456789ab",
	}
	assertRoundTrip(t, req, &buildv1.BuildRequest{})

	resp := &buildv1.BuildResponse{
		Succeeded:    true,
		InvocationId: "7c9e6679-7425-40de-944b-e07fc1f90ae7",
		PortalUrl:    "http://bazel-build-portal.jj-server-build.svc.cluster.local:8081/bazel-invocations/7c9e6679-7425-40de-944b-e07fc1f90ae7",
		DurationMs:   2150,
		WarmTagUsed:  "bazel-warm-0123456789ab",
		Stats: &buildv1.BuildStats{
			TotalActions:     24,
			RemoteCacheHits:  23,
			RemoteExecutions: 1,
			LocalExecutions:  0,
		},
		TargetResults: []*buildv1.TargetResult{
			{
				Target:     "//shop/currency:currency",
				Status:     buildv1.TargetStatus_TARGET_STATUS_PASSED,
				Passed:     true,
				DurationMs: 140,
			},
		},
	}
	assertRoundTrip(t, resp, &buildv1.BuildResponse{})
}

type stubBuildsServer struct {
	buildv1.UnimplementedBuildsServer
}

func (stubBuildsServer) Warm(_ context.Context, req *buildv1.WarmRequest) (*buildv1.WarmResponse, error) {
	prefix := req.GetBaseCommitId()
	if len(prefix) > 12 {
		prefix = prefix[:12]
	}
	return &buildv1.WarmResponse{
		WarmTag:      "bazel-warm-" + prefix,
		BaseCommitId: req.GetBaseCommitId(),
		InvocationId: "inv-warm-1",
		PortalUrl:    "http://bazel-build-portal/inv-warm-1",
		DurationMs:   1000,
		Stats:        &buildv1.BuildStats{TotalActions: 10, RemoteExecutions: 10},
	}, nil
}

func (stubBuildsServer) Test(_ context.Context, req *buildv1.TestRequest) (*buildv1.TestResponse, error) {
	results := make([]*buildv1.TargetResult, 0, len(req.GetTargets()))
	for _, target := range req.GetTargets() {
		results = append(results, &buildv1.TargetResult{
			Target:     target,
			Status:     buildv1.TargetStatus_TARGET_STATUS_PASSED,
			Passed:     true,
			DurationMs: 50,
		})
	}
	return &buildv1.TestResponse{
		Passed:        true,
		TargetResults: results,
		InvocationId:  "inv-test-1",
		PortalUrl:     "http://bazel-build-portal/inv-test-1",
		DurationMs:    250,
		Stats:         &buildv1.BuildStats{TotalActions: 4, RemoteCacheHits: 3, RemoteExecutions: 1},
		WarmTagUsed:   req.GetWarmTag(),
	}, nil
}

func (stubBuildsServer) Build(_ context.Context, req *buildv1.BuildRequest) (*buildv1.BuildResponse, error) {
	results := make([]*buildv1.TargetResult, 0, len(req.GetTargets()))
	for _, target := range req.GetTargets() {
		results = append(results, &buildv1.TargetResult{
			Target:     target,
			Status:     buildv1.TargetStatus_TARGET_STATUS_PASSED,
			Passed:     true,
			DurationMs: 40,
		})
	}
	return &buildv1.BuildResponse{
		Succeeded:     true,
		TargetResults: results,
		InvocationId:  "inv-build-1",
		PortalUrl:     "http://bazel-build-portal/inv-build-1",
		DurationMs:    180,
		Stats:         &buildv1.BuildStats{TotalActions: 3, RemoteCacheHits: 3},
		WarmTagUsed:   req.GetWarmTag(),
	}, nil
}

func TestBuildsGRPCClientServerAndUnimplemented(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	unimpl := buildv1.UnimplementedBuildsServer{}
	if _, err := unimpl.Warm(ctx, &buildv1.WarmRequest{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("Unimplemented Warm code = %v, want Unimplemented", status.Code(err))
	}
	if _, err := unimpl.Test(ctx, &buildv1.TestRequest{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("Unimplemented Test code = %v, want Unimplemented", status.Code(err))
	}
	if _, err := unimpl.Build(ctx, &buildv1.BuildRequest{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("Unimplemented Build code = %v, want Unimplemented", status.Code(err))
	}

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	buildv1.RegisterBuildsServer(srv, stubBuildsServer{})
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})
	go func() {
		_ = srv.Serve(lis)
	}()

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	client := buildv1.NewBuildsClient(conn)

	warmResp, err := client.Warm(ctx, &buildv1.WarmRequest{
		ProjectId:    "demo-workload",
		BaseCommitId: "11223344556677889900aabbccddeeff00112233",
		Targets:      []string{"//..."},
	})
	if err != nil {
		t.Fatalf("client.Warm: %v", err)
	}
	if got, want := warmResp.GetWarmTag(), "bazel-warm-112233445566"; got != want {
		t.Errorf("WarmTag = %q, want %q", got, want)
	}

	testResp, err := client.Test(ctx, &buildv1.TestRequest{
		ProjectId: "demo-workload",
		CommitId:  "aabbccddeeff00112233445566778899aabbccdd",
		Targets:   []string{"//shop/currency:currency_test"},
		WarmTag:   warmResp.GetWarmTag(),
	})
	if err != nil {
		t.Fatalf("client.Test: %v", err)
	}
	if !testResp.GetPassed() || len(testResp.GetTargetResults()) != 1 {
		t.Errorf("unexpected TestResponse: %+v", testResp)
	}

	buildResp, err := client.Build(ctx, &buildv1.BuildRequest{
		ProjectId: "demo-workload",
		CommitId:  "aabbccddeeff00112233445566778899aabbccdd",
		Targets:   []string{"//shop/currency:currency"},
		WarmTag:   warmResp.GetWarmTag(),
	})
	if err != nil {
		t.Fatalf("client.Build: %v", err)
	}
	if !buildResp.GetSucceeded() || buildResp.GetStats().GetRemoteCacheHits() != 3 {
		t.Errorf("unexpected BuildResponse: %+v", buildResp)
	}
}

func assertRoundTrip(t *testing.T, src, dst proto.Message) {
	t.Helper()
	wire, err := proto.Marshal(src)
	if err != nil {
		t.Fatalf("proto.Marshal(%T): %v", src, err)
	}
	if len(wire) == 0 {
		t.Fatalf("proto.Marshal(%T) produced empty wire bytes", src)
	}
	if err := proto.Unmarshal(wire, dst); err != nil {
		t.Fatalf("proto.Unmarshal(%T): %v", dst, err)
	}
	if !proto.Equal(src, dst) {
		t.Fatalf("round-trip mismatch for %T:\ngot:  %v\nwant: %v", src, dst, src)
	}
}
