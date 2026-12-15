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

package substrate

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	ateapi "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// controlServer records Control API requests.
type controlServer struct {
	ateapi.UnimplementedControlServer
	mu   sync.Mutex
	reqs []any
}

func (c *controlServer) add(r any) {
	c.mu.Lock()
	c.reqs = append(c.reqs, r)
	c.mu.Unlock()
}

func (c *controlServer) CreateActor(_ context.Context, r *ateapi.CreateActorRequest) (*ateapi.Actor, error) {
	c.add(r)
	if r.GetActor().GetMetadata().GetName() == "dup" {
		return nil, status.Error(codes.AlreadyExists, "exists")
	}
	if r.GetActor().GetSourceTag().GetName() == "bazel-warm-deadbeef0000" {
		return nil, status.Error(codes.FailedPrecondition, "Tag not found")
	}
	return r.GetActor(), nil
}

func (c *controlServer) CreateActorEgressPolicy(_ context.Context, r *ateapi.CreateActorEgressPolicyRequest) (*ateapi.EgressPolicy, error) {
	c.add(r)
	return r.GetEgressPolicy(), nil
}

func (c *controlServer) ResumeActor(_ context.Context, r *ateapi.ResumeActorRequest) (*ateapi.ResumeActorResponse, error) {
	c.add(r)
	return &ateapi.ResumeActorResponse{Resumed: true, Actor: &ateapi.Actor{Status: &ateapi.ActorStatus{Snapshots: []*ateapi.Snapshot{{Fidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY}}}}}, nil
}

func (c *controlServer) SuspendActor(_ context.Context, r *ateapi.SuspendActorRequest) (*ateapi.SuspendActorResponse, error) {
	c.add(r)
	return &ateapi.SuspendActorResponse{}, nil
}

func (c *controlServer) DeleteActor(_ context.Context, r *ateapi.DeleteActorRequest) (*ateapi.Actor, error) {
	c.add(r)
	return nil, status.Error(codes.NotFound, "gone")
}

func (c *controlServer) CreateTag(_ context.Context, r *ateapi.CreateTagRequest) (*ateapi.Tag, error) {
	c.add(r)
	return r.GetTag(), nil
}

func (c *controlServer) GetTag(_ context.Context, r *ateapi.GetTagRequest) (*ateapi.Tag, error) {
	c.add(r)
	if r.GetTag().GetName() == "bazel-warm-aaaaaaaaaaaa" {
		return &ateapi.Tag{}, nil
	}
	return nil, status.Error(codes.NotFound, "no tag")
}

func (c *controlServer) DeleteTag(_ context.Context, r *ateapi.DeleteTagRequest) (*ateapi.Tag, error) {
	c.add(r)
	return &ateapi.Tag{}, nil
}

func (c *controlServer) ListActors(_ context.Context, r *ateapi.ListActorsRequest) (*ateapi.ListActorsResponse, error) {
	c.add(r)
	tag := func(n string) *ateapi.ObjectRef { return &ateapi.ObjectRef{Atespace: "jj-server-build", Name: n} }
	if r.GetOptions().GetPageToken() == "" {
		return &ateapi.ListActorsResponse{NextPageToken: "p2", Actors: []*ateapi.Actor{
			{Metadata: &ateapi.ResourceMetadata{Name: "b-1"}, SourceTag: tag("bazel-warm-aaaaaaaaaaaa")},
			{Metadata: &ateapi.ResourceMetadata{Name: "warm-x"}},
		}}, nil
	}
	return &ateapi.ListActorsResponse{Actors: []*ateapi.Actor{
		{Metadata: &ateapi.ResourceMetadata{Name: "b-2"}, SourceTag: tag("bazel-warm-aaaaaaaaaaaa")},
		{Metadata: &ateapi.ResourceMetadata{Name: "b-3"}, SourceTag: tag("bazel-warm-bbbbbbbbbbbb")},
	}}, nil
}

func dial(t *testing.T) (*GRPCClient, *controlServer) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	cs := &controlServer{}
	ateapi.RegisterControlServer(srv, cs)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return NewGRPCClient(conn), cs
}

// builderEgressPolicy is M5's committed builder EgressPolicy, which bazel-build
// attaches to every builder.
func builderEgressPolicy(t *testing.T) []byte {
	t.Helper()
	_, file, _, _ := runtime.Caller(0)
	p := filepath.Join(filepath.Dir(file), "..", "..", "..", "..", "deploy", "charts", "jj-server", "files", "builder-egress-policy.json")
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	return b
}

func TestGRPCClientRequests(t *testing.T) {
	c, cs := dial(t)
	ctx := context.Background()
	actor := Ref{Atespace: "jj-server-build", Name: "b-0123456789abcdef"}
	tag := Ref{Atespace: "jj-server-build", Name: "bazel-warm-aaaaaaaaaaaa"}
	tmpl := Ref{Atespace: "jj-server-build", Name: "jj-server-builder"}

	if err := c.CreateActor(ctx, actor, tmpl, &tag); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateEgressPolicy(ctx, actor, builderEgressPolicy(t)); err != nil {
		t.Fatalf("builder egress policy is not valid protojson for v1.0.1: %v", err)
	}
	info, err := c.ResumeActor(ctx, actor)
	if err != nil || !info.Resumed || info.Fidelity != "MEMORY" {
		t.Fatalf("ResumeActor = %+v, %v", info, err)
	}
	if err := c.SuspendActor(ctx, actor, true); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateTag(ctx, tag, actor); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteActor(ctx, actor); !errors.Is(err, ErrNotFound) {
		t.Fatalf("DeleteActor NotFound mapping: %v", err)
	}
	if err := c.CreateActor(ctx, Ref{Atespace: "jj-server-build", Name: "dup"}, tmpl, nil); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("AlreadyExists mapping: %v", err)
	}
	missingTag := Ref{Atespace: "jj-server-build", Name: "bazel-warm-deadbeef0000"}
	if err := c.CreateActor(ctx, Ref{Atespace: "jj-server-build", Name: "stale-tag"}, tmpl, &missingTag); !errors.Is(err, ErrNotFound) {
		t.Fatalf("FailedPrecondition Tag not found mapping: %v", err)
	}
	if ok, err := c.TagExists(ctx, tag); !ok || err != nil {
		t.Fatalf("TagExists(existing) = %v %v", ok, err)
	}
	if ok, err := c.TagExists(ctx, Ref{Atespace: "jj-server-build", Name: "bazel-warm-ffffffffffff"}); ok || err != nil {
		t.Fatalf("TagExists(missing) = %v %v", ok, err)
	}
	counts, err := c.ActorsBySourceTag(ctx, "jj-server-build")
	if err != nil || counts["bazel-warm-aaaaaaaaaaaa"] != 2 || counts["bazel-warm-bbbbbbbbbbbb"] != 1 || len(counts) != 2 {
		t.Fatalf("ActorsBySourceTag (2 pages) = %v %v", counts, err)
	}

	cs.mu.Lock()
	defer cs.mu.Unlock()
	ca := cs.reqs[0].(*ateapi.CreateActorRequest).GetActor()
	if ca.GetMetadata().GetName() != actor.Name || ca.GetActorTemplate().GetName() != "jj-server-builder" || ca.GetSourceTag().GetName() != tag.Name {
		t.Fatalf("CreateActor request = %v", ca)
	}
	ep := cs.reqs[1].(*ateapi.CreateActorEgressPolicyRequest)
	if ep.GetActor().GetName() != actor.Name || len(ep.GetEgressPolicy().GetRules()) != 4 || ep.GetEgressPolicy().GetMetadata().GetAtespace() != "jj-server-build" {
		t.Fatalf("egress request = %v", ep)
	}
	sus := cs.reqs[3].(*ateapi.SuspendActorRequest)
	if sus.GetOptions().GetMode() != ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS {
		t.Fatalf("SuspendActor mode = %v", sus.GetOptions().GetMode())
	}
	ct := cs.reqs[4].(*ateapi.CreateTagRequest).GetTag()
	if ct.GetMetadata().GetName() != tag.Name || ct.GetSourceActor().GetName() != actor.Name || ct.GetScope() != ateapi.TagScope_TAG_SCOPE_ATESPACE {
		t.Fatalf("CreateTag request = %v", ct)
	}
}

func TestEgressPolicyRulesCoverBuilderTargets(t *testing.T) {
	var p ateapi.EgressPolicy
	if err := unmarshalPolicy(builderEgressPolicy(t), &p); err != nil {
		t.Fatal(err)
	}
	want := map[string]int32{
		"jj-server.jj-server-system.svc.cluster.local":               50051,
		"bazel-build-frontend.jj-server-build.svc.cluster.local":     8980,
		"bazel-build-remote-asset.jj-server-build.svc.cluster.local": 8986,
		"bazel-build-portal-bes.jj-server-build.svc.cluster.local":   8082,
	}
	for _, r := range p.GetRules() {
		h := r.GetHttp()
		for _, host := range h.GetHostnames() {
			if port, ok := want[host]; ok {
				for _, n := range h.GetPorts().GetNumbers() {
					if n == port {
						delete(want, host)
					}
				}
			}
		}
	}
	if len(want) != 0 {
		t.Fatalf("builder egress policy misses %v", want)
	}
}
