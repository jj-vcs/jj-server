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

package builds

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"jjserver.io/jjserver/build/bazel-build/pkg/auth"
	"jjserver.io/jjserver/build/bazel-build/pkg/sandbox"
	"jjserver.io/jjserver/build/buildd/pkg/bep"
	buildd "jjserver.io/jjserver/build/buildd/pkg/server"
	buildv1 "jjserver.io/jjserver/proto/gen/go/jjserver/build/v1"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

const (
	testProject = "demo-workload"
	baseA       = "aaaaaaaaaaaa0000000000000000000000000000"
	baseB       = "bbbbbbbbbbbb0000000000000000000000000000"
	commitX     = "cccccccccccc0000000000000000000000000000"
)

var testPolicy = []byte(`{"metadata":{"atespace":"jj-server-build","name":"default"},"rules":[]}`)

type fakeSandboxCall struct {
	Op   string
	Ref  sandbox.Ref
	Arg  string
	Time time.Time
}

type fakeSandboxActor struct {
	template  sandbox.Ref
	sourceTag string
	running   bool
	snapshot  bool
	syncSnap  bool
	egress    []byte
}

type fakeSandboxStats struct {
	Calls                     []fakeSandboxCall
	LiveActors                int
	Tags                      []string
	MaxRunning                int
	ColdFallbacks             int
	TagsDeletedWithLiveClones []string
}

// fakeSandbox is a unit-test-only in-memory sandbox.Backend double.
type fakeSandbox struct {
	Capacity      int
	ResumeLatency time.Duration

	mu                 sync.Mutex
	actors             map[sandbox.Ref]*fakeSandboxActor
	tags               map[sandbox.Ref]sandbox.Ref
	calls              []fakeSandboxCall
	runningNow         int
	maxRunning         int
	coldFallbacks      int
	tagDeletedWithLive []string
}

func newFakeSandbox(capacity int) *fakeSandbox {
	return &fakeSandbox{
		Capacity: capacity,
		actors:   map[sandbox.Ref]*fakeSandboxActor{},
		tags:     map[sandbox.Ref]sandbox.Ref{},
	}
}

func (f *fakeSandbox) record(op string, r sandbox.Ref, arg string) {
	f.calls = append(f.calls, fakeSandboxCall{Op: op, Ref: r, Arg: arg, Time: time.Now()})
}

func (f *fakeSandbox) CreateActor(_ context.Context, actor, template sandbox.Ref, sourceTag *sandbox.Ref) error {
	if err := actor.Validate(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	arg := ""
	if sourceTag != nil {
		arg = sourceTag.Name
	}
	f.record("CreateActor", actor, arg)
	if _, ok := f.actors[actor]; ok {
		return fmt.Errorf("%w: actor %s", sandbox.ErrAlreadyExists, actor)
	}
	a := &fakeSandboxActor{template: template}
	if sourceTag != nil {
		if _, ok := f.tags[*sourceTag]; !ok {
			return fmt.Errorf("%w: tag %s", sandbox.ErrNotFound, sourceTag)
		}
		a.sourceTag = sourceTag.Name
	}
	f.actors[actor] = a
	return nil
}

func (f *fakeSandbox) CreateEgressPolicy(_ context.Context, actor sandbox.Ref, policyJSON []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("CreateEgressPolicy", actor, "")
	a, ok := f.actors[actor]
	if !ok {
		return fmt.Errorf("%w: actor %s", sandbox.ErrNotFound, actor)
	}
	if a.egress != nil {
		return fmt.Errorf("%w: egress policy for %s", sandbox.ErrAlreadyExists, actor)
	}
	a.egress = append([]byte(nil), policyJSON...)
	return nil
}

func (f *fakeSandbox) ResumeActor(ctx context.Context, actor sandbox.Ref) (sandbox.ResumeInfo, error) {
	if f.ResumeLatency > 0 {
		select {
		case <-time.After(f.ResumeLatency):
		case <-ctx.Done():
			return sandbox.ResumeInfo{}, ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("ResumeActor", actor, "")
	a, ok := f.actors[actor]
	if !ok {
		return sandbox.ResumeInfo{}, fmt.Errorf("%w: actor %s", sandbox.ErrNotFound, actor)
	}
	if a.running {
		return sandbox.ResumeInfo{Resumed: false, Fidelity: "MEMORY"}, nil
	}
	fidelity := "ROOTFS"
	if a.sourceTag != "" {
		fidelity = "MEMORY"
	}
	if f.runningNow >= f.Capacity {
		f.coldFallbacks++
		fidelity = "ROOTFS"
	}
	a.running = true
	f.runningNow++
	if f.runningNow > f.maxRunning {
		f.maxRunning = f.runningNow
	}
	return sandbox.ResumeInfo{Resumed: true, Fidelity: fidelity}, nil
}

func (f *fakeSandbox) SuspendActor(_ context.Context, actor sandbox.Ref, synchronous bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("SuspendActor", actor, fmt.Sprintf("synchronous=%t", synchronous))
	a, ok := f.actors[actor]
	if !ok {
		return fmt.Errorf("%w: actor %s", sandbox.ErrNotFound, actor)
	}
	if a.running {
		a.running = false
		f.runningNow--
	}
	a.snapshot = true
	a.syncSnap = synchronous
	return nil
}

func (f *fakeSandbox) DeleteActor(_ context.Context, actor sandbox.Ref) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("DeleteActor", actor, "")
	a, ok := f.actors[actor]
	if !ok {
		return fmt.Errorf("%w: actor %s", sandbox.ErrNotFound, actor)
	}
	if a.running {
		f.runningNow--
	}
	delete(f.actors, actor)
	return nil
}

func (f *fakeSandbox) CreateTag(_ context.Context, tag, sourceActor sandbox.Ref) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("CreateTag", tag, sourceActor.Name)
	a, ok := f.actors[sourceActor]
	if !ok {
		return fmt.Errorf("%w: actor %s", sandbox.ErrNotFound, sourceActor)
	}
	if !a.snapshot || !a.syncSnap {
		return fmt.Errorf("test sandbox: actor %s has no durable snapshot", sourceActor)
	}
	if _, ok := f.tags[tag]; ok {
		return fmt.Errorf("%w: tag %s", sandbox.ErrAlreadyExists, tag)
	}
	f.tags[tag] = sourceActor
	return nil
}

func (f *fakeSandbox) TagExists(_ context.Context, tag sandbox.Ref) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.tags[tag]
	return ok, nil
}

func (f *fakeSandbox) DeleteTag(_ context.Context, tag sandbox.Ref) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("DeleteTag", tag, "")
	if _, ok := f.tags[tag]; !ok {
		return fmt.Errorf("%w: tag %s", sandbox.ErrNotFound, tag)
	}
	for r, a := range f.actors {
		if r.Atespace == tag.Atespace && a.sourceTag == tag.Name {
			f.tagDeletedWithLive = append(f.tagDeletedWithLive, tag.Name)
			break
		}
	}
	delete(f.tags, tag)
	return nil
}

func (f *fakeSandbox) ActorsBySourceTag(_ context.Context, atespace string) (map[string]int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]int{}
	for r, a := range f.actors {
		if r.Atespace == atespace && a.sourceTag != "" {
			out[a.sourceTag]++
		}
	}
	return out, nil
}

func (f *fakeSandbox) Stats() fakeSandboxStats {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := fakeSandboxStats{
		Calls:                     append([]fakeSandboxCall(nil), f.calls...),
		LiveActors:                len(f.actors),
		MaxRunning:                f.maxRunning,
		ColdFallbacks:             f.coldFallbacks,
		TagsDeletedWithLiveClones: append([]string(nil), f.tagDeletedWithLive...),
	}
	for t := range f.tags {
		s.Tags = append(s.Tags, t.Name)
	}
	return s
}

// fakeBuildd answers /warm and /build in-process and tracks concurrency.
type fakeBuildd struct {
	sub        *fakeSandbox
	buildDelay time.Duration
	failBuild  error
	warmCalls  atomic.Int64
	buildCalls atomic.Int64

	mu                   sync.Mutex
	active               map[string]int // caller-visible key: actor name
	maxActive            int
	nowActive            int
	gate                 chan struct{}
	lastBuild            buildd.BuildRequest
	lastWarmCommitToken  string
	lastBuildCommitToken string
	actorsSeen           []string

	warmServerPID       int64
	warmPackagesLoaded  *int64
	buildServerPID      int64
	buildPackagesLoaded *int64
}

func (f *fakeBuildd) Warm(ctx context.Context, actor sandbox.Ref, req buildd.WarmRequest) (buildd.WarmResponse, error) {
	f.warmCalls.Add(1)
	f.mu.Lock()
	f.lastWarmCommitToken = CommitTokenFromContext(ctx)
	f.mu.Unlock()
	return buildd.WarmResponse{
		WarmTag: WarmTagName(req.BaseCommitID), BaseCommitID: req.BaseCommitID, Passed: true, InvocationID: "inv-warm-" + actor.Name,
		Stats:          bep.BuildStats{TotalActions: 100, RemoteExecutions: 100},
		TargetResults:  []bep.TargetResult{{Target: "//shop/core:core_test", Status: bep.TargetStatusPassed, Passed: true}},
		ServerPID:      f.warmServerPID,
		PackagesLoaded: f.warmPackagesLoaded,
	}, nil
}

func (f *fakeBuildd) Build(ctx context.Context, actor sandbox.Ref, req buildd.BuildRequest) (buildd.BuildResponse, error) {
	f.buildCalls.Add(1)
	f.mu.Lock()
	f.nowActive++
	if f.nowActive > f.maxActive {
		f.maxActive = f.nowActive
	}
	f.lastBuild = req
	f.lastBuildCommitToken = CommitTokenFromContext(ctx)
	f.actorsSeen = append(f.actorsSeen, actor.Name)
	gate := f.gate
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.nowActive--
		f.mu.Unlock()
	}()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return buildd.BuildResponse{}, ctx.Err()
		}
	}
	if f.buildDelay > 0 {
		time.Sleep(f.buildDelay)
	}
	if f.failBuild != nil {
		return buildd.BuildResponse{}, f.failBuild
	}
	return buildd.BuildResponse{
		Mode: req.Mode, CommitID: req.CommitID, Passed: true, Succeeded: true, InvocationID: "inv-" + actor.Name,
		PortalURL:      "http://bazel-build-portal/inv-" + actor.Name,
		Stats:          bep.BuildStats{TotalActions: 10, RemoteCacheHits: 9, RemoteExecutions: 1},
		TargetResults:  []bep.TargetResult{{Target: req.Targets[0], Status: bep.TargetStatusPassed, Passed: true, DurationMs: 42}},
		ServerPID:      f.buildServerPID,
		PackagesLoaded: f.buildPackagesLoaded,
	}, nil
}

type fakeMirror struct {
	calls atomic.Int64
	err   error
}

func (m *fakeMirror) MirrorTree(_ context.Context, project, commit string) (*jjserverv1.MirrorTreeResponse, error) {
	m.calls.Add(1)
	if m.err != nil {
		return nil, m.err
	}
	return &jjserverv1.MirrorTreeResponse{TreeId: "t-" + commit[:6], TotalBlobs: 12, UploadedBlobs: 3}, nil
}

// fakeMeta is a jj-meta Provenance server that can start unavailable.
type fakeMeta struct {
	jjserverv1.UnimplementedProvenanceServer
	failFirst atomic.Int64
	mu        sync.Mutex
	got       []*jjserverv1.RecordEntityContextRequest
}

func (m *fakeMeta) RecordEntityContext(_ context.Context, req *jjserverv1.RecordEntityContextRequest) (*jjserverv1.RecordEntityContextResponse, error) {
	if m.failFirst.Add(-1) >= 0 {
		return nil, status.Error(codes.Unavailable, "jj-meta not deployed yet")
	}
	m.mu.Lock()
	m.got = append(m.got, req)
	m.mu.Unlock()
	return &jjserverv1.RecordEntityContextResponse{Context: req.GetContext()}, nil
}

func startMeta(t *testing.T, m *fakeMeta) jjserverv1.ProvenanceClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	jjserverv1.RegisterProvenanceServer(srv, m)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return jjserverv1.NewProvenanceClient(conn)
}

type harness struct {
	svc    *Service
	sub    *fakeSandbox
	bd     *fakeBuildd
	mirror *fakeMirror
	meta   *fakeMeta
	rec    *MetaRecorder
}

func newHarness(t *testing.T, capacity int) *harness {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sub := newFakeSandbox(capacity)
	warmPkgs := int64(17)
	buildPkgs := int64(3)
	bd := &fakeBuildd{
		sub:                 sub,
		warmServerPID:       4242,
		warmPackagesLoaded:  &warmPkgs,
		buildServerPID:      5151,
		buildPackagesLoaded: &buildPkgs,
	}
	mirror := &fakeMirror{}
	meta := &fakeMeta{}
	rec := NewMetaRecorder(startMeta(t, meta), logger, 1024, 4, 6, 5*time.Millisecond)
	t.Cleanup(rec.Close)
	cfg := DefaultConfig()
	cfg.Capacity = capacity
	cfg.EgressPolicyJSON = testPolicy
	svc := NewService(cfg, Deps{Substrate: sub, Buildd: bd, Mirror: mirror, Meta: rec, Logger: logger})
	return &harness{svc: svc, sub: sub, bd: bd, mirror: mirror, meta: meta, rec: rec}
}

func actorCtx(name string) context.Context {
	return auth.WithIdentity(context.Background(), auth.Identity{Kind: auth.KindActor, Subject: "actor/jj-server-agents/" + name, ActorUID: "uid-" + name})
}

func operatorCtx() context.Context {
	return auth.WithIdentity(context.Background(), auth.Identity{Kind: auth.KindServiceAccount, Subject: "system:serviceaccount:jj-server-system:jj-server-operator"})
}

func ops(calls []fakeSandboxCall) []string {
	out := make([]string, 0, len(calls))
	for _, c := range calls {
		out = append(out, c.Op+" "+c.Ref.Name)
	}
	return out
}

func TestWarmCallSequence(t *testing.T) {
	h := newHarness(t, 60)
	resp, err := h.svc.Warm(operatorCtx(), &buildv1.WarmRequest{ProjectId: testProject, BaseCommitId: baseA, Targets: []string{"//..."}})
	if err != nil {
		t.Fatalf("Warm: %v", err)
	}
	if resp.GetWarmTag() != "bazel-warm-aaaaaaaaaaaa" {
		t.Fatalf("warm tag = %q", resp.GetWarmTag())
	}
	if h.mirror.calls.Load() != 1 {
		t.Fatalf("MirrorTree calls = %d, want 1 before warm-up", h.mirror.calls.Load())
	}
	st := h.sub.Stats()
	want := []string{
		"DeleteActor warm-aaaaaaaaaaaa", // stale-actor cleanup
		"CreateActor warm-aaaaaaaaaaaa",
		"CreateEgressPolicy warm-aaaaaaaaaaaa",
		"ResumeActor warm-aaaaaaaaaaaa",
		"SuspendActor warm-aaaaaaaaaaaa",
		"CreateTag bazel-warm-aaaaaaaaaaaa",
		"DeleteActor warm-aaaaaaaaaaaa",
	}
	if got := ops(st.Calls); !slices.Equal(got, want) {
		t.Fatalf("Control API calls:\n got %q\nwant %q", got, want)
	}
	for _, c := range st.Calls {
		if c.Op == "SuspendActor" && c.Arg != "synchronous=true" {
			t.Fatalf("SuspendActor must use DURABILITY_MODE_SYNCHRONOUS, got %s", c.Arg)
		}
		if c.Op == "CreateActor" && c.Arg != "" {
			t.Fatalf("warm actor must not use a source tag, got %q", c.Arg)
		}
	}
	if st.LiveActors != 0 || !slices.Equal(st.Tags, []string{"bazel-warm-aaaaaaaaaaaa"}) {
		t.Fatalf("after Warm: live actors %d, tags %v", st.LiveActors, st.Tags)
	}
	if resp.GetStats().GetTotalActions() != 100 || len(resp.GetTargetResults()) != 1 {
		t.Fatalf("warm stats not propagated: %v", resp)
	}
	if resp.GetStats().GetServerPid() != 4242 || resp.GetStats().GetPackagesLoaded() != 17 {
		t.Fatalf("warm server_pid=%d packages_loaded=%d, want 4242 and 17", resp.GetStats().GetServerPid(), resp.GetStats().GetPackagesLoaded())
	}

	// A second Warm on the same base reuses the tag without a new warm-up.
	if _, err := h.svc.Warm(operatorCtx(), &buildv1.WarmRequest{ProjectId: testProject, BaseCommitId: baseA, Targets: []string{"//..."}}); err != nil {
		t.Fatal(err)
	}
	if h.bd.warmCalls.Load() != 1 {
		t.Fatalf("second Warm re-ran warm-up: %d calls", h.bd.warmCalls.Load())
	}
}

func TestWarmFailsWhenMirrorFails(t *testing.T) {
	h := newHarness(t, 60)
	h.mirror.err = errors.New("jj-server down")
	_, err := h.svc.Warm(operatorCtx(), &buildv1.WarmRequest{ProjectId: testProject, BaseCommitId: baseA, Targets: []string{"//..."}})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Warm with failing MirrorTree: %v, want Unavailable", err)
	}
	if n := h.sub.Stats().LiveActors; n != 0 {
		t.Fatalf("live actors after failed Warm = %d", n)
	}
}

func TestTestCallSequenceAndMetaRecord(t *testing.T) {
	h := newHarness(t, 60)
	h.meta.failFirst.Store(3) // jj-meta not deployed for the first three tries
	mustWarm(t, h, baseA)
	before := len(h.sub.Stats().Calls)

	resp, err := h.svc.Test(actorCtx("agent-t01"), &buildv1.TestRequest{ProjectId: testProject, CommitId: commitX, Targets: []string{"//shop/t01:t01_test"}})
	if err != nil {
		t.Fatalf("Test: %v", err)
	}
	if !resp.GetPassed() || resp.GetWarmTagUsed() != "bazel-warm-aaaaaaaaaaaa" || resp.GetStats().GetRemoteCacheHits() != 9 {
		t.Fatalf("unexpected TestResponse %v", resp)
	}
	if resp.GetStats().GetServerPid() != 5151 || resp.GetStats().GetPackagesLoaded() != 3 {
		t.Fatalf("test server_pid=%d packages_loaded=%d, want 5151 and 3", resp.GetStats().GetServerPid(), resp.GetStats().GetPackagesLoaded())
	}
	if resp.GetTargetResults()[0].GetStatus() != buildv1.TargetStatus_TARGET_STATUS_PASSED {
		t.Fatalf("status mapping: %v", resp.GetTargetResults()[0])
	}
	calls := h.sub.Stats().Calls[before:]
	got := ops(calls)
	if len(got) != 4 || !strings.HasPrefix(got[0], "CreateActor b-") || !strings.HasPrefix(got[1], "CreateEgressPolicy b-") ||
		!strings.HasPrefix(got[2], "ResumeActor b-") || !strings.HasPrefix(got[3], "DeleteActor b-") {
		t.Fatalf("Test Control API calls = %q", got)
	}
	if calls[0].Arg != "bazel-warm-aaaaaaaaaaaa" {
		t.Fatalf("builder source_tag = %q", calls[0].Arg)
	}
	if h.bd.lastBuild.Mode != "test" || h.bd.lastBuild.CommitID != commitX {
		t.Fatalf("buildd request = %+v", h.bd.lastBuild)
	}
	h.rec.Flush()
	h.meta.mu.Lock()
	defer h.meta.mu.Unlock()
	if len(h.meta.got) != 1 {
		t.Fatalf("jj-meta records = %d, want 1 after retries", len(h.meta.got))
	}
	c := h.meta.got[0].GetContext()
	if c.GetContextType() != jjserverv1.ContextType_CONTEXT_TYPE_VERIFY_TEST_RESULT || c.GetEntityUri() != "projects/demo-workload/commits/"+commitX ||
		c.GetActorSub() != "actor/jj-server-agents/agent-t01" || !strings.Contains(c.GetJson(), `"passed":true`) {
		t.Fatalf("VERIFY.TEST_RESULT = %v", c)
	}
	if _, retried, _ := h.rec.Counts(); retried != 3 {
		t.Fatalf("meta retried = %d, want 3", retried)
	}
}

func TestMetaDownDoesNotFailTest(t *testing.T) {
	h := newHarness(t, 60)
	h.meta.failFirst.Store(1 << 30)
	mustWarm(t, h, baseA)
	if _, err := h.svc.Test(actorCtx("a"), &buildv1.TestRequest{ProjectId: testProject, CommitId: commitX, Targets: []string{"//..."}}); err != nil {
		t.Fatalf("Test must not fail when jj-meta is down: %v", err)
	}
	h.rec.Flush()
	if _, _, dropped := h.rec.Counts(); dropped != 1 {
		t.Fatalf("dropped = %d, want 1", dropped)
	}
}

func TestBuildUsesBuildMode(t *testing.T) {
	h := newHarness(t, 60)
	mustWarm(t, h, baseA)
	h.bd.mu.Lock()
	h.bd.buildServerPID = 6262
	h.bd.buildPackagesLoaded = nil
	h.bd.mu.Unlock()
	resp, err := h.svc.Build(actorCtx("a"), &buildv1.BuildRequest{ProjectId: testProject, CommitId: commitX, Targets: []string{"//shop/..."}})
	if err != nil || !resp.GetSucceeded() {
		t.Fatalf("Build: %v %v", resp, err)
	}
	if resp.GetStats().GetServerPid() != 6262 || resp.GetStats().GetPackagesLoaded() != 0 {
		t.Fatalf("build server_pid=%d packages_loaded=%d, want 6262 and 0 (nil PackagesLoaded)", resp.GetStats().GetServerPid(), resp.GetStats().GetPackagesLoaded())
	}
	if h.bd.lastBuild.Mode != "build" {
		t.Fatalf("mode = %q", h.bd.lastBuild.Mode)
	}
	h.rec.Flush()
	if rec, _, _ := h.rec.Counts(); rec != 0 {
		t.Fatalf("Build must not write VERIFY.TEST_RESULT, wrote %d", rec)
	}
}

func TestTestWithoutWarmTagFails(t *testing.T) {
	h := newHarness(t, 60)
	_, err := h.svc.Test(actorCtx("a"), &buildv1.TestRequest{ProjectId: testProject, CommitId: commitX, Targets: []string{"//..."}})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("got %v, want FailedPrecondition", err)
	}
}

func TestValidation(t *testing.T) {
	h := newHarness(t, 60)
	cases := []*buildv1.TestRequest{
		{ProjectId: "-bad", CommitId: commitX, Targets: []string{"//..."}},
		{ProjectId: testProject, CommitId: "@-", Targets: []string{"//..."}},
		{ProjectId: testProject, CommitId: commitX},
		{ProjectId: testProject, CommitId: commitX, Targets: []string{"--config=evil"}},
		{ProjectId: testProject, CommitId: commitX, Targets: []string{"//..."}, WarmTag: "../../etc"},
	}
	for i, c := range cases {
		if _, err := h.svc.Test(actorCtx("a"), c); status.Code(err) != codes.InvalidArgument {
			t.Errorf("case %d: %v, want InvalidArgument", i, err)
		}
	}
	if _, err := h.svc.Test(context.Background(), cases[0]); status.Code(err) != codes.Unauthenticated {
		t.Errorf("no identity: %v", err)
	}
}

func TestActorDeletedWhenBuilddFails(t *testing.T) {
	h := newHarness(t, 60)
	mustWarm(t, h, baseA)
	h.bd.failBuild = errors.New("bazel exploded")
	if _, err := h.svc.Test(actorCtx("a"), &buildv1.TestRequest{ProjectId: testProject, CommitId: commitX, Targets: []string{"//..."}}); status.Code(err) != codes.Internal {
		t.Fatalf("got %v, want Internal", err)
	}
	if n := h.sub.Stats().LiveActors; n != 0 {
		t.Fatalf("builder leaked: %d live actors", n)
	}
}

func TestOneBuildPerCallingActor(t *testing.T) {
	h := newHarness(t, 60)
	mustWarm(t, h, baseA)
	h.bd.gate = make(chan struct{})
	ctx := actorCtx("agent-same")
	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := h.svc.Test(ctx, &buildv1.TestRequest{ProjectId: testProject, CommitId: commitX, Targets: []string{"//..."}}); err != nil {
				t.Error(err)
			}
		}()
	}
	waitFor(t, func() bool { return h.bd.buildCalls.Load() == 1 })
	time.Sleep(50 * time.Millisecond)
	if n := h.bd.buildCalls.Load(); n != 1 {
		t.Fatalf("same caller ran %d builds at once, want 1", n)
	}
	if q, _ := h.svc.Limiter().Stats(); q != 2 {
		t.Fatalf("queued = %d, want 2", q)
	}
	close(h.bd.gate)
	wg.Wait()
	h.bd.mu.Lock()
	defer h.bd.mu.Unlock()
	if h.bd.maxActive != 1 {
		t.Fatalf("max concurrent builds for one caller = %d", h.bd.maxActive)
	}
}

func TestGlobalCapEqualsPoolCapacity(t *testing.T) {
	const capacity = 60
	h := newHarness(t, capacity)
	mustWarm(t, h, baseA)
	h.bd.buildDelay = 20 * time.Millisecond
	var wg sync.WaitGroup
	for i := range 150 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := h.svc.Test(actorCtx(fmt.Sprintf("agent-%03d", i)), &buildv1.TestRequest{ProjectId: testProject, CommitId: commitX, Targets: []string{"//..."}}); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	st := h.sub.Stats()
	if st.MaxRunning > capacity {
		t.Fatalf("Substrate saw %d running builders, cap %d", st.MaxRunning, capacity)
	}
	if st.MaxRunning < capacity/2 {
		t.Fatalf("Substrate saw only %d running builders; limiter is too strict", st.MaxRunning)
	}
	if st.ColdFallbacks != 0 || h.svc.Stats().ColdFallbacks != 0 {
		t.Fatalf("ROOTFS fallbacks = %d", st.ColdFallbacks)
	}
	if _, maxActive := h.svc.Limiter().Stats(); maxActive > capacity {
		t.Fatalf("limiter max active = %d", maxActive)
	}
	if st.LiveActors != 0 {
		t.Fatalf("leaked %d builders", st.LiveActors)
	}
}

func TestOldTagKeptUntilLastBuilderEnds(t *testing.T) {
	h := newHarness(t, 60)
	mustWarm(t, h, baseA)
	h.bd.gate = make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := h.svc.Test(actorCtx("long"), &buildv1.TestRequest{ProjectId: testProject, CommitId: commitX, Targets: []string{"//..."}})
		done <- err
	}()
	waitFor(t, func() bool { return h.bd.buildCalls.Load() == 1 })

	// The base moves on while the builder from the old tag still runs.
	mustWarm(t, h, baseB)
	h.svc.Tags().GC(context.Background())
	tags := h.sub.Stats().Tags
	if !slices.Contains(tags, "bazel-warm-aaaaaaaaaaaa") {
		t.Fatalf("old tag deleted while its builder runs: tags %v", tags)
	}
	if got := h.svc.Tags().Retired(); !slices.Equal(got, []string{"bazel-warm-aaaaaaaaaaaa"}) {
		t.Fatalf("retired = %v", got)
	}

	close(h.bd.gate)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	h.svc.Tags().GC(context.Background())
	st := h.sub.Stats()
	if slices.Contains(st.Tags, "bazel-warm-aaaaaaaaaaaa") || !slices.Contains(st.Tags, "bazel-warm-bbbbbbbbbbbb") {
		t.Fatalf("after last builder ended: tags %v", st.Tags)
	}
	if len(st.TagsDeletedWithLiveClones) != 0 {
		t.Fatalf("deleted tags with live clones: %v", st.TagsDeletedWithLiveClones)
	}
	// New builds use the new tag.
	resp, err := h.svc.Test(actorCtx("next"), &buildv1.TestRequest{ProjectId: testProject, CommitId: commitX, Targets: []string{"//..."}})
	if err != nil || resp.GetWarmTagUsed() != "bazel-warm-bbbbbbbbbbbb" {
		t.Fatalf("after rebase: %v %v", resp, err)
	}
}

func TestPinnedTagNotDeleted(t *testing.T) {
	h := newHarness(t, 60)
	mustWarm(t, h, baseA)
	unpin := h.svc.Tags().Pin("bazel-warm-aaaaaaaaaaaa")
	mustWarm(t, h, baseB)
	h.svc.Tags().GC(context.Background())
	if !slices.Contains(h.sub.Stats().Tags, "bazel-warm-aaaaaaaaaaaa") {
		t.Fatal("pinned tag deleted")
	}
	unpin()
	h.svc.Tags().GC(context.Background())
	if slices.Contains(h.sub.Stats().Tags, "bazel-warm-aaaaaaaaaaaa") {
		t.Fatal("unpinned retired tag not deleted")
	}
}

type staticResolver struct{ tag string }

func (r staticResolver) WarmTag(context.Context, string) (string, error) { return r.tag, nil }

func TestResolverAndStaleTagRetry(t *testing.T) {
	h := newHarness(t, 60)
	mustWarm(t, h, baseB)
	// A second replica that never ran Warm learns the tag from JjRepository.
	other := NewService(h.svc.cfg, Deps{Substrate: h.sub, Buildd: h.bd, Mirror: h.mirror, Resolver: staticResolver{tag: "bazel-warm-bbbbbbbbbbbb"}, Logger: h.svc.logger})
	resp, err := other.Test(actorCtx("a"), &buildv1.TestRequest{ProjectId: testProject, CommitId: commitX, Targets: []string{"//..."}})
	if err != nil || resp.GetWarmTagUsed() != "bazel-warm-bbbbbbbbbbbb" {
		t.Fatalf("resolver path: %v %v", resp, err)
	}
	// A cached tag that Substrate no longer has is dropped and resolved again.
	// Learn (not SetCurrent) caches it without retiring the live tag.
	third := NewService(h.svc.cfg, Deps{Substrate: h.sub, Buildd: h.bd, Mirror: h.mirror, Resolver: staticResolver{tag: "bazel-warm-bbbbbbbbbbbb"}, Logger: h.svc.logger})
	third.Tags().Learn(testProject, "bazel-warm-deadbeef0000")
	resp, err = third.Test(actorCtx("a"), &buildv1.TestRequest{ProjectId: testProject, CommitId: commitX, Targets: []string{"//..."}})
	if err != nil || resp.GetWarmTagUsed() != "bazel-warm-bbbbbbbbbbbb" {
		t.Fatalf("stale tag retry: %v %v", resp, err)
	}

	// Another replica advancing JjRepository.status.warmTag must override an earlier cached tag.
	res := &mutableResolver{tag: "bazel-warm-bbbbbbbbbbbb"}
	fourth := NewService(h.svc.cfg, Deps{Substrate: h.sub, Buildd: h.bd, Mirror: h.mirror, Resolver: res, Logger: h.svc.logger})
	fourth.Tags().SetCurrent(testProject, "bazel-warm-aaaaaaaaaaaa")
	res.tag = "bazel-warm-bbbbbbbbbbbb"
	resp, err = fourth.Test(actorCtx("a"), &buildv1.TestRequest{ProjectId: testProject, CommitId: commitX, Targets: []string{"//..."}})
	if err != nil || resp.GetWarmTagUsed() != "bazel-warm-bbbbbbbbbbbb" {
		t.Fatalf("expected authoritative resolver tag override, got %v err=%v", resp, err)
	}
}

type mutableResolver struct{ tag string }

func (r *mutableResolver) WarmTag(context.Context, string) (string, error) { return r.tag, nil }

func TestPrewarmNeverExceedsPoolCapacity(t *testing.T) {
	const capacity = 60
	h := newHarness(t, capacity)
	mustWarm(t, h, baseA)
	h.sub.ResumeLatency = 5 * time.Millisecond
	h.bd.gate = make(chan struct{})
	// 10 builds hold builders while the wave runs.
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = h.svc.Test(actorCtx(fmt.Sprintf("busy-%d", i)), &buildv1.TestRequest{ProjectId: testProject, CommitId: commitX, Targets: []string{"//..."}})
		}()
	}
	waitFor(t, func() bool { return h.bd.buildCalls.Load() == 10 })
	res, err := h.svc.Prewarm(context.Background(), "bazel-warm-aaaaaaaaaaaa", 0)
	if err != nil {
		t.Fatal(err)
	}
	if res.Resumed != capacity-10 || res.Failed != 0 {
		t.Fatalf("pre-warm resumed %d failed %d, want %d resumed", res.Resumed, res.Failed, capacity-10)
	}
	close(h.bd.gate)
	wg.Wait()
	st := h.sub.Stats()
	if st.MaxRunning > capacity || st.ColdFallbacks != 0 {
		t.Fatalf("max running %d, ROOTFS fallbacks %d", st.MaxRunning, st.ColdFallbacks)
	}
	if st.LiveActors != 0 {
		t.Fatalf("pre-warm leaked %d actors", st.LiveActors)
	}
	if res.ResumeP95Ms < 5 {
		t.Fatalf("pre-warm resume p95 %v ms not measured", res.ResumeP95Ms)
	}
}

func TestAdminStatzAndPrewarm(t *testing.T) {
	h := newHarness(t, 8)
	mustWarm(t, h, baseA)
	srv := httptest.NewServer(h.svc.AdminHandler(nil))
	defer srv.Close()
	resp, err := http.Post(srv.URL+"/admin/prewarm?project="+testProject, "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(body), `"resumed":8`) {
		t.Fatalf("prewarm: %d %s", resp.StatusCode, body)
	}
	resp, err = http.Get(srv.URL + "/statz")
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	for _, k := range []string{`"capacity":8`, `"prewarmed_total":8`, `"resume_prewarm_ms"`, `"resume_from_tag_ms"`} {
		if !strings.Contains(string(body), k) {
			t.Fatalf("/statz lacks %s: %s", k, body)
		}
	}
	if h.svc.Stats().ResumePrewarmMs.Count != 8 {
		t.Fatalf("prewarm samples = %d", h.svc.Stats().ResumePrewarmMs.Count)
	}
	resp, err = http.Post(srv.URL+"/admin/reset-latencies", "", nil)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("reset: %v %v", resp, err)
	}
	resp.Body.Close()
	if st := h.svc.Stats(); st.ResumePrewarmMs.Count != 0 || st.Prewarmed != 8 {
		t.Fatalf("after reset: %+v", st)
	}
}

func TestRouterBuilddHeadersAndRetry(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("ate-target-actor") != "jj-server-build/b-123" {
			http.Error(w, "bad target "+r.Header.Get("ate-target-actor"), 400)
			return
		}
		if r.Host != "bazel-buildd" {
			http.Error(w, "bad host "+r.Host, 400)
			return
		}
		if hits.Add(1) < 3 {
			http.Error(w, "upstream not ready", http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, `{"mode":"test","commit_id":"c","passed":true,"succeeded":true,"invocation_id":"inv","stats":{"total_actions":3,"remote_cache_hits":2},"target_results":[{"target":"//a:b","status":"TARGET_STATUS_PASSED","passed":true}]}`)
	}))
	defer srv.Close()
	rb, err := NewRouterBuildd(srv.URL, "bazel-buildd", "", "")
	if err != nil {
		t.Fatal(err)
	}
	rb.RetryDelay = time.Millisecond
	out, err := rb.Build(context.Background(), sandbox.Ref{Atespace: "jj-server-build", Name: "b-123"}, buildd.BuildRequest{ProjectID: "p", CommitID: "c", Targets: []string{"//a:b"}, Mode: "test"})
	if err != nil {
		t.Fatalf("Build via router: %v", err)
	}
	if !out.Passed || out.Stats.RemoteCacheHits != 2 || hits.Load() != 3 {
		t.Fatalf("out=%+v hits=%d", out, hits.Load())
	}

	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(400)
		_, _ = io.WriteString(w, `{"error":"invalid commit_id"}`)
	}))
	defer bad.Close()
	rb2, _ := NewRouterBuildd(bad.URL, "", "", "")
	_, err = rb2.Build(context.Background(), sandbox.Ref{Atespace: "a", Name: "b"}, buildd.BuildRequest{})
	var be *BuilddError
	if !errors.As(err, &be) || be.Status != 400 || be.Message != "invalid commit_id" {
		t.Fatalf("4xx error = %v", err)
	}
}

func TestConcurrentWarmSameBaseSharesOneWarmUp(t *testing.T) {
	h := newHarness(t, 60)
	var wg sync.WaitGroup
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := h.svc.Warm(operatorCtx(), &buildv1.WarmRequest{ProjectId: testProject, BaseCommitId: baseA, Targets: []string{"//..."}}); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if n := h.bd.warmCalls.Load(); n != 1 {
		t.Fatalf("warm-ups = %d, want 1", n)
	}
}

func TestLimiterContextCancelReleasesQueue(t *testing.T) {
	l := NewLimiter(1)
	rel, err := l.Acquire(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := l.Acquire(ctx, "b"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	if q, _ := l.Stats(); q != 0 {
		t.Fatalf("queued after cancel = %d", q)
	}
	rel()
	rel() // idempotent
	if l.Active() != 0 {
		t.Fatalf("active = %d", l.Active())
	}
	got, release := l.TryAcquireGlobal(5)
	if got != 1 {
		t.Fatalf("TryAcquireGlobal = %d, want 1", got)
	}
	release()
	if l.Free() != 1 {
		t.Fatal("slots not returned")
	}
}

func TestPercentiles(t *testing.T) {
	var s []time.Duration
	for i := 1; i <= 100; i++ {
		s = append(s, time.Duration(i)*time.Millisecond)
	}
	p := PercentilesOf(s)
	if p.P50 != 50 || p.P95 != 95 || p.P99 != 99 || p.Max != 100 || p.Count != 100 {
		t.Fatalf("%+v", p)
	}
}

func TestRouterBuilddClientCertBundle(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	bundlePEM := append(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})...,
	)
	dir := t.TempDir()
	bundlePath := filepath.Join(dir, "credential-bundle.pem")
	if err := os.WriteFile(bundlePath, bundlePEM, 0o600); err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	parsedCA, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(parsedCA)
	srvCert, err := tls.X509KeyPair(bundlePEM, bundlePEM)
	if err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			http.Error(w, "no client cert", http.StatusUnauthorized)
			return
		}
		_, _ = io.WriteString(w, `{"warm_tag":"t1"}`)
	}))
	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{srvCert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	srv.StartTLS()
	defer srv.Close()

	rb, err := NewRouterBuildd(srv.URL, "bazel-buildd", caPath, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := rb.SetClientCertBundle(bundlePath); err != nil {
		t.Fatal(err)
	}
	out, err := rb.Warm(context.Background(), sandbox.Ref{Atespace: "jj-server-build", Name: "b-1"}, buildd.WarmRequest{ProjectID: "p"})
	if err != nil {
		t.Fatalf("Warm with client cert bundle: %v", err)
	}
	if out.WarmTag != "t1" {
		t.Fatalf("warm_tag = %q, want t1", out.WarmTag)
	}
}

func TestRouterBuilddConnectTunnel(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	bundlePEM := append(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})...,
	)
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	bundlePath := filepath.Join(dir, "credential-bundle.pem")
	if err := os.WriteFile(bundlePath, bundlePEM, 0o600); err != nil {
		t.Fatal(err)
	}
	parsedCA, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(parsedCA)
	srvCert, err := tls.X509KeyPair(bundlePEM, bundlePEM)
	if err != nil {
		t.Fatal(err)
	}

	lis, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{srvCert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()

	var gotConnect, gotActor, gotProxyAuth, gotInnerHost, gotInnerAuth string
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := lis.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		br := bufio.NewReader(conn)
		req, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		gotConnect = req.Method + " " + req.Host
		gotActor = req.Header.Get("ate-target-actor")
		gotProxyAuth = req.Header.Get("Proxy-Authorization")
		_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
		inner, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		gotInnerHost = inner.Host
		gotInnerAuth = inner.Header.Get("Authorization")
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 17\r\n\r\n{\"warm_tag\":\"t2\"}")
	}()

	tokPath := filepath.Join(dir, "router.tok")
	if err := os.WriteFile(tokPath, []byte("router-secret-tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	rb, err := NewRouterBuildd("https://"+lis.Addr().String(), "bazel-buildd", caPath, tokPath)
	if err != nil {
		t.Fatal(err)
	}
	// Configure target port BEFORE client cert bundle to verify call-order independence.
	if err := rb.SetTargetPort(8080); err != nil {
		t.Fatal(err)
	}
	if err := rb.SetClientCertBundle(bundlePath); err != nil {
		t.Fatal(err)
	}
	if tr := rb.Client.Transport.(*http.Transport); tr.Proxy != nil {
		t.Fatal("SetTargetPort must clear Transport.Proxy so HTTP_PROXY cannot hijack CONNECT")
	}
	if _, err := rb.Warm(context.Background(), sandbox.Ref{}, buildd.WarmRequest{ProjectID: "p"}); err == nil {
		t.Fatal("expected error for empty actor ref on CONNECT tunnel")
	}
	out, err := rb.Warm(context.Background(), sandbox.Ref{Atespace: "jj-server-build", Name: "b-8080"}, buildd.WarmRequest{ProjectID: "p"})
	if err != nil {
		t.Fatalf("Warm via CONNECT tunnel: %v", err)
	}
	<-done
	if out.WarmTag != "t2" || gotConnect != "CONNECT bazel-buildd:8080" || gotActor != "jj-server-build/b-8080" || gotInnerHost != "bazel-buildd" {
		t.Fatalf("got out=%+v connect=%q actor=%q innerHost=%q", out, gotConnect, gotActor, gotInnerHost)
	}
	if gotProxyAuth != "Bearer router-secret-tok" || gotInnerAuth != "" {
		t.Fatalf("proxyAuth=%q innerAuth=%q, want router token on CONNECT only", gotProxyAuth, gotInnerAuth)
	}
}

type errCommitTokenMinter struct{ err error }

func (e errCommitTokenMinter) MintCommitToken(_ context.Context, _ auth.CommitTokenRequest) (string, error) {
	return "", e.err
}

type fakeWarmBaseResolver struct {
	tag  string
	base string
}

func (f fakeWarmBaseResolver) WarmTag(_ context.Context, _ string) (string, error) {
	return f.tag, nil
}

func (f fakeWarmBaseResolver) WarmBaseCommit(_ context.Context, _, _ string) (string, error) {
	return f.base, nil
}

func TestCommitScopedCredentialMintedPerBuildAndForwarded(t *testing.T) {
	minter, err := auth.NewHMACCommitTokenMinter(
		[]byte("bazel-build-service-test-secret-012345"),
		15*time.Minute,
		"system:serviceaccount:jj-server-system:bazel-build",
	)
	if err != nil {
		t.Fatalf("NewHMACCommitTokenMinter: %v", err)
	}

	h := newHarness(t, 4)
	h.svc.commitTokens = minter

	// 1. Warm mints a commit-scoped token strictly for (testProject, baseA) with empty BaseCommitID.
	mustWarm(t, h, baseA)
	h.bd.mu.Lock()
	warmTok := h.bd.lastWarmCommitToken
	h.bd.mu.Unlock()
	if !strings.HasPrefix(warmTok, auth.CommitTokenPrefix) {
		t.Fatalf("Warm did not attach commit-scoped token, got %q", warmTok)
	}
	warmClaims, err := minter.VerifyCommitToken(warmTok)
	if err != nil {
		t.Fatalf("VerifyCommitToken(warm): %v", err)
	}
	if warmClaims.ProjectID != testProject || warmClaims.CommitID != baseA || warmClaims.BaseCommitID != "" {
		t.Fatalf("warm claims = %+v, want project=%s commit=%s baseCommit=''", warmClaims, testProject, baseA)
	}

	// 2. Test mints a distinct commit-scoped token for (testProject, commitX) carrying warm BaseCommitID=baseA
	//    so incremental Checkout(from_tree_id=<warm_tree>, to_commit_id=commitX) is authorized.
	if _, err := h.svc.Test(actorCtx("agent-1"), &buildv1.TestRequest{
		ProjectId: testProject,
		CommitId:  commitX,
		Targets:   []string{"//shop/core:core_test"},
	}); err != nil {
		t.Fatalf("Test(commitX): %v", err)
	}
	h.bd.mu.Lock()
	buildTok := h.bd.lastBuildCommitToken
	h.bd.mu.Unlock()
	if buildTok == warmTok {
		t.Fatal("build token must be minted per target commit, not reused from warm")
	}
	buildClaims, err := minter.VerifyCommitToken(buildTok)
	if err != nil {
		t.Fatalf("VerifyCommitToken(build): %v", err)
	}
	if buildClaims.ProjectID != testProject || buildClaims.CommitID != commitX || buildClaims.BaseCommitID != baseA {
		t.Fatalf("build claims = %+v, want project=%s commit=%s baseCommit=%s", buildClaims, testProject, commitX, baseA)
	}

	// 2b. Cross-replica Test (fresh Service that didn't run Warm) resolves baseCommit via WarmBaseResolver.
	h2 := newHarness(t, 4)
	h2.svc.sub = h.sub
	h2.svc.tags = NewTagManager(h.sub, h2.svc.cfg.Atespace, h2.svc.logger)
	h2.svc.resolver = fakeWarmBaseResolver{tag: WarmTagName(baseA), base: baseA}
	h2.svc.commitTokens = minter
	if _, err := h2.svc.Test(actorCtx("agent-2"), &buildv1.TestRequest{
		ProjectId: testProject,
		CommitId:  commitX,
		Targets:   []string{"//shop/core:core_test"},
	}); err != nil {
		t.Fatalf("cross-replica Test(commitX): %v", err)
	}
	h2.bd.mu.Lock()
	crossReplicaTok := h2.bd.lastBuildCommitToken
	h2.bd.mu.Unlock()
	crossClaims, err := minter.VerifyCommitToken(crossReplicaTok)
	if err != nil {
		t.Fatalf("VerifyCommitToken(cross-replica): %v", err)
	}
	if crossClaims.CommitID != commitX || crossClaims.BaseCommitID != baseA {
		t.Fatalf("cross-replica claims = %+v, want commit=%s baseCommit=%s", crossClaims, commitX, baseA)
	}

	// 3. Minting failure fails closed and does NOT invoke buildd.
	beforeCalls := h.bd.buildCalls.Load()
	h.svc.commitTokens = errCommitTokenMinter{err: errors.New("secret unavailable")}
	_, err = h.svc.Test(actorCtx("agent-1"), &buildv1.TestRequest{
		ProjectId: testProject,
		CommitId:  commitX,
		Targets:   []string{"//shop/core:core_test"},
	})
	if status.Code(err) != codes.Internal {
		t.Fatalf("mint error returned code %v, want Internal", status.Code(err))
	}
	if h.bd.buildCalls.Load() != beforeCalls {
		t.Fatal("buildd must not be called when commit-scoped token minting fails")
	}

	// 4. RouterBuildd forwards X-JJ-Server-Commit-Token header on HTTP POST.
	var gotHeader string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader = r.Header.Get(CommitTokenHeader)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"mode":"build","commit_id":"`+commitX+`","passed":true,"succeeded":true}`)
	}))
	defer srv.Close()
	rb, err := NewRouterBuildd(srv.URL, "bazel-buildd", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rb.Build(WithCommitToken(context.Background(), buildTok), sandbox.Ref{Atespace: "jj-server-build", Name: "b-1"}, buildd.BuildRequest{
		ProjectID: testProject,
		CommitID:  commitX,
		Targets:   []string{"//..."},
		Mode:      "build",
	}); err != nil {
		t.Fatalf("RouterBuildd.Build: %v", err)
	}
	if gotHeader != buildTok {
		t.Fatalf("RouterBuildd sent %s=%q, want %q", CommitTokenHeader, gotHeader, buildTok)
	}
}

type unsupportedTaggedSandbox struct {
	*fakeSandbox
}

func (u *unsupportedTaggedSandbox) CreateActor(ctx context.Context, actor, template sandbox.Ref, sourceTag *sandbox.Ref) error {
	if sourceTag != nil && strings.TrimSpace(sourceTag.Name) != "" {
		return fmt.Errorf("%w: k8s sandbox backend cannot clone warm tag %s without Kubernetes Pod Snapshot support", sandbox.ErrUnsupported, sourceTag.String())
	}
	return u.fakeSandbox.CreateActor(ctx, actor, template, nil)
}

func TestColdBuilderFallbackOnErrUnsupportedWithWarmTag(t *testing.T) {
	minter, err := auth.NewHMACCommitTokenMinter(
		[]byte("bazel-build-k8s-cold-fallback-secret-01"),
		15*time.Minute,
		"system:serviceaccount:jj-server-system:bazel-build",
	)
	if err != nil {
		t.Fatalf("NewHMACCommitTokenMinter: %v", err)
	}

	h := newHarness(t, 4)
	k8sSub := &unsupportedTaggedSandbox{fakeSandbox: h.sub}
	cfg := h.svc.cfg
	cfg.ColdBuildersAllowed = true
	svc := NewService(cfg, Deps{
		Sandbox:      k8sSub,
		Buildd:       h.bd,
		Mirror:       h.mirror,
		CommitTokens: minter,
		Meta:         h.rec,
		Resolver:     fakeWarmBaseResolver{tag: WarmTagName(baseA), base: baseA},
		Logger:       h.svc.logger,
	})

	resp, err := svc.Test(actorCtx("k8s-agent-1"), &buildv1.TestRequest{
		ProjectId: testProject,
		CommitId:  commitX,
		Targets:   []string{"//shop/core:core_test"},
	})
	if err != nil {
		t.Fatalf("Test with ColdBuildersAllowed + ErrUnsupported warm tag: %v", err)
	}
	if !resp.GetPassed() {
		t.Fatalf("Test Passed = false, want true")
	}
	if resp.GetWarmTagUsed() != "" {
		t.Fatalf("WarmTagUsed = %q, want empty on cold fallback", resp.GetWarmTagUsed())
	}

	st := h.sub.Stats()
	if st.LiveActors != 0 {
		t.Fatalf("LiveActors = %d, want 0 after cold build cleanup", st.LiveActors)
	}
	var sawColdCreate bool
	for _, c := range st.Calls {
		if c.Op == "CreateActor" && c.Arg == "" {
			sawColdCreate = true
		}
	}
	if !sawColdCreate {
		t.Fatalf("expected cold CreateActor call with empty source tag, got calls: %+v", st.Calls)
	}

	h.bd.mu.Lock()
	tok := h.bd.lastBuildCommitToken
	h.bd.mu.Unlock()
	claims, err := minter.VerifyCommitToken(tok)
	if err != nil {
		t.Fatalf("VerifyCommitToken: %v", err)
	}
	if claims.CommitID != commitX || claims.BaseCommitID != "" {
		t.Fatalf("cold fallback token claims = %+v, want commit=%s baseCommit=''", claims, commitX)
	}

	// Explicit WarmTag override must still fail closed with Unimplemented.
	_, err = svc.Test(actorCtx("k8s-agent-1"), &buildv1.TestRequest{
		ProjectId: testProject,
		CommitId:  commitX,
		Targets:   []string{"//shop/core:core_test"},
		WarmTag:   WarmTagName(baseA),
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("explicit WarmTag override error = %v, want Unimplemented", err)
	}

	// ColdBuildersAllowed=false must still fail closed with Unimplemented.
	cfgNoCold := cfg
	cfgNoCold.ColdBuildersAllowed = false
	svcNoCold := NewService(cfgNoCold, Deps{
		Sandbox:  k8sSub,
		Buildd:   h.bd,
		Resolver: fakeWarmBaseResolver{tag: WarmTagName(baseA), base: baseA},
		Logger:   h.svc.logger,
	})
	_, err = svcNoCold.Test(actorCtx("sub-agent-1"), &buildv1.TestRequest{
		ProjectId: testProject,
		CommitId:  commitX,
		Targets:   []string{"//shop/core:core_test"},
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("ColdBuildersAllowed=false error = %v, want Unimplemented", err)
	}
}

func mustWarm(t *testing.T, h *harness, base string) {
	t.Helper()
	if _, err := h.svc.Warm(operatorCtx(), &buildv1.WarmRequest{ProjectId: testProject, BaseCommitId: base, Targets: []string{"//..."}}); err != nil {
		t.Fatalf("Warm(%s): %v", base, err)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within 5s")
		}
		time.Sleep(2 * time.Millisecond)
	}
}
