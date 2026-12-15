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
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"jjserver.io/jjserver/build/bazel-build/pkg/auth"
	"jjserver.io/jjserver/build/bazel-build/pkg/sandbox"
	"jjserver.io/jjserver/build/buildd/pkg/bep"
	buildd "jjserver.io/jjserver/build/buildd/pkg/server"
	buildv1 "jjserver.io/jjserver/proto/gen/go/jjserver/build/v1"
)

// Config configures the Builds service.
type Config struct {
	// Atespace holds builder actors and warm tags, `jj-server-build`.
	Atespace string
	// Template is the builder ActorTemplate, `jj-server-builder`.
	Template string
	// EgressPolicyJSON is the protojson EgressPolicy attached to every builder.
	EgressPolicyJSON []byte
	// Capacity is the WorkerPool/builders capacity (60).
	Capacity int
	// RequireMirror makes Warm fail when MirrorTree fails.
	RequireMirror bool
	// WarmTimeout bounds one Warm call after it leaves the queue.
	WarmTimeout time.Duration
	// BuildTimeout bounds one Test or Build call after it leaves the queue.
	BuildTimeout time.Duration
	// CleanupTimeout bounds actor deletion after the caller has gone.
	CleanupTimeout time.Duration
	// PrewarmAfterWarm runs one pre-warm wave after each new warm tag.
	PrewarmAfterWarm bool
	// ColdBuildersAllowed permits Test/Build to spawn fresh cold builder sandboxes
	// when no warm snapshot tag is available (enabled in ORCHESTRATOR_BACKEND=k8s).
	ColdBuildersAllowed bool
}

// DefaultConfig returns production defaults from Section 5.4 and 5.8.
func DefaultConfig() Config {
	return Config{
		Atespace:       "jj-server-build",
		Template:       "jj-server-builder",
		Capacity:       60,
		RequireMirror:  true,
		WarmTimeout:    45 * time.Minute,
		BuildTimeout:   30 * time.Minute,
		CleanupTimeout: 2 * time.Minute,
	}
}

// Service implements jjserver.build.v1.Builds.
type Service struct {
	buildv1.UnimplementedBuildsServer

	cfg          Config
	sub          sandbox.Backend
	buildd       Buildd
	mirror       Mirrorer
	commitTokens auth.CommitTokenMinter
	meta         *MetaRecorder
	resolver     WarmTagResolver
	limiter      *Limiter
	tags         *TagManager
	logger       *slog.Logger

	warmMu    sync.Mutex
	warmCalls map[string]*warmCall

	resumeTag   *latencies
	resumeWarm  *latencies
	resumePre   *latencies
	buildLat    *latencies
	coldFallbck atomic.Int64
	builds      atomic.Int64
	buildErrors atomic.Int64
	warms       atomic.Int64
	prewarmed   atomic.Int64
}

type warmCall struct {
	done chan struct{}
	resp *buildv1.WarmResponse
	err  error
}

// Deps holds the Service's collaborators.
type Deps struct {
	// Sandbox is the orchestrator-neutral builder backend (preferred over Substrate).
	Sandbox sandbox.Backend
	// Substrate is kept for backward compatibility; used when Sandbox is nil.
	Substrate    sandbox.Backend
	Buildd       Buildd
	Mirror       Mirrorer
	CommitTokens auth.CommitTokenMinter
	Meta         *MetaRecorder
	Resolver     WarmTagResolver
	Logger       *slog.Logger
}

// NewService builds a Service.
func NewService(cfg Config, d Deps) *Service {
	if d.Logger == nil {
		d.Logger = slog.Default()
	}
	if cfg.CleanupTimeout == 0 {
		cfg.CleanupTimeout = 2 * time.Minute
	}
	backend := d.Sandbox
	if backend == nil {
		backend = d.Substrate
	}
	return &Service{
		cfg:          cfg,
		sub:          backend,
		buildd:       d.Buildd,
		mirror:       d.Mirror,
		commitTokens: d.CommitTokens,
		meta:         d.Meta,
		resolver:     d.Resolver,
		limiter:      NewLimiter(cfg.Capacity),
		tags:         NewTagManager(backend, cfg.Atespace, d.Logger),
		logger:       d.Logger,
		warmCalls:    map[string]*warmCall{},
		resumeTag:    newLatencies(4096),
		resumeWarm:   newLatencies(256),
		resumePre:    newLatencies(4096),
		buildLat:     newLatencies(4096),
	}
}

func (s *Service) withCommitScopedToken(ctx context.Context, project, commit, baseCommit string) (context.Context, error) {
	if s.commitTokens == nil {
		return ctx, nil
	}
	tok, err := s.commitTokens.MintCommitToken(ctx, auth.CommitTokenRequest{
		ProjectID:    project,
		CommitID:     commit,
		BaseCommitID: baseCommit,
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "mint commit-scoped credential for %s/%s: %v", project, commit, err)
	}
	return WithCommitToken(ctx, tok), nil
}

func (s *Service) resolveBaseCommit(ctx context.Context, project, tag string) string {
	if tag == "" {
		return ""
	}
	if base := s.tags.BaseCommitForTag(tag); base != "" {
		return base
	}
	if br, ok := s.resolver.(WarmBaseResolver); ok && br != nil {
		base, err := br.WarmBaseCommit(ctx, project, tag)
		if err != nil {
			s.logger.Warn("resolve warm base commit failed", "project_id", project, "tag", tag, "err", err)
			return ""
		}
		if base != "" {
			s.tags.LearnWithBase(project, tag, base)
			return base
		}
	}
	return ""
}

// Limiter exposes the concurrency limiter for tests and /statz.
func (s *Service) Limiter() *Limiter { return s.limiter }

// Tags exposes the tag manager for tests and /statz.
func (s *Service) Tags() *TagManager { return s.tags }

var (
	projectRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)
	commitRe  = regexp.MustCompile(`^([0-9a-f]{40}|[0-9a-f]{64})$`)
	tagRe     = regexp.MustCompile(`^bazel-warm-[0-9a-f]{12}$`)
)

func validateTargets(targets []string) ([]string, error) {
	if len(targets) == 0 {
		return nil, errors.New("at least one target is required")
	}
	out := make([]string, 0, len(targets))
	for i, t := range targets {
		t = strings.TrimSpace(t)
		if t == "" || strings.HasPrefix(t, "-") || strings.ContainsAny(t, " \t\r\n\x00") {
			return nil, fmt.Errorf("targets[%d] %q is not a Bazel target pattern", i, targets[i])
		}
		out = append(out, t)
	}
	return out, nil
}

func validateProjectCommit(project, commit string) error {
	if !projectRe.MatchString(project) {
		return fmt.Errorf("invalid project_id %q", project)
	}
	if !commitRe.MatchString(commit) {
		return fmt.Errorf("invalid commit id %q: want 40 or 64 lowercase hex digits", commit)
	}
	return nil
}

// WarmTagName returns `bazel-warm-<base12>`.
func WarmTagName(baseCommit string) string { return "bazel-warm-" + baseCommit[:12] }

func newBuildID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func callerOf(ctx context.Context) (auth.Identity, error) {
	id, ok := auth.FromContext(ctx)
	if !ok {
		return auth.Identity{}, status.Error(codes.Unauthenticated, "no verified caller")
	}
	return id, nil
}

func isNotFound(err error) bool { return errors.Is(err, sandbox.ErrNotFound) }

func (s *Service) ref(name string) sandbox.Ref {
	return sandbox.Ref{Atespace: s.cfg.Atespace, Name: name}
}

// deleteActor deletes a builder with a context that outlives the caller.
func (s *Service) deleteActor(actor sandbox.Ref) {
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.CleanupTimeout)
	defer cancel()
	if err := s.sub.DeleteActor(ctx, actor); err != nil && !isNotFound(err) {
		s.logger.Error("delete builder failed; actor leaked", "actor", actor.String(), "err", err)
	}
}

// Warm implements jjserver.build.v1.Builds.Warm.
func (s *Service) Warm(ctx context.Context, req *buildv1.WarmRequest) (*buildv1.WarmResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	if err := validateProjectCommit(req.GetProjectId(), req.GetBaseCommitId()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	targets, err := validateTargets(req.GetTargets())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	tag := WarmTagName(req.GetBaseCommitId())

	// Concurrent Warm calls for one base share one warm-up on this replica.
	s.warmMu.Lock()
	if c, ok := s.warmCalls[tag]; ok {
		s.warmMu.Unlock()
		select {
		case <-c.done:
			return c.resp, c.err
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	c := &warmCall{done: make(chan struct{})}
	s.warmCalls[tag] = c
	s.warmMu.Unlock()
	defer func() {
		close(c.done)
		s.warmMu.Lock()
		delete(s.warmCalls, tag)
		s.warmMu.Unlock()
	}()

	c.resp, c.err = s.warm(ctx, caller, req.GetProjectId(), req.GetBaseCommitId(), targets, tag)
	return c.resp, c.err
}

func (s *Service) warm(ctx context.Context, caller auth.Identity, project, base string, targets []string, tag string) (*buildv1.WarmResponse, error) {
	start := time.Now()
	release, err := s.limiter.Acquire(ctx, caller.Key())
	if err != nil {
		return nil, status.FromContextError(err).Err()
	}
	defer release()
	ctx, cancel := context.WithTimeout(ctx, s.cfg.WarmTimeout)
	defer cancel()
	log := s.logger.With("rpc", "Warm", "project_id", project, "base_commit_id", base, "tag", tag, "caller", caller.Subject)

	exists, err := s.sub.TagExists(ctx, s.ref(tag))
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "substrate GetTag: %v", err)
	}
	if exists {
		log.Info("warm tag already exists; reusing it")
		s.tags.SetCurrentWithBase(project, tag, base)
		go s.gc()
		return &buildv1.WarmResponse{WarmTag: tag, BaseCommitId: base, DurationMs: time.Since(start).Milliseconds(), Stats: &buildv1.BuildStats{}}, nil
	}

	if s.mirror != nil {
		mr, err := s.mirror.MirrorTree(ctx, project, base)
		if err != nil {
			if s.cfg.RequireMirror {
				return nil, status.Errorf(codes.Unavailable, "jj-server MirrorTree(%s): %v", base, err)
			}
			log.Warn("MirrorTree failed; Bazel will upload missing blobs itself", "err", err)
		} else {
			log.Info("MirrorTree done", "tree_id", mr.GetTreeId(), "total_blobs", mr.GetTotalBlobs(), "uploaded_blobs", mr.GetUploadedBlobs(), "uploaded_bytes", mr.GetUploadedBytes())
		}
	}

	actor := s.ref("warm-" + base[:12])
	// A crashed earlier warm-up can leave the actor behind; start clean.
	if err := s.sub.DeleteActor(ctx, actor); err != nil && !isNotFound(err) {
		return nil, status.Errorf(codes.Unavailable, "substrate DeleteActor(stale %s): %v", actor, err)
	}
	if err := s.sub.CreateActor(ctx, actor, s.ref(s.cfg.Template), nil); err != nil {
		return nil, status.Errorf(codes.Unavailable, "substrate CreateActor(%s): %v", actor, err)
	}
	defer s.deleteActor(actor)
	if err := s.sub.CreateEgressPolicy(ctx, actor, s.cfg.EgressPolicyJSON); err != nil {
		return nil, status.Errorf(codes.Unavailable, "substrate CreateActorEgressPolicy(%s): %v", actor, err)
	}
	rs := time.Now()
	if _, err := s.sub.ResumeActor(ctx, actor); err != nil {
		return nil, status.Errorf(codes.Unavailable, "substrate ResumeActor(%s): %v", actor, err)
	}
	s.resumeWarm.add(time.Since(rs))

	warmCtx, err := s.withCommitScopedToken(ctx, project, base, "")
	if err != nil {
		return nil, err
	}
	wr, err := s.buildd.Warm(warmCtx, actor, buildd.WarmRequest{ProjectID: project, BaseCommitID: base, Targets: targets})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "buildd POST /warm: %v", err)
	}
	if !wr.Passed {
		log.Warn("warm-up targets did not all pass; tagging the warm server anyway", "invocation_id", wr.InvocationID)
	}
	if err := s.sub.SuspendActor(ctx, actor, true); err != nil {
		if errors.Is(err, sandbox.ErrUnsupported) {
			return nil, status.Errorf(codes.Unimplemented, "sandbox SuspendActor(%s, SYNCHRONOUS): %v", actor, err)
		}
		return nil, status.Errorf(codes.Unavailable, "sandbox SuspendActor(%s, SYNCHRONOUS): %v", actor, err)
	}
	if err := s.sub.CreateTag(ctx, s.ref(tag), actor); err != nil && !errors.Is(err, sandbox.ErrAlreadyExists) {
		if errors.Is(err, sandbox.ErrUnsupported) {
			return nil, status.Errorf(codes.Unimplemented, "sandbox CreateTag(%s): %v", tag, err)
		}
		return nil, status.Errorf(codes.Unavailable, "sandbox CreateTag(%s): %v", tag, err)
	}
	s.tags.SetCurrentWithBase(project, tag, base)
	s.warms.Add(1)
	log.Info("warm tag created", "invocation_id", wr.InvocationID, "duration_ms", time.Since(start).Milliseconds())
	go s.gc()
	if s.cfg.PrewarmAfterWarm {
		go func() {
			pctx, pcancel := context.WithTimeout(context.Background(), 10*time.Minute)
			defer pcancel()
			if _, err := s.Prewarm(pctx, tag, 0); err != nil {
				s.logger.Warn("pre-warm wave failed", "tag", tag, "err", err)
			}
		}()
	}
	return &buildv1.WarmResponse{
		WarmTag:       tag,
		BaseCommitId:  base,
		InvocationId:  wr.InvocationID,
		PortalUrl:     wr.PortalURL,
		DurationMs:    time.Since(start).Milliseconds(),
		Stats:         toStats(wr.Stats, wr.ServerPID, wr.PackagesLoaded),
		TargetResults: toTargets(wr.TargetResults),
	}, nil
}

// Test implements jjserver.build.v1.Builds.Test.
func (s *Service) Test(ctx context.Context, req *buildv1.TestRequest) (*buildv1.TestResponse, error) {
	r, err := s.run(ctx, "test", req.GetProjectId(), req.GetCommitId(), req.GetTargets(), req.GetWarmTag())
	if err != nil {
		return nil, err
	}
	resp := &buildv1.TestResponse{
		Passed:        r.out.Passed,
		TargetResults: toTargets(r.out.TargetResults),
		InvocationId:  r.out.InvocationID,
		PortalUrl:     r.out.PortalURL,
		DurationMs:    r.duration.Milliseconds(),
		Stats:         toStats(r.out.Stats, r.out.ServerPID, r.out.PackagesLoaded),
		WarmTagUsed:   r.tag,
	}
	if s.meta != nil {
		s.meta.Enqueue(TestResultRecord{ProjectID: req.GetProjectId(), CommitID: req.GetCommitId(), BuildID: r.buildID, ActorSub: r.caller.Subject, ActorUID: r.caller.ActorUID, Response: resp})
	}
	return resp, nil
}

// Build implements jjserver.build.v1.Builds.Build.
func (s *Service) Build(ctx context.Context, req *buildv1.BuildRequest) (*buildv1.BuildResponse, error) {
	r, err := s.run(ctx, "build", req.GetProjectId(), req.GetCommitId(), req.GetTargets(), req.GetWarmTag())
	if err != nil {
		return nil, err
	}
	return &buildv1.BuildResponse{
		Succeeded:     r.out.Succeeded,
		TargetResults: toTargets(r.out.TargetResults),
		InvocationId:  r.out.InvocationID,
		PortalUrl:     r.out.PortalURL,
		DurationMs:    r.duration.Milliseconds(),
		Stats:         toStats(r.out.Stats, r.out.ServerPID, r.out.PackagesLoaded),
		WarmTagUsed:   r.tag,
	}, nil
}

type runResult struct {
	out      buildd.BuildResponse
	tag      string
	buildID  string
	caller   auth.Identity
	duration time.Duration
}

func (s *Service) resolveTag(ctx context.Context, project, override string) (string, error) {
	if override != "" {
		if !tagRe.MatchString(override) {
			return "", status.Errorf(codes.InvalidArgument, "invalid warm_tag %q", override)
		}
		return override, nil
	}
	if s.resolver != nil {
		// Authoritative JjRepository.status.warmTag prevents stale per-replica tag cache skew.
		t, err := s.resolver.WarmTag(ctx, project)
		if err != nil {
			if cur := s.tags.Current(project); cur != "" {
				return cur, nil
			}
			return "", status.Errorf(codes.Unavailable, "read JjRepository.status.warmTag: %v", err)
		}
		if t != "" {
			s.tags.Sync(project, t)
			return t, nil
		}
	}
	if t := s.tags.Current(project); t != "" {
		return t, nil
	}
	return "", status.Errorf(codes.FailedPrecondition, "project %q has no warm tag; call Warm first", project)
}

func (s *Service) run(ctx context.Context, mode, project, commit string, rawTargets []string, override string) (*runResult, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	if err := validateProjectCommit(project, commit); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	targets, err := validateTargets(rawTargets)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	start := time.Now()
	release, err := s.limiter.Acquire(ctx, caller.Key())
	if err != nil {
		return nil, status.FromContextError(err).Err()
	}
	defer release()
	ctx, cancel := context.WithTimeout(ctx, s.cfg.BuildTimeout)
	defer cancel()

	buildID := newBuildID()
	actor := s.ref("b-" + buildID)
	log := s.logger.With("rpc", mode, "project_id", project, "commit_id", commit, "actor", actor.Name, "caller", caller.Subject)

	var tag string
	var unpin func()
	createCold := func() error {
		tag = ""
		unpin = func() {}
		if createErr := s.sub.CreateActor(ctx, actor, s.ref(s.cfg.Template), nil); createErr != nil {
			s.buildErrors.Add(1)
			return status.Errorf(codes.Unavailable, "sandbox CreateActor(%s cold): %v", actor, createErr)
		}
		return nil
	}
	for attempt := 0; ; attempt++ {
		tag, err = s.resolveTag(ctx, project, override)
		if err != nil {
			if s.cfg.ColdBuildersAllowed && override == "" && status.Code(err) == codes.FailedPrecondition {
				if coldErr := createCold(); coldErr != nil {
					return nil, coldErr
				}
				break
			}
			return nil, err
		}
		unpin = s.tags.Pin(tag)
		tagRef := s.ref(tag)
		err = s.sub.CreateActor(ctx, actor, s.ref(s.cfg.Template), &tagRef)
		if err == nil {
			break
		}
		unpin()
		if errors.Is(err, sandbox.ErrUnsupported) {
			if s.cfg.ColdBuildersAllowed && override == "" {
				log.Warn("warm tag cloning unsupported by sandbox backend; falling back to cold builder", "warm_tag", tag, "err", err)
				if coldErr := createCold(); coldErr != nil {
					return nil, coldErr
				}
				break
			}
			s.buildErrors.Add(1)
			return nil, status.Errorf(codes.Unimplemented, "sandbox CreateActor(%s from %s): %v", actor, tag, err)
		}
		if (isNotFound(err) || status.Code(err) == codes.FailedPrecondition) && override == "" && attempt == 0 {
			// The tag was deleted or invalidated by ActorTemplate rotation; drop cache and re-resolve once.
			s.tags.Forget(project, tag)
			continue
		}
		s.buildErrors.Add(1)
		return nil, status.Errorf(codes.Unavailable, "sandbox CreateActor(%s from %s): %v", actor, tag, err)
	}
	defer func() {
		s.deleteActor(actor)
		unpin()
		go s.gc()
	}()

	if err := s.sub.CreateEgressPolicy(ctx, actor, s.cfg.EgressPolicyJSON); err != nil {
		s.buildErrors.Add(1)
		return nil, status.Errorf(codes.Unavailable, "substrate CreateActorEgressPolicy(%s): %v", actor, err)
	}
	rs := time.Now()
	info, err := s.sub.ResumeActor(ctx, actor)
	if err != nil {
		s.buildErrors.Add(1)
		return nil, status.Errorf(codes.Unavailable, "substrate ResumeActor(%s): %v", actor, err)
	}
	s.resumeTag.add(time.Since(rs))
	if info.Fidelity == "ROOTFS" {
		s.coldFallbck.Add(1)
		log.Warn("builder restored as ROOTFS (cold Bazel server): the pool had no room for a MEMORY clone")
	}

	baseCommit := s.resolveBaseCommit(ctx, project, tag)
	buildCtx, err := s.withCommitScopedToken(ctx, project, commit, baseCommit)
	if err != nil {
		s.buildErrors.Add(1)
		return nil, err
	}
	out, err := s.buildd.Build(buildCtx, actor, buildd.BuildRequest{ProjectID: project, CommitID: commit, Targets: targets, Mode: mode})
	if err != nil {
		s.buildErrors.Add(1)
		return nil, status.Errorf(codes.Internal, "buildd POST /build: %v", err)
	}
	d := time.Since(start)
	s.buildLat.add(d)
	s.builds.Add(1)
	if !out.Passed && len(out.TargetResults) > 0 {
		excerpt := out.TargetResults[0].LogExcerpt
		if len(excerpt) > 512 {
			excerpt = excerpt[len(excerpt)-512:]
		}
		log.Warn("build finished (failed)", "passed", out.Passed, "invocation_id", out.InvocationID, "duration_ms", d.Milliseconds(),
			"actions", out.Stats.TotalActions, "remote_cache_hits", out.Stats.RemoteCacheHits, "remote_executions", out.Stats.RemoteExecutions,
			"warm_tag_used", tag, "log_excerpt", excerpt)
	} else {
		log.Info("build finished", "passed", out.Passed, "invocation_id", out.InvocationID, "duration_ms", d.Milliseconds(),
			"actions", out.Stats.TotalActions, "remote_cache_hits", out.Stats.RemoteCacheHits, "remote_executions", out.Stats.RemoteExecutions,
			"warm_tag_used", tag)
	}
	return &runResult{out: out, tag: tag, buildID: buildID, caller: caller, duration: d}, nil
}

func (s *Service) gc() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	s.tags.GC(ctx)
}

// PrewarmResult reports one pre-warm wave.
type PrewarmResult struct {
	Tag         string  `json:"tag"`
	Requested   int     `json:"requested"`
	Resumed     int     `json:"resumed"`
	Failed      int     `json:"failed"`
	ResumeP50Ms float64 `json:"resume_p50_ms"`
	ResumeP95Ms float64 `json:"resume_p95_ms"`
	ResumeMaxMs float64 `json:"resume_max_ms"`
}

// Prewarm resumes one wave of builders from tag, up to the free pool
// capacity, then deletes them (Section 5.4). It takes global limiter slots
// first, so the wave plus running builds never exceed the pool capacity and
// no `source_tag` clone falls back to a ROOTFS restore. n <= 0 means "fill
// the pool".
func (s *Service) Prewarm(ctx context.Context, tag string, n int) (PrewarmResult, error) {
	if !tagRe.MatchString(tag) {
		return PrewarmResult{}, fmt.Errorf("invalid tag %q", tag)
	}
	if n <= 0 || n > s.limiter.Capacity() {
		n = s.limiter.Capacity()
	}
	got, release := s.limiter.TryAcquireGlobal(n)
	defer release()
	res := PrewarmResult{Tag: tag, Requested: n}
	if got == 0 {
		return res, nil
	}
	unpin := s.tags.Pin(tag)
	defer unpin()
	lat := newLatencies(got)
	var wg sync.WaitGroup
	var mu sync.Mutex
	tagRef := s.ref(tag)
	for range got {
		wg.Add(1)
		go func() {
			defer wg.Done()
			actor := s.ref("pw-" + newBuildID())
			if err := s.sub.CreateActor(ctx, actor, s.ref(s.cfg.Template), &tagRef); err != nil {
				mu.Lock()
				res.Failed++
				mu.Unlock()
				return
			}
			defer s.deleteActor(actor)
			rs := time.Now()
			if _, err := s.sub.ResumeActor(ctx, actor); err != nil {
				mu.Lock()
				res.Failed++
				mu.Unlock()
				return
			}
			d := time.Since(rs)
			lat.add(d)
			s.resumePre.add(d)
			mu.Lock()
			res.Resumed++
			mu.Unlock()
		}()
	}
	wg.Wait()
	s.prewarmed.Add(int64(res.Resumed))
	p := lat.percentiles()
	res.ResumeP50Ms, res.ResumeP95Ms, res.ResumeMaxMs = p.P50, p.P95, p.Max
	go s.gc()
	return res, nil
}

// Stats is the /statz payload.
type Stats struct {
	Capacity          int         `json:"capacity"`
	ActiveBuilders    int         `json:"active_builders"`
	MaxActiveBuilders int         `json:"max_active_builders"`
	QueuedCalls       int         `json:"queued_calls"`
	Builds            int64       `json:"builds_total"`
	BuildErrors       int64       `json:"build_errors_total"`
	Warms             int64       `json:"warms_total"`
	Prewarmed         int64       `json:"prewarmed_total"`
	ColdFallbacks     int64       `json:"rootfs_fallbacks_total"`
	ResumeFromTagMs   Percentiles `json:"resume_from_tag_ms"`
	ResumePrewarmMs   Percentiles `json:"resume_prewarm_ms"`
	ResumeWarmActorMs Percentiles `json:"resume_warm_actor_ms"`
	BuildWallMs       Percentiles `json:"build_wall_ms"`
	MetaRecorded      int64       `json:"meta_recorded_total"`
	MetaRetried       int64       `json:"meta_retried_total"`
	MetaDropped       int64       `json:"meta_dropped_total"`
	RetiredTags       []string    `json:"retired_tags"`
	DeletedTags       []string    `json:"deleted_tags"`
}

// ResetLatencies clears the latency windows so a gate (E8) measures only the
// samples taken after the reset. Counters keep running.
func (s *Service) ResetLatencies() {
	for _, l := range []*latencies{s.resumeTag, s.resumeWarm, s.resumePre, s.buildLat} {
		l.reset()
	}
}

// Stats returns the current counters.
func (s *Service) Stats() Stats {
	queued, maxActive := s.limiter.Stats()
	st := Stats{
		Capacity:          s.limiter.Capacity(),
		ActiveBuilders:    s.limiter.Active(),
		MaxActiveBuilders: maxActive,
		QueuedCalls:       queued,
		Builds:            s.builds.Load(),
		BuildErrors:       s.buildErrors.Load(),
		Warms:             s.warms.Load(),
		Prewarmed:         s.prewarmed.Load(),
		ColdFallbacks:     s.coldFallbck.Load(),
		ResumeFromTagMs:   s.resumeTag.percentiles(),
		ResumePrewarmMs:   s.resumePre.percentiles(),
		ResumeWarmActorMs: s.resumeWarm.percentiles(),
		BuildWallMs:       s.buildLat.percentiles(),
		RetiredTags:       s.tags.Retired(),
		DeletedTags:       s.tags.Deleted(),
	}
	if s.meta != nil {
		st.MetaRecorded, st.MetaRetried, st.MetaDropped = s.meta.Counts()
	}
	return st
}

func toStats(b bep.BuildStats, serverPID int64, packagesLoaded *int64) *buildv1.BuildStats {
	var pkgLoaded int64
	if packagesLoaded != nil {
		pkgLoaded = *packagesLoaded
	}
	return &buildv1.BuildStats{
		TotalActions:     b.TotalActions,
		RemoteCacheHits:  b.RemoteCacheHits,
		RemoteExecutions: b.RemoteExecutions,
		LocalExecutions:  b.LocalExecutions,
		ServerPid:        serverPID,
		PackagesLoaded:   pkgLoaded,
	}
}

func toTargets(in []bep.TargetResult) []*buildv1.TargetResult {
	out := make([]*buildv1.TargetResult, 0, len(in))
	for _, t := range in {
		st := buildv1.TargetStatus(buildv1.TargetStatus_value[t.Status])
		out = append(out, &buildv1.TargetResult{
			Target:     t.Target,
			Status:     st,
			Passed:     t.Passed,
			DurationMs: t.DurationMs,
			LogExcerpt: t.LogExcerpt,
		})
	}
	return out
}
