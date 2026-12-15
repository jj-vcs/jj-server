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

// Package server implements the bazel-buildd HTTP server for builder actors.
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"jjserver.io/jjserver/build/buildd/pkg/bep"
)

const (
	// DefaultListenAddr is the default HTTP listen address inside the builder container.
	DefaultListenAddr = ":8080"
	// DefaultWorkspace is the default checkout directory inside the builder container.
	DefaultWorkspace = "/workspace"
	// DefaultJJBin is the default jj-lite CLI executable name.
	DefaultJJBin = "jj"
	// DefaultBazelBin is the default Bazel executable name.
	DefaultBazelBin = "bazel"
	// DefaultBEPFile is the default path where Bazel writes newline-delimited BEP JSON.
	DefaultBEPFile = "/tmp/bep.json"
	// DefaultJJServerURL is the default in-cluster jj-server gRPC endpoint.
	DefaultJJServerURL = "http://jj-server.jj-server-system.svc.cluster.local:50051"
	// DefaultBESResultsURL is the default bazel-build Portal invocation URL prefix.
	DefaultBESResultsURL = "http://bazel-build-portal.jj-server-build.svc.cluster.local:8081/bazel-invocations/"
	// DefaultRBETokenFile is the default projected ServiceAccount JWT path for K8s RBE/RemoteAsset.
	DefaultRBETokenFile = "/var/run/secrets/jjserver-build/token"
	// DefaultRBECredHelper is the default Bazel credential helper binary baked into jj-server-builder.
	DefaultRBECredHelper = "/usr/local/bin/jj-server-rbe-cred-helper"
	// CommitTokenHeader carries the single-commit read-only bearer token (`jjscs1.*`)
	// minted by bazel-build for Checkout/ReadTree/ReadBlob against jj-server.
	CommitTokenHeader = "X-JJ-Server-Commit-Token"

	maxRequestBodyBytes  = 1 << 20 // 1 MiB
	maxCapturedOutputLen = 64 * 1024
)

var (
	projectIDPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)
	revisionPattern  = regexp.MustCompile(`^[a-zA-Z0-9@][a-zA-Z0-9._:@~^-]{0,127}$`)
)

// Config configures a buildd HTTP server instance.
type Config struct {
	ListenAddr         string
	Workspace          string
	JJBin              string
	BazelBin           string
	BEPFile            string
	JJServerURL        string
	BESResultsURL      string
	RBETokenFile       string
	RBECredHelper      string
	DisableRBE         bool
	RequireCommitToken bool
	Logger             *slog.Logger
}

// DefaultConfig returns a Config populated with production defaults.
func DefaultConfig() Config {
	return Config{
		ListenAddr:    DefaultListenAddr,
		Workspace:     DefaultWorkspace,
		JJBin:         DefaultJJBin,
		BazelBin:      DefaultBazelBin,
		BEPFile:       DefaultBEPFile,
		JJServerURL:   DefaultJJServerURL,
		BESResultsURL: DefaultBESResultsURL,
		DisableRBE:    false,
		Logger:        slog.Default(),
	}
}

// WarmRequest is the JSON request body for POST /warm.
type WarmRequest struct {
	ProjectID    string   `json:"project_id"`
	BaseCommitID string   `json:"base_commit_id"`
	Targets      []string `json:"targets"`
	Server       string   `json:"server,omitempty"`
}

// WarmResponse is the JSON response body for POST /warm.
type WarmResponse struct {
	WarmTag       string             `json:"warm_tag"`
	BaseCommitID  string             `json:"base_commit_id"`
	Passed        bool               `json:"passed"`
	InvocationID  string             `json:"invocation_id"`
	PortalURL     string             `json:"portal_url"`
	DurationMs    int64              `json:"duration_ms"`
	Stats         bep.BuildStats     `json:"stats"`
	TargetResults []bep.TargetResult `json:"target_results"`
	// ServerPID and PackagesLoaded come from the BEP stream (bep.Summary).
	ServerPID      int64  `json:"server_pid"`
	PackagesLoaded *int64 `json:"packages_loaded,omitempty"`
}

// BuildRequest is the JSON request body for POST /build.
type BuildRequest struct {
	ProjectID string   `json:"project_id"`
	CommitID  string   `json:"commit_id"`
	Targets   []string `json:"targets"`
	Mode      string   `json:"mode,omitempty"`
}

// BuildResponse is the JSON response body for POST /build.
type BuildResponse struct {
	Mode          string             `json:"mode"`
	CommitID      string             `json:"commit_id"`
	Passed        bool               `json:"passed"`
	Succeeded     bool               `json:"succeeded"`
	InvocationID  string             `json:"invocation_id"`
	PortalURL     string             `json:"portal_url"`
	DurationMs    int64              `json:"duration_ms"`
	Stats         bep.BuildStats     `json:"stats"`
	TargetResults []bep.TargetResult `json:"target_results"`
	// ServerPID and PackagesLoaded come from the BEP stream (bep.Summary).
	ServerPID      int64  `json:"server_pid"`
	PackagesLoaded *int64 `json:"packages_loaded,omitempty"`
}

// Server serves /ready, /warm, and /build and serializes workspace/Bazel executions.
type Server struct {
	cfg Config
	sem chan struct{}
	mux *http.ServeMux
}

// New creates a new Server with defaults applied to unset non-boolean fields where appropriate.
func New(cfg Config) *Server {
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = DefaultListenAddr
	}
	if cfg.Workspace == "" {
		cfg.Workspace = DefaultWorkspace
	}
	if cfg.JJBin == "" {
		cfg.JJBin = DefaultJJBin
	}
	if cfg.BazelBin == "" {
		cfg.BazelBin = DefaultBazelBin
	}
	if cfg.BEPFile == "" {
		cfg.BEPFile = DefaultBEPFile
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	s := &Server{
		cfg: cfg,
		sem: make(chan struct{}, 1),
		mux: http.NewServeMux(),
	}
	s.mux.HandleFunc("GET /ready", s.handleReady)
	s.mux.HandleFunc("POST /warm", s.handleWarm)
	s.mux.HandleFunc("POST /build", s.handleBuild)
	return s
}

// Handler returns the HTTP handler for use with http.Server or httptest.Server.
func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) handleReady(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) handleWarm(w http.ResponseWriter, r *http.Request) {
	var req WarmRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	req.ProjectID = strings.TrimSpace(req.ProjectID)
	req.BaseCommitID = strings.TrimSpace(req.BaseCommitID)
	req.Server = strings.TrimSpace(req.Server)

	if err := validateProjectID(req.ProjectID); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := validateRevision("base_commit_id", req.BaseCommitID); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Server != "" {
		if err := validateServerAddr(req.Server); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	targets, err := normalizeAndValidateTargets(req.Targets)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	commitToken, statusCode, err := extractCommitToken(r, s.cfg.RequireCommitToken)
	if err != nil {
		writeError(w, statusCode, err.Error())
		return
	}

	ctx := r.Context()
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-ctx.Done():
		writeError(w, http.StatusRequestTimeout, "request canceled while waiting for builder lock")
		return
	}

	start := time.Now()
	base12 := req.BaseCommitID
	if len(base12) > 12 {
		base12 = base12[:12]
	}
	warmTag := "bazel-warm-" + base12
	repoID := req.ProjectID + "-warm-" + base12

	if err := os.MkdirAll(s.cfg.Workspace, 0o755); err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("prepare workspace: %v", err))
		return
	}

	effectiveServer := req.Server
	if effectiveServer == "" {
		effectiveServer = strings.TrimSpace(s.cfg.JJServerURL)
	}

	if commitToken != "" {
		// Commit-scoped credentials are strictly read-only and must not invoke `jj server init`
		// (which calls the mutating `Workspaces.OpenWorkspace` RPC). Bootstrap `.jj/jj-server.json`
		// locally with the empty tree ID and materialize the warm base commit via read-only `Checkout`.
		if err := writeReadOnlyWorkspaceMeta(s.cfg.Workspace, effectiveServer, req.ProjectID, repoID, req.BaseCommitID); err != nil {
			s.cfg.Logger.Error("bootstrap read-only workspace metadata failed", "project_id", req.ProjectID, "base_commit_id", req.BaseCommitID, "err", err)
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("bootstrap workspace metadata: %v", err))
			return
		}
		if out, err := s.runCommand(ctx, s.cfg.Workspace, req.ProjectID, effectiveServer, commitToken, s.cfg.JJBin, "server", "materialize", req.BaseCommitID); err != nil {
			s.cfg.Logger.Error("jj server materialize (warm) failed", "project_id", req.ProjectID, "base_commit_id", req.BaseCommitID, "err", err, "output", out)
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("jj server materialize failed: %v (%s)", err, strings.TrimSpace(out)))
			return
		}
	} else {
		jjArgs := []string{"server", "init", "--no-sync"}
		if effectiveServer != "" {
			jjArgs = append(jjArgs, "--server", effectiveServer)
		}
		jjArgs = append(jjArgs,
			"--project", req.ProjectID,
			"--repo", repoID,
			"--base", req.BaseCommitID,
			s.cfg.Workspace,
		)

		if out, err := s.runCommand(ctx, "", req.ProjectID, effectiveServer, "", s.cfg.JJBin, jjArgs...); err != nil {
			s.cfg.Logger.Error("jj server init failed", "project_id", req.ProjectID, "base_commit_id", req.BaseCommitID, "err", err, "output", out)
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("jj server init failed: %v (%s)", err, strings.TrimSpace(out)))
			return
		}
	}

	summary, passed, err := s.runBazelAndParseBEP(ctx, "test", "jj-server", req.ProjectID, effectiveServer, targets)
	if err != nil {
		s.cfg.Logger.Error("bazel warm execution failed", "project_id", req.ProjectID, "err", err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	resp := WarmResponse{
		WarmTag:        warmTag,
		BaseCommitID:   req.BaseCommitID,
		Passed:         passed,
		InvocationID:   summary.InvocationID,
		PortalURL:      s.portalURL(summary.InvocationID),
		DurationMs:     time.Since(start).Milliseconds(),
		Stats:          summary.Stats,
		TargetResults:  nonNilTargets(summary.TargetResults),
		ServerPID:      summary.ServerPID,
		PackagesLoaded: summary.PackagesLoaded,
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleBuild(w http.ResponseWriter, r *http.Request) {
	var req BuildRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	req.ProjectID = strings.TrimSpace(req.ProjectID)
	req.CommitID = strings.TrimSpace(req.CommitID)
	mode := strings.ToLower(strings.TrimSpace(req.Mode))
	if mode == "" {
		mode = "test"
	}

	if err := validateProjectID(req.ProjectID); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := validateRevision("commit_id", req.CommitID); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if mode != "test" && mode != "build" {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid mode %q: must be \"test\" or \"build\"", req.Mode))
		return
	}
	targets, err := normalizeAndValidateTargets(req.Targets)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	commitToken, statusCode, err := extractCommitToken(r, s.cfg.RequireCommitToken)
	if err != nil {
		writeError(w, statusCode, err.Error())
		return
	}

	ctx := r.Context()
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-ctx.Done():
		writeError(w, http.StatusRequestTimeout, "request canceled while waiting for builder lock")
		return
	}

	start := time.Now()
	if err := os.MkdirAll(s.cfg.Workspace, 0o755); err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("prepare workspace: %v", err))
		return
	}

	effectiveServer := strings.TrimSpace(s.cfg.JJServerURL)
	metaPath := filepath.Join(s.cfg.Workspace, ".jj", "jj-server.json")
	if _, err := os.Stat(metaPath); errors.Is(err, os.ErrNotExist) {
		// Cold builder Pod (e.g., orchestrator.mode=k8s without a prior /warm snapshot):
		// bootstrap read-only `.jj/jj-server.json` with the empty tree sentinel so
		// `jj server materialize` checks out the full target commit tree cleanly.
		if err := writeReadOnlyWorkspaceMeta(s.cfg.Workspace, effectiveServer, req.ProjectID, req.ProjectID+"-cold", req.CommitID); err != nil {
			s.cfg.Logger.Error("bootstrap cold workspace metadata failed", "project_id", req.ProjectID, "commit_id", req.CommitID, "err", err)
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("bootstrap workspace metadata: %v", err))
			return
		}
	}
	if out, err := s.runCommand(ctx, s.cfg.Workspace, req.ProjectID, effectiveServer, commitToken, s.cfg.JJBin, "server", "materialize", req.CommitID); err != nil {
		s.cfg.Logger.Error("jj server materialize failed", "project_id", req.ProjectID, "commit_id", req.CommitID, "err", err, "output", out)
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("jj server materialize failed: %v (%s)", err, strings.TrimSpace(out)))
		return
	}

	summary, ok, err := s.runBazelAndParseBEP(ctx, mode, "jj-server/agents", req.ProjectID, effectiveServer, targets)
	if err != nil {
		s.cfg.Logger.Error("bazel build execution failed", "project_id", req.ProjectID, "commit_id", req.CommitID, "mode", mode, "err", err)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	resp := BuildResponse{
		Mode:           mode,
		CommitID:       req.CommitID,
		Passed:         ok,
		Succeeded:      ok,
		InvocationID:   summary.InvocationID,
		PortalURL:      s.portalURL(summary.InvocationID),
		DurationMs:     time.Since(start).Milliseconds(),
		Stats:          summary.Stats,
		TargetResults:  nonNilTargets(summary.TargetResults),
		ServerPID:      summary.ServerPID,
		PackagesLoaded: summary.PackagesLoaded,
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) runBazelAndParseBEP(ctx context.Context, subcommand, remoteInstance, projectID, jjServer string, targets []string) (*bep.Summary, bool, error) {
	if err := os.MkdirAll(filepath.Dir(s.cfg.BEPFile), 0o755); err != nil {
		return nil, false, fmt.Errorf("prepare BEP directory: %w", err)
	}
	_ = os.Remove(s.cfg.BEPFile)

	startupArgs, rbeCmdArgs, cleanupRC, err := s.prepareRBEAuthArgs()
	if err != nil {
		return nil, false, err
	}
	if cleanupRC != nil {
		defer cleanupRC()
	}

	bazelArgs := make([]string, 0, len(startupArgs)+5+len(rbeCmdArgs)+len(targets))
	bazelArgs = append(bazelArgs, startupArgs...)
	bazelArgs = append(bazelArgs, subcommand)
	if !s.cfg.DisableRBE {
		// Pass --remote_instance_name AFTER --config=rbe so .bazelrc changes in agent
		// commits cannot override the bazel-build action cache tier.
		bazelArgs = append(bazelArgs,
			"--config=rbe",
			"--remote_instance_name="+remoteInstance,
		)
		bazelArgs = append(bazelArgs, rbeCmdArgs...)
	}
	bazelArgs = append(bazelArgs, "--build_event_json_file="+s.cfg.BEPFile)
	bazelArgs = append(bazelArgs, targets...)

	// Never forward jj-server commit-scoped credentials to Bazel/test subprocesses.
	bazelOut, runErr := s.runCommand(ctx, s.cfg.Workspace, projectID, jjServer, "", s.cfg.BazelBin, bazelArgs...)

	exitCode := 0
	if runErr != nil {
		var exitErr *exec.ExitError
		if !errors.As(runErr, &exitErr) {
			return nil, false, fmt.Errorf("execute bazel %s: %w", subcommand, runErr)
		}
		exitCode = exitErr.ExitCode()
	}

	summary, bepErr := bep.ParseFile(s.cfg.BEPFile)
	bepMissing := errors.Is(bepErr, os.ErrNotExist)
	if bepErr != nil && !bepMissing {
		s.cfg.Logger.Warn("partial or corrupt BEP file", "bep_file", s.cfg.BEPFile, "err", bepErr)
	}

	// Bazel exit codes:
	//   0: success
	//   1: build failure
	//   3: one or more tests failed or timed out
	//   4: no tests found
	//   8: build interrupted
	// Any other non-zero exit code without BEP events indicates a tool/CLI invocation error.
	if exitCode != 0 && exitCode != 1 && exitCode != 3 && exitCode != 4 && bepMissing {
		s.cfg.Logger.Warn("bazel CLI invocation failed without BEP", "subcommand", subcommand, "exit_code", exitCode, "output_tail", tailString(bazelOut, 4096))
		return nil, false, fmt.Errorf("bazel %s exited with code %d: %s", subcommand, exitCode, strings.TrimSpace(bazelOut))
	}

	allTargetsPassed := true
	for _, tr := range summary.TargetResults {
		if !tr.Passed {
			allTargetsPassed = false
			break
		}
	}

	if (exitCode != 0 || summary.Aborted) && len(summary.TargetResults) == 0 {
		excerpt := summary.AbortDescription
		if excerpt == "" {
			excerpt = bep.TruncateUTF8(strings.TrimSpace(bazelOut), bep.MaxLogExcerptBytes)
		}
		summary.TargetResults = []bep.TargetResult{
			{
				Target:     strings.Join(targets, ","),
				Status:     bep.TargetStatusBuildError,
				Passed:     false,
				LogExcerpt: excerpt,
			},
		}
		allTargetsPassed = false
	}

	passed := exitCode == 0 && !summary.Aborted && bepErr == nil && allTargetsPassed
	if !passed {
		s.cfg.Logger.Warn("bazel execution did not pass",
			"subcommand", subcommand,
			"invocation_id", summary.InvocationID,
			"exit_code", exitCode,
			"aborted", summary.Aborted,
			"abort_description", summary.AbortDescription,
			"actions", summary.Stats.TotalActions,
			"output_tail", tailString(bazelOut, 4096),
		)
	}
	return summary, passed, nil
}

func (s *Server) prepareRBEAuthArgs() (startupArgs []string, cmdArgs []string, cleanup func(), err error) {
	tokenPath := strings.TrimSpace(s.cfg.RBETokenFile)
	if s.cfg.DisableRBE || tokenPath == "" {
		return nil, nil, nil, nil
	}
	rawTok, err := os.ReadFile(tokenPath)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read RBE token file %q: %w", tokenPath, err)
	}
	tok := strings.TrimSpace(string(rawTok))
	if tok == "" {
		return nil, nil, nil, fmt.Errorf("RBE token file %q is empty", tokenPath)
	}
	if strings.ContainsAny(tok, "\r\n\x00") {
		return nil, nil, nil, fmt.Errorf("RBE token file %q contains invalid control characters", tokenPath)
	}

	helperPath := strings.TrimSpace(s.cfg.RBECredHelper)
	if helperPath == "" {
		helperPath = DefaultRBECredHelper
	}

	var cleanupPaths []string
	cleanup = func() {
		for _, p := range cleanupPaths {
			_ = os.Remove(p)
		}
	}

	// Bazel strips custom env vars before invoking credential helpers; wrap non-default
	// token paths in a temporary helper script while keeping the token out of argv/BEP.
	if tokenPath != DefaultRBETokenFile {
		wrapFile, wErr := os.CreateTemp("", "buildd-cred-helper-*.sh")
		if wErr != nil {
			return nil, nil, nil, fmt.Errorf("create credential helper wrapper: %w", wErr)
		}
		wrapPath := wrapFile.Name()
		script := fmt.Sprintf("#!/bin/sh\nexport BUILDD_RBE_TOKEN_FILE=%q\nexec %q \"$@\"\n", tokenPath, helperPath)
		if _, err := wrapFile.WriteString(script); err != nil {
			_ = wrapFile.Close()
			_ = os.Remove(wrapPath)
			return nil, nil, nil, fmt.Errorf("write credential helper wrapper: %w", err)
		}
		if err := wrapFile.Close(); err != nil {
			_ = os.Remove(wrapPath)
			return nil, nil, nil, fmt.Errorf("close credential helper wrapper: %w", err)
		}
		if err := os.Chmod(wrapPath, 0o700); err != nil {
			_ = os.Remove(wrapPath)
			return nil, nil, nil, fmt.Errorf("chmod credential helper wrapper: %w", err)
		}
		cleanupPaths = append(cleanupPaths, wrapPath)
		helperPath = wrapPath
	}

	wsRCPath := filepath.Join(s.cfg.Workspace, ".bazelrc")
	if rawRC, err := os.ReadFile(wsRCPath); err == nil {
		filtered := stripBazelrcAuthHeaders(string(rawRC))
		tmpFile, tmpErr := os.CreateTemp("", "buildd-ws-*.bazelrc")
		if tmpErr != nil {
			cleanup()
			return nil, nil, nil, fmt.Errorf("create filtered bazelrc: %w", tmpErr)
		}
		tmpPath := tmpFile.Name()
		if _, wErr := tmpFile.WriteString(filtered); wErr != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			cleanup()
			return nil, nil, nil, fmt.Errorf("write filtered bazelrc: %w", wErr)
		}
		if cErr := tmpFile.Close(); cErr != nil {
			_ = os.Remove(tmpPath)
			cleanup()
			return nil, nil, nil, fmt.Errorf("close filtered bazelrc: %w", cErr)
		}
		cleanupPaths = append(cleanupPaths, tmpPath)
		// Filtered .bazelrc lives in os.TempDir() so /workspace/.bazelrc stays untouched
		// on disk; %workspace%/... imports resolve, while relative imports without %workspace%
		// would not resolve against the workspace root. System /etc/bazel.bazelrc still loads
		// automatically when --noworkspace_rc is set.
		startupArgs = append(startupArgs, "--noworkspace_rc", "--bazelrc="+tmpPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		cleanup()
		return nil, nil, nil, fmt.Errorf("read workspace .bazelrc: %w", err)
	}

	cmdArgs = []string{
		"--credential_helper=bazel-build-frontend.jj-server-build.svc.cluster.local=" + helperPath,
		"--credential_helper=bazel-build-remote-asset.jj-server-build.svc.cluster.local=" + helperPath,
	}
	return startupArgs, cmdArgs, cleanup, nil
}

func stripBazelrcAuthHeaders(content string) string {
	lines := strings.Split(content, "\n")
	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		lower := strings.ToLower(line)
		if strings.Contains(lower, "--remote_header") && strings.Contains(lower, "authorization=") {
			continue
		}
		kept = append(kept, line)
	}
	return strings.Join(kept, "\n")
}

func tailString(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxBytes {
		return s
	}
	return s[len(s)-maxBytes:]
}

func (s *Server) runCommand(ctx context.Context, dir, projectID, jjServer, commitToken, bin string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, bin, args...)
	if dir != "" {
		cmd.Dir = dir
	}
	baseEnv := os.Environ()
	env := make([]string, 0, len(baseEnv)+4)
	for _, kv := range baseEnv {
		if strings.HasPrefix(kv, "JJ_SERVER_COMMIT_TOKEN=") ||
			strings.HasPrefix(kv, "JJ_SERVER_TOKEN=") ||
			strings.HasPrefix(kv, "JJ_SERVER_AUTH_TOKEN=") {
			continue
		}
		env = append(env, kv)
	}
	if projectID != "" {
		env = append(env, "JJ_SERVER_PROJECT="+projectID)
	}
	if jjServer != "" {
		env = append(env, "JJ_SERVER_URL="+jjServer)
	}
	if commitToken != "" {
		env = append(env, "JJ_SERVER_COMMIT_TOKEN="+commitToken)
		env = append(env, "JJ_SERVER_TOKEN="+commitToken)
	}
	cmd.Env = env

	var buf cappedBuffer
	buf.max = maxCapturedOutputLen
	cmd.Stdout = &buf
	cmd.Stderr = &buf

	err := cmd.Run()
	return buf.String(), err
}

func extractCommitToken(r *http.Request, required bool) (string, int, error) {
	tok := strings.TrimSpace(r.Header.Get(CommitTokenHeader))
	if tok == "" {
		if required {
			return "", http.StatusUnauthorized, fmt.Errorf("missing %s header", CommitTokenHeader)
		}
		return "", 0, nil
	}
	if strings.EqualFold(tok, "placeholder") {
		return "", http.StatusBadRequest, fmt.Errorf("invalid %s: placeholder credentials are rejected", CommitTokenHeader)
	}
	for _, ch := range tok {
		if ch <= 0x20 || ch == 0x7f {
			return "", http.StatusBadRequest, fmt.Errorf("invalid %s: contains whitespace or control characters", CommitTokenHeader)
		}
	}
	return tok, 0, nil
}

const (
	emptyTreeSHA1Hex   = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
	emptyTreeSHA256Hex = "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321"
)

func emptyTreeHexForCommit(commitID string) string {
	if len(strings.TrimSpace(commitID)) == 64 {
		return emptyTreeSHA256Hex
	}
	return emptyTreeSHA1Hex
}

// writeReadOnlyWorkspaceMeta creates `<workspace>/.jj/jj-server.json` matching
// `jj_client_common::workspace::WorkspaceMeta` so `jj server materialize <base_commit_id>`
// can perform a read-only `Workspaces.Checkout` without calling `OpenWorkspace`.
func writeReadOnlyWorkspaceMeta(workspace, serverURL, projectID, repoID, baseCommitID string) error {
	absWorkspace, err := filepath.Abs(workspace)
	if err != nil {
		absWorkspace = workspace
	}
	jjDir := filepath.Join(absWorkspace, ".jj")
	if err := os.MkdirAll(jjDir, 0o755); err != nil {
		return err
	}
	meta := struct {
		ServerURL    string `json:"server_url"`
		ProjectID    string `json:"project_id"`
		RepoID       string `json:"repo_id"`
		WorkspaceID  string `json:"workspace_id"`
		WorkspaceDir string `json:"workspace_dir"`
		SyncSock     string `json:"sync_sock"`
		WcCommitID   string `json:"wc_commit_id"`
		WcChangeID   string `json:"wc_change_id"`
		OperationID  string `json:"operation_id"`
		TreeID       string `json:"tree_id"`
	}{
		ServerURL:    serverURL,
		ProjectID:    projectID,
		RepoID:       "",
		WorkspaceID:  repoID + "/default",
		WorkspaceDir: absWorkspace,
		SyncSock:     "/run/jj-server/sync.sock",
		WcCommitID:   baseCommitID,
		TreeID:       emptyTreeHexForCommit(baseCommitID),
	}
	raw, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	finalPath := filepath.Join(jjDir, "jj-server.json")
	tmpPath := fmt.Sprintf("%s.tmp.%d", finalPath, os.Getpid())
	if err := os.WriteFile(tmpPath, append(raw, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(tmpPath, finalPath)
}

func (s *Server) portalURL(invocationID string) string {
	base := strings.TrimSpace(s.cfg.BESResultsURL)
	if invocationID == "" || base == "" {
		return ""
	}
	return strings.TrimRight(base, "/") + "/" + invocationID
}

type cappedBuffer struct {
	buf bytes.Buffer
	max int
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	origLen := len(p)
	rem := c.max - c.buf.Len()
	if rem > 0 {
		if len(p) > rem {
			p = p[:rem]
		}
		_, _ = c.buf.Write(p)
	}
	return origLen, nil
}

func (c *cappedBuffer) String() string {
	return c.buf.String()
}

func validateProjectID(projectID string) error {
	if projectID == "" {
		return errors.New("project_id is required")
	}
	if strings.HasPrefix(projectID, "-") {
		return errors.New("project_id must not start with '-'")
	}
	if !projectIDPattern.MatchString(projectID) {
		return fmt.Errorf("invalid project_id %q", projectID)
	}
	return nil
}

func validateRevision(field, rev string) error {
	if rev == "" {
		return fmt.Errorf("%s is required", field)
	}
	if strings.HasPrefix(rev, "-") {
		return fmt.Errorf("%s must not start with '-'", field)
	}
	if !revisionPattern.MatchString(rev) {
		return fmt.Errorf("invalid %s %q", field, rev)
	}
	return nil
}

func validateServerAddr(server string) error {
	if strings.HasPrefix(server, "-") {
		return errors.New("server must not start with '-'")
	}
	if strings.ContainsAny(server, " \t\r\n\x00") {
		return errors.New("server must not contain whitespace or control characters")
	}
	return nil
}

func normalizeAndValidateTargets(targets []string) ([]string, error) {
	if len(targets) == 0 {
		return []string{"//..."}, nil
	}
	out := make([]string, 0, len(targets))
	for i, raw := range targets {
		t := strings.TrimSpace(raw)
		if t == "" {
			return nil, fmt.Errorf("targets[%d] must not be empty", i)
		}
		if strings.HasPrefix(t, "-") {
			return nil, fmt.Errorf("targets[%d] %q must not start with '-'", i, t)
		}
		if strings.ContainsAny(t, " \t\r\n\x00") {
			return nil, fmt.Errorf("targets[%d] %q contains whitespace or control characters", i, t)
		}
		out = append(out, t)
	}
	return out, nil
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	defer r.Body.Close()

	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("invalid JSON body: trailing data after root object")
	}
	return nil
}

func nonNilTargets(in []bep.TargetResult) []bep.TargetResult {
	if in == nil {
		return []bep.TargetResult{}
	}
	return in
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}
