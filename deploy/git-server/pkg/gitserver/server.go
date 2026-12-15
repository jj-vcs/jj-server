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

// Package gitserver implements an in-cluster Git Smart HTTP server backed by
// real git-http-backend and administrative repo init/reset/verify/pack-stream
// endpoints.
package gitserver

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultGitRoot is the default directory containing bare Git repositories.
	DefaultGitRoot = "/var/lib/git"
	// DefaultVerifyTimeout bounds long-running rev-list/fsck operations on 1.5M+ commit repos.
	DefaultVerifyTimeout = 15 * time.Minute
	// DefaultAdminTimeout bounds admin git operations like init and pack indexing.
	DefaultAdminTimeout = 15 * time.Minute
)

var (
	repoNameRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	hexSHA1Re  = regexp.MustCompile(`^[0-9a-fA-F]{40}$`)
)

// Config configures a Server instance.
type Config struct {
	GitRoot        string
	GitBin         string
	GitHTTPBackend string
	VerifyTimeout  time.Duration
	AdminTimeout   time.Duration
	Logger         *log.Logger
}

// HealthResponse is returned by GET /healthz.
type HealthResponse struct {
	OK          bool   `json:"ok"`
	GitRoot     string `json:"git_root"`
	GitBin      string `json:"git_bin,omitempty"`
	HTTPBackend string `json:"http_backend,omitempty"`
	Error       string `json:"error,omitempty"`
}

// InitResponse is returned by POST /admin/repos/{repo}/init.
type InitResponse struct {
	OK      bool   `json:"ok"`
	Repo    string `json:"repo"`
	Path    string `json:"path"`
	Created bool   `json:"created"`
	Error   string `json:"error,omitempty"`
}

// ResetResponse is returned by POST /admin/repos/{repo}/reset.
type ResetResponse struct {
	OK    bool   `json:"ok"`
	Repo  string `json:"repo"`
	Path  string `json:"path"`
	Reset bool   `json:"reset"`
	Error string `json:"error,omitempty"`
}

// VerifyResponse is returned by GET /admin/repos/{repo}/verify.
type VerifyResponse struct {
	OK           bool     `json:"ok"`
	Repo         string   `json:"repo"`
	Ref          string   `json:"ref"`
	SHA1         string   `json:"sha1"`
	ExpectedSHA1 string   `json:"expected_sha1"`
	SHA1Match    bool     `json:"sha1_match"`
	FsckOK       bool     `json:"fsck_ok"`
	FsckSkipped  bool     `json:"fsck_skipped,omitempty"`
	CountSkipped bool     `json:"count_skipped,omitempty"`
	CommitCount  int64    `json:"commit_count"`
	ParentCount  int      `json:"parent_count"`
	Parents      []string `json:"parents,omitempty"`
	FsckOutput   string   `json:"fsck_output,omitempty"`
	Error        string   `json:"error,omitempty"`
}

// HasObjectsRequest is accepted by POST /admin/repos/{repo}/has-objects.
type HasObjectsRequest struct {
	OIDs []string `json:"oids"`
}

// HasObjectsResponse is returned by POST /admin/repos/{repo}/has-objects.
type HasObjectsResponse struct {
	OK      bool     `json:"ok"`
	Repo    string   `json:"repo"`
	Present []string `json:"present"`
	Missing []string `json:"missing"`
	Error   string   `json:"error,omitempty"`
}

// ReceivePackStreamResponse is returned by POST /admin/repos/{repo}/receive-pack-stream.
type ReceivePackStreamResponse struct {
	OK          bool              `json:"ok"`
	Repo        string            `json:"repo"`
	PackHash    string            `json:"pack_hash,omitempty"`
	RefsUpdated map[string]string `json:"refs_updated,omitempty"`
	Error       string            `json:"error,omitempty"`
}

// Server serves real Git Smart HTTP via git-http-backend plus admin endpoints.
type Server struct {
	gitRoot       string
	gitBin        string
	httpBackend   string
	verifyTimeout time.Duration
	adminTimeout  time.Duration
	logger        *log.Logger
	repoLocks     sync.Map // canonical repo name -> *sync.RWMutex
}

// New constructs a validated Server and resolves git and git-http-backend binaries.
func New(cfg Config) (*Server, error) {
	root := strings.TrimSpace(cfg.GitRoot)
	if root == "" {
		root = DefaultGitRoot
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("resolve git root %q: %w", root, err)
	}
	if err := os.MkdirAll(absRoot, 0o755); err != nil {
		return nil, fmt.Errorf("ensure git root %q: %w", absRoot, err)
	}

	gitBin := strings.TrimSpace(cfg.GitBin)
	if gitBin == "" {
		gitBin = "git"
	}
	resolvedGit, err := exec.LookPath(gitBin)
	if err != nil {
		return nil, fmt.Errorf("find git binary %q: %w", gitBin, err)
	}

	httpBackend := strings.TrimSpace(cfg.GitHTTPBackend)
	if httpBackend == "" {
		detected, err := detectHTTPBackend(resolvedGit)
		if err != nil {
			return nil, err
		}
		httpBackend = detected
	}
	st, err := os.Stat(httpBackend)
	if err != nil || st.IsDir() || st.Mode()&0o111 == 0 {
		return nil, fmt.Errorf("git-http-backend %q is not an executable file", httpBackend)
	}

	verifyTimeout := cfg.VerifyTimeout
	if verifyTimeout <= 0 {
		verifyTimeout = DefaultVerifyTimeout
	}
	adminTimeout := cfg.AdminTimeout
	if adminTimeout <= 0 {
		adminTimeout = DefaultAdminTimeout
	}
	logger := cfg.Logger
	if logger == nil {
		logger = log.New(os.Stderr, "[git-server] ", log.LstdFlags|log.LUTC)
	}

	return &Server{
		gitRoot:       absRoot,
		gitBin:        resolvedGit,
		httpBackend:   httpBackend,
		verifyTimeout: verifyTimeout,
		adminTimeout:  adminTimeout,
		logger:        logger,
	}, nil
}

func detectHTTPBackend(gitBin string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, gitBin, "--exec-path").Output()
	if err == nil {
		execPath := strings.TrimSpace(string(out))
		candidate := filepath.Join(execPath, "git-http-backend")
		if st, statErr := os.Stat(candidate); statErr == nil && !st.IsDir() && st.Mode()&0o111 != 0 {
			return candidate, nil
		}
	}
	for _, candidate := range []string{
		"/usr/lib/git-core/git-http-backend",
		"/usr/libexec/git-core/git-http-backend",
	} {
		if st, statErr := os.Stat(candidate); statErr == nil && !st.IsDir() && st.Mode()&0o111 != 0 {
			return candidate, nil
		}
	}
	return "", errors.New("could not locate git-http-backend executable")
}

// ValidateRepoName normalizes an optional trailing ".git" suffix and validates
// that the repository name is safe against path traversal.
func ValidateRepoName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	name = strings.TrimSuffix(name, ".git")
	if name == "" {
		return "", errors.New("repository name must not be empty")
	}
	if strings.Contains(name, "..") || strings.ContainsAny(name, `/\`) || strings.ContainsRune(name, '\x00') {
		return "", fmt.Errorf("invalid repository name %q", raw)
	}
	if !repoNameRe.MatchString(name) {
		return "", fmt.Errorf("repository name %q must match %s", raw, repoNameRe.String())
	}
	return name, nil
}

// ValidateRef validates a Git ref name for safe command execution.
func ValidateRef(ref string) (string, error) {
	trimmed := strings.TrimSpace(ref)
	if trimmed == "" {
		return "", errors.New("ref must not be empty")
	}
	if strings.HasPrefix(trimmed, "-") || strings.HasPrefix(trimmed, "/") || strings.HasSuffix(trimmed, "/") || strings.HasSuffix(trimmed, ".") {
		return "", fmt.Errorf("invalid git ref %q", ref)
	}
	if strings.Contains(trimmed, "..") || strings.Contains(trimmed, "//") || strings.Contains(trimmed, "@{") {
		return "", fmt.Errorf("invalid git ref %q", ref)
	}
	for _, r := range trimmed {
		if r <= 0x20 || r == 0x7f || strings.ContainsRune("~^:?*[\\", r) {
			return "", fmt.Errorf("invalid character in git ref %q", ref)
		}
	}
	return trimmed, nil
}

// ValidateHexSHA1 validates and lowercases a 40-character SHA-1 hex string.
func ValidateHexSHA1(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if !hexSHA1Re.MatchString(trimmed) {
		return "", fmt.Errorf("invalid 40-char hex sha1 %q", raw)
	}
	return strings.ToLower(trimmed), nil
}

func (s *Server) repoLock(canonicalName string) *sync.RWMutex {
	if mu, ok := s.repoLocks.Load(canonicalName); ok {
		return mu.(*sync.RWMutex)
	}
	fresh := &sync.RWMutex{}
	actual, _ := s.repoLocks.LoadOrStore(canonicalName, fresh)
	return actual.(*sync.RWMutex)
}

func (s *Server) repoPath(canonicalName string) (string, error) {
	p := filepath.Join(s.gitRoot, canonicalName+".git")
	rel, err := filepath.Rel(s.gitRoot, p)
	if err != nil || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		return "", fmt.Errorf("repo path escapes git root: %q", canonicalName)
	}
	return p, nil
}

// ServeHTTP routes /healthz, /admin/repos/{repo}/..., and Git Smart HTTP paths.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		s.handleHealthz(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/admin/repos/") {
		s.handleAdmin(w, r)
		return
	}
	s.handleGitHTTP(w, r)
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSON(w, http.StatusMethodNotAllowed, HealthResponse{OK: false, GitRoot: s.gitRoot, Error: "method not allowed"})
		return
	}
	probe, err := os.CreateTemp(s.gitRoot, ".healthz-*")
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, HealthResponse{
			OK:      false,
			GitRoot: s.gitRoot,
			Error:   fmt.Sprintf("repository root not writable: %v", err),
		})
		return
	}
	probeName := probe.Name()
	_, writeErr := probe.WriteString("ok\n")
	closeErr := probe.Close()
	removeErr := os.Remove(probeName)
	if writeErr != nil || closeErr != nil || removeErr != nil {
		writeJSON(w, http.StatusServiceUnavailable, HealthResponse{
			OK:      false,
			GitRoot: s.gitRoot,
			Error:   fmt.Sprintf("repository root probe failed: write=%v close=%v remove=%v", writeErr, closeErr, removeErr),
		})
		return
	}
	writeJSON(w, http.StatusOK, HealthResponse{
		OK:          true,
		GitRoot:     s.gitRoot,
		GitBin:      s.gitBin,
		HTTPBackend: s.httpBackend,
	})
}

func (s *Server) handleAdmin(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/admin/repos/")
	parts := strings.Split(rest, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "unknown admin route"})
		return
	}
	repoName, err := ValidateRepoName(parts[0])
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	action := parts[1]
	switch action {
	case "init":
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, InitResponse{OK: false, Repo: repoName, Error: "method not allowed"})
			return
		}
		s.handleRepoInit(w, r, repoName)
	case "reset":
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, ResetResponse{OK: false, Repo: repoName, Error: "method not allowed"})
			return
		}
		s.handleRepoReset(w, r, repoName)
	case "verify":
		if r.Method != http.MethodGet {
			writeJSON(w, http.StatusMethodNotAllowed, VerifyResponse{OK: false, Repo: repoName, Error: "method not allowed"})
			return
		}
		s.handleRepoVerify(w, r, repoName)
	case "has-objects":
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, HasObjectsResponse{OK: false, Repo: repoName, Error: "method not allowed"})
			return
		}
		s.handleHasObjects(w, r, repoName)
	case "receive-pack-stream":
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, ReceivePackStreamResponse{OK: false, Repo: repoName, Error: "method not allowed"})
			return
		}
		s.handleReceivePackStream(w, r, repoName)
	default:
		writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": fmt.Sprintf("unknown admin action %q", action)})
	}
}

func (s *Server) initBareRepoLocked(ctx context.Context, path string) (bool, error) {
	created := false
	if _, err := os.Stat(filepath.Join(path, "HEAD")); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return false, fmt.Errorf("stat %s: %w", path, err)
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return false, fmt.Errorf("mkdir parent: %w", err)
		}
		if out, err := s.runGit(ctx, "", "init", "--bare", path); err != nil {
			return false, fmt.Errorf("git init --bare: %w: %s", err, strings.TrimSpace(string(out)))
		}
		if out, err := s.runGit(ctx, path, "symbolic-ref", "HEAD", "refs/heads/main"); err != nil {
			return false, fmt.Errorf("git symbolic-ref HEAD: %w: %s", err, strings.TrimSpace(string(out)))
		}
		created = true
	}

	configs := [][2]string{
		{"http.receivepack", "true"},
		{"http.uploadpack", "true"},
		{"receive.denyCurrentBranch", "ignore"},
		{"receive.denyNonFastForwards", "false"},
		{"receive.denyDeletes", "false"},
		{"receive.unpackLimit", "1"},
		{"gc.auto", "0"},
		{"core.logAllRefUpdates", "false"},
	}
	for _, kv := range configs {
		if out, err := s.runGit(ctx, path, "config", kv[0], kv[1]); err != nil {
			return created, fmt.Errorf("git config %s=%s: %w: %s", kv[0], kv[1], err, strings.TrimSpace(string(out)))
		}
	}
	return created, nil
}

func (s *Server) handleRepoInit(w http.ResponseWriter, r *http.Request, repoName string) {
	path, err := s.repoPath(repoName)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, InitResponse{OK: false, Repo: repoName, Error: err.Error()})
		return
	}
	mu := s.repoLock(repoName)
	mu.Lock()
	defer mu.Unlock()

	ctx, cancel := context.WithTimeout(r.Context(), s.adminTimeout)
	defer cancel()
	created, err := s.initBareRepoLocked(ctx, path)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, InitResponse{OK: false, Repo: repoName, Path: path, Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, InitResponse{
		OK:      true,
		Repo:    repoName,
		Path:    path,
		Created: created,
	})
}

func (s *Server) handleRepoReset(w http.ResponseWriter, r *http.Request, repoName string) {
	path, err := s.repoPath(repoName)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, ResetResponse{OK: false, Repo: repoName, Error: err.Error()})
		return
	}
	mu := s.repoLock(repoName)
	mu.Lock()
	defer mu.Unlock()

	if err := os.RemoveAll(path); err != nil {
		writeJSON(w, http.StatusInternalServerError, ResetResponse{OK: false, Repo: repoName, Path: path, Error: fmt.Sprintf("remove repo: %v", err)})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.adminTimeout)
	defer cancel()
	if _, err := s.initBareRepoLocked(ctx, path); err != nil {
		writeJSON(w, http.StatusInternalServerError, ResetResponse{OK: false, Repo: repoName, Path: path, Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, ResetResponse{
		OK:    true,
		Repo:  repoName,
		Path:  path,
		Reset: true,
	})
}

func (s *Server) handleRepoVerify(w http.ResponseWriter, r *http.Request, repoName string) {
	path, err := s.repoPath(repoName)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, VerifyResponse{OK: false, Repo: repoName, Error: err.Error()})
		return
	}

	rawRef := strings.TrimSpace(r.URL.Query().Get("ref"))
	if rawRef == "" {
		rawRef = "HEAD"
	}
	ref, err := ValidateRef(rawRef)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, VerifyResponse{OK: false, Repo: repoName, Ref: rawRef, Error: err.Error()})
		return
	}

	rawExpected := strings.TrimSpace(r.URL.Query().Get("expected_sha"))
	if rawExpected == "" {
		rawExpected = strings.TrimSpace(r.URL.Query().Get("expected_sha1"))
	}
	expectedSHA := ""
	if rawExpected != "" {
		expectedSHA, err = ValidateHexSHA1(rawExpected)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, VerifyResponse{OK: false, Repo: repoName, Ref: ref, ExpectedSHA1: rawExpected, Error: err.Error()})
			return
		}
	}
	skipFsck := parseBoolParam(r.URL.Query().Get("skip_fsck"))
	skipCount := parseBoolParam(r.URL.Query().Get("skip_count")) || skipFsck

	mu := s.repoLock(repoName)
	mu.RLock()
	defer mu.RUnlock()

	if _, statErr := os.Stat(filepath.Join(path, "HEAD")); statErr != nil {
		writeJSON(w, http.StatusNotFound, VerifyResponse{
			OK:           false,
			Repo:         repoName,
			Ref:          ref,
			ExpectedSHA1: expectedSHA,
			Error:        fmt.Sprintf("repository %q not initialized", repoName),
		})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), s.verifyTimeout)
	defer cancel()

	resp := VerifyResponse{
		Repo:         repoName,
		Ref:          ref,
		ExpectedSHA1: expectedSHA,
	}

	revOut, revErr := s.runGit(ctx, path, "rev-parse", "--verify", "--end-of-options", ref+"^{commit}")
	if revErr != nil {
		resp.Error = fmt.Sprintf("rev-parse %s: %s", ref, strings.TrimSpace(string(revOut)))
		writeJSON(w, http.StatusOK, resp)
		return
	}
	actualSHA := strings.ToLower(strings.TrimSpace(string(revOut)))
	resp.SHA1 = actualSHA
	if expectedSHA != "" {
		resp.SHA1Match = actualSHA == expectedSHA
	} else {
		resp.SHA1Match = len(actualSHA) == 40
	}

	parentsOut, parentsErr := s.runGit(ctx, path, "rev-list", "--parents", "-n", "1", actualSHA)
	if parentsErr != nil {
		resp.Error = fmt.Sprintf("rev-list parents %s: %s", actualSHA, strings.TrimSpace(string(parentsOut)))
		writeJSON(w, http.StatusInternalServerError, resp)
		return
	}
	fields := strings.Fields(string(parentsOut))
	if len(fields) > 1 {
		resp.Parents = fields[1:]
		resp.ParentCount = len(resp.Parents)
	}

	// Run rev-list --count and fsck --connectivity-only concurrently when both are
	// enabled (both are read-only under mu.RLock), saving ~15s on 1.5M-commit repos.
	var (
		countOut []byte
		countErr error
		fsckOut  []byte
		fsckErr  error
		wg       sync.WaitGroup
	)
	if !skipCount {
		wg.Add(1)
		go func() {
			defer wg.Done()
			countOut, countErr = s.runGit(ctx, path, "rev-list", "--count", actualSHA)
		}()
	}
	if !skipFsck {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fsckOut, fsckErr = s.runGit(ctx, path, "fsck", "--connectivity-only", "--no-dangling")
		}()
	}
	wg.Wait()

	if skipCount {
		resp.CountSkipped = true
	} else {
		if countErr != nil {
			resp.Error = fmt.Sprintf("rev-list count %s: %s", actualSHA, strings.TrimSpace(string(countOut)))
			writeJSON(w, http.StatusInternalServerError, resp)
			return
		}
		commitCount, parseErr := strconv.ParseInt(strings.TrimSpace(string(countOut)), 10, 64)
		if parseErr != nil {
			resp.Error = fmt.Sprintf("parse commit count %q: %v", strings.TrimSpace(string(countOut)), parseErr)
			writeJSON(w, http.StatusInternalServerError, resp)
			return
		}
		resp.CommitCount = commitCount
	}

	if skipFsck {
		// Fail closed: never fabricate fsck_ok=true or ok=true without running git fsck.
		resp.FsckOK = false
		resp.FsckSkipped = true
	} else {
		trimmedFsck := strings.TrimSpace(string(fsckOut))
		if fsckErr != nil {
			resp.FsckOK = false
			resp.FsckOutput = trimmedFsck
			resp.Error = fmt.Sprintf("fsck failed: %v", fsckErr)
		} else {
			resp.FsckOK = true
			if trimmedFsck != "" {
				resp.FsckOutput = trimmedFsck
			}
		}
	}

	resp.OK = resp.SHA1Match && resp.FsckOK
	if !resp.SHA1Match && resp.Error == "" {
		resp.Error = fmt.Sprintf("sha1 mismatch for %s: got %s, expected %s", ref, resp.SHA1, resp.ExpectedSHA1)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleHasObjects(w http.ResponseWriter, r *http.Request, repoName string) {
	path, err := s.repoPath(repoName)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, HasObjectsResponse{OK: false, Repo: repoName, Error: err.Error()})
		return
	}

	var oids []string
	ct := strings.ToLower(r.Header.Get("Content-Type"))
	if strings.HasPrefix(ct, "application/json") {
		var req HasObjectsRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 64<<20)).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, HasObjectsResponse{OK: false, Repo: repoName, Error: fmt.Sprintf("decode json: %v", err)})
			return
		}
		oids = req.OIDs
	} else {
		sc := bufio.NewScanner(io.LimitReader(r.Body, 64<<20))
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line != "" {
				oids = append(oids, line)
			}
		}
		if err := sc.Err(); err != nil {
			writeJSON(w, http.StatusBadRequest, HasObjectsResponse{OK: false, Repo: repoName, Error: fmt.Sprintf("read body: %v", err)})
			return
		}
	}

	normalized := make([]string, 0, len(oids))
	for _, raw := range oids {
		hexOID, err := ValidateHexSHA1(raw)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, HasObjectsResponse{OK: false, Repo: repoName, Error: err.Error()})
			return
		}
		normalized = append(normalized, hexOID)
	}

	mu := s.repoLock(repoName)
	mu.RLock()
	defer mu.RUnlock()

	if _, statErr := os.Stat(filepath.Join(path, "HEAD")); statErr != nil {
		writeJSON(w, http.StatusNotFound, HasObjectsResponse{OK: false, Repo: repoName, Error: fmt.Sprintf("repository %q not initialized", repoName)})
		return
	}

	if len(normalized) == 0 {
		writeJSON(w, http.StatusOK, HasObjectsResponse{OK: true, Repo: repoName, Present: []string{}, Missing: []string{}})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), s.adminTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, s.gitBin, "--git-dir", path, "cat-file", "--batch-check=%(objectname) %(objecttype)")
	var stdinBuf bytes.Buffer
	for _, oid := range normalized {
		stdinBuf.WriteString(oid)
		stdinBuf.WriteByte('\n')
	}
	cmd.Stdin = &stdinBuf
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		writeJSON(w, http.StatusInternalServerError, HasObjectsResponse{
			OK:    false,
			Repo:  repoName,
			Error: fmt.Sprintf("cat-file batch-check failed: %v: %s", err, strings.TrimSpace(stderr.String())),
		})
		return
	}

	present := make([]string, 0, len(normalized))
	missing := make([]string, 0)
	sc := bufio.NewScanner(&stdout)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if strings.HasSuffix(line, " missing") {
			oid := strings.TrimSuffix(line, " missing")
			missing = append(missing, oid)
			continue
		}
		fields := strings.Fields(line)
		if len(fields) >= 1 {
			present = append(present, fields[0])
		}
	}
	writeJSON(w, http.StatusOK, HasObjectsResponse{
		OK:      true,
		Repo:    repoName,
		Present: present,
		Missing: missing,
	})
}

func (s *Server) handleReceivePackStream(w http.ResponseWriter, r *http.Request, repoName string) {
	path, err := s.repoPath(repoName)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, ReceivePackStreamResponse{OK: false, Repo: repoName, Error: err.Error()})
		return
	}

	refUpdates, err := parseRefUpdates(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, ReceivePackStreamResponse{OK: false, Repo: repoName, Error: err.Error()})
		return
	}

	autoInit := parseBoolParam(r.URL.Query().Get("auto_init"))
	if autoInit {
		mu := s.repoLock(repoName)
		mu.Lock()
		initCtx, initCancel := context.WithTimeout(r.Context(), s.adminTimeout)
		_, initErr := s.initBareRepoLocked(initCtx, path)
		initCancel()
		mu.Unlock()
		if initErr != nil {
			writeJSON(w, http.StatusInternalServerError, ReceivePackStreamResponse{OK: false, Repo: repoName, Error: initErr.Error()})
			return
		}
	}

	mu := s.repoLock(repoName)
	mu.RLock()
	defer mu.RUnlock()

	if _, statErr := os.Stat(filepath.Join(path, "HEAD")); statErr != nil {
		writeJSON(w, http.StatusNotFound, ReceivePackStreamResponse{OK: false, Repo: repoName, Error: fmt.Sprintf("repository %q not initialized", repoName)})
		return
	}

	var body io.Reader = r.Body
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "gzip") {
		gz, gzErr := gzip.NewReader(r.Body)
		if gzErr != nil {
			writeJSON(w, http.StatusBadRequest, ReceivePackStreamResponse{OK: false, Repo: repoName, Error: fmt.Sprintf("gzip reader: %v", gzErr)})
			return
		}
		defer gz.Close()
		body = gz
	}

	ctx, cancel := context.WithTimeout(r.Context(), s.adminTimeout)
	defer cancel()

	// Peek first 4 bytes to distinguish empty body (ref-update-only) from a PACK v2 stream.
	br := bufio.NewReaderSize(body, 64*1024)
	packHash := ""
	peek, peekErr := br.Peek(4)
	switch {
	case errors.Is(peekErr, io.EOF) && len(peek) == 0:
		if len(refUpdates) == 0 {
			writeJSON(w, http.StatusBadRequest, ReceivePackStreamResponse{OK: false, Repo: repoName, Error: "empty pack stream and no ref updates"})
			return
		}
	case peekErr != nil && !errors.Is(peekErr, io.EOF):
		writeJSON(w, http.StatusBadRequest, ReceivePackStreamResponse{OK: false, Repo: repoName, Error: fmt.Sprintf("read pack header: %v", peekErr)})
		return
	default:
		if string(peek) != "PACK" {
			writeJSON(w, http.StatusBadRequest, ReceivePackStreamResponse{OK: false, Repo: repoName, Error: "invalid packfile magic (expected PACK)"})
			return
		}
		cmd := exec.CommandContext(ctx, s.gitBin, "--git-dir", path, "index-pack", "--stdin", "--fix-thin")
		cmd.Stdin = br
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			writeJSON(w, http.StatusUnprocessableEntity, ReceivePackStreamResponse{
				OK:    false,
				Repo:  repoName,
				Error: fmt.Sprintf("index-pack stdin failed: %v: %s", err, strings.TrimSpace(stderr.String())),
			})
			return
		}
		outFields := strings.Fields(stdout.String())
		if len(outFields) >= 2 {
			packHash = outFields[1]
		}
	}

	if len(refUpdates) > 0 {
		var stdin bytes.Buffer
		stdin.WriteString("start\n")
		keys := make([]string, 0, len(refUpdates))
		for k := range refUpdates {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, ref := range keys {
			fmt.Fprintf(&stdin, "update %s %s\n", ref, refUpdates[ref])
		}
		stdin.WriteString("prepare\ncommit\n")

		cmd := exec.CommandContext(ctx, s.gitBin, "--git-dir", path, "update-ref", "--stdin")
		cmd.Stdin = &stdin
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			writeJSON(w, http.StatusUnprocessableEntity, ReceivePackStreamResponse{
				OK:       false,
				Repo:     repoName,
				PackHash: packHash,
				Error:    fmt.Sprintf("update-ref stdin failed: %v: %s", err, strings.TrimSpace(stderr.String())),
			})
			return
		}
	}

	writeJSON(w, http.StatusOK, ReceivePackStreamResponse{
		OK:          true,
		Repo:        repoName,
		PackHash:    packHash,
		RefsUpdated: refUpdates,
	})
}

func parseRefUpdates(r *http.Request) (map[string]string, error) {
	updates := make(map[string]string)
	if hdr := strings.TrimSpace(r.Header.Get("X-Git-Ref-Updates")); hdr != "" {
		var raw map[string]string
		if err := json.Unmarshal([]byte(hdr), &raw); err != nil {
			return nil, fmt.Errorf("parse X-Git-Ref-Updates: %w", err)
		}
		for ref, sha := range raw {
			vRef, err := ValidateRef(ref)
			if err != nil {
				return nil, err
			}
			vSHA, err := ValidateHexSHA1(sha)
			if err != nil {
				return nil, err
			}
			updates[vRef] = vSHA
		}
	}

	q := r.URL.Query()
	refs := q["ref"]
	shas := q["sha1"]
	if len(shas) == 0 {
		shas = q["sha"]
	}
	if len(refs) != len(shas) {
		return nil, fmt.Errorf("mismatched ref (%d) and sha1 (%d) query parameters", len(refs), len(shas))
	}
	for i := range refs {
		vRef, err := ValidateRef(refs[i])
		if err != nil {
			return nil, err
		}
		vSHA, err := ValidateHexSHA1(shas[i])
		if err != nil {
			return nil, err
		}
		updates[vRef] = vSHA
	}
	for _, spec := range q["refspec"] {
		parts := strings.SplitN(spec, ":", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid refspec %q (expected <sha1>:<ref>)", spec)
		}
		vSHA, err := ValidateHexSHA1(parts[0])
		if err != nil {
			return nil, err
		}
		vRef, err := ValidateRef(parts[1])
		if err != nil {
			return nil, err
		}
		updates[vRef] = vSHA
	}
	return updates, nil
}

// handleGitHTTP invokes real git-http-backend as a streaming CGI process.
// Unlike Go's net/http/cgi.Handler, this streams Transfer-Encoding: chunked
// request bodies and transparently handles Content-Encoding: gzip so multi-GB
// pushes over Git Smart HTTP succeed with constant memory.
func (s *Server) handleGitHTTP(w http.ResponseWriter, r *http.Request) {
	cleanPath := r.URL.Path
	if !strings.HasPrefix(cleanPath, "/") {
		http.Error(w, "bad path", http.StatusBadRequest)
		return
	}
	trimmed := strings.TrimPrefix(cleanPath, "/")
	slash := strings.IndexByte(trimmed, '/')
	if slash <= 0 {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	repoSegment := trimmed[:slash]
	repoName, err := ValidateRepoName(repoSegment)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	restPath := trimmed[slash:] // starts with "/"
	if strings.Contains(restPath, "..") || strings.ContainsRune(restPath, '\x00') {
		http.Error(w, "invalid path", http.StatusBadRequest)
		return
	}
	pathInfo := "/" + repoName + ".git" + restPath

	mu := s.repoLock(repoName)
	mu.RLock()
	defer mu.RUnlock()

	var stdin io.Reader = r.Body
	isGzip := strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "gzip")
	if isGzip {
		gz, gzErr := gzip.NewReader(r.Body)
		if gzErr != nil {
			http.Error(w, fmt.Sprintf("gzip decode: %v", gzErr), http.StatusBadRequest)
			return
		}
		defer gz.Close()
		stdin = gz
	}

	cmd := exec.CommandContext(r.Context(), s.httpBackend)
	cmd.Env = s.buildCGIEnv(r, pathInfo, isGzip)
	cmd.Stdin = stdin

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		http.Error(w, fmt.Sprintf("stdout pipe: %v", err), http.StatusInternalServerError)
		return
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		http.Error(w, fmt.Sprintf("start git-http-backend: %v", err), http.StatusInternalServerError)
		return
	}

	br := bufio.NewReaderSize(stdoutPipe, 64*1024)
	statusCode := http.StatusOK
	sawStatus := false
	hdrMap := make(http.Header)
	for {
		line, readErr := br.ReadString('\n')
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			http.Error(w, fmt.Sprintf("read cgi headers: %v", readErr), http.StatusBadGateway)
			return
		}
		trimmedLine := strings.TrimRight(line, "\r\n")
		if trimmedLine == "" {
			break
		}
		colon := strings.IndexByte(trimmedLine, ':')
		if colon > 0 {
			k := strings.TrimSpace(trimmedLine[:colon])
			v := strings.TrimSpace(trimmedLine[colon+1:])
			if strings.EqualFold(k, "Status") {
				codeFields := strings.Fields(v)
				if len(codeFields) > 0 {
					if code, convErr := strconv.Atoi(codeFields[0]); convErr == nil && code >= 100 && code <= 599 {
						statusCode = code
						sawStatus = true
					}
				}
			} else {
				hdrMap.Add(k, v)
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
	}

	if len(hdrMap) == 0 && !sawStatus {
		waitErr := cmd.Wait()
		s.logger.Printf("git-http-backend %s %s exited without CGI headers: waitErr=%v stderr=%s",
			r.Method, pathInfo, waitErr, strings.TrimSpace(stderr.String()))
		http.Error(w, "git-http-backend exited without CGI headers", http.StatusBadGateway)
		return
	}

	for k, vals := range hdrMap {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(statusCode)
	_, copyErr := io.Copy(w, br)
	waitErr := cmd.Wait()
	if waitErr != nil || copyErr != nil {
		s.logger.Printf("git-http-backend %s %s finished: waitErr=%v copyErr=%v stderr=%s",
			r.Method, pathInfo, waitErr, copyErr, strings.TrimSpace(stderr.String()))
	}
}

func (s *Server) buildCGIEnv(r *http.Request, pathInfo string, bodyDecompressed bool) []string {
	port := "80"
	if r.TLS != nil {
		port = "443"
	}
	hostName := r.Host
	if h, p, err := net.SplitHostPort(r.Host); err == nil {
		hostName = h
		port = p
	}
	remoteAddr := r.RemoteAddr
	if ip, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		remoteAddr = ip
	}

	envPath := os.Getenv("PATH")
	if envPath == "" {
		envPath = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
	}
	homeDir := os.Getenv("HOME")
	if homeDir == "" {
		homeDir = os.TempDir()
	}

	env := []string{
		"PATH=" + envPath,
		"HOME=" + homeDir,
		"TMPDIR=" + os.TempDir(),
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_PROJECT_ROOT=" + s.gitRoot,
		"GIT_HTTP_EXPORT_ALL=1",
		"REMOTE_USER=jj-server",
		"GATEWAY_INTERFACE=CGI/1.1",
		"SERVER_SOFTWARE=jj-server-git-server",
		"SERVER_PROTOCOL=HTTP/1.1",
		"SERVER_NAME=" + hostName,
		"SERVER_PORT=" + port,
		"REQUEST_METHOD=" + r.Method,
		"REQUEST_URI=" + r.URL.RequestURI(),
		"PATH_INFO=" + pathInfo,
		"SCRIPT_NAME=",
		"QUERY_STRING=" + r.URL.RawQuery,
		"REMOTE_ADDR=" + remoteAddr,
		"REMOTE_HOST=" + remoteAddr,
		"HTTP_HOST=" + r.Host,
	}

	if r.TLS != nil {
		env = append(env, "HTTPS=on")
	}
	if ct := r.Header.Get("Content-Type"); ct != "" {
		env = append(env, "CONTENT_TYPE="+ct)
	}
	// Only pass CONTENT_LENGTH when body length is known and unmodified (not chunked or gzip-decompressed).
	if !bodyDecompressed && r.ContentLength >= 0 && len(r.TransferEncoding) == 0 {
		env = append(env, fmt.Sprintf("CONTENT_LENGTH=%d", r.ContentLength))
	}

	for k, vals := range r.Header {
		upper := strings.ToUpper(strings.ReplaceAll(k, "-", "_"))
		if upper == "PROXY" || (bodyDecompressed && (upper == "CONTENT_ENCODING" || upper == "CONTENT_LENGTH")) {
			continue
		}
		sep := ", "
		if upper == "COOKIE" {
			sep = "; "
		}
		env = append(env, "HTTP_"+upper+"="+strings.Join(vals, sep))
	}
	return env
}

func (s *Server) runGit(ctx context.Context, gitDir string, args ...string) ([]byte, error) {
	fullArgs := make([]string, 0, len(args)+2)
	if gitDir != "" {
		fullArgs = append(fullArgs, "--git-dir", gitDir)
	}
	fullArgs = append(fullArgs, args...)
	cmd := exec.CommandContext(ctx, s.gitBin, fullArgs...)
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
	return cmd.CombinedOutput()
}

func parseBoolParam(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(payload)
}
