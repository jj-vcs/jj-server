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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	DefaultPort           = 8090
	DefaultMaxOutputBytes = 4 * 1024 * 1024 // 4 MiB
	DefaultCancelGrace    = 5 * time.Second
	DefaultWorkdir        = "/workspace"
	DefaultTrustBundle    = "/run/ate/egress-trust-bundle/trust-bundle.pem"
	maxRequestBodyBytes   = 1 << 20 // 1 MiB

	StateIdle      = "IDLE"
	StateRunning   = "RUNNING"
	StateCompleted = "COMPLETED"
	StateFailed    = "FAILED"
	StateCancelled = "CANCELLED"
)

// Config configures the demo-agentd HTTP runner server.
type Config struct {
	ClientMode     string
	DefaultWorkdir string
	MaxOutputBytes int
	CancelGrace    time.Duration
	TrustBundle    string
}

// HealthResponse is returned by GET /healthz and GET /readyz.
type HealthResponse struct {
	Status     string `json:"status"`
	ClientMode string `json:"client_mode"`
}

// RunRequest is the JSON payload accepted by POST /run.
type RunRequest struct {
	TaskID     string            `json:"task_id"`
	Commands   []string          `json:"commands"`
	Env        map[string]string `json:"env,omitempty"`
	Workdir    string            `json:"workdir,omitempty"`
	TimeoutSec int               `json:"timeout_sec,omitempty"`
	Sync       bool              `json:"sync,omitempty"`
}

// TaskStatus is returned by POST /run, GET /status, and POST /cancel.
type TaskStatus struct {
	TaskID          string     `json:"task_id,omitempty"`
	State           string     `json:"state"`
	ExitCode        int        `json:"exit_code"`
	Output          string     `json:"output"`
	OutputTruncated bool       `json:"output_truncated,omitempty"`
	Error           string     `json:"error,omitempty"`
	StartedAt       *time.Time `json:"started_at,omitempty"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
}

type boundedBuffer struct {
	mu        sync.Mutex
	maxBytes  int
	buf       bytes.Buffer
	truncated bool
}

func newBoundedBuffer(maxBytes int) *boundedBuffer {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxOutputBytes
	}
	return &boundedBuffer{maxBytes: maxBytes}
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if rem := b.maxBytes - b.buf.Len(); rem > 0 {
		if len(p) <= rem {
			_, _ = b.buf.Write(p)
		} else {
			_, _ = b.buf.Write(p[:rem])
			b.truncated = true
		}
	} else if len(p) > 0 {
		b.truncated = true
	}
	// Always consume all bytes so the subprocess never blocks on stdout/stderr pipes.
	return len(p), nil
}

func (b *boundedBuffer) Snapshot() (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String(), b.truncated
}

type activeExecution struct {
	taskID     string
	commands   []string
	output     *boundedBuffer
	cancelOnce sync.Once
	cancelCh   chan struct{}
	doneCh     chan struct{}
}

func (a *activeExecution) triggerCancel() {
	a.cancelOnce.Do(func() {
		close(a.cancelCh)
	})
}

// Server serves the direct-Substrate demo-agentd HTTP control interface.
type Server struct {
	cfg Config
	mux *http.ServeMux

	mu      sync.Mutex
	current TaskStatus
	active  *activeExecution
}

// NewServer builds a demo-agentd Server with default settings.
func NewServer(cfg Config) *Server {
	cfg.ClientMode = strings.TrimSpace(cfg.ClientMode)
	if cfg.ClientMode == "" {
		cfg.ClientMode = strings.TrimSpace(os.Getenv("JJ_SERVER_CLIENT_MODE"))
	}
	if cfg.ClientMode == "" {
		cfg.ClientMode = "jj"
	}
	cfg.DefaultWorkdir = strings.TrimSpace(cfg.DefaultWorkdir)
	if cfg.DefaultWorkdir == "" {
		cfg.DefaultWorkdir = strings.TrimSpace(os.Getenv("WORKSPACE_DIR"))
	}
	if cfg.DefaultWorkdir == "" {
		cfg.DefaultWorkdir = DefaultWorkdir
	}
	if cfg.MaxOutputBytes <= 0 {
		cfg.MaxOutputBytes = DefaultMaxOutputBytes
	}
	if cfg.CancelGrace <= 0 {
		cfg.CancelGrace = DefaultCancelGrace
	}
	if strings.TrimSpace(cfg.TrustBundle) == "" {
		if envTB := strings.TrimSpace(os.Getenv("ATE_TRUST_BUNDLE")); envTB != "" {
			cfg.TrustBundle = envTB
		} else {
			cfg.TrustBundle = DefaultTrustBundle
		}
	}

	s := &Server{
		cfg:     cfg,
		mux:     http.NewServeMux(),
		current: TaskStatus{State: StateIdle},
	}
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /readyz", s.handleHealthz)
	s.mux.HandleFunc("POST /run", s.handleRun)
	s.mux.HandleFunc("GET /status", s.handleStatus)
	s.mux.HandleFunc("POST /cancel", s.handleCancel)
	return s
}

// Handler returns the HTTP handler for demo-agentd.
func (s *Server) Handler() http.Handler { return s.mux }

// Snapshot returns a race-free copy of the current task status (including live
// output captured so far when a task is running).
func (s *Server) Snapshot() TaskStatus {
	s.mu.Lock()
	st := cloneTaskStatus(s.current)
	active := s.active
	s.mu.Unlock()

	if active != nil && st.State == StateRunning {
		out, trunc := active.output.Snapshot()
		st.Output = out
		st.OutputTruncated = trunc
	}
	return st
}

// Cancel terminates any active subprocess (SIGTERM -> CancelGrace -> SIGKILL)
// and waits for completion or ctx expiry.
func (s *Server) Cancel(ctx context.Context) TaskStatus {
	s.mu.Lock()
	active := s.active
	s.mu.Unlock()

	if active != nil {
		active.triggerCancel()
		select {
		case <-active.doneCh:
		case <-ctx.Done():
		}
	}
	return s.Snapshot()
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, HealthResponse{
		Status:     "ok",
		ClientMode: s.cfg.ClientMode,
	})
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.Snapshot())
}

func (s *Server) handleCancel(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.Cancel(r.Context()))
}

func (s *Server) handleRun(w http.ResponseWriter, r *http.Request) {
	if r.Body == nil {
		writeError(w, http.StatusBadRequest, "request body is required")
		return
	}
	defer r.Body.Close()

	var req RunRequest
	dec := json.NewDecoder(io.LimitReader(r.Body, maxRequestBodyBytes))
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if len(req.Commands) == 0 || strings.TrimSpace(req.Commands[0]) == "" {
		writeError(w, http.StatusBadRequest, "commands must be a non-empty argv array")
		return
	}
	if req.TimeoutSec < 0 {
		writeError(w, http.StatusBadRequest, "timeout_sec must be non-negative")
		return
	}

	taskID := strings.TrimSpace(req.TaskID)
	if taskID == "" {
		taskID = fmt.Sprintf("task-%d", time.Now().UTC().UnixNano())
	}

	workdir, err := s.resolveWorkdir(req.Workdir)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	s.mu.Lock()
	if s.active != nil {
		existing := s.active
		if existing.taskID == taskID && slices.Equal(existing.commands, req.Commands) {
			// Idempotent retry of the in-flight task (e.g. after transient router 502/EOF).
			s.mu.Unlock()
			if req.Sync {
				select {
				case <-existing.doneCh:
				case <-r.Context().Done():
					writeError(w, http.StatusRequestTimeout, r.Context().Err().Error())
					return
				}
				writeJSON(w, http.StatusOK, s.Snapshot())
				return
			}
			writeJSON(w, http.StatusAccepted, s.Snapshot())
			return
		}
		runningID := existing.taskID
		s.mu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]any{
			"error":   "task already running",
			"task_id": runningID,
		})
		return
	}

	startedAt := time.Now().UTC()
	outBuf := newBoundedBuffer(s.cfg.MaxOutputBytes)
	execState := &activeExecution{
		taskID:   taskID,
		commands: slices.Clone(req.Commands),
		output:   outBuf,
		cancelCh: make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
	s.active = execState
	s.current = TaskStatus{
		TaskID:    taskID,
		State:     StateRunning,
		StartedAt: &startedAt,
	}
	s.mu.Unlock()

	cmd := exec.Command(req.Commands[0], req.Commands[1:]...)
	cmd.Dir = workdir
	cmd.Env = mergeEnv(os.Environ(), req.Env, s.cfg.TrustBundle)
	cmd.Stdout = outBuf
	cmd.Stderr = outBuf
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if startErr := cmd.Start(); startErr != nil {
		finishedAt := time.Now().UTC()
		exitCode := classifyStartError(startErr)
		s.mu.Lock()
		s.current = TaskStatus{
			TaskID:     taskID,
			State:      StateFailed,
			ExitCode:   exitCode,
			Error:      startErr.Error(),
			StartedAt:  &startedAt,
			FinishedAt: &finishedAt,
		}
		s.active = nil
		close(execState.doneCh)
		snap := cloneTaskStatus(s.current)
		s.mu.Unlock()

		statusCode := http.StatusAccepted
		if req.Sync {
			statusCode = http.StatusOK
		}
		writeJSON(w, statusCode, snap)
		return
	}

	timeout := time.Duration(req.TimeoutSec) * time.Second
	go s.monitorCommand(cmd, execState, startedAt, timeout)

	if req.Sync {
		select {
		case <-execState.doneCh:
			writeJSON(w, http.StatusOK, s.Snapshot())
		case <-r.Context().Done():
			writeError(w, http.StatusRequestTimeout, r.Context().Err().Error())
		}
		return
	}

	writeJSON(w, http.StatusAccepted, s.Snapshot())
}

func (s *Server) monitorCommand(cmd *exec.Cmd, execState *activeExecution, startedAt time.Time, timeout time.Duration) {
	defer close(execState.doneCh)

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- cmd.Wait()
	}()

	var timeoutCh <-chan time.Time
	var timer *time.Timer
	if timeout > 0 {
		timer = time.NewTimer(timeout)
		timeoutCh = timer.C
		defer timer.Stop()
	}

	var (
		waitErr   error
		cancelled bool
		timedOut  bool
	)

	select {
	case waitErr = <-waitDone:
	case <-execState.cancelCh:
		cancelled = true
		waitErr = s.terminateProcessGroup(cmd.Process.Pid, waitDone)
	case <-timeoutCh:
		timedOut = true
		waitErr = s.terminateProcessGroup(cmd.Process.Pid, waitDone)
	}

	finishedAt := time.Now().UTC()
	outStr, truncated := execState.output.Snapshot()

	var (
		finalState string
		exitCode   int
		errMsg     string
	)
	switch {
	case cancelled:
		finalState = StateCancelled
		exitCode = extractExitCode(waitErr)
		if exitCode == 0 {
			exitCode = 143
		}
		errMsg = "cancelled"
	case timedOut:
		finalState = StateFailed
		exitCode = 124
		errMsg = fmt.Sprintf("command timed out after %s", timeout)
	case waitErr == nil:
		finalState = StateCompleted
		exitCode = 0
	default:
		finalState = StateFailed
		exitCode = extractExitCode(waitErr)
		if exitCode == 0 {
			exitCode = 1
		}
		errMsg = waitErr.Error()
	}

	s.mu.Lock()
	s.current = TaskStatus{
		TaskID:          execState.taskID,
		State:           finalState,
		ExitCode:        exitCode,
		Output:          outStr,
		OutputTruncated: truncated,
		Error:           errMsg,
		StartedAt:       &startedAt,
		FinishedAt:      &finishedAt,
	}
	if s.active == execState {
		s.active = nil
	}
	s.mu.Unlock()
}

func (s *Server) terminateProcessGroup(pid int, waitDone <-chan error) error {
	// Signal the entire process group so grandchildren do not hold stdout/stderr pipes open.
	_ = syscall.Kill(-pid, syscall.SIGTERM)
	graceTimer := time.NewTimer(s.cfg.CancelGrace)
	defer graceTimer.Stop()

	select {
	case err := <-waitDone:
		return err
	case <-graceTimer.C:
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		return <-waitDone
	}
}

func (s *Server) resolveWorkdir(requested string) (string, error) {
	dir := strings.TrimSpace(requested)
	explicit := dir != ""
	if !explicit {
		dir = s.cfg.DefaultWorkdir
	}
	if dir == "" {
		wd, err := os.Getwd()
		if err != nil {
			return "", fmt.Errorf("resolve working directory: %w", err)
		}
		return wd, nil
	}
	info, err := os.Stat(dir)
	if err == nil {
		if !info.IsDir() {
			return "", fmt.Errorf("workdir %q is not a directory", dir)
		}
		return dir, nil
	}
	if !os.IsNotExist(err) {
		return "", fmt.Errorf("stat workdir %q: %w", dir, err)
	}
	if mkErr := os.MkdirAll(dir, 0o755); mkErr != nil {
		if explicit {
			return "", fmt.Errorf("create workdir %q: %w", dir, mkErr)
		}
		wd, wdErr := os.Getwd()
		if wdErr != nil {
			return "", fmt.Errorf("create default workdir %q: %w", dir, mkErr)
		}
		return wd, nil
	}
	return dir, nil
}

func mergeEnv(base []string, overrides map[string]string, trustBundle string) []string {
	merged := make(map[string]string, len(base)+len(overrides)+4)
	for _, kv := range base {
		if k, v, ok := strings.Cut(kv, "="); ok && k != "" {
			merged[k] = v
		}
	}
	if trustBundle != "" {
		if info, err := os.Stat(trustBundle); err == nil && !info.IsDir() && info.Size() > 0 {
			for _, key := range []string{"ATE_TRUST_BUNDLE", "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS"} {
				if strings.TrimSpace(merged[key]) == "" {
					merged[key] = trustBundle
				}
			}
		}
	}
	for k, v := range overrides {
		if strings.TrimSpace(k) == "" {
			continue
		}
		merged[k] = v
	}

	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+merged[k])
	}
	return out
}

func classifyStartError(err error) int {
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, exec.ErrNotFound) {
		return 127
	}
	if errors.Is(err, os.ErrPermission) {
		return 126
	}
	return 1
}

func extractExitCode(err error) int {
	if err == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok {
			if ws.Signaled() {
				return 128 + int(ws.Signal())
			}
			return ws.ExitStatus()
		}
		return exitErr.ExitCode()
	}
	return 1
}

func cloneTaskStatus(in TaskStatus) TaskStatus {
	out := in
	if in.StartedAt != nil {
		t := *in.StartedAt
		out.StartedAt = &t
	}
	if in.FinishedAt != nil {
		t := *in.FinishedAt
		out.FinishedAt = &t
	}
	return out
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
