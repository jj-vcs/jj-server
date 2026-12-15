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

// Binary demo-subagent-mcp implements a zero-dependency JSON-RPC 2.0 MCP server
// over newline-delimited stdin/stdout for the demo-harness demo and benchmark
// test harness (not core jj-server). It proxies subagent orchestration tool
// calls to demo-subagent-broker.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultBrokerURL       = "http://demo-subagent-broker.jj-server-system.svc.cluster.local:8095"
	defaultBrokerToken     = "ate-egress-replace"
	defaultProtocolVersion = "2025-03-26"
	defaultWaitTimeoutSec  = 300
	minHTTPTimeout         = 60 * time.Second
	maxResponseBodyBytes   = 4 << 20 // 4 MiB

	jsonRPCParseError     = -32700
	jsonRPCInvalidRequest = -32600
	jsonRPCMethodNotFound = -32601
	jsonRPCInvalidParams  = -32602
)

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type initializeParams struct {
	ProtocolVersion string `json:"protocolVersion"`
}

type initializeResult struct {
	ProtocolVersion string             `json:"protocolVersion"`
	Capabilities    serverCapabilities `json:"capabilities"`
	ServerInfo      serverInfo         `json:"serverInfo"`
}

type serverCapabilities struct {
	Tools toolsCapability `json:"tools"`
}

type toolsCapability struct {
	ListChanged bool `json:"listChanged"`
}

type serverInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type toolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

type toolsListResult struct {
	Tools []toolDefinition `json:"tools"`
}

type callToolParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
}

type toolContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type callToolResult struct {
	Content []toolContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

type spawnSubagentSpec struct {
	Role       string `json:"role"`
	Prompt     string `json:"prompt"`
	Repo       string `json:"repo,omitempty"`
	Project    string `json:"project,omitempty"`
	BaseCommit string `json:"base_commit,omitempty"`
	Model      string `json:"model,omitempty"`
	TimeoutSec int    `json:"timeout_sec,omitempty"`
	MemoryMB   int    `json:"memory_mb,omitempty"`
}

type spawnArgs struct {
	Subagents []spawnSubagentSpec `json:"subagents"`
}

type waitArgs struct {
	ActorIDs   []string `json:"actor_ids"`
	TimeoutSec int      `json:"timeout_sec,omitempty"`
	WaitAll    *bool    `json:"wait_all,omitempty"`
}

type waitRequest struct {
	ActorIDs   []string `json:"actor_ids"`
	TimeoutSec int      `json:"timeout_sec"`
	WaitAll    bool     `json:"wait_all"`
}

type messageArgs struct {
	ActorID    string `json:"actor_id"`
	Message    string `json:"message"`
	TimeoutSec int    `json:"timeout_sec,omitempty"`
}

type messageRequest struct {
	Message    string `json:"message"`
	TimeoutSec int    `json:"timeout_sec"`
}

type killArgs struct {
	ActorIDs []string `json:"actor_ids"`
}

type killActorOutcome struct {
	ActorID    string          `json:"actor_id"`
	StatusCode int             `json:"status_code"`
	Response   json.RawMessage `json:"response,omitempty"`
	Error      string          `json:"error,omitempty"`
}

// Config holds runtime connection settings for the MCP server.
type Config struct {
	BrokerURL   string
	Token       string
	CACertPath  string
	HTTPClient  *http.Client
	ErrorWriter io.Writer
}

// Server serves MCP JSON-RPC 2.0 requests over an io.Reader / io.Writer pair.
type Server struct {
	brokerURL string
	token     string
	client    *http.Client
	errOut    io.Writer

	outMu sync.Mutex
	out   io.Writer
}

func configFromEnv() Config {
	brokerURL := strings.TrimSpace(os.Getenv("DEMO_SUBAGENT_BROKER_URL"))
	if brokerURL == "" {
		brokerURL = defaultBrokerURL
	}
	token := strings.TrimSpace(os.Getenv("DEMO_SUBAGENT_TOKEN"))
	if token == "" {
		token = defaultBrokerToken
	}
	caCert := firstExistingFile(
		os.Getenv("ATE_TRUST_BUNDLE"),
		os.Getenv("AGY_CA_CERT"),
		os.Getenv("SSL_CERT_FILE"),
	)
	return Config{
		BrokerURL:   brokerURL,
		Token:       token,
		CACertPath:  caCert,
		ErrorWriter: os.Stderr,
	}
}

func firstExistingFile(candidates ...string) string {
	for _, raw := range candidates {
		p := strings.TrimSpace(raw)
		if p == "" {
			continue
		}
		if fi, err := os.Stat(p); err == nil && !fi.IsDir() && fi.Size() > 0 {
			return p
		}
	}
	return ""
}

func newHTTPClient(caCertPath string, errOut io.Writer) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = http.ProxyFromEnvironment
	if caCertPath != "" {
		pemBytes, err := os.ReadFile(caCertPath)
		if err != nil {
			fmt.Fprintf(errOut, "demo-subagent-mcp: warning: failed to read CA bundle %q: %v\n", caCertPath, err)
		} else {
			pool, err := x509.SystemCertPool()
			if err != nil || pool == nil {
				pool = x509.NewCertPool()
			}
			if pool.AppendCertsFromPEM(pemBytes) {
				if transport.TLSClientConfig == nil {
					transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
				}
				transport.TLSClientConfig.RootCAs = pool
			} else {
				fmt.Fprintf(errOut, "demo-subagent-mcp: warning: no valid PEM certificates in %q\n", caCertPath)
			}
		}
	}
	return &http.Client{Transport: transport}
}

// NewServer constructs an MCP Server wired to the configured demo-subagent-broker.
func NewServer(cfg Config, out io.Writer) *Server {
	errOut := cfg.ErrorWriter
	if errOut == nil {
		errOut = io.Discard
	}
	brokerURL := strings.TrimRight(strings.TrimSpace(cfg.BrokerURL), "/")
	if brokerURL == "" {
		brokerURL = defaultBrokerURL
	}
	token := strings.TrimSpace(cfg.Token)
	if token == "" {
		token = defaultBrokerToken
	}
	client := cfg.HTTPClient
	if client == nil {
		client = newHTTPClient(cfg.CACertPath, errOut)
	}
	return &Server{
		brokerURL: brokerURL,
		token:     token,
		client:    client,
		errOut:    errOut,
		out:       out,
	}
}

func toolDefinitions() []toolDefinition {
	return []toolDefinition{
		{
			Name:        "spawn_actor_subagents",
			Description: "Spawn one or more isolated Agent Substrate child Actors in parallel via demo-subagent-broker.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"subagents"},
				"properties": map[string]any{
					"subagents": map[string]any{
						"type":     "array",
						"minItems": 1,
						"items": map[string]any{
							"type":     "object",
							"required": []string{"role", "prompt"},
							"properties": map[string]any{
								"role":        map[string]any{"type": "string", "description": "Short role name for the child actor (e.g. backend, tests)."},
								"prompt":      map[string]any{"type": "string", "description": "Task instructions for the child actor."},
								"repo":        map[string]any{"type": "string", "description": "Target jj-server repository name."},
								"project":     map[string]any{"type": "string", "description": "Target jj-server project name."},
								"base_commit": map[string]any{"type": "string", "description": "Optional base commit ID for the child workspace."},
								"model":       map[string]any{"type": "string", "description": "Optional model override for the child actor."},
								"timeout_sec": map[string]any{"type": "integer", "description": "Optional task timeout in seconds."},
								"memory_mb":   map[string]any{"type": "integer", "description": "Optional actor memory limit in MiB."},
							},
						},
					},
				},
			},
		},
		{
			Name:        "wait_actor_subagents",
			Description: "Wait for one or more spawned child Actor subagents to finish and collect their commits and summaries.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"actor_ids"},
				"properties": map[string]any{
					"actor_ids": map[string]any{
						"type":     "array",
						"minItems": 1,
						"items":    map[string]any{"type": "string"},
					},
					"timeout_sec": map[string]any{
						"type":        "integer",
						"default":     defaultWaitTimeoutSec,
						"description": "Maximum seconds to wait (default 300).",
					},
					"wait_all": map[string]any{
						"type":        "boolean",
						"default":     true,
						"description": "Wait for all listed actors (true) or return on first completion (false).",
					},
				},
			},
		},
		{
			Name:        "message_actor_subagent",
			Description: "Send a follow-up prompt message to an existing child Actor subagent.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"actor_id", "message"},
				"properties": map[string]any{
					"actor_id": map[string]any{"type": "string", "description": "Target child actor ID."},
					"message":  map[string]any{"type": "string", "description": "Follow-up prompt to send to the child actor."},
					"timeout_sec": map[string]any{
						"type":        "integer",
						"default":     defaultWaitTimeoutSec,
						"description": "Maximum seconds to wait for the response (default 300).",
					},
				},
			},
		},
		{
			Name:        "list_actor_subagents",
			Description: "List active child Actor subagents owned by the calling actor.",
			InputSchema: map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
		{
			Name:        "kill_actor_subagents",
			Description: "Terminate and delete one or more child Actor subagents.",
			InputSchema: map[string]any{
				"type":     "object",
				"required": []string{"actor_ids"},
				"properties": map[string]any{
					"actor_ids": map[string]any{
						"type":     "array",
						"minItems": 1,
						"items":    map[string]any{"type": "string"},
					},
				},
			},
		},
	}
}

func hasRequestID(id json.RawMessage) bool {
	trimmed := bytes.TrimSpace(id)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

func (s *Server) writeResponse(resp rpcResponse) error {
	if len(bytes.TrimSpace(resp.ID)) == 0 {
		resp.ID = json.RawMessage("null")
	}
	resp.JSONRPC = "2.0"
	data, err := json.Marshal(resp)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	s.outMu.Lock()
	defer s.outMu.Unlock()
	_, err = s.out.Write(data)
	return err
}

func (s *Server) writeError(id json.RawMessage, code int, msg string) {
	if err := s.writeResponse(rpcResponse{
		ID: id,
		Error: &rpcError{
			Code:    code,
			Message: msg,
		},
	}); err != nil {
		fmt.Fprintf(s.errOut, "demo-subagent-mcp: failed to write error response: %v\n", err)
	}
}

// Serve reads newline-delimited JSON-RPC 2.0 messages from in until EOF or ctx cancellation.
func (s *Server) Serve(ctx context.Context, in io.Reader) error {
	reader := bufio.NewReaderSize(in, 64*1024)
	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		line, readErr := reader.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			var req rpcRequest
			if err := json.Unmarshal(line, &req); err != nil {
				s.writeError(json.RawMessage("null"), jsonRPCParseError, fmt.Sprintf("parse error: %v", err))
			} else {
				s.dispatch(ctx, &wg, req)
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return nil
			}
			return readErr
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (s *Server) dispatch(ctx context.Context, wg *sync.WaitGroup, req rpcRequest) {
	if req.JSONRPC != "" && req.JSONRPC != "2.0" {
		if hasRequestID(req.ID) {
			s.writeError(req.ID, jsonRPCInvalidRequest, "jsonrpc must be 2.0")
		}
		return
	}

	// JSON-RPC notifications (no id) must never produce a response.
	if !hasRequestID(req.ID) || strings.HasPrefix(req.Method, "notifications/") {
		return
	}

	switch req.Method {
	case "initialize":
		var params initializeParams
		if len(bytes.TrimSpace(req.Params)) > 0 {
			if err := json.Unmarshal(req.Params, &params); err != nil {
				s.writeError(req.ID, jsonRPCInvalidParams, fmt.Sprintf("invalid initialize params: %v", err))
				return
			}
		}
		version := strings.TrimSpace(params.ProtocolVersion)
		if version == "" {
			version = defaultProtocolVersion
		}
		_ = s.writeResponse(rpcResponse{
			ID: req.ID,
			Result: initializeResult{
				ProtocolVersion: version,
				Capabilities: serverCapabilities{
					Tools: toolsCapability{ListChanged: false},
				},
				ServerInfo: serverInfo{
					Name:    "demo-subagent-mcp",
					Version: "0.1.0",
				},
			},
		})
	case "ping":
		_ = s.writeResponse(rpcResponse{
			ID:     req.ID,
			Result: map[string]any{},
		})
	case "tools/list":
		_ = s.writeResponse(rpcResponse{
			ID:     req.ID,
			Result: toolsListResult{Tools: toolDefinitions()},
		})
	case "tools/call":
		var params callToolParams
		if err := json.Unmarshal(req.Params, &params); err != nil {
			s.writeError(req.ID, jsonRPCInvalidParams, fmt.Sprintf("invalid tools/call params: %v", err))
			return
		}
		if !isKnownTool(params.Name) {
			s.writeError(req.ID, jsonRPCInvalidParams, fmt.Sprintf("unknown tool: %q", params.Name))
			return
		}
		reqID := append(json.RawMessage(nil), req.ID...)
		wg.Add(1)
		go func() {
			defer wg.Done()
			res := s.handleToolCall(ctx, params)
			if err := s.writeResponse(rpcResponse{
				ID:     reqID,
				Result: res,
			}); err != nil {
				fmt.Fprintf(s.errOut, "demo-subagent-mcp: failed to write tool response: %v\n", err)
			}
		}()
	default:
		s.writeError(req.ID, jsonRPCMethodNotFound, fmt.Sprintf("method not found: %s", req.Method))
	}
}

func isKnownTool(name string) bool {
	switch name {
	case "spawn_actor_subagents",
		"wait_actor_subagents",
		"message_actor_subagent",
		"list_actor_subagents",
		"kill_actor_subagents":
		return true
	default:
		return false
	}
}

func toolSuccess(text string) callToolResult {
	return callToolResult{
		Content: []toolContent{{Type: "text", Text: text}},
		IsError: false,
	}
}

func toolError(msg string) callToolResult {
	return callToolResult{
		Content: []toolContent{{Type: "text", Text: msg}},
		IsError: true,
	}
}

func validateActorID(id string) (string, error) {
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return "", errors.New("actor_id must be non-empty")
	}
	if strings.Contains(trimmed, "/") || strings.Contains(trimmed, "\\") || trimmed == "." || trimmed == ".." || strings.Contains(trimmed, "..") {
		return "", fmt.Errorf("invalid actor_id %q", trimmed)
	}
	return trimmed, nil
}

func (s *Server) handleToolCall(ctx context.Context, params callToolParams) callToolResult {
	switch params.Name {
	case "spawn_actor_subagents":
		return s.callSpawn(ctx, params.Arguments)
	case "wait_actor_subagents":
		return s.callWait(ctx, params.Arguments)
	case "message_actor_subagent":
		return s.callMessage(ctx, params.Arguments)
	case "list_actor_subagents":
		return s.callList(ctx)
	case "kill_actor_subagents":
		return s.callKill(ctx, params.Arguments)
	default:
		return toolError(fmt.Sprintf("unknown tool: %s", params.Name))
	}
}

func (s *Server) callSpawn(ctx context.Context, rawArgs json.RawMessage) callToolResult {
	var args spawnArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return toolError(fmt.Sprintf("invalid spawn_actor_subagents arguments: %v", err))
	}
	if len(args.Subagents) == 0 {
		return toolError("spawn_actor_subagents requires at least one entry in subagents")
	}
	for i, spec := range args.Subagents {
		if strings.TrimSpace(spec.Role) == "" {
			return toolError(fmt.Sprintf("subagents[%d].role must be non-empty", i))
		}
		if strings.TrimSpace(spec.Prompt) == "" {
			return toolError(fmt.Sprintf("subagents[%d].prompt must be non-empty", i))
		}
	}
	status, body, err := s.doBrokerJSON(ctx, http.MethodPost, "/v1/subagents/spawn", args, minHTTPTimeout)
	return formatBrokerOutcome(http.MethodPost, "/v1/subagents/spawn", status, body, err)
}

func (s *Server) callWait(ctx context.Context, rawArgs json.RawMessage) callToolResult {
	var args waitArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return toolError(fmt.Sprintf("invalid wait_actor_subagents arguments: %v", err))
	}
	if len(args.ActorIDs) == 0 {
		return toolError("wait_actor_subagents requires at least one actor_id")
	}
	cleanIDs := make([]string, 0, len(args.ActorIDs))
	for _, rawID := range args.ActorIDs {
		id, err := validateActorID(rawID)
		if err != nil {
			return toolError(err.Error())
		}
		cleanIDs = append(cleanIDs, id)
	}
	timeoutSec := args.TimeoutSec
	if timeoutSec <= 0 {
		timeoutSec = defaultWaitTimeoutSec
	}
	waitAll := true
	if args.WaitAll != nil {
		waitAll = *args.WaitAll
	}
	reqBody := waitRequest{
		ActorIDs:   cleanIDs,
		TimeoutSec: timeoutSec,
		WaitAll:    waitAll,
	}
	httpTimeout := max(minHTTPTimeout, time.Duration(timeoutSec+30)*time.Second)
	status, body, err := s.doBrokerJSON(ctx, http.MethodPost, "/v1/subagents/wait", reqBody, httpTimeout)
	return formatBrokerOutcome(http.MethodPost, "/v1/subagents/wait", status, body, err)
}

func (s *Server) callMessage(ctx context.Context, rawArgs json.RawMessage) callToolResult {
	var args messageArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return toolError(fmt.Sprintf("invalid message_actor_subagent arguments: %v", err))
	}
	actorID, err := validateActorID(args.ActorID)
	if err != nil {
		return toolError(err.Error())
	}
	if strings.TrimSpace(args.Message) == "" {
		return toolError("message_actor_subagent requires a non-empty message")
	}
	timeoutSec := args.TimeoutSec
	if timeoutSec <= 0 {
		timeoutSec = defaultWaitTimeoutSec
	}
	reqBody := messageRequest{
		Message:    args.Message,
		TimeoutSec: timeoutSec,
	}
	path := "/v1/subagents/" + url.PathEscape(actorID) + "/message"
	httpTimeout := max(minHTTPTimeout, time.Duration(timeoutSec+30)*time.Second)
	status, body, err := s.doBrokerJSON(ctx, http.MethodPost, path, reqBody, httpTimeout)
	return formatBrokerOutcome(http.MethodPost, path, status, body, err)
}

func (s *Server) callList(ctx context.Context) callToolResult {
	status, body, err := s.doBrokerJSON(ctx, http.MethodGet, "/v1/subagents", nil, minHTTPTimeout)
	return formatBrokerOutcome(http.MethodGet, "/v1/subagents", status, body, err)
}

func (s *Server) callKill(ctx context.Context, rawArgs json.RawMessage) callToolResult {
	var args killArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return toolError(fmt.Sprintf("invalid kill_actor_subagents arguments: %v", err))
	}
	if len(args.ActorIDs) == 0 {
		return toolError("kill_actor_subagents requires at least one actor_id")
	}
	cleanIDs := make([]string, 0, len(args.ActorIDs))
	for _, rawID := range args.ActorIDs {
		id, err := validateActorID(rawID)
		if err != nil {
			return toolError(err.Error())
		}
		cleanIDs = append(cleanIDs, id)
	}

	outcomes := make([]killActorOutcome, 0, len(cleanIDs))
	var failures []string
	for _, actorID := range cleanIDs {
		path := "/v1/subagents/" + url.PathEscape(actorID)
		status, body, err := s.doBrokerJSON(ctx, http.MethodDelete, path, nil, minHTTPTimeout)
		if err != nil {
			msg := fmt.Sprintf("DELETE %s failed: %v", path, err)
			outcomes = append(outcomes, killActorOutcome{
				ActorID: actorID,
				Error:   msg,
			})
			failures = append(failures, msg)
			continue
		}
		if status < 200 || status >= 300 {
			trimmed := strings.TrimSpace(string(body))
			msg := fmt.Sprintf("DELETE %s returned HTTP %d: %s", path, status, trimmed)
			outcomes = append(outcomes, killActorOutcome{
				ActorID:    actorID,
				StatusCode: status,
				Error:      msg,
			})
			failures = append(failures, msg)
			continue
		}
		outcome := killActorOutcome{
			ActorID:    actorID,
			StatusCode: status,
		}
		trimmed := bytes.TrimSpace(body)
		if len(trimmed) > 0 && json.Valid(trimmed) {
			outcome.Response = append(json.RawMessage(nil), trimmed...)
		}
		outcomes = append(outcomes, outcome)
	}

	encoded, err := json.Marshal(map[string]any{"results": outcomes})
	if err != nil {
		return toolError(fmt.Sprintf("failed to encode kill results: %v", err))
	}
	if len(failures) > 0 {
		return toolError(fmt.Sprintf("kill_actor_subagents failed: %s\n%s", strings.Join(failures, "; "), string(encoded)))
	}
	return toolSuccess(string(encoded))
}

func (s *Server) doBrokerJSON(ctx context.Context, method, path string, payload any, timeout time.Duration) (int, []byte, error) {
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var bodyReader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, fmt.Errorf("marshal request body: %w", err)
		}
		bodyReader = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(reqCtx, method, s.brokerURL+path, bodyReader)
	if err != nil {
		return 0, nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+s.token)
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes))
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("read response body: %w", err)
	}
	return resp.StatusCode, body, nil
}

func formatBrokerOutcome(method, path string, status int, body []byte, err error) callToolResult {
	if err != nil {
		return toolError(fmt.Sprintf("broker request %s %s failed: %v", method, path, err))
	}
	trimmed := strings.TrimSpace(string(body))
	if status < 200 || status >= 300 {
		return toolError(fmt.Sprintf("broker %s %s returned HTTP %d: %s", method, path, status, trimmed))
	}
	if trimmed == "" {
		return toolSuccess("{}")
	}
	return toolSuccess(trimmed)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	srv := NewServer(configFromEnv(), os.Stdout)
	if err := srv.Serve(ctx, os.Stdin); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(os.Stderr, "demo-subagent-mcp: fatal: %v\n", err)
		os.Exit(1)
	}
}
