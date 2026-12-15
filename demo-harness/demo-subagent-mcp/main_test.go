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
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func runSession(t *testing.T, srv *Server, requests []string) []rpcResponse {
	t.Helper()
	var in bytes.Buffer
	for _, r := range requests {
		in.WriteString(r)
		in.WriteByte('\n')
	}
	var out bytes.Buffer
	srv.out = &out
	if err := srv.Serve(context.Background(), &in); err != nil {
		t.Fatalf("Serve() returned error: %v", err)
	}
	var responses []rpcResponse
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var resp rpcResponse
		if err := json.Unmarshal([]byte(line), &resp); err != nil {
			t.Fatalf("failed to decode response line %q: %v", line, err)
		}
		responses = append(responses, resp)
	}
	return responses
}

func responseByID(t *testing.T, responses []rpcResponse, id string) rpcResponse {
	t.Helper()
	for _, r := range responses {
		if strings.TrimSpace(string(r.ID)) == id {
			return r
		}
	}
	t.Fatalf("response with id %s not found in %+v", id, responses)
	return rpcResponse{}
}

func decodeToolResult(t *testing.T, resp rpcResponse) callToolResult {
	t.Helper()
	if resp.Error != nil {
		t.Fatalf("unexpected JSON-RPC error: %+v", resp.Error)
	}
	raw, err := json.Marshal(resp.Result)
	if err != nil {
		t.Fatalf("marshal result: %v", err)
	}
	var res callToolResult
	if err := json.Unmarshal(raw, &res); err != nil {
		t.Fatalf("unmarshal callToolResult: %v", err)
	}
	return res
}

func TestInitializePingNotificationAndUnknownMethod(t *testing.T) {
	srv := NewServer(Config{BrokerURL: "http://127.0.0.1:1"}, io.Discard)
	responses := runSession(t, srv, []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","clientInfo":{"name":"agy"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":3,"method":"server/discover"}`,
		`not-valid-json`,
	})

	if len(responses) != 4 {
		t.Fatalf("expected 4 responses (notifications/initialized must emit none), got %d: %+v", len(responses), responses)
	}

	initResp := responseByID(t, responses, "1")
	if initResp.Error != nil {
		t.Fatalf("initialize error: %+v", initResp.Error)
	}
	rawInit, _ := json.Marshal(initResp.Result)
	var initRes initializeResult
	if err := json.Unmarshal(rawInit, &initRes); err != nil {
		t.Fatalf("decode initializeResult: %v", err)
	}
	if initRes.ProtocolVersion != "2025-11-25" {
		t.Errorf("protocolVersion = %q, want 2025-11-25", initRes.ProtocolVersion)
	}
	if initRes.ServerInfo.Name != "demo-subagent-mcp" {
		t.Errorf("serverInfo.name = %q, want demo-subagent-mcp", initRes.ServerInfo.Name)
	}

	pingResp := responseByID(t, responses, "2")
	if pingResp.Error != nil {
		t.Errorf("ping error: %+v", pingResp.Error)
	}

	discResp := responseByID(t, responses, "3")
	if discResp.Error == nil || discResp.Error.Code != jsonRPCMethodNotFound {
		t.Errorf("server/discover expected -32601, got %+v", discResp.Error)
	}

	parseResp := responseByID(t, responses, "null")
	if parseResp.Error == nil || parseResp.Error.Code != jsonRPCParseError {
		t.Errorf("invalid JSON expected -32700, got %+v", parseResp.Error)
	}
}

func TestToolsList(t *testing.T) {
	srv := NewServer(Config{BrokerURL: "http://127.0.0.1:1"}, io.Discard)
	responses := runSession(t, srv, []string{
		`{"jsonrpc":"2.0","id":10,"method":"tools/list"}`,
	})
	if len(responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(responses))
	}
	raw, _ := json.Marshal(responses[0].Result)
	var listed toolsListResult
	if err := json.Unmarshal(raw, &listed); err != nil {
		t.Fatalf("unmarshal tools/list result: %v", err)
	}

	wantNames := []string{
		"spawn_actor_subagents",
		"wait_actor_subagents",
		"message_actor_subagent",
		"list_actor_subagents",
		"kill_actor_subagents",
	}
	if len(listed.Tools) != len(wantNames) {
		t.Fatalf("got %d tools, want %d", len(listed.Tools), len(wantNames))
	}
	for i, want := range wantNames {
		got := listed.Tools[i]
		if got.Name != want {
			t.Errorf("tool[%d].Name = %q, want %q", i, got.Name, want)
		}
		if got.Description == "" {
			t.Errorf("tool %q has empty description", got.Name)
		}
		if got.InputSchema["type"] != "object" {
			t.Errorf("tool %q inputSchema.type = %v, want object", got.Name, got.InputSchema["type"])
		}
	}
}

func TestAllFiveToolsAgainstBroker(t *testing.T) {
	var mu sync.Mutex
	var recorded []string

	broker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if gotAuth := r.Header.Get("Authorization"); gotAuth != "Bearer test-broker-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		bodyBytes, _ := io.ReadAll(r.Body)

		mu.Lock()
		recorded = append(recorded, r.Method+" "+r.URL.Path)
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/subagents/spawn":
			var req spawnArgs
			if err := json.Unmarshal(bodyBytes, &req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if len(req.Subagents) != 2 || req.Subagents[0].Role != "backend" || req.Subagents[1].MemoryMB != 1024 {
				http.Error(w, "unexpected spawn body: "+string(bodyBytes), http.StatusBadRequest)
				return
			}
			_, _ = w.Write([]byte(`{"subagents":[{"actor_id":"act-1","role":"backend","workspace_id":"ws-1","state":"RUNNING"},{"actor_id":"act-2","role":"tests","workspace_id":"ws-2","state":"RUNNING"}]}`))

		case r.Method == http.MethodPost && r.URL.Path == "/v1/subagents/wait":
			var req waitRequest
			if err := json.Unmarshal(bodyBytes, &req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if len(req.ActorIDs) != 2 || req.TimeoutSec != 300 || !req.WaitAll {
				http.Error(w, "unexpected wait defaults: "+string(bodyBytes), http.StatusBadRequest)
				return
			}
			_, _ = w.Write([]byte(`{"results":[{"actor_id":"act-1","role":"backend","state":"COMPLETED","commit_id":"abc123","summary":"done"}]}`))

		case r.Method == http.MethodPost && r.URL.Path == "/v1/subagents/act-1/message":
			var req messageRequest
			if err := json.Unmarshal(bodyBytes, &req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if req.Message != "add unit test" || req.TimeoutSec != 300 {
				http.Error(w, "unexpected message body: "+string(bodyBytes), http.StatusBadRequest)
				return
			}
			_, _ = w.Write([]byte(`{"actor_id":"act-1","state":"COMPLETED","commit_id":"def456","summary":"added test"}`))

		case r.Method == http.MethodGet && r.URL.Path == "/v1/subagents":
			_, _ = w.Write([]byte(`{"subagents":[{"actor_id":"act-1","role":"backend","state":"IDLE","depth":1,"commit_id":"def456"}]}`))

		case r.Method == http.MethodDelete && (r.URL.Path == "/v1/subagents/act-1" || r.URL.Path == "/v1/subagents/act-2"):
			id := strings.TrimPrefix(r.URL.Path, "/v1/subagents/")
			_, _ = w.Write([]byte(`{"actor_id":"` + id + `","deleted":true}`))

		default:
			http.Error(w, "unexpected route "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer broker.Close()

	srv := NewServer(Config{
		BrokerURL: broker.URL,
		Token:     "test-broker-token",
	}, io.Discard)

	responses := runSession(t, srv, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"spawn_actor_subagents","arguments":{"subagents":[{"role":"backend","prompt":"implement api","repo":"r1","project":"p1","base_commit":"0000","model":"gemini-3.8-flash","timeout_sec":180,"memory_mb":1024},{"role":"tests","prompt":"add tests","memory_mb":1024}]}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"wait_actor_subagents","arguments":{"actor_ids":["act-1","act-2"]}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"message_actor_subagent","arguments":{"actor_id":"act-1","message":"add unit test"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"list_actor_subagents","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"kill_actor_subagents","arguments":{"actor_ids":["act-1","act-2"]}}}`,
	})

	if len(responses) != 5 {
		t.Fatalf("expected 5 responses, got %d", len(responses))
	}

	spawnRes := decodeToolResult(t, responseByID(t, responses, "1"))
	if spawnRes.IsError || !strings.Contains(spawnRes.Content[0].Text, `"act-1"`) {
		t.Errorf("spawn result unexpected: %+v", spawnRes)
	}

	waitRes := decodeToolResult(t, responseByID(t, responses, "2"))
	if waitRes.IsError || !strings.Contains(waitRes.Content[0].Text, `"abc123"`) {
		t.Errorf("wait result unexpected: %+v", waitRes)
	}

	msgRes := decodeToolResult(t, responseByID(t, responses, "3"))
	if msgRes.IsError || !strings.Contains(msgRes.Content[0].Text, `"def456"`) {
		t.Errorf("message result unexpected: %+v", msgRes)
	}

	listRes := decodeToolResult(t, responseByID(t, responses, "4"))
	if listRes.IsError || !strings.Contains(listRes.Content[0].Text, `"depth":1`) {
		t.Errorf("list result unexpected: %+v", listRes)
	}

	killRes := decodeToolResult(t, responseByID(t, responses, "5"))
	if killRes.IsError || !strings.Contains(killRes.Content[0].Text, `"act-1"`) || !strings.Contains(killRes.Content[0].Text, `"act-2"`) {
		t.Errorf("kill result unexpected: %+v", killRes)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(recorded) != 6 {
		t.Errorf("expected 6 broker HTTP calls (including 2 DELETEs), got %d: %v", len(recorded), recorded)
	}
}

func TestWaitExplicitFalseWaitAll(t *testing.T) {
	var gotReq waitRequest
	broker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+defaultBrokerToken {
			http.Error(w, "bad default token", http.StatusUnauthorized)
			return
		}
		if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(`{"results":[]}`))
	}))
	defer broker.Close()

	// Empty Token verifies default `ate-egress-replace` header.
	srv := NewServer(Config{BrokerURL: broker.URL}, io.Discard)
	responses := runSession(t, srv, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"wait_actor_subagents","arguments":{"actor_ids":["act-9"],"timeout_sec":45,"wait_all":false}}}`,
	})
	res := decodeToolResult(t, responseByID(t, responses, "1"))
	if res.IsError {
		t.Fatalf("unexpected error: %+v", res)
	}
	if gotReq.WaitAll {
		t.Errorf("wait_all = true, want explicit false")
	}
	if gotReq.TimeoutSec != 45 {
		t.Errorf("timeout_sec = %d, want 45", gotReq.TimeoutSec)
	}
}

func TestBrokerErrorsFailClosed(t *testing.T) {
	broker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/subagents/spawn":
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":"max recursion depth 1 exceeded"}`))
		case r.URL.Path == "/v1/subagents/wait":
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"max children per parent exceeded"}`))
		case r.URL.Path == "/v1/subagents/act-ok" && r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"actor_id":"act-ok","deleted":true}`))
		case r.URL.Path == "/v1/subagents/act-foreign" && r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":"actor owned by another parent"}`))
		default:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"boom"}`))
		}
	}))
	defer broker.Close()

	srv := NewServer(Config{BrokerURL: broker.URL, Token: "tok"}, io.Discard)
	responses := runSession(t, srv, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"spawn_actor_subagents","arguments":{"subagents":[{"role":"leaf","prompt":"do work"}]}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"wait_actor_subagents","arguments":{"actor_ids":["a1"]}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"kill_actor_subagents","arguments":{"actor_ids":["act-ok","act-foreign"]}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"list_actor_subagents","arguments":{}}}`,
	})

	spawnRes := decodeToolResult(t, responseByID(t, responses, "1"))
	if !spawnRes.IsError || !strings.Contains(spawnRes.Content[0].Text, "403") || !strings.Contains(spawnRes.Content[0].Text, "max recursion depth 1 exceeded") {
		t.Errorf("403 spawn did not fail closed with status & body: %+v", spawnRes)
	}

	waitRes := decodeToolResult(t, responseByID(t, responses, "2"))
	if !waitRes.IsError || !strings.Contains(waitRes.Content[0].Text, "429") || !strings.Contains(waitRes.Content[0].Text, "max children per parent exceeded") {
		t.Errorf("429 wait did not fail closed with status & body: %+v", waitRes)
	}

	killRes := decodeToolResult(t, responseByID(t, responses, "3"))
	if !killRes.IsError || !strings.Contains(killRes.Content[0].Text, "403") || !strings.Contains(killRes.Content[0].Text, "actor owned by another parent") {
		t.Errorf("partial 403 kill did not fail closed with status & body: %+v", killRes)
	}

	listRes := decodeToolResult(t, responseByID(t, responses, "4"))
	if !listRes.IsError || !strings.Contains(listRes.Content[0].Text, "500") || !strings.Contains(listRes.Content[0].Text, "boom") {
		t.Errorf("500 list did not fail closed with status & body: %+v", listRes)
	}
}

func TestValidationAndUnknownTool(t *testing.T) {
	srv := NewServer(Config{BrokerURL: "http://127.0.0.1:1"}, io.Discard)
	responses := runSession(t, srv, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nonexistent_tool","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"spawn_actor_subagents","arguments":{"subagents":[]}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"message_actor_subagent","arguments":{"actor_id":"../escape","message":"hi"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"kill_actor_subagents","arguments":{"actor_ids":[]}}}`,
	})

	unk := responseByID(t, responses, "1")
	if unk.Error == nil || unk.Error.Code != jsonRPCInvalidParams {
		t.Errorf("unknown tool expected -32602, got %+v", unk.Error)
	}

	emptySpawn := decodeToolResult(t, responseByID(t, responses, "2"))
	if !emptySpawn.IsError {
		t.Errorf("empty subagents should fail with isError=true")
	}

	traversal := decodeToolResult(t, responseByID(t, responses, "3"))
	if !traversal.IsError || !strings.Contains(traversal.Content[0].Text, "invalid actor_id") {
		t.Errorf("path traversal actor_id should fail closed: %+v", traversal)
	}

	emptyKill := decodeToolResult(t, responseByID(t, responses, "4"))
	if !emptyKill.IsError {
		t.Errorf("empty kill actor_ids should fail with isError=true")
	}
}

func TestCustomCATrustBundleTLS(t *testing.T) {
	tlsBroker := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"subagents":[]}`))
	}))
	defer tlsBroker.Close()

	caPath := filepath.Join(t.TempDir(), "trust-bundle.pem")
	certPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: tlsBroker.Certificate().Raw,
	})
	if err := os.WriteFile(caPath, certPEM, 0o644); err != nil {
		t.Fatalf("write CA bundle: %v", err)
	}

	srv := NewServer(Config{
		BrokerURL:  tlsBroker.URL,
		Token:      "tok",
		CACertPath: caPath,
	}, io.Discard)
	responses := runSession(t, srv, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"list_actor_subagents","arguments":{}}}`,
	})
	res := decodeToolResult(t, responseByID(t, responses, "1"))
	if res.IsError || res.Content[0].Text != `{"subagents":[]}` {
		t.Fatalf("TLS call with custom CA failed: %+v", res)
	}
}

func TestConfigFromEnvDefaultsAndOverrides(t *testing.T) {
	t.Setenv("DEMO_SUBAGENT_BROKER_URL", "")
	t.Setenv("DEMO_SUBAGENT_TOKEN", "")
	def := configFromEnv()
	wantURL := "http://demo-subagent-broker.jj-server-system.svc.cluster.local:8095"
	if def.BrokerURL != wantURL {
		t.Errorf("default BrokerURL = %q, want %q", def.BrokerURL, wantURL)
	}
	if def.Token != defaultBrokerToken {
		t.Errorf("default Token = %q, want %q", def.Token, defaultBrokerToken)
	}

	t.Setenv("DEMO_SUBAGENT_BROKER_URL", "http://127.0.0.1:18095")
	t.Setenv("DEMO_SUBAGENT_TOKEN", "custom-tok")
	over := configFromEnv()
	if over.BrokerURL != "http://127.0.0.1:18095" || over.Token != "custom-tok" {
		t.Errorf("override Config = (%q, %q), want (http://127.0.0.1:18095, custom-tok)", over.BrokerURL, over.Token)
	}
}
