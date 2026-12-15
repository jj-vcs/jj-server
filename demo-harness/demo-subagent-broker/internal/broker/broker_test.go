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

package broker_test

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jjserver.io/jjserver/demo-harness/demo-subagent-broker/internal/broker"
	"jjserver.io/jjserver/demo-harness/demo-subagent-broker/internal/substrate"
	substratev1 "jjserver.io/jjserver/demo-harness/demo-subagent-broker/internal/substrate/wireproto"
)

type testAuthHarness struct {
	issuer   string
	ecKey    *ecdsa.PrivateKey
	ecKid    string
	rsaKey   *rsa.PrivateKey
	rsaKid   string
	saTokens map[string]string
	idpSrv   *httptest.Server
	trSrv    *httptest.Server
	verifier *broker.Verifier
}

func newTestAuthHarness(t *testing.T, audience string) *testAuthHarness {
	t.Helper()
	if audience == "" {
		audience = broker.DefaultActorAudience
	}
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa.GenerateKey() failed: %v", err)
	}
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey() failed: %v", err)
	}

	h := &testAuthHarness{
		ecKey:  ecKey,
		ecKid:  "es256-1",
		rsaKey: rsaKey,
		rsaKid: "rs256-1",
		saTokens: map[string]string{
			"sa.seed.tok":     "system:serviceaccount:jj-server-system:seed",
			"sa.unlisted.tok": "system:serviceaccount:default:untrusted",
		},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"issuer":   h.issuer,
			"jwks_uri": h.issuer + "/jwks",
		})
	})
	mux.HandleFunc("GET /jwks", func(w http.ResponseWriter, _ *http.Request) {
		pad := func(b *big.Int) string {
			buf := make([]byte, 32)
			b.FillBytes(buf)
			return base64.RawURLEncoding.EncodeToString(buf)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]string{
				{
					"kty": "EC", "crv": "P-256", "alg": "ES256", "kid": h.ecKid,
					"x": pad(h.ecKey.PublicKey.X), "y": pad(h.ecKey.PublicKey.Y),
				},
				{
					"kty": "RSA", "alg": "RS256", "kid": h.rsaKid,
					"n": base64.RawURLEncoding.EncodeToString(h.rsaKey.PublicKey.N.Bytes()),
					"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(h.rsaKey.PublicKey.E)).Bytes()),
				},
			},
		})
	})
	h.idpSrv = httptest.NewServer(mux)
	h.issuer = h.idpSrv.URL
	t.Cleanup(h.idpSrv.Close)

	h.trSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var trReq struct {
			Spec struct {
				Token     string   `json:"token"`
				Audiences []string `json:"audiences"`
			} `json:"spec"`
		}
		if err := json.NewDecoder(r.Body).Decode(&trReq); err != nil {
			http.Error(w, "bad tokenreview", http.StatusBadRequest)
			return
		}
		user, ok := h.saTokens[trReq.Spec.Token]
		if !ok {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": map[string]any{"authenticated": false, "error": "unknown token"},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": map[string]any{
				"authenticated": true,
				"audiences":     []string{audience},
				"user":          map[string]any{"username": user},
			},
		})
	}))
	t.Cleanup(h.trSrv.Close)

	v, err := broker.NewVerifier(broker.VerifierConfig{
		ActorIssuer:            h.issuer,
		ActorAudience:          audience,
		TokenReviewURL:         h.trSrv.URL + "/apis/authentication.k8s.io/v1/tokenreviews",
		ServiceAccountAudience: audience,
		AllowedServiceAccounts: []string{broker.DefaultAllowedServiceAccount},
	})
	if err != nil {
		t.Fatalf("broker.NewVerifier() failed: %v", err)
	}
	h.verifier = v
	return h
}

func (h *testAuthHarness) signActorJWT(t *testing.T, alg, actorName, actorUID string, aud []string, expOffset time.Duration, extra map[string]any) string {
	t.Helper()
	if actorUID == "" {
		actorUID = "uid-" + actorName
	}
	if aud == nil {
		aud = []string{broker.DefaultActorAudience}
	}
	now := time.Now()
	claims := map[string]any{
		"iss": h.issuer,
		"sub": "actor/jj-server-agents/" + actorName,
		"aud": aud,
		"nbf": now.Add(-time.Minute).Unix(),
		"exp": now.Add(expOffset).Unix(),
		"actor.ate.dev": map[string]any{
			"atespace":  "jj-server-agents",
			"actorName": actorName,
			"actorUID":  actorUID,
		},
	}
	for k, v := range extra {
		claims[k] = v
	}

	kid := h.ecKid
	if alg == "RS256" {
		kid = h.rsaKid
	}
	hdrB, _ := json.Marshal(map[string]string{"alg": alg, "typ": "JWT", "kid": kid})
	payB, _ := json.Marshal(claims)
	signing := base64.RawURLEncoding.EncodeToString(hdrB) + "." + base64.RawURLEncoding.EncodeToString(payB)

	var sig []byte
	switch alg {
	case "ES256":
		sum := sha256.Sum256([]byte(signing))
		r, s, err := ecdsa.Sign(rand.Reader, h.ecKey, sum[:])
		if err != nil {
			t.Fatalf("ecdsa.Sign() failed: %v", err)
		}
		sig = make([]byte, 64)
		r.FillBytes(sig[:32])
		s.FillBytes(sig[32:])
	case "RS256":
		sum := sha256.Sum256([]byte(signing))
		var err error
		sig, err = rsa.SignPKCS1v15(rand.Reader, h.rsaKey, crypto.SHA256, sum[:])
		if err != nil {
			t.Fatalf("rsa.SignPKCS1v15() failed: %v", err)
		}
	case "none":
		sig = []byte("unsigned")
	default:
		t.Fatalf("unsupported test alg %q", alg)
	}
	return signing + "." + base64.RawURLEncoding.EncodeToString(sig)
}

type fakeSubstrate struct {
	mu         sync.Mutex
	actors     map[string]*substratev1.Actor
	policies   map[string][]*substratev1.EgressRule
	events     map[string][]string
	deleted    []string
	createHook func(ctx context.Context, name string) error
	egressHook func(ctx context.Context, name string) error
	resumeHook func(ctx context.Context, name string) error
}

func newFakeSubstrate() *fakeSubstrate {
	return &fakeSubstrate{
		actors:   make(map[string]*substratev1.Actor),
		policies: make(map[string][]*substratev1.EgressRule),
		events:   make(map[string][]string),
	}
}

func (f *fakeSubstrate) CreateActor(ctx context.Context, atespace, name, template string) (*substratev1.Actor, error) {
	if f.createHook != nil {
		if err := f.createHook(ctx, name); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	actor := &substratev1.Actor{
		Metadata: &substratev1.ResourceMetadata{
			Atespace: atespace,
			Name:     name,
			Uid:      "uid-" + name,
		},
		ActorTemplate: &substratev1.ObjectRef{Atespace: atespace, Name: template},
		Status:        &substratev1.ActorStatus{State: substratev1.ActorState_ACTOR_STATE_SUSPENDED},
	}
	f.actors[name] = actor
	f.events[name] = append(f.events[name], "create")
	return actor, nil
}

func (f *fakeSubstrate) Actor(_ context.Context, _, name string) (*substratev1.Actor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.actors[name]
	if !ok {
		return nil, fmt.Errorf("actor %q not found", name)
	}
	return a, nil
}

func (f *fakeSubstrate) ResumeActor(ctx context.Context, _, name string) (*substratev1.Actor, error) {
	if f.resumeHook != nil {
		if err := f.resumeHook(ctx, name); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.actors[name]
	if !ok {
		return nil, fmt.Errorf("actor %q not found", name)
	}
	a.Status = &substratev1.ActorStatus{State: substratev1.ActorState_ACTOR_STATE_RUNNING}
	f.events[name] = append(f.events[name], "resume")
	return a, nil
}

func (f *fakeSubstrate) SuspendActor(_ context.Context, _, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if a, ok := f.actors[name]; ok {
		a.Status = &substratev1.ActorStatus{State: substratev1.ActorState_ACTOR_STATE_SUSPENDED}
	}
	return nil
}

func (f *fakeSubstrate) DeleteActor(_ context.Context, _, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.actors, name)
	f.deleted = append(f.deleted, name)
	f.events[name] = append(f.events[name], "delete")
	return nil
}

func (f *fakeSubstrate) CreateActorEgressPolicy(ctx context.Context, atespace, actorName string, rules []*substratev1.EgressRule) (*substratev1.EgressPolicy, error) {
	if f.egressHook != nil {
		if err := f.egressHook(ctx, actorName); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.policies[actorName] = slices.Clone(rules)
	f.events[actorName] = append(f.events[actorName], "egress")
	return &substratev1.EgressPolicy{
		Metadata: &substratev1.ResourceMetadata{Atespace: atespace, Name: substrate.DefaultPolicyName},
		Rules:    rules,
	}, nil
}

func (f *fakeSubstrate) Close() error { return nil }

func (f *fakeSubstrate) egressRules(actorName string) []*substratev1.EgressRule {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.policies[actorName])
}

func (f *fakeSubstrate) actorEvents(actorName string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.events[actorName])
}

func (f *fakeSubstrate) deletedActors() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.deleted)
}

type fakeRunner struct {
	mu        sync.Mutex
	runs      map[string][]substrate.RunRequest
	statuses  map[string]substrate.TaskStatus
	statusSeq map[string][]substrate.TaskStatus
	cancelled []string
}

func newFakeRunner() *fakeRunner {
	return &fakeRunner{
		runs:      make(map[string][]substrate.RunRequest),
		statuses:  make(map[string]substrate.TaskStatus),
		statusSeq: make(map[string][]substrate.TaskStatus),
	}
}

func (r *fakeRunner) Health(_ context.Context, _, _ string) (substrate.HealthResponse, error) {
	return substrate.HealthResponse{Status: "ok", ClientMode: "jj-lite"}, nil
}

func (r *fakeRunner) StartRun(_ context.Context, _, actorName string, req substrate.RunRequest) (substrate.TaskStatus, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runs[actorName] = append(r.runs[actorName], req)
	now := time.Now().UTC()
	st := substrate.TaskStatus{
		TaskID:    req.TaskID,
		State:     substrate.AgentStateRunning,
		StartedAt: &now,
	}
	if existing, ok := r.statuses[actorName]; ok {
		return existing, nil
	}
	r.statuses[actorName] = st
	return st, nil
}

func (r *fakeRunner) Status(_ context.Context, _, actorName string) (substrate.TaskStatus, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if seq := r.statusSeq[actorName]; len(seq) > 0 {
		st := seq[0]
		if len(seq) > 1 {
			r.statusSeq[actorName] = seq[1:]
		}
		r.statuses[actorName] = st
		return st, nil
	}
	if st, ok := r.statuses[actorName]; ok {
		return st, nil
	}
	return substrate.TaskStatus{State: substrate.AgentStateIdle}, nil
}

func (r *fakeRunner) Cancel(_ context.Context, _, actorName string) (substrate.TaskStatus, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cancelled = append(r.cancelled, actorName)
	st := substrate.TaskStatus{State: substrate.AgentStateCancelled}
	r.statuses[actorName] = st
	return st, nil
}

func (r *fakeRunner) Close() error { return nil }

func (r *fakeRunner) setStatus(actorName string, st substrate.TaskStatus) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.statuses[actorName] = st
}

func (r *fakeRunner) setStatusSequence(actorName string, seq []substrate.TaskStatus) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.statusSeq[actorName] = seq
}

func (r *fakeRunner) runRequests(actorName string) []substrate.RunRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.runs[actorName])
}

func newTestBrokerServer(t *testing.T, auth *testAuthHarness, sub substrate.ControlClient, runner substrate.AgentRunner, modify func(*broker.Config)) (*broker.Server, *httptest.Server) {
	t.Helper()
	cfg := broker.DefaultConfig()
	cfg.Verifier = auth.verifier
	cfg.Substrate = sub
	cfg.AgentRunner = runner
	cfg.GeminiAPIKeyCredentialURI = "secret://jj-server-agents/gemini-api-key"
	cfg.PollInterval = 5 * time.Millisecond
	cfg.ReapInterval = 15 * time.Millisecond
	if modify != nil {
		modify(&cfg)
	}
	srv, err := broker.NewServer(cfg)
	if err != nil {
		t.Fatalf("broker.NewServer() failed: %v", err)
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return srv, ts
}

func doBrokerJSON(t *testing.T, method, url, authHeader string, payload any) (*http.Response, []byte) {
	t.Helper()
	var bodyReader *bytes.Reader
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("json.Marshal(%T) failed: %v", payload, err)
		}
		bodyReader = bytes.NewReader(b)
	} else {
		bodyReader = bytes.NewReader(nil)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, url, bodyReader)
	if err != nil {
		t.Fatalf("http.NewRequestWithContext(%s %s) failed: %v", method, url, err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, url, err)
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp, buf.Bytes()
}

func TestHealthzAndHardMaxDepthValidation(t *testing.T) {
	auth := newTestAuthHarness(t, broker.DefaultActorAudience)

	for _, badDepth := range []int{-1, 3, 5} {
		badCfg := broker.DefaultConfig()
		badCfg.Verifier = auth.verifier
		badCfg.Substrate = newFakeSubstrate()
		badCfg.AgentRunner = newFakeRunner()
		badCfg.MaxDepth = badDepth
		if _, err := broker.NewServer(badCfg); err == nil {
			t.Errorf("broker.NewServer(MaxDepth=%d) = nil error, want error (valid range 0..%d)", badDepth, broker.HardMaxDepth)
		}
	}

	_, ts := newTestBrokerServer(t, auth, newFakeSubstrate(), newFakeRunner(), func(cfg *broker.Config) {
		cfg.MaxDepth = broker.HardMaxDepth
		cfg.MaxChildrenPerParent = 12
		cfg.MaxGlobalActive = 48
	})

	resp, raw := doBrokerJSON(t, http.MethodGet, ts.URL+"/healthz", "", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want 200 (body=%s)", resp.StatusCode, raw)
	}
	var got struct {
		Status               string `json:"status"`
		MaxDepth             int    `json:"max_depth"`
		MaxChildrenPerParent int    `json:"max_children_per_parent"`
		MaxGlobalActive      int    `json:"max_global_active"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal /healthz: %v", err)
	}
	if got.Status != "ok" || got.MaxDepth != broker.HardMaxDepth || got.MaxChildrenPerParent != 12 || got.MaxGlobalActive != 48 {
		t.Errorf("GET /healthz = %+v, want status=ok max_depth=%d max_children=12 max_global=48", got, broker.HardMaxDepth)
	}
}

func TestAuthenticationAndAudienceEnforcement(t *testing.T) {
	auth := newTestAuthHarness(t, broker.DefaultActorAudience)
	_, ts := newTestBrokerServer(t, auth, newFakeSubstrate(), newFakeRunner(), nil)

	validES256 := auth.signActorJWT(t, "ES256", "root-actor", "uid-root", []string{broker.DefaultActorAudience}, time.Hour, nil)
	wrongAudES256 := auth.signActorJWT(t, "ES256", "root-actor", "uid-root", []string{"jj-server"}, time.Hour, nil)
	expiredES256 := auth.signActorJWT(t, "ES256", "root-actor", "uid-root", []string{broker.DefaultActorAudience}, -2*time.Minute, nil)
	rs256Tok := auth.signActorJWT(t, "RS256", "root-actor", "uid-root", []string{broker.DefaultActorAudience}, time.Hour, nil)
	noneAlgTok := auth.signActorJWT(t, "none", "root-actor", "uid-root", []string{broker.DefaultActorAudience}, time.Hour, nil)
	tamperedSub := auth.signActorJWT(t, "ES256", "root-actor", "uid-root", []string{broker.DefaultActorAudience}, time.Hour, map[string]any{"sub": "actor/jj-server-agents/other"})

	tests := []struct {
		name       string
		authHeader string
		wantStatus int
	}{
		{name: "missing_header", authHeader: "", wantStatus: http.StatusUnauthorized},
		{name: "placeholder_token", authHeader: "Bearer placeholder", wantStatus: http.StatusUnauthorized},
		{name: "unreplaced_egress_token", authHeader: "Bearer ate-egress-replace", wantStatus: http.StatusUnauthorized},
		{name: "malformed_jwt", authHeader: "Bearer not-a-jwt", wantStatus: http.StatusUnauthorized},
		{name: "alg_none_rejected", authHeader: "Bearer " + noneAlgTok, wantStatus: http.StatusUnauthorized},
		{name: "rs256_rejected_es256_required", authHeader: "Bearer " + rs256Tok, wantStatus: http.StatusUnauthorized},
		{name: "expired_es256_rejected", authHeader: "Bearer " + expiredES256, wantStatus: http.StatusUnauthorized},
		{name: "tampered_sub_rejected", authHeader: "Bearer " + tamperedSub, wantStatus: http.StatusUnauthorized},
		{name: "wrong_audience_rejected", authHeader: "Bearer " + wrongAudES256, wantStatus: http.StatusForbidden},
		{name: "unlisted_k8s_sa_rejected", authHeader: "Bearer sa.unlisted.tok", wantStatus: http.StatusForbidden},
		{name: "allowlisted_seed_sa_accepted", authHeader: "Bearer sa.seed.tok", wantStatus: http.StatusOK},
		{name: "valid_es256_actor_accepted", authHeader: "Bearer " + validES256, wantStatus: http.StatusOK},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp, raw := doBrokerJSON(t, http.MethodGet, ts.URL+"/v1/subagents", tc.authHeader, nil)
			if resp.StatusCode != tc.wantStatus {
				t.Errorf("GET /v1/subagents (%s) status = %d, want %d (body=%s)", tc.name, resp.StatusCode, tc.wantStatus, raw)
			}
		})
	}
}

func TestDepthLimitsAndLeastPrivilegeEgressPolicy(t *testing.T) {
	t.Run("max_depth_zero_blocks_root_spawn", func(t *testing.T) {
		auth := newTestAuthHarness(t, broker.DefaultActorAudience)
		sub := newFakeSubstrate()
		_, ts := newTestBrokerServer(t, auth, sub, newFakeRunner(), func(cfg *broker.Config) {
			cfg.MaxDepth = 0
		})
		rootTok := auth.signActorJWT(t, "ES256", "root-0", "uid-root-0", nil, time.Hour, nil)
		resp, raw := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+rootTok, broker.SpawnRequest{
			Subagents: []broker.SubagentSpec{{Role: "w1", Prompt: "hello", Repo: "demo", Project: "demo-proj"}},
		})
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("spawn with max_depth=0 status = %d, want 403 (body=%s)", resp.StatusCode, raw)
		}
	})

	t.Run("max_depth_one_leaf_has_zero_broker_egress_and_cannot_spawn", func(t *testing.T) {
		auth := newTestAuthHarness(t, broker.DefaultActorAudience)
		sub := newFakeSubstrate()
		runner := newFakeRunner()
		const credURI = "secret://jj-server-agents/gemini-api-key"
		_, ts := newTestBrokerServer(t, auth, sub, runner, func(cfg *broker.Config) {
			cfg.MaxDepth = 1
			cfg.GeminiAPIKeyCredentialURI = credURI
		})

		rootTok := auth.signActorJWT(t, "ES256", "root-1", "uid-root-1", nil, time.Hour, nil)
		resp, raw := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+rootTok, broker.SpawnRequest{
			Subagents: []broker.SubagentSpec{{Role: "leaf", Prompt: "fix bug", Repo: "demo-repo", Project: "demo-proj"}},
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("root spawn status = %d, want 200 (body=%s)", resp.StatusCode, raw)
		}
		var spawned broker.SpawnResponse
		if err := json.Unmarshal(raw, &spawned); err != nil {
			t.Fatalf("unmarshal spawn response: %v", err)
		}
		childID := spawned.Subagents[0].ActorID

		// Verify EgressPolicy is installed strictly before ResumeActor.
		events := sub.actorEvents(childID)
		if len(events) < 3 || events[0] != "create" || events[1] != "egress" || events[2] != "resume" {
			t.Errorf("actor lifecycle order for %q = %v, want [create egress resume]", childID, events)
		}

		// Verify leaf child has jj-server, jj-meta, direct-gemini HTTPS (with x-goog-api-key), and ZERO broker egress rule!
		rules := sub.egressRules(childID)
		hosts := extractEgressHosts(rules)
		wantHosts := []string{
			broker.DefaultJJServerHost + ":50051",
			broker.DefaultJJMetaHost + ":50053",
			"https://" + broker.DefaultDirectGeminiHost + ":443",
		}
		if !slices.Equal(hosts, wantHosts) {
			t.Errorf("leaf child egress hosts = %v, want %v (must omit broker)", hosts, wantHosts)
		}
		geminiRule := rules[2].GetHttps()
		if geminiRule == nil || len(geminiRule.GetEffects().GetReplaceHeaders()) != 1 {
			t.Fatalf("leaf child direct-gemini rule missing ReplaceHeaders: %+v", rules[2])
		}
		hdr := geminiRule.GetEffects().GetReplaceHeaders()[0]
		if hdr.GetHeader() != "x-goog-api-key" || hdr.GetCredentialUri() != credURI {
			t.Errorf("direct-gemini ReplaceHeaders = (%q, %q), want (%q, %q)", hdr.GetHeader(), hdr.GetCredentialUri(), "x-goog-api-key", credURI)
		}
		runs := runner.runRequests(childID)
		if len(runs) != 1 || runs[0].Env["JJ_SERVER_ACTOR_SUBAGENTS"] != "0" {
			t.Errorf("leaf child JJ_SERVER_ACTOR_SUBAGENTS = %q, want %q", runs[0].Env["JJ_SERVER_ACTOR_SUBAGENTS"], "0")
		}
		if runs[0].Env["AGY_LLM_ROUTE"] != broker.LLMRouteDirectGemini {
			t.Errorf("leaf child AGY_LLM_ROUTE = %q, want %q", runs[0].Env["AGY_LLM_ROUTE"], broker.LLMRouteDirectGemini)
		}
		if runs[0].Env["AGY_MODEL"] != "gemini-4-hydrogen" || runs[0].Env["SUBAGENT_MODEL"] != "gemini-4-hydrogen" {
			t.Errorf("leaf child default models = (%q, %q), want gemini-4-hydrogen", runs[0].Env["AGY_MODEL"], runs[0].Env["SUBAGENT_MODEL"])
		}
		for k := range runs[0].Env {
			if strings.Contains(strings.ToUpper(k), "GATEWAY") {
				t.Errorf("leaf child unexpectedly set gateway env var %q=%q", k, runs[0].Env[k])
			}
		}
		if _, hasBrokerURL := runs[0].Env["DEMO_SUBAGENT_BROKER_URL"]; hasBrokerURL {
			t.Errorf("leaf child unexpectedly set DEMO_SUBAGENT_BROKER_URL=%q", runs[0].Env["DEMO_SUBAGENT_BROKER_URL"])
		}

		// Even if leaf child somehow reaches the broker with its valid ES256 Actor JWT, reject with 403!
		childTok := auth.signActorJWT(t, "ES256", childID, "uid-"+childID, nil, time.Hour, nil)
		resp2, raw2 := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+childTok, broker.SpawnRequest{
			Subagents: []broker.SubagentSpec{{Role: "grandchild", Prompt: "nested", Repo: "demo-repo", Project: "demo-proj"}},
		})
		if resp2.StatusCode != http.StatusForbidden {
			t.Fatalf("leaf child nested spawn status = %d, want 403 (body=%s)", resp2.StatusCode, raw2)
		}
	})

	t.Run("max_depth_two_allows_depth1_broker_egress_and_blocks_depth2_leaf", func(t *testing.T) {
		auth := newTestAuthHarness(t, broker.DefaultActorAudience)
		sub := newFakeSubstrate()
		runner := newFakeRunner()
		_, ts := newTestBrokerServer(t, auth, sub, runner, func(cfg *broker.Config) {
			cfg.MaxDepth = 2
			cfg.LLMRoute = broker.LLMRouteDirectGemini
		})

		rootTok := auth.signActorJWT(t, "ES256", "root-2", "uid-root-2", nil, time.Hour, nil)
		resp, raw := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+rootTok, broker.SpawnRequest{
			Subagents: []broker.SubagentSpec{{Role: "mid", Prompt: "delegate", Repo: "demo-repo", Project: "demo-proj"}},
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("depth-0 spawn status = %d, want 200 (body=%s)", resp.StatusCode, raw)
		}
		var sp1 broker.SpawnResponse
		_ = json.Unmarshal(raw, &sp1)
		midID := sp1.Subagents[0].ActorID

		// Depth-1 child MUST include direct-gemini HTTPS rule + broker rule (aud: jj-server-subagents).
		midRules := sub.egressRules(midID)
		midHosts := extractEgressHosts(midRules)
		wantMidHosts := []string{
			broker.DefaultJJServerHost + ":50051",
			broker.DefaultJJMetaHost + ":50053",
			"https://" + broker.DefaultDirectGeminiHost + ":443",
			broker.DefaultBrokerServiceHost + ":8095",
		}
		if !slices.Equal(midHosts, wantMidHosts) {
			t.Errorf("depth-1 egress hosts = %v, want %v", midHosts, wantMidHosts)
		}
		brokerRule := midRules[len(midRules)-1]
		gotAud := brokerRule.GetHttp().GetEffects().GetReplaceHeaders()[0].GetActorJwt().GetAudiences()
		if !slices.Equal(gotAud, []string{broker.DefaultActorAudience}) {
			t.Errorf("depth-1 broker egress audiences = %v, want [%s]", gotAud, broker.DefaultActorAudience)
		}
		midRuns := runner.runRequests(midID)
		if len(midRuns) != 1 || midRuns[0].Env["JJ_SERVER_ACTOR_SUBAGENTS"] != "1" {
			t.Errorf("depth-1 non-leaf JJ_SERVER_ACTOR_SUBAGENTS = %q, want %q", midRuns[0].Env["JJ_SERVER_ACTOR_SUBAGENTS"], "1")
		}
		wantBrokerURL := fmt.Sprintf("http://%s:%d", broker.DefaultBrokerServiceHost, broker.DefaultBrokerServicePort)
		if midRuns[0].Env["DEMO_SUBAGENT_BROKER_URL"] != wantBrokerURL {
			t.Errorf("depth-1 non-leaf DEMO_SUBAGENT_BROKER_URL = %q, want %q", midRuns[0].Env["DEMO_SUBAGENT_BROKER_URL"], wantBrokerURL)
		}

		// Depth-1 child spawns depth-2 grandchild -> 200.
		midTok := auth.signActorJWT(t, "ES256", midID, "uid-"+midID, nil, time.Hour, nil)
		resp2, raw2 := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+midTok, broker.SpawnRequest{
			Subagents: []broker.SubagentSpec{{Role: "leaf2", Prompt: "work", Repo: "demo-repo", Project: "demo-proj"}},
		})
		if resp2.StatusCode != http.StatusOK {
			t.Fatalf("depth-1 spawn status = %d, want 200 (body=%s)", resp2.StatusCode, raw2)
		}
		var sp2 broker.SpawnResponse
		_ = json.Unmarshal(raw2, &sp2)
		leafID := sp2.Subagents[0].ActorID

		// Depth-2 grandchild MUST have ZERO broker egress rule and JJ_SERVER_ACTOR_SUBAGENTS=0!
		leafHosts := extractEgressHosts(sub.egressRules(leafID))
		for _, h := range leafHosts {
			if strings.Contains(h, broker.DefaultBrokerServiceHost) {
				t.Errorf("depth-2 leaf egress unexpectedly contains broker host %q: %v", h, leafHosts)
			}
		}
		leafRuns := runner.runRequests(leafID)
		if len(leafRuns) != 1 || leafRuns[0].Env["JJ_SERVER_ACTOR_SUBAGENTS"] != "0" {
			t.Errorf("depth-2 leaf JJ_SERVER_ACTOR_SUBAGENTS = %q, want %q", leafRuns[0].Env["JJ_SERVER_ACTOR_SUBAGENTS"], "0")
		}
		if _, hasBrokerURL := leafRuns[0].Env["DEMO_SUBAGENT_BROKER_URL"]; hasBrokerURL {
			t.Errorf("depth-2 leaf unexpectedly set DEMO_SUBAGENT_BROKER_URL=%q", leafRuns[0].Env["DEMO_SUBAGENT_BROKER_URL"])
		}

		// Depth-2 grandchild attempting to spawn depth-3 -> 403!
		leafTok := auth.signActorJWT(t, "ES256", leafID, "uid-"+leafID, nil, time.Hour, nil)
		resp3, raw3 := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+leafTok, broker.SpawnRequest{
			Subagents: []broker.SubagentSpec{{Role: "too-deep", Prompt: "boom", Repo: "demo-repo", Project: "demo-proj"}},
		})
		if resp3.StatusCode != http.StatusForbidden {
			t.Fatalf("depth-2 spawn status = %d, want 403 (body=%s)", resp3.StatusCode, raw3)
		}
	})
}

func TestQuotasPerParentGlobalAndConcurrentRace(t *testing.T) {
	auth := newTestAuthHarness(t, broker.DefaultActorAudience)
	sub := newFakeSubstrate()
	_, ts := newTestBrokerServer(t, auth, sub, newFakeRunner(), func(cfg *broker.Config) {
		cfg.MaxDepth = 1
		cfg.MaxChildrenPerParent = 3
		cfg.MaxGlobalActive = 4
	})

	parentA := auth.signActorJWT(t, "ES256", "parent-a", "uid-parent-a", nil, time.Hour, nil)
	parentB := auth.signActorJWT(t, "ES256", "parent-b", "uid-parent-b", nil, time.Hour, nil)

	// Batch of 4 exceeds MaxChildrenPerParent=3 -> 429 with zero actors created.
	resp, raw := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentA, broker.SpawnRequest{
		Subagents: []broker.SubagentSpec{
			{Role: "a1", Prompt: "p1", Repo: "r", Project: "p"},
			{Role: "a2", Prompt: "p2", Repo: "r", Project: "p"},
			{Role: "a3", Prompt: "p3", Repo: "r", Project: "p"},
			{Role: "a4", Prompt: "p4", Repo: "r", Project: "p"},
		},
	})
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("batch exceeding per-parent cap status = %d, want 429 (body=%s)", resp.StatusCode, raw)
	}

	// Concurrent race: 12 goroutines each requesting 1 child for parentA against MaxChildrenPerParent=3.
	var (
		wg        sync.WaitGroup
		okCount   atomic.Int64
		rateCount atomic.Int64
		badCount  atomic.Int64
	)
	barrier := make(chan struct{})
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-barrier
			payload, _ := json.Marshal(broker.SpawnRequest{
				Subagents: []broker.SubagentSpec{{Role: fmt.Sprintf("racer-%d", idx), Prompt: "work", Repo: "r", Project: "p"}},
			})
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/v1/subagents/spawn", bytes.NewReader(payload))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+parentA)
			httpResp, err := http.DefaultClient.Do(req)
			if err != nil {
				badCount.Add(1)
				return
			}
			_ = httpResp.Body.Close()
			switch httpResp.StatusCode {
			case http.StatusOK:
				okCount.Add(1)
			case http.StatusTooManyRequests:
				rateCount.Add(1)
			default:
				badCount.Add(1)
			}
		}(i)
	}
	close(barrier)
	wg.Wait()

	if badCount.Load() != 0 {
		t.Fatalf("concurrent quota race had %d unexpected status codes", badCount.Load())
	}
	if okCount.Load() != 3 || rateCount.Load() != 9 {
		t.Fatalf("concurrent quota race (ok=%d, 429=%d), want (3, 9)", okCount.Load(), rateCount.Load())
	}

	// Global cap is 4 (parentA holds 3). ParentB requesting 2 must get 429; requesting 1 must succeed.
	resp, raw = doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentB, broker.SpawnRequest{
		Subagents: []broker.SubagentSpec{
			{Role: "b1", Prompt: "p1", Repo: "r", Project: "p"},
			{Role: "b2", Prompt: "p2", Repo: "r", Project: "p"},
		},
	})
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("global cap exceeded status = %d, want 429 (body=%s)", resp.StatusCode, raw)
	}

	resp, raw = doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentB, broker.SpawnRequest{
		Subagents: []broker.SubagentSpec{{Role: "b1", Prompt: "p1", Repo: "r", Project: "p"}},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("parentB within global cap status = %d, want 200 (body=%s)", resp.StatusCode, raw)
	}
	var spB broker.SpawnResponse
	_ = json.Unmarshal(raw, &spB)
	b1ID := spB.Subagents[0].ActorID

	// Deleting b1 frees global slot so parentB can spawn again.
	resp, raw = doBrokerJSON(t, http.MethodDelete, ts.URL+"/v1/subagents/"+b1ID, "Bearer "+parentB, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE /v1/subagents/%s status = %d, want 200 (body=%s)", b1ID, resp.StatusCode, raw)
	}
	resp, raw = doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentB, broker.SpawnRequest{
		Subagents: []broker.SubagentSpec{{Role: "b2", Prompt: "p2", Repo: "r", Project: "p"}},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("parentB spawn after delete status = %d, want 200 (body=%s)", resp.StatusCode, raw)
	}
}

func TestParentOwnershipIsolation(t *testing.T) {
	auth := newTestAuthHarness(t, broker.DefaultActorAudience)
	sub := newFakeSubstrate()
	runner := newFakeRunner()
	_, ts := newTestBrokerServer(t, auth, sub, runner, nil)

	parentA := auth.signActorJWT(t, "ES256", "parent-a", "uid-parent-a", nil, time.Hour, nil)
	parentB := auth.signActorJWT(t, "ES256", "parent-b", "uid-parent-b", nil, time.Hour, nil)

	respA, rawA := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentA, broker.SpawnRequest{
		Subagents: []broker.SubagentSpec{{Role: "only-a", Prompt: "task A", Repo: "r", Project: "p"}},
	})
	if respA.StatusCode != http.StatusOK {
		t.Fatalf("parentA spawn status = %d, want 200", respA.StatusCode)
	}
	var spA broker.SpawnResponse
	_ = json.Unmarshal(rawA, &spA)
	childA := spA.Subagents[0].ActorID

	respB, rawB := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentB, broker.SpawnRequest{
		Subagents: []broker.SubagentSpec{{Role: "only-b", Prompt: "task B", Repo: "r", Project: "p"}},
	})
	if respB.StatusCode != http.StatusOK {
		t.Fatalf("parentB spawn status = %d, want 200", respB.StatusCode)
	}
	var spB broker.SpawnResponse
	_ = json.Unmarshal(rawB, &spB)
	childB := spB.Subagents[0].ActorID

	// GET /v1/subagents must strictly isolate children per parent.
	listRespA, listRawA := doBrokerJSON(t, http.MethodGet, ts.URL+"/v1/subagents", "Bearer "+parentA, nil)
	if listRespA.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/subagents (parentA) status = %d, want 200", listRespA.StatusCode)
	}
	var listA broker.ListResponse
	_ = json.Unmarshal(listRawA, &listA)
	if len(listA.Subagents) != 1 || listA.Subagents[0].ActorID != childA {
		t.Errorf("GET /v1/subagents (parentA) = %+v, want only %q", listA.Subagents, childA)
	}

	// Cross-parent /wait -> 403.
	waitResp, _ := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/wait", "Bearer "+parentB, broker.WaitRequest{
		ActorIDs: []string{childB, childA},
	})
	if waitResp.StatusCode != http.StatusForbidden {
		t.Errorf("cross-parent /wait status = %d, want 403", waitResp.StatusCode)
	}

	// Cross-parent /message -> 403.
	msgResp, _ := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/"+childA+"/message", "Bearer "+parentB, broker.MessageRequest{
		Message: "hijack",
	})
	if msgResp.StatusCode != http.StatusForbidden {
		t.Errorf("cross-parent /message status = %d, want 403", msgResp.StatusCode)
	}

	// Cross-parent DELETE -> 403 and childA remains intact.
	delResp, _ := doBrokerJSON(t, http.MethodDelete, ts.URL+"/v1/subagents/"+childA, "Bearer "+parentB, nil)
	if delResp.StatusCode != http.StatusForbidden {
		t.Errorf("cross-parent DELETE status = %d, want 403", delResp.StatusCode)
	}
	if len(sub.deletedActors()) != 0 {
		t.Errorf("cross-parent DELETE removed actors %v, want none", sub.deletedActors())
	}
}

func TestParallelBatchSpawnWaitMessageAndOutputParsing(t *testing.T) {
	auth := newTestAuthHarness(t, broker.DefaultActorAudience)
	sub := newFakeSubstrate()
	runner := newFakeRunner()

	// Prove batch spawning executes in parallel: a 3-party barrier inside CreateActor
	// only unblocks when all 3 goroutines enter CreateActor concurrently.
	var entered atomic.Int32
	allEntered := make(chan struct{})
	sub.createHook = func(ctx context.Context, _ string) error {
		if entered.Add(1) == 3 {
			close(allEntered)
		}
		select {
		case <-allEntered:
			return nil
		case <-time.After(2 * time.Second):
			return errors.New("parallel spawn barrier timed out (batch was not concurrent)")
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	_, ts := newTestBrokerServer(t, auth, sub, runner, nil)
	parentTok := auth.signActorJWT(t, "ES256", "coord", "uid-coord", nil, time.Hour, nil)

	resp, raw := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentTok, broker.SpawnRequest{
		Subagents: []broker.SubagentSpec{
			{Role: "alpha", Prompt: "edit a.py", Repo: "demo", Project: "proj1", BaseCommit: strings.Repeat("a", 40)},
			{Role: "beta", Prompt: "edit b.py", Repo: "demo", Project: "proj1", BaseCommit: strings.Repeat("a", 40)},
			{Role: "gamma", Prompt: "edit c.py", Repo: "demo", Project: "proj1", BaseCommit: strings.Repeat("a", 40)},
		},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("parallel batch spawn status = %d, want 200 (body=%s)", resp.StatusCode, raw)
	}
	var sp broker.SpawnResponse
	if err := json.Unmarshal(raw, &sp); err != nil {
		t.Fatalf("unmarshal spawn response: %v", err)
	}
	if len(sp.Subagents) != 3 {
		t.Fatalf("len(spawned) = %d, want 3", len(sp.Subagents))
	}

	idA, idB, idC := sp.Subagents[0].ActorID, sp.Subagents[1].ActorID, sp.Subagents[2].ActorID

	// Verify runner command executes jj-vfs run + agy --output-format json + jj-lite commit,
	// and repo ends with actorID (matching jj-server strict actor-repo ACL).
	runA := runner.runRequests(idA)
	if len(runA) != 1 {
		t.Fatalf("runRequests(%q) count = %d, want 1", idA, len(runA))
	}
	cmdStr := strings.Join(runA[0].Commands, " ")
	for _, wantSubstr := range []string{"jj-vfs", "agy", "--output-format json", "--dangerously-skip-permissions", "jj-lite commit"} {
		if !strings.Contains(cmdStr, wantSubstr) {
			t.Errorf("child command missing %q: %s", wantSubstr, cmdStr)
		}
	}
	if !strings.HasSuffix(runA[0].Env["JJ_SERVER_REPO"], idA) {
		t.Errorf("JJ_SERVER_REPO = %q, want suffix %q for jj-server ACL", runA[0].Env["JJ_SERVER_REPO"], idA)
	}
	if runA[0].Env["JJ_SERVER_BASE"] != strings.Repeat("a", 40) {
		t.Errorf("JJ_SERVER_BASE = %q, want %q", runA[0].Env["JJ_SERVER_BASE"], strings.Repeat("a", 40))
	}

	// Complete alpha immediately; keep beta/gamma running -> wait_all=false must return early.
	now := time.Now().UTC()
	earlier := now.Add(-120 * time.Millisecond)
	commitA := strings.Repeat("1", 40)
	commitB := strings.Repeat("2", 40)
	commitC := strings.Repeat("3", 40)
	runner.setStatus(idA, substrate.TaskStatus{
		State:      substrate.AgentStateCompleted,
		ExitCode:   0,
		StartedAt:  &earlier,
		FinishedAt: &now,
		Output:     fmt.Sprintf(`{"event":"subagent_done","conversation_id":"conv-a1","summary":"edited a.py","commit_id":"%s","conflicted_paths":[]}`, commitA),
	})

	waitAny := false
	wResp1, wRaw1 := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/wait", "Bearer "+parentTok, broker.WaitRequest{
		ActorIDs:   []string{idA, idB, idC},
		TimeoutSec: 5,
		WaitAll:    &waitAny,
	})
	if wResp1.StatusCode != http.StatusOK {
		t.Fatalf("POST /wait (wait_all=false) status = %d, want 200 (body=%s)", wResp1.StatusCode, wRaw1)
	}
	var wr1 broker.WaitResponse
	_ = json.Unmarshal(wRaw1, &wr1)
	if wr1.Results[0].State != broker.StateCompleted || wr1.Results[1].State != broker.StateRunning {
		t.Errorf("wait_all=false states = (%s, %s), want (COMPLETED, RUNNING)", wr1.Results[0].State, wr1.Results[1].State)
	}

	// Finish beta (with wc_commit_id + conflicted_paths) and gamma (with raw agy JSON).
	runner.setStatusSequence(idB, []substrate.TaskStatus{
		{State: substrate.AgentStateRunning},
		{
			State:      substrate.AgentStateCompleted,
			ExitCode:   0,
			StartedAt:  &earlier,
			FinishedAt: &now,
			Output:     fmt.Sprintf(`{"event":"subagent_done","conversation_id":"conv-b1","summary":"merged with conflict","wc_commit_id":"%s","conflicted_paths":["pkg/conflict.go"]}`, commitB),
		},
	})
	runner.setStatus(idC, substrate.TaskStatus{
		State:      substrate.AgentStateCompleted,
		ExitCode:   0,
		StartedAt:  &earlier,
		FinishedAt: &now,
		Output:     fmt.Sprintf(`{"conversation_id":"conv-c1","status":"SUCCESS","response":"edited c.py","wc_commit_id":"%s"}`, commitC),
	})

	wResp2, wRaw2 := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/wait", "Bearer "+parentTok, broker.WaitRequest{
		ActorIDs:   []string{idA, idB, idC},
		TimeoutSec: 5,
	})
	if wResp2.StatusCode != http.StatusOK {
		t.Fatalf("POST /wait (wait_all=true) status = %d, want 200 (body=%s)", wResp2.StatusCode, wRaw2)
	}
	var wr2 broker.WaitResponse
	_ = json.Unmarshal(wRaw2, &wr2)
	if len(wr2.Results) != 3 {
		t.Fatalf("len(wait results) = %d, want 3", len(wr2.Results))
	}
	if wr2.Results[0].ConversationID != "conv-a1" || wr2.Results[0].CommitID != commitA || wr2.Results[0].Summary != "edited a.py" {
		t.Errorf("alpha wait result = %+v", wr2.Results[0])
	}
	if wr2.Results[1].CommitID != commitB || !slices.Equal(wr2.Results[1].ConflictedPaths, []string{"pkg/conflict.go"}) {
		t.Errorf("beta wait result = %+v, want commit=%s conflicts=[pkg/conflict.go]", wr2.Results[1], commitB)
	}
	if wr2.Results[2].ConversationID != "conv-c1" || wr2.Results[2].CommitID != commitC || wr2.Results[2].Summary != "edited c.py" {
		t.Errorf("gamma wait result = %+v", wr2.Results[2])
	}

	// Follow-up POST /v1/subagents/{actor_id}/message resumes conversation conv-a1 without resetting JJ_SERVER_BASE.
	commitA2 := strings.Repeat("4", 40)
	runner.setStatus(idA, substrate.TaskStatus{
		State:      substrate.AgentStateCompleted,
		ExitCode:   0,
		StartedAt:  &earlier,
		FinishedAt: &now,
		Output:     fmt.Sprintf(`{"event":"subagent_done","conversation_id":"conv-a1","summary":"added unit test","commit_id":"%s","conflicted_paths":[]}`, commitA2),
	})
	mResp, mRaw := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/"+idA+"/message", "Bearer "+parentTok, broker.MessageRequest{
		Message:    "Add unit tests for a.py",
		TimeoutSec: 5,
	})
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /message status = %d, want 200 (body=%s)", mResp.StatusCode, mRaw)
	}
	var mRes broker.SubagentResult
	_ = json.Unmarshal(mRaw, &mRes)
	if mRes.ConversationID != "conv-a1" || mRes.CommitID != commitA2 || mRes.Summary != "added unit test" || mRes.State != broker.StateCompleted {
		t.Errorf("POST /message result = %+v, want conv-a1 commit=%s", mRes, commitA2)
	}
	runsAfterMsg := runner.runRequests(idA)
	if len(runsAfterMsg) != 2 {
		t.Fatalf("runRequests(%q) after /message = %d, want 2", idA, len(runsAfterMsg))
	}
	if runsAfterMsg[1].Env["SUBAGENT_CONVERSATION_ID"] != "conv-a1" {
		t.Errorf("follow-up SUBAGENT_CONVERSATION_ID = %q, want %q", runsAfterMsg[1].Env["SUBAGENT_CONVERSATION_ID"], "conv-a1")
	}
	if _, hasBase := runsAfterMsg[1].Env["JJ_SERVER_BASE"]; hasBase {
		t.Errorf("follow-up turn unexpectedly set JJ_SERVER_BASE=%q", runsAfterMsg[1].Env["JJ_SERVER_BASE"])
	}
}

func TestPartialSpawnFailureRollsBackActorAndQuota(t *testing.T) {
	auth := newTestAuthHarness(t, broker.DefaultActorAudience)
	sub := newFakeSubstrate()
	var failOnce atomic.Bool
	sub.egressHook = func(_ context.Context, _ string) error {
		if failOnce.CompareAndSwap(false, true) {
			return errors.New("injected egress policy error")
		}
		return nil
	}

	_, ts := newTestBrokerServer(t, auth, sub, newFakeRunner(), func(cfg *broker.Config) {
		cfg.MaxChildrenPerParent = 2
	})
	parentTok := auth.signActorJWT(t, "ES256", "p1", "uid-p1", nil, time.Hour, nil)

	resp, raw := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentTok, broker.SpawnRequest{
		Subagents: []broker.SubagentSpec{
			{Role: "first", Prompt: "task 1", Repo: "r", Project: "p"},
			{Role: "second", Prompt: "task 2", Repo: "r", Project: "p"},
		},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("partial-failure spawn status = %d, want 200 (body=%s)", resp.StatusCode, raw)
	}
	var sp broker.SpawnResponse
	_ = json.Unmarshal(raw, &sp)
	var failedCount, runningCount int
	for _, s := range sp.Subagents {
		switch s.State {
		case broker.StateFailed:
			failedCount++
		case broker.StateRunning:
			runningCount++
		}
	}
	if failedCount != 1 || runningCount != 1 {
		t.Fatalf("partial-failure states = (failed=%d, running=%d), want (1, 1)", failedCount, runningCount)
	}
	if len(sub.deletedActors()) != 1 {
		t.Errorf("deleted rollback actors = %v, want 1 deleted actor", sub.deletedActors())
	}

	// Freed quota slot allows spawning 1 replacement child (cap=2, active=1).
	resp2, raw2 := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentTok, broker.SpawnRequest{
		Subagents: []broker.SubagentSpec{{Role: "replacement", Prompt: "task 3", Repo: "r", Project: "p"}},
	})
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("replacement spawn after rollback status = %d, want 200 (body=%s)", resp2.StatusCode, raw2)
	}
}

func TestBackgroundTTLReaperDeletesExpiredChildren(t *testing.T) {
	auth := newTestAuthHarness(t, broker.DefaultActorAudience)
	sub := newFakeSubstrate()
	runner := newFakeRunner()

	var clockMu sync.Mutex
	curTime := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curTime
	}

	srv, ts := newTestBrokerServer(t, auth, sub, runner, func(cfg *broker.Config) {
		cfg.ChildTTL = 10 * time.Minute
		cfg.ReapInterval = 10 * time.Millisecond
		cfg.MaxChildrenPerParent = 1
		cfg.Now = nowFn
	})

	reaperCtx, cancelReaper := context.WithCancel(t.Context())
	reaperDone := srv.StartReaper(reaperCtx)
	t.Cleanup(func() {
		cancelReaper()
		<-reaperDone
	})

	parentTok := auth.signActorJWT(t, "ES256", "reap-parent", "uid-reap-parent", nil, time.Hour, nil)
	resp, raw := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentTok, broker.SpawnRequest{
		Subagents: []broker.SubagentSpec{{Role: "ephemeral", Prompt: "do work", Repo: "r", Project: "p"}},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("spawn status = %d, want 200 (body=%s)", resp.StatusCode, raw)
	}
	var sp broker.SpawnResponse
	_ = json.Unmarshal(raw, &sp)
	childID := sp.Subagents[0].ActorID

	// Before TTL expires, reaper must NOT delete the child.
	time.Sleep(35 * time.Millisecond)
	if del := sub.deletedActors(); len(del) != 0 {
		t.Fatalf("reaper prematurely deleted active child: %v", del)
	}

	// Advance fake clock past ChildTTL; background reaper must delete the expired child via Substrate DeleteActor.
	clockMu.Lock()
	curTime = curTime.Add(11 * time.Minute)
	clockMu.Unlock()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if slices.Contains(sub.deletedActors(), childID) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !slices.Contains(sub.deletedActors(), childID) {
		t.Fatalf("background reaper did not delete expired child %q (deleted=%v)", childID, sub.deletedActors())
	}

	// Active list is now empty and quota slot (cap=1) is freed for a fresh spawn!
	listResp, listRaw := doBrokerJSON(t, http.MethodGet, ts.URL+"/v1/subagents", "Bearer "+parentTok, nil)
	var list broker.ListResponse
	_ = json.Unmarshal(listRaw, &list)
	if listResp.StatusCode != http.StatusOK || len(list.Subagents) != 0 {
		t.Errorf("GET /v1/subagents after reap = (status=%d, len=%d), want (200, 0)", listResp.StatusCode, len(list.Subagents))
	}

	resp2, raw2 := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentTok, broker.SpawnRequest{
		Subagents: []broker.SubagentSpec{{Role: "fresh", Prompt: "after reap", Repo: "r", Project: "p"}},
	})
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("spawn after TTL reap status = %d, want 200 (body=%s)", resp2.StatusCode, raw2)
	}
}

func extractEgressHosts(rules []*substratev1.EgressRule) []string {
	var out []string
	for _, r := range rules {
		if h := r.GetHttp(); h != nil {
			for _, host := range h.GetHostnames() {
				for _, port := range h.GetPorts().GetNumbers() {
					out = append(out, fmt.Sprintf("%s:%d", host, port))
				}
			}
		}
		if hs := r.GetHttps(); hs != nil {
			for _, host := range hs.GetHostnames() {
				for _, port := range hs.GetPorts().GetNumbers() {
					out = append(out, fmt.Sprintf("https://%s:%d", host, port))
				}
			}
		}
	}
	return out
}

func TestChildRunnerScriptEndToEndWithStubBinaries(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available in PATH")
	}

	auth := newTestAuthHarness(t, broker.DefaultActorAudience)
	sub := newFakeSubstrate()
	runner := newFakeRunner()
	_, ts := newTestBrokerServer(t, auth, sub, runner, nil)

	parentTok := auth.signActorJWT(t, "ES256", "script-parent", "uid-script-parent", nil, time.Hour, nil)
	tmpDir := t.TempDir()
	binDir := filepath.Join(tmpDir, "bin")
	wsDir := filepath.Join(tmpDir, "workspace")
	pwnFile := filepath.Join(tmpDir, "pwned")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(wsDir, 0o755); err != nil {
		t.Fatal(err)
	}

	commitHex := strings.Repeat("c", 40)
	wcHex := strings.Repeat("d", 40)

	// Stub jj-vfs: strips everything up to "--" and executes the inner command.
	jjVFSStub := fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
while [[ "$#" -gt 0 ]]; do
  if [[ "$1" == "--" ]]; then
    shift
    break
  fi
  shift
done
mkdir -p %q
# Execute inner command with /workspace mapped to tmpDir/workspace via a sed rewrite for host test.
if [[ "$1" == "bash" && "$2" == "-c" ]]; then
  script="${3//\/workspace/%s}"
  exec bash -c "$script"
fi
exec "$@"
`, wsDir, wsDir)
	agyStub := `#!/usr/bin/env bash
set -euo pipefail
# Record received argv so the test proves prompt was passed verbatim without shell expansion.
printf '%s\n' "$@" > "${STUB_ARGV_FILE}"
printf '{"conversation_id":"conv-real-1","status":"SUCCESS","response":"fixed conflict cleanly"}\n'
`
	jjLiteStub := fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
case "${1:-}" in
  commit)
    printf 'Working copy now at: abc123\nNew conflicts appeared in 1 path(s):\n  src/merge.go\n'
    ;;
  log)
    if [[ "${3:-}" == "@-" ]]; then
      printf '%s\n'
    else
      printf '%s\n'
    fi
    ;;
  status)
    printf 'C src/merge.go\n'
    ;;
esac
`, commitHex, wcHex)

	for name, content := range map[string]string{
		"jj-vfs":  jjVFSStub,
		"agy":     agyStub,
		"jj-lite": jjLiteStub,
	} {
		p := filepath.Join(binDir, name)
		if err := os.WriteFile(p, []byte(content), 0o755); err != nil {
			t.Fatalf("write stub %s: %v", name, err)
		}
	}

	hostilePrompt := fmt.Sprintf(`Resolve 'quotes' "doubles" $(touch %s) `+"`touch %s`", pwnFile, pwnFile)
	resp, raw := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentTok, broker.SpawnRequest{
		Subagents: []broker.SubagentSpec{{
			Role:       "conflict-fixer",
			Prompt:     hostilePrompt,
			Repo:       "demo",
			Project:    "proj",
			BaseCommit: strings.Repeat("a", 40),
			Model:      "gemini-4-hydrogen",
		}},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("spawn status = %d, want 200 (body=%s)", resp.StatusCode, raw)
	}
	var sp broker.SpawnResponse
	_ = json.Unmarshal(raw, &sp)
	childID := sp.Subagents[0].ActorID

	req := runner.runRequests(childID)[0]
	argvFile := filepath.Join(tmpDir, "agy_argv.txt")
	cmd := exec.CommandContext(t.Context(), req.Commands[0], req.Commands[1:]...)
	cmd.Env = append(os.Environ(),
		"PATH="+binDir+":"+os.Getenv("PATH"),
		"TMPDIR="+tmpDir,
		"STUB_ARGV_FILE="+argvFile,
	)
	for k, v := range req.Env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	outBytes, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("executing child runner script failed: %v\noutput:\n%s", err, outBytes)
	}

	// Prove zero shell injection occurred.
	if _, statErr := os.Stat(pwnFile); statErr == nil {
		t.Fatalf("shell injection occurred: %s was created", pwnFile)
	}
	argvRaw, err := os.ReadFile(argvFile)
	if err != nil {
		t.Fatalf("read captured agy argv: %v", err)
	}
	if !strings.Contains(string(argvRaw), hostilePrompt) {
		t.Errorf("agy argv did not preserve verbatim prompt:\ngot:\n%s\nwant substring:\n%s", argvRaw, hostilePrompt)
	}

	// Feed actual script output back through /wait to verify end-to-end JSON parsing.
	runner.setStatus(childID, substrate.TaskStatus{
		State:    substrate.AgentStateCompleted,
		ExitCode: 0,
		Output:   string(outBytes),
	})
	wResp, wRaw := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/wait", "Bearer "+parentTok, broker.WaitRequest{
		ActorIDs:   []string{childID},
		TimeoutSec: 5,
	})
	if wResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /wait status = %d, want 200 (body=%s)", wResp.StatusCode, wRaw)
	}
	var wr broker.WaitResponse
	_ = json.Unmarshal(wRaw, &wr)
	got := wr.Results[0]
	if got.ConversationID != "conv-real-1" || got.Summary != "fixed conflict cleanly" ||
		got.CommitID != commitHex || !slices.Equal(got.ConflictedPaths, []string{"src/merge.go"}) {
		t.Errorf("parsed script wait result = %+v, want conv-real-1 commit=%s conflicts=[src/merge.go]", got, commitHex)
	}
}

func TestMemoryMBTemplateCeilingEnforcement(t *testing.T) {
	if broker.DefaultTemplateMemoryMB != 1536 {
		t.Fatalf("DefaultTemplateMemoryMB = %d, want 1536", broker.DefaultTemplateMemoryMB)
	}
	auth := newTestAuthHarness(t, broker.DefaultActorAudience)
	sub := newFakeSubstrate()
	_, ts := newTestBrokerServer(t, auth, sub, newFakeRunner(), nil)
	parentTok := auth.signActorJWT(t, "ES256", "mem-parent", "uid-mem-parent", nil, time.Hour, nil)

	tests := []struct {
		name       string
		memoryMB   int
		wantStatus int
	}{
		{name: "omitted_zero_allowed", memoryMB: 0, wantStatus: http.StatusOK},
		{name: "within_ceiling_allowed", memoryMB: 1024, wantStatus: http.StatusOK},
		{name: "exact_ceiling_allowed", memoryMB: 1536, wantStatus: http.StatusOK},
		{name: "exceeds_template_ceiling_rejected", memoryMB: 1537, wantStatus: http.StatusBadRequest},
		{name: "negative_rejected", memoryMB: -1, wantStatus: http.StatusBadRequest},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp, raw := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentTok, broker.SpawnRequest{
				Subagents: []broker.SubagentSpec{{
					Role:     tc.name,
					Prompt:   "check memory",
					Repo:     "demo",
					Project:  "proj",
					MemoryMB: tc.memoryMB,
				}},
			})
			if resp.StatusCode != tc.wantStatus {
				t.Errorf("spawn(memory_mb=%d) status = %d, want %d (body=%s)", tc.memoryMB, resp.StatusCode, tc.wantStatus, raw)
			}
		})
	}
}

func TestChildRunnerScriptSkipsCommitOnlyOnExactCleanStatusLine(t *testing.T) {
	auth := newTestAuthHarness(t, broker.DefaultActorAudience)
	sub := newFakeSubstrate()
	runner := newFakeRunner()
	_, ts := newTestBrokerServer(t, auth, sub, runner, nil)
	parentTok := auth.signActorJWT(t, "ES256", "clean-parent", "uid-clean-parent", nil, time.Hour, nil)

	resp, raw := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentTok, broker.SpawnRequest{
		Subagents: []broker.SubagentSpec{{
			Role:    "clean-check",
			Prompt:  "verify status check",
			Repo:    "demo",
			Project: "proj",
		}},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /spawn status = %d, want 200 (body=%s)", resp.StatusCode, raw)
	}
	var sr broker.SpawnResponse
	_ = json.Unmarshal(raw, &sr)
	if len(sr.Subagents) != 1 || sr.Subagents[0].ActorID == "" {
		t.Fatalf("unexpected spawn response: %s", raw)
	}
	actorID := sr.Subagents[0].ActorID
	deadline := time.Now().Add(3 * time.Second)
	var cmd string
	for time.Now().Before(deadline) {
		runner.mu.Lock()
		if reqs := runner.runs[actorID]; len(reqs) > 0 {
			cmd = strings.Join(reqs[0].Commands, "\n")
		}
		runner.mu.Unlock()
		if cmd != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !strings.Contains(cmd, `grep -Fxq "The working copy has no changes."`) {
		t.Errorf("child runner command missing exact full-line clean-status guard; got:\n%s", cmd)
	}
}

func TestSpawnFailsClosedWithoutValidGeminiAPIKeyCredentialURI(t *testing.T) {
	if err := broker.ValidateCredentialURI("secret://jj-server/gemini-api-key"); err != nil {
		t.Fatalf("ValidateCredentialURI(valid) = %v, want nil", err)
	}
	invalidURIs := []struct {
		name string
		uri  string
	}{
		{name: "empty", uri: ""},
		{name: "whitespace", uri: "   "},
		{name: "raw_aiza_key", uri: "AIzaSyRawAPIKeyShouldFail123"},
		{name: "plain_string", uri: "jj-server/gemini-api-key"},
		{name: "missing_target", uri: "secret://"},
	}

	for _, tc := range invalidURIs {
		t.Run(tc.name, func(t *testing.T) {
			if err := broker.ValidateCredentialURI(tc.uri); err == nil {
				t.Errorf("ValidateCredentialURI(%q) = nil, want error", tc.uri)
			}

			auth := newTestAuthHarness(t, broker.DefaultActorAudience)
			sub := newFakeSubstrate()
			runner := newFakeRunner()
			srv, ts := newTestBrokerServer(t, auth, sub, runner, func(cfg *broker.Config) {
				cfg.GeminiAPIKeyCredentialURI = tc.uri
			})

			if _, err := srv.BuildChildEgressRules(1); err == nil {
				t.Fatalf("BuildChildEgressRules() with uri=%q = nil error, want error", tc.uri)
			}

			parentTok := auth.signActorJWT(t, "ES256", "no-cred-parent", "uid-no-cred", nil, time.Hour, nil)
			resp, raw := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentTok, broker.SpawnRequest{
				Subagents: []broker.SubagentSpec{{
					Role:    "worker",
					Prompt:  "do work",
					Repo:    "demo",
					Project: "proj",
				}},
			})
			if resp.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("spawn with uri=%q status = %d, want 503 (body=%s)", tc.uri, resp.StatusCode, raw)
			}
			sub.mu.Lock()
			createdCount := len(sub.actors)
			sub.mu.Unlock()
			if createdCount != 0 {
				t.Fatalf("spawn with uri=%q created %d actors, want 0", tc.uri, createdCount)
			}
		})
	}
}

func TestBuildChildEgressRulesUsesConfiguredDirectGeminiHostPort(t *testing.T) {
	auth := newTestAuthHarness(t, broker.DefaultActorAudience)
	srv, _ := newTestBrokerServer(t, auth, newFakeSubstrate(), newFakeRunner(), func(cfg *broker.Config) {
		cfg.DirectGeminiHost = "gemini-proxy.internal"
		cfg.DirectGeminiPort = 8443
		cfg.GeminiAPIKeyCredentialURI = "secret://jj-server/gemini-api-key"
	})

	rules, err := srv.BuildChildEgressRules(1)
	if err != nil {
		t.Fatalf("BuildChildEgressRules() unexpected error: %v", err)
	}
	hosts := extractEgressHosts(rules)
	want := []string{
		broker.DefaultJJServerHost + ":50051",
		broker.DefaultJJMetaHost + ":50053",
		"https://gemini-proxy.internal:8443",
	}
	if !slices.Equal(hosts, want) {
		t.Fatalf("BuildChildEgressRules() hosts = %v, want %v", hosts, want)
	}
}

func TestSpawnDefaultModelAndProModelRejection(t *testing.T) {
	auth := newTestAuthHarness(t, broker.DefaultActorAudience)

	// NewServer rejects removed gateway route and pro default models.
	badRouteCfg := broker.DefaultConfig()
	badRouteCfg.Verifier = auth.verifier
	badRouteCfg.Substrate = newFakeSubstrate()
	badRouteCfg.AgentRunner = newFakeRunner()
	badRouteCfg.LLMRoute = "gateway"
	if _, err := broker.NewServer(badRouteCfg); err == nil {
		t.Error("NewServer(LLMRoute=gateway) = nil error, want error")
	}

	badModelCfg := broker.DefaultConfig()
	badModelCfg.Verifier = auth.verifier
	badModelCfg.Substrate = newFakeSubstrate()
	badModelCfg.AgentRunner = newFakeRunner()
	badModelCfg.DefaultModel = "gemini-2.5-pro"
	if _, err := broker.NewServer(badModelCfg); err == nil {
		t.Error("NewServer(DefaultModel=gemini-2.5-pro) = nil error, want error")
	}

	sub := newFakeSubstrate()
	runner := newFakeRunner()
	_, ts := newTestBrokerServer(t, auth, sub, runner, nil)
	parentTok := auth.signActorJWT(t, "ES256", "model-parent", "uid-model-parent", nil, time.Hour, nil)

	// Disallowed pro-tier models must be rejected with HTTP 400 and create zero actors.
	for _, model := range []string{"pro", "  PRO  ", "gemini-2.5-pro", "GEMINI-3-PRO", "gemini-2.5-pro-preview", "pro-experimental", "Pro-Latest"} {
		if !broker.IsProModel(model) {
			t.Errorf("IsProModel(%q) = false, want true", model)
		}
		t.Run("reject_"+strings.TrimSpace(model), func(t *testing.T) {
			resp, raw := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentTok, broker.SpawnRequest{
				Subagents: []broker.SubagentSpec{{
					Role:    "worker",
					Prompt:  "do work",
					Repo:    "demo",
					Project: "proj",
					Model:   model,
				}},
			})
			if resp.StatusCode != http.StatusBadRequest {
				t.Errorf("spawn(model=%q) status = %d, want 400 (body=%s)", model, resp.StatusCode, raw)
			}
		})
	}
	sub.mu.Lock()
	createdAfterRejects := len(sub.actors)
	sub.mu.Unlock()
	if createdAfterRejects != 0 {
		t.Fatalf("rejected pro models created %d actors, want 0", createdAfterRejects)
	}

	// Default model when omitted must be gemini-4-hydrogen.
	resp, raw := doBrokerJSON(t, http.MethodPost, ts.URL+"/v1/subagents/spawn", "Bearer "+parentTok, broker.SpawnRequest{
		Subagents: []broker.SubagentSpec{{
			Role:    "hydrogen-worker",
			Prompt:  "do work",
			Repo:    "demo",
			Project: "proj",
		}},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("default model spawn status = %d, want 200 (body=%s)", resp.StatusCode, raw)
	}
	var sp broker.SpawnResponse
	_ = json.Unmarshal(raw, &sp)
	runs := runner.runRequests(sp.Subagents[0].ActorID)
	if len(runs) != 1 || runs[0].Env["AGY_MODEL"] != "gemini-4-hydrogen" || runs[0].Env["SUBAGENT_MODEL"] != "gemini-4-hydrogen" {
		t.Fatalf("default spawn models = %+v, want gemini-4-hydrogen", runs)
	}
}
