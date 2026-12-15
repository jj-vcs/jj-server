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

// Package broker implements the zero-trust demo-harness Actor subagent broker
// (demo and benchmark test harness; not core jj-server). It verifies Substrate
// ES256 Actor JWTs (and optional allowlisted Kubernetes ServiceAccount tokens),
// enforces anti-fork-bomb depth and concurrency quotas, builds least-privilege
// child EgressPolicies, and orchestrates child Actors via Substrate gRPC and
// atenet-router demo-agentd.
package broker

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"jjserver.io/jjserver/demo-harness/demo-subagent-broker/internal/substrate"
	substratev1 "jjserver.io/jjserver/demo-harness/demo-subagent-broker/internal/substrate/wireproto"
)

const (
	// HardMaxDepth is the absolute upper bound on recursive subagent nesting depth.
	HardMaxDepth = 2

	DefaultMaxDepth              = 1
	DefaultMaxChildrenPerParent  = 16
	DefaultMaxGlobalActive       = 64
	DefaultChildTTLSeconds       = 1800
	DefaultTemplateMemoryMB      = 1536
	DefaultTimeoutSec            = 300
	DefaultReapInterval          = 30 * time.Second
	DefaultPollInterval          = 250 * time.Millisecond
	DefaultAgentTemplate         = "demo-agent-agy"
	DefaultBrokerServiceHost     = "demo-subagent-broker.jj-server-system.svc.cluster.local"
	DefaultBrokerServicePort     = 8095
	DefaultAllowedServiceAccount = "jj-server-system/seed"
	DefaultJJServerHost          = "jj-server.jj-server-system.svc.cluster.local"
	DefaultJJServerPort          = 50051
	DefaultJJMetaHost            = "jj-meta.jj-server-system.svc.cluster.local"
	DefaultJJMetaPort            = 50053
	DefaultDirectGeminiHost      = "generativelanguage.googleapis.com"
	DefaultDirectGeminiPort      = 443
	DefaultModel                 = "gemini-4-hydrogen"

	// LLMRouteDirectGemini routes child LLM traffic directly to generativelanguage.googleapis.com:443.
	LLMRouteDirectGemini = "direct-gemini"

	StateSpawning  = "SPAWNING"
	StateRunning   = "RUNNING"
	StateCompleted = "COMPLETED"
	StateFailed    = "FAILED"
	StateCancelled = "CANCELLED"

	maxRequestBodyBytes = 4 << 20 // 4 MiB
)

var hexCommitRE = regexp.MustCompile(`\b([0-9a-f]{40}|[0-9a-f]{64})\b`)

// Config configures the subagent broker Server.
type Config struct {
	Atespace                  string
	AgentTemplate             string
	BrokerServiceHost         string
	BrokerServicePort         int32
	BrokerAudience            string
	JJServerAudience          string
	JJServerHost              string
	JJServerPort              int32
	JJMetaHost                string
	JJMetaPort                int32
	DirectGeminiHost          string
	DirectGeminiPort          int
	LLMRoute                  string
	GeminiAPIKeyCredentialURI string
	DefaultProject            string
	DefaultModel              string

	MaxDepth             int
	MaxChildrenPerParent int
	MaxGlobalActive      int
	TemplateMemoryMB     int
	ChildTTL             time.Duration
	ReapInterval         time.Duration
	PollInterval         time.Duration

	Verifier    *Verifier
	Substrate   substrate.ControlClient
	AgentRunner substrate.AgentRunner
	Logger      *slog.Logger
	Now         func() time.Time
}

// DefaultConfig returns a Config populated with production defaults.
func DefaultConfig() Config {
	return Config{
		Atespace:             substrate.DefaultAtespace,
		AgentTemplate:        DefaultAgentTemplate,
		BrokerServiceHost:    DefaultBrokerServiceHost,
		BrokerServicePort:    DefaultBrokerServicePort,
		BrokerAudience:       DefaultActorAudience,
		JJServerAudience:     substrate.DefaultJJServerAudience,
		JJServerHost:         DefaultJJServerHost,
		JJServerPort:         DefaultJJServerPort,
		JJMetaHost:           DefaultJJMetaHost,
		JJMetaPort:           DefaultJJMetaPort,
		DirectGeminiHost:     DefaultDirectGeminiHost,
		DirectGeminiPort:     DefaultDirectGeminiPort,
		LLMRoute:             LLMRouteDirectGemini,
		DefaultModel:         DefaultModel,
		MaxDepth:             DefaultMaxDepth,
		MaxChildrenPerParent: DefaultMaxChildrenPerParent,
		MaxGlobalActive:      DefaultMaxGlobalActive,
		TemplateMemoryMB:     DefaultTemplateMemoryMB,
		ChildTTL:             DefaultChildTTLSeconds * time.Second,
		ReapInterval:         DefaultReapInterval,
		PollInterval:         DefaultPollInterval,
	}
}

// ParseLLMRoute validates LLM_ROUTE ("direct-gemini"; empty defaults to "direct-gemini").
func ParseLLMRoute(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", LLMRouteDirectGemini:
		return LLMRouteDirectGemini, nil
	default:
		return "", fmt.Errorf("invalid LLM_ROUTE %q: expected %q", raw, LLMRouteDirectGemini)
	}
}

// IsProModel reports whether model names a disallowed pro-tier model
// (exact "pro", or case-insensitive substring "-pro" or "pro-").
func IsProModel(model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	return m == "pro" || strings.Contains(m, "-pro") || strings.Contains(m, "pro-")
}

// ValidateCredentialURI ensures a Substrate credential URI is non-empty,
// does not contain a raw Gemini API key (AIza*), and follows scheme://target.
func ValidateCredentialURI(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return errors.New("GEMINI_API_KEY_CREDENTIAL_URI is required for direct-gemini egress")
	}
	if strings.HasPrefix(strings.ToLower(trimmed), "aiza") {
		return errors.New("invalid GEMINI_API_KEY_CREDENTIAL_URI: raw Gemini API key (AIza*) is forbidden; pass a Substrate credential URI (scheme://target)")
	}
	if strings.ContainsAny(trimmed, " \t\r\n") {
		return fmt.Errorf("invalid GEMINI_API_KEY_CREDENTIAL_URI %q: must not contain whitespace", trimmed)
	}
	scheme, target, ok := strings.Cut(trimmed, "://")
	if !ok || scheme == "" || strings.Trim(target, "/") == "" {
		return fmt.Errorf("invalid GEMINI_API_KEY_CREDENTIAL_URI %q: expected scheme://target (e.g. secret://jj-server/gemini-api-key)", trimmed)
	}
	for i, r := range scheme {
		isAlpha := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z')
		isDigit := r >= '0' && r <= '9'
		isOther := r == '+' || r == '-' || r == '.'
		if (i == 0 && !isAlpha) || (i > 0 && !isAlpha && !isDigit && !isOther) {
			return fmt.Errorf("invalid GEMINI_API_KEY_CREDENTIAL_URI %q: invalid scheme %q", trimmed, scheme)
		}
	}
	return nil
}

// SpawnRequest is the JSON request body for POST /v1/subagents/spawn.
type SpawnRequest struct {
	Subagents []SubagentSpec `json:"subagents"`
}

// SubagentSpec describes one child Actor subagent to launch.
type SubagentSpec struct {
	Role       string `json:"role"`
	Prompt     string `json:"prompt"`
	Repo       string `json:"repo"`
	Project    string `json:"project"`
	BaseCommit string `json:"base_commit"`
	Model      string `json:"model"`
	TimeoutSec int    `json:"timeout_sec"`
	// MemoryMB is an optional requested memory ceiling in MiB. Agent Substrate v1.0.1
	// CreateActor inherits container memory strictly from ActorTemplate without a
	// per-actor override, so the broker enforces 0 <= MemoryMB <= TemplateMemoryMB
	// and rejects requests exceeding the template limit with HTTP 400.
	MemoryMB int `json:"memory_mb"`
}

// SpawnResponse is the JSON response for POST /v1/subagents/spawn.
type SpawnResponse struct {
	Subagents []SpawnedSubagent `json:"subagents"`
}

// SpawnedSubagent reports the initial status of one spawned child Actor.
type SpawnedSubagent struct {
	ActorID     string `json:"actor_id"`
	Role        string `json:"role"`
	WorkspaceID string `json:"workspace_id"`
	State       string `json:"state"`
	Error       string `json:"error,omitempty"`
}

// WaitRequest is the JSON request body for POST /v1/subagents/wait.
type WaitRequest struct {
	ActorIDs   []string `json:"actor_ids"`
	TimeoutSec int      `json:"timeout_sec"`
	WaitAll    *bool    `json:"wait_all"`
}

// WaitResponse is the JSON response for POST /v1/subagents/wait.
type WaitResponse struct {
	Results []SubagentResult `json:"results"`
}

// SubagentResult reports a child Actor's execution result for /wait and /message.
type SubagentResult struct {
	ActorID         string   `json:"actor_id"`
	Role            string   `json:"role"`
	ConversationID  string   `json:"conversation_id"`
	State           string   `json:"state"`
	Summary         string   `json:"summary"`
	CommitID        string   `json:"commit_id"`
	ConflictedPaths []string `json:"conflicted_paths"`
	DurationMs      int64    `json:"duration_ms"`
	Error           string   `json:"error,omitempty"`
}

// MessageRequest is the JSON request body for POST /v1/subagents/{actor_id}/message.
type MessageRequest struct {
	Message    string `json:"message"`
	TimeoutSec int    `json:"timeout_sec"`
}

// ListResponse is the JSON response for GET /v1/subagents.
type ListResponse struct {
	Subagents []SubagentListItem `json:"subagents"`
}

// SubagentListItem summarizes one owned child Actor in GET /v1/subagents.
type SubagentListItem struct {
	ActorID   string    `json:"actor_id"`
	Role      string    `json:"role"`
	State     string    `json:"state"`
	Depth     int       `json:"depth"`
	CommitID  string    `json:"commit_id"`
	CreatedAt time.Time `json:"created_at"`
}

// DeleteResponse is the JSON response for DELETE /v1/subagents/{actor_id}.
type DeleteResponse struct {
	ActorID string `json:"actor_id"`
	Deleted bool   `json:"deleted"`
}

type childRecord struct {
	ActorID         string
	ActorUID        string
	Subject         string
	Atespace        string
	ParentUID       string
	Depth           int
	Role            string
	Project         string
	ChildRepo       string
	WorkspaceID     string
	BaseCommit      string
	Model           string
	ConversationID  string
	State           string
	Summary         string
	CommitID        string
	ConflictedPaths []string
	DurationMs      int64
	Error           string
	CreatedAt       time.Time
	TurnStartedAt   time.Time
	ExpiresAt       time.Time
	TurnSeq         int
}

func (r *childRecord) toResult() SubagentResult {
	conflicts := slices.Clone(r.ConflictedPaths)
	if conflicts == nil {
		conflicts = []string{}
	}
	return SubagentResult{
		ActorID:         r.ActorID,
		Role:            r.Role,
		ConversationID:  r.ConversationID,
		State:           r.State,
		Summary:         r.Summary,
		CommitID:        r.CommitID,
		ConflictedPaths: conflicts,
		DurationMs:      r.DurationMs,
		Error:           r.Error,
	}
}

func isTerminalState(state string) bool {
	return state == StateCompleted || state == StateFailed || state == StateCancelled
}

// Server serves the zero-trust Actor subagent broker HTTP API.
type Server struct {
	cfg      Config
	verifier *Verifier
	sub      substrate.ControlClient
	runner   substrate.AgentRunner
	logger   *slog.Logger
	now      func() time.Time
	mux      *http.ServeMux

	mu        sync.RWMutex
	byActorID map[string]*childRecord
	byUID     map[string]*childRecord
	bySub     map[string]*childRecord
}

// NewServer validates cfg and constructs a ready-to-serve broker Server.
func NewServer(cfg Config) (*Server, error) {
	if cfg.Verifier == nil {
		return nil, errors.New("Verifier is required")
	}
	if cfg.Substrate == nil {
		return nil, errors.New("Substrate control client is required")
	}
	if cfg.AgentRunner == nil {
		return nil, errors.New("AgentRunner is required")
	}

	llmRoute, err := ParseLLMRoute(cfg.LLMRoute)
	if err != nil {
		return nil, err
	}
	cfg.LLMRoute = llmRoute

	if cfg.MaxDepth < 0 || cfg.MaxDepth > HardMaxDepth {
		return nil, fmt.Errorf("invalid MaxDepth %d: must be between 0 and %d", cfg.MaxDepth, HardMaxDepth)
	}
	if cfg.MaxChildrenPerParent <= 0 {
		cfg.MaxChildrenPerParent = DefaultMaxChildrenPerParent
	}
	if cfg.MaxGlobalActive <= 0 {
		cfg.MaxGlobalActive = DefaultMaxGlobalActive
	}
	if cfg.TemplateMemoryMB <= 0 {
		cfg.TemplateMemoryMB = DefaultTemplateMemoryMB
	}
	if cfg.ChildTTL <= 0 {
		cfg.ChildTTL = DefaultChildTTLSeconds * time.Second
	}
	if cfg.ReapInterval <= 0 {
		cfg.ReapInterval = DefaultReapInterval
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if strings.TrimSpace(cfg.Atespace) == "" {
		cfg.Atespace = substrate.DefaultAtespace
	}
	if strings.TrimSpace(cfg.AgentTemplate) == "" {
		cfg.AgentTemplate = DefaultAgentTemplate
	}
	if strings.TrimSpace(cfg.BrokerServiceHost) == "" {
		cfg.BrokerServiceHost = DefaultBrokerServiceHost
	}
	if cfg.BrokerServicePort <= 0 {
		cfg.BrokerServicePort = DefaultBrokerServicePort
	}
	if strings.TrimSpace(cfg.BrokerAudience) == "" {
		cfg.BrokerAudience = DefaultActorAudience
	}
	if strings.TrimSpace(cfg.JJServerAudience) == "" {
		cfg.JJServerAudience = substrate.DefaultJJServerAudience
	}
	if strings.TrimSpace(cfg.JJServerHost) == "" {
		cfg.JJServerHost = DefaultJJServerHost
	}
	if cfg.JJServerPort <= 0 {
		cfg.JJServerPort = DefaultJJServerPort
	}
	if strings.TrimSpace(cfg.JJMetaHost) == "" {
		cfg.JJMetaHost = DefaultJJMetaHost
	}
	if cfg.JJMetaPort <= 0 {
		cfg.JJMetaPort = DefaultJJMetaPort
	}
	if strings.TrimSpace(cfg.DirectGeminiHost) == "" {
		cfg.DirectGeminiHost = DefaultDirectGeminiHost
	}
	if cfg.DirectGeminiPort <= 0 {
		cfg.DirectGeminiPort = DefaultDirectGeminiPort
	}
	if strings.TrimSpace(cfg.DefaultModel) == "" {
		cfg.DefaultModel = DefaultModel
	}
	if IsProModel(cfg.DefaultModel) {
		return nil, fmt.Errorf("invalid DefaultModel %q: pro models are disallowed (use %s)", cfg.DefaultModel, DefaultModel)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}

	s := &Server{
		cfg:       cfg,
		verifier:  cfg.Verifier,
		sub:       cfg.Substrate,
		runner:    cfg.AgentRunner,
		logger:    cfg.Logger,
		now:       cfg.Now,
		mux:       http.NewServeMux(),
		byActorID: make(map[string]*childRecord),
		byUID:     make(map[string]*childRecord),
		bySub:     make(map[string]*childRecord),
	}
	s.registerRoutes()
	return s, nil
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("POST /v1/subagents/spawn", s.handleSpawn)
	s.mux.HandleFunc("POST /v1/subagents/wait", s.handleWait)
	s.mux.HandleFunc("POST /v1/subagents/{actor_id}/message", s.handleMessage)
	s.mux.HandleFunc("GET /v1/subagents", s.handleList)
	s.mux.HandleFunc("DELETE /v1/subagents/{actor_id}", s.handleDelete)
}

// StartReaper starts the background TTL reaper goroutine and returns a channel
// that closes once the reaper exits after ctx is canceled.
func (s *Server) StartReaper(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(s.cfg.ReapInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				reaped := s.ReapExpired(ctx)
				if reaped > 0 {
					s.logger.Info("reaped expired subagent actors", "count", reaped)
				}
			}
		}
	}()
	return done
}

// ReapExpired removes all tracked children whose ExpiresAt has passed and deletes
// their Substrate actors outside the registry lock.
func (s *Server) ReapExpired(ctx context.Context) int {
	now := s.now().UTC()
	var expired []*childRecord

	s.mu.Lock()
	for id, rec := range s.byActorID {
		if !now.Before(rec.ExpiresAt) {
			expired = append(expired, rec)
			delete(s.byActorID, id)
			if rec.ActorUID != "" {
				delete(s.byUID, rec.ActorUID)
			}
			if rec.Subject != "" {
				delete(s.bySub, rec.Subject)
			}
		}
	}
	s.mu.Unlock()

	for _, rec := range expired {
		delCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		if err := s.sub.DeleteActor(delCtx, rec.Atespace, rec.ActorID); err != nil {
			s.logger.Warn("failed to delete expired subagent actor",
				"actor_id", rec.ActorID, "atespace", rec.Atespace, "error", err)
		}
		cancel()
	}
	return len(expired)
}

// BuildChildEgressRules builds the least-privilege Substrate EgressPolicy rules
// for a child actor at childDepth. Leaf children (childDepth >= MaxDepth) receive
// ZERO broker egress rule so they cannot reach the subagent broker at all.
// Fails closed when GeminiAPIKeyCredentialURI is empty or invalid.
func (s *Server) BuildChildEgressRules(childDepth int) ([]*substratev1.EgressRule, error) {
	if err := ValidateCredentialURI(s.cfg.GeminiAPIKeyCredentialURI); err != nil {
		return nil, err
	}
	credURI := strings.TrimSpace(s.cfg.GeminiAPIKeyCredentialURI)
	rules := []*substratev1.EgressRule{
		substrate.ActorJWTHTTPRule(s.cfg.JJServerHost, s.cfg.JJServerPort, s.cfg.JJServerAudience, substrate.DefaultJWTExpirySec),
		substrate.ActorJWTHTTPRule(s.cfg.JJMetaHost, s.cfg.JJMetaPort, s.cfg.JJServerAudience, substrate.DefaultJWTExpirySec),
		substrate.HTTPSRule(s.cfg.DirectGeminiHost, int32(s.cfg.DirectGeminiPort), "x-goog-api-key", credURI),
	}
	if childDepth < s.cfg.MaxDepth {
		rules = append(rules, substrate.ActorJWTHTTPRule(s.cfg.BrokerServiceHost, s.cfg.BrokerServicePort, s.cfg.BrokerAudience, substrate.DefaultJWTExpirySec))
	}
	return rules, nil
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":                  "ok",
		"max_depth":               s.cfg.MaxDepth,
		"max_children_per_parent": s.cfg.MaxChildrenPerParent,
		"max_global_active":       s.cfg.MaxGlobalActive,
	})
}

func (s *Server) authenticate(w http.ResponseWriter, r *http.Request) (CallerIdentity, bool) {
	caller, err := s.verifier.VerifyAuthorizationHeader(r.Context(), r.Header.Get("Authorization"))
	if err != nil {
		if errors.Is(err, ErrForbidden) {
			writeError(w, http.StatusForbidden, err.Error())
		} else {
			writeError(w, http.StatusUnauthorized, err.Error())
		}
		return CallerIdentity{}, false
	}
	return caller, true
}

func (s *Server) callerDepthLocked(caller CallerIdentity) int {
	if caller.ActorUID != "" {
		if rec, ok := s.byUID[caller.ActorUID]; ok {
			return rec.Depth
		}
	}
	if caller.Subject != "" {
		if rec, ok := s.bySub[caller.Subject]; ok {
			return rec.Depth
		}
	}
	if caller.ActorName != "" {
		if rec, ok := s.byActorID[caller.ActorName]; ok {
			return rec.Depth
		}
	}
	return 0
}

func (s *Server) activeCountsLocked(parentUID string) (parentActive, globalActive int) {
	now := s.now().UTC()
	for _, rec := range s.byActorID {
		if !now.Before(rec.ExpiresAt) {
			continue
		}
		globalActive++
		if rec.ParentUID == parentUID {
			parentActive++
		}
	}
	return parentActive, globalActive
}

func (s *Server) handleSpawn(w http.ResponseWriter, r *http.Request) {
	caller, ok := s.authenticate(w, r)
	if !ok {
		return
	}

	var req SpawnRequest
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if len(req.Subagents) == 0 {
		writeError(w, http.StatusBadRequest, "subagents must contain at least one specification")
		return
	}

	normalized := make([]SubagentSpec, len(req.Subagents))
	for i, spec := range req.Subagents {
		spec.Role = strings.TrimSpace(spec.Role)
		if spec.Role == "" {
			spec.Role = fmt.Sprintf("worker-%d", i+1)
		}
		spec.Prompt = strings.TrimSpace(spec.Prompt)
		if spec.Prompt == "" {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("subagents[%d].prompt is required", i))
			return
		}
		spec.Project = strings.TrimSpace(spec.Project)
		if spec.Project == "" {
			spec.Project = s.cfg.DefaultProject
		}
		if spec.Project == "" {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("subagents[%d].project is required", i))
			return
		}
		spec.Repo = strings.TrimSpace(spec.Repo)
		spec.BaseCommit = strings.TrimSpace(spec.BaseCommit)
		spec.Model = strings.TrimSpace(spec.Model)
		if spec.Model == "" {
			spec.Model = s.cfg.DefaultModel
		}
		if IsProModel(spec.Model) {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("subagents[%d].model %q is disallowed: pro models are not permitted (use %s)", i, spec.Model, DefaultModel))
			return
		}
		if spec.TimeoutSec <= 0 {
			spec.TimeoutSec = DefaultTimeoutSec
		}
		if maxTTL := int(s.cfg.ChildTTL.Seconds()); maxTTL > 0 && spec.TimeoutSec > maxTTL {
			spec.TimeoutSec = maxTTL
		}
		if spec.MemoryMB < 0 {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("subagents[%d].memory_mb must be non-negative", i))
			return
		}
		if spec.MemoryMB > s.cfg.TemplateMemoryMB {
			writeError(w, http.StatusBadRequest,
				fmt.Sprintf("subagents[%d].memory_mb=%d exceeds ActorTemplate memory limit %d MiB (Substrate v1.0.1 CreateActor inherits memory strictly from ActorTemplate)",
					i, spec.MemoryMB, s.cfg.TemplateMemoryMB))
			return
		}
		normalized[i] = spec
	}

	if err := ValidateCredentialURI(s.cfg.GeminiAPIKeyCredentialURI); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	now := s.now().UTC()
	parentUID := caller.ActorUID

	// Atomically check depth and reserve quota slots for the entire batch.
	s.mu.Lock()
	callerDepth := s.callerDepthLocked(caller)
	childDepth := callerDepth + 1
	if childDepth > s.cfg.MaxDepth {
		s.mu.Unlock()
		writeError(w, http.StatusForbidden,
			fmt.Sprintf("subagent depth limit exceeded: caller depth %d cannot spawn depth %d (max_depth=%d)",
				callerDepth, childDepth, s.cfg.MaxDepth))
		return
	}

	parentActive, globalActive := s.activeCountsLocked(parentUID)
	batchSize := len(normalized)
	if parentActive+batchSize > s.cfg.MaxChildrenPerParent {
		s.mu.Unlock()
		writeError(w, http.StatusTooManyRequests,
			fmt.Sprintf("per-parent active subagent limit exceeded: active=%d requested=%d max=%d",
				parentActive, batchSize, s.cfg.MaxChildrenPerParent))
		return
	}
	if globalActive+batchSize > s.cfg.MaxGlobalActive {
		s.mu.Unlock()
		writeError(w, http.StatusTooManyRequests,
			fmt.Sprintf("global active subagent limit exceeded: active=%d requested=%d max=%d",
				globalActive, batchSize, s.cfg.MaxGlobalActive))
		return
	}

	records := make([]*childRecord, batchSize)
	for i, spec := range normalized {
		actorID := generateActorID(spec.Role)
		for _, exists := s.byActorID[actorID]; exists; _, exists = s.byActorID[actorID] {
			actorID = generateActorID(spec.Role)
		}
		childRepo := buildChildRepoID(spec.Repo, spec.Project, actorID)
		workspaceID := childRepo + "/default"
		sub := "actor/" + s.cfg.Atespace + "/" + actorID
		rec := &childRecord{
			ActorID:       actorID,
			Subject:       sub,
			Atespace:      s.cfg.Atespace,
			ParentUID:     parentUID,
			Depth:         childDepth,
			Role:          spec.Role,
			Project:       spec.Project,
			ChildRepo:     childRepo,
			WorkspaceID:   workspaceID,
			BaseCommit:    spec.BaseCommit,
			Model:         spec.Model,
			State:         StateSpawning,
			CreatedAt:     now,
			TurnStartedAt: now,
			ExpiresAt:     now.Add(s.cfg.ChildTTL),
			TurnSeq:       1,
		}
		s.byActorID[actorID] = rec
		s.bySub[sub] = rec
		records[i] = rec
	}
	s.mu.Unlock()

	results := make([]SpawnedSubagent, batchSize)
	var wg sync.WaitGroup
	for i, spec := range normalized {
		wg.Add(1)
		go func(idx int, spec SubagentSpec, rec *childRecord) {
			defer wg.Done()
			results[idx] = s.spawnSingleChild(r.Context(), spec, rec)
		}(i, spec, records[i])
	}
	wg.Wait()

	writeJSON(w, http.StatusOK, SpawnResponse{Subagents: results})
}

func (s *Server) spawnSingleChild(ctx context.Context, spec SubagentSpec, rec *childRecord) SpawnedSubagent {
	rollback := func(err error, created bool) SpawnedSubagent {
		if created {
			delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			_ = s.sub.DeleteActor(delCtx, rec.Atespace, rec.ActorID)
			cancel()
		}
		s.removeRecord(rec.ActorID)
		return SpawnedSubagent{
			ActorID:     rec.ActorID,
			Role:        rec.Role,
			WorkspaceID: rec.WorkspaceID,
			State:       StateFailed,
			Error:       err.Error(),
		}
	}

	actor, err := s.sub.CreateActor(ctx, rec.Atespace, rec.ActorID, s.cfg.AgentTemplate)
	if err != nil {
		return rollback(fmt.Errorf("creating actor: %v", err), false)
	}

	if uid := strings.TrimSpace(actor.GetMetadata().GetUid()); uid != "" {
		s.mu.Lock()
		rec.ActorUID = uid
		s.byUID[uid] = rec
		s.mu.Unlock()
	}

	egressRules, err := s.BuildChildEgressRules(rec.Depth)
	if err != nil {
		return rollback(fmt.Errorf("building egress policy: %v", err), true)
	}
	if _, err := s.sub.CreateActorEgressPolicy(ctx, rec.Atespace, rec.ActorID, egressRules); err != nil {
		return rollback(fmt.Errorf("creating egress policy: %v", err), true)
	}

	if _, err := s.sub.ResumeActor(ctx, rec.Atespace, rec.ActorID); err != nil {
		return rollback(fmt.Errorf("resuming actor: %v", err), true)
	}

	runReq := s.buildRunRequest(rec, spec.Prompt, "", spec.BaseCommit, spec.TimeoutSec)
	turnStart := s.now().UTC()
	st, err := s.runner.StartRun(ctx, rec.Atespace, rec.ActorID, runReq)
	if err != nil {
		return rollback(fmt.Errorf("starting demo-agentd run: %v", err), true)
	}

	s.mu.Lock()
	rec.TurnStartedAt = turnStart
	s.applyTaskStatusLocked(rec, st)
	state := rec.State
	recErr := rec.Error
	s.mu.Unlock()

	return SpawnedSubagent{
		ActorID:     rec.ActorID,
		Role:        rec.Role,
		WorkspaceID: rec.WorkspaceID,
		State:       state,
		Error:       recErr,
	}
}

func (s *Server) removeRecord(actorID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byActorID[actorID]
	if !ok {
		return
	}
	delete(s.byActorID, actorID)
	if rec.ActorUID != "" {
		delete(s.byUID, rec.ActorUID)
	}
	if rec.Subject != "" {
		delete(s.bySub, rec.Subject)
	}
}

func (s *Server) handleWait(w http.ResponseWriter, r *http.Request) {
	caller, ok := s.authenticate(w, r)
	if !ok {
		return
	}

	var req WaitRequest
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if len(req.ActorIDs) == 0 {
		writeError(w, http.StatusBadRequest, "actor_ids must be non-empty")
		return
	}
	waitAll := true
	if req.WaitAll != nil {
		waitAll = *req.WaitAll
	}
	timeoutSec := req.TimeoutSec
	if timeoutSec <= 0 {
		timeoutSec = DefaultTimeoutSec
	}

	// Validate existence and strict parent ownership for every requested actor before waiting.
	targets := make([]*childRecord, len(req.ActorIDs))
	s.mu.RLock()
	for i, rawID := range req.ActorIDs {
		id := strings.TrimSpace(rawID)
		rec, exists := s.byActorID[id]
		if !exists {
			s.mu.RUnlock()
			writeError(w, http.StatusNotFound, fmt.Sprintf("subagent %q not found", id))
			return
		}
		if rec.ParentUID != caller.ActorUID {
			s.mu.RUnlock()
			writeError(w, http.StatusForbidden, fmt.Sprintf("caller does not own subagent %q", id))
			return
		}
		targets[i] = rec
	}
	s.mu.RUnlock()

	waitCtx, cancel := context.WithTimeout(r.Context(), time.Duration(timeoutSec)*time.Second)
	defer cancel()

	pollOnce := func() (doneAll, doneAny bool) {
		var wg sync.WaitGroup
		for _, rec := range targets {
			s.mu.RLock()
			alreadyDone := isTerminalState(rec.State)
			atespace := rec.Atespace
			actorID := rec.ActorID
			s.mu.RUnlock()
			if alreadyDone {
				continue
			}
			wg.Add(1)
			go func(rec *childRecord, atespace, actorID string) {
				defer wg.Done()
				s.refreshChildStatus(waitCtx, rec, atespace, actorID)
			}(rec, atespace, actorID)
		}
		wg.Wait()

		s.mu.RLock()
		defer s.mu.RUnlock()
		doneAll = true
		for _, rec := range targets {
			if isTerminalState(rec.State) {
				doneAny = true
			} else {
				doneAll = false
			}
		}
		return doneAll, doneAny
	}

	doneAll, doneAny := pollOnce()
	if (waitAll && !doneAll) || (!waitAll && !doneAny) {
		ticker := time.NewTicker(s.cfg.PollInterval)
		defer ticker.Stop()
	loop:
		for {
			select {
			case <-waitCtx.Done():
				break loop
			case <-ticker.C:
				doneAll, doneAny = pollOnce()
				if (waitAll && doneAll) || (!waitAll && doneAny) {
					break loop
				}
			}
		}
	}

	results := make([]SubagentResult, len(targets))
	s.mu.RLock()
	for i, rec := range targets {
		res := rec.toResult()
		if !isTerminalState(res.State) && waitCtx.Err() != nil && res.Error == "" {
			res.Error = "wait timed out"
		}
		results[i] = res
	}
	s.mu.RUnlock()

	writeJSON(w, http.StatusOK, WaitResponse{Results: results})
}

func (s *Server) handleMessage(w http.ResponseWriter, r *http.Request) {
	caller, ok := s.authenticate(w, r)
	if !ok {
		return
	}

	actorID := strings.TrimSpace(r.PathValue("actor_id"))
	if actorID == "" {
		writeError(w, http.StatusBadRequest, "actor_id is required")
		return
	}

	var req MessageRequest
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	msg := strings.TrimSpace(req.Message)
	if msg == "" {
		writeError(w, http.StatusBadRequest, "message is required")
		return
	}
	timeoutSec := req.TimeoutSec
	if timeoutSec <= 0 {
		timeoutSec = DefaultTimeoutSec
	}

	now := s.now().UTC()
	s.mu.Lock()
	rec, exists := s.byActorID[actorID]
	if !exists {
		s.mu.Unlock()
		writeError(w, http.StatusNotFound, fmt.Sprintf("subagent %q not found", actorID))
		return
	}
	if rec.ParentUID != caller.ActorUID {
		s.mu.Unlock()
		writeError(w, http.StatusForbidden, fmt.Sprintf("caller does not own subagent %q", actorID))
		return
	}
	if rec.State == StateRunning || rec.State == StateSpawning {
		s.mu.Unlock()
		writeError(w, http.StatusConflict, fmt.Sprintf("subagent %q is already running", actorID))
		return
	}
	rec.TurnSeq++
	rec.State = StateRunning
	rec.Error = ""
	rec.TurnStartedAt = now
	rec.ExpiresAt = now.Add(s.cfg.ChildTTL)
	atespace := rec.Atespace
	convID := rec.ConversationID
	runReq := s.buildRunRequest(rec, msg, convID, "", timeoutSec)
	s.mu.Unlock()

	waitCtx, cancel := context.WithTimeout(r.Context(), time.Duration(timeoutSec)*time.Second)
	defer cancel()

	if _, err := s.sub.ResumeActor(waitCtx, atespace, actorID); err != nil {
		s.mu.Lock()
		rec.State = StateFailed
		rec.Error = fmt.Sprintf("resuming actor: %v", err)
		res := rec.toResult()
		s.mu.Unlock()
		writeJSON(w, http.StatusOK, res)
		return
	}

	st, err := s.runner.StartRun(waitCtx, atespace, actorID, runReq)
	if err != nil {
		s.mu.Lock()
		rec.State = StateFailed
		rec.Error = fmt.Sprintf("starting follow-up turn: %v", err)
		res := rec.toResult()
		s.mu.Unlock()
		writeJSON(w, http.StatusOK, res)
		return
	}

	s.mu.Lock()
	s.applyTaskStatusLocked(rec, st)
	terminal := isTerminalState(rec.State)
	s.mu.Unlock()

	if !terminal {
		ticker := time.NewTicker(s.cfg.PollInterval)
		defer ticker.Stop()
	loop:
		for {
			select {
			case <-waitCtx.Done():
				break loop
			case <-ticker.C:
				s.refreshChildStatus(waitCtx, rec, atespace, actorID)
				s.mu.RLock()
				terminal = isTerminalState(rec.State)
				s.mu.RUnlock()
				if terminal {
					break loop
				}
			}
		}
	}

	s.mu.RLock()
	res := rec.toResult()
	if !isTerminalState(res.State) && waitCtx.Err() != nil && res.Error == "" {
		res.Error = "message timed out"
	}
	s.mu.RUnlock()

	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	caller, ok := s.authenticate(w, r)
	if !ok {
		return
	}

	s.mu.RLock()
	items := make([]SubagentListItem, 0)
	for _, rec := range s.byActorID {
		if rec.ParentUID != caller.ActorUID {
			continue
		}
		items = append(items, SubagentListItem{
			ActorID:   rec.ActorID,
			Role:      rec.Role,
			State:     rec.State,
			Depth:     rec.Depth,
			CommitID:  rec.CommitID,
			CreatedAt: rec.CreatedAt,
		})
	}
	s.mu.RUnlock()

	slices.SortFunc(items, func(a, b SubagentListItem) int {
		if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.ActorID, b.ActorID)
	})

	writeJSON(w, http.StatusOK, ListResponse{Subagents: items})
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	caller, ok := s.authenticate(w, r)
	if !ok {
		return
	}

	actorID := strings.TrimSpace(r.PathValue("actor_id"))
	if actorID == "" {
		writeError(w, http.StatusBadRequest, "actor_id is required")
		return
	}

	s.mu.Lock()
	rec, exists := s.byActorID[actorID]
	if !exists {
		s.mu.Unlock()
		writeError(w, http.StatusNotFound, fmt.Sprintf("subagent %q not found", actorID))
		return
	}
	if rec.ParentUID != caller.ActorUID {
		s.mu.Unlock()
		writeError(w, http.StatusForbidden, fmt.Sprintf("caller does not own subagent %q", actorID))
		return
	}
	atespace := rec.Atespace
	wasRunning := rec.State == StateRunning
	delete(s.byActorID, actorID)
	if rec.ActorUID != "" {
		delete(s.byUID, rec.ActorUID)
	}
	if rec.Subject != "" {
		delete(s.bySub, rec.Subject)
	}
	s.mu.Unlock()

	if wasRunning {
		cancelCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		_, _ = s.runner.Cancel(cancelCtx, atespace, actorID)
		cancel()
	}
	if err := s.sub.DeleteActor(r.Context(), atespace, actorID); err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("deleting substrate actor %q: %v", actorID, err))
		return
	}

	writeJSON(w, http.StatusOK, DeleteResponse{
		ActorID: actorID,
		Deleted: true,
	})
}

func (s *Server) refreshChildStatus(ctx context.Context, rec *childRecord, atespace, actorID string) {
	st, err := s.runner.Status(ctx, atespace, actorID)
	if err == nil && st.State != "" && st.State != substrate.AgentStateIdle {
		s.mu.Lock()
		s.applyTaskStatusLocked(rec, st)
		s.mu.Unlock()
		return
	}
	actor, actorErr := s.sub.Actor(ctx, atespace, actorID)
	if actorErr != nil {
		return
	}
	if actor.GetStatus().GetState() == substratev1.ActorState_ACTOR_STATE_CRASHED {
		s.mu.Lock()
		rec.State = StateFailed
		if msg := strings.TrimSpace(actor.GetStatus().GetCrash().GetMessage()); msg != "" {
			rec.Error = msg
		} else {
			rec.Error = "actor crashed"
		}
		rec.DurationMs = max(s.now().UTC().Sub(rec.TurnStartedAt).Milliseconds(), 1)
		s.mu.Unlock()
	}
}

func (s *Server) applyTaskStatusLocked(rec *childRecord, st substrate.TaskStatus) {
	switch strings.ToUpper(strings.TrimSpace(st.State)) {
	case substrate.AgentStateCompleted:
		rec.State = StateCompleted
	case substrate.AgentStateFailed:
		rec.State = StateFailed
	case substrate.AgentStateCancelled:
		rec.State = StateCancelled
	case substrate.AgentStateRunning:
		rec.State = StateRunning
	default:
		if rec.State == StateSpawning {
			rec.State = StateRunning
		}
	}

	if !isTerminalState(rec.State) {
		return
	}

	parsed := parseSubagentOutput(st.Output)
	if parsed.ConversationID != "" {
		rec.ConversationID = parsed.ConversationID
	}
	if parsed.Summary != "" {
		rec.Summary = parsed.Summary
	}
	if parsed.CommitID != "" {
		rec.CommitID = parsed.CommitID
	}
	if parsed.ConflictedPaths != nil {
		rec.ConflictedPaths = parsed.ConflictedPaths
	} else if rec.ConflictedPaths == nil {
		rec.ConflictedPaths = []string{}
	}

	if st.FinishedAt != nil && st.StartedAt != nil && !st.FinishedAt.Before(*st.StartedAt) {
		rec.DurationMs = max(st.FinishedAt.Sub(*st.StartedAt).Milliseconds(), 1)
	} else {
		rec.DurationMs = max(s.now().UTC().Sub(rec.TurnStartedAt).Milliseconds(), 1)
	}

	if st.ExitCode != 0 && rec.State == StateCompleted {
		rec.State = StateFailed
	}
	switch {
	case parsed.Error != "":
		rec.Error = parsed.Error
	case strings.TrimSpace(st.Error) != "":
		rec.Error = strings.TrimSpace(st.Error)
	case rec.State == StateFailed && st.ExitCode != 0:
		rec.Error = fmt.Sprintf("subagent exited with code %d", st.ExitCode)
	default:
		rec.Error = ""
	}
}

const childRunnerScript = `set -uo pipefail
VFS_STATE_DIR="${TMPDIR:-/tmp}/subagent-vfs-$$"
mkdir -p "$VFS_STATE_DIR"
export VFS_STATE_DIR
VFS_ARGS=(
  run
  --mountpoint /workspace
  --server "$JJ_SERVER_URL"
  --project "$JJ_SERVER_PROJECT"
  --repo "$JJ_SERVER_REPO"
  --workspace-name "$SUBAGENT_WORKSPACE_NAME"
  --state-dir "$VFS_STATE_DIR"
  --control-socket "$VFS_STATE_DIR/vfs.sock"
  --ready-file "$VFS_STATE_DIR/ready.json"
)
if [[ -n "${JJ_SERVER_BASE:-}" ]]; then
  VFS_ARGS+=(--base-commit "$JJ_SERVER_BASE")
fi
exec jj-vfs "${VFS_ARGS[@]}" -- bash -c '
set -uo pipefail
cd /workspace
AGY_ARGS=(-p "$SUBAGENT_PROMPT" --output-format json --dangerously-skip-permissions)
if [[ -n "${SUBAGENT_MODEL:-}" ]]; then
  AGY_ARGS+=(--model "$SUBAGENT_MODEL")
fi
if [[ -n "${SUBAGENT_CONVERSATION_ID:-}" ]]; then
  AGY_ARGS+=(--resume "$SUBAGENT_CONVERSATION_ID")
fi
AGY_OUT="$VFS_STATE_DIR/agy_out.json"
AGY_ERR="$VFS_STATE_DIR/agy_err.log"
agy "${AGY_ARGS[@]}" >"$AGY_OUT" 2>"$AGY_ERR"
AGY_RC=$?

COMMIT_OUT=""
COMMIT_RC=0
if [[ $AGY_RC -eq 0 ]]; then
  PRE_STATUS="$(jj-lite status 2>&1 || true)"
  if ! grep -Fxq "The working copy has no changes." <<<"$PRE_STATUS"; then
    COMMIT_OUT="$(jj-lite commit -m "$SUBAGENT_COMMIT_MSG" 2>&1)" || COMMIT_RC=$?
  fi
fi

COMMIT_ID="$(jj-lite log -r @- --no-graph -T commit_id 2>/dev/null | tr -d "[:space:]" || true)"
WC_COMMIT_ID="$(jj-lite log -r @ --no-graph -T commit_id 2>/dev/null | tr -d "[:space:]" || true)"
STATUS_OUT="$(jj-lite status 2>&1 || true)"

python3 - "$AGY_OUT" "$AGY_ERR" "$AGY_RC" "$COMMIT_RC" "$COMMIT_OUT" "$COMMIT_ID" "$WC_COMMIT_ID" "$STATUS_OUT" <<"PY"
import json, re, sys

agy_out_path, agy_err_path, agy_rc, commit_rc, commit_out, commit_id, wc_commit_id, status_out = sys.argv[1:9]
agy_rc = int(agy_rc)
commit_rc = int(commit_rc)

def read_text(p):
    try:
        with open(p, "r", encoding="utf-8", errors="replace") as fh:
            return fh.read()
    except OSError:
        return ""

agy_raw = read_text(agy_out_path).strip()
agy_err = read_text(agy_err_path).strip()
agy_doc = {}
if agy_raw:
    try:
        agy_doc = json.loads(agy_raw)
    except ValueError:
        for line in reversed(agy_raw.splitlines()):
            line = line.strip()
            if line.startswith("{") and line.endswith("}"):
                try:
                    agy_doc = json.loads(line)
                    break
                except ValueError:
                    pass

conflicted = []
in_conflicts = False
for line in (commit_out + "\n" + status_out).splitlines():
    s = line.strip()
    if s.startswith("New conflicts appeared") or s.startswith("There are unresolved conflicts"):
        in_conflicts = True
        continue
    if in_conflicts:
        if not s:
            in_conflicts = False
            continue
        if line.startswith("  ") and not s.startswith("Hint:"):
            path = s.split()[0]
            if path not in conflicted:
                conflicted.append(path)
    m = re.match(r"^C\s+(.+)$", s)
    if m:
        p = m.group(1).strip()
        if p and p not in conflicted:
            conflicted.append(p)

hex_re = re.compile(r"^[0-9a-f]{40}$|^[0-9a-f]{64}$")
effective_commit = commit_id if hex_re.match(commit_id) else ""
if not effective_commit and hex_re.match(wc_commit_id):
    effective_commit = wc_commit_id
if not effective_commit:
    try:
        with open("/workspace/.jj/jj-server.json", "r", encoding="utf-8") as fh:
            meta = json.load(fh)
            effective_commit = str(meta.get("wc_commit_id", "")).strip()
    except (OSError, ValueError):
        pass

summary = ""
if isinstance(agy_doc, dict):
    summary = str(agy_doc.get("response") or agy_doc.get("summary") or "").strip()
if not summary and agy_raw:
    summary = agy_raw[:4096]

err_msg = ""
if isinstance(agy_doc, dict) and agy_doc.get("error"):
    err_msg = str(agy_doc["error"])
elif agy_rc != 0:
    err_msg = agy_err or f"agy exited with code {agy_rc}"
elif commit_rc != 0:
    err_msg = commit_out or f"jj-lite commit exited with code {commit_rc}"

envelope = {
    "event": "subagent_done",
    "conversation_id": str(agy_doc.get("conversation_id", "")) if isinstance(agy_doc, dict) else "",
    "status": str(agy_doc.get("status", "")) if isinstance(agy_doc, dict) else "",
    "summary": summary,
    "commit_id": effective_commit,
    "wc_commit_id": wc_commit_id or effective_commit,
    "conflicted_paths": conflicted,
    "agy_exit_code": agy_rc,
    "commit_exit_code": commit_rc,
    "error": err_msg,
}
print(json.dumps(envelope, separators=(",", ":")))
if agy_rc != 0:
    sys.exit(agy_rc)
if commit_rc != 0:
    sys.exit(commit_rc)
PY
'
`

func (s *Server) buildRunRequest(rec *childRecord, prompt, conversationID, baseCommit string, timeoutSec int) substrate.RunRequest {
	jjServerURL := fmt.Sprintf("http://%s:%d", s.cfg.JJServerHost, s.cfg.JJServerPort)
	jjMetaURL := fmt.Sprintf("http://%s:%d", s.cfg.JJMetaHost, s.cfg.JJMetaPort)

	env := map[string]string{
		"JJ_SERVER_URL":           jjServerURL,
		"JJ_SERVER_META":          jjMetaURL,
		"JJ_SERVER_PROJECT":       rec.Project,
		"JJ_SERVER_REPO":          rec.ChildRepo,
		"JJ_SERVER_CLIENT_MODE":   "jj-lite",
		"JJ_SERVER_MOUNT_MODE":    "fuse",
		"SUBAGENT_WORKSPACE_NAME": "default",
		"SUBAGENT_ROLE":           rec.Role,
		"SUBAGENT_PROMPT":         prompt,
		"SUBAGENT_MODEL":          rec.Model,
		"SUBAGENT_COMMIT_MSG":     fmt.Sprintf("subagent(%s): turn %d", rec.Role, rec.TurnSeq),
		"AGY_LLM_ROUTE":           s.cfg.LLMRoute,
		"AGY_MODEL":               rec.Model,
	}
	if baseCommit != "" {
		env["JJ_SERVER_BASE"] = baseCommit
	}
	if conversationID != "" {
		env["SUBAGENT_CONVERSATION_ID"] = conversationID
	}
	if rec.Depth < s.cfg.MaxDepth {
		env["JJ_SERVER_ACTOR_SUBAGENTS"] = "1"
		env["DEMO_SUBAGENT_BROKER_URL"] = fmt.Sprintf("http://%s:%d", s.cfg.BrokerServiceHost, s.cfg.BrokerServicePort)
	} else {
		env["JJ_SERVER_ACTOR_SUBAGENTS"] = "0"
	}

	return substrate.RunRequest{
		TaskID:     fmt.Sprintf("%s-turn-%d", rec.ActorID, rec.TurnSeq),
		Commands:   []string{"bash", "-c", childRunnerScript},
		Env:        env,
		Workdir:    "/workspace",
		TimeoutSec: timeoutSec,
		Sync:       false,
	}
}

type parsedSubagentOutput struct {
	ConversationID  string
	Summary         string
	CommitID        string
	ConflictedPaths []string
	Error           string
}

func parseSubagentOutput(output string) parsedSubagentOutput {
	var out parsedSubagentOutput
	trimmed := strings.TrimSpace(output)
	if trimmed == "" {
		out.ConflictedPaths = []string{}
		return out
	}

	applyDoc := func(doc map[string]any) {
		if v, ok := doc["conversation_id"].(string); ok && strings.TrimSpace(v) != "" {
			out.ConversationID = strings.TrimSpace(v)
		}
		if v, ok := doc["summary"].(string); ok && strings.TrimSpace(v) != "" {
			out.Summary = strings.TrimSpace(v)
		} else if v, ok := doc["response"].(string); ok && strings.TrimSpace(v) != "" && out.Summary == "" {
			out.Summary = strings.TrimSpace(v)
		}
		if v, ok := doc["commit_id"].(string); ok && strings.TrimSpace(v) != "" {
			out.CommitID = strings.TrimSpace(v)
		} else if v, ok := doc["wc_commit_id"].(string); ok && strings.TrimSpace(v) != "" && out.CommitID == "" {
			out.CommitID = strings.TrimSpace(v)
		}
		if rawConflicts, ok := doc["conflicted_paths"].([]any); ok {
			conflicts := make([]string, 0, len(rawConflicts))
			for _, item := range rawConflicts {
				if p, ok := item.(string); ok && strings.TrimSpace(p) != "" {
					conflicts = append(conflicts, strings.TrimSpace(p))
				}
			}
			out.ConflictedPaths = conflicts
		}
		if v, ok := doc["error"].(string); ok && strings.TrimSpace(v) != "" {
			out.Error = strings.TrimSpace(v)
		}
	}

	var whole map[string]any
	if strings.HasPrefix(trimmed, "{") && json.Unmarshal([]byte(trimmed), &whole) == nil {
		applyDoc(whole)
	} else {
		for _, line := range strings.Split(trimmed, "\n") {
			line = strings.TrimSpace(line)
			if !strings.HasPrefix(line, "{") || !strings.HasSuffix(line, "}") {
				continue
			}
			var doc map[string]any
			if json.Unmarshal([]byte(line), &doc) != nil {
				continue
			}
			applyDoc(doc)
		}
	}

	if out.CommitID == "" {
		if m := hexCommitRE.FindString(trimmed); m != "" {
			out.CommitID = m
		}
	}
	if out.Summary == "" && out.Error == "" {
		out.Summary = trimmed
		if len(out.Summary) > 4096 {
			out.Summary = out.Summary[:4096]
		}
	}
	if out.ConflictedPaths == nil {
		out.ConflictedPaths = []string{}
	}
	return out
}

func buildChildRepoID(reqRepo, project, actorID string) string {
	base := strings.TrimSpace(reqRepo)
	if base == "" {
		base = strings.TrimSpace(project)
	}
	if base == "" {
		return actorID
	}
	if strings.HasSuffix(base, actorID) {
		return base
	}
	return base + "-" + actorID
}

func generateActorID(role string) string {
	sanitized := sanitizeDNSLabel(role)
	if sanitized == "" {
		sanitized = "worker"
	}
	if len(sanitized) > 32 {
		sanitized = strings.TrimRight(sanitized[:32], "-")
		if sanitized == "" {
			sanitized = "worker"
		}
	}
	var rnd [6]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		// Fall back to monotonic timestamp entropy if crypto/rand is unavailable.
		return fmt.Sprintf("sub-%s-%x", sanitized, time.Now().UTC().UnixNano())
	}
	return fmt.Sprintf("sub-%s-%s", sanitized, hex.EncodeToString(rnd[:]))
}

func sanitizeDNSLabel(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	var b strings.Builder
	prevDash := false
	for _, ch := range s {
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') {
			b.WriteRune(ch)
			prevDash = false
		} else if !prevDash {
			b.WriteByte('-')
			prevDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

func decodeJSONBody(r *http.Request, dst any) error {
	if r.Body == nil {
		return errors.New("request body is required")
	}
	defer r.Body.Close()
	data, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes+1))
	if err != nil {
		return fmt.Errorf("reading request body: %v", err)
	}
	if int64(len(data)) > maxRequestBodyBytes {
		return errors.New("request body exceeds maximum size")
	}
	if err := json.Unmarshal(data, dst); err != nil {
		return fmt.Errorf("invalid JSON body: %v", err)
	}
	return nil
}

func writeJSON(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, statusCode int, msg string) {
	writeJSON(w, statusCode, map[string]any{
		"error": msg,
		"code":  statusCode,
	})
}
