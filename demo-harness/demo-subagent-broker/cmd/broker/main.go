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
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"jjserver.io/jjserver/demo-harness/demo-subagent-broker/internal/broker"
	"jjserver.io/jjserver/demo-harness/demo-subagent-broker/internal/substrate"
)

type startupConfig struct {
	listenAddr                string
	orchestratorMode          string
	actorJWTIssuer            string
	actorJWTAudience          string
	actorJWTCAFile            string
	tokenReviewURL            string
	k8sCAFile                 string
	k8sTokenFile              string
	saAudience                string
	allowedSAs                string
	substrateEndpoint         string
	substrateCAFile           string
	substrateTokenFile        string
	substratePlaintext        bool
	routerURL                 string
	routerCertFile            string
	routerCAFile              string
	agentdPort                int
	atespace                  string
	agentTemplate             string
	brokerServiceHost         string
	brokerServicePort         int
	jjServerHost              string
	jjServerPort              int
	jjMetaHost                string
	jjMetaPort                int
	directGeminiHost          string
	directGeminiPort          int
	maxDepth                  int
	maxChildrenPerParent      int
	maxGlobalActive           int
	templateMemoryMB          int
	childTTLSeconds           int
	llmRoute                  string
	geminiAPIKeyCredentialURI string
	jjServerAudience          string
	defaultProject            string
	defaultModel              string
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(os.Args[1:], os.Getenv, logger); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		logger.Error("demo-subagent-broker exited with error", "error", err)
		os.Exit(1)
	}
}

func parseStartupConfig(args []string, getenv func(string) string) (startupConfig, error) {
	fs := flag.NewFlagSet("demo-subagent-broker", flag.ContinueOnError)
	var cfg startupConfig

	fs.StringVar(&cfg.listenAddr, "listen", envOr(getenv, "BROKER_LISTEN_ADDR", ":8095"), "HTTP listen address (env BROKER_LISTEN_ADDR)")
	fs.StringVar(&cfg.orchestratorMode, "orchestrator-mode", envOr(getenv, "ORCHESTRATOR_MODE", broker.OrchestratorSubstrate), "Orchestrator mode: substrate or k8s (env ORCHESTRATOR_MODE)")
	fs.StringVar(&cfg.actorJWTIssuer, "actor-jwt-issuer", envOr(getenv, "ACTOR_JWT_ISSUER", ""), "Trusted Substrate OIDC issuer (env ACTOR_JWT_ISSUER)")
	fs.StringVar(&cfg.actorJWTAudience, "actor-jwt-audience", envOr(getenv, "ACTOR_JWT_AUDIENCE", broker.DefaultActorAudience), "Required audience for Actor JWTs (env ACTOR_JWT_AUDIENCE)")
	fs.StringVar(&cfg.actorJWTCAFile, "actor-jwt-ca-file", firstEnv(getenv, "ACTOR_JWT_CA_CERT_PATH", "ACTOR_JWT_CA_FILE"), "CA bundle PEM for Actor JWT IdP (env ACTOR_JWT_CA_CERT_PATH)")
	fs.StringVar(&cfg.tokenReviewURL, "token-review-url", envOr(getenv, "TOKEN_REVIEW_URL", ""), "Optional Kubernetes TokenReview endpoint URL for demo/operator callers")
	fs.StringVar(&cfg.k8sCAFile, "k8s-ca-file", envOr(getenv, "K8S_CA_FILE", "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"), "CA bundle PEM for Kubernetes TokenReview")
	fs.StringVar(&cfg.k8sTokenFile, "k8s-token-file", envOr(getenv, "K8S_TOKEN_FILE", "/var/run/secrets/kubernetes.io/serviceaccount/token"), "Projected ServiceAccount token path for authenticating TokenReview")
	fs.StringVar(&cfg.saAudience, "sa-audience", envOr(getenv, "SERVICE_ACCOUNT_AUDIENCE", ""), "Required audience for Kubernetes ServiceAccount tokens (defaults to ACTOR_JWT_AUDIENCE)")
	fs.StringVar(&cfg.allowedSAs, "allowed-service-accounts", envOr(getenv, "ALLOWED_SERVICE_ACCOUNTS", broker.DefaultAllowedServiceAccount), "Comma-separated allowlisted ServiceAccounts (<ns>/<name>) for demo/operator callers")

	fs.StringVar(&cfg.substrateEndpoint, "substrate-endpoint", envOr(getenv, "SUBSTRATE_ENDPOINT", substrate.DefaultEndpoint), "Agent Substrate Control API gRPC endpoint (env SUBSTRATE_ENDPOINT)")
	fs.StringVar(&cfg.substrateCAFile, "substrate-ca-file", firstEnvOr(getenv, substrate.DefaultCAFile, "SUBSTRATE_CA_FILE", "ACTOR_JWT_CA_CERT_PATH"), "CA trust bundle for Substrate Control API")
	fs.StringVar(&cfg.substrateTokenFile, "substrate-token-file", envOr(getenv, "SUBSTRATE_TOKEN_FILE", substrate.DefaultTokenFile), "Projected ateapi ServiceAccount token path")
	fs.BoolVar(&cfg.substratePlaintext, "substrate-plaintext", envBoolOr(getenv, "SUBSTRATE_PLAINTEXT", false), "Dial Substrate Control API over plaintext gRPC")
	fs.StringVar(&cfg.routerURL, "substrate-agent-router-url", firstEnvOr(getenv, substrate.DefaultRouterURL, "SUBSTRATE_AGENT_ROUTER_URL", "SUBSTRATE_ROUTER_URL"), "Substrate atenet-router URL (env SUBSTRATE_AGENT_ROUTER_URL)")
	fs.StringVar(&cfg.routerCertFile, "substrate-router-cert", envOr(getenv, "SUBSTRATE_ROUTER_CERT", substrate.DefaultClientCertFile), "PodCertificate mTLS PEM bundle path for atenet-router")
	fs.StringVar(&cfg.routerCAFile, "substrate-router-ca", firstEnv(getenv, "SUBSTRATE_ROUTER_CA", "SUBSTRATE_CA_FILE", "ACTOR_JWT_CA_CERT_PATH"), "CA trust bundle path for atenet-router TLS")
	fs.IntVar(&cfg.agentdPort, "substrate-demo-agentd-port", envIntOr(getenv, "SUBSTRATE_DEMO_AGENTD_PORT", substrate.DefaultDemoAgentdPort), "Embedded demo-agentd HTTP port (env SUBSTRATE_DEMO_AGENTD_PORT)")
	fs.StringVar(&cfg.atespace, "substrate-agent-atespace", envOr(getenv, "SUBSTRATE_AGENT_ATESPACE", substrate.DefaultAtespace), "Substrate atespace for spawned child actors (env SUBSTRATE_AGENT_ATESPACE)")
	fs.StringVar(&cfg.agentTemplate, "substrate-agent-template", envOr(getenv, "SUBSTRATE_AGENT_TEMPLATE", broker.DefaultAgentTemplate), "Substrate ActorTemplate for spawned child actors (env SUBSTRATE_AGENT_TEMPLATE)")

	fs.StringVar(&cfg.brokerServiceHost, "broker-service-host", envOr(getenv, "BROKER_SERVICE_HOST", broker.DefaultBrokerServiceHost), "Broker hostname for recursive child EgressPolicy rules (env BROKER_SERVICE_HOST)")
	fs.IntVar(&cfg.brokerServicePort, "broker-service-port", envIntOr(getenv, "BROKER_SERVICE_PORT", broker.DefaultBrokerServicePort), "Broker port for recursive child EgressPolicy rules (env BROKER_SERVICE_PORT)")
	fs.StringVar(&cfg.jjServerHost, "jj-server-host", envOr(getenv, "JJ_SERVER_HOST", broker.DefaultJJServerHost), "jj-server hostname for child EgressPolicy (env JJ_SERVER_HOST)")
	fs.IntVar(&cfg.jjServerPort, "jj-server-port", envIntOr(getenv, "JJ_SERVER_PORT", broker.DefaultJJServerPort), "jj-server port for child EgressPolicy (env JJ_SERVER_PORT)")
	fs.StringVar(&cfg.jjMetaHost, "jj-meta-host", envOr(getenv, "JJ_META_HOST", broker.DefaultJJMetaHost), "jj-meta hostname for child EgressPolicy (env JJ_META_HOST)")
	fs.IntVar(&cfg.jjMetaPort, "jj-meta-port", envIntOr(getenv, "JJ_META_PORT", broker.DefaultJJMetaPort), "jj-meta port for child EgressPolicy (env JJ_META_PORT)")
	directGeminiPort, err := envIntStrict(getenv, "DIRECT_GEMINI_PORT", broker.DefaultDirectGeminiPort)
	if err != nil {
		return startupConfig{}, err
	}
	fs.StringVar(&cfg.directGeminiHost, "direct-gemini-host", envOr(getenv, "DIRECT_GEMINI_HOST", broker.DefaultDirectGeminiHost), "Direct Gemini API hostname for child EgressPolicy (env DIRECT_GEMINI_HOST)")
	fs.IntVar(&cfg.directGeminiPort, "direct-gemini-port", directGeminiPort, "Direct Gemini API HTTPS port for child EgressPolicy (env DIRECT_GEMINI_PORT)")

	maxDepth, err := envIntStrict(getenv, "BROKER_MAX_DEPTH", broker.DefaultMaxDepth)
	if err != nil {
		return startupConfig{}, err
	}
	maxChildren, err := envIntStrict(getenv, "BROKER_MAX_CHILDREN_PER_PARENT", broker.DefaultMaxChildrenPerParent)
	if err != nil {
		return startupConfig{}, err
	}
	maxGlobal, err := envIntStrict(getenv, "BROKER_MAX_GLOBAL_ACTIVE", broker.DefaultMaxGlobalActive)
	if err != nil {
		return startupConfig{}, err
	}
	childTTL, err := envIntStrict(getenv, "BROKER_CHILD_TTL_SECONDS", broker.DefaultChildTTLSeconds)
	if err != nil {
		return startupConfig{}, err
	}
	templateMemMB, err := envIntStrict(getenv, "BROKER_TEMPLATE_MEMORY_MB", broker.DefaultTemplateMemoryMB)
	if err != nil {
		return startupConfig{}, err
	}

	fs.IntVar(&cfg.maxDepth, "max-depth", maxDepth, "Maximum subagent nesting depth (0..2; env BROKER_MAX_DEPTH)")
	fs.IntVar(&cfg.maxChildrenPerParent, "max-children-per-parent", maxChildren, "Maximum active children per parent actor (env BROKER_MAX_CHILDREN_PER_PARENT)")
	fs.IntVar(&cfg.maxGlobalActive, "max-global-active", maxGlobal, "Maximum active subagents globally (env BROKER_MAX_GLOBAL_ACTIVE)")
	fs.IntVar(&cfg.templateMemoryMB, "template-memory-mb", templateMemMB, "ActorTemplate memory limit ceiling in MiB for memory_mb request validation (env BROKER_TEMPLATE_MEMORY_MB)")
	fs.IntVar(&cfg.childTTLSeconds, "child-ttl-seconds", childTTL, "TTL in seconds before orphan/idle children are reaped (env BROKER_CHILD_TTL_SECONDS)")
	fs.StringVar(&cfg.llmRoute, "llm-route", envOr(getenv, "LLM_ROUTE", broker.LLMRouteDirectGemini), "Child LLM egress route: direct-gemini (env LLM_ROUTE)")
	fs.StringVar(&cfg.geminiAPIKeyCredentialURI, "gemini-api-key-credential-uri", envOr(getenv, "GEMINI_API_KEY_CREDENTIAL_URI", ""), "Substrate credential URI injected as x-goog-api-key for direct-gemini egress")
	fs.StringVar(&cfg.jjServerAudience, "jj-server-audience", envOr(getenv, "JJ_SERVER_AUDIENCE", substrate.DefaultJJServerAudience), "Actor JWT audience for jj-server/jj-meta egress rules")
	fs.StringVar(&cfg.defaultProject, "default-project", firstEnv(getenv, "DEFAULT_PROJECT", "JJ_SERVER_PROJECT"), "Default jj-server project ID when omitted in spawn requests")
	fs.StringVar(&cfg.defaultModel, "default-model", firstEnvOr(getenv, broker.DefaultModel, "DEFAULT_MODEL", "AGY_MODEL"), "Default Gemini model for spawned child actors")

	if err := fs.Parse(args); err != nil {
		return startupConfig{}, err
	}
	if _, err := broker.ParseOrchestratorMode(cfg.orchestratorMode); err != nil {
		return startupConfig{}, err
	}
	if _, err := broker.ParseLLMRoute(cfg.llmRoute); err != nil {
		return startupConfig{}, err
	}
	if broker.IsProModel(cfg.defaultModel) {
		return startupConfig{}, fmt.Errorf("DEFAULT_MODEL=%q is disallowed: pro models are not permitted (use %s)", cfg.defaultModel, broker.DefaultModel)
	}
	if strings.TrimSpace(cfg.geminiAPIKeyCredentialURI) != "" {
		if err := broker.ValidateCredentialURI(cfg.geminiAPIKeyCredentialURI); err != nil {
			return startupConfig{}, err
		}
	}
	if cfg.maxDepth < 0 || cfg.maxDepth > broker.HardMaxDepth {
		return startupConfig{}, fmt.Errorf("BROKER_MAX_DEPTH=%d out of range 0..%d", cfg.maxDepth, broker.HardMaxDepth)
	}
	if cfg.maxChildrenPerParent <= 0 {
		return startupConfig{}, fmt.Errorf("BROKER_MAX_CHILDREN_PER_PARENT=%d must be > 0", cfg.maxChildrenPerParent)
	}
	if cfg.maxGlobalActive <= 0 {
		return startupConfig{}, fmt.Errorf("BROKER_MAX_GLOBAL_ACTIVE=%d must be > 0", cfg.maxGlobalActive)
	}
	if cfg.templateMemoryMB <= 0 {
		return startupConfig{}, fmt.Errorf("BROKER_TEMPLATE_MEMORY_MB=%d must be > 0", cfg.templateMemoryMB)
	}
	if cfg.childTTLSeconds <= 0 {
		return startupConfig{}, fmt.Errorf("BROKER_CHILD_TTL_SECONDS=%d must be > 0", cfg.childTTLSeconds)
	}
	if cfg.agentdPort <= 0 || cfg.agentdPort > 65535 {
		return startupConfig{}, fmt.Errorf("SUBSTRATE_DEMO_AGENTD_PORT=%d out of range 1..65535", cfg.agentdPort)
	}
	for name, port := range map[string]int{
		"BROKER_SERVICE_PORT": cfg.brokerServicePort,
		"JJ_SERVER_PORT":      cfg.jjServerPort,
		"JJ_META_PORT":        cfg.jjMetaPort,
		"DIRECT_GEMINI_PORT":  cfg.directGeminiPort,
	} {
		if port <= 0 || port > 65535 {
			return startupConfig{}, fmt.Errorf("%s=%d out of range 1..65535", name, port)
		}
	}
	return cfg, nil
}

func buildVerifierConfig(cfg startupConfig) (broker.VerifierConfig, error) {
	mode, err := broker.ParseOrchestratorMode(cfg.orchestratorMode)
	if err != nil {
		return broker.VerifierConfig{}, err
	}
	issuer := strings.TrimSpace(cfg.actorJWTIssuer)
	caFile := strings.TrimSpace(cfg.actorJWTCAFile)
	switch mode {
	case broker.OrchestratorSubstrate:
		if issuer == "" {
			issuer = broker.DefaultActorIssuer
		}
		if caFile == "" && broker.IsSubstrateActorIssuer(issuer) {
			caFile = broker.DefaultActorCAFile
		}
	case broker.OrchestratorK8s:
		if broker.IsSubstrateActorIssuer(issuer) {
			issuer = ""
		}
		if broker.IsSubstrateCAFile(caFile) {
			caFile = ""
		}
	}

	tokenReviewURL := strings.TrimSpace(cfg.tokenReviewURL)
	allowedSAs := splitCSV(cfg.allowedSAs)
	if tokenReviewURL == "" && len(allowedSAs) > 0 {
		tokenReviewURL = "https://kubernetes.default.svc/apis/authentication.k8s.io/v1/tokenreviews"
	}

	saAud := strings.TrimSpace(cfg.saAudience)
	if saAud == "" {
		saAud = strings.TrimSpace(cfg.actorJWTAudience)
	}
	if saAud == "" {
		saAud = broker.DefaultActorAudience
	}

	return broker.VerifierConfig{
		OrchestratorMode:       mode,
		StrictStartup:          mode == broker.OrchestratorSubstrate && !cfg.substratePlaintext,
		ActorIssuer:            issuer,
		ActorAudience:          strings.TrimSpace(cfg.actorJWTAudience),
		ActorCAFile:            caFile,
		TokenReviewURL:         tokenReviewURL,
		TokenReviewCAFile:      strings.TrimSpace(cfg.k8sCAFile),
		OwnTokenFile:           strings.TrimSpace(cfg.k8sTokenFile),
		ServiceAccountAudience: saAud,
		AllowedServiceAccounts: allowedSAs,
	}, nil
}

func run(args []string, getenv func(string) string, logger *slog.Logger) error {
	cfg, err := parseStartupConfig(args, getenv)
	if err != nil {
		return err
	}

	vCfg, err := buildVerifierConfig(cfg)
	if err != nil {
		return fmt.Errorf("configuring verifier: %v", err)
	}
	verifier, err := broker.NewVerifier(vCfg)
	if err != nil {
		return fmt.Errorf("initializing verifier: %v", err)
	}

	subClient, err := substrate.Dial(substrate.DialOptions{
		Endpoint:      cfg.substrateEndpoint,
		CAFile:        cfg.substrateCAFile,
		TokenFile:     cfg.substrateTokenFile,
		Plaintext:     cfg.substratePlaintext,
		StrictStartup: !cfg.substratePlaintext,
	})
	if err != nil {
		return fmt.Errorf("dialing substrate: %v", err)
	}
	defer subClient.Close()

	routerIsHTTPS := strings.HasPrefix(strings.ToLower(strings.TrimSpace(cfg.routerURL)), "https://")
	routerCA := strings.TrimSpace(cfg.routerCAFile)
	if routerCA == "" {
		routerCA = strings.TrimSpace(cfg.substrateCAFile)
	}
	routerCert := strings.TrimSpace(cfg.routerCertFile)
	if !routerIsHTTPS {
		routerCA = ""
		routerCert = ""
	}
	runner, err := substrate.NewRouterClient(substrate.RouterConfig{
		RouterURL:      cfg.routerURL,
		TargetPort:     cfg.agentdPort,
		ClientCertFile: routerCert,
		CAFile:         routerCA,
		StrictStartup:  !cfg.substratePlaintext && routerIsHTTPS,
	})
	if err != nil {
		return fmt.Errorf("initializing atenet-router client: %v", err)
	}
	defer runner.Close()

	srv, err := broker.NewServer(broker.Config{
		Atespace:                  cfg.atespace,
		AgentTemplate:             cfg.agentTemplate,
		BrokerServiceHost:         cfg.brokerServiceHost,
		BrokerServicePort:         int32(cfg.brokerServicePort),
		BrokerAudience:            cfg.actorJWTAudience,
		JJServerAudience:          cfg.jjServerAudience,
		JJServerHost:              cfg.jjServerHost,
		JJServerPort:              int32(cfg.jjServerPort),
		JJMetaHost:                cfg.jjMetaHost,
		JJMetaPort:                int32(cfg.jjMetaPort),
		DirectGeminiHost:          cfg.directGeminiHost,
		DirectGeminiPort:          cfg.directGeminiPort,
		LLMRoute:                  cfg.llmRoute,
		GeminiAPIKeyCredentialURI: cfg.geminiAPIKeyCredentialURI,
		DefaultProject:            cfg.defaultProject,
		DefaultModel:              cfg.defaultModel,
		MaxDepth:                  cfg.maxDepth,
		MaxChildrenPerParent:      cfg.maxChildrenPerParent,
		MaxGlobalActive:           cfg.maxGlobalActive,
		TemplateMemoryMB:          cfg.templateMemoryMB,
		ChildTTL:                  time.Duration(cfg.childTTLSeconds) * time.Second,
		Verifier:                  verifier,
		Substrate:                 subClient,
		AgentRunner:               runner,
		Logger:                    logger,
	})
	if err != nil {
		return fmt.Errorf("initializing broker server: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reaperDone := srv.StartReaper(ctx)

	httpServer := &http.Server{
		Addr:              cfg.listenAddr,
		Handler:           srv,
		ReadHeaderTimeout: 15 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("starting demo-subagent-broker",
			"listen", cfg.listenAddr,
			"orchestrator_mode", cfg.orchestratorMode,
			"atespace", cfg.atespace,
			"template", cfg.agentTemplate,
			"max_depth", cfg.maxDepth,
			"max_children_per_parent", cfg.maxChildrenPerParent,
			"max_global_active", cfg.maxGlobalActive,
			"template_memory_mb", cfg.templateMemoryMB,
			"child_ttl_seconds", cfg.childTTLSeconds,
			"llm_route", cfg.llmRoute,
		)
		if serveErr := httpServer.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
			return
		}
		errCh <- nil
	}()

	select {
	case serveErr := <-errCh:
		stop()
		<-reaperDone
		return serveErr
	case <-ctx.Done():
		logger.Info("shutting down demo-subagent-broker")
		shutCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		err := httpServer.Shutdown(shutCtx)
		<-reaperDone
		return err
	}
}

func envOr(getenv func(string) string, key, def string) string {
	if v := strings.TrimSpace(getenv(key)); v != "" {
		return v
	}
	return def
}

func firstEnv(getenv func(string) string, keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

func firstEnvOr(getenv func(string) string, def string, keys ...string) string {
	if v := firstEnv(getenv, keys...); v != "" {
		return v
	}
	return def
}

func envIntOr(getenv func(string) string, key string, def int) int {
	if v := strings.TrimSpace(getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envIntStrict(getenv func(string) string, key string, def int) (int, error) {
	v := strings.TrimSpace(getenv(key))
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("invalid integer %s=%q: %v", key, v, err)
	}
	return n, nil
}

func envBoolOr(getenv func(string) string, key string, def bool) bool {
	if v := strings.TrimSpace(getenv(key)); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return def
}

func splitCSV(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
