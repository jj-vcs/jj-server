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

// Command bazel-build serves jjserver.build.v1.Builds on port 50056 (Section 5.4).
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"jjserver.io/jjserver/build/bazel-build/pkg/auth"
	"jjserver.io/jjserver/build/bazel-build/pkg/builds"
	"jjserver.io/jjserver/build/bazel-build/pkg/sandbox"
	"jjserver.io/jjserver/build/bazel-build/pkg/substrate"
	buildv1 "jjserver.io/jjserver/proto/gen/go/jjserver/build/v1"
	jjserverv1 "jjserver.io/jjserver/proto/gen/go/jjserver/v1"
)

func env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envBool(key string, def bool) bool {
	v, err := strconv.ParseBool(env(key, strconv.FormatBool(def)))
	if err != nil {
		return def
	}
	return v
}

func envInt(key string, def int) int {
	v, err := strconv.Atoi(env(key, strconv.Itoa(def)))
	if err != nil {
		return def
	}
	return v
}

func envDur(key string, def time.Duration) time.Duration {
	v, err := time.ParseDuration(env(key, def.String()))
	if err != nil {
		return def
	}
	return v
}

// dialService dials an in-cluster gRPC service with a projected token.
// URLs starting with `https://` use TLS with caFile; `http://` is plaintext.
func dialService(url, caFile, tokenFile string) (*grpc.ClientConn, error) {
	target := url
	var opts []grpc.DialOption
	switch {
	case strings.HasPrefix(url, "https://"):
		target = strings.TrimPrefix(url, "https://")
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if caFile != "" {
			pem, err := os.ReadFile(caFile)
			if err != nil {
				return nil, err
			}
			pool := x509.NewCertPool()
			pool.AppendCertsFromPEM(pem)
			tlsCfg.RootCAs = pool
		}
		opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	default:
		target = strings.TrimPrefix(url, "http://")
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	if tokenFile != "" {
		opts = append(opts, grpc.WithPerRPCCredentials(&auth.FileTokenCredentials{Path: tokenFile, RequireTLS: strings.HasPrefix(url, "https://")}))
	}
	return grpc.NewClient("dns:///"+target, opts...)
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)
	if err := run(logger); err != nil {
		logger.Error("bazel-build exited", "err", err)
		os.Exit(1)
	}
}

func firstEnv(keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

func parseOrchestratorMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "substrate":
		return "substrate", nil
	case "k8s":
		return "k8s", nil
	default:
		return "", fmt.Errorf("invalid ORCHESTRATOR_MODE %q (expected \"k8s\" or \"substrate\")", raw)
	}
}

func validateSubstrateMode(raw string) error {
	switch strings.TrimSpace(raw) {
	case "", "grpc":
		return nil
	default:
		return fmt.Errorf("invalid SUBSTRATE_MODE %q (only \"grpc\" is supported)", raw)
	}
}

func isSubstrateIssuer(issuer string) bool {
	trimmed := strings.TrimRight(strings.TrimSpace(issuer), "/")
	if trimmed == "" {
		return false
	}
	u, err := url.Parse(trimmed)
	host := ""
	if err == nil && u.Host != "" {
		host = strings.ToLower(u.Hostname())
	} else {
		host = strings.ToLower(strings.Split(strings.TrimPrefix(strings.TrimPrefix(trimmed, "https://"), "http://"), "/")[0])
		if i := strings.IndexByte(host, ':'); i >= 0 {
			host = host[:i]
		}
	}
	host = strings.TrimSuffix(host, ".")
	return host == "ate-system.svc" ||
		strings.HasSuffix(host, ".ate-system.svc") ||
		strings.HasSuffix(host, ".ate-system.svc.cluster.local")
}

func isSubstrateCAFile(p string) bool {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return false
	}
	cleaned := filepath.Clean(trimmed)
	return cleaned == "/run/servicedns-ca/trust-bundle.pem" ||
		cleaned == "/run/servicedns-ca" ||
		strings.HasPrefix(cleaned, "/run/servicedns-ca/")
}

func buildAuthConfig(authMode, k8sAPI, k8sCA, k8sToken string) (auth.Config, error) {
	mode, err := parseOrchestratorMode(authMode)
	if err != nil {
		return auth.Config{}, err
	}
	actorIssuer := firstEnv("ACTOR_JWT_ISSUER")
	actorCA := firstEnv("ACTOR_JWT_CA_CERT_PATH", "ACTOR_JWT_CA_FILE")
	switch mode {
	case "k8s":
		if isSubstrateIssuer(actorIssuer) {
			actorIssuer = ""
		}
		if isSubstrateCAFile(actorCA) {
			actorCA = ""
		}
	case "substrate":
		if actorIssuer == "" {
			actorIssuer = "https://idp.ate-system.svc"
		}
		if actorCA == "" && isSubstrateIssuer(actorIssuer) {
			actorCA = "/run/servicedns-ca/trust-bundle.pem"
		}
	}
	return auth.Config{
		ActorIssuer:            actorIssuer,
		ActorAudience:          env("ACTOR_JWT_AUDIENCE", "jj-server"),
		ActorCAFile:            actorCA,
		TokenReviewURL:         env("TOKEN_REVIEW_URL", k8sAPI+"/apis/authentication.k8s.io/v1/tokenreviews"),
		TokenReviewCAFile:      k8sCA,
		OwnTokenFile:           k8sToken,
		ServiceAccountAudience: env("SERVICE_ACCOUNT_AUDIENCE", "jj-server"),
		AllowedServiceAccounts: strings.Split(env("ALLOWED_SERVICE_ACCOUNTS", "jj-server-system/jj-server-operator,jj-server-system/seed"), ","),
		Permissive:             env("AUTH_MODE", "strict") == "permissive",
	}, nil
}

func run(logger *slog.Logger) error {
	orchestratorMode, err := parseOrchestratorMode(os.Getenv("ORCHESTRATOR_MODE"))
	if err != nil {
		return err
	}
	backendKind, err := sandbox.ParseBackendKind(os.Getenv("ORCHESTRATOR_BACKEND"))
	if err != nil {
		return err
	}
	if err := validateSubstrateMode(os.Getenv("SUBSTRATE_MODE")); err != nil {
		return err
	}

	cfg := builds.DefaultConfig()
	cfg.Atespace = env("BUILDER_ATESPACE", cfg.Atespace)
	cfg.Template = env("BUILDER_TEMPLATE", cfg.Template)
	cfg.Capacity = envInt("BUILDER_POOL_CAPACITY", cfg.Capacity)
	cfg.RequireMirror = envBool("REQUIRE_MIRROR_TREE", cfg.RequireMirror)
	cfg.WarmTimeout = envDur("WARM_TIMEOUT", cfg.WarmTimeout)
	cfg.BuildTimeout = envDur("BUILD_TIMEOUT", cfg.BuildTimeout)
	cfg.PrewarmAfterWarm = envBool("PREWARM_AFTER_WARM", false)
	cfg.ColdBuildersAllowed = backendKind == sandbox.BackendK8s

	if backendKind == sandbox.BackendSubstrate {
		policyPath := env("BUILDER_EGRESS_POLICY_FILE", "/etc/bazel-build/builder-egress-policy.json")
		policy, err := os.ReadFile(policyPath)
		if err != nil {
			return fmt.Errorf("read builder egress policy: %w", err)
		}
		cfg.EgressPolicyJSON = policy
	} else if policyPath := firstEnv("BUILDER_EGRESS_POLICY_FILE"); policyPath != "" {
		policy, err := os.ReadFile(policyPath)
		if err != nil {
			return fmt.Errorf("read builder egress policy: %w", err)
		}
		cfg.EgressPolicyJSON = policy
	}

	saToken := env("JJ_SERVER_TOKEN_FILE", "/var/run/secrets/tokens/jj-server")
	k8sToken := env("K8S_TOKEN_FILE", sandbox.DefaultK8sTokenFile)
	k8sCA := env("K8S_CA_FILE", sandbox.DefaultK8sCAFile)
	k8sAPI := env("K8S_API_SERVER", sandbox.DefaultK8sAPIServer)

	authCfg, err := buildAuthConfig(orchestratorMode, k8sAPI, k8sCA, k8sToken)
	if err != nil {
		return err
	}
	verifier, err := auth.NewVerifier(authCfg)
	if err != nil {
		return err
	}

	var sb sandbox.Backend
	var bd builds.Buildd
	switch backendKind {
	case sandbox.BackendK8s:
		nodeSelector, err := sandbox.ParseNodeSelector(os.Getenv("K8S_SANDBOX_NODE_SELECTOR"))
		if err != nil {
			return err
		}
		sandboxNS := env("K8S_SANDBOX_NAMESPACE", cfg.Atespace)
		cfg.Atespace = sandboxNS
		k8sBackend, err := sandbox.NewK8sBackend(sandbox.K8sConfig{
			APIServer:          firstEnv("K8S_API_SERVER", "KUBERNETES_API_SERVER"),
			Namespace:          sandboxNS,
			CAFile:             k8sCA,
			TokenFile:          k8sToken,
			BuilderImage:       firstEnv("K8S_SANDBOX_BUILDER_IMAGE", "BUILDER_IMAGE"),
			BuilderPort:        envInt("K8S_SANDBOX_BUILDER_PORT", sandbox.DefaultBuilderPort),
			ServiceAccount:     env("K8S_SANDBOX_SERVICE_ACCOUNT", sandbox.DefaultBuilderServiceAccount),
			TokenAudience:      env("K8S_SANDBOX_TOKEN_AUDIENCE", sandbox.DefaultTokenAudience),
			RuntimeClassName:   firstEnv("K8S_SANDBOX_RUNTIME_CLASS"),
			NodeSelector:       nodeSelector,
			JJServerURL:        firstEnv("K8S_SANDBOX_JJ_SERVER_URL", "JJ_SERVER_URL"),
			DisableRBE:         envBool("K8S_SANDBOX_DISABLE_RBE", false),
			UseAgentSandboxCRD: envBool("K8S_SANDBOX_USE_AGENT_SANDBOX_CRD", false),
			UseSandboxClaim:    envBool("K8S_SANDBOX_USE_SANDBOX_CLAIM", false),
			CRDGroup:           firstEnv("K8S_SANDBOX_CRD_GROUP"),
			CRDVersion:         firstEnv("K8S_SANDBOX_CRD_VERSION"),
			CRDPlural:          firstEnv("K8S_SANDBOX_CRD_PLURAL"),
			TemplateName:       firstEnv("K8S_SANDBOX_TEMPLATE_NAME"),
			StrictStartup:      true,
		})
		if err != nil {
			return err
		}
		sb = k8sBackend
		podBuildd, err := builds.NewK8sPodBuildd(k8sBackend)
		if err != nil {
			return err
		}
		bd = podBuildd

	case sandbox.BackendSubstrate:
		g, err := substrate.DialGRPC(substrate.GRPCConfig{
			Endpoint:      env("SUBSTRATE_ENDPOINT", "api.ate-system.svc:443"),
			CAFile:        env("SUBSTRATE_CA_FILE", "/run/servicedns-ca/trust-bundle.pem"),
			TokenFile:     env("SUBSTRATE_TOKEN_FILE", "/var/run/secrets/tokens/ate-api"),
			StrictStartup: true,
		})
		if err != nil {
			return err
		}
		defer g.Close()
		sb = g
		routerBD, err := builds.NewRouterBuildd(
			env("ROUTER_URL", "https://atenet-router.ate-system.svc"),
			env("ROUTER_HOST", "bazel-buildd"),
			env("ROUTER_CA_FILE", "/run/servicedns-ca/trust-bundle.pem"),
			env("ROUTER_TOKEN_FILE", ""),
		)
		if err != nil {
			return err
		}
		if certFile := env("ROUTER_CLIENT_CERT_FILE", ""); certFile != "" {
			if err := routerBD.SetClientCertBundle(certFile); err != nil {
				return err
			}
		}
		if port := envInt("ROUTER_TARGET_PORT", 0); port > 0 {
			if err := routerBD.SetTargetPort(port); err != nil {
				return err
			}
		}
		bd = routerBD
	}

	jjAdminURL := env("JJ_SERVER_ADMIN_URL", "http://jj-server-admin.jj-server-system.svc.cluster.local:50052")
	jjServerCA := env("JJ_SERVER_CA_FILE", "")
	adminConn, err := dialService(jjAdminURL, jjServerCA, saToken)
	if err != nil {
		return err
	}
	defer adminConn.Close()

	commitTokenTTL := envDur("COMMIT_TOKEN_TTL", 30*time.Minute)
	var commitTokens auth.CommitTokenMinter
	switch {
	case env("COMMIT_TOKEN_SECRET", "") != "":
		commitTokens, err = auth.NewHMACCommitTokenMinter(
			[]byte(env("COMMIT_TOKEN_SECRET", "")),
			commitTokenTTL,
			"system:serviceaccount:jj-server-system:bazel-build",
		)
		if err != nil {
			return fmt.Errorf("init COMMIT_TOKEN_SECRET minter: %w", err)
		}
	case env("COMMIT_TOKEN_SECRET_FILE", "") != "":
		commitTokens, err = auth.NewHMACCommitTokenMinterFromFile(
			env("COMMIT_TOKEN_SECRET_FILE", ""),
			commitTokenTTL,
			"system:serviceaccount:jj-server-system:bazel-build",
		)
		if err != nil {
			return fmt.Errorf("init COMMIT_TOKEN_SECRET_FILE minter: %w", err)
		}
	case envBool("COMMIT_TOKEN_MINT_VIA_ADMIN", false):
		commitTokens, err = auth.NewAdminCommitTokenMinter(jjAdminURL, jjServerCA, saToken, commitTokenTTL)
		if err != nil {
			return fmt.Errorf("init admin commit token minter: %w", err)
		}
	}

	var meta *builds.MetaRecorder
	if url := env("JJ_META_URL", "http://jj-meta.jj-server-system.svc.cluster.local:50053"); url != "none" {
		metaConn, err := dialService(url, env("JJ_META_CA_FILE", ""), saToken)
		if err != nil {
			return err
		}
		defer metaConn.Close()
		meta = builds.NewMetaRecorder(jjserverv1.NewProvenanceClient(metaConn), logger, 4096, 8, envInt("JJ_META_ATTEMPTS", 8), 500*time.Millisecond)
	} else {
		meta = builds.NewMetaRecorder(nil, logger, 1, 0, 0, 0)
	}

	var resolver builds.WarmTagResolver
	if ns := env("JJREPOSITORY_NAMESPACE", "jj-server-system"); ns != "none" {
		resolver, err = builds.NewJjRepositoryResolver(k8sAPI, ns, k8sCA, k8sToken)
		if err != nil {
			return err
		}
	}

	svc := builds.NewService(cfg, builds.Deps{
		Sandbox:      sb,
		Buildd:       bd,
		Mirror:       builds.AdminMirrorer{Client: jjserverv1.NewAdminClient(adminConn)},
		CommitTokens: commitTokens,
		Meta:         meta,
		Resolver:     resolver,
		Logger:       logger,
	})

	grpcSrv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(verifier.UnaryInterceptor),
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 30 * time.Second}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
	)
	buildv1.RegisterBuildsServer(grpcSrv, svc)
	hs := health.NewServer()
	hs.SetServingStatus("jjserver.build.v1.Builds", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(grpcSrv, hs)

	lis, err := net.Listen("tcp", env("LISTEN_ADDR", ":50056"))
	if err != nil {
		return err
	}
	adminSrv := &http.Server{Addr: env("ADMIN_LISTEN_ADDR", ":8081"), Handler: svc.AdminHandler(verifier), ReadHeaderTimeout: 10 * time.Second}

	errc := make(chan error, 2)
	go func() { errc <- grpcSrv.Serve(lis) }()
	go func() {
		if err := adminSrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()
	// Superseded tags whose last builder ended on the other replica still
	// need a GC pass here.
	go func() {
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for range t.C {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			svc.Tags().GC(ctx)
			cancel()
		}
	}()
	logger.Info("bazel-build serving", "grpc", lis.Addr().String(), "admin", adminSrv.Addr, "capacity", cfg.Capacity, "atespace", cfg.Atespace, "orchestrator_mode", orchestratorMode, "orchestrator_backend", backendKind)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	select {
	case err := <-errc:
		return err
	case <-sig:
	}
	hs.Shutdown()
	// In-flight builds finish and delete their actors before the pod stops;
	// terminationGracePeriodSeconds in the Deployment is larger than this.
	ctx, cancel := context.WithTimeout(context.Background(), envDur("SHUTDOWN_GRACE", 5*time.Minute))
	defer cancel()
	_ = adminSrv.Shutdown(ctx)
	stopped := make(chan struct{})
	go func() { grpcSrv.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-ctx.Done():
		grpcSrv.Stop()
	}
	meta.Flush()
	return nil
}
