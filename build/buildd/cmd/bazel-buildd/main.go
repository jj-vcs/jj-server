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

// Command bazel-buildd runs the HTTP build daemon inside jj-server-builder actors.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"jjserver.io/jjserver/build/buildd/pkg/server"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg := server.Config{
		ListenAddr:         envOrDefault("BUILDD_LISTEN_ADDR", server.DefaultListenAddr),
		Workspace:          envOrDefault("BUILDD_WORKSPACE", server.DefaultWorkspace),
		JJBin:              envOrDefault("JJ_BIN", server.DefaultJJBin),
		BazelBin:           envOrDefault("BAZEL_BIN", server.DefaultBazelBin),
		BEPFile:            envOrDefault("BUILDD_BEP_FILE", server.DefaultBEPFile),
		JJServerURL:        envOrDefaultAllowEmpty("JJ_SERVER_URL", server.DefaultJJServerURL),
		BESResultsURL:      envOrDefaultAllowEmpty("BES_RESULTS_URL", server.DefaultBESResultsURL),
		RBETokenFile:       envOrDefaultAllowEmpty("BUILDD_RBE_TOKEN_FILE", ""),
		RBECredHelper:      envOrDefault("BUILDD_RBE_CRED_HELPER", server.DefaultRBECredHelper),
		DisableRBE:         envBool("BUILDD_DISABLE_RBE", false),
		RequireCommitToken: envBool("BUILDD_REQUIRE_COMMIT_TOKEN", false),
		Logger:             logger,
	}

	flag.StringVar(&cfg.ListenAddr, "addr", cfg.ListenAddr, "HTTP listen address (env BUILDD_LISTEN_ADDR)")
	flag.StringVar(&cfg.Workspace, "workspace", cfg.Workspace, "Workspace checkout directory (env BUILDD_WORKSPACE)")
	flag.StringVar(&cfg.JJBin, "jj-bin", cfg.JJBin, "Path to jj-lite CLI binary (env JJ_BIN)")
	flag.StringVar(&cfg.BazelBin, "bazel-bin", cfg.BazelBin, "Path to bazel binary (env BAZEL_BIN)")
	flag.StringVar(&cfg.BEPFile, "bep-file", cfg.BEPFile, "Bazel Build Event Protocol JSON file path (env BUILDD_BEP_FILE)")
	flag.StringVar(&cfg.JJServerURL, "server", cfg.JJServerURL, "Default jj-server gRPC URL (env JJ_SERVER_URL)")
	flag.StringVar(&cfg.BESResultsURL, "bes-results-url", cfg.BESResultsURL, "bazel-build Portal invocation base URL (env BES_RESULTS_URL)")
	flag.StringVar(&cfg.RBETokenFile, "rbe-token-file", cfg.RBETokenFile, "Path to projected Bearer JWT file for RBE/RemoteAsset in k8s mode (env BUILDD_RBE_TOKEN_FILE)")
	flag.StringVar(&cfg.RBECredHelper, "rbe-cred-helper", cfg.RBECredHelper, "Path to Bazel credential helper binary (env BUILDD_RBE_CRED_HELPER)")
	flag.BoolVar(&cfg.DisableRBE, "disable-rbe", cfg.DisableRBE, "Omit --config=rbe and --remote_instance_name flags for offline/local tests (env BUILDD_DISABLE_RBE)")
	flag.BoolVar(&cfg.RequireCommitToken, "require-commit-token", cfg.RequireCommitToken, "Reject /warm and /build requests without X-JJ-Server-Commit-Token (env BUILDD_REQUIRE_COMMIT_TOKEN)")
	flag.Parse()

	srv := server.New(cfg)
	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      0, // Warm-up and large builds can run up to 3600s.
		IdleTimeout:       120 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("starting bazel-buildd",
			"addr", cfg.ListenAddr,
			"workspace", cfg.Workspace,
			"jj_bin", cfg.JJBin,
			"bazel_bin", cfg.BazelBin,
			"bep_file", cfg.BEPFile,
			"jj_server_url", cfg.JJServerURL,
			"bes_results_url", cfg.BESResultsURL,
			"disable_rbe", cfg.DisableRBE,
		)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error("HTTP server failed", "err", err)
			os.Exit(1)
		}
	case <-ctx.Done():
		logger.Info("shutting down bazel-buildd")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(shutdownCtx); err != nil {
			logger.Error("graceful shutdown failed", "err", err)
			os.Exit(1)
		}
	}
}

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envOrDefaultAllowEmpty(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return strings.TrimSpace(v)
	}
	return def
}

func envBool(key string, def bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}
