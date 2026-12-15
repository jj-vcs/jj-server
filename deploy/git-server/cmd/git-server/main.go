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
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"jjserver.io/jjserver/deploy/git-server/pkg/gitserver"
)

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func main() {
	var (
		listenAddr    string
		gitRoot       string
		gitBin        string
		httpBackend   string
		readyFile     string
		verifyTimeout time.Duration
		adminTimeout  time.Duration
	)
	flag.StringVar(&listenAddr, "listen", envOrDefault("GIT_SERVER_LISTEN", ":8080"), "HTTP listen address")
	flag.StringVar(&gitRoot, "git-root", envOrDefault("GIT_PROJECT_ROOT", gitserver.DefaultGitRoot), "Root directory for bare Git repositories")
	flag.StringVar(&gitBin, "git-bin", envOrDefault("GIT_BIN", "git"), "Path to git executable")
	flag.StringVar(&httpBackend, "http-backend", envOrDefault("GIT_HTTP_BACKEND", ""), "Path to git-http-backend executable (auto-detected if empty)")
	flag.StringVar(&readyFile, "ready-file", envOrDefault("GIT_SERVER_READY_FILE", ""), "Optional file to write bound listen address once ready")
	flag.DurationVar(&verifyTimeout, "verify-timeout", gitserver.DefaultVerifyTimeout, "Timeout for git rev-list/fsck verification")
	flag.DurationVar(&adminTimeout, "admin-timeout", gitserver.DefaultAdminTimeout, "Timeout for admin git commands")
	flag.Parse()

	logger := log.New(os.Stderr, "[git-server] ", log.LstdFlags|log.LUTC)
	srv, err := gitserver.New(gitserver.Config{
		GitRoot:        gitRoot,
		GitBin:         gitBin,
		GitHTTPBackend: httpBackend,
		VerifyTimeout:  verifyTimeout,
		AdminTimeout:   adminTimeout,
		Logger:         logger,
	})
	if err != nil {
		logger.Fatalf("init gitserver: %v", err)
	}

	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		logger.Fatalf("listen %s: %v", listenAddr, err)
	}

	if readyFile != "" {
		tmp := readyFile + ".tmp"
		if err := os.WriteFile(tmp, []byte(ln.Addr().String()+"\n"), 0o644); err != nil {
			logger.Fatalf("write ready file %s: %v", readyFile, err)
		}
		if err := os.Rename(tmp, readyFile); err != nil {
			logger.Fatalf("rename ready file %s: %v", readyFile, err)
		}
	}

	httpSrv := &http.Server{
		Handler:           srv,
		ReadHeaderTimeout: 30 * time.Second,
		ReadTimeout:       0, // Unlimited streaming for multi-GB 1.51M-commit packfiles.
		WriteTimeout:      0,
		IdleTimeout:       120 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		logger.Printf("listening on %s (git_root=%s)", ln.Addr().String(), gitRoot)
		if serveErr := httpSrv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		logger.Printf("shutting down gracefully...")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(shutdownCtx); err != nil {
			logger.Printf("shutdown error: %v", err)
		}
	case err := <-errCh:
		if err != nil {
			fmt.Fprintf(os.Stderr, "git-server serve error: %v\n", err)
			os.Exit(1)
		}
	}
}
