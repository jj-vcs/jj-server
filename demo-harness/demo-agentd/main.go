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

// Command demo-agentd is the static HTTP command runner embedded inside
// demo-harness agent images (demo and benchmark test harness; not core
// jj-server) for direct Agent Substrate execution over atenet-router.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func resolveListenAddr(getenv func(string) string) string {
	if addr := strings.TrimSpace(getenv("DEMO_AGENTD_ADDR")); addr != "" {
		return addr
	}
	port := DefaultPort
	if rawPort := strings.TrimSpace(getenv("DEMO_AGENTD_PORT")); rawPort != "" {
		if parsed, err := strconv.Atoi(rawPort); err == nil && parsed > 0 && parsed <= 65535 {
			port = parsed
		}
	}
	return fmt.Sprintf(":%d", port)
}

func resolveMaxOutputBytes(getenv func(string) string) int {
	if raw := strings.TrimSpace(getenv("DEMO_AGENTD_MAX_OUTPUT_BYTES")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return n
		}
	}
	return DefaultMaxOutputBytes
}

func main() {
	addr := resolveListenAddr(os.Getenv)
	trustBundle := os.Getenv("ATE_TRUST_BUNDLE")

	srv := NewServer(Config{
		ClientMode:     os.Getenv("JJ_SERVER_CLIENT_MODE"),
		DefaultWorkdir: os.Getenv("WORKSPACE_DIR"),
		MaxOutputBytes: resolveMaxOutputBytes(os.Getenv),
		TrustBundle:    trustBundle,
	})

	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Cancel(shutCtx)
		_ = httpSrv.Shutdown(shutCtx)
	}()

	log.Printf("demo-agentd listening on %s (client_mode=%s)", addr, srv.cfg.ClientMode)
	if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("demo-agentd server failed: %v", err)
	}
}
