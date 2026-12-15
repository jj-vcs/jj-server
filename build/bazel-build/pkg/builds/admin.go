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

package builds

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"jjserver.io/jjserver/build/bazel-build/pkg/auth"
)

// AdminHandler serves the bazel-build admin port:
//
//	GET  /healthz             liveness
//	GET  /readyz              readiness
//	GET  /statz               Stats as JSON (E8 reads resume_from_tag_ms here)
//	POST /admin/prewarm?tag=bazel-warm-<base12>[&n=60]
//	                          one pre-warm wave; needs a verified caller
//	POST /admin/reset-latencies
//	                          clear latency windows before a gate; needs a verified caller
func (s *Service) AdminHandler(v *auth.Verifier) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /statz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(s.Stats())
	})
	verified := func(w http.ResponseWriter, r *http.Request) bool {
		if v == nil {
			return true
		}
		h := r.Header.Get("Authorization")
		tok := ""
		if len(h) > 7 && strings.EqualFold(h[:7], "bearer ") {
			tok = h[7:]
		}
		if _, err := v.Verify(r.Context(), tok); err != nil {
			http.Error(w, "unauthenticated: "+err.Error(), http.StatusUnauthorized)
			return false
		}
		return true
	}
	mux.HandleFunc("POST /admin/reset-latencies", func(w http.ResponseWriter, r *http.Request) {
		if !verified(w, r) {
			return
		}
		s.ResetLatencies()
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("POST /admin/prewarm", func(w http.ResponseWriter, r *http.Request) {
		if !verified(w, r) {
			return
		}
		tag := r.URL.Query().Get("tag")
		if tag == "" {
			if p := r.URL.Query().Get("project"); p != "" {
				t, err := s.resolveTag(r.Context(), p, "")
				if err != nil {
					http.Error(w, err.Error(), http.StatusPreconditionFailed)
					return
				}
				tag = t
			}
		}
		n, _ := strconv.Atoi(r.URL.Query().Get("n"))
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Minute)
		defer cancel()
		res, err := s.Prewarm(ctx, tag, n)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(res)
	})
	return mux
}
