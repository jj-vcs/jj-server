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

package bench

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func newTestK8sClient(t *testing.T, srv *httptest.Server) *K8sClient {
	t.Helper()
	c, err := NewK8sClient(K8sClientConfig{BaseURL: srv.URL, BearerToken: "tok", HTTPClient: srv.Client()})
	if err != nil {
		t.Fatalf("NewK8sClient: %v", err)
	}
	return c
}

func stubK8sSleep(t *testing.T) *[]time.Duration {
	t.Helper()
	var slept []time.Duration
	orig := k8sRESTSleep
	k8sRESTSleep = func(_ context.Context, d time.Duration) error {
		slept = append(slept, d)
		return nil
	}
	t.Cleanup(func() { k8sRESTSleep = orig })
	return &slept
}

func TestK8sClientCreatePodRetriesAPFThrottling(t *testing.T) {
	slept := stubK8sSleep(t)
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/namespaces/ns/pods" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		if n := calls.Add(1); n <= 2 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte("Too many requests, please try again later."))
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	if err := newTestK8sClient(t, srv).CreatePod(context.Background(), "ns", map[string]any{"kind": "Pod"}); err != nil {
		t.Fatalf("CreatePod after throttling: %v", err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("calls = %d, want 3", got)
	}
	if len(*slept) != 2 {
		t.Fatalf("sleeps = %v, want 2", *slept)
	}
	for _, d := range *slept {
		if d < time.Second {
			t.Fatalf("sleep %v ignored Retry-After: 1", d)
		}
	}
}

func TestK8sClientPersistentThrottlingGivesUp(t *testing.T) {
	stubK8sSleep(t)
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()

	err := newTestK8sClient(t, srv).CreatePod(context.Background(), "ns", map[string]any{})
	var apiErr *K8sAPIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("err = %v, want HTTP 429 K8sAPIError", err)
	}
	if got := calls.Load(); got != k8sRESTMaxAttempts {
		t.Fatalf("calls = %d, want %d", got, k8sRESTMaxAttempts)
	}
}

func TestK8sClientDoesNotRetryNonIdempotent5xxOrClientErrors(t *testing.T) {
	stubK8sSleep(t)
	for _, tc := range []struct {
		name   string
		status int
		post   bool
		want   int32
	}{
		{"post-500-not-retried", http.StatusInternalServerError, true, 1},
		{"post-409-not-retried", http.StatusConflict, true, 1},
		{"get-404-not-retried", http.StatusNotFound, false, 1},
		{"get-503-retried", http.StatusServiceUnavailable, false, k8sRESTMaxAttempts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				w.WriteHeader(tc.status)
			}))
			defer srv.Close()
			c := newTestK8sClient(t, srv)
			var err error
			if tc.post {
				err = c.CreatePod(context.Background(), "ns", map[string]any{})
			} else {
				_, err = c.GetPod(context.Background(), "ns", "p")
			}
			if err == nil {
				t.Fatalf("expected error for HTTP %d", tc.status)
			}
			if got := calls.Load(); got != tc.want {
				t.Fatalf("calls = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestK8sRetryDelayBounds(t *testing.T) {
	for attempt := 0; attempt < 20; attempt++ {
		d := k8sRetryDelay(attempt, 0)
		if d < k8sRESTBackoffBase/2 || d > k8sRESTBackoffCap {
			t.Fatalf("attempt %d: delay %v out of bounds", attempt, d)
		}
	}
	if d := k8sRetryDelay(0, 3*time.Second); d != 3*time.Second {
		t.Fatalf("Retry-After not honored: %v", d)
	}
}
