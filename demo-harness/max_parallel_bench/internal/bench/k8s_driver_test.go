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
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestK8sDriverManifestAndNetworkPolicy(t *testing.T) {
	k8s, err := NewK8sClient(K8sClientConfig{BaseURL: "http://127.0.0.1:1", HTTPClient: http.DefaultClient})
	if err != nil {
		t.Fatalf("NewK8sClient: %v", err)
	}
	if _, err := NewK8sDriver(K8sDriverConfig{K8s: k8s, AgentNamespace: "ate-system"}); err == nil {
		t.Fatal("expected K8sDriver to reject ate-system namespace")
	}

	drv, err := NewK8sDriver(K8sDriverConfig{
		K8s:              k8s,
		AgentNamespace:   "jj-server-agents",
		SystemNamespace:  "jj-server-system",
		ServiceAccount:   "jj-server-agent",
		RuntimeClassName: "gvisor",
		NodeSelector:     map[string]string{"sandbox.gke.io/runtime": "gvisor"},
		Tolerations:      []TolerationSpec{{Key: "jj-server/pool", Operator: "Equal", Value: "build", Effect: "NoSchedule"}},
		CPURequest:       "500m",
		MemoryRequest:    "512Mi",
		CPULimit:         "1000m",
		MemoryLimit:      "1536Mi",
		WaveLabel:        "mpb-test",
	})
	if err != nil {
		t.Fatalf("NewK8sDriver: %v", err)
	}
	if drv.Mode() != TrackK8s {
		t.Fatalf("Mode=%q want %q", drv.Mode(), TrackK8s)
	}
	if drv.ControlPlaneClient() != ControlPlaneK8sREST {
		t.Fatalf("ControlPlaneClient=%q want %q", drv.ControlPlaneClient(), ControlPlaneK8sREST)
	}

	pod := drv.BuildPodManifest(WorkerRequest{
		Name:      "mpb-k8s-w0001",
		WaveLabel: "stage-c50",
		Labels: map[string]string{
			"jj-server/bench-wave": "attempted-override",
			"custom-label":         "preserved",
		},
		Image:  "us-central1-docker.pkg.dev/my-gcp-project/jj-server/demo-agent-jj:v0.1.0",
		Script: "echo ok",
	})
	rawPod, _ := json.Marshal(pod)
	podStr := string(rawPod)
	for _, want := range []string{
		`"runtimeClassName":"gvisor"`,
		`"sandbox.gke.io/runtime"`,
		`"cpu":"500m"`,
		`"memory":"512Mi"`,
		`"audience":"jj-server"`,
		`"JJ_SERVER_CLIENT_MODE"`,
		`"JJ_SERVER_VFS_JJ_CLIENT"`,
		`"/usr/local/bin/entrypoint.sh","bash","-c"`,
	} {
		if !strings.Contains(podStr, want) {
			t.Errorf("Pod manifest missing %s:\n%s", want, podStr)
		}
	}
	if strings.Contains(podStr, "bash\",\"-lc\"") {
		t.Errorf("Pod manifest must use non-login bash -c, not -lc")
	}
	if strings.Contains(strings.ToLower(podStr), "ate-system") {
		t.Errorf("Track 1 Pod manifest must contain zero ate-system references")
	}

	np := BuildWaveNetworkPolicy("jj-server-agents", "mpb-test-egress", "mpb-test", "jj-server-system")
	rawNP, _ := json.Marshal(np)
	npStr := string(rawNP)
	if strings.Contains(npStr, "ate-system") || strings.Contains(npStr, "8980") || strings.Contains(npStr, "50056") {
		t.Errorf("Track 1 bazel.enabled=false NetworkPolicy leaked forbidden egress: %s", npStr)
	}

	// Verify Pod label "jj-server/bench-wave" ALWAYS matches BuildWaveNetworkPolicy's selector
	// even when req.WaveLabel or req.Labels differ from d.cfg.WaveLabel.
	podMeta := pod["metadata"].(map[string]any)
	podLabels := podMeta["labels"].(map[string]string)
	npSpec := np["spec"].(map[string]any)
	npSelector := npSpec["podSelector"].(map[string]any)
	npMatchLabels := npSelector["matchLabels"].(map[string]string)
	if podLabels["jj-server/bench-wave"] != npMatchLabels["jj-server/bench-wave"] {
		t.Fatalf("pod jj-server/bench-wave=%q does not match NetworkPolicy selector %q",
			podLabels["jj-server/bench-wave"], npMatchLabels["jj-server/bench-wave"])
	}
	if podLabels["jj-server/bench-stage"] != "stage-c50" {
		t.Fatalf("pod jj-server/bench-stage=%q want %q", podLabels["jj-server/bench-stage"], "stage-c50")
	}
	if podLabels["custom-label"] != "preserved" {
		t.Fatalf("pod custom-label=%q want preserved", podLabels["custom-label"])
	}
}

func TestK8sDriverSkipNetworkPolicyNeverClaimsPolicyVerified(t *testing.T) {
	nowNs := time.Now().Add(20 * time.Millisecond).UnixNano()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/jj-server-agents":
			_, _ = w.Write([]byte(`{"metadata":{"name":"jj-server-agents"}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/namespaces/jj-server-agents/pods":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/log"):
			_, _ = fmt.Fprintf(w, "entrypoint.sh: client_mode=jj bin=/usr/local/bin/jj-client\nBENCH_BOOT_NS=%d\n", nowNs)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/jj-server-agents/pods/"):
			_, _ = w.Write([]byte(`{"metadata":{"name":"mpb-skip-np"},"spec":{"nodeName":"gke-build-node-1"},"status":{"phase":"Succeeded","containerStatuses":[{"name":"guest","state":{"terminated":{"exitCode":0,"reason":"Completed"}}}]}}`))
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/jj-server-agents/pods/"):
			_, _ = w.Write([]byte(`{}`))
		default:
			http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	k8s, err := NewK8sClient(K8sClientConfig{BaseURL: srv.URL, HTTPClient: srv.Client()})
	if err != nil {
		t.Fatalf("NewK8sClient: %v", err)
	}
	drv, err := NewK8sDriver(K8sDriverConfig{
		K8s:               k8s,
		AgentNamespace:    "jj-server-agents",
		SystemNamespace:   "jj-server-system",
		WaveLabel:         "skip-np-wave",
		SkipNetworkPolicy: true,
		PollInterval:      10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewK8sDriver: %v", err)
	}
	if err := drv.Prepare(context.Background()); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	out := drv.Run(context.Background(), WorkerRequest{
		Name:   "mpb-skip-np",
		Image:  "agent-jj:test",
		Script: "true",
	})
	if out.Err != nil {
		t.Fatalf("Run: %v", out.Err)
	}
	if out.PolicyVerified {
		t.Fatal("SkipNetworkPolicy=true must NEVER claim PolicyVerified=true")
	}
	if !strings.Contains(out.PolicyDetail, "skipped") {
		t.Fatalf("unexpected PolicyDetail=%q", out.PolicyDetail)
	}
}

func TestK8sDriverEndToEndMockREST(t *testing.T) {
	var (
		mu       sync.Mutex
		pods     = make(map[string]int)
		nps      = make(map[string]bool)
		deletedP = make(map[string]bool)
		deletedN = make(map[string]bool)
	)
	nowNs := time.Now().Add(50 * time.Millisecond).UnixNano()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/jj-server-agents":
			_, _ = w.Write([]byte(`{"metadata":{"name":"jj-server-agents"}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/apis/networking.k8s.io/v1/namespaces/jj-server-agents/networkpolicies":
			var obj struct {
				Metadata struct{ Name string } `json:"metadata"`
			}
			_ = json.NewDecoder(r.Body).Decode(&obj)
			nps[obj.Metadata.Name] = true
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/apis/networking.k8s.io/v1/namespaces/jj-server-agents/networkpolicies/"):
			name := strings.TrimPrefix(r.URL.Path, "/apis/networking.k8s.io/v1/namespaces/jj-server-agents/networkpolicies/")
			if !nps[name] {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			_, _ = w.Write([]byte(`{"metadata":{"name":"` + name + `"}}`))
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/apis/networking.k8s.io/v1/namespaces/jj-server-agents/networkpolicies/"):
			name := strings.TrimPrefix(r.URL.Path, "/apis/networking.k8s.io/v1/namespaces/jj-server-agents/networkpolicies/")
			deletedN[name] = true
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/namespaces/jj-server-agents/pods":
			var obj struct {
				Metadata struct{ Name string } `json:"metadata"`
			}
			_ = json.NewDecoder(r.Body).Decode(&obj)
			pods[obj.Metadata.Name] = 0
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/log"):
			_, _ = fmt.Fprintf(w, "entrypoint.sh: client_mode=jj bin=/usr/local/bin/jj-client\nBENCH_BOOT_NS=%d\n===BENCH_JSON_BEGIN===\n{\"ok\":true}\n===BENCH_JSON_END===\n", nowNs)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/jj-server-agents/pods/"):
			name := strings.TrimPrefix(r.URL.Path, "/api/v1/namespaces/jj-server-agents/pods/")
			pods[name]++
			if strings.Contains(name, "unsched") {
				_, _ = w.Write([]byte(`{"metadata":{"name":"` + name + `"},"status":{"phase":"Pending","conditions":[{"type":"PodScheduled","status":"False","reason":"Unschedulable","message":"0/20 nodes available: Insufficient cpu"}]}}`))
				return
			}
			if pods[name] == 1 {
				_, _ = w.Write([]byte(`{"metadata":{"name":"` + name + `"},"spec":{"nodeName":"gke-build-node-1"},"status":{"phase":"Running"}}`))
				return
			}
			_, _ = w.Write([]byte(`{"metadata":{"name":"` + name + `"},"spec":{"nodeName":"gke-build-node-1"},"status":{"phase":"Succeeded","containerStatuses":[{"name":"guest","state":{"terminated":{"exitCode":0,"reason":"Completed"}}}]}}`))
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/jj-server-agents/pods/"):
			name := strings.TrimPrefix(r.URL.Path, "/api/v1/namespaces/jj-server-agents/pods/")
			deletedP[name] = true
			_, _ = w.Write([]byte(`{}`))
		default:
			http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	k8s, err := NewK8sClient(K8sClientConfig{
		BaseURL:     srv.URL,
		BearerToken: "test-token",
		HTTPClient:  srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewK8sClient: %v", err)
	}
	drv, err := NewK8sDriver(K8sDriverConfig{
		K8s:                 k8s,
		AgentNamespace:      "jj-server-agents",
		SystemNamespace:     "jj-server-system",
		WaveLabel:           "unit-wave",
		PollInterval:        10 * time.Millisecond,
		SchedulingFailAfter: 40 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewK8sDriver: %v", err)
	}
	if err := drv.Prepare(context.Background()); err != nil {
		t.Fatalf("Prepare: %v", err)
	}

	out := drv.Run(context.Background(), WorkerRequest{
		Name:   "mpb-k8s-ok",
		Image:  "agent-jj:test",
		Script: "true",
	})
	if out.Err != nil {
		t.Fatalf("Run ok pod failed: %v", out.Err)
	}
	if !out.PolicyVerified || out.ScheduledNode != "gke-build-node-1" || !VerifyEntrypointLog(out.CombinedOutput) {
		t.Fatalf("unexpected outcome: %+v", out)
	}

	unsched := drv.Run(context.Background(), WorkerRequest{
		Name:   "mpb-k8s-unsched",
		Image:  "agent-jj:test",
		Script: "true",
	})
	if unsched.Err == nil || !unsched.SchedulingFailure {
		t.Fatalf("expected SchedulingFailure for unschedulable pod, got err=%v schedFail=%v", unsched.Err, unsched.SchedulingFailure)
	}

	if err := drv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !deletedP["mpb-k8s-ok"] || !deletedP["mpb-k8s-unsched"] {
		t.Fatalf("expected pods deleted on cleanup: %+v", deletedP)
	}
	if !deletedN["mpb-unit-wave-egress"] {
		t.Fatalf("expected wave NetworkPolicy deleted on Close: %+v", deletedN)
	}
}

func TestVerifyBazelDisabledAndZeroAteEvents(t *testing.T) {
	buildPodsJSON := `{"items":[]}`
	eventsJSON := `{"items":[{"message":"Started container guest"}]}`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/namespaces/jj-server-system/pods":
			_, _ = w.Write([]byte(`{"items":[]}`))
		case "/api/v1/namespaces/jj-server-build/pods":
			_, _ = w.Write([]byte(buildPodsJSON))
		case "/api/v1/namespaces/jj-server-system/events", "/api/v1/namespaces/jj-server-agents/events":
			_, _ = w.Write([]byte(eventsJSON))
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	k8s, err := NewK8sClient(K8sClientConfig{BaseURL: srv.URL, HTTPClient: srv.Client()})
	if err != nil {
		t.Fatalf("NewK8sClient: %v", err)
	}

	ok, count, _, err := k8s.VerifyBazelDisabled(context.Background(), "jj-server-system", "jj-server-build")
	if err != nil || !ok || count != 0 {
		t.Fatalf("expected 0 bazel-build pods PASS, got ok=%v count=%d err=%v", ok, count, err)
	}

	buildPodsJSON = `{"items":[{"metadata":{"name":"bazel-build-worker-0"},"status":{"phase":"Running"}}]}`
	ok, count, _, err = k8s.VerifyBazelDisabled(context.Background(), "jj-server-system", "jj-server-build")
	if err != nil || ok || count != 1 {
		t.Fatalf("expected active bazel-build-worker to fail bazel.enabled=false check, got ok=%v count=%d err=%v", ok, count, err)
	}

	zOK, _ := k8s.VerifyZeroAteSystemEvents(context.Background(), "jj-server-system", "jj-server-agents")
	if !zOK {
		t.Fatal("expected clean events to pass zero ate-system check")
	}

	eventsJSON = `{"items":[{"message":"dialed api.ate-system.svc:443"}]}`
	zOK, _ = k8s.VerifyZeroAteSystemEvents(context.Background(), "jj-server-system")
	if zOK {
		t.Fatal("expected ate-system reference in events to fail zero ate-system check")
	}
}
