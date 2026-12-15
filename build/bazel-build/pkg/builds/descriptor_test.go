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
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	buildv1 "jjserver.io/jjserver/proto/gen/go/jjserver/build/v1"
	"sigs.k8s.io/yaml"
)

var _ buildv1.BuildsServer = (*Service)(nil)

func TestBuildsServiceDescriptor(t *testing.T) {
	sd := buildv1.File_jjserver_build_v1_builds_proto.Services().ByName("Builds")
	if sd == nil || sd.FullName() != "jjserver.build.v1.Builds" {
		t.Fatalf("service descriptor = %v", sd)
	}
	var methods []string
	for i := range sd.Methods().Len() {
		m := sd.Methods().Get(i)
		if m.IsStreamingClient() || m.IsStreamingServer() {
			t.Errorf("%s must be unary", m.Name())
		}
		methods = append(methods, string(m.Name()))
	}
	if !slices.Equal(methods, []string{"Warm", "Test", "Build"}) {
		t.Fatalf("methods = %v", methods)
	}
	if buildv1.Builds_Test_FullMethodName != "/jjserver.build.v1.Builds/Test" {
		t.Fatalf("full method = %s", buildv1.Builds_Test_FullMethodName)
	}
}

func renderBazelBuildChart(t *testing.T) []map[string]any {
	t.Helper()
	_, file, _, _ := runtime.Caller(0)
	chartDir := filepath.Join(filepath.Dir(file), "..", "..", "..", "..", "deploy", "charts", "jj-server")
	cmd := exec.Command(
		"helm",
		"template",
		"jj-server",
		chartDir,
		"--show-only",
		"templates/bazel-build.yaml",
		"--set",
		"global.imageRegistry=example.com/jj-server",
		"--set",
		"agentRuntime.geminiApiKeyCredentialUri=secret://jj-server/gemini-api-key",
	)
	outBytes, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, string(outBytes))
	}
	var out []map[string]any
	for _, doc := range strings.Split(string(outBytes), "\n---\n") {
		var m map[string]any
		if err := yaml.Unmarshal([]byte(doc), &m); err != nil {
			t.Fatalf("unmarshal rendered manifest: %v", err)
		}
		if m != nil {
			out = append(out, m)
		}
	}
	return out
}

func findDoc(t *testing.T, docs []map[string]any, kind, name string) map[string]any {
	t.Helper()
	for _, doc := range docs {
		if get(doc, "kind") == kind && get(doc, "metadata", "name") == name {
			return doc
		}
	}
	t.Fatalf("rendered chart missing %s/%s", kind, name)
	return nil
}

func get(m any, path ...any) any {
	for _, p := range path {
		switch k := p.(type) {
		case string:
			mm, ok := m.(map[string]any)
			if !ok {
				return nil
			}
			m = mm[k]
		case int:
			s, ok := m.([]any)
			if !ok || k >= len(s) {
				return nil
			}
			m = s[k]
		}
	}
	return m
}

func TestDeploymentDescriptor(t *testing.T) {
	docs := renderBazelBuildChart(t)
	dep := findDoc(t, docs, "Deployment", "bazel-build")
	if get(dep, "metadata", "namespace") != "jj-server-system" || get(dep, "spec", "replicas") != float64(2) {
		t.Fatalf("namespace/replicas: %v %v", get(dep, "metadata", "namespace"), get(dep, "spec", "replicas"))
	}
	if get(dep, "spec", "template", "spec", "serviceAccountName") != "bazel-build" {
		t.Fatal("serviceAccountName must be bazel-build")
	}
	c := get(dep, "spec", "template", "spec", "containers", 0)
	if get(c, "ports", 0, "containerPort") != float64(50056) {
		t.Fatalf("grpc port = %v", get(c, "ports", 0, "containerPort"))
	}
	// Both projected token audiences bazel-build needs.
	auds := map[string]bool{}
	for _, v := range get(dep, "spec", "template", "spec", "volumes").([]any) {
		if srcs, ok := get(v, "projected", "sources").([]any); ok {
			for _, s := range srcs {
				if a, ok := get(s, "serviceAccountToken", "audience").(string); ok {
					auds[a] = true
				}
			}
		}
	}
	if !auds["api.ate-system.svc"] || !auds["jj-server"] {
		t.Fatalf("projected token audiences = %v", auds)
	}

	svc := findDoc(t, docs, "Service", "bazel-build")
	if get(svc, "spec", "ports", 0, "port") != float64(50056) || get(svc, "metadata", "name") != "bazel-build" {
		t.Fatalf("service = %v", svc)
	}
	cm := findDoc(t, docs, "ConfigMap", "bazel-build-config")
	data := get(cm, "data").(map[string]any)
	want := map[string]string{
		"BUILDER_POOL_CAPACITY": "10",
		"BUILDER_ATESPACE":      "jj-server-build",
		"BUILDER_TEMPLATE":      "jj-server-builder",
		"ACTOR_JWT_ISSUER":      "https://idp.ate-system.svc",
		"ACTOR_JWT_AUDIENCE":    "jj-server",
		"AUTH_MODE":             "strict",
		"LISTEN_ADDR":           ":50056",
	}
	for k, v := range want {
		if data[k] != v {
			t.Errorf("configmap %s = %v, want %s", k, data[k], v)
		}
	}
	findDoc(t, docs, "ServiceAccount", "bazel-build")
	crb := findDoc(t, docs, "ClusterRoleBinding", "jj-server-system-bazel-build-auth-delegator")
	if get(crb, "roleRef", "name") != "system:auth-delegator" {
		t.Fatal("ServiceAccount bazel-build with system:auth-delegator required for TokenReview")
	}
}
