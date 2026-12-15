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

package sandbox

import (
	"slices"
	"testing"
)

func TestBuildWorkloadManifestMountsRBEBuildToken(t *testing.T) {
	k, err := NewK8sBackend(K8sConfig{
		APIServer:    "https://kubernetes.default.svc",
		Namespace:    "jj-server-build",
		BuilderImage: "us-central1-docker.pkg.dev/my-gcp-project/jj-server/jj-server-builder:test",
	})
	if err != nil {
		t.Fatalf("NewK8sBackend: %v", err)
	}

	manifest := k.BuildWorkloadManifest("jj-server-build", "b-test1234", "")
	spec := manifest["spec"].(map[string]any)
	containers := spec["containers"].([]map[string]any)
	env := containers[0]["env"].([]map[string]any)

	var gotRBETokenEnv string
	for _, e := range env {
		if e["name"] == "BUILDD_RBE_TOKEN_FILE" {
			gotRBETokenEnv = e["value"].(string)
		}
	}
	wantEnv := projectedBuildTokenPath + "/token"
	if gotRBETokenEnv != wantEnv {
		t.Fatalf("BUILDD_RBE_TOKEN_FILE = %q, want %q", gotRBETokenEnv, wantEnv)
	}

	mounts := containers[0]["volumeMounts"].([]map[string]any)
	var sawMount bool
	for _, m := range mounts {
		if m["name"] == "jjserver-build-token" && m["mountPath"] == projectedBuildTokenPath && m["readOnly"] == true {
			sawMount = true
		}
	}
	if !sawMount {
		t.Fatalf("missing jjserver-build-token mount at %q in %#v", projectedBuildTokenPath, mounts)
	}

	vols := spec["volumes"].([]map[string]any)
	var sawAudience string
	for _, v := range vols {
		if v["name"] == "jjserver-build-token" {
			proj := v["projected"].(map[string]any)
			sources := proj["sources"].([]map[string]any)
			sa := sources[0]["serviceAccountToken"].(map[string]any)
			sawAudience = sa["audience"].(string)
		}
	}
	if sawAudience != DefaultBuildTokenAudience {
		t.Fatalf("jjserver-build-token audience = %q, want %q", sawAudience, DefaultBuildTokenAudience)
	}

	// DisableRBE=true omits the bazel-build RBE token and sets BUILDD_DISABLE_RBE=true.
	kNoRBE, err := NewK8sBackend(K8sConfig{
		APIServer:    "https://kubernetes.default.svc",
		Namespace:    "jj-server-build",
		BuilderImage: "us-central1-docker.pkg.dev/my-gcp-project/jj-server/jj-server-builder:test",
		DisableRBE:   true,
	})
	if err != nil {
		t.Fatalf("NewK8sBackend(DisableRBE): %v", err)
	}
	noRBESpec := kNoRBE.BuildWorkloadManifest("jj-server-build", "b-norbe", "")["spec"].(map[string]any)
	noRBEContainers := noRBESpec["containers"].([]map[string]any)
	noRBEEnv := noRBEContainers[0]["env"].([]map[string]any)
	for _, e := range noRBEEnv {
		if e["name"] == "BUILDD_RBE_TOKEN_FILE" {
			t.Fatalf("DisableRBE=true must not set BUILDD_RBE_TOKEN_FILE")
		}
	}
	noRBEVolNames := make([]string, 0)
	for _, v := range noRBESpec["volumes"].([]map[string]any) {
		noRBEVolNames = append(noRBEVolNames, v["name"].(string))
	}
	if slices.Contains(noRBEVolNames, "jjserver-build-token") {
		t.Fatalf("DisableRBE=true must not mount jjserver-build-token: %v", noRBEVolNames)
	}
}
