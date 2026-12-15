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

package matrix

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	substratev1 "jjserver.io/jjserver/tests/modality_matrix/internal/wireproto/substrate/v1"
)

// TestLiveControlPlaneSmoke checks the gRPC/router bootstrap against a live
// cluster with read-only calls only (ClusterTrustBundle read, TokenRequest,
// one PodCertificateRequest, two port-forwards, GetActorTemplate). It creates
// no actors. Opt in with:
//
//	MATRIX_LIVE_CP_SMOKE=1 KUBE_CONTEXT=<ctx> MATRIX_LIVE_CP_TEMPLATE=<atespace/name> go test -run TestLiveControlPlaneSmoke
func TestLiveControlPlaneSmoke(t *testing.T) {
	if os.Getenv("MATRIX_LIVE_CP_SMOKE") != "1" {
		t.Skip("set MATRIX_LIVE_CP_SMOKE=1 to run against a live cluster")
	}
	tplRef := os.Getenv("MATRIX_LIVE_CP_TEMPLATE")
	atespace, name := splitRef(tplRef)
	if atespace == "" || name == "" {
		t.Fatalf("MATRIX_LIVE_CP_TEMPLATE=%q, want atespace/name", tplRef)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	t0 := time.Now()
	cp, err := setupControlPlane(ctx, kubectlRunner{bin: "kubectl", kubeContext: os.Getenv("KUBE_CONTEXT")}, atespace)
	if err != nil {
		t.Fatalf("setupControlPlane: %v", err)
	}
	defer cp.close()
	t.Logf("setup: %v", time.Since(t0))
	for i := 0; i < 5; i++ {
		t1 := time.Now()
		tpl, err := cp.ctl.GetActorTemplate(ctx, &substratev1.GetActorTemplateRequest{
			ActorTemplate: &substratev1.ObjectRef{Atespace: atespace, Name: name},
		})
		if err != nil {
			t.Fatalf("GetActorTemplate: %v", err)
		}
		t.Logf("GetActorTemplate #%d: %v (image %s)", i, time.Since(t1), tpl.GetContainers()[0].GetImage())
	}

	// Router mTLS check: request an actor that does not exist. Either a CONNECT
	// rejection or a non-2xx answer through the tunnel (live router: HTTP 404)
	// proves the TLS handshake with the podidentity client certificate and the
	// servicedns roots succeeded; a TLS or dial error fails the test.
	t2 := time.Now()
	resp, err := cp.agentHTTP.Get(actorDemoAgentdURL("matrix-cp-smoke-nonexistent", 8090) + "/healthz")
	if err == nil {
		_ = resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			t.Fatalf("router served a nonexistent actor: HTTP %d", resp.StatusCode)
		}
		t.Logf("router mTLS ok; nonexistent actor answered HTTP %d in %v", resp.StatusCode, time.Since(t2))
		return
	}
	if !strings.Contains(err.Error(), "atenet-router rejected CONNECT") {
		t.Fatalf("router path failed before CONNECT (TLS/mTLS?): %v", err)
	}
	t.Logf("router mTLS ok; CONNECT rejected in %v: %v", time.Since(t2), err)
}

func splitRef(ref string) (string, string) {
	for i := 0; i < len(ref); i++ {
		if ref[i] == '/' {
			return ref[:i], ref[i+1:]
		}
	}
	return "", ""
}
