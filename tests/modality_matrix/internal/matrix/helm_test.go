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
	"encoding/json"
	"strings"
	"testing"
)

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal(%T) failed: %v", v, err)
	}
	return string(b)
}

func TestScanForbiddenSubstrateRefs(t *testing.T) {
	cleanK8sYAML := `---
apiVersion: v1
kind: ConfigMap
metadata:
  name: jj-server-config
  namespace: jj-server-system
data:
  ORCHESTRATOR_MODE: "k8s"
  JJ_SERVER_AUTH_MODE: "strict"
  DB_MAX_CONNS: "40"
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: mx-pod-egress
  namespace: jj-server-agents
spec:
  policyTypes:
    - Egress
`
	if got := ScanForbiddenSubstrateRefs(cleanK8sYAML); len(got) != 0 {
		t.Errorf("ScanForbiddenSubstrateRefs(cleanK8sYAML) = %+v, want empty", got)
	}

	leakyYAML := `apiVersion: v1
kind: Deployment
spec:
  template:
    spec:
      containers:
        - env:
            - name: ACTOR_JWT_ISSUER
              value: "https://idp.ate-system.svc"
            - name: SUBSTRATE_ROUTER_URL
              value: "https://atenet-router.ate-system.svc"
          volumeMounts:
            - mountPath: /run/servicedns-ca
            - mountPath: /var/run/secrets/ateapi
            - mountPath: /run/podcert
`
	refs := ScanForbiddenSubstrateRefs(leakyYAML)
	if len(refs) != 5 {
		t.Errorf("ScanForbiddenSubstrateRefs(leakyYAML) found %d refs (%+v), want 5", len(refs), refs)
	}
}

func TestAuditRenderedYAML(t *testing.T) {
	sampleK8s := `---
# Source: jj-server/templates/cnpg.yaml
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: jjserver-pg
  namespace: jj-server-system
spec:
  postgresql:
    parameters:
      max_connections: "250"
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: jj-server-config
  namespace: jj-server-system
data:
  ORCHESTRATOR_MODE: "k8s"
  JJ_SERVER_AUTH_MODE: "strict"
  DB_MAX_CONNS: "40"
  JJ_SERVER_CLIENT_MODE: "jj-lite"
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: jj-server
  namespace: jj-server-system
spec:
  replicas: 4
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: jj-meta
  namespace: jj-server-system
spec:
  replicas: 2
  template:
    spec:
      containers:
        - args:
            - "--max-conns=20"
`
	spec, err := ParseModality(CellK8sJJLite)
	if err != nil {
		t.Fatalf("ParseModality(%q) failed: %v", CellK8sJJLite, err)
	}
	audit := AuditRenderedYAML(sampleK8s, spec)
	if audit.ResourceCount != 4 {
		t.Errorf("AuditRenderedYAML ResourceCount = %d, want 4", audit.ResourceCount)
	}
	if !audit.ZeroSubstrateRefs {
		t.Errorf("AuditRenderedYAML ZeroSubstrateRefs = false, want true (refs=%+v)", audit.ForbiddenRefs)
	}
	if !audit.ZeroModelGatewayResources || len(audit.ModelGatewayResources) != 0 || len(audit.ModelGatewayRefs) != 0 {
		t.Errorf("AuditRenderedYAML ZeroModelGatewayResources = %v (resources=%v refs=%+v), want true and empty",
			audit.ZeroModelGatewayResources, audit.ModelGatewayResources, audit.ModelGatewayRefs)
	}
	if !audit.StrictAuthVerified {
		t.Errorf("AuditRenderedYAML StrictAuthVerified = false, want true")
	}
	if audit.CNPGConnections != 210 || audit.CNPGMaxConnections != 250 {
		t.Errorf("AuditRenderedYAML CNPG budget = %d/%d, want 210/250", audit.CNPGConnections, audit.CNPGMaxConnections)
	}
	if len(audit.Reasons) != 0 {
		t.Errorf("AuditRenderedYAML Reasons = %v, want empty", audit.Reasons)
	}

	// Verify budget overflow and permissive auth are flagged.
	badBudget := strings.Replace(sampleK8s, `DB_MAX_CONNS: "40"`, `DB_MAX_CONNS: "80"`, 1)
	badBudget = strings.Replace(badBudget, `JJ_SERVER_AUTH_MODE: "strict"`, `JJ_SERVER_AUTH_MODE: "permissive"`, 1)
	badAudit := AuditRenderedYAML(badBudget, spec)
	if badAudit.StrictAuthVerified {
		t.Errorf("AuditRenderedYAML(permissive) StrictAuthVerified = true, want false")
	}
	if badAudit.CNPGConnections != 370 {
		t.Errorf("AuditRenderedYAML(overflow) CNPGConnections = %d, want 370", badAudit.CNPGConnections)
	}
	if len(badAudit.Reasons) < 2 {
		t.Errorf("AuditRenderedYAML(badBudget) Reasons = %v, want >= 2 failure reasons", badAudit.Reasons)
	}
}

func TestAuditRenderedYAMLZeroModelGatewayResources(t *testing.T) {
	for _, cellID := range []string{CellSubstrateJJLite, CellK8sJJLite} {
		t.Run(cellID, func(t *testing.T) {
			spec, err := ParseModality(cellID)
			if err != nil {
				t.Fatalf("ParseModality(%q) failed: %v", cellID, err)
			}
			clean := `---
apiVersion: v1
kind: ConfigMap
metadata:
  name: jj-server-config
  namespace: jj-server-system
data:
  ORCHESTRATOR_MODE: "` + spec.OrchestratorMode + `"
  JJ_SERVER_AUTH_MODE: "strict"
  JJ_SERVER_CLIENT_MODE: "` + spec.ClientFlavor + `"
`
			cleanAudit := AuditRenderedYAML(clean, spec)
			if !cleanAudit.ZeroModelGatewayResources || len(cleanAudit.ModelGatewayResources) != 0 || len(cleanAudit.ModelGatewayRefs) != 0 {
				t.Fatalf("AuditRenderedYAML(clean) = (zero=%v, res=%v, refs=%+v), want (true, empty, empty)",
					cleanAudit.ZeroModelGatewayResources, cleanAudit.ModelGatewayResources, cleanAudit.ModelGatewayRefs)
			}
			if len(cleanAudit.Reasons) != 0 {
				t.Fatalf("AuditRenderedYAML(clean) Reasons = %v, want empty", cleanAudit.Reasons)
			}

			withGatewayRes := clean + `---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: model-gateway
  namespace: jj-server-system
---
apiVersion: v1
kind: Service
metadata:
  name: model-gateway
  namespace: jj-server-system
`
			resAudit := AuditRenderedYAML(withGatewayRes, spec)
			if resAudit.ZeroModelGatewayResources {
				t.Errorf("AuditRenderedYAML(with model-gateway resources) ZeroModelGatewayResources = true, want false")
			}
			if len(resAudit.ModelGatewayResources) != 2 {
				t.Errorf("AuditRenderedYAML(with model-gateway resources) ModelGatewayResources = %v, want 2 entries", resAudit.ModelGatewayResources)
			}
			if len(resAudit.Reasons) < 2 {
				t.Errorf("AuditRenderedYAML(with model-gateway resources) Reasons = %v, want >= 2", resAudit.Reasons)
			}

			withGatewayEnv := clean + `---
apiVersion: v1
kind: ConfigMap
metadata:
  name: jj-server-extra-config
  namespace: jj-server-system
data:
  MODEL_GATEWAY_URL: "http://model-gateway.jj-server-system.svc:80"
`
			envAudit := AuditRenderedYAML(withGatewayEnv, spec)
			if envAudit.ZeroModelGatewayResources {
				t.Errorf("AuditRenderedYAML(with MODEL_GATEWAY_URL) ZeroModelGatewayResources = true, want false")
			}
			if len(envAudit.ModelGatewayRefs) == 0 || len(envAudit.Reasons) == 0 {
				t.Errorf("AuditRenderedYAML(with MODEL_GATEWAY_URL) refs=%+v reasons=%v, want non-empty", envAudit.ModelGatewayRefs, envAudit.Reasons)
			}
		})
	}
}

func TestFilterNonJobManifests(t *testing.T) {
	stream := `---
apiVersion: v1
kind: ConfigMap
metadata:
  name: cfg
---
apiVersion: batch/v1
kind: Job
metadata:
  name: jj-server-migrate
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: jj-server
`
	filtered := FilterNonJobManifests(stream)
	if got := CountYAMLDocuments(filtered); got != 2 {
		t.Errorf("CountYAMLDocuments(FilterNonJobManifests) = %d, want 2", got)
	}
	if strings.Contains(filtered, "jj-server-migrate") {
		t.Errorf("FilterNonJobManifests retained Job document:\n%s", filtered)
	}
}

func TestVerifyStartupLogs(t *testing.T) {
	spec, err := ParseModality(CellK8sJJ)
	if err != nil {
		t.Fatalf("ParseModality(%q) failed: %v", CellK8sJJ, err)
	}
	logs := map[string]string{
		"jj-server":        "\x1b[2m2026-12-01T19:00:00Z\x1b[0m \x1b[32m INFO\x1b[0m \x1b[2mjj_server\x1b[0m\x1b[2m:\x1b[0m jj-server listening \x1b[3morchestrator_mode\x1b[0m\x1b[2m=\x1b[0m\"k8s\" enable_workspaces_api=true enable_store_api=true store_backend=\"postgres\" blob_store_backend=\"s3\"",
		"jj-meta":          `2026/12/01 19:00:00 jj-meta serving gRPC(h2c)=[::]:50053 orchestrator_mode=k8s maxConns=20`,
		"bazel-build":      `{"time":"2026-12-01T19:00:00Z","level":"INFO","msg":"bazel-build serving","orchestrator_mode":"k8s","orchestrator_backend":"k8s"}`,
		"agent-entrypoint": `entrypoint.sh: client_mode=jj bin=/usr/local/bin/jj-client`,
	}
	pods := map[string]string{
		"jj-server":        "jj-server-0",
		"jj-meta":          "jj-meta-0",
		"bazel-build":      "bazel-build-0",
		"agent-entrypoint": "mx-kj-w00",
	}

	got := VerifyStartupLogs(spec, logs, pods)
	if !got.Passed || !got.ZeroSubstrateCallsInK8s {
		t.Errorf("VerifyStartupLogs(k8s+jj clean) = (passed=%v, zeroSub=%v, reasons=%v), want (true, true, nil)",
			got.Passed, got.ZeroSubstrateCallsInK8s, got.Reasons)
	}
	if _, hasModelGateway := got.Services["model-gateway"]; hasModelGateway {
		t.Errorf("VerifyStartupLogs unexpectedly checked removed model-gateway service")
	}

	// Inject an ate-system call in k8s mode and confirm failure.
	logs["jj-server"] += "\ndialing https://idp.ate-system.svc failed\n"
	leaky := VerifyStartupLogs(spec, logs, pods)
	if leaky.Passed || leaky.ZeroSubstrateCallsInK8s {
		t.Errorf("VerifyStartupLogs(k8s+jj with ate-system call) = (passed=%v, zeroSub=%v), want (false, false)",
			leaky.Passed, leaky.ZeroSubstrateCallsInK8s)
	}
}

func TestParseDemoAgentdStatusJSON(t *testing.T) {
	raw := `{
		"task_id": "mx-sl-w00",
		"state": "COMPLETED",
		"exit_code": 0,
		"output": "entrypoint.sh: client_mode=jj-lite bin=/usr/local/bin/jj-lite\n===MATRIX_JSON_BEGIN===\n{\"workspace_init_ms\":125.4}\n===MATRIX_JSON_END===\n",
		"output_truncated": false,
		"error": ""
	}`
	got, err := ParseDemoAgentdStatusJSON([]byte(raw))
	if err != nil {
		t.Fatalf("ParseDemoAgentdStatusJSON failed: %v", err)
	}
	if !got.IsTerminal() || !got.Succeeded() {
		t.Fatalf("ParseDemoAgentdStatusJSON status = %+v, want terminal+succeeded", got)
	}
	if !strings.Contains(got.Output, "entrypoint.sh: client_mode=jj-lite") {
		t.Errorf("ParseDemoAgentdStatusJSON output = %q, missing entrypoint log", got.Output)
	}
	var payload struct {
		InitMs float64 `json:"workspace_init_ms"`
	}
	if err := extractDelimitedJSON(got.Output, "===MATRIX_JSON_BEGIN===", "===MATRIX_JSON_END===", &payload); err != nil {
		t.Fatalf("extractDelimitedJSON failed: %v", err)
	}
	if payload.InitMs != 125.4 {
		t.Errorf("extracted workspace_init_ms = %v, want 125.4", payload.InitMs)
	}

	failed, err := ParseDemoAgentdStatusJSON([]byte(`{"task_id":"mx-sl-w01","state":"FAILED","exit_code":1,"error":"boom"}`))
	if err != nil || !failed.IsTerminal() || failed.Succeeded() {
		t.Fatalf("ParseDemoAgentdStatusJSON(FAILED) = (%+v, %v), want terminal+!succeeded", failed, err)
	}
}
