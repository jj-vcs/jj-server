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

package helm_checks

import (
	"strings"
	"testing"
)

const sampleBaseHardenedYAML = `apiVersion: v1
kind: ConfigMap
metadata:
  name: jj-server-config
  namespace: jj-server-system
data:
  JJ_SERVER_AUTH_MODE: "strict"
  JJ_SERVER_STORE: "postgres"
  BLOB_STORE_BACKEND: "minio"
  BAZEL_ENABLED: "true"
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: jj-server
  namespace: jj-server-system
spec:
  template:
    spec:
      containers:
        - name: jj-server
          securityContext:
            runAsNonRoot: true
            readOnlyRootFilesystem: true
            allowPrivilegeEscalation: false
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: bazel-build
  namespace: jj-server-system
spec: {}
---
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: jjserver-pg
  namespace: jj-server-system
spec: {}
`

func TestAuditRenderedYAMLDefaultVariant(t *testing.T) {
	spec := StandardVariants("my-gcp-project-jj-server-blobs")[0]
	audit := AuditRenderedYAML(sampleBaseHardenedYAML, spec)
	if len(audit.Reasons) != 0 {
		t.Fatalf("default audit unexpected reasons: %v", audit.Reasons)
	}
	if !audit.StrictAuthVerified || !audit.HardenedSecurityChecked || audit.ResourceCount != 4 {
		t.Errorf("unexpected default audit: %+v", audit)
	}
}

func TestAuditRenderedYAMLBazelDisabled(t *testing.T) {
	cleanYAML := `apiVersion: v1
kind: ConfigMap
metadata:
  name: jj-server-config
  namespace: jj-server-system
data:
  JJ_SERVER_AUTH_MODE: "strict"
  JJ_SERVER_STORE: "postgres"
  BLOB_STORE_BACKEND: "minio"
  BAZEL_ENABLED: "false"
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: jj-server
  namespace: jj-server-system
spec:
  template:
    spec:
      containers:
        - name: jj-server
          securityContext:
            runAsNonRoot: true
            readOnlyRootFilesystem: true
            allowPrivilegeEscalation: false
`
	spec := StandardVariants("my-gcp-project-jj-server-blobs")[1]
	audit := AuditRenderedYAML(cleanYAML, spec)
	if len(audit.Reasons) != 0 || !audit.ZeroBazelRefsVerified {
		t.Fatalf("clean bazel-disabled audit failed: %+v", audit)
	}

	// Inject a stray bazel-build / bazelCas reference and assert detection.
	leakedYAML := cleanYAML + "---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: extra\ndata:\n  BAZEL_CAS_ENDPOINT: bazel-build-frontend:8980\n"
	leaked := AuditRenderedYAML(leakedYAML, spec)
	if leaked.ZeroBazelRefsVerified || len(leaked.ForbiddenMatches) == 0 {
		t.Fatalf("expected forbidden Bazel/bazel-build match, got %+v", leaked)
	}
}

func TestAuditRenderedYAMLSpannerGraphGCSAndLocal(t *testing.T) {
	variants := StandardVariants("my-gcp-project-jj-server-blobs")
	gcsSpec := variants[3]
	localSpec := variants[4]

	gcsYAML := `apiVersion: v1
kind: ConfigMap
metadata:
  name: jj-server-config
  namespace: jj-server-system
data:
  JJ_SERVER_AUTH_MODE: "strict"
  JJ_SERVER_STORE: "spanner-graph"
  BLOB_STORE_BACKEND: "gcs"
  GCS_BUCKET: "my-gcp-project-jj-server-blobs"
  SPANNER_ENDPOINT: "http://spanner.spanner-ns.svc.cluster.local:15000"
  SPANNER_DATABASE: "instances/default/databases/jjserver"
  SPANNER_GRAPH_NAME: "JjServerMetadataGraph"
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: bazel-build
  namespace: jj-server-system
spec:
  template:
    spec:
      containers:
        - name: bazel-build
          securityContext:
            runAsNonRoot: true
            readOnlyRootFilesystem: true
            allowPrivilegeEscalation: false
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: jj-server-egress
  namespace: jj-server-system
spec:
  egress:
    - to:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: spanner-ns
      ports:
        - port: 15000
    - to:
        - ipBlock:
            cidr: 0.0.0.0/0
      ports:
        - port: 443
    - to:
        - ipBlock:
            cidr: 169.254.169.254/32
      ports:
        - port: 80
`
	auditGCS := AuditRenderedYAML(gcsYAML, gcsSpec)
	if len(auditGCS.Reasons) != 0 || !auditGCS.SpannerEgressVerified || !auditGCS.GCSEgressVerified || !auditGCS.NoCNPGVerified {
		t.Fatalf("spanner-graph + gcs audit failed: %+v", auditGCS)
	}

	// bazel-build's own observability CNPG cluster (bazel-build-portal-pg) must not trip NoCNPGVerified,
	// whereas jj-server's datastore CNPG cluster (jjserver-pg) MUST be rejected.
	withPortalPG := gcsYAML + "---\napiVersion: postgresql.cnpg.io/v1\nkind: Cluster\nmetadata:\n  name: bazel-build-portal-pg\n  namespace: jj-server-build\nspec: {}\n"
	auditPortal := AuditRenderedYAML(withPortalPG, gcsSpec)
	if !auditPortal.NoCNPGVerified || len(auditPortal.Reasons) != 0 {
		t.Fatalf("bazel-build-portal-pg should not trip jj-server CNPG guard: %+v", auditPortal)
	}
	withJJServerPG := gcsYAML + "---\napiVersion: postgresql.cnpg.io/v1\nkind: Cluster\nmetadata:\n  name: jjserver-pg\n  namespace: jj-server-system\nspec: {}\n"
	auditBadCNPG := AuditRenderedYAML(withJJServerPG, gcsSpec)
	if auditBadCNPG.NoCNPGVerified {
		t.Fatalf("jjserver-pg must fail NoCNPGVerified when storage.datastore=spanner-graph")
	}

	// Missing metadata 169.254.169.254 egress must fail.
	noMetaYAML := strings.ReplaceAll(gcsYAML, "169.254.169.254", "10.0.0.1")
	auditNoMeta := AuditRenderedYAML(noMetaYAML, gcsSpec)
	if auditNoMeta.GCSEgressVerified {
		t.Errorf("expected GCSEgressVerified=false when 169.254.169.254 is absent")
	}

	// Local blobstore with permissive auth must fail strict auth check.
	localPermissive := strings.ReplaceAll(gcsYAML, `"gcs"`, `"local"`)
	localPermissive = strings.ReplaceAll(localPermissive, `"strict"`, `"permissive"`)
	auditBadAuth := AuditRenderedYAML(localPermissive, localSpec)
	if auditBadAuth.StrictAuthVerified {
		t.Errorf("expected StrictAuthVerified=false for permissive auth")
	}
}
