{{- /*
Validation and naming helpers for the jj-server Helm chart.
*/ -}}

{{- define "jj-server.systemNamespace" -}}
{{- coalesce .Values.namespaces.system .Values.global.systemNamespace .Values.namespaceOverride .Values.global.namespaceOverride "jj-server-system" -}}
{{- end -}}

{{- define "jj-server.agentsNamespace" -}}
{{- coalesce .Values.namespaces.agents .Values.orchestrator.k8s.namespace .Values.namespaceOverride .Values.global.namespaceOverride "jj-server-agents" -}}
{{- end -}}

{{- define "jj-server.buildNamespace" -}}
{{- coalesce .Values.namespaces.build .Values.global.buildNamespace .Values.orchestrator.k8s.builderNamespace .Values.namespaceOverride .Values.global.namespaceOverride "jj-server-build" -}}
{{- end -}}

{{- define "jj-server.bazelEnabled" -}}
{{- if .Values.bazel.enabled }}true{{- end -}}
{{- end -}}

{{- define "jj-server.bazelCasEnabled" -}}
{{- if and .Values.bazel.enabled .Values.server.bazelCas.enabled }}true{{- end -}}
{{- end -}}

{{- define "jj-server.buildEnabled" -}}
{{- if and .Values.bazel.enabled .Values.build.enabled }}true{{- end -}}
{{- end -}}

{{- define "jj-server.serverAuthDelegatorName" -}}
{{- printf "%s-jj-server-auth-delegator" (include "jj-server.systemNamespace" .) -}}
{{- end -}}

{{- define "jj-server.metaAuthDelegatorName" -}}
{{- printf "%s-jj-meta-auth-delegator" (include "jj-server.systemNamespace" .) -}}
{{- end -}}

{{- define "jj-server.buildAuthDelegatorName" -}}
{{- printf "%s-bazel-build-auth-delegator" (include "jj-server.systemNamespace" .) -}}
{{- end -}}

{{- define "jj-server.demoSubagentBrokerAuthDelegatorName" -}}
{{- printf "%s-demo-subagent-broker-auth-delegator" (include "jj-server.systemNamespace" .) -}}
{{- end -}}

{{- define "jj-server.mountMode" -}}
{{- if .Values.client.mountMode -}}
{{- .Values.client.mountMode -}}
{{- else if eq .Values.client.flavor "jj" -}}
direct
{{- else -}}
fuse
{{- end -}}
{{- end -}}

{{- define "jj-server.cacheSocket" -}}
{{- if .Values.client.cacheDaemon.enabled -}}
{{- .Values.client.cacheDaemon.socketPath -}}
{{- end -}}
{{- end -}}

{{- define "jj-server.imageRegistry" -}}
{{- $g := "" -}}
{{- if and .Values.global (hasKey .Values.global "imageRegistry") -}}
  {{- $g = trim (default "" .Values.global.imageRegistry) -}}
{{- end -}}
{{- $t := trim (default "" .Values.imageRegistry) -}}
{{- if $g -}}
{{- trimSuffix "/" $g -}}
{{- else if $t -}}
{{- trimSuffix "/" $t -}}
{{- end -}}
{{- end -}}

{{- define "jj-server.imageTag" -}}
{{- $g := "" -}}
{{- if and .Values.global (hasKey .Values.global "imageTag") -}}
  {{- $g = trim (default "" .Values.global.imageTag) -}}
{{- end -}}
{{- $t := trim (default "" .Values.imageTag) -}}
{{- if $g -}}
{{- $g -}}
{{- else if $t -}}
{{- $t -}}
{{- else -}}
v0.1.0
{{- end -}}
{{- end -}}

{{- define "jj-server.image" -}}
{{- if .digest -}}
{{- printf "%s@%s" .repository .digest -}}
{{- else -}}
{{- printf "%s:%s" .repository (default "v0.1.0" .tag) -}}
{{- end -}}
{{- end -}}

{{- define "jj-server.resolveImage" -}}
{{- $root := .root -}}
{{- $img := .image -}}
{{- $name := .name -}}
{{- $repo := trim (default "" $img.repository) -}}
{{- if not $repo -}}
  {{- $repo = printf "%s/%s" (include "jj-server.imageRegistry" $root) $name -}}
{{- end -}}
{{- if $img.digest -}}
{{- printf "%s@%s" $repo $img.digest -}}
{{- else -}}
{{- $tag := coalesce (trim (default "" $img.tag)) (include "jj-server.imageTag" $root) "v0.1.0" -}}
{{- printf "%s:%s" $repo $tag -}}
{{- end -}}
{{- end -}}

{{- define "jj-server.builderImage" -}}
{{- $explicit := trim (default "" .Values.orchestrator.k8s.builderImage) -}}
{{- if $explicit -}}
{{- $explicit -}}
{{- else -}}
{{- printf "%s/jj-server-builder:%s" (include "jj-server.imageRegistry" .) (include "jj-server.imageTag" .) -}}
{{- end -}}
{{- end -}}

{{- define "jj-server.agentImage" -}}
{{- $repo := trim (default "" .Values.client.agentImage.repository) -}}
{{- if not $repo -}}
  {{- $reg := include "jj-server.imageRegistry" . -}}
  {{- if eq .Values.client.flavor "jj" -}}
    {{- $repo = printf "%s/demo-agent-jj" $reg -}}
  {{- else -}}
    {{- $repo = printf "%s/demo-agent-jj-lite" $reg -}}
  {{- end -}}
{{- end -}}
{{- if .Values.client.agentImage.digest -}}
{{- printf "%s@%s" $repo .Values.client.agentImage.digest -}}
{{- else -}}
{{- $tag := coalesce (trim (default "" .Values.client.agentImage.tag)) (include "jj-server.imageTag" .) "v0.1.0" -}}
{{- printf "%s:%s" $repo $tag -}}
{{- end -}}
{{- end -}}

{{- define "jj-server.agentServiceAccount" -}}
{{- coalesce .Values.orchestrator.k8s.agentServiceAccount .Values.orchestrator.k8s.serviceAccount "jj-server-agent" -}}
{{- end -}}

{{- define "jj-server.builderServiceAccount" -}}
{{- coalesce .Values.orchestrator.k8s.builderServiceAccount "jj-server-builder" -}}
{{- end -}}

{{- define "jj-server.agentNodeSelector" -}}
{{- coalesce .Values.orchestrator.k8s.nodeSelector .Values.orchestrator.k8s.agentNodeSelector -}}
{{- end -}}

{{- define "jj-server.builderNodeSelector" -}}
{{- coalesce .Values.orchestrator.k8s.nodeSelector .Values.orchestrator.k8s.builderNodeSelector -}}
{{- end -}}

{{- define "jj-server.databaseSecretName" -}}
{{- if eq .Values.storage.datastore "spanner-postgres" -}}
{{- coalesce .Values.storage.spanner.pgAdapter.secretName "jjserver-spanner-pg-app" -}}
{{- else -}}
{{- coalesce .Values.storage.postgres.secretName "jjserver-pg-app" -}}
{{- end -}}
{{- end -}}

{{- define "jj-server.databaseSecretKey" -}}
{{- if eq .Values.storage.datastore "spanner-postgres" -}}
{{- coalesce .Values.storage.spanner.pgAdapter.secretKey "uri" -}}
{{- else -}}
{{- coalesce .Values.storage.postgres.secretKey "uri" -}}
{{- end -}}
{{- end -}}

{{- define "jj-server.usesDatabaseSecret" -}}
{{- if or (eq .Values.storage.datastore "postgres") (eq .Values.storage.datastore "spanner-postgres") }}true{{- end -}}
{{- end -}}

{{- define "jj-server.minioEndpoint" -}}
{{- if .Values.storage.minio.endpoint -}}
{{- .Values.storage.minio.endpoint -}}
{{- else -}}
{{- printf "http://minio.%s.svc.cluster.local:80" (include "jj-server.systemNamespace" .) -}}
{{- end -}}
{{- end -}}

{{- define "jj-server.gcsMetaBucket" -}}
{{- coalesce .Values.storage.gcs.metaBucket .Values.storage.gcs.bucket -}}
{{- end -}}

{{- define "jj-server.gcsMetaPrefix" -}}
{{- if and .Values.storage.gcs.prefix .Values.storage.gcs.metaPrefix -}}
{{- printf "%s/%s" (trimSuffix "/" .Values.storage.gcs.prefix) (trimPrefix "/" .Values.storage.gcs.metaPrefix) -}}
{{- else -}}
{{- coalesce .Values.storage.gcs.metaPrefix .Values.storage.gcs.prefix -}}
{{- end -}}
{{- end -}}

{{- define "jj-server.bazelCasEndpoint" -}}
{{- if .Values.server.bazelCas.endpoint -}}
{{- .Values.server.bazelCas.endpoint -}}
{{- else -}}
{{- printf "http://bazel-build-frontend.%s.svc.cluster.local:8990" (include "jj-server.buildNamespace" .) -}}
{{- end -}}
{{- end -}}

{{- define "jj-server.bazelCasCrEndpoint" -}}
{{- if .Values.server.bazelCas.crEndpoint -}}
{{- .Values.server.bazelCas.crEndpoint -}}
{{- else -}}
{{- printf "grpc://bazel-build-frontend.%s.svc.cluster.local:8990" (include "jj-server.buildNamespace" .) -}}
{{- end -}}
{{- end -}}

{{- define "jj-server.buildEgressPolicyJson" -}}
{{- $systemNs := include "jj-server.systemNamespace" . -}}
{{- $buildNs := include "jj-server.buildNamespace" . -}}
{{- $atespace := default $buildNs .Values.orchestrator.substrate.builderAtespace -}}
{{- .Files.Get "files/builder-egress-policy.json" | replace "\"atespace\": \"jj-server-build\"" (printf "\"atespace\": \"%s\"" $atespace) | replace ".jj-server-system.svc" (printf ".%s.svc" $systemNs) | replace ".jj-server-build.svc" (printf ".%s.svc" $buildNs) -}}
{{- end -}}

{{- define "jj-server.buildEgressConfigMapName" -}}
{{- printf "bazel-build-egress-%s" ((include "jj-server.buildEgressPolicyJson" .) | sha256sum | trunc 10) -}}
{{- end -}}

{{- define "jj-server.bytesToQuantity" -}}
{{- $v := int64 . -}}
{{- if eq $v 2147483648 -}}2Gi
{{- else if eq $v 67108864 -}}64Mi
{{- else if eq $v 268435456 -}}256Mi
{{- else -}}{{ $v }}
{{- end -}}
{{- end -}}

{{- define "jj-server.podSecurityContext" -}}
runAsNonRoot: {{ .Values.security.runAsNonRoot }}
runAsUser: {{ int .Values.security.runAsUser }}
runAsGroup: {{ int .Values.security.runAsGroup }}
seccompProfile:
  type: {{ .Values.security.seccompProfileType }}
{{- end -}}

{{- define "jj-server.podSecurityContextWithFsGroup" -}}
runAsNonRoot: {{ .Values.security.runAsNonRoot }}
runAsUser: {{ int .Values.security.runAsUser }}
runAsGroup: {{ int .Values.security.runAsGroup }}
fsGroup: {{ int .Values.security.fsGroup }}
seccompProfile:
  type: {{ .Values.security.seccompProfileType }}
{{- end -}}

{{- define "jj-server.containerSecurityContext" -}}
allowPrivilegeEscalation: {{ .Values.security.allowPrivilegeEscalation }}
readOnlyRootFilesystem: {{ .Values.security.readOnlyRootFilesystem }}
capabilities:
  drop:
    - ALL
{{- end -}}

{{- define "jj-server.validate" -}}
{{- $mode := .Values.orchestrator.mode -}}
{{- if not (or (eq $mode "substrate") (eq $mode "k8s")) -}}
  {{- fail (printf "invalid orchestrator.mode %q: must be \"substrate\" or \"k8s\"" $mode) -}}
{{- end -}}
{{- if eq $mode "substrate" -}}
  {{- if not (trim .Values.orchestrator.substrate.agentRouterUrl) -}}
    {{- fail "orchestrator.substrate.agentRouterUrl must be non-empty when orchestrator.mode=\"substrate\"" -}}
  {{- end -}}
  {{- $demoAgentdPort := int .Values.orchestrator.substrate.demoAgentdPort -}}
  {{- if or (lt $demoAgentdPort 1) (gt $demoAgentdPort 65535) -}}
    {{- fail (printf "orchestrator.substrate.demoAgentdPort must be in 1..65535 (got %d)" $demoAgentdPort) -}}
  {{- end -}}
{{- end -}}

{{- $flavor := .Values.client.flavor -}}
{{- if not (or (eq $flavor "jj-lite") (eq $flavor "jj")) -}}
  {{- fail (printf "invalid client.flavor %q: must be \"jj-lite\" or \"jj\"" $flavor) -}}
{{- end -}}

{{- $mount := include "jj-server.mountMode" . -}}
{{- if not (or (eq $mount "fuse") (eq $mount "direct")) -}}
  {{- fail (printf "invalid client.mountMode %q: must be \"fuse\" or \"direct\"" $mount) -}}
{{- end -}}
{{- if and (eq $flavor "jj") (eq $mount "fuse") -}}
  {{- fail "invalid combination: client.flavor=jj cannot be combined with client.mountMode=fuse (jj client requires direct working copy)" -}}
{{- end -}}

{{- $ds := .Values.storage.datastore -}}
{{- if not (or (eq $ds "sqlite") (eq $ds "postgres") (eq $ds "spanner-postgres") (eq $ds "spanner-graph")) -}}
  {{- fail (printf "invalid storage.datastore %q: must be \"sqlite\", \"postgres\", \"spanner-postgres\", or \"spanner-graph\"" $ds) -}}
{{- end -}}

{{- $bs := .Values.storage.blobstore -}}
{{- if not (or (eq $bs "local") (eq $bs "minio") (eq $bs "gcs")) -}}
  {{- fail (printf "invalid storage.blobstore %q: must be \"local\", \"minio\", or \"gcs\"" $bs) -}}
{{- end -}}

{{- if eq $bs "gcs" -}}
  {{- if not (trim .Values.storage.gcs.bucket) -}}
    {{- fail "storage.gcs.bucket must be non-empty when storage.blobstore=\"gcs\"" -}}
  {{- end -}}
{{- end -}}

{{- if eq $bs "local" -}}
  {{- if not (trim .Values.storage.local.path) -}}
    {{- fail "storage.local.path must be non-empty when storage.blobstore=\"local\"" -}}
  {{- end -}}
{{- end -}}

{{- if eq $ds "sqlite" -}}
  {{- if not (trim .Values.storage.sqlite.path) -}}
    {{- fail "storage.sqlite.path must be non-empty when storage.datastore=\"sqlite\"" -}}
  {{- end -}}
{{- end -}}

{{- if eq $ds "spanner-graph" -}}
  {{- if or (not (trim .Values.storage.spanner.endpoint)) (not (trim .Values.storage.spanner.database)) -}}
    {{- fail "storage.spanner.endpoint and storage.spanner.database must be non-empty when storage.datastore=\"spanner-graph\"" -}}
  {{- end -}}
{{- end -}}

{{- if ne .Values.security.authMode "strict" -}}
  {{- fail (printf "security.authMode must be \"strict\" (got %q)" .Values.security.authMode) -}}
{{- end -}}
{{- if not .Values.security.runAsNonRoot -}}
  {{- fail "security.runAsNonRoot must be true" -}}
{{- end -}}
{{- if or (ne (int .Values.security.runAsUser) 65532) (ne (int .Values.security.runAsGroup) 65532) (ne (int .Values.security.fsGroup) 65532) -}}
  {{- fail "security.runAsUser, security.runAsGroup, and security.fsGroup must be 65532" -}}
{{- end -}}
{{- if not .Values.security.readOnlyRootFilesystem -}}
  {{- fail "security.readOnlyRootFilesystem must be true" -}}
{{- end -}}
{{- if .Values.security.allowPrivilegeEscalation -}}
  {{- fail "security.allowPrivilegeEscalation must be false" -}}
{{- end -}}
{{- if ne .Values.security.seccompProfileType "RuntimeDefault" -}}
  {{- fail (printf "security.seccompProfileType must be \"RuntimeDefault\" (got %q)" .Values.security.seccompProfileType) -}}
{{- end -}}

{{- if eq $ds "postgres" -}}
  {{- $srvConns := 0 -}}
  {{- if .Values.server.enabled -}}
    {{- $srvConns = mul (int .Values.server.replicas) (int .Values.server.dbMaxConns) -}}
  {{- end -}}
  {{- $metaConns := 0 -}}
  {{- if .Values.meta.enabled -}}
    {{- $metaConns = mul (int .Values.meta.replicas) (int .Values.meta.maxConns) -}}
  {{- end -}}
  {{- $reserved := int .Values.storage.postgres.cnpg.adminReservedConns -}}
  {{- if lt $reserved 10 -}}
    {{- fail (printf "storage.postgres.cnpg.adminReservedConns must be >= 10 (got %d)" $reserved) -}}
  {{- end -}}
  {{- $total := add $srvConns $metaConns $reserved -}}
  {{- $cap := int .Values.storage.postgres.cnpg.maxConnections -}}
  {{- if gt $total $cap -}}
    {{- fail (printf "CNPG connection budget exceeded: server(%d*%d=%d) + meta(%d*%d=%d) + admin(%d) = %d > storage.postgres.cnpg.maxConnections (%d)" (int .Values.server.replicas) (int .Values.server.dbMaxConns) $srvConns (int .Values.meta.replicas) (int .Values.meta.maxConns) $metaConns $reserved $total $cap) -}}
  {{- end -}}
{{- end -}}

{{- $agyModel := lower (trim (default "" .Values.demoHarness.agyModel)) -}}
{{- if not $agyModel -}}
  {{- fail "demoHarness.agyModel must be non-empty" -}}
{{- end -}}
{{- if or (eq $agyModel "pro") (contains "-pro" $agyModel) (contains "pro-" $agyModel) -}}
  {{- fail (printf "demoHarness.agyModel %q is rejected: pro models are not permitted (use gemini-4-hydrogen)" .Values.demoHarness.agyModel) -}}
{{- end -}}
{{- if ne .Values.agentRuntime.llmRoute "direct-gemini" -}}
  {{- fail (printf "invalid agentRuntime.llmRoute %q: must be \"direct-gemini\"" .Values.agentRuntime.llmRoute) -}}
{{- end -}}
{{- if not (trim (default "" .Values.agentRuntime.directGeminiHost)) -}}
  {{- fail "agentRuntime.directGeminiHost must be non-empty" -}}
{{- end -}}
{{- $dgPort := int .Values.agentRuntime.directGeminiPort -}}
{{- if or (lt $dgPort 1) (gt $dgPort 65535) -}}
  {{- fail (printf "agentRuntime.directGeminiPort must be in 1..65535 (got %d)" $dgPort) -}}
{{- end -}}
{{- $credUri := trim (default "" .Values.agentRuntime.geminiApiKeyCredentialUri) -}}
{{- if and .Values.demoHarness.subagentBroker.enabled (eq $mode "substrate") -}}
  {{- if not $credUri -}}
    {{- fail "agentRuntime.geminiApiKeyCredentialUri must be set to a Substrate credential URI (scheme://target) when demoHarness.subagentBroker.enabled=true and orchestrator.mode=\"substrate\"" -}}
  {{- end -}}
{{- end -}}
{{- if $credUri -}}
  {{- if or (hasPrefix "AIza" $credUri) (hasPrefix "aiza" (lower $credUri)) -}}
    {{- fail "agentRuntime.geminiApiKeyCredentialUri must be a Substrate credential URI (scheme://target), not a raw API key" -}}
  {{- end -}}
  {{- if not (regexMatch "^[a-zA-Z][a-zA-Z0-9+.-]*://[^[:space:]]+$" $credUri) -}}
    {{- fail "agentRuntime.geminiApiKeyCredentialUri must match scheme://target with no whitespace (for example secret://jj-server/gemini-api-key)" -}}
  {{- end -}}
{{- end -}}

{{- $reg := include "jj-server.imageRegistry" . -}}
{{- $globalReg := "" -}}
{{- if and .Values.global (hasKey .Values.global "imageRegistry") -}}
  {{- $globalReg = trim (default "" .Values.global.imageRegistry) -}}
{{- end -}}
{{- $topReg := trim (default "" .Values.imageRegistry) -}}
{{- $missingImgs := list -}}
{{- $needsServerImg := or .Values.server.enabled (and .Values.operator.enabled .Values.operator.emitCustomResources) (and (eq $ds "spanner-postgres") .Values.storage.spanner.pgAdapter.enabled .Values.server.migrateJobEnabled) -}}
{{- if and $needsServerImg (not (trim (default "" .Values.server.image.repository))) -}}
  {{- $missingImgs = append $missingImgs "server.image.repository" -}}
{{- end -}}
{{- $needsMetaImg := or .Values.meta.enabled (and .Values.operator.enabled .Values.operator.emitCustomResources) (and (eq $ds "spanner-postgres") .Values.storage.spanner.pgAdapter.enabled .Values.meta.migrateJobEnabled) -}}
{{- if and $needsMetaImg (not (trim (default "" .Values.meta.image.repository))) -}}
  {{- $missingImgs = append $missingImgs "meta.image.repository" -}}
{{- end -}}
{{- if and .Values.bazel.enabled .Values.build.enabled -}}
  {{- if not (trim (default "" .Values.build.image.repository)) -}}
    {{- $missingImgs = append $missingImgs "build.image.repository" -}}
  {{- end -}}
  {{- if and (eq $mode "k8s") (not (trim (default "" .Values.orchestrator.k8s.builderImage))) -}}
    {{- $missingImgs = append $missingImgs "orchestrator.k8s.builderImage" -}}
  {{- end -}}
{{- end -}}
{{- if .Values.operator.enabled -}}
  {{- if not (trim (default "" .Values.operator.image.repository)) -}}
    {{- $missingImgs = append $missingImgs "operator.image.repository" -}}
  {{- end -}}
  {{- if not (trim (default "" .Values.operator.seedImage.repository)) -}}
    {{- $missingImgs = append $missingImgs "operator.seedImage.repository" -}}
  {{- end -}}
{{- end -}}
{{- if and .Values.demoHarness.subagentBroker.enabled (eq $mode "substrate") (not (trim (default "" .Values.demoHarness.subagentBroker.image.repository))) -}}
  {{- $missingImgs = append $missingImgs "demoHarness.subagentBroker.image.repository" -}}
{{- end -}}
{{- if and .Values.client.cacheDaemon.enabled .Values.client.cacheDaemon.deployDaemonSet (not (trim (default "" .Values.client.cacheDaemon.image.repository))) -}}
  {{- $missingImgs = append $missingImgs "client.cacheDaemon.image.repository" -}}
{{- end -}}
{{- if and (not $reg) (gt (len $missingImgs) 0) -}}
  {{- fail (printf "global.imageRegistry (or explicit per-component image repositories) is required for enabled project-built images (%s). This project does not publish prebuilt container images. Build and push them to your registry first:\n  ./tools/build_all_images.sh --build-musl --registry <YOUR_REGISTRY> --tag v0.1.0 --push\nThen render or install with:\n  --set global.imageRegistry=<YOUR_REGISTRY>" (join ", " $missingImgs)) -}}
{{- end -}}
{{- if and .Values.bazel.enabled (not $globalReg) -}}
  {{- $bbVals := index .Values "bazel-build" | default dict -}}
  {{- $bbImgs := index $bbVals "images" | default dict -}}
  {{- $bbRunner := trim (default "" (index $bbImgs "runner")) -}}
  {{- $bbWorkers := index $bbVals "workers" | default dict -}}
  {{- $bbSched := index $bbVals "scheduler" | default dict -}}
  {{- $workersEnabled := true -}}
  {{- if hasKey $bbWorkers "enabled" -}}{{- $workersEnabled = index $bbWorkers "enabled" -}}{{- end -}}
  {{- $schedEnabled := true -}}
  {{- if hasKey $bbSched "enabled" -}}{{- $schedEnabled = index $bbSched "enabled" -}}{{- end -}}
  {{- if and (or $workersEnabled $schedEnabled) (not $bbRunner) -}}
    {{- if $topReg -}}
      {{- fail "imageRegistry is set, but global.imageRegistry and bazel-build.images.runner are empty while bazel.enabled=true. Pass --set global.imageRegistry=<YOUR_REGISTRY> so the embedded bazel-build subchart inherits the registry for bazel-build-runner, or set --set bazel-build.images.runner=<YOUR_REGISTRY>/bazel-build-runner@sha256:<DIGEST>." -}}
    {{- else -}}
      {{- fail "bazel.enabled=true requires a user-pushed bazel-build-runner image when bazel-build workers or scheduler are enabled. Push it with:\n  ./build/bazel-build-rbe/runner/build_and_push_runner.sh push <YOUR_REGISTRY>/bazel-build-runner:ubuntu24.04\nThen pass --set global.imageRegistry=<YOUR_REGISTRY> or --set bazel-build.images.runner=<YOUR_REGISTRY>/bazel-build-runner@sha256:<DIGEST>." -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- end -}}
