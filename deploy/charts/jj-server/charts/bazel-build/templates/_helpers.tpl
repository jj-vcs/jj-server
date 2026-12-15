{{- define "bazel-build.validate" -}}
{{- $mode := .Values.orchestrator.mode -}}
{{- if not (or (eq $mode "substrate") (eq $mode "k8s")) -}}
{{- fail (printf "unsupported orchestrator.mode %q: must be \"substrate\" or \"k8s\"" $mode) -}}
{{- end -}}
{{- if and (not .Values.parentManagedConfigs) (or .Values.workers.enabled .Values.scheduler.enabled) -}}
  {{- $explicitRunner := trim (default "" .Values.images.runner) -}}
  {{- $globalReg := "" -}}
  {{- if and .Values.global (hasKey .Values.global "imageRegistry") -}}
    {{- $globalReg = trim (default "" .Values.global.imageRegistry) -}}
  {{- end -}}
  {{- if and (not $explicitRunner) (not $globalReg) -}}
    {{- fail "bazel-build requires a user-pushed bazel-build-runner image when workers.enabled or scheduler.enabled is true (this project does not publish prebuilt images). Push it with:\n  ./build/bazel-build-rbe/runner/build_and_push_runner.sh push <YOUR_REGISTRY>/bazel-build-runner:ubuntu24.04\nThen pass --set global.imageRegistry=<YOUR_REGISTRY> (not top-level imageRegistry) or --set images.runner=<YOUR_REGISTRY>/bazel-build-runner@sha256:<DIGEST>." -}}
  {{- end -}}
{{- end -}}
{{- end -}}

{{- define "bazel-build.isSubstrate" -}}
{{- if eq .Values.orchestrator.mode "substrate" }}true{{- end -}}
{{- end -}}

{{- define "bazel-build.namespace" -}}
{{- $globalBuild := "" -}}
{{- $globalNs := "" -}}
{{- if .Values.global -}}
  {{- if hasKey .Values.global "buildNamespace" -}}{{- $globalBuild = .Values.global.buildNamespace -}}{{- end -}}
  {{- if hasKey .Values.global "namespaceOverride" -}}{{- $globalNs = .Values.global.namespaceOverride -}}{{- end -}}
{{- end -}}
{{- coalesce $globalBuild $globalNs .Values.namespace "jj-server-build" -}}
{{- end -}}

{{- define "bazel-build.systemNamespace" -}}
{{- $globalSys := "" -}}
{{- $globalNs := "" -}}
{{- if .Values.global -}}
  {{- if hasKey .Values.global "systemNamespace" -}}{{- $globalSys = .Values.global.systemNamespace -}}{{- end -}}
  {{- if hasKey .Values.global "namespaceOverride" -}}{{- $globalNs = .Values.global.namespaceOverride -}}{{- end -}}
{{- end -}}
{{- coalesce $globalSys $globalNs .Values.systemNamespace "jj-server-system" -}}
{{- end -}}

{{- define "bazel-build.networkPoliciesEnabled" -}}
{{- $enabled := .Values.networkPolicies.enabled -}}
{{- if and .Values.global (hasKey .Values.global "networkPoliciesEnabled") -}}
  {{- $enabled = .Values.global.networkPoliciesEnabled -}}
{{- end -}}
{{- if $enabled }}true{{- end -}}
{{- end -}}

{{- define "bazel-build.masterCidr" -}}
{{- $globalCidr := "" -}}
{{- if and .Values.global (hasKey .Values.global "masterCidr") -}}
  {{- $globalCidr = .Values.global.masterCidr -}}
{{- end -}}
{{- coalesce $globalCidr .Values.network.masterCidr -}}
{{- end -}}

{{- define "bazel-build.runnerImage" -}}
{{- $explicit := trim (default "" .Values.images.runner) -}}
{{- if $explicit -}}
{{- $explicit | trimPrefix "docker://" -}}
{{- else -}}
{{- $globalReg := "" -}}
{{- if and .Values.global (hasKey .Values.global "imageRegistry") -}}
  {{- $globalReg = trim (default "" .Values.global.imageRegistry) | trimSuffix "/" -}}
{{- end -}}
{{- $digest := default "sha256:76b8fd31c6cc3de3a409b1abc7188409f76931c0b9889bf90c28dd6e869f759c" .Values.images.runnerDigest -}}
{{- printf "%s/bazel-build-runner@%s" $globalReg $digest -}}
{{- end -}}
{{- end -}}

{{- define "bazel-build.gkeIssuer" -}}
{{- $defaultIssuer := "https://container.googleapis.com/v1/projects/my-gcp-project/locations/us-central1-a/clusters/jj-server" -}}
{{- $feIssuer := default "" .Values.frontend.gkeIssuer -}}
{{- $jwksIssuer := default "" .Values.jwks.gkeIssuer -}}
{{- $gcpProj := default "" .Values.observability.gcpProject -}}
{{- $gcpZone := default "us-central1-a" .Values.observability.gcpZone -}}
{{- $clusterName := default "jj-server" .Values.observability.clusterName -}}
{{- if and $feIssuer (ne $feIssuer $defaultIssuer) -}}
{{- $feIssuer -}}
{{- else if and $jwksIssuer (ne $jwksIssuer $defaultIssuer) -}}
{{- $jwksIssuer -}}
{{- else if and $gcpProj (ne $gcpProj "my-gcp-project") -}}
{{- printf "https://container.googleapis.com/v1/projects/%s/locations/%s/clusters/%s" $gcpProj $gcpZone $clusterName -}}
{{- else -}}
{{- default $defaultIssuer $feIssuer -}}
{{- end -}}
{{- end -}}

{{- define "bazel-build.gkeJwksUri" -}}
{{- $defaultIssuer := "https://container.googleapis.com/v1/projects/my-gcp-project/locations/us-central1-a/clusters/jj-server" -}}
{{- $defaultUri := "https://container.googleapis.com/v1/projects/my-gcp-project/locations/us-central1-a/clusters/jj-server/jwks" -}}
{{- $uri := default "" .Values.jwks.gkeJwksUri -}}
{{- $issuer := include "bazel-build.gkeIssuer" . -}}
{{- if and $uri (ne $uri $defaultUri) -}}
{{- $uri -}}
{{- else if ne $issuer $defaultIssuer -}}
{{- printf "%s/jwks" (trimSuffix "/" $issuer) -}}
{{- else -}}
{{- default $defaultUri $uri -}}
{{- end -}}
{{- end -}}

{{- define "bazel-build.ciServiceAccount" -}}
{{- $defaultCi := "jj-server-ci@my-gcp-project.iam.gserviceaccount.com" -}}
{{- $ci := default "" .Values.frontend.ciServiceAccount -}}
{{- if and $ci (ne $ci $defaultCi) -}}
{{- $ci -}}
{{- else if and .Values.observability.gcpProject (ne .Values.observability.gcpProject "my-gcp-project") -}}
{{- printf "jj-server-ci@%s.iam.gserviceaccount.com" .Values.observability.gcpProject -}}
{{- else -}}
{{- default $defaultCi $ci -}}
{{- end -}}
{{- end -}}

{{- define "bazel-build.otelGcpServiceAccount" -}}
{{- $defaultOtel := "bazel-build-otel@my-gcp-project.iam.gserviceaccount.com" -}}
{{- $otel := default "" .Values.observability.otelGcpServiceAccount -}}
{{- if and $otel (ne $otel $defaultOtel) -}}
{{- $otel -}}
{{- else if and .Values.observability.gcpProject (ne .Values.observability.gcpProject "my-gcp-project") -}}
{{- printf "bazel-build-otel@%s.iam.gserviceaccount.com" .Values.observability.gcpProject -}}
{{- else -}}
{{- default $defaultOtel $otel -}}
{{- end -}}
{{- end -}}

{{- define "bazel-build.actorJwtIssuer" -}}
{{- $defaultIssuer := "https://idp.ate-system.svc" -}}
{{- $subIssuer := "" -}}
{{- if and .Values.orchestrator (hasKey .Values.orchestrator "substrate") .Values.orchestrator.substrate -}}
  {{- $subIssuer = default "" (index .Values.orchestrator.substrate "actorJwtIssuer") -}}
{{- end -}}
{{- $jwksIssuer := "" -}}
{{- if and .Values.jwks (hasKey .Values.jwks "actorJwtIssuer") -}}
  {{- $jwksIssuer = default "" .Values.jwks.actorJwtIssuer -}}
{{- end -}}
{{- if and $subIssuer (ne $subIssuer $defaultIssuer) -}}
{{- $subIssuer -}}
{{- else if $jwksIssuer -}}
{{- $jwksIssuer -}}
{{- else -}}
{{- default $defaultIssuer $subIssuer -}}
{{- end -}}
{{- end -}}
