{{- define "jj-server-infra.validate" -}}
{{- $mode := .Values.orchestrator.mode -}}
{{- if not (or (eq $mode "substrate") (eq $mode "k8s")) -}}
{{- fail (printf "unsupported orchestrator.mode %q: must be \"substrate\" or \"k8s\"" $mode) -}}
{{- end -}}
{{- end -}}

{{- define "jj-server-infra.isSubstrate" -}}
{{- if eq .Values.orchestrator.mode "substrate" }}true{{- end -}}
{{- end -}}
