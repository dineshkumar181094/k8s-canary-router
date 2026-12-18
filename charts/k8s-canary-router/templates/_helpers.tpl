{{- define "router.name" -}}
{{- printf "%s-router" .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "router.id" -}}
{{- $id := printf "%s.%s" .Release.Name .Release.Namespace -}}
{{- printf "%s-%s" (include "router.name" . | trunc 49 | trimSuffix "-") (sha256sum $id | trunc 10) -}}
{{- end -}}

{{- define "router.selector" -}}
app.kubernetes.io/name: k8s-canary-router
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}
