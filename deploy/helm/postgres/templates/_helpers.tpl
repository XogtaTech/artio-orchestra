{{- define "artio-orchestra-postgres.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "artio-orchestra-postgres.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name (include "artio-orchestra-postgres.name" .) | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{- define "artio-orchestra-postgres.labels" -}}
app.kubernetes.io/name: {{ include "artio-orchestra-postgres.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}

{{- define "artio-orchestra-postgres.selectorLabels" -}}
app.kubernetes.io/name: {{ include "artio-orchestra-postgres.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "artio-orchestra-postgres.authSecret" -}}
{{- required "postgres.auth.existingSecret is required; provision credentials through ESO or a Kubernetes Secret" .Values.postgres.auth.existingSecret }}
{{- end }}

{{- define "artio-orchestra-postgres.tlsSecret" -}}
{{- required "postgres.tls.existingSecret is required when TLS is enabled" .Values.postgres.tls.existingSecret }}
{{- end }}

{{/*
An image reference from {repository, tag, digest}: pulled by digest when one
is set, with the tag kept as a readable label.
*/}}
{{- define "artio-orchestra-postgres.image" -}}
{{- .repository }}:{{ .tag }}{{ with .digest }}@{{ . }}{{ end }}
{{- end }}

{{/*
Checkov skip, as an annotation: the chart names no namespace of its own; Helm
installs it into the release namespace (helm install -n).
*/}}
{{- define "artio-orchestra-postgres.checkovNamespace" -}}
checkov.io/skip1: CKV_K8S_21=Installed into the Helm release namespace (helm install -n); the chart names none of its own
{{- end }}

{{/*
The container hardening every container in this chart shares. The pod-level
podSecurityContext sets the user, fsGroup and the RuntimeDefault seccomp
profile.
*/}}
{{- define "artio-orchestra-postgres.containerSecurityContext" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
runAsNonRoot: true
capabilities:
  drop: ["ALL"]
{{- end }}

{{/*
The database password as a mounted file, not an environment variable.
*/}}
{{- define "artio-orchestra-postgres.authVolume" -}}
- name: postgres-auth
  secret:
    secretName: {{ include "artio-orchestra-postgres.authSecret" . }}
    defaultMode: 0440
    items:
      - key: {{ .Values.postgres.auth.passwordKey }}
        path: password
{{- end }}
