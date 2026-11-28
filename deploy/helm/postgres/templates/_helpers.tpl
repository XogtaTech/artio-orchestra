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
