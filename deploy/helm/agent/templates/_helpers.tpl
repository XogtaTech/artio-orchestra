{{- define "artio-orchestra-agent.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "artio-orchestra-agent.labels" -}}
app.kubernetes.io/name: {{ include "artio-orchestra-agent.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: artio-orchestra
{{- end -}}

{{- define "artio-orchestra-agent.serviceAccountName" -}}
{{- if .Values.agent.serviceAccount.create -}}
{{- default (include "artio-orchestra-agent.name" .) .Values.agent.serviceAccount.name -}}
{{- else -}}
{{- required "agent.serviceAccount.name is required when create is false" .Values.agent.serviceAccount.name -}}
{{- end -}}
{{- end -}}
