{{- define "raaga-agent.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "raaga-agent.labels" -}}
app.kubernetes.io/name: {{ include "raaga-agent.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: raaga
{{- end -}}

{{- define "raaga-agent.serviceAccountName" -}}
{{- if .Values.agent.serviceAccount.create -}}
{{- default (include "raaga-agent.name" .) .Values.agent.serviceAccount.name -}}
{{- else -}}
{{- required "agent.serviceAccount.name is required when create is false" .Values.agent.serviceAccount.name -}}
{{- end -}}
{{- end -}}
