{{- define "raaga-kafka.name" -}}
{{- .Values.clusterName | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "raaga-kafka.labels" -}}
app.kubernetes.io/name: {{ include "raaga-kafka.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: raaga
{{- end -}}
