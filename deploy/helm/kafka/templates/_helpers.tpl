{{- define "artio-orchestra-kafka.name" -}}
{{- .Values.clusterName | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "artio-orchestra-kafka.labels" -}}
app.kubernetes.io/name: {{ include "artio-orchestra-kafka.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: artio-orchestra
{{- end -}}
