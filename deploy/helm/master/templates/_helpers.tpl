{{- define "artio-orchestra-master.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "artio-orchestra-master.labels" -}}
app.kubernetes.io/name: {{ include "artio-orchestra-master.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: artio-orchestra
{{- end -}}

{{- define "artio-orchestra-master.serviceAccountName" -}}
{{- if .Values.master.serviceAccount.create -}}
{{- default (include "artio-orchestra-master.name" .) .Values.master.serviceAccount.name -}}
{{- else -}}
{{- required "master.serviceAccount.name is required when create is false" .Values.master.serviceAccount.name -}}
{{- end -}}
{{- end -}}
