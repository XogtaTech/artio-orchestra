{{- define "raaga-master.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "raaga-master.labels" -}}
app.kubernetes.io/name: {{ include "raaga-master.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: raaga
{{- end -}}

{{- define "raaga-master.serviceAccountName" -}}
{{- if .Values.master.serviceAccount.create -}}
{{- default (include "raaga-master.name" .) .Values.master.serviceAccount.name -}}
{{- else -}}
{{- required "master.serviceAccount.name is required when create is false" .Values.master.serviceAccount.name -}}
{{- end -}}
{{- end -}}
