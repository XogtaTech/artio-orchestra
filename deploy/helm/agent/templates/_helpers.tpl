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

{{- /*
An optional CA certificate for the PostgreSQL servers the DSNs name, mounted
at /var/run/artio-orchestra/postgres-ca/ca.crt in every container that holds a
DSN, so a DSN can say sslmode=verify-full&sslrootcert=<that path>. Set
postgresTls.caSecretName to enable it. A CA certificate is not a secret: the
file is world-readable.
*/ -}}
{{- define "artio-orchestra-agent.postgresCaMount" -}}
{{- if .Values.postgresTls.caSecretName }}
- name: postgres-ca
  mountPath: /var/run/artio-orchestra/postgres-ca
  readOnly: true
{{- end }}
{{- end -}}

{{- define "artio-orchestra-agent.postgresCaVolume" -}}
{{- if .Values.postgresTls.caSecretName }}
- name: postgres-ca
  secret:
    secretName: {{ .Values.postgresTls.caSecretName }}
    defaultMode: 0444
    items:
      - key: {{ .Values.postgresTls.caSecretKey }}
        path: ca.crt
{{- end }}
{{- end -}}
