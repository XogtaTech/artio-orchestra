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

{{/*
Checkov skips, as annotations (checkov.io/skipN: CHECK=reason), for checks
that do not fit an installable chart. Namespace: the chart sets none of its
own; Helm installs into the release namespace (helm install -n).
*/}}
{{- define "artio-orchestra-agent.checkovNamespace" -}}
checkov.io/skip1: CKV_K8S_21=Installed into the Helm release namespace (helm install -n); the chart names none of its own
{{- end -}}

{{/*
Workloads add: the pull policy (release tags are immutable; image.pullPolicy
overrides it), the digest (release images are cosign-signed by digest; set
image.tag to <version>@sha256:<digest> to pin one) and the Kafka SASL
username, which is not a secret: passwords, keys and DSNs are files.
*/}}
{{- define "artio-orchestra-agent.checkovWorkload" -}}
{{ include "artio-orchestra-agent.checkovNamespace" . }}
checkov.io/skip2: CKV_K8S_15=Release tags are immutable so IfNotPresent is safe; image.pullPolicy overrides it
checkov.io/skip3: CKV_K8S_43=Release images are cosign-signed by digest; set image.tag to version@sha256:digest to pin
checkov.io/skip4: CKV_K8S_35=Only the Kafka SASL username, not a secret, is an env var; passwords, keys and DSNs are mounted files
{{- end -}}

{{/*
The retention settings. `helm upgrade --reuse-values` from a chart before
v1.6.7 brings values without agent.retention, so each falls back to the
default values.yaml documents.
*/}}
{{/* The seconds a stopping Agent waits for its local jobs; an earlier
     chart's values, kept with --reuse-values, do not have it. */}}
{{- define "artio-orchestra-agent.stopLimitSeconds" -}}
{{- $limit := .Values.agent.stopLimitSeconds -}}
{{- if kindIs "invalid" $limit }}600{{ else }}{{ $limit | int64 }}{{ end -}}
{{- end }}

{{- define "artio-orchestra-agent.retentionEnv" -}}
{{- $retention := .Values.agent.retention | default dict -}}
- name: ARTIO_ORCHESTRA_RETENTION_DAYS
  value: {{ $retention.days | default 30 | int64 | quote }}
- name: ARTIO_ORCHESTRA_RETENTION_BATCH_SIZE
  value: {{ $retention.batchSize | default 1000 | int64 | quote }}
- name: ARTIO_ORCHESTRA_RETENTION_PURGE_INTERVAL_SECONDS
  value: {{ $retention.purgeIntervalSeconds | default 3600 | int64 | quote }}
{{- end }}
