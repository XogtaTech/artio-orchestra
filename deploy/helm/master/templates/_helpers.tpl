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

{{/*
Identity exchange (docs/design/identity-exchange.md). The processes that
dispatch work — scheduler and outcome-consumer — read the profiles and hold
the issuer's signing key; the API holds only the public keys it publishes.
*/}}
{{- define "artio-orchestra-master.identityExchangeIssuer" -}}
{{- $issuer := .Values.master.identityExchange.issuer | default dict -}}
{{- if $issuer.url -}}true{{- end -}}
{{- end -}}

{{- define "artio-orchestra-master.identityExchangeDispatchEnv" -}}
{{- if .Values.master.identityExchange.enabled }}
- name: ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_FILE
  value: /etc/artio-orchestra/identity-exchange/exchange.json
{{- if include "artio-orchestra-master.identityExchangeIssuer" . }}
- name: ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL
  value: {{ .Values.master.identityExchange.issuer.url | quote }}
- name: ARTIO_ORCHESTRA_IDENTITY_ISSUER_KEY_FILE
  value: /var/run/artio-orchestra/identity-issuer/signing-key.pem
{{- end }}
{{- end }}
{{- end -}}

{{- define "artio-orchestra-master.identityExchangeDispatchMounts" -}}
{{- if .Values.master.identityExchange.enabled }}
- name: identity-exchange
  mountPath: /etc/artio-orchestra/identity-exchange
  readOnly: true
{{- if include "artio-orchestra-master.identityExchangeIssuer" . }}
- name: identity-issuer-signing
  mountPath: /var/run/artio-orchestra/identity-issuer
  readOnly: true
{{- end }}
{{- end }}
{{- end -}}

{{- define "artio-orchestra-master.identityExchangeApiEnv" -}}
{{- if and .Values.master.identityExchange.enabled (include "artio-orchestra-master.identityExchangeIssuer" .) .Values.master.identityExchange.issuer.serveDiscovery }}
- name: ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL
  value: {{ .Values.master.identityExchange.issuer.url | quote }}
- name: ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE
  value: /var/run/artio-orchestra/identity-issuer-public/public-keys.pem
{{- end }}
{{- end -}}

{{- define "artio-orchestra-master.identityExchangeApiMounts" -}}
{{- if and .Values.master.identityExchange.enabled (include "artio-orchestra-master.identityExchangeIssuer" .) .Values.master.identityExchange.issuer.serveDiscovery }}
- name: identity-issuer-public
  mountPath: /var/run/artio-orchestra/identity-issuer-public
  readOnly: true
{{- end }}
{{- end -}}

{{- define "artio-orchestra-master.identityExchangeVolumes" -}}
{{- if .Values.master.identityExchange.enabled }}
- name: identity-exchange
  configMap:
    name: {{ include "artio-orchestra-master.name" . }}-identity-exchange
{{- if include "artio-orchestra-master.identityExchangeIssuer" . }}
- name: identity-issuer-signing
  secret:
    secretName: {{ .Values.master.identityExchange.issuer.secretName }}
    defaultMode: 0400
    items:
      - key: {{ .Values.master.identityExchange.issuer.signingKeyKey }}
        path: signing-key.pem
{{- if .Values.master.identityExchange.issuer.serveDiscovery }}
- name: identity-issuer-public
  secret:
    secretName: {{ .Values.master.identityExchange.issuer.secretName }}
    items:
      - key: {{ .Values.master.identityExchange.issuer.publicKeysKey }}
        path: public-keys.pem
{{- end }}
{{- end }}
{{- end }}
{{- end -}}

{{- /*
Secrets reach every Master process as files named by NAME_FILE variables:
Artio Orchestra refuses a secret in a plain environment variable unless the
operator opts in with ARTIO_ALLOW_ENV_SECRETS. Each volume is owner-only
(defaultMode 0400); the pod's fsGroup makes it readable by the image's user.
*/ -}}
{{- define "artio-orchestra-master.postgresDsnVolume" -}}
- name: postgres-dsn
  secret:
    secretName: {{ .Values.master.postgres.secretName }}
    defaultMode: 0400
    items:
      - key: {{ .Values.master.postgres.secretKey }}
        path: dsn
{{- end -}}

{{- define "artio-orchestra-master.busDatabaseVolume" -}}
- name: bus-database
  secret:
    secretName: {{ .Values.bus.postgres.secretName }}
    defaultMode: 0400
    items:
      - key: {{ .Values.bus.postgres.secretKey }}
        path: dsn
{{- end -}}

{{- /*
The Kafka Secret is mounted whole: its TLS files and its SASL password, which
the process reads from the file named by ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD_FILE.
The username is not a secret and stays a variable.
*/ -}}
{{- define "artio-orchestra-master.kafkaVolume" -}}
- name: kafka-tls
  secret:
    secretName: {{ .Values.kafka.secretName }}
    defaultMode: 0400
{{- end -}}

{{- define "artio-orchestra-master.kafkaSaslEnv" -}}
- name: ARTIO_ORCHESTRA_KAFKA_SASL_USERNAME
  valueFrom:
    secretKeyRef:
      name: {{ .Values.kafka.secretName }}
      key: ARTIO_ORCHESTRA_KAFKA_SASL_USERNAME
- name: ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD_FILE
  value: /var/run/artio-orchestra/kafka/ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD
{{- end -}}

{{- /*
An optional CA certificate for the PostgreSQL servers the DSNs name, mounted
at /var/run/artio-orchestra/postgres-ca/ca.crt in every container that holds a
DSN, so a DSN can say sslmode=verify-full&sslrootcert=<that path>. Set
postgresTls.caSecretName to enable it. A CA certificate is not a secret: the
file is world-readable.
*/ -}}
{{- define "artio-orchestra-master.postgresCaMount" -}}
{{- if .Values.postgresTls.caSecretName }}
- name: postgres-ca
  mountPath: /var/run/artio-orchestra/postgres-ca
  readOnly: true
{{- end }}
{{- end -}}

{{- define "artio-orchestra-master.postgresCaVolume" -}}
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
{{- define "artio-orchestra-master.checkovNamespace" -}}
checkov.io/skip1: CKV_K8S_21=Installed into the Helm release namespace (helm install -n); the chart names none of its own
{{- end -}}

{{/*
Workloads add: the pull policy (release tags are immutable; image.pullPolicy
overrides it), the digest (release images are cosign-signed by digest; set
image.tag to <version>@sha256:<digest> to pin one) and the Kafka SASL
username, which is not a secret: passwords, keys and DSNs are files.
*/}}
{{- define "artio-orchestra-master.checkovWorkload" -}}
{{ include "artio-orchestra-master.checkovNamespace" . }}
checkov.io/skip2: CKV_K8S_15=Release tags are immutable so IfNotPresent is safe; image.pullPolicy overrides it
checkov.io/skip3: CKV_K8S_43=Release images are cosign-signed by digest; set image.tag to version@sha256:digest to pin
checkov.io/skip4: CKV_K8S_35=Only the Kafka SASL username, not a secret, is an env var; passwords, keys and DSNs are mounted files
{{- end -}}

{{/*
The retention settings. `helm upgrade --reuse-values` from a chart before
v1.6.6 brings values without master.retention, and from v1.6.6 one without
batchSize and purgeIntervalSeconds, so each falls back to the default
values.yaml documents.
*/}}
{{- define "artio-orchestra-master.retentionDays" -}}
{{- (.Values.master.retention | default dict).days | default 30 | int64 -}}
{{- end }}

{{- define "artio-orchestra-master.auditRetentionDays" -}}
{{- (.Values.master.retention | default dict).auditDays | default 365 | int64 -}}
{{- end }}

{{/*
The evidence verification keys. `helm upgrade --reuse-values` from a chart
before v1.6.7 brings values without master.governance.
*/}}
{{- define "artio-orchestra-master.governanceKeys" -}}
{{- (.Values.master.governance | default dict).verificationKeys | default dict | toJson -}}
{{- end }}

{{- define "artio-orchestra-master.governanceEnv" -}}
{{- $files := dict -}}
{{- range $id, $pem := include "artio-orchestra-master.governanceKeys" . | fromJson -}}
{{- $_ := set $files $id (printf "/var/run/artio-orchestra/governance-keys/%s.pem" $id) -}}
{{- end -}}
{{- if $files }}
- name: ARTIO_ORCHESTRA_GOVERNANCE_VERIFICATION_KEYS
  value: {{ $files | toJson | quote }}
{{- with (.Values.master.governance | default dict).sourceKeys }}
- name: ARTIO_ORCHESTRA_GOVERNANCE_SOURCE_KEYS
  value: {{ . | toJson | quote }}
{{- end }}
{{- end }}
{{- end }}

{{- define "artio-orchestra-master.retentionPurgeEnv" -}}
- name: ARTIO_ORCHESTRA_RETENTION_BATCH_SIZE
  value: {{ (.Values.master.retention | default dict).batchSize | default 1000 | int64 | quote }}
- name: ARTIO_ORCHESTRA_RETENTION_PURGE_INTERVAL_SECONDS
  value: {{ (.Values.master.retention | default dict).purgeIntervalSeconds | default 3600 | int64 | quote }}
{{- end }}
