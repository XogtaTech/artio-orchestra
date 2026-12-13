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
