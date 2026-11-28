# Artio Orchestra Observability

The Master API exposes Prometheus text metrics at `/metrics`. Enable the
Master chart `master.observability.serviceMonitor` when the Prometheus
Operator is installed, or configure an equivalent scrape target for the API
Service. The dashboard and alert rules in this directory are intentionally
vendor-neutral except for the Grafana dashboard JSON format.

## SLOs

- API availability: 99.9% successful `/health/ready` responses over 30 days.
- Worker progress: every scheduler, outcome-consumer, and notification-delivery
  worker records a successful cycle within 120 seconds.
- Retention maintenance: fewer than 1% failed cleanup cycles over 24 hours.
- Child health: investigate any project with a stale child heartbeat for more
  than 15 minutes.

Trace context uses the W3C `traceparent` header. JSON logs include trace and
span IDs when a request supplies or creates a trace context, allowing API
requests to be correlated with audit records and downstream Kafka envelopes.