# Artio Orchestra commercial packaging

> Commercial draft for design-partner discussion. Prices are not a public offer and require approval before publication.

## Meter

The billing meter is **ORCHESTRATED_WORKLOADS**: one unique work dispatch accepted by Artio Orchestra for a project. Scheduler, manual, and recovery dispatches use the same meter.

Transport retries with the same dispatch ID are counted once. A recovery rerun has a new deterministic dispatch ID and is a new workload. Usage is grouped by UTC calendar month. Agents, users, jobs, environments, and retained run records are not metered.

`ARTIO_ORCHESTRA_WORKLOAD_ALLOWANCES` configures enforced monthly project limits as a JSON object, for example:

```json
{"finance": 50000, "marketing": 10000}
```

A missing project limit records usage without blocking. An exhausted limit rejects dispatch before Kafka publication or outbox insertion.

## Draft price sheet

| Package | Monthly platform fee | Included workloads | Draft overage | Intended use |
|---|---:|---:|---:|---|
| Design Partner | CAD 1,500 | 10,000 | CAD 0.05/workload | Production evaluation, up to 3 environments |
| Growth | CAD 4,500 | 50,000 | CAD 0.04/workload | Department deployment, standard support |
| Enterprise | CAD 9,500 | 150,000 | CAD 0.03/workload | Multi-project deployment, priority support |
| Regulated Enterprise | Custom | Custom | Custom | Private deployment, evidence retention, contractual SLA |

All tiers require a term sheet defining support hours, data residency, retention storage, professional services, taxes, and annual prepayment discount. Third-party compute, Kafka, object storage, and notification-provider charges are excluded.

## Usage operations

Use `GET /projects/{project_id}/metering/workloads?period=YYYY-MM` for project usage. Add `format=CSV` for finance-system export. Usage records are append-only by dispatch ID; changing an allowance does not rewrite measured usage.
