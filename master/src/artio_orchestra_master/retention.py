from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from threading import RLock
from time import monotonic
from typing import Dict, Optional

from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


# While audit records older than the cutoff remain, each run purges them in
# batches for up to a second and the next run follows ten seconds later, so a
# backlog drains without holding up the consumer that runs the purge.
AUDIT_PURGE_SECONDS = 1.0
AUDIT_BACKLOG_INTERVAL_SECONDS = 10.0


@dataclass(frozen=True)
class RetentionPolicy:
    terminal_days: int = 30
    # The operator audit log alone. PCI DSS v4.0.1 requirement 10.5.1 asks
    # for at least 12 months of audit log history.
    audit_days: int = 365
    purge_interval_seconds: float = 3600.0
    batch_size: int = 1000

    def __post_init__(self) -> None:
        if self.terminal_days < 1:
            raise ValueError("retention days must be positive")
        if self.audit_days < 1:
            raise ValueError("audit retention days must be positive")
        if self.purge_interval_seconds <= 0:
            raise ValueError("retention purge interval must be positive")
        if self.batch_size < 1:
            raise ValueError("retention purge batch size must be positive")


@dataclass(frozen=True)
class RetentionReport:
    purged: Dict[str, int]

    @property
    def total(self) -> int:
        return sum(self.purged.values())


class PostgresRetentionMetrics:
    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "retention-metrics")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

    def record(self, report: RetentionReport, at: datetime) -> None:
        timestamp = at.astimezone(timezone.utc).isoformat()
        with self._lock, self._connection:
            self._increment("artio_orchestra_retention_runs_total", 1, timestamp)
            self._increment("artio_orchestra_retention_rows_purged_total", report.total, timestamp)
            for domain, count in report.purged.items():
                self._increment(
                    "artio_orchestra_retention_rows_purged_total_{}".format(domain),
                    count,
                    timestamp,
                )
            self._set("artio_orchestra_retention_last_run_timestamp_seconds", at.timestamp(), timestamp)

    def record_failure(self, at: datetime) -> None:
        timestamp = at.astimezone(timezone.utc).isoformat()
        with self._lock, self._connection:
            self._increment("artio_orchestra_retention_failures_total", 1, timestamp)

    def record_worker_cycle(self, worker: str, at: datetime) -> None:
        timestamp = at.astimezone(timezone.utc).isoformat()
        metric = 'artio_orchestra_worker_cycles_total{{worker="{}"}}'.format(worker)
        with self._lock, self._connection:
            self._increment(metric, 1, timestamp)
            self._set(
                'artio_orchestra_worker_last_success_timestamp_seconds{{worker="{}"}}'.format(worker),
                at.timestamp(),
                timestamp,
            )

    def record_worker_failure(self, worker: str, at: datetime) -> None:
        timestamp = at.astimezone(timezone.utc).isoformat()
        metric = 'artio_orchestra_worker_failures_total{{worker="{}"}}'.format(worker)
        with self._lock, self._connection:
            self._increment(metric, 1, timestamp)

    def record_api_request(self, method: str, status_code: int, at: datetime) -> None:
        timestamp = at.astimezone(timezone.utc).isoformat()
        metric = 'artio_orchestra_api_requests_total{{method="{}",status="{}"}}'.format(
            method, status_code
        )
        with self._lock, self._connection:
            self._increment(metric, 1, timestamp)

    def set_gauge(self, metric: str, value: float, at: datetime) -> None:
        """Set one metric (a full Prometheus series name, labels included)."""
        timestamp = at.astimezone(timezone.utc).isoformat()
        with self._lock, self._connection:
            self._set(metric, value, timestamp)

    def increment(self, metric: str, amount: int, at: datetime) -> None:
        """Add to one counter (a full Prometheus series name, labels included)."""
        timestamp = at.astimezone(timezone.utc).isoformat()
        with self._lock, self._connection:
            self._increment(metric, amount, timestamp)

    def prometheus(self) -> str:
        with self._lock:
            rows = self._connection.execute(
                "SELECT metric, value FROM retention_metrics ORDER BY metric"
            ).fetchall()
        lines = []
        for metric, value in rows:
            rendered = str(int(value)) if float(value).is_integer() else str(value)
            lines.append("{} {}".format(metric, rendered))
        return "\n".join(lines) + ("\n" if lines else "")

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    def _increment(self, metric: str, amount: int, timestamp: str) -> None:
        self._connection.execute(
            """
            INSERT INTO retention_metrics (metric, value, updated_at)
            VALUES (%s, %s, %s)
            ON CONFLICT(metric) DO UPDATE SET
                value = retention_metrics.value + excluded.value,
                updated_at = excluded.updated_at
            """,
            (metric, amount, timestamp),
        )

    def _set(self, metric: str, value: float, timestamp: str) -> None:
        self._connection.execute(
            """
            INSERT INTO retention_metrics (metric, value, updated_at)
            VALUES (%s, %s, %s)
            ON CONFLICT(metric) DO UPDATE SET
                value = excluded.value,
                updated_at = excluded.updated_at
            """,
            (metric, value, timestamp),
        )


class MasterRetentionCoordinator:
    def __init__(
        self,
        policy: RetentionPolicy,
        state_store=None,
        dispatch_outbox=None,
        notification_outbox=None,
        audit_store=None,
        metrics_store=None,
    ) -> None:
        self._policy = policy
        self._state_store = state_store
        self._dispatch_outbox = dispatch_outbox
        self._notification_outbox = notification_outbox
        self._audit_store = audit_store
        self._metrics_store = metrics_store
        self._audit_backlog = False
        self._next_full_run: Optional[datetime] = None

    @property
    def purge_interval_seconds(self) -> float:
        """How long to wait before the next run: less while audit records are overdue."""
        if self._audit_backlog:
            return min(AUDIT_BACKLOG_INTERVAL_SECONDS, self._policy.purge_interval_seconds)
        return self._policy.purge_interval_seconds

    def run_once(self, now: Optional[datetime] = None) -> RetentionReport:
        current = now or datetime.now(timezone.utc)
        if current.tzinfo is None:
            raise ValueError("retention run time must be timezone-aware")
        cutoff = _cutoff(current, self._policy.terminal_days)
        purged: Dict[str, int] = {}
        # An early run, there only for the audit backlog, leaves the rest alone.
        audit_only = (
            self._audit_backlog
            and self._next_full_run is not None
            and current < self._next_full_run
        )
        if not audit_only:
            self._next_full_run = current + timedelta(seconds=self._policy.purge_interval_seconds)
        try:
            if self._state_store is not None and not audit_only:
                purged["scheduler_runs"] = self._state_store.purge_runs(
                    cutoff, self._policy.batch_size
                )
                purged["scheduler_events"] = self._state_store.purge_consumed_events(
                    cutoff, self._policy.batch_size
                )
                purged["resource_reservations"] = self._state_store.purge_released_reservations(
                    cutoff, self._policy.batch_size
                )
            if self._dispatch_outbox is not None and not audit_only:
                purged["dispatch_outbox"] = self._dispatch_outbox.purge_sent(
                    cutoff, self._policy.batch_size
                )
            if self._notification_outbox is not None and not audit_only:
                purged["notification_outbox"] = self._notification_outbox.purge_sent(
                    cutoff, self._policy.batch_size
                )
            if self._audit_store is not None:
                purged["audit_records"] = self._purge_audit(
                    _cutoff(current, self._policy.audit_days)
                )
            report = RetentionReport(purged)
            if self._metrics_store is not None:
                self._metrics_store.record(report, current)
            return report
        except Exception:
            if self._metrics_store is not None:
                self._metrics_store.record_failure(current)
            raise

    def _purge_audit(self, cutoff: datetime) -> int:
        """Batches, each its own short transaction, until none is due or time is up."""
        deadline = monotonic() + AUDIT_PURGE_SECONDS
        total = 0
        while True:
            count = self._audit_store.purge_before(cutoff, self._policy.batch_size)
            total += count
            self._audit_backlog = count >= self._policy.batch_size
            if not self._audit_backlog or monotonic() >= deadline:
                return total


def _cutoff(current: datetime, days: int) -> datetime:
    try:
        return current.astimezone(timezone.utc) - timedelta(days=days)
    except OverflowError:  # longer ago than there are dates: nothing is due
        return datetime.min.replace(tzinfo=timezone.utc)
