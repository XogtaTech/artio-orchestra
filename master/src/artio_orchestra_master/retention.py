from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import partial
from threading import RLock
from typing import Callable, Dict, Optional, Set

from artio_orchestra_core.retention import BACKLOG_INTERVAL_SECONDS, drain
from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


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
        message_bus=None,
        dispatch_ledger=None,
        run_requests=None,
        consumer_retries=None,
    ) -> None:
        self._policy = policy
        self._state_store = state_store
        self._dispatch_outbox = dispatch_outbox
        self._notification_outbox = notification_outbox
        self._audit_store = audit_store
        self._metrics_store = metrics_store
        self._message_bus = message_bus
        self._dispatch_ledger = dispatch_ledger
        self._run_requests = run_requests
        self._consumer_retries = consumer_retries
        # The domains whose last batch was full: rows may still be overdue.
        self._backlog: Set[str] = set()
        self._next_full_run: Optional[datetime] = None

    @property
    def purge_interval_seconds(self) -> float:
        """How long to wait before the next run: less while rows are overdue."""
        if self._backlog:
            return min(BACKLOG_INTERVAL_SECONDS, self._policy.purge_interval_seconds)
        return self._policy.purge_interval_seconds

    def run_once(self, now: Optional[datetime] = None) -> RetentionReport:
        current = now or datetime.now(timezone.utc)
        if current.tzinfo is None:
            raise ValueError("retention run time must be timezone-aware")
        purges = self._purges(current)
        if self._backlog and self._next_full_run is not None and current < self._next_full_run:
            # An early run, there only for the backlog, leaves the rest alone.
            purges = {name: purge for name, purge in purges.items() if name in self._backlog}
        else:
            self._next_full_run = current + timedelta(seconds=self._policy.purge_interval_seconds)
        try:
            purged, self._backlog = drain(purges, self._policy.batch_size)
            report = RetentionReport(purged)
            if self._metrics_store is not None:
                self._metrics_store.record(report, current)
            return report
        except Exception:
            if self._metrics_store is not None:
                self._metrics_store.record_failure(current)
            raise

    def _purges(self, current: datetime) -> Dict[str, Callable[[], int]]:
        """What removes one batch of each domain this process purges."""
        cutoff = _cutoff(current, self._policy.terminal_days)
        limit = self._policy.batch_size
        purges: Dict[str, Callable[[], int]] = {}
        if self._state_store is not None:
            purges["scheduler_runs"] = partial(self._state_store.purge_runs, cutoff, limit)
            purges["scheduler_run_attempts"] = partial(
                self._state_store.purge_orphaned_attempts, cutoff, limit
            )
            purges["scheduler_events"] = partial(self._state_store.purge_consumed_events, cutoff, limit)
            purges["resource_reservations"] = partial(
                self._state_store.purge_released_reservations, cutoff, limit
            )
        if self._dispatch_outbox is not None:
            purges["dispatch_outbox"] = partial(self._dispatch_outbox.purge_sent, cutoff, limit)
        if self._notification_outbox is not None:
            purges["notification_outbox"] = partial(self._notification_outbox.purge_sent, cutoff, limit)
        if self._message_bus is not None:
            purges["bus_messages"] = partial(self._message_bus.purge_consumed_before, cutoff, limit)
        if self._dispatch_ledger is not None:
            purges["scheduler_dispatches"] = partial(self._dispatch_ledger.purge_dispatches, cutoff, limit)
            purges["scheduler_skipped_slots"] = partial(self._dispatch_ledger.purge_skipped, cutoff, limit)
        if self._run_requests is not None:
            purges["run_requests"] = partial(self._run_requests.purge_settled, cutoff, limit)
        if self._consumer_retries is not None:
            purges["consumer_retries"] = partial(self._consumer_retries.purge_completed, cutoff, limit)
        if self._audit_store is not None:
            purges["audit_records"] = partial(
                self._audit_store.purge_before, _cutoff(current, self._policy.audit_days), limit
            )
        return purges


def _cutoff(current: datetime, days: int) -> datetime:
    try:
        return current.astimezone(timezone.utc) - timedelta(days=days)
    except OverflowError:  # longer ago than there are dates: nothing is due
        return datetime.min.replace(tzinfo=timezone.utc)
