"""Purging the dispatch ledger, run requests and the Master's retry history
(docs/retention.md): what must stay, and that a purge never makes a job run
again."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
import pytest

from artio_orchestra_calendar import CalendarRegistry
from artio_orchestra_core import (
    ContractCodec,
    DependencyCondition,
    JobDependency,
    MisfirePolicy,
    OutcomeStatus,
)
from artio_orchestra_kafka import ConsumerRetryCoordinator, ConsumerRetrySettings, InMemoryBus, TopicNames
from artio_orchestra_master.app import MasterSettings, OutcomeConsumerApplication, SchedulerApplication
from artio_orchestra_master.consumer_retries import PostgresConsumerRetryStore
from artio_orchestra_master.heartbeats import HeartbeatConsumer
from artio_orchestra_master.outcomes import OutcomeConsumer
from artio_orchestra_master.run_requests import PostgresRunRequestStore, RunRequest
from artio_orchestra_master.scheduler import MasterScheduler, SchedulerState
from artio_orchestra_master.scheduler_loop import PostgresDispatchLedger, SchedulerLoop
from tests.secret_files import secret_file
from tests.unit.test_heartbeats import reporter
from tests.unit.test_master_app import environment
from tests.unit.test_scheduler_loop import Dispatcher, Schedules, States, scheduled
from tests.unit.test_scheduler_state_store import outcome

ROOT = Path(__file__).resolve().parents[2]
OLD = datetime(2026, 1, 1, 13, 0, tzinfo=timezone.utc)
CUTOFF = datetime(2026, 7, 1, tzinfo=timezone.utc)
FAR = datetime(2100, 1, 1, tzinfo=timezone.utc)


def _loop(ledger, candidate, state=None, **options):
    dispatcher = Dispatcher()
    return dispatcher, SchedulerLoop(
        MasterScheduler(CalendarRegistry(), dispatcher), Schedules(candidate),
        States(state or SchedulerState()), ledger, **options)


@pytest.mark.parametrize("enabled", (True, False))
def test_a_job_does_not_run_again_for_a_dependency_that_finished_long_ago(postgres_dsn, enabled) -> None:
    """Its slot is the moment the dependency finished, evaluated on every pass
    until it finishes again. The run's own outcome may never have come."""
    base, ledger = scheduled(), PostgresDispatchLedger(postgres_dsn)
    build = replace(
        base, job=replace(base.job, job_id="build", enabled=enabled), time_trigger=None,
        dependencies=(JobDependency(job_id="extract", condition=DependencyCondition.SUCCESS),))
    settled = 0
    for day in range(3):  # each completion settles one slot
        state = SchedulerState(
            outcomes={("finance", "extract"): OutcomeStatus.SUCCESS},
            outcome_times={("finance", "extract"): OLD + timedelta(days=day)})
        settled += _loop(ledger, build, state)[1].run_once(OLD + timedelta(days=day, minutes=5)).dispatched
    assert settled == (3 if enabled else 0)

    assert ledger.purge_dispatches(CUTOFF) + ledger.purge_skipped(CUTOFF) == 2
    build = replace(build, job=replace(build.job, enabled=True))
    assert _loop(ledger, build, state)[1].run_once(CUTOFF + timedelta(days=60)).dispatched == 0


def test_a_slot_the_cursor_has_not_passed_is_not_dispatched_again(postgres_dsn) -> None:
    """The scheduler stopped after dispatching and before it moved the cursor,
    and starts again after longer than the retention period."""
    ledger = PostgresDispatchLedger(postgres_dsn)
    hourly = replace(scheduled(cron="0 * * * *"), misfire_policy=MisfirePolicy.CATCH_UP)
    year = {"max_catchup_minutes": 60 * 24 * 366}
    dispatcher, loop = _loop(ledger, hourly, **year)
    for hour in range(4):
        assert loop.run_once(OLD + timedelta(hours=hour)).dispatched == 1
    with psycopg.connect(postgres_dsn) as connection:
        connection.execute("UPDATE scheduler_cursors SET last_evaluated = %s", ((OLD + timedelta(hours=1)).isoformat(),))

    # 13:00 and 14:00 are behind the cursor; 15:00 and 16:00 are not.
    assert ledger.purge_dispatches(CUTOFF) == 2
    assert _loop(ledger, hourly, **year)[1].run_once(OLD + timedelta(hours=3)).dispatched == 0


def test_the_ledger_goes_by_age_in_batches(postgres_dsn) -> None:
    ledger = PostgresDispatchLedger(postgres_dsn)
    for table, settle, purge in (
        ("dispatches", ledger.claim, ledger.purge_dispatches), ("skipped", ledger.skip, ledger.purge_skipped)):
        for minute in range(5):
            settle("finance", table, OLD + timedelta(minutes=minute))
        settle("finance", table, CUTOFF)
        assert [purge(CUTOFF, limit=3) for _ in range(3)] == [3, 2, 0], table


def test_a_run_request_still_to_dispatch_stays(postgres_dsn) -> None:
    store = PostgresRunRequestStore(postgres_dsn)
    for name in ("pending", "claimed", "dispatched", "rejected", "cancelled"):
        store.enqueue(RunRequest(name, "finance", "daily-ledger", "alice", OLD))
        if name in ("claimed", "dispatched", "rejected"):
            assert store.claim(name)
    store.complete("dispatched", "m", "c")
    store.reject("rejected")
    store.cancel("finance", "cancelled")

    # "dispatched" was dispatched just now, however old the request is.
    assert store.purge_settled(CUTOFF) == 2
    assert {row.request_id for row in store.list_for_project("finance")} == {"pending", "claimed", "dispatched"}
    assert store.purge_settled(FAR) == 1
    assert {request.request_id for request in store.pending()} == {"pending", "claimed"}


@pytest.mark.parametrize("kind", ("outcomes", "heartbeats"))
def test_a_poison_message_keeps_its_count_until_it_is_in_the_dead_letters(postgres_dsn, kind) -> None:
    codec, bus, store, calls = ContractCodec(ROOT), InMemoryBus(), PostgresConsumerRetryStore(postgres_dsn), []

    class Broken:
        def record_outcome(self, *_, **__):
            calls.append(1)
            raise RuntimeError("no")

        record = record_outcome

    class DeadLettersDown:
        def quarantine(self, *_):
            raise ConnectionError("the bus went away")

    def consumer(**options):
        retries = ConsumerRetryCoordinator(store, ConsumerRetrySettings(max_attempts=1))
        if kind == "outcomes":
            return OutcomeConsumer(
                "xogta", bus, codec, state_sink=Broken(), retry_coordinator=retries, **options)
        return HeartbeatConsumer("xogta", bus, codec, Broken(), retry_coordinator=retries, **options)

    if kind == "outcomes":
        bus.publish(TopicNames.outcomes("xogta"), "finance", codec.encode(outcome(OutcomeStatus.SUCCESS, OLD)))
    else:
        reporter(bus, codec).publish()
    source = bus.poll(getattr(TopicNames, kind)("xogta"), "inspection")
    group = "artio-orchestra-master-" + kind
    with pytest.raises(ConnectionError):
        consumer(dead_letter_publisher=DeadLettersDown()).process_once()
    assert store.purge_completed(FAR) == 0
    assert store.get(source, group).status == "EXHAUSTED"
    assert consumer().process_once() is None
    assert len(calls) == 1  # quarantined, not tried again
    assert store.get(source, group).status == "COMPLETED"
    assert store.purge_completed(FAR) == 1


def test_the_processes_purge_what_they_own(postgres_dsn) -> None:
    settings = MasterSettings.from_environment({
        **{name: value for name, value in environment().items() if name != "ARTIO_ORCHESTRA_POSTGRES_DSN"},
        "ARTIO_ORCHESTRA_REPOSITORY_ROOT": str(ROOT),
        "ARTIO_ORCHESTRA_TRANSPORT": "postgres",
        "ARTIO_ORCHESTRA_BUS_DATABASE_FILE": secret_file(postgres_dsn),
        "ARTIO_ORCHESTRA_POSTGRES_DSN_FILE": secret_file(postgres_dsn),
    })
    for application, owned in (
        (SchedulerApplication, {"scheduler_dispatches", "scheduler_skipped_slots", "run_requests"}),
        (OutcomeConsumerApplication, {"consumer_retries"}),
    ):
        process = application(settings)
        try:
            assert owned <= set(process._retention_coordinator.run_once().purged)
        finally:
            process.close()


def test_processes_starting_together_upgrade_a_v166_database_once(postgres_dsn) -> None:
    indexes = ("idx_scheduler_dispatches_slot", "idx_scheduler_skipped_slots_slot",
               "idx_run_requests_settled", "idx_consumer_retries_completed_at")
    stores = (PostgresDispatchLedger, PostgresRunRequestStore, PostgresConsumerRetryStore)
    for store in stores:
        store(postgres_dsn).close()
    with psycopg.connect(postgres_dsn, autocommit=True) as connection:
        connection.execute(
            "DROP INDEX idx_scheduler_dispatches_slot, idx_scheduler_skipped_slots_slot, "
            "idx_run_requests_settled, idx_consumer_retries_completed_at")
        connection.execute(
            "UPDATE artio_orchestra_schema_versions SET version = version - 1 "
            "WHERE component IN ('dispatch-ledger', 'run-requests', 'consumer-retries')")
        connection.execute(  # enough rows that the index builds overlap
            "INSERT INTO scheduler_dispatches (project_id, job_id, slot, status, claimed_at) "
            "SELECT 'p', 'j', g::text, 'DISPATCHED', '' FROM generate_series(1, 50000) g")
        with ThreadPoolExecutor(12) as pool:
            for opened in [pool.submit(store, postgres_dsn) for store in stores * 4]:
                opened.result()
        for index in indexes:
            assert connection.execute("SELECT to_regclass(%s) IS NOT NULL", (index,)).fetchone()[0], index
