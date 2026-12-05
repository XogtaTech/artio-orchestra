from datetime import datetime, timezone
from uuid import uuid4

import pytest

from artio_orchestra_core import Envelope, MessageType, Outcome, OutcomeStatus
from artio_orchestra_master.state_store import PostgresSchedulerStateStore


def outcome(
    status,
    observed_at,
    message_id=None,
    correlation_id=None,
    exit_code=None,
    signals=(),
    run_id="run-1",
    ended_at_marker=None,
    attempt_number=0,
    parent_attempt_id=None,
):
    message_type = (
        MessageType.OUTCOME_PROGRESS if status is OutcomeStatus.RUNNING
        else MessageType.OUTCOME_FINAL
    )
    return Outcome(
        envelope=Envelope(
            message_id=message_id or str(uuid4()),
            correlation_id=correlation_id or str(uuid4()),
            message_type=message_type,
            timestamp=observed_at,
            source="finance-agent",
            target="master.outcome-consumer",
            project_id="finance",
            tenant_id="xogta",
        ),
        job_id="extract-ledger",
        run_id=run_id,
        status=status,
        schedule_instance_id=run_id,
        attempt_number=attempt_number,
        parent_attempt_id=parent_attempt_id,
        started_at=observed_at,
        ended_at=(
            None
            if status is OutcomeStatus.RUNNING
            else (ended_at_marker or observed_at)
        ),
        exit_code=exit_code,
        downstream_signals=list(signals),
    )


def test_project_event_is_idempotent_persistent_and_consumable(postgres_dsn) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)
    occurrence = "ledger-request-2026-07-31"
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)

    assert store.record_event("finance", "ledger.requested", occurrence, at) == occurrence
    assert store.record_event("finance", "ledger.requested", occurrence, at) == occurrence
    with pytest.raises(ValueError, match="another event key"):
        store.record_event("finance", "ledger.cancelled", occurrence, at)
    assert store.current_state().project_events == frozenset(
        {("finance", "ledger.requested")}
    )
    store.close()

    reopened = PostgresSchedulerStateStore(postgres_dsn)
    assert reopened.current_state().project_events == frozenset(
        {("finance", "ledger.requested")}
    )
    reopened.consume_event("finance", "ledger.requested")
    assert reopened.current_state().project_events == frozenset()
    reopened.close()


def test_same_event_key_is_isolated_by_project(postgres_dsn) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)
    store.record_event("finance", "close.requested", "finance-close")
    store.record_event("marketing", "close.requested", "marketing-close")

    store.consume_event("finance", "close.requested")

    assert store.current_state().project_events == frozenset(
        {("marketing", "close.requested")}
    )


def test_purge_consumed_events_removes_old_rows_in_bounded_batches(postgres_dsn) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)
    old_at = datetime(2026, 7, 1, tzinfo=timezone.utc)
    recent_at = datetime(2026, 7, 30, tzinfo=timezone.utc)
    store.record_event("finance", "old", "old-occurrence", old_at)
    store.record_event("finance", "recent", "recent-occurrence", recent_at)
    store.record_event("finance", "pending", "pending-occurrence", old_at)
    store.consume_event("finance", "old")
    store.consume_event("finance", "recent")
    store._connection.executemany(
        "UPDATE scheduler_events SET consumed_at = %s WHERE occurrence_id = %s",
        ((old_at.isoformat(), "old-occurrence"), (recent_at.isoformat(), "recent-occurrence")),
    )

    assert store.purge_consumed_events(recent_at, limit=1) == 1
    assert store.list_active_events("finance") == [
        ("pending", "pending-occurrence", old_at)
    ]
    assert store.purge_consumed_events(recent_at) == 0


def test_purge_consumed_events_validates_inputs(postgres_dsn) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)

    with pytest.raises(ValueError, match="timezone-aware"):
        store.purge_consumed_events(datetime(2026, 7, 30))
    with pytest.raises(ValueError, match="positive"):
        store.purge_consumed_events(
            datetime(2026, 7, 30, tzinfo=timezone.utc), limit=0
        )


def test_purge_released_reservations_preserves_active_capacity(postgres_dsn) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)
    old_at = datetime(2026, 7, 1, tzinfo=timezone.utc)
    recent_at = datetime(2026, 7, 30, tzinfo=timezone.utc)
    store.set_resource_capacity("finance", "finance-slots", 3)
    for reservation_id in ("reservation-old", "reservation-recent", "reservation-active"):
        assert store.claim_resource(
            "finance-slots", 1, reservation_id, "finance", "daily-ledger"
        ) is True
    store.release_resource("reservation-old")
    store.release_resource("reservation-recent")
    store._connection.executemany(
        "UPDATE scheduler_resource_reservations SET released_at = %s WHERE reservation_id = %s",
        ((old_at.isoformat(), "reservation-old"), (recent_at.isoformat(), "reservation-recent")),
    )

    assert store.purge_released_reservations(recent_at, limit=1) == 1
    assert store.purge_released_reservations(recent_at) == 0
    assert store.current_state().project_resources == {("finance", "finance-slots"): 2}
    remaining = store._connection.execute(
        "SELECT reservation_id FROM scheduler_resource_reservations ORDER BY reservation_id"
    ).fetchall()
    assert [row["reservation_id"] for row in remaining] == [
        "reservation-active", "reservation-recent"
    ]


def test_purge_released_reservations_validates_inputs(postgres_dsn) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)

    with pytest.raises(ValueError, match="timezone-aware"):
        store.purge_released_reservations(datetime(2026, 7, 30))
    with pytest.raises(ValueError, match="positive"):
        store.purge_released_reservations(
            datetime(2026, 7, 30, tzinfo=timezone.utc), limit=0
        )


def test_outcomes_are_deduplicated_and_newest_state_survives_reopen(postgres_dsn) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)
    final_at = datetime(2026, 7, 31, 13, 5, tzinfo=timezone.utc)
    final = outcome(
        OutcomeStatus.SUCCESS,
        final_at,
        exit_code=0,
        signals=("ledger.ready",),
    )

    assert store.record_outcome(final) is True
    assert store.record_outcome(final) is False
    assert store.record_outcome(
        outcome(OutcomeStatus.RUNNING, final_at.replace(minute=0))
    ) is True
    store.close()

    reopened = PostgresSchedulerStateStore(postgres_dsn)
    state = reopened.current_state()
    key = ("finance", "extract-ledger")
    assert state.outcomes[key] is OutcomeStatus.SUCCESS
    assert state.outcome_times[key] == final_at
    assert state.exit_codes[key] == 0
    assert state.project_signals == frozenset({("finance", "ledger.ready")})
    run = reopened.get_run("finance", "run-1")
    assert run.status is OutcomeStatus.SUCCESS
    assert run.exit_code == 0
    assert run.downstream_signals == ["ledger.ready"]
    assert reopened.list_runs("finance") == [run]
    assert reopened.list_runs("finance", job_id="missing") == []
    with pytest.raises(KeyError, match="unknown run"):
        reopened.get_run("marketing", "run-1")
    reopened.close()


def test_retry_attempts_remain_linked_under_one_run_after_reopen(postgres_dsn) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)
    first = outcome(OutcomeStatus.FAILED, datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc))
    retry = outcome(
        OutcomeStatus.SUCCESS,
        datetime(2026, 7, 31, 13, 5, tzinfo=timezone.utc),
        attempt_number=1,
        parent_attempt_id=first.attempt_id,
    )

    assert store.record_outcome(first) is True
    assert store.record_outcome(retry) is True
    store.close()

    run = PostgresSchedulerStateStore(postgres_dsn).get_run("finance", "run-1")
    assert [item.attempt_number for item in run.attempts] == [0, 1]
    assert run.attempts[1].parent_attempt_id == run.attempts[0].attempt_id
    assert run.status is OutcomeStatus.SUCCESS


def test_resource_capacity_is_atomic_and_released_by_terminal_outcome(postgres_dsn) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)
    at = datetime(2026, 7, 31, 13, 5, tzinfo=timezone.utc)
    dispatch_id = str(uuid4())
    store.set_resource_capacity("finance", "finance-slots", 2)

    assert store.claim_resource(
        "finance-slots", 2, "reservation-1", "finance", "daily-ledger"
    ) is True
    assert store.current_state().project_resources == {("finance", "finance-slots"): 0}
    assert store.claim_resource(
        "finance-slots", 1, "reservation-2", "finance", "other-job"
    ) is False
    with pytest.raises(ValueError, match="active reservations"):
        store.set_resource_capacity("finance", "finance-slots", 1)

    store.confirm_resource("reservation-1", dispatch_id)
    store.record_outcome(
        outcome(
            OutcomeStatus.SUCCESS,
            at,
            correlation_id=dispatch_id,
            exit_code=0,
        )
    )

    assert store.current_state().project_resources == {("finance", "finance-slots"): 2}


def test_purge_runs_removes_old_terminal_history_in_bounded_batches(postgres_dsn) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)
    old_at = datetime(2026, 7, 1, tzinfo=timezone.utc)
    recent_at = datetime(2026, 7, 30, tzinfo=timezone.utc)
    old = outcome(OutcomeStatus.SUCCESS, old_at, run_id="run-old")
    recent = outcome(OutcomeStatus.SUCCESS, recent_at, run_id="run-recent")
    store.record_outcome(old)
    store.record_outcome(recent)

    assert store.purge_runs(recent_at, limit=1) == 1
    with pytest.raises(KeyError):
        store.get_run("finance", "run-old")
    assert store.get_run("finance", "run-recent").run_id == "run-recent"

def test_purge_runs_preserves_active_history_and_validates_inputs(postgres_dsn) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)
    active_at = datetime(2026, 7, 1, tzinfo=timezone.utc)
    active = outcome(OutcomeStatus.RUNNING, active_at, run_id="run-active")
    store.record_outcome(active)

    assert store.purge_runs(datetime(2026, 7, 30, tzinfo=timezone.utc)) == 0
    assert store.get_run("finance", "run-active").run_id == "run-active"
    with pytest.raises(ValueError, match="timezone-aware"):
        store.purge_runs(datetime(2026, 7, 30))
    with pytest.raises(ValueError, match="positive"):
        store.purge_runs(datetime(2026, 7, 30, tzinfo=timezone.utc), limit=0)
