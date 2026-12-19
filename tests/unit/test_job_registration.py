"""A job and its schedule registered together: PUT /jobs/{job_id}/registration.

What is checked is what a registrar relied on two requests for, and could not
get from them: a refused schedule leaves the job as it was, a reader never
sees the new job with the old schedule, and a caller whose response was lost
can tell from the pair itself whether its change holds.
"""

from dataclasses import replace

from fastapi.testclient import TestClient

from artio_orchestra_master.api import create_api
from artio_orchestra_master.postgres_registry import PostgresEnvironmentRegistry
from artio_orchestra_master.schedule_store import PostgresScheduleStore
from artio_orchestra_master.state_store import PostgresSchedulerStateStore
from tests.unit.test_master_api import calendar_payload, headers, job_payload, payload, schedule_payload

ENDPOINT = "/projects/finance/jobs/daily-ledger/registration"


def setup(postgres_dsn):
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    states = PostgresSchedulerStateStore(postgres_dsn)
    client = TestClient(create_api(registry, schedules, states))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    client.post("/projects/finance/calendars", headers=headers(), json=calendar_payload())
    return client, registry, schedules, states


def job(image="registry.example/finance:v1"):
    value = job_payload("daily-ledger")
    value["launch_spec"]["image"] = image
    return value


def schedule(cron="0 9 * * 1-5"):
    value = schedule_payload()
    value["time_trigger"]["cron"] = cron
    return value


def put(client, registration_id, job_body, schedule_body, job_version=None, schedule_version=None):
    body = {"registration_id": registration_id, "job": job_body, "schedule": schedule_body}
    if job_version is not None:
        body["expected_job_version"] = job_version
    if schedule_version is not None:
        body["expected_schedule_version"] = schedule_version
    return client.put(ENDPOINT, headers=headers(), json=body)


def test_a_new_pair_is_created_and_updated_at_the_versions_read(postgres_dsn) -> None:
    client, *_ = setup(postgres_dsn)
    empty = client.get(ENDPOINT, headers=headers())
    assert empty.status_code == 200
    assert empty.json() == {"job": None, "schedule": None, "registration_id": None, "inflight": 0}

    created = put(client, "reg-1", job(), schedule())
    assert created.status_code == 200, created.text
    view = created.json()
    assert (view["job"]["version"], view["schedule"]["version"]) == (1, 1)
    assert view["registration_id"] == "reg-1"
    assert view["inflight"] == 0

    # Absent versions mean "must not exist": a second create is a conflict.
    again = put(client, "reg-2", job(), schedule())
    assert again.status_code == 409

    updated = put(client, "reg-3", job("registry.example/finance:v2"), schedule("0 10 * * 1-5"), 1, 1)
    assert updated.status_code == 200, updated.text
    view = updated.json()
    assert (view["job"]["version"], view["schedule"]["version"]) == (2, 2)
    assert view["job"]["launch_spec"]["image"] == "registry.example/finance:v2"
    assert view["schedule"]["time_trigger"]["cron"] == "0 10 * * 1-5"
    assert client.get(ENDPOINT, headers=headers()).json() == view


def test_a_refused_schedule_leaves_the_job_as_it_was(postgres_dsn) -> None:
    client, *_ = setup(postgres_dsn)
    before = put(client, "reg-1", job(), schedule()).json()

    # A stale schedule version.
    stale = put(client, "reg-2", job("registry.example/finance:v2"), schedule("0 10 * * *"), 1, 7)
    assert stale.status_code == 409
    assert stale.json()["detail"] == "schedule version conflict"
    # A schedule the master cannot accept at all.
    invalid = schedule()
    invalid["time_trigger"]["business_calendar_id"] = "no-such-calendar"
    refused = put(client, "reg-3", job("registry.example/finance:v2"), invalid, 1, 1)
    assert refused.status_code == 409

    assert client.get(ENDPOINT, headers=headers()).json() == before


def test_a_refused_job_leaves_the_schedule_as_it_was(postgres_dsn) -> None:
    client, *_ = setup(postgres_dsn)
    before = put(client, "reg-1", job(), schedule()).json()
    stale = put(client, "reg-2", job("registry.example/finance:v2"), schedule("0 10 * * *"), 5, 1)
    assert stale.status_code == 409
    assert stale.json()["detail"] == "job version conflict"
    assert client.get(ENDPOINT, headers=headers()).json() == before


def test_a_caller_that_lost_the_response_reads_its_registration_back(postgres_dsn) -> None:
    client, *_ = setup(postgres_dsn)
    put(client, "reg-1", job(), schedule())
    # The response to this one is lost on the way back.
    put(client, "reg-2", job("registry.example/finance:v2"), schedule(), 1, 1)
    view = client.get(ENDPOINT, headers=headers()).json()
    assert view["registration_id"] == "reg-2"
    assert view["job"]["launch_spec"]["image"] == "registry.example/finance:v2"
    # A plain schedule update afterwards is not that registration.
    plain = client.put(
        "/projects/finance/jobs/daily-ledger/schedule?expected_version=2",
        headers=headers(), json=schedule("0 11 * * *"))
    assert plain.status_code == 200
    assert client.get(ENDPOINT, headers=headers()).json()["registration_id"] is None


def test_a_mismatched_job_id_and_an_unknown_project_are_refused(postgres_dsn) -> None:
    client, *_ = setup(postgres_dsn)
    other = job_payload("other-job")
    response = client.put(ENDPOINT, headers=headers(),
                          json={"registration_id": "r", "job": other, "schedule": schedule()})
    assert response.status_code == 400
    assert client.get(ENDPOINT, headers=headers("marketing")).status_code == 403


def test_a_dispatch_between_the_two_writes_sees_the_old_pair(postgres_dsn, monkeypatch) -> None:
    """A scheduler reading while the pair is half written sees neither half."""
    client, registry, schedules, _ = setup(postgres_dsn)
    put(client, "reg-1", job(), schedule())
    scheduler_view = PostgresScheduleStore(PostgresEnvironmentRegistry(postgres_dsn), postgres_dsn)
    seen = []
    encode = PostgresScheduleStore._encode

    def between(scheduled, registration_id=None):
        # The job row is written; the schedule row is not yet.
        seen.extend(scheduler_view.scheduled_jobs())
        seen.append(scheduler_view.get("finance", "daily-ledger"))
        return encode(scheduled, registration_id)

    monkeypatch.setattr(PostgresScheduleStore, "_encode", staticmethod(between))
    assert put(client, "reg-2", job("registry.example/finance:v2"), schedule("0 10 * * *"), 1, 1).status_code == 200
    assert len(seen) == 2
    for scheduled in seen:
        assert scheduled.job.launch_spec.image == "registry.example/finance:v1"
        assert scheduled.job.version == 1
        assert scheduled.time_trigger.cron == "0 9 * * 1-5"


def test_a_pair_committed_mid_read_is_not_torn(postgres_dsn, monkeypatch) -> None:
    """A scheduler that has read the schedule when the pair commits still
    reads the job from the same snapshot, not the new job on the old schedule."""
    client, *_ = setup(postgres_dsn)
    put(client, "reg-1", job(), schedule())
    reader_registry = PostgresEnvironmentRegistry(postgres_dsn)
    reader = PostgresScheduleStore(reader_registry, postgres_dsn)
    read_job = reader_registry.read_job
    committed = []

    def commit_then_read(connection, project_id, job_id):
        if not committed:
            response = put(client, "reg-2", job("registry.example/finance:v2"), schedule("0 10 * * *"), 1, 1)
            committed.append(response.status_code)
        return read_job(connection, project_id, job_id)

    monkeypatch.setattr(reader_registry, "read_job", commit_then_read)
    (scheduled,) = reader.scheduled_jobs()
    assert committed == [200]
    assert scheduled.job.launch_spec.image == "registry.example/finance:v1"
    assert scheduled.time_trigger.cron == "0 9 * * 1-5"
    # The next read sees the new pair, whole.
    committed.append("done")
    (scheduled,) = reader.scheduled_jobs()
    assert scheduled.job.launch_spec.image == "registry.example/finance:v2"
    assert scheduled.time_trigger.cron == "0 10 * * *"


def test_inflight_counts_the_jobs_unfinished_dispatches(postgres_dsn) -> None:
    from datetime import datetime, timezone

    client, _, _, states = setup(postgres_dsn)
    put(client, "reg-1", job(), schedule())
    states.record_dispatch("finance", "daily-ledger", "m-1", datetime.now(timezone.utc))
    states.record_dispatch("finance", "other-job", "m-2", datetime.now(timezone.utc))
    assert client.get(ENDPOINT, headers=headers()).json()["inflight"] == 1


def test_register_pair_rolls_back_the_job_when_the_schedule_insert_conflicts(postgres_dsn) -> None:
    client, registry, schedules, _ = setup(postgres_dsn)
    put(client, "reg-1", job(), schedule())
    current = registry.get_job("finance", "daily-ledger")
    scheduled = schedules.get("finance", "daily-ledger")
    changed = replace(current, name="Changed")
    try:
        schedules.register_pair(changed, current.version, replace(scheduled, job=changed), None, "reg-x")
    except ValueError as error:
        assert str(error) == "schedule already exists"
    else:
        raise AssertionError("a second schedule was accepted")
    assert registry.get_job("finance", "daily-ledger") == current
