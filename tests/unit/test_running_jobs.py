from datetime import datetime, timezone
from uuid import uuid4

from artio_orchestra_core import Envelope, MessageType, Outcome, OutcomeStatus
from artio_orchestra_master.state_store import SQLiteSchedulerStateStore


def _outcome(message_id, correlation_id, status, job="feed"):
    now = datetime.now(timezone.utc)
    return Outcome(
        envelope=Envelope(message_id=message_id, correlation_id=correlation_id, message_type=MessageType.OUTCOME_FINAL,
                          timestamp=now, source="agent", target="master", project_id="p", tenant_id="t"),
        job_id=job, run_id="r", status=status, started_at=now, ended_at=now,
    )


def test_a_dispatch_holds_its_slot_until_its_final_outcome(tmp_path):
    store = SQLiteSchedulerStateStore(str(tmp_path / "state.db"))
    now = datetime.now(timezone.utc)
    dispatch = str(uuid4())
    store.record_dispatch("p", "feed", dispatch, now)
    assert store.current_state().running_jobs == {("p", "feed"): 1}
    # A watcher is not a run: nothing reported, still in flight, and the job
    # has no outcome for dependents to read.
    assert ("p", "feed") not in store.current_state().outcomes
    # The final outcome that ends the dispatch releases the slot.
    assert store.record_outcome(_outcome(str(uuid4()), dispatch, OutcomeStatus.SUCCESS))
    assert store.current_state().running_jobs == {}
    assert store.current_state().outcomes[("p", "feed")] is OutcomeStatus.SUCCESS


def test_a_skipped_watch_releases_the_slot_but_leaves_the_last_outcome_standing(tmp_path):
    store = SQLiteSchedulerStateStore(str(tmp_path / "state.db"))
    now = datetime.now(timezone.utc)
    first = str(uuid4())
    store.record_dispatch("p", "feed", first, now)
    store.record_outcome(_outcome(str(uuid4()), first, OutcomeStatus.SUCCESS))
    watcher = str(uuid4())
    store.record_dispatch("p", "feed", watcher, now)
    assert store.current_state().running_jobs == {("p", "feed"): 1}
    store.record_outcome(_outcome(str(uuid4()), watcher, OutcomeStatus.SKIPPED))
    state = store.current_state()
    assert state.running_jobs == {}
    assert state.outcomes[("p", "feed")] is OutcomeStatus.SUCCESS
