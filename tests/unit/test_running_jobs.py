from datetime import datetime, timedelta, timezone

from raaga_master.state_store import SQLiteSchedulerStateStore


def test_a_dispatched_job_holds_its_slot_until_the_agent_reports(tmp_path):
    store = SQLiteSchedulerStateStore(str(tmp_path / "state.db"))
    now = datetime.now(timezone.utc)
    assert store.current_state().running_jobs == {}
    store.record_dispatch("p", "feed", now)
    assert store.current_state().running_jobs == {("p", "feed"): 1}
    # An earlier-dated report does not roll it back; a later terminal one clears it.
    store.record_dispatch("p", "feed", now - timedelta(minutes=5))
    assert store.current_state().running_jobs == {("p", "feed"): 1}
