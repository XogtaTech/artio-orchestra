from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from artio_orchestra_master.impact_analysis import ImpactAnalyzer, ImpactNotificationRouter
from artio_orchestra_master.notifications import PostgresNotificationOutbox


def event(project, event_id, consumed=(), produced=(), component="spark"):
    return SimpleNamespace(
        project_id=project,
        event_id=event_id,
        component_name=component,
        native_run_id="run-" + event_id,
        consumed_dataset_version_ids=list(consumed),
        produced_dataset_version_ids=list(produced),
    )


class Evidence:
    def __init__(self):
        self.events = {
            "finance": [
                event("finance", "origin", produced=("raw-v1",), component="databricks"),
                event("finance", "consumer-a", consumed=("raw-v1",), produced=("gold-v1",)),
            ],
            "risk": [
                event("risk", "consumer-b", consumed=("gold-v1",), produced=("risk-v1",), component="dataflow"),
                event("risk", "cycle", consumed=("risk-v1",), produced=("risk-v1",)),
            ],
            "secret": [event("secret", "hidden", consumed=("raw-v1",), produced=("secret-v1",))],
        }

    def list_events(self, project_id, correlation_id=None):
        values = self.events.get(project_id, [])
        return [item for item in values if item.event_id == "origin"] if correlation_id else values


class Datasets:
    owners = {
        ("finance", "gold-v1"): ("gold", "alice"),
        ("risk", "risk-v1"): ("risk-score", "bob"),
    }

    def get_version(self, project_id, version_id):
        return SimpleNamespace(dataset_id=self.owners[(project_id, version_id)][0])

    def get(self, project_id, dataset_id):
        owner = next(value[1] for key, value in self.owners.items() if key[0] == project_id and value[0] == dataset_id)
        return SimpleNamespace(
            dataset_id=dataset_id,
            owner_id=owner,
            steward_id=owner + "-steward",
            criticality="HIGH",
        )


def test_cross_runtime_impact_is_depth_limited_cycle_safe_and_authorized() -> None:
    analyzer = ImpactAnalyzer(Evidence(), Datasets())

    report = analyzer.analyze(
        "finance", "correlation-1", {"finance", "risk"}, max_depth=5
    )

    assert [(item.project_id, item.component_name, item.depth) for item in report.consumers] == [
        ("finance", "spark", 1),
        ("risk", "dataflow", 2),
        ("risk", "spark", 3),
    ]
    assert [(item.dataset_id, item.owner_id) for item in report.datasets] == [
        ("gold", "alice"),
        ("risk-score", "bob"),
    ]
    assert all(item.project_id != "secret" for item in report.consumers)


def test_impact_analysis_rejects_unauthorized_origin_and_bad_depth() -> None:
    analyzer = ImpactAnalyzer(Evidence(), Datasets())

    with pytest.raises(PermissionError):
        analyzer.analyze("finance", "correlation-1", {"risk"})
    with pytest.raises(ValueError, match="between 1 and 10"):
        analyzer.analyze("finance", "correlation-1", {"finance"}, max_depth=11)


def test_impacted_owners_receive_idempotent_routed_notifications(postgres_dsn) -> None:
    report = ImpactAnalyzer(Evidence(), Datasets()).analyze(
        "finance", "correlation-1", {"finance", "risk"}
    )
    outbox = PostgresNotificationOutbox(postgres_dsn)
    router = ImpactNotificationRouter(outbox, {"alice": "finance-slack", "bob": "risk-pager"})
    at = datetime(2026, 8, 2, 13, 0, tzinfo=timezone.utc)

    first = router.route(report, "upstream exceeded SLA", at)
    replay = router.route(report, "upstream exceeded SLA", at)

    assert first == replay
    assert [(item.project_id, item.channel) for item in first] == [
        ("finance", "finance-slack"),
        ("risk", "risk-pager"),
    ]