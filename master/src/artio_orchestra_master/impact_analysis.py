import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable, Mapping, Optional, Tuple
from uuid import NAMESPACE_URL, uuid5

from artio_orchestra_master.notifications import Notification


@dataclass(frozen=True)
class ImpactedConsumer:
    depth: int
    project_id: str
    event_id: str
    component_name: str
    native_run_id: str
    consumed_dataset_version_ids: Tuple[str, ...]


@dataclass(frozen=True)
class ImpactedDataset:
    depth: int
    project_id: str
    dataset_id: str
    dataset_version_id: str
    owner_id: str
    steward_id: str
    criticality: str


@dataclass(frozen=True)
class ImpactReport:
    project_id: str
    correlation_id: str
    consumers: Tuple[ImpactedConsumer, ...]
    datasets: Tuple[ImpactedDataset, ...]


class ImpactAnalyzer:
    def __init__(self, evidence, datasets) -> None:
        self._evidence = evidence
        self._datasets = datasets

    def analyze(
        self,
        project_id: str,
        correlation_id: str,
        authorized_projects: Iterable[str],
        max_depth: int = 5,
    ) -> ImpactReport:
        allowed = frozenset(authorized_projects)
        if project_id not in allowed and "*" not in allowed:
            raise PermissionError("project is outside the authorized impact scope")
        if max_depth < 1 or max_depth > 10:
            raise ValueError("impact max_depth must be between 1 and 10")
        projects = self._project_scope(project_id, allowed)
        origins = self._evidence.list_events(project_id, correlation_id=correlation_id)
        frontier = {
            version_id
            for event in origins
            for version_id in event.produced_dataset_version_ids
        }
        visited_events = {event.event_id for event in origins}
        consumers = []
        impacted = {}
        all_events = {
            candidate_project: tuple(self._evidence.list_events(candidate_project))
            for candidate_project in projects
        }
        for depth in range(1, max_depth + 1):
            next_frontier = set()
            for candidate_project in projects:
                for event in all_events[candidate_project]:
                    if event.event_id in visited_events:
                        continue
                    consumed = set(event.consumed_dataset_version_ids)
                    if not consumed.intersection(frontier):
                        continue
                    visited_events.add(event.event_id)
                    consumers.append(ImpactedConsumer(
                        depth=depth,
                        project_id=candidate_project,
                        event_id=event.event_id,
                        component_name=event.component_name,
                        native_run_id=event.native_run_id,
                        consumed_dataset_version_ids=tuple(sorted(consumed.intersection(frontier))),
                    ))
                    for version_id in event.produced_dataset_version_ids:
                        next_frontier.add(version_id)
                        key = (candidate_project, version_id)
                        if key not in impacted:
                            impacted[key] = self._dataset_impact(
                                candidate_project, version_id, depth
                            )
            if not next_frontier:
                break
            frontier = next_frontier
        return ImpactReport(
            project_id=project_id,
            correlation_id=correlation_id,
            consumers=tuple(sorted(consumers, key=lambda item: (item.depth, item.project_id, item.event_id))),
            datasets=tuple(sorted(impacted.values(), key=lambda item: (item.depth, item.project_id, item.dataset_id))),
        )

    def _project_scope(self, project_id: str, allowed) -> Tuple[str, ...]:
        if "*" in allowed:
            list_projects = getattr(self._evidence, "list_projects", None)
            if not callable(list_projects):
                return (project_id,)
            return tuple(sorted(set(list_projects()).union((project_id,))))
        return tuple(sorted(allowed))

    def _dataset_impact(self, project_id: str, version_id: str, depth: int) -> ImpactedDataset:
        version = self._datasets.get_version(project_id, version_id)
        dataset = self._datasets.get(project_id, version.dataset_id)
        criticality = getattr(dataset.criticality, "value", dataset.criticality)
        return ImpactedDataset(
            depth=depth,
            project_id=project_id,
            dataset_id=dataset.dataset_id,
            dataset_version_id=version_id,
            owner_id=dataset.owner_id,
            steward_id=dataset.steward_id,
            criticality=str(criticality),
        )


class ImpactNotificationRouter:
    def __init__(self, outbox, owner_channels: Mapping[str, str]) -> None:
        self._outbox = outbox
        self._owner_channels = owner_channels

    def route(
        self,
        report: ImpactReport,
        reason: str,
        at: Optional[datetime] = None,
    ) -> Tuple[Notification, ...]:
        created_at = at or datetime.now(timezone.utc)
        if created_at.tzinfo is None:
            raise ValueError("impact notification timestamp must be timezone-aware")
        routed = []
        seen = set()
        for dataset in report.datasets:
            channel = self._owner_channels.get(dataset.owner_id)
            key = (dataset.project_id, dataset.owner_id, channel)
            if not channel or key in seen:
                continue
            seen.add(key)
            identity = "artio-orchestra-impact:{}:{}:{}:{}".format(
                report.project_id,
                report.correlation_id,
                dataset.project_id,
                dataset.owner_id,
            )
            message = json.dumps({
                "correlation_id": report.correlation_id,
                "dataset_id": dataset.dataset_id,
                "depth": dataset.depth,
                "reason": reason,
            }, sort_keys=True, separators=(",", ":"))
            notification = Notification(
                notification_id=str(uuid5(NAMESPACE_URL, identity)),
                project_id=dataset.project_id,
                channel=channel,
                subject="Delayed upstream may impact {}".format(dataset.dataset_id),
                message=message,
                created_at=created_at.astimezone(timezone.utc),
            )
            routed.append(self._outbox.enqueue(notification))
        return tuple(routed)