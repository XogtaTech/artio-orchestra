from datetime import datetime, timezone

import json

import pytest

from artio_orchestra_master.evidence_archive import (
    CHAIN_ALGORITHM,
    ChainHeadAnchorWorker,
    ChainHeadWormExporter,
    EvidenceWormExporter,
    ProjectAnchorBlockExporter,
    ProjectAnchorBlockWorker,
    PostgresEvidenceArchiveLedger,
    verify_project_anchor_blocks,
)


class Evidence:
    def __init__(self):
        self.records = [
            {"kind": "artifact", "project_id": "finance", "artifact_id": "artifact-1"},
            {"kind": "evidence", "project_id": "finance", "event_id": "event-1"},
        ]

    def snapshot(self, project_id):
        return list(self.records)


class WormSink:
    def __init__(self):
        self.writes = []

    def put_if_absent(self, uri, payload, **options):
        self.writes.append((uri, payload, options))


def test_worm_export_is_content_addressed_and_idempotent(postgres_dsn) -> None:
    evidence = Evidence()
    ledger = PostgresEvidenceArchiveLedger(postgres_dsn)
    sink = WormSink()
    exporter = EvidenceWormExporter(evidence, ledger, sink, "s3://evidence-archive")
    at = datetime(2026, 8, 1, tzinfo=timezone.utc)

    first = exporter.export("finance", at)
    second = exporter.export("finance", at)

    assert first == second
    assert first.record_count == 2
    assert first.uri.endswith("sha256-{}.ndjson".format(first.sha256))
    assert len(sink.writes) == 1
    assert sink.writes[0][2] == {"sha256": first.sha256, "object_lock": True}


def test_new_evidence_produces_new_immutable_archive(postgres_dsn) -> None:
    evidence = Evidence()
    sink = WormSink()
    exporter = EvidenceWormExporter(
        evidence,
        PostgresEvidenceArchiveLedger(postgres_dsn),
        sink,
        "worm://governance",
    )

    first = exporter.export("finance")
    evidence.records.append(
        {"kind": "openlineage", "project_id": "finance", "event_id": "lineage-1"}
    )
    second = exporter.export("finance")

    assert first.sha256 != second.sha256
    assert second.record_count == 3
    assert len(sink.writes) == 2


def test_chain_heads_are_anchored_to_object_lock_idempotently(postgres_dsn) -> None:
    ledger = PostgresEvidenceArchiveLedger(postgres_dsn)
    sink = WormSink()
    exporter = ChainHeadWormExporter(ledger, sink, "s3://evidence/chain-heads")
    at = datetime(2026, 8, 2, 12, 0, tzinfo=timezone.utc)
    value = "a" * 64

    first = exporter.export("finance", "pullparq-ledger", value, at)
    replay = exporter.export("finance", "pullparq-ledger", value, at)

    assert first == replay
    assert len(sink.writes) == 1
    assert sink.writes[0][2] == {"sha256": first.sha256, "object_lock": True}
    payload = json.loads(sink.writes[0][1])
    assert payload == {
        "algorithm": CHAIN_ALGORITHM,
        "anchored_at": "2026-08-02T12:00:00+00:00",
        "chain_value": value,
        "project_id": "finance",
        "stream_id": "pullparq-ledger",
    }


def test_anchor_worker_writes_only_changed_heads(postgres_dsn) -> None:
    class Source:
        heads = [("finance", "ledger", "a" * 64)]

        def list_chain_heads(self):
            return self.heads

    source = Source()
    sink = WormSink()
    worker = ChainHeadAnchorWorker(
        source,
        ChainHeadWormExporter(
            PostgresEvidenceArchiveLedger(postgres_dsn), sink, "worm://chain-heads"
        ),
    )

    assert worker.run_once() == 1
    assert worker.run_once() == 0
    source.heads = [("finance", "ledger", "b" * 64)]
    assert worker.run_once() == 1
    assert len(sink.writes) == 2


@pytest.mark.parametrize(
    ("stream_id", "value"),
    (("../escape", "a" * 64), ("ledger", "A" * 64), ("ledger", "short")),
)
def test_invalid_chain_heads_never_reach_worm(stream_id, value, postgres_dsn) -> None:
    sink = WormSink()
    exporter = ChainHeadWormExporter(
        PostgresEvidenceArchiveLedger(postgres_dsn), sink, "worm://chain-heads"
    )

    with pytest.raises(ValueError):
        exporter.export("finance", stream_id, value)
    assert sink.writes == []


def test_project_anchor_blocks_chain_independently_and_skip_unchanged_heads(postgres_dsn) -> None:
    ledger = PostgresEvidenceArchiveLedger(postgres_dsn)
    sink = WormSink()
    exporter = ProjectAnchorBlockExporter(ledger, sink, "worm://project-anchors")
    first_at = datetime(2026, 8, 2, 12, 0, tzinfo=timezone.utc)
    second_at = datetime(2026, 8, 2, 12, 5, tzinfo=timezone.utc)

    finance_first = exporter.export("finance", {"ledger": "a" * 64}, first_at)
    marketing_first = exporter.export("marketing", {"campaigns": "b" * 64}, first_at)
    assert exporter.export("finance", {"ledger": "a" * 64}, second_at) is None
    finance_second = exporter.export(
        "finance", {"ledger": "c" * 64, "rates": "d" * 64}, second_at
    )
    marketing_second = exporter.export(
        "marketing", {"campaigns": "e" * 64}, second_at
    )

    assert finance_first.sequence == marketing_first.sequence == 1
    assert finance_second.sequence == marketing_second.sequence == 2
    assert finance_second.previous_anchor == finance_first.block_hash
    assert marketing_second.previous_anchor == marketing_first.block_hash
    assert finance_second.previous_anchor != marketing_second.previous_anchor
    assert len(sink.writes) == 4
    assert all(write[2]["object_lock"] is True for write in sink.writes)

    finance_documents = [
        json.loads(payload)
        for uri, payload, _ in sink.writes
        if "/finance/" in uri
    ]
    marketing_documents = [
        json.loads(payload)
        for uri, payload, _ in sink.writes
        if "/marketing/" in uri
    ]
    verify_project_anchor_blocks(finance_documents)
    verify_project_anchor_blocks(marketing_documents)


def test_project_anchor_replay_rejects_head_and_predecessor_tampering(postgres_dsn) -> None:
    sink = WormSink()
    exporter = ProjectAnchorBlockExporter(
        PostgresEvidenceArchiveLedger(postgres_dsn), sink, "worm://project-anchors"
    )
    exporter.export("finance", {"ledger": "a" * 64})
    exporter.export("finance", {"ledger": "b" * 64})
    documents = [json.loads(payload) for _, payload, _ in sink.writes]

    tampered_head = json.loads(json.dumps(documents))
    tampered_head[1]["heads"]["ledger"] = "c" * 64
    with pytest.raises(ValueError, match="block hash does not verify"):
        verify_project_anchor_blocks(tampered_head)

    tampered_predecessor = json.loads(json.dumps(documents))
    tampered_predecessor[1]["previous_anchor"] = "d" * 64
    with pytest.raises(ValueError, match="predecessor does not match"):
        verify_project_anchor_blocks(tampered_predecessor)

    substituted_algorithm = json.loads(json.dumps(documents))
    substituted_algorithm[0]["algorithm"] = "SHA-256"
    with pytest.raises(ValueError, match="algorithm is unsupported"):
        verify_project_anchor_blocks(substituted_algorithm)

    extra_field = json.loads(json.dumps(documents))
    extra_field[0]["note"] = "ignored by hash body"
    with pytest.raises(ValueError, match="fields do not match"):
        verify_project_anchor_blocks(extra_field)


def test_periodic_project_worker_groups_streams_and_writes_changed_projects_only(postgres_dsn) -> None:
    class Source:
        heads = [
            ("finance", "ledger", "a" * 64),
            ("marketing", "campaigns", "b" * 64),
            ("finance", "rates", "c" * 64),
        ]

        def list_chain_heads(self):
            return self.heads

    source = Source()
    sink = WormSink()
    worker = ProjectAnchorBlockWorker(
        source,
        ProjectAnchorBlockExporter(
            PostgresEvidenceArchiveLedger(postgres_dsn), sink, "worm://project-anchors"
        ),
    )

    assert worker.run_once() == 2
    assert worker.run_once() == 0
    source.heads[0] = ("finance", "ledger", "d" * 64)
    assert worker.run_once() == 1
    assert len(sink.writes) == 3


def test_project_anchor_chain_continues_after_ledger_reopen(postgres_dsn) -> None:
    sink = WormSink()
    first_ledger = PostgresEvidenceArchiveLedger(postgres_dsn)
    first = ProjectAnchorBlockExporter(
        first_ledger, sink, "worm://project-anchors"
    ).export("finance", {"ledger": "a" * 64})
    first_ledger.close()

    reopened = PostgresEvidenceArchiveLedger(postgres_dsn)
    second = ProjectAnchorBlockExporter(
        reopened, sink, "worm://project-anchors"
    ).export("finance", {"ledger": "b" * 64})
    reopened.close()

    assert second.sequence == 2
    assert second.previous_anchor == first.block_hash
    verify_project_anchor_blocks([json.loads(payload) for _, payload, _ in sink.writes])
