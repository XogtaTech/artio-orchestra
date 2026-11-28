import hashlib
import json
import re
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import Mapping, Optional, Sequence, Tuple, Union


CHAIN_ALGORITHM = "SHA-256-PREV-ENTRY-V1"
_STREAM_ID = re.compile(r"^[A-Za-z0-9._-]+$")
_CHAIN_VALUE = re.compile(r"^[0-9a-f]{64}$")


@dataclass(frozen=True)
class EvidenceArchive:
    project_id: str
    uri: str
    sha256: str
    record_count: int
    exported_at: datetime


@dataclass(frozen=True)
class ChainHeadAnchor:
    project_id: str
    stream_id: str
    chain_value: str
    uri: str
    sha256: str
    anchored_at: datetime


@dataclass(frozen=True)
class ProjectAnchorBlock:
    project_id: str
    sequence: int
    previous_anchor: str
    heads: Tuple[Tuple[str, str], ...]
    block_hash: str
    uri: str
    sha256: str
    anchored_at: datetime


class SQLiteEvidenceArchiveLedger:
    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        self._lock = RLock()
        with self._connection:
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS evidence_archives (
                    project_id TEXT NOT NULL,
                    sha256 TEXT NOT NULL,
                    uri TEXT NOT NULL,
                    record_count INTEGER NOT NULL,
                    exported_at TEXT NOT NULL,
                    PRIMARY KEY (project_id, sha256)
                )
                """
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS chain_head_anchors (
                    project_id TEXT NOT NULL,
                    stream_id TEXT NOT NULL,
                    chain_value TEXT NOT NULL,
                    uri TEXT NOT NULL,
                    sha256 TEXT NOT NULL,
                    anchored_at TEXT NOT NULL,
                    PRIMARY KEY (project_id, stream_id, chain_value)
                )
                """
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS project_anchor_blocks (
                    project_id TEXT NOT NULL,
                    sequence INTEGER NOT NULL CHECK (sequence >= 1),
                    previous_anchor TEXT NOT NULL,
                    heads_json TEXT NOT NULL,
                    block_hash TEXT NOT NULL,
                    uri TEXT NOT NULL,
                    sha256 TEXT NOT NULL,
                    anchored_at TEXT NOT NULL,
                    PRIMARY KEY (project_id, sequence),
                    UNIQUE (project_id, block_hash)
                )
                """
            )

    def get(self, project_id: str, digest: str) -> Optional[EvidenceArchive]:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT * FROM evidence_archives
                WHERE project_id = ? AND sha256 = ?
                """,
                (project_id, digest),
            ).fetchone()
        if row is None:
            return None
        return EvidenceArchive(
            project_id=row["project_id"],
            uri=row["uri"],
            sha256=row["sha256"],
            record_count=row["record_count"],
            exported_at=datetime.fromisoformat(row["exported_at"]),
        )

    def record(self, archive: EvidenceArchive) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT OR IGNORE INTO evidence_archives (
                    project_id, sha256, uri, record_count, exported_at
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (
                    archive.project_id,
                    archive.sha256,
                    archive.uri,
                    archive.record_count,
                    archive.exported_at.astimezone(timezone.utc).isoformat(),
                ),
            )

    def get_anchor(
        self, project_id: str, stream_id: str, chain_value: str
    ) -> Optional[ChainHeadAnchor]:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT * FROM chain_head_anchors
                WHERE project_id = ? AND stream_id = ? AND chain_value = ?
                """,
                (project_id, stream_id, chain_value),
            ).fetchone()
        if row is None:
            return None
        return ChainHeadAnchor(
            project_id=row["project_id"],
            stream_id=row["stream_id"],
            chain_value=row["chain_value"],
            uri=row["uri"],
            sha256=row["sha256"],
            anchored_at=datetime.fromisoformat(row["anchored_at"]),
        )

    def record_anchor(self, anchor: ChainHeadAnchor) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT OR IGNORE INTO chain_head_anchors (
                    project_id, stream_id, chain_value, uri, sha256, anchored_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    anchor.project_id,
                    anchor.stream_id,
                    anchor.chain_value,
                    anchor.uri,
                    anchor.sha256,
                    anchor.anchored_at.astimezone(timezone.utc).isoformat(),
                ),
            )

    def latest_project_anchor(self, project_id: str) -> Optional[ProjectAnchorBlock]:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT * FROM project_anchor_blocks
                WHERE project_id = ? ORDER BY sequence DESC LIMIT 1
                """,
                (project_id,),
            ).fetchone()
        return None if row is None else self._project_anchor(row)

    def record_project_anchor(self, block: ProjectAnchorBlock) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO project_anchor_blocks (
                    project_id, sequence, previous_anchor, heads_json,
                    block_hash, uri, sha256, anchored_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    block.project_id,
                    block.sequence,
                    block.previous_anchor,
                    json.dumps(dict(block.heads), sort_keys=True, separators=(",", ":")),
                    block.block_hash,
                    block.uri,
                    block.sha256,
                    block.anchored_at.astimezone(timezone.utc).isoformat(),
                ),
            )

    @staticmethod
    def _project_anchor(row) -> ProjectAnchorBlock:
        heads = json.loads(row["heads_json"])
        return ProjectAnchorBlock(
            project_id=row["project_id"],
            sequence=row["sequence"],
            previous_anchor=row["previous_anchor"],
            heads=tuple(sorted(heads.items())),
            block_hash=row["block_hash"],
            uri=row["uri"],
            sha256=row["sha256"],
            anchored_at=datetime.fromisoformat(row["anchored_at"]),
        )

    def close(self) -> None:
        self._connection.close()


class EvidenceWormExporter:
    def __init__(self, evidence, ledger: SQLiteEvidenceArchiveLedger, sink, prefix: str) -> None:
        self._evidence = evidence
        self._ledger = ledger
        self._sink = sink
        self._prefix = prefix.rstrip("/")
        if not self._prefix:
            raise ValueError("archive prefix is required")

    def export(self, project_id: str, at: Optional[datetime] = None) -> EvidenceArchive:
        exported_at = at or datetime.now(timezone.utc)
        if exported_at.tzinfo is None:
            raise ValueError("export timestamp must be timezone-aware")
        records = self._evidence.snapshot(project_id)
        payload = (
            "\n".join(
                json.dumps(record, sort_keys=True, separators=(",", ":"))
                for record in records
            ) + ("\n" if records else "")
        ).encode("utf-8")
        digest = hashlib.sha256(payload).hexdigest()
        existing = self._ledger.get(project_id, digest)
        if existing is not None:
            return existing
        uri = "{}/{}/sha256-{}.ndjson".format(self._prefix, project_id, digest)
        self._sink.put_if_absent(
            uri,
            payload,
            sha256=digest,
            object_lock=True,
        )
        archive = EvidenceArchive(
            project_id=project_id,
            uri=uri,
            sha256=digest,
            record_count=len(records),
            exported_at=exported_at.astimezone(timezone.utc),
        )
        self._ledger.record(archive)
        return archive


class ChainHeadWormExporter:
    def __init__(self, ledger: SQLiteEvidenceArchiveLedger, sink, prefix: str) -> None:
        self._ledger = ledger
        self._sink = sink
        self._prefix = prefix.rstrip("/")
        if not self._prefix:
            raise ValueError("anchor prefix is required")

    def export(
        self,
        project_id: str,
        stream_id: str,
        chain_value: str,
        at: Optional[datetime] = None,
    ) -> ChainHeadAnchor:
        anchored_at = at or datetime.now(timezone.utc)
        if anchored_at.tzinfo is None:
            raise ValueError("anchor timestamp must be timezone-aware")
        if not project_id.strip():
            raise ValueError("anchor project_id is required")
        if _STREAM_ID.fullmatch(stream_id) is None:
            raise ValueError("anchor stream_id contains unsupported characters")
        if _CHAIN_VALUE.fullmatch(chain_value) is None:
            raise ValueError("anchor chain_value must be 64 lowercase hexadecimal characters")
        existing = self._ledger.get_anchor(project_id, stream_id, chain_value)
        if existing is not None:
            return existing
        document = {
            "algorithm": CHAIN_ALGORITHM,
            "anchored_at": anchored_at.astimezone(timezone.utc).isoformat(),
            "chain_value": chain_value,
            "project_id": project_id,
            "stream_id": stream_id,
        }
        payload = (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode(
            "utf-8"
        )
        digest = hashlib.sha256(payload).hexdigest()
        uri = "{}/{}/{}/sha256-{}.json".format(
            self._prefix, project_id, stream_id, digest
        )
        self._sink.put_if_absent(uri, payload, sha256=digest, object_lock=True)
        anchor = ChainHeadAnchor(
            project_id=project_id,
            stream_id=stream_id,
            chain_value=chain_value,
            uri=uri,
            sha256=digest,
            anchored_at=anchored_at.astimezone(timezone.utc),
        )
        self._ledger.record_anchor(anchor)
        return anchor


class ChainHeadAnchorWorker:
    def __init__(self, source, exporter: ChainHeadWormExporter) -> None:
        self._source = source
        self._exporter = exporter

    def run_once(self, at: Optional[datetime] = None) -> int:
        anchored = 0
        for project_id, stream_id, chain_value in self._source.list_chain_heads():
            existing = self._exporter._ledger.get_anchor(project_id, stream_id, chain_value)
            self._exporter.export(project_id, stream_id, chain_value, at)
            if existing is None:
                anchored += 1
        return anchored


class ProjectAnchorBlockExporter:
    """Write one independently linked WORM anchor chain per project."""

    def __init__(self, ledger: SQLiteEvidenceArchiveLedger, sink, prefix: str) -> None:
        self._ledger = ledger
        self._sink = sink
        self._prefix = prefix.rstrip("/")
        self._locks = {}
        self._locks_guard = RLock()
        if not self._prefix:
            raise ValueError("project anchor prefix is required")

    def export(
        self,
        project_id: str,
        heads: Mapping[str, str],
        at: Optional[datetime] = None,
    ) -> Optional[ProjectAnchorBlock]:
        anchored_at = at or datetime.now(timezone.utc)
        if anchored_at.tzinfo is None:
            raise ValueError("anchor timestamp must be timezone-aware")
        project_id = project_id.strip()
        if not project_id:
            raise ValueError("anchor project_id is required")
        canonical_heads = _validate_heads(heads)

        with self._project_lock(project_id):
            previous = self._ledger.latest_project_anchor(project_id)
            if previous is not None and previous.heads == canonical_heads:
                return None
            sequence = 1 if previous is None else previous.sequence + 1
            previous_anchor = (
                "project-anchor:{}".format(project_id)
                if previous is None else previous.block_hash
            )
            body = _project_anchor_body(
                project_id,
                sequence,
                previous_anchor,
                canonical_heads,
                anchored_at,
            )
            block_hash = hashlib.sha256(previous_anchor.encode("utf-8") + body).hexdigest()
            document = json.loads(body)
            document["block_hash"] = block_hash
            payload = (
                json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n"
            ).encode("utf-8")
            digest = hashlib.sha256(payload).hexdigest()
            uri = "{}/{}/blocks/{:020d}-sha256-{}.json".format(
                self._prefix, project_id, sequence, digest
            )
            self._sink.put_if_absent(uri, payload, sha256=digest, object_lock=True)
            block = ProjectAnchorBlock(
                project_id=project_id,
                sequence=sequence,
                previous_anchor=previous_anchor,
                heads=canonical_heads,
                block_hash=block_hash,
                uri=uri,
                sha256=digest,
                anchored_at=anchored_at.astimezone(timezone.utc),
            )
            self._ledger.record_project_anchor(block)
            return block

    def _project_lock(self, project_id: str):
        with self._locks_guard:
            return self._locks.setdefault(project_id, RLock())


class ProjectAnchorBlockWorker:
    """Periodically snapshot changed stream heads into project-local blocks."""

    def __init__(self, source, exporter: ProjectAnchorBlockExporter) -> None:
        self._source = source
        self._exporter = exporter

    def run_once(self, at: Optional[datetime] = None) -> int:
        projects = {}
        for project_id, stream_id, chain_value in self._source.list_chain_heads():
            project_heads = projects.setdefault(project_id, {})
            if stream_id in project_heads:
                raise ValueError(
                    "duplicate chain head for {}/{}".format(project_id, stream_id)
                )
            project_heads[stream_id] = chain_value
        return sum(
            self._exporter.export(project_id, projects[project_id], at) is not None
            for project_id in sorted(projects)
        )


def verify_project_anchor_blocks(documents: Sequence[Mapping[str, object]]) -> None:
    """Replay project anchor documents and fail closed on any discontinuity."""
    expected_fields = {
        "algorithm",
        "anchored_at",
        "block_hash",
        "heads",
        "previous_anchor",
        "project_id",
        "sequence",
    }
    expected_project = None
    previous_anchor = None
    for expected_sequence, document in enumerate(documents, start=1):
        if set(document) != expected_fields:
            raise ValueError("project anchor fields do not match the contract")
        if document.get("algorithm") != CHAIN_ALGORITHM:
            raise ValueError("project anchor algorithm is unsupported")
        project_id = str(document.get("project_id", ""))
        if not project_id or (expected_project is not None and project_id != expected_project):
            raise ValueError("project anchor chain must contain exactly one project")
        expected_project = project_id
        if int(document.get("sequence", 0)) != expected_sequence:
            raise ValueError("project anchor sequence is not contiguous")
        claimed_previous = str(document.get("previous_anchor", ""))
        expected_previous = (
            "project-anchor:{}".format(project_id)
            if previous_anchor is None else previous_anchor
        )
        if claimed_previous != expected_previous:
            raise ValueError("project anchor predecessor does not match")
        anchored_at = datetime.fromisoformat(str(document.get("anchored_at", "")))
        if anchored_at.tzinfo is None:
            raise ValueError("project anchor timestamp must be timezone-aware")
        heads = document.get("heads")
        if not isinstance(heads, dict):
            raise ValueError("project anchor heads must be an object")
        canonical_heads = _validate_heads(heads)
        body = _project_anchor_body(
            project_id,
            expected_sequence,
            claimed_previous,
            canonical_heads,
            anchored_at,
        )
        claimed_hash = str(document.get("block_hash", ""))
        calculated = hashlib.sha256(claimed_previous.encode("utf-8") + body).hexdigest()
        if _CHAIN_VALUE.fullmatch(claimed_hash) is None or claimed_hash != calculated:
            raise ValueError("project anchor block hash does not verify")
        previous_anchor = claimed_hash


def _validate_heads(heads: Mapping[str, str]) -> Tuple[Tuple[str, str], ...]:
    if not heads:
        raise ValueError("project anchor requires at least one chain head")
    canonical = []
    for stream_id, chain_value in heads.items():
        if _STREAM_ID.fullmatch(str(stream_id)) is None:
            raise ValueError("anchor stream_id contains unsupported characters")
        if _CHAIN_VALUE.fullmatch(str(chain_value)) is None:
            raise ValueError("anchor chain_value must be 64 lowercase hexadecimal characters")
        canonical.append((str(stream_id), str(chain_value)))
    return tuple(sorted(canonical))


def _project_anchor_body(
    project_id: str,
    sequence: int,
    previous_anchor: str,
    heads: Tuple[Tuple[str, str], ...],
    anchored_at: datetime,
) -> bytes:
    document = {
        "algorithm": CHAIN_ALGORITHM,
        "anchored_at": anchored_at.astimezone(timezone.utc).isoformat(),
        "heads": dict(heads),
        "previous_anchor": previous_anchor,
        "project_id": project_id,
        "sequence": sequence,
    }
    return json.dumps(document, sort_keys=True, separators=(",", ":")).encode("utf-8")
