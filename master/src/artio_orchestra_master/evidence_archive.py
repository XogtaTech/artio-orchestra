import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from contextlib import contextmanager
from threading import RLock
from typing import Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Tuple
from urllib.parse import quote

from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


CHAIN_ALGORITHM = "SHA-256-PREV-ENTRY-V1"
_STREAM_ID = re.compile(r"^[A-Za-z0-9._-]+$")
_CHAIN_VALUE = re.compile(r"^[0-9a-f]{64}$")
_ARCHIVE_LOCK = "artio-orchestra-evidence-archive"


ArchiveKey = Tuple[int, int]

SEGMENT_FORMAT = "artio-orchestra-evidence-segment-v1"
# The predecessor digest of a project's first segment.
GENESIS_SHA256 = "0" * 64
_START: ArchiveKey = (0, 0)


@dataclass(frozen=True)
class ArchiveSegment:
    """One row of the archive index: a write-once segment and its key range.

    ``after`` is exclusive and ``last`` inclusive, so consecutive segments
    meet exactly: a segment's ``after`` is its predecessor's ``last``.
    """

    project_id: str
    sequence: int
    after: ArchiveKey
    last: ArchiveKey
    record_count: int
    previous_sha256: str
    state: str
    sha256: Optional[str]
    uri: Optional[str]
    planned_at: datetime
    written_at: Optional[datetime]


@dataclass(frozen=True)
class ArchiveExportReport:
    project_id: str
    segments_written: int
    records_written: int
    cursor: ArchiveKey
    backlog: int
    # True when the run found nothing to archive, decided without reading a page.
    up_to_date: bool


@dataclass(frozen=True)
class ArchiveVerification:
    project_id: str
    ok: bool
    segments: int
    records: int
    cursor: ArchiveKey
    error: Optional[str] = None
    # Records in the database after the archive's last segment: what the
    # archive does not hold yet. ``ok`` says the archive matches the database
    # as far as it goes; ``current`` says it also goes all the way.
    behind: int = 0
    current: bool = False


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


class PostgresEvidenceArchiveLedger:
    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "evidence-archive")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

    # The archive index.

    def last_segment(self, project_id: str) -> Optional[ArchiveSegment]:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT * FROM evidence_archive_segments
                WHERE project_id = %s ORDER BY sequence DESC LIMIT 1
                """,
                (project_id,),
            ).fetchone()
        return None if row is None else self._segment(row)

    def segments(self, project_id: str, page_size: int = 1000) -> Iterator[ArchiveSegment]:
        """The project's index in sequence order, read a page at a time."""
        after = 0
        while True:
            with self._lock:
                rows = self._connection.execute(
                    """
                    SELECT * FROM evidence_archive_segments
                    WHERE project_id = %s AND sequence > %s
                    ORDER BY sequence LIMIT %s
                    """,
                    (project_id, after, page_size),
                ).fetchall()
            if not rows:
                return
            for row in rows:
                yield self._segment(row)
            after = rows[-1]["sequence"]

    def archived_projects(self) -> Tuple[str, ...]:
        with self._lock:
            rows = self._connection.execute(
                "SELECT DISTINCT project_id FROM evidence_archive_segments ORDER BY project_id"
            ).fetchall()
        return tuple(row["project_id"] for row in rows)

    def plan_segment(self, segment: ArchiveSegment) -> None:
        """Fix a segment's key range before its object is written.

        The primary key refuses a second plan for the same sequence, so two
        exporters cannot both extend one project's archive.
        """
        if segment.state != "pending":
            raise ValueError("a segment is planned in the pending state")
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO evidence_archive_segments (
                    project_id, sequence, after_xid, after_seq, last_xid, last_seq,
                    record_count, previous_sha256, state, planned_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'pending', %s)
                """,
                (
                    segment.project_id,
                    segment.sequence,
                    segment.after[0],
                    segment.after[1],
                    segment.last[0],
                    segment.last[1],
                    segment.record_count,
                    segment.previous_sha256,
                    segment.planned_at.astimezone(timezone.utc).isoformat(),
                ),
            )

    def mark_written(
        self, project_id: str, sequence: int, sha256: str, uri: str, at: datetime
    ) -> None:
        """Record that the sink accepted a planned segment. A written row is final."""
        with self._lock, self._connection:
            updated = self._connection.execute(
                """
                UPDATE evidence_archive_segments
                SET state = 'written', sha256 = %s, uri = %s, written_at = %s
                WHERE project_id = %s AND sequence = %s AND state = 'pending'
                """,
                (sha256, uri, at.astimezone(timezone.utc).isoformat(), project_id, sequence),
            ).rowcount
        if updated != 1:
            raise RuntimeError(
                "archive segment {}/{} is not pending".format(project_id, sequence)
            )

    @contextmanager
    def project_lock(self, project_id: str):
        """One exporter per project across processes: a session advisory lock."""
        with self._lock:
            acquired = self._connection.execute(
                "SELECT pg_try_advisory_lock(hashtext(%s), hashtext(%s)) AS acquired",
                (_ARCHIVE_LOCK, project_id),
            ).fetchone()["acquired"]
        if not acquired:
            raise RuntimeError(
                "another evidence archive export is running for project {}".format(project_id)
            )
        try:
            yield
        finally:
            with self._lock:
                self._connection.execute(
                    "SELECT pg_advisory_unlock(hashtext(%s), hashtext(%s))",
                    (_ARCHIVE_LOCK, project_id),
                )

    @staticmethod
    def _segment(row) -> ArchiveSegment:
        return ArchiveSegment(
            project_id=row["project_id"],
            sequence=row["sequence"],
            after=(row["after_xid"], row["after_seq"]),
            last=(row["last_xid"], row["last_seq"]),
            record_count=row["record_count"],
            previous_sha256=row["previous_sha256"],
            state=row["state"],
            sha256=row["sha256"],
            uri=row["uri"],
            planned_at=datetime.fromisoformat(row["planned_at"]),
            written_at=(
                None if row["written_at"] is None else datetime.fromisoformat(row["written_at"])
            ),
        )

    def get_anchor(
        self, project_id: str, stream_id: str, chain_value: str
    ) -> Optional[ChainHeadAnchor]:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT * FROM chain_head_anchors
                WHERE project_id = %s AND stream_id = %s AND chain_value = %s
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
                INSERT INTO chain_head_anchors (
                    project_id, stream_id, chain_value, uri, sha256, anchored_at
                ) VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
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
                WHERE project_id = %s ORDER BY sequence DESC LIMIT 1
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
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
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


class EvidenceSegmentExporter:
    """Stream a project's governance records into write-once archive segments.

    Records are read a page at a time in archive-key order (see
    PostgresEvidenceStore.archive_page), so an export holds at most one
    segment in memory however long the history. Each segment is planned in the
    index before its object is written and marked written after the sink
    accepts it; an export that stops in between finishes that same segment,
    byte for byte, on its next run. A written segment is never written again.
    """

    def __init__(
        self,
        evidence,
        ledger: PostgresEvidenceArchiveLedger,
        sink,
        prefix: str,
        page_size: int = 1000,
        metrics=None,
    ) -> None:
        if page_size < 1:
            raise ValueError("archive page size must be positive")
        self._evidence = evidence
        self._ledger = ledger
        self._sink = sink
        self._prefix = prefix.rstrip("/")
        self._page_size = page_size
        self._metrics = metrics
        if not self._prefix:
            raise ValueError("archive prefix is required")

    def export(
        self,
        project_id: str,
        at: Optional[datetime] = None,
        max_segments: Optional[int] = None,
    ) -> ArchiveExportReport:
        """Archive every settled record after the cursor; at most ``max_segments`` new segments."""
        exported_at = _aware(at, "export")
        if max_segments is not None and max_segments < 1:
            raise ValueError("max_segments must be positive")
        try:
            with self._ledger.project_lock(project_id):
                report = self._export(project_id, exported_at, max_segments)
        except Exception:
            self._increment("artio_orchestra_evidence_archive_failures_total", project_id, exported_at)
            raise
        self._gauge(
            "artio_orchestra_evidence_archive_last_success_timestamp_seconds",
            project_id, exported_at.timestamp(), exported_at,
        )
        self._gauge("artio_orchestra_evidence_archive_backlog_records", project_id, report.backlog, exported_at)
        return report

    def export_all(
        self, at: Optional[datetime] = None, max_segments: Optional[int] = None
    ) -> Tuple[List[ArchiveExportReport], Dict[str, str]]:
        """Export every project with governance records; one failure does not stop the rest."""
        exported_at = _aware(at, "export")
        reports, failures = [], {}
        for project_id in self._evidence.archive_projects():
            try:
                reports.append(self.export(project_id, exported_at, max_segments))
            except Exception as error:  # reported per project, and counted in metrics
                failures[project_id] = str(error)
        return reports, failures

    def verify(self, project_id: str, at: Optional[datetime] = None) -> ArchiveVerification:
        """Restore the project from its index and segments and compare it with the database.

        Every written segment is fetched from the sink, checked against its
        digest, its place in the chain and its key range, and compared record
        for record with the database rows in that range. Memory is one segment.
        The records after the last segment are counted: an archive that
        matches but is behind is verified, not current.
        """
        verified_at = _aware(at, "verification")
        segments = records = 0
        cursor = _START
        error = None
        try:
            for segment, segment_records in read_archive_segments(
                project_id, self._ledger.segments(project_id), self._sink.get
            ):
                expected = self._evidence.archive_page(
                    project_id, segment.after, segment.record_count, through=segment.last
                )
                if _canonical(expected) != _canonical(segment_records):
                    raise ValueError(
                        "segment {} does not match the database records in its range".format(
                            segment.sequence
                        )
                    )
                segments += 1
                records += len(segment_records)
                cursor = segment.last
            behind = self._evidence.archive_backlog(project_id, cursor)
        except Exception as failure:  # the verification result is the report
            error = "{}: {}".format(type(failure).__name__, failure)
            behind = 0
        result = ArchiveVerification(
            project_id=project_id,
            ok=error is None,
            segments=segments,
            records=records,
            cursor=cursor,
            error=error,
            behind=behind,
            current=error is None and behind == 0,
        )
        self._gauge("artio_orchestra_evidence_archive_behind_records", project_id, behind, verified_at)
        self._gauge("artio_orchestra_evidence_archive_restore_verified", project_id, int(result.ok), verified_at)
        self._gauge(
            "artio_orchestra_evidence_archive_last_verification_timestamp_seconds",
            project_id, verified_at.timestamp(), verified_at,
        )
        return result

    def verify_all(self, at: Optional[datetime] = None) -> List[ArchiveVerification]:
        verified_at = _aware(at, "verification")
        return [
            self.verify(project_id, verified_at)
            for project_id in sorted(
                set(self._ledger.archived_projects()) | set(self._evidence.archive_projects())
            )
        ]

    def _export(
        self, project_id: str, at: datetime, max_segments: Optional[int]
    ) -> ArchiveExportReport:
        written = records = 0
        last = self._ledger.last_segment(project_id)
        resumed = False
        if last is not None and last.state == "pending":
            # The previous export planned this segment and stopped before
            # recording it written; its object may or may not exist. Its key
            # range is fixed, so it is rebuilt to the same bytes and finished.
            page = self._evidence.archive_page(
                project_id, last.after, last.record_count, through=last.last
            )
            if len(page) != last.record_count or page[-1][0] != last.last:
                raise RuntimeError(
                    "records in planned segment {}/{} changed; governance records are "
                    "append-only".format(project_id, last.sequence)
                )
            last = self._write(last, page, at)
            written, records, resumed = 1, len(page), True
        cursor = _START if last is None else last.last
        previous_sha256 = GENESIS_SHA256 if last is None else last.sha256
        sequence = 0 if last is None else last.sequence
        horizon = self._evidence.archive_horizon()
        nothing_new = not resumed and not self._evidence.archive_has_records(
            project_id, cursor, horizon
        )
        while not nothing_new and (max_segments is None or written < max_segments):
            page = self._evidence.archive_page(
                project_id, cursor, self._page_size, horizon=horizon
            )
            if not page:
                break
            segment = ArchiveSegment(
                project_id=project_id,
                sequence=sequence + 1,
                after=cursor,
                last=page[-1][0],
                record_count=len(page),
                previous_sha256=previous_sha256,
                state="pending",
                sha256=None,
                uri=None,
                planned_at=at,
                written_at=None,
            )
            self._ledger.plan_segment(segment)
            segment = self._write(segment, page, at)
            written += 1
            records += len(page)
            cursor, previous_sha256, sequence = segment.last, segment.sha256, segment.sequence
            del page
        return ArchiveExportReport(
            project_id=project_id,
            segments_written=written,
            records_written=records,
            cursor=cursor,
            backlog=self._evidence.archive_backlog(project_id, cursor),
            up_to_date=nothing_new,
        )

    def _write(self, segment: ArchiveSegment, page, at: datetime) -> ArchiveSegment:
        payload = encode_segment(segment, page)
        digest = hashlib.sha256(payload).hexdigest()
        uri = "{}/{}/segments/{:020d}-sha256-{}.ndjson".format(
            self._prefix, _path_component(segment.project_id), segment.sequence, digest
        )
        self._sink.put_if_absent(uri, payload, sha256=digest, object_lock=True)
        written_at = at.astimezone(timezone.utc)
        self._ledger.mark_written(segment.project_id, segment.sequence, digest, uri, written_at)
        return ArchiveSegment(
            project_id=segment.project_id,
            sequence=segment.sequence,
            after=segment.after,
            last=segment.last,
            record_count=segment.record_count,
            previous_sha256=segment.previous_sha256,
            state="written",
            sha256=digest,
            uri=uri,
            planned_at=segment.planned_at,
            written_at=written_at,
        )

    def _gauge(self, name: str, project_id: str, value: float, at: datetime) -> None:
        if self._metrics is not None:
            self._metrics.set_gauge(_labelled(name, project_id), value, at)

    def _increment(self, name: str, project_id: str, at: datetime) -> None:
        if self._metrics is not None:
            self._metrics.increment(_labelled(name, project_id), 1, at)


def encode_segment(segment: ArchiveSegment, page: Sequence[Tuple[ArchiveKey, Dict[str, Any]]]) -> bytes:
    """A segment object: a header line, then one canonical line per record."""
    lines = [_dumps(_segment_header(segment))]
    for key, entry in page:
        lines.append(_dumps({"key": list(key), "kind": entry["kind"], "record": entry["record"]}))
    return ("\n".join(lines) + "\n").encode("utf-8")


def read_archive_segments(
    project_id: str,
    segments: Iterable[ArchiveSegment],
    fetch: Callable[[str], bytes],
) -> Iterator[Tuple[ArchiveSegment, List[Tuple[ArchiveKey, Dict[str, Any]]]]]:
    """Replay a project's archive from its index, one verified segment at a time.

    Fails closed on a missing or reordered segment, a digest or chain
    mismatch, a key range that does not meet its predecessor's, or a record
    out of order. A trailing pending segment (an export in progress) ends the
    replay; a pending segment followed by a written one is an error.
    """
    expected_sequence, expected_after, expected_previous = 1, _START, GENESIS_SHA256
    pending = None
    for segment in segments:
        if segment.project_id != project_id:
            raise ValueError("archive index mixes projects")
        if pending is not None:
            raise ValueError("segment {} follows unfinished segment {}".format(
                segment.sequence, pending.sequence))
        if segment.sequence != expected_sequence:
            raise ValueError("archive segment {} is missing".format(expected_sequence))
        if segment.after != expected_after:
            raise ValueError("segment {} does not start where its predecessor ended".format(
                segment.sequence))
        if segment.previous_sha256 != expected_previous:
            raise ValueError("segment {} predecessor digest does not match".format(segment.sequence))
        if segment.state != "written":
            pending = segment
            continue
        if not segment.uri.endswith("-sha256-{}.ndjson".format(segment.sha256)):
            raise ValueError("segment {} URI does not name its digest".format(segment.sequence))
        payload = fetch(segment.uri)
        if hashlib.sha256(payload).hexdigest() != segment.sha256:
            raise ValueError("segment {} digest does not verify".format(segment.sequence))
        lines = payload.decode("utf-8").split("\n")
        if lines[-1] != "":
            raise ValueError("segment {} is truncated".format(segment.sequence))
        lines.pop()
        if not lines or json.loads(lines[0]) != _segment_header(segment):
            raise ValueError("segment {} header does not match the index".format(segment.sequence))
        records = []
        previous_key = segment.after
        for line in lines[1:]:
            entry = json.loads(line)
            if set(entry) != {"key", "kind", "record"} or entry["kind"] not in _RECORD_KINDS:
                raise ValueError("segment {} holds a malformed record".format(segment.sequence))
            if not isinstance(entry["key"], list) or len(entry["key"]) != 2:
                raise ValueError("segment {} holds a malformed record key".format(segment.sequence))
            key = (int(entry["key"][0]), int(entry["key"][1]))
            if key <= previous_key:
                raise ValueError("segment {} records are out of order".format(segment.sequence))
            records.append((key, {"kind": entry["kind"], "record": entry["record"]}))
            previous_key = key
        if len(records) != segment.record_count or previous_key != segment.last:
            raise ValueError("segment {} does not hold its indexed range".format(segment.sequence))
        yield segment, records
        expected_sequence += 1
        expected_after, expected_previous = segment.last, segment.sha256


def reconstruct_project(
    project_id: str,
    segments: Iterable[ArchiveSegment],
    fetch: Callable[[str], bytes],
) -> Iterator[Dict[str, Any]]:
    """The project's archived records, in archive order, from its index and segments."""
    for _, records in read_archive_segments(project_id, segments, fetch):
        for _, entry in records:
            yield entry


_RECORD_KINDS = frozenset(("artifact", "evidence", "openlineage"))


def _segment_header(segment: ArchiveSegment) -> Dict[str, Any]:
    return {
        "after": list(segment.after),
        "format": SEGMENT_FORMAT,
        "last": list(segment.last),
        "previous_sha256": segment.previous_sha256,
        "project_id": segment.project_id,
        "record_count": segment.record_count,
        "sequence": segment.sequence,
    }


def _canonical(page) -> List[str]:
    return [_dumps({"key": list(key), **entry}) for key, entry in page]


def _dumps(document) -> str:
    return json.dumps(document, sort_keys=True, separators=(",", ":"))


def _path_component(project_id: str) -> str:
    """A project id as one path segment: nothing in it can climb or split the path."""
    if not project_id:
        raise ValueError("project_id is required")
    encoded = quote(project_id, safe="-_.")
    return encoded.replace(".", "%2E") if encoded in (".", "..") else encoded


def _labelled(name: str, project_id: str) -> str:
    value = project_id.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
    return '{}{{project="{}"}}'.format(name, value)


def _aware(at: Optional[datetime], what: str) -> datetime:
    moment = at or datetime.now(timezone.utc)
    if moment.tzinfo is None:
        raise ValueError("{} timestamp must be timezone-aware".format(what))
    return moment


class ChainHeadWormExporter:
    def __init__(self, ledger: PostgresEvidenceArchiveLedger, sink, prefix: str) -> None:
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

    def __init__(self, ledger: PostgresEvidenceArchiveLedger, sink, prefix: str) -> None:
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
