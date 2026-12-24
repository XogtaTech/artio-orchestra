"""The operator audit log: a hash chain per project, with purge checkpoints.

Each record carries its place in its project's chain, its predecessor's digest
and its own (``record_digest``). The database links them as they are inserted,
under a lock on the project's row in ``operator_audit_chains``, so every
Master replica appends to the same chain (postgres_migrations.AUDIT_CHAIN_SCHEMA).

The retention purge removes a project's oldest records, always a run from the
start of what is left, and writes a checkpoint that names the last one. The
records that remain continue from that checkpoint, so ``verify`` tells a purge
from a deletion. Checkpoints are chained to each other and never purged.

Someone who can rewrite every row can also recompute every digest. What stops
that going unseen is a copy they cannot rewrite: ``evidence-archive export``
writes each chain's head to the write-once archive as anchor blocks, and
``verify`` compares the chain with them when it is given the archive.
"""

import hashlib
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from threading import RLock
from typing import Any, Dict, Iterator, List, Mapping, Optional, Tuple
from uuid import uuid4

from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


LOGGER = logging.getLogger("artio-orchestra.audit")
GENESIS_SHA256 = "0" * 64
#: The anchored streams: ``<stream>.<sequence>`` maps to that entry's digest.
RECORD_STREAM = "operator-audit"
PURGE_STREAM = "operator-audit-purge"
_PAGE = 1000


def record_digest(
    previous_sha256: str, project_id: str, sequence: int, audit_id: str, request_id: str,
    occurred_at: str, operator_id: str, method: str, path: str, status_code: int,
) -> str:
    """A record's digest, as the database's operator_audit_digest computes it."""
    return _digest(
        previous_sha256, "operator-audit-record-v1", project_id, sequence, audit_id, request_id,
        occurred_at, operator_id, method, path, status_code,
    )


def checkpoint_digest(
    previous_sha256: str, project_id: str, checkpoint: int, first_sequence: int,
    last_sequence: int, last_sha256: str, record_count: int, intact: int, cutoff: str,
    purged_at: str,
) -> str:
    return _digest(
        previous_sha256, "operator-audit-checkpoint-v1", project_id, checkpoint, first_sequence,
        last_sequence, last_sha256, record_count, intact, cutoff, purged_at,
    )


def _digest(previous_sha256: str, *values: object) -> str:
    entry = hashlib.sha256(previous_sha256.encode("ascii"))
    for value in values:
        encoded = str(value).encode("utf-8")
        entry.update(str(len(encoded)).encode("ascii") + b":" + encoded)
    return entry.hexdigest()


def _row_digest(row) -> str:
    return record_digest(
        row["previous_sha256"], row["project_id"], row["chain_sequence"], row["audit_id"],
        row["request_id"], row["occurred_at"], row["operator_id"], row["method"], row["path"],
        row["status_code"],
    )


def anchor_id(project_id: str) -> str:
    """The name a project's anchors are kept under: the SHA-256 of its id.

    An audit record's project is whatever the caller sent, empty and
    arbitrarily long values included, so it is not used as a path.
    """
    return hashlib.sha256(project_id.encode("utf-8")).hexdigest()


class AuditChainError(ValueError):
    """The audit log is not what was written."""


@dataclass(frozen=True)
class AuditVerification:
    project_id: str
    ok: bool
    # Records checked, and the last one's place in the chain.
    records: int = 0
    last_sequence: int = 0
    last_sha256: str = GENESIS_SHA256
    # Records up to this one were there before the chain was: linked as they
    # stood at the upgrade, with nothing known about what came before.
    adopted_through: int = 0
    # What the retention purge removed, and its latest checkpoint.
    purged_through: int = 0
    checkpoints: int = 0
    last_checkpoint: Optional[Mapping[str, Any]] = None
    # The newest record the write-once archive vouches for (0: none), and how
    # many anchor blocks were compared. None when no archive was given.
    anchored_through: Optional[int] = None
    anchors: Optional[int] = None
    error: Optional[str] = None


@dataclass(frozen=True)
class AuditRecord:
    audit_id: str
    request_id: str
    occurred_at: datetime
    operator_id: str
    project_id: str
    method: str
    path: str
    status_code: int
    sequence: int
    previous_sha256: str
    record_sha256: str


class PostgresAuditStore:
    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "audit")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

    def record(
        self,
        request_id: str,
        operator_id: str,
        project_id: str,
        method: str,
        path: str,
        status_code: int,
    ) -> AuditRecord:
        with self._lock, self._connection:
            row = self._connection.execute(
                """
                INSERT INTO operator_audit_records (
                    audit_id, request_id, occurred_at, operator_id,
                    project_id, method, path, status_code
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING *
                """,
                (
                    str(uuid4()),
                    request_id,
                    datetime.now(timezone.utc).isoformat(),
                    operator_id or "anonymous",
                    project_id,
                    method,
                    path,
                    status_code,
                ),
            ).fetchone()
        return self._record(row)

    def list_for_project(self, project_id: str, limit: int = 100) -> List[AuditRecord]:
        if limit < 1 or limit > 1000:
            raise ValueError("audit limit must be between 1 and 1000")
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT * FROM operator_audit_records
                WHERE project_id = %s ORDER BY occurred_at DESC, audit_id DESC LIMIT %s
                """,
                (project_id, limit),
            ).fetchall()
        return [self._record(row) for row in rows]

    @staticmethod
    def _record(row) -> AuditRecord:
        return AuditRecord(
            audit_id=row["audit_id"],
            request_id=row["request_id"],
            occurred_at=datetime.fromisoformat(row["occurred_at"]),
            operator_id=row["operator_id"],
            project_id=row["project_id"],
            method=row["method"],
            path=row["path"],
            status_code=row["status_code"],
            sequence=row["chain_sequence"],
            previous_sha256=row["previous_sha256"],
            record_sha256=row["record_sha256"],
        )

    def purge_before(self, before: datetime, limit: int = 1000) -> int:
        """Remove at most ``limit`` records older than ``before``, leaving checkpoints.

        A project's records go in chain order, so one is kept while an earlier
        one is still inside the retention period (replicas' clocks may differ).
        """
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        cutoff = before.astimezone(timezone.utc)
        with self._lock:
            # One index probe per project for its oldest record, however large
            # the log: starting after the last purge also skips the index
            # entries of rows already deleted.
            rows = self._connection.execute(
                """
                SELECT chains.project_id
                FROM operator_audit_chains AS chains
                LEFT JOIN LATERAL (
                    SELECT last_sequence FROM operator_audit_checkpoints
                    WHERE project_id = chains.project_id ORDER BY checkpoint DESC LIMIT 1
                ) AS purged ON true
                CROSS JOIN LATERAL (
                    SELECT occurred_at FROM operator_audit_records
                    WHERE project_id = chains.project_id
                      AND chain_sequence > coalesce(purged.last_sequence, 0)
                    ORDER BY chain_sequence LIMIT 1
                ) AS oldest
                WHERE oldest.occurred_at COLLATE "C" < %s
                ORDER BY oldest.occurred_at COLLATE "C", chains.project_id
                """,
                (cutoff.isoformat(),),
            ).fetchall()
            purged = 0
            for row in rows:
                if purged >= limit:
                    break
                with self._connection:
                    purged += self._purge_project(row["project_id"], cutoff, limit - purged)
        return purged

    def _purge_project(self, project_id: str, cutoff: datetime, limit: int) -> int:
        # The lock the insert trigger takes: one purge at a time per project.
        self._connection.execute(
            "SELECT 1 FROM operator_audit_chains WHERE project_id = %s FOR UPDATE", (project_id,)
        )
        previous = self._connection.execute(
            """
            SELECT checkpoint, last_sequence, last_sha256, checkpoint_sha256
            FROM operator_audit_checkpoints
            WHERE project_id = %s ORDER BY checkpoint DESC LIMIT 1
            """,
            (project_id,),
        ).fetchone()
        rows = self._connection.execute(
            """
            SELECT * FROM operator_audit_records
            WHERE project_id = %s AND chain_sequence > %s ORDER BY chain_sequence LIMIT %s
            """,
            (project_id, 0 if previous is None else previous["last_sequence"], limit),
        ).fetchall()
        sequence = 0 if previous is None else previous["last_sequence"]
        digest = GENESIS_SHA256 if previous is None else previous["last_sha256"]
        first = sequence + 1
        count, intact = 0, True
        for row in rows:
            if datetime.fromisoformat(row["occurred_at"]) >= cutoff:
                break
            # A purge must not tidy away a deletion or an edit: what it finds
            # wrong is written into the checkpoint, and fails every later verify.
            intact = intact and (
                row["chain_sequence"] == sequence + 1
                and row["previous_sha256"] == digest
                and row["record_sha256"] == _row_digest(row)
            )
            sequence, digest = row["chain_sequence"], row["record_sha256"]
            count += 1
        if not count:
            return 0
        if not intact:
            LOGGER.error(
                "operator audit records %d to %d of project %r did not verify when they were purged",
                first, sequence, project_id,
            )
        number = 1 if previous is None else previous["checkpoint"] + 1
        chained_to = GENESIS_SHA256 if previous is None else previous["checkpoint_sha256"]
        body = (
            number, first, sequence, digest, count, int(intact), cutoff.isoformat(),
            datetime.now(timezone.utc).isoformat(),
        )
        self._connection.execute(
            """
            INSERT INTO operator_audit_checkpoints (
                project_id, checkpoint, first_sequence, last_sequence, last_sha256, record_count,
                intact, cutoff, purged_at, previous_sha256, checkpoint_sha256
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (project_id, *body, chained_to, checkpoint_digest(chained_to, project_id, *body)),
        )
        return self._connection.execute(
            """
            DELETE FROM operator_audit_records
            WHERE project_id = %s AND chain_sequence BETWEEN %s AND %s
            """,
            (project_id, first, sequence),
        ).rowcount

    def chained_projects(self) -> List[str]:
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT project_id FROM operator_audit_chains
                UNION SELECT project_id FROM operator_audit_checkpoints
                UNION SELECT DISTINCT project_id FROM operator_audit_records
                ORDER BY project_id
                """
            ).fetchall()
        return [row["project_id"] for row in rows]

    def list_chain_heads(self) -> Iterator[Tuple[str, str, str]]:
        """(anchor id, stream, digest) for each project: its last record and last purge."""
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT chains.*, latest.checkpoint, latest.checkpoint_sha256
                FROM operator_audit_chains AS chains
                LEFT JOIN LATERAL (
                    SELECT checkpoint, checkpoint_sha256 FROM operator_audit_checkpoints
                    WHERE project_id = chains.project_id ORDER BY checkpoint DESC LIMIT 1
                ) AS latest ON true
                ORDER BY chains.project_id
                """
            ).fetchall()
        for row in rows:
            name = anchor_id(row["project_id"])
            yield name, "{}.{}".format(RECORD_STREAM, row["last_sequence"]), row["last_sha256"]
            if row["checkpoint"] is not None:
                yield name, "{}.{}".format(PURGE_STREAM, row["checkpoint"]), row["checkpoint_sha256"]

    def verify(self, project_id: str, anchors=None) -> AuditVerification:
        """Replay a project's chain from its last purge to its head.

        ``anchors`` (evidence_archive.AnchorReader) adds the comparison with
        the heads in the write-once archive. Everything is read in one
        snapshot, so records and purges that land meanwhile do not disturb it.
        """
        found: Dict[str, Any] = {}
        error = None
        try:
            # Before the snapshot: an anchor is written after the record it
            # names, so every head read here is in the snapshot too.
            blocks = None if anchors is None else list(anchors.numbers(anchor_id(project_id)))
            with self._lock, self._connection:
                self._connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                self._replay(project_id, found, anchors, blocks)
        except Exception as failure:  # the verification result is the report
            error = "{}: {}".format(type(failure).__name__, failure)
        return AuditVerification(project_id=project_id, ok=error is None, error=error, **found)

    def _replay(self, project_id: str, found: Dict[str, Any], anchors, blocks) -> None:
        head = self._connection.execute(
            "SELECT * FROM operator_audit_chains WHERE project_id = %s", (project_id,)
        ).fetchone()
        if head is None:
            raise AuditChainError("the project has no audit chain")
        found["last_sequence"], found["last_sha256"] = head["last_sequence"], head["last_sha256"]
        found["adopted_through"] = head["adopted_through"]
        checkpoints: Dict[int, str] = {}
        sequence, digest = self._replay_checkpoints(project_id, checkpoints, found)
        # What the archive says of the records still here, by record number.
        anchored: Dict[int, Tuple[str, str]] = {}
        if anchors is not None:
            anchored = self._read_anchors(project_id, sequence, checkpoints, anchors, blocks, found)
        disagrees = None
        if sequence in anchored and anchored.pop(sequence)[0] != digest:
            disagrees = sequence
        found["records"] = 0
        after = 0
        while True:
            rows = self._connection.execute(
                """
                SELECT * FROM operator_audit_records
                WHERE project_id = %s AND chain_sequence > %s
                ORDER BY chain_sequence LIMIT %s
                """,
                (project_id, after, _PAGE),
            ).fetchall()
            if not rows:
                break
            for row in rows:
                if row["chain_sequence"] != sequence + 1:
                    if row["chain_sequence"] <= sequence:
                        raise AuditChainError(
                            "record {} should have been purged".format(row["chain_sequence"]))
                    raise AuditChainError(_missing(sequence + 1, row["chain_sequence"] - 1))
                if row["previous_sha256"] != digest or row["record_sha256"] != _row_digest(row):
                    raise AuditChainError("record {} has been altered".format(row["chain_sequence"]))
                sequence, digest = row["chain_sequence"], row["record_sha256"]
                found["records"] += 1
                claim = anchored.pop(sequence, None)
                if claim is not None and claim[0] != digest and disagrees is None:
                    disagrees = sequence
            after = sequence
        if sequence < head["last_sequence"]:
            raise AuditChainError(_missing(sequence + 1, head["last_sequence"]))
        if (sequence, digest) != (head["last_sequence"], head["last_sha256"]):
            raise AuditChainError("the chain's head does not match its last record")
        if disagrees is None and anchored:  # records the archive has and the log does not
            disagrees = min(anchored)
        if disagrees is not None:
            raise AuditChainError(
                "record {} is not the one anchored in the archive: the log was rewritten, or "
                "restored from an earlier backup".format(disagrees))

    def _replay_checkpoints(
        self, project_id: str, digests: Dict[int, str], found: Dict[str, Any]
    ) -> Tuple[int, str]:
        sequence, digest = 0, GENESIS_SHA256
        number, chained_to = 0, GENESIS_SHA256
        found["checkpoints"] = 0
        damaged = None
        for row in self._connection.execute(
            "SELECT * FROM operator_audit_checkpoints WHERE project_id = %s ORDER BY checkpoint",
            (project_id,),
        ).fetchall():
            if row["checkpoint"] != number + 1:
                raise AuditChainError("purge checkpoint {} is missing".format(number + 1))
            number = row["checkpoint"]
            if row["first_sequence"] != sequence + 1 or row["previous_sha256"] != chained_to:
                raise AuditChainError(
                    "purge checkpoint {} does not follow the one before it".format(number))
            if row["checkpoint_sha256"] != checkpoint_digest(
                chained_to, project_id, number, row["first_sequence"], row["last_sequence"],
                row["last_sha256"], row["record_count"], row["intact"], row["cutoff"],
                row["purged_at"],
            ):
                raise AuditChainError("purge checkpoint {} has been altered".format(number))
            if not row["intact"] and damaged is None:
                damaged = "records {} to {} did not verify when they were purged at {}".format(
                    row["first_sequence"], row["last_sequence"], row["purged_at"])
            chained_to = digests[number] = row["checkpoint_sha256"]
            sequence, digest = row["last_sequence"], row["last_sha256"]
            found["checkpoints"] = number
            found["purged_through"] = sequence
            found["last_checkpoint"] = {
                name: row[name]
                for name in ("checkpoint", "first_sequence", "last_sequence", "record_count",
                             "cutoff", "purged_at")
            }
        if damaged is not None:
            raise AuditChainError(damaged)
        return sequence, digest

    @staticmethod
    def _read_anchors(
        project_id: str, purged_through: int, checkpoints: Mapping[int, str], anchors,
        blocks: List[Tuple[int, str]], found: Dict[str, Any],
    ) -> Dict[int, Tuple[str, str]]:
        """The anchored digest of each record not purged, newest block first.

        Every block back to the last purge is read: a block written after a
        rewrite agrees with the rewritten log, and only older ones do not.
        """
        records: Dict[int, Tuple[str, str]] = {}
        found["anchors"] = found["anchored_through"] = 0
        for block in anchors.blocks(anchor_id(project_id), blocks):
            passed_the_purge = False
            for stream_id, value in block["heads"].items():
                stream, _, text = stream_id.rpartition(".")
                number = int(text)
                claim = (value, str(block["anchored_at"]))
                if stream == PURGE_STREAM:
                    if checkpoints.get(number) != value:
                        raise AuditChainError(
                            "purge checkpoint {} is not the one anchored at {}".format(
                                number, claim[1]))
                elif stream == RECORD_STREAM:
                    passed_the_purge = number <= purged_through
                    found["anchored_through"] = max(found["anchored_through"], number)
                    if number >= purged_through and records.setdefault(number, claim)[0] != value:
                        raise AuditChainError(
                            "record {} was anchored twice with different contents, at {} and "
                            "{}".format(number, records[number][1], claim[1]))
                else:
                    raise AuditChainError("anchor names an unknown stream {!r}".format(stream_id))
            found["anchors"] += 1
            if passed_the_purge:
                break
        return records

    def close(self) -> None:
        with self._lock:
            self._connection.close()


def _missing(first: int, last: int) -> str:
    if first == last:
        return "record {} is missing".format(first)
    return "records {} to {} are missing".format(first, last)
