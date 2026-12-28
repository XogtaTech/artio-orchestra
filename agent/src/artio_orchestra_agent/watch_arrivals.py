"""Which files have released a run, kept in the Agent's journal.

A file that stays in its directory releases one run: whichever process of the
Agent looks, and however often it was started since. An arrival is a file's
path, size and modification time. A file that is written again under the same
name has another time, and is another arrival; so is one that is touched. The
inode is left out: some network mounts change it by themselves.

The row is written before the run is released and names the dispatch it
released. That dispatch, given to another process before its job started, is
released by the same file again; no other is. A run that failed has used its
file as well: its retry runs on it, and a person who wants it loaded once more
touches it.
"""

import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from time import monotonic
from typing import Dict, Iterable, List, Sequence, Tuple

from artio_orchestra_kafka.postgres_schema import ensure_watch_tables

LOGGER = logging.getLogger(__name__)

#: How long an arrival is kept once its file is no longer seen: longer than a
#: year, for a job that looks once in one.
KEPT_DAYS = 400
#: How often a file that is still there is said to be.
_SEEN_SECONDS = 6 * 3600.0


@dataclass(frozen=True)
class Watch:
    """A dispatch that waits for files, and the job it is of."""

    project_id: str
    job_id: str
    message_id: str
    #: A person decides about files nobody knows of whether they were loaded.
    asks: bool


@dataclass(frozen=True)
class Arrival:
    path: str
    size: int
    modified_ns: int

    @property
    def kept_path(self) -> str:
        return kept_path(self.path)


def kept_path(path: str) -> str:
    """The path as the journal has it, which is text: a name can hold bytes
    that are none."""
    return path.encode("utf-8", "backslashreplace").decode("utf-8")


_REGISTER = """
INSERT INTO agent_watch_agents (agent_id, since, upgraded)
VALUES (%s, now(), EXISTS (SELECT 1 FROM agent_executions))
ON CONFLICT (agent_id) DO NOTHING
"""
_TAKE = """
INSERT INTO agent_watch_arrivals (agent_id, project_id, job_id, path, size, modified_ns, message_id, taken_at, seen_at)
SELECT %(agent)s, %(project)s, %(job)s, path, size, modified_ns, %(message)s, now(), now()
FROM unnest(%(paths)s::text[], %(sizes)s::bigint[], %(times)s::bigint[]) AS a(path, size, modified_ns)
ON CONFLICT DO NOTHING
"""
_WHOSE = """
SELECT path, size, modified_ns, message_id FROM agent_watch_arrivals
WHERE agent_id = %(agent)s AND project_id = %(project)s AND job_id = %(job)s
  AND (md5(path), size, modified_ns) IN (
      SELECT md5(a.path), a.size, a.modified_ns
      FROM unnest(%(paths)s::text[], %(sizes)s::bigint[], %(times)s::bigint[]) AS a(path, size, modified_ns))
"""
_SEEN = """
UPDATE agent_watch_arrivals SET seen_at = now()
WHERE agent_id = %(agent)s AND project_id = %(project)s AND job_id = %(job)s
  AND (md5(path), size, modified_ns) IN (
      SELECT md5(a.path), a.size, a.modified_ns
      FROM unnest(%(paths)s::text[], %(sizes)s::bigint[], %(times)s::bigint[]) AS a(path, size, modified_ns))
"""
_FIRST_LOOK = """
INSERT INTO agent_watched_jobs (agent_id, project_id, job_id, asked_by, looked_at)
VALUES (%(agent)s, %(project)s, %(job)s, %(asked_by)s, now())
ON CONFLICT DO NOTHING
"""


class WatchArrivals:
    def __init__(self, connection, agent_id: str) -> None:
        """``connection`` gives the journal's, open."""
        self._connection = connection
        self._agent_id = agent_id
        # When each job's files were last said to be there. Not in it: this
        # process has not looked for the job yet.
        self._said: Dict[Tuple[str, str], float] = {}
        with connection() as cursor:
            self.kept = ensure_watch_tables(cursor)
            if self.kept:
                cursor.execute(_REGISTER, (agent_id,))
                cursor.execute("SELECT since, upgraded FROM agent_watch_agents WHERE agent_id = %s", (agent_id,))
                self._since, self._upgraded = cursor.fetchone()

    def _values(self, watch: Watch, arrivals: Iterable[Arrival] = ()) -> dict:
        arrivals = list(arrivals)
        return {
            "agent": self._agent_id, "project": watch.project_id, "job": watch.job_id, "message": watch.message_id,
            "paths": [each.kept_path for each in arrivals], "sizes": [each.size for each in arrivals],
            "times": [each.modified_ns for each in arrivals],
        }

    def undecided(self, watch: Watch, arrivals: Sequence[Arrival]) -> List[str]:
        """The files that were there before this version of the Agent first
        started, when it first looks for a job: nobody knows whether they were
        loaded. They release nothing, and the dispatch that found them asks,
        however often it is delivered. For a job of which ``asks`` is not
        said they are arrivals like any other."""
        key = (watch.project_id, watch.job_id)
        said = self._said.get(key)
        if not self.kept or (said is not None and monotonic() - said < _SEEN_SECONDS):
            return []
        with self._connection() as cursor:
            since = int(self._since.timestamp() * 1e9)
            old = [each for each in arrivals if each.modified_ns < since] if self._upgraded and watch.asks else []
            asked: List[str] = []
            if said is None:
                values = {**self._values(watch, old), "asked_by": watch.message_id if old else None}
                # First the files, so that a stop in between asks again.
                if old:
                    cursor.execute(
                        "SELECT 1 FROM agent_watched_jobs WHERE agent_id = %(agent)s AND project_id = %(project)s "
                        "AND job_id = %(job)s", values)
                    if cursor.fetchone() is None:
                        cursor.execute(_TAKE, {**values, "message": ""})
                cursor.execute(_FIRST_LOOK, values)
                cursor.execute(
                    "SELECT asked_by FROM agent_watched_jobs WHERE agent_id = %(agent)s AND project_id = %(project)s "
                    "AND job_id = %(job)s", values)
                if cursor.fetchone()[0] == watch.message_id:
                    cursor.execute(
                        "SELECT path FROM agent_watch_arrivals WHERE agent_id = %(agent)s "
                        "AND project_id = %(project)s AND job_id = %(job)s AND message_id = '' ORDER BY path COLLATE \"C\"", values)
                    asked = [row[0] for row in cursor.fetchall()]
            if arrivals:
                cursor.execute(_SEEN, self._values(watch, arrivals))
        if not asked:
            self._said[key] = monotonic()
        return asked

    def take(self, watch: Watch, arrivals: Sequence[Arrival]) -> List[Arrival]:
        """Those of the files that release this dispatch: that no other has
        been released by. Of two processes that see a file at once, one gets
        it."""
        if not self.kept:
            return list(arrivals)
        with self._connection() as cursor:
            values = self._values(watch, arrivals)
            cursor.execute(_TAKE, values)
            cursor.execute(_WHOSE, values)
            mine = {tuple(row[:3]) for row in cursor.fetchall() if row[3] == watch.message_id}
        return [each for each in arrivals if (each.kept_path, each.size, each.modified_ns) in mine]

    def give_back(self, watch: Watch) -> None:
        """The files released nothing after all."""
        if self.kept:
            with self._connection() as cursor:
                cursor.execute(
                    "DELETE FROM agent_watch_arrivals WHERE agent_id = %s AND project_id = %s AND job_id = %s "
                    "AND message_id = %s", (self._agent_id, watch.project_id, watch.job_id, watch.message_id))

    def that_released(self, watch: Watch, message_id: str) -> List[Arrival]:
        """The files that released a dispatch of the job, with their paths as
        the journal has them; none when that is not known."""
        if not self.kept or not message_id:
            return []
        with self._connection() as cursor:
            cursor.execute(
                "SELECT path, size, modified_ns FROM agent_watch_arrivals WHERE agent_id = %s AND project_id = %s "
                "AND job_id = %s AND message_id = %s ORDER BY path COLLATE \"C\"",
                (self._agent_id, watch.project_id, watch.job_id, message_id))
            return [Arrival(*row) for row in cursor.fetchall()]

    def purge_completed(self, before: datetime, limit: int = 1000) -> int:
        """Forget arrivals whose file has not been seen for ``KEPT_DAYS``, or
        for the retention period when that is longer."""
        if not self.kept:
            return 0
        before = min(before, datetime.now(timezone.utc) - timedelta(days=KEPT_DAYS))
        with self._connection() as cursor:
            cursor.execute(
                """
                DELETE FROM agent_watch_arrivals WHERE ctid = ANY (ARRAY(
                    SELECT ctid FROM agent_watch_arrivals WHERE seen_at < %s
                    ORDER BY seen_at LIMIT %s FOR UPDATE SKIP LOCKED
                ))
                """, (before, limit))
            return cursor.rowcount
