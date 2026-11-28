import json
import sqlite3
from datetime import datetime
from pathlib import Path
from threading import RLock
from typing import Optional, Union

from artio_orchestra_agent.drivers import DriverResult


def encode_result(result: DriverResult) -> str:
    return json.dumps(
        {
            "exit_code": result.exit_code,
            "outputs": result.outputs,
            "error": result.error,
        },
        separators=(",", ":"),
        sort_keys=True,
    )


def decode_result(raw: str) -> DriverResult:
    value = json.loads(raw)
    return DriverResult(
        exit_code=int(value["exit_code"]),
        outputs={str(k): str(v) for k, v in value["outputs"].items()},
        error=value["error"],
    )


class SQLiteManagedResultStore:
    """Durable results for synchronous managed invocations.

    Lambda ``RequestResponse`` and Azure Functions HTTP calls return their
    outcome in the invoke response itself. Persisting it here before the
    submit handle is handed back means an agent restart between submit and
    finalize can still deliver the terminal result instead of losing it with
    the process heap.
    """

    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        self._connection.execute("PRAGMA busy_timeout = 5000")
        self._connection.execute("PRAGMA journal_mode = WAL")
        self._connection.execute("PRAGMA synchronous = NORMAL")
        self._lock = RLock()
        with self._connection:
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS agent_managed_results (
                    handle TEXT PRIMARY KEY,
                    result TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )

    def put(self, handle: str, result: DriverResult) -> None:
        if not handle.strip():
            raise ValueError("managed result handle is required")
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT OR REPLACE INTO agent_managed_results (handle, result, created_at)
                VALUES (?, ?, ?)
                """,
                (
                    handle,
                    encode_result(result),
                    datetime.now().astimezone().isoformat(),
                ),
            )

    def peek(self, handle: str) -> Optional[DriverResult]:
        with self._lock:
            row = self._connection.execute(
                "SELECT result FROM agent_managed_results WHERE handle = ?",
                (handle,),
            ).fetchone()
        return decode_result(row[0]) if row is not None else None

    def pop(self, handle: str) -> Optional[DriverResult]:
        result = self.peek(handle)
        if result is not None:
            with self._lock, self._connection:
                self._connection.execute(
                    "DELETE FROM agent_managed_results WHERE handle = ?",
                    (handle,),
                )
        return result

    def purge_completed(self, before: datetime, limit: int = 1000) -> int:
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                DELETE FROM agent_managed_results
                WHERE rowid IN (
                    SELECT rowid FROM agent_managed_results
                    WHERE created_at < ?
                    ORDER BY created_at ASC
                    LIMIT ?
                )
                """,
                (before.astimezone().isoformat(), limit),
            )
            return cursor.rowcount

    def close(self) -> None:
        self._connection.close()
