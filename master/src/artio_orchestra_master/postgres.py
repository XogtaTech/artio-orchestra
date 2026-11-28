import re
import sqlite3
from collections.abc import Sequence
from typing import Any, Iterable, Iterator, List, Union

import psycopg


class PostgresRow(Sequence):
    def __init__(self, names: List[str], values: Sequence[Any]) -> None:
        self._names = names
        self._values = tuple(values)
        self._indexes = {name: index for index, name in enumerate(names)}

    def __getitem__(self, key: Union[int, slice, str]):
        if isinstance(key, str):
            return self._values[self._indexes[key]]
        return self._values[key]

    def __len__(self) -> int:
        return len(self._values)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._values)

    def keys(self) -> List[str]:
        return list(self._names)


def _row_factory(cursor):
    if cursor.description is None:
        return tuple
    names = [column.name for column in cursor.description]
    return lambda values: PostgresRow(names, values)


class PostgresConnection:
    """Small DB-API compatibility layer for the existing Master stores."""

    def __init__(self, dsn: str) -> None:
        if not dsn.strip():
            raise ValueError("PostgreSQL DSN is required")
        self._connection = psycopg.connect(dsn, row_factory=_row_factory)
        self._transaction_depth = 0
        self._explicit_transaction = False

    @staticmethod
    def _sql(statement: str) -> str:
        translated = statement.replace("?", "%s")
        translated = re.sub(r"\browid\b", "ctid", translated, flags=re.IGNORECASE)
        if "INSERT OR IGNORE INTO" in translated:
            translated = translated.replace("INSERT OR IGNORE INTO", "INSERT INTO")
            translated = translated.rstrip().rstrip(";") + " ON CONFLICT DO NOTHING"
        return translated

    def execute(self, statement: str, parameters: Sequence[Any] = ()):
        if statement.strip().upper() == "BEGIN IMMEDIATE":
            cursor = self._connection.execute("BEGIN")
            self._explicit_transaction = True
            self._connection.execute(
                "SELECT pg_advisory_xact_lock(hashtext('artio-orchestra-master-storage'))"
            )
            return cursor
        try:
            cursor = self._connection.execute(self._sql(statement), parameters)
            if (
                cursor.description is not None
                and self._transaction_depth == 0
                and not self._explicit_transaction
            ):
                self._connection.commit()
            return cursor
        except psycopg.IntegrityError as error:
            raise sqlite3.IntegrityError(str(error)) from error

    def executemany(self, statement: str, parameters: Iterable[Sequence[Any]]):
        try:
            with self._connection.cursor() as cursor:
                return cursor.executemany(self._sql(statement), parameters)
        except psycopg.IntegrityError as error:
            raise sqlite3.IntegrityError(str(error)) from error

    def __enter__(self) -> "PostgresConnection":
        self._transaction_depth += 1
        return self

    def __exit__(self, exception_type, exception, traceback) -> bool:
        self._transaction_depth -= 1
        if self._transaction_depth == 0:
            if exception_type is None:
                self.commit()
            else:
                self.rollback()
        return False

    def commit(self) -> None:
        self._connection.commit()
        self._explicit_transaction = False

    def rollback(self) -> None:
        self._connection.rollback()
        self._explicit_transaction = False

    def close(self) -> None:
        self._connection.close()