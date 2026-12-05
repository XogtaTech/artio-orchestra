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
    """The Master stores' connection: one psycopg connection plus the
    transaction scoping they share.

    ``with connection:`` blocks nest, and only the outermost one commits (or
    rolls back on an exception), so a store method can call another that opens
    its own block. A read outside any block commits straight away; psycopg
    opens a transaction for every statement, and a store that only reads would
    otherwise hold one open, and with it a snapshot, until its next write.
    Integrity violations surface as ``psycopg.IntegrityError``.
    """

    def __init__(self, dsn: str) -> None:
        if not dsn.strip():
            raise ValueError("PostgreSQL DSN is required")
        self._connection = psycopg.connect(dsn, row_factory=_row_factory)
        self._transaction_depth = 0
        self._explicit_transaction = False

    def begin_serialized(self) -> None:
        """Open a transaction that runs alone among the Master's stores.

        The read-then-write sequences that use this (claiming outbox and
        notification rows, claiming a schedule slot, the leader lease,
        reserving resource capacity, metering a workload) decide on what they
        read, so two Master processes must not interleave them. One advisory lock,
        taken for the length of the transaction, serializes them; the caller
        ends it with commit() or rollback().
        """
        self._connection.execute("BEGIN")
        self._explicit_transaction = True
        self._connection.execute(
            "SELECT pg_advisory_xact_lock(hashtext('artio-orchestra-master-storage'))"
        )

    def execute_atomic(self, statement: str, parameters: Sequence[Any] = ()):
        """Run one statement as its own transaction, in a single round trip.

        Outside a ``with`` block, ``execute`` costs three round trips:
        psycopg's BEGIN, the statement, and the COMMIT. A single statement is
        atomic on its own, so in autocommit it is one round trip and still
        durable when it returns. The scheduler pays this per due job, where
        the extra two were most of its time. Inside a block it is an ordinary
        statement of that block's transaction.
        """
        if self._transaction_depth or self._explicit_transaction:
            return self._connection.execute(statement, parameters)
        self._connection.autocommit = True
        try:
            return self._connection.execute(statement, parameters)
        finally:
            self._connection.autocommit = False

    def execute(self, statement: str, parameters: Sequence[Any] = ()):
        cursor = self._connection.execute(statement, parameters)
        if (
            cursor.description is not None
            and self._transaction_depth == 0
            and not self._explicit_transaction
        ):
            self._connection.commit()
        return cursor

    def executemany(self, statement: str, parameters: Iterable[Sequence[Any]]):
        with self._connection.cursor() as cursor:
            return cursor.executemany(statement, parameters)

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
