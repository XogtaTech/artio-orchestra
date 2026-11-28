from types import SimpleNamespace

from artio_orchestra_master.postgres import PostgresConnection


class FakeConnection:
    def __init__(self) -> None:
        self.commits = 0
        self.rollbacks = 0

    def execute(self, statement, parameters=()):
        description = [SimpleNamespace(name="value")] if statement.lstrip().upper().startswith("SELECT") else None
        return SimpleNamespace(description=description, fetchone=lambda: (1,))

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        pass


def connection() -> tuple[PostgresConnection, FakeConnection]:
    wrapper = PostgresConnection.__new__(PostgresConnection)
    raw = FakeConnection()
    wrapper._connection = raw
    wrapper._transaction_depth = 0
    wrapper._explicit_transaction = False
    return wrapper, raw


def test_bare_read_commits_before_returning_fetchable_cursor() -> None:
    wrapper, raw = connection()

    cursor = wrapper.execute("SELECT value FROM facts")

    assert raw.commits == 1
    assert cursor.fetchone() == (1,)


def test_read_inside_write_scope_does_not_commit_early() -> None:
    wrapper, raw = connection()

    with wrapper:
        wrapper.execute("UPDATE facts SET value = 2")
        wrapper.execute("SELECT value FROM facts").fetchone()
        assert raw.commits == 0

    assert raw.commits == 1