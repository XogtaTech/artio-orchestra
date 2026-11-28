"""The Postgres execution store survives a connection the network dropped."""

import psycopg

from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore


class _Cursor:
    def __init__(self, connection):
        self._connection = connection
        self.rows = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, statement, params=None):
        if self._connection.dead:
            raise psycopg.OperationalError("consuming input failed: server closed the connection unexpectedly")
        self._connection.statements.append(statement.strip().split("\n")[0])

    def fetchone(self):
        return None

    def fetchall(self):
        return []


class _Connection:
    def __init__(self):
        self.dead = False
        self.closed = False
        self.statements = []

    def cursor(self):
        return _Cursor(self)

    def close(self):
        self.closed = True

    def commit(self):
        pass


def test_a_connection_the_network_dropped_is_replaced() -> None:
    connections = []

    def connect(dsn, autocommit=True):
        connection = _Connection()
        connections.append(connection)
        return connection

    store = PostgresExecutionStore("postgresql://bus", connect=connect)
    first = connections[-1]
    assert store.find("m-1") is None
    # The load balancer closes the idle socket; the connection does not know.
    first.dead = True
    assert first.closed is False
    assert store.find("m-1") is None
    assert first.closed is True
    assert len(connections) == 2 and connections[-1] is not first
    assert any("SELECT message_id" in s for s in connections[-1].statements)
