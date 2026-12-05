from artio_orchestra_master import postgres_registry


class FakeConnection:
    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self.statements = []

    def __enter__(self):
        return self

    def __exit__(self, exception_type, exception, traceback):
        return False

    def execute(self, statement, parameters=()):
        self.statements.append((statement, parameters))

    def close(self) -> None:
        pass


def test_postgres_registry_migrates_recovery_policy(monkeypatch) -> None:
    connection = FakeConnection("postgresql://example/artio-orchestra")
    monkeypatch.setattr(postgres_registry, "_PostgresConnection", lambda dsn: connection)

    registry = postgres_registry.PostgresEnvironmentRegistry(connection.dsn)
    registry.close()

    statements = [statement for statement, _ in connection.statements]
    assert any(
        "recovery_policy BYTEA NOT NULL" in statement
        and "CREATE TABLE IF NOT EXISTS job_definitions" in statement
        for statement in statements
    )
    assert any(
        "ADD COLUMN IF NOT EXISTS recovery_policy BYTEA NOT NULL" in statement
        for statement in statements
    )
    assert any(
        parameters == ("registry",) and "VALUES (%s, 2)" in statement
        for statement, parameters in connection.statements
    )