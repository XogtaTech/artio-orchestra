"""Shared fixtures.

Artio Orchestra's settings — the environments jobs run in, the delegation grants that
decide which identity an environment assumes, the resource pools, the business
calendars — now require the administrator role, and ARTIO_ORCHESTRA_ADMIN_ROLE names it.
Unset means nobody holds it.

Most tests here are about what an endpoint does rather than who may reach it,
so this names a role and the header helpers present it. tests/unit/
test_settings_authorization.py is where the role itself is under test; it sets
its own headers and does not rely on this.
"""

import os

import pytest
from starlette.testclient import TestClient


ADMIN_ROLE = "artio-orchestra-admins"


@pytest.fixture(autouse=True)
def _name_an_admin_role(monkeypatch):
    monkeypatch.setenv("ARTIO_ORCHESTRA_ADMIN_ROLE", ADMIN_ROLE)
    # Header mode confers the administrator role only where somebody has said
    # the header is trustworthy — an ingress that strips it from the client.
    # The suite runs in header mode, so it declares one; the tests that are
    # about that declaration delete it and assert the refusal.
    monkeypatch.setenv("ARTIO_ORCHESTRA_HEADER_TRUST", "true")
    # Header mode accepts identity headers only from a trusted proxy's
    # address. Starlette's TestClient reports its peer as "testclient", which
    # is not an address at all, so the suite's clients connect from loopback
    # and loopback is declared the proxy. tests/unit/test_trusted_proxies.py
    # is where the check itself is under test.
    monkeypatch.setenv("ARTIO_ORCHESTRA_TRUSTED_PROXIES", "127.0.0.1/32")
    defaults = TestClient.__init__.__defaults__
    assert defaults[-1] == ("testclient", 50000), "TestClient's client default moved"
    monkeypatch.setattr(TestClient.__init__, "__defaults__", defaults[:-1] + (("127.0.0.1", 50000),))


@pytest.fixture(autouse=True)
def _fresh_secret_settings():
    """secretenv keeps the command-line switches and the secrets it has
    already taken out of os.environ for the life of the process; a test is
    a process of its own."""
    from artio_orchestra_core import secretenv

    secretenv._reset()
    yield
    secretenv._reset()


# PostgreSQL is Orchestra's only database, so every test that stores anything
# needs one. ARTIO_ORCHESTRA_TEST_POSTGRES_DSN names it (CI always sets it);
# without it those tests skip, saying why, and the rest of the suite still runs.
TEST_POSTGRES_DSN_VARIABLE = "ARTIO_ORCHESTRA_TEST_POSTGRES_DSN"


@pytest.fixture
def postgres_schema(monkeypatch):
    """Make empty PostgreSQL schemas for this test and return a DSN for each.

    A schema, not a database: creating one costs a statement, where a
    database costs a copy of template1, and the suite makes hundreds. The DSN
    sets search_path, so the stores' unqualified table names land in the new
    schema and their migrations start from nothing, as a fresh deployment's
    would. Call it again for a second, separate database, which is what two
    stores that must not see each other's rows need.

    Teardown closes every connection the test opened and drops every schema
    it made. Tests seldom close their stores, and closing them is not enough
    anyway: FastAPI caches each endpoint's dependency callables in a
    module-level LRU, and the API's endpoints close over its stores, so a
    store handed to create_api() outlives the test by hundreds of tests. Each
    would keep its connection, and the server's slot, all that time. So
    psycopg.connect is wrapped for the test's duration and teardown closes
    what it returned. A connection opened some other way is still ended
    server-side, found by the application_name unique to its schema, so that
    DROP SCHEMA does not wait on its locks.
    """
    from uuid import uuid4

    import psycopg
    from psycopg import sql
    from psycopg.conninfo import make_conninfo

    base = os.environ.get(TEST_POSTGRES_DSN_VARIABLE, "").strip()
    if not base:
        pytest.skip("{} is not set; this test needs PostgreSQL".format(TEST_POSTGRES_DSN_VARIABLE))
    schemas = []
    opened = []
    connect = psycopg.connect

    def recording_connect(*arguments, **keywords):
        connection = connect(*arguments, **keywords)
        opened.append(connection)
        return connection

    monkeypatch.setattr(psycopg, "connect", recording_connect)

    def make() -> str:
        schema = "test_{}".format(uuid4().hex[:16])
        with connect(base, autocommit=True) as connection:
            # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- test fixture against a throwaway test database; identifiers are composed with psycopg.sql or are constant table names
            connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        schemas.append(schema)
        return make_conninfo(
            base, options="-c search_path={}".format(schema), application_name=schema
        )

    yield make

    for connection in opened:
        connection.close()
    if schemas:
        with connect(base, autocommit=True) as connection:
            for schema in schemas:
                connection.execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE application_name = %s AND pid <> pg_backend_pid()",
                    (schema,),
                )
                # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- test fixture against a throwaway test database; identifiers are composed with psycopg.sql or are constant table names
                connection.execute(
                    sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
                )


@pytest.fixture
def postgres_dsn(postgres_schema) -> str:
    """A DSN for one empty PostgreSQL schema, private to this test."""
    return postgres_schema()
