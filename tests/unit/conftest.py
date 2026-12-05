"""Unit-test storage for the Master API.

create_api() opens the Master's PostgreSQL database for every store a caller
does not hand it, reading the DSN from the process environment. The unit
tests here call create_api() with a few stores of their own (or none) and
exercise endpoints, so each create_api() call is given a new, empty schema of
the test database instead: a test that builds two APIs gets two databases,
as it would get two deployments.

The schema is made only when create_api() asks for storage, so a test that
never builds an API does not need PostgreSQL and does not skip without it.
"""

import pytest


@pytest.fixture(autouse=True)
def _master_api_storage_per_test(monkeypatch, request):
    import artio_orchestra_master.api as api
    from artio_orchestra_master.storage import MasterStorageConfiguration

    class _TestStorageConfiguration:
        @staticmethod
        def from_environment(environment):
            return MasterStorageConfiguration(request.getfixturevalue("postgres_schema")())

    monkeypatch.setattr(api, "MasterStorageConfiguration", _TestStorageConfiguration)
