"""Shared fixtures.

Raaga's settings — the environments jobs run in, the delegation grants that
decide which identity an environment assumes, the resource pools, the business
calendars — now require the administrator role, and RAAGA_ADMIN_ROLE names it.
Unset means nobody holds it.

Most tests here are about what an endpoint does rather than who may reach it,
so this names a role and the header helpers present it. tests/unit/
test_settings_authorization.py is where the role itself is under test; it sets
its own headers and does not rely on this.
"""

import pytest


ADMIN_ROLE = "raaga-admins"


@pytest.fixture(autouse=True)
def _name_an_admin_role(monkeypatch):
    monkeypatch.setenv("RAAGA_ADMIN_ROLE", ADMIN_ROLE)
