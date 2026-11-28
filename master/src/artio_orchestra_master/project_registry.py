"""The project's tenant, which is a fact about the project and not about a request.

Tenant is the outermost isolation boundary in Artio Orchestra: every topic name begins
with it, and two customers sharing a bus are separated by that segment and by
nothing else. ADR 0003 records what it was not — anybody's identity. A
``Principal`` is a subject, a set of projects and a set of roles, so
``authorize_project`` can check a project against something the caller proved
and there was no equivalent for tenant, because nothing held one to check
against.

Every tenant id therefore arrived as an ordinary field in a request body,
written by whoever composed it, and the agent-side fix in ``WorkConsumer`` and
``OutcomeReporter`` contained the damage without addressing that. This is the
other half: somewhere in the system, a project's tenant has to be a stored
fact rather than a claim repeated on each request.

**First assertion binds.** The tenant is not configured ahead of time — there
is no provisioning step in Artio Orchestra to hang that on, and inventing one would
block every existing deployment on a migration nobody has run. Instead the
first request that names a tenant for a project records it, and every request
after that has to agree. That is the same rule ``dataset_registry`` already
applies within an object graph ("dataset tenant cannot change"), lifted to the
level where it separates customers.

It is trust-on-first-use, and the honest reading of what that buys is:

- A project cannot be claimed by a second tenant once it exists. That closes
  the case ADR 0003 left open, where a caller authorised for a project could
  route its dispatches onto any tenant's topic by naming one.
- It does not authenticate the *first* assertion. Whoever creates a project
  chooses its tenant, and only a tenant claim in the ``Principal`` would fix
  that. The binding is what makes such a claim checkable later: once tenant is
  a stored property of a project, comparing it to a token claim is a small
  change, where before there was nothing to compare to.

The audit columns exist for the same reason. When the first assertion is the
unauthenticated one, the useful thing to keep is who made it and when.
"""

import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import Optional, Union

from artio_orchestra_master.database import configure_sqlite


PROJECT_SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS projects (
        project_id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        bound_at TEXT NOT NULL,
        bound_by TEXT NOT NULL
    )
    """,
)


class TenantMismatch(ValueError):
    """A request named a tenant the project is not bound to.

    A ValueError so the API's existing handlers answer 409 without being
    taught a new type: the request is not malformed, it contradicts a fact
    already recorded, which is what a conflict is.
    """


class SQLiteProjectRegistry:
    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        configure_sqlite(self._connection)
        self._lock = RLock()
        with self._connection:
            for statement in PROJECT_SCHEMA:
                self._connection.execute(statement)

    def tenant_of(self, project_id: str) -> Optional[str]:
        """The tenant this project is bound to, or None if it is not bound."""
        with self._lock:
            row = self._connection.execute(
                "SELECT tenant_id FROM projects WHERE project_id = ?", (project_id,)
            ).fetchone()

        return row["tenant_id"] if row else None

    def bind(self, project_id: str, tenant_id: str, bound_by: str = "") -> str:
        """Record project_id as belonging to tenant_id, or confirm that it does.

        Returns the tenant in force, which is always the one already bound
        when there is one. Refuses with TenantMismatch when the caller names a
        different one.

        The insert is ON CONFLICT DO NOTHING followed by a read, rather than a
        read followed by an insert. Two requests naming different tenants for
        a new project can interleave between a check and a write, and with the
        obvious ordering both would find no row, both would insert, and which
        tenant won would depend on which transaction committed second. Here
        exactly one insert takes effect and both callers then read the same
        row, so the loser is refused rather than silently overwriting. This is
        the whole point of the class, so it must not depend on timing.
        """
        project_id = project_id.strip()
        tenant_id = tenant_id.strip()
        if not project_id:
            raise ValueError("a project id is required to bind a tenant")
        if not tenant_id:
            raise ValueError("a tenant id is required; a project's tenant cannot be blank")

        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            with self._connection:
                self._connection.execute(
                    """
                    INSERT INTO projects (project_id, tenant_id, bound_at, bound_by)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT (project_id) DO NOTHING
                    """,
                    (project_id, tenant_id, now, bound_by),
                )
            row = self._connection.execute(
                "SELECT tenant_id FROM projects WHERE project_id = ?", (project_id,)
            ).fetchone()

        bound = row["tenant_id"]
        if bound != tenant_id:
            raise TenantMismatch(
                "project {!r} belongs to tenant {!r}; this request named {!r}. A "
                "project's tenant is fixed by the first request that names one and "
                "cannot be changed, because it is what separates one customer's "
                "topics, dispatches and outcomes from another's".format(
                    project_id, bound, tenant_id)
            )

        return bound
