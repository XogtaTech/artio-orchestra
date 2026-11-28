import sqlite3
from dataclasses import dataclass
from typing import Callable, Mapping, Sequence


MigrationStep = Callable[[sqlite3.Connection], None]


@dataclass(frozen=True)
class SQLiteMigration:
    version: int
    apply: MigrationStep


class SQLiteSchemaError(RuntimeError):
    pass


def configure_sqlite(connection: sqlite3.Connection, foreign_keys: bool = False) -> None:
    connection.execute("PRAGMA busy_timeout = 5000")
    connection.execute("PRAGMA journal_mode = WAL")
    connection.execute("PRAGMA synchronous = NORMAL")
    if foreign_keys:
        connection.execute("PRAGMA foreign_keys = ON")


def require_columns(tables: Mapping[str, Sequence[str]]) -> MigrationStep:
    """Build a migration step that validates a component's physical schema."""

    def validate(connection: sqlite3.Connection) -> None:
        for table, required in tables.items():
            rows = connection.execute('PRAGMA table_info("{}")'.format(table)).fetchall()
            actual = {row[1] for row in rows}
            missing = set(required) - actual
            if not rows or missing:
                detail = ", ".join(sorted(missing)) if rows else "table missing"
                raise SQLiteSchemaError("{} schema mismatch: {}".format(table, detail))

    return validate


def migrate_sqlite(
    connection: sqlite3.Connection,
    component: str,
    migrations: Sequence[SQLiteMigration],
) -> int:
    """Apply ordered component migrations atomically and return the schema version."""
    if not component.strip():
        raise ValueError("migration component is required")
    versions = [migration.version for migration in migrations]
    if versions != list(range(1, len(migrations) + 1)):
        raise ValueError("migration versions must be contiguous and start at 1")

    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS artio_orchestra_schema_versions (
            component TEXT PRIMARY KEY,
            version INTEGER NOT NULL CHECK (version >= 0),
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    connection.commit()
    connection.execute("BEGIN IMMEDIATE")
    try:
        row = connection.execute(
            "SELECT version FROM artio_orchestra_schema_versions WHERE component = ?",
            (component,),
        ).fetchone()
        current = int(row[0]) if row else 0
        if current > len(migrations):
            raise SQLiteSchemaError(
                "{} schema version {} is newer than supported version {}".format(
                    component, current, len(migrations)
                )
            )
        for migration in migrations[current:]:
            migration.apply(connection)
            connection.execute(
                """
                INSERT INTO artio_orchestra_schema_versions (component, version)
                VALUES (?, ?)
                ON CONFLICT(component) DO UPDATE SET
                    version = excluded.version,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (component, migration.version),
            )
        connection.commit()
        return len(migrations)
    except Exception:
        connection.rollback()
        raise
