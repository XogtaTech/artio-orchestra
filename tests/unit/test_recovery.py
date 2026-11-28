import os
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from artio_orchestra_master.recovery import backup_database, restore_database


NOW = datetime(2026, 7, 30, 12, 0, tzinfo=timezone.utc)


def create_database(path, value="original"):
    with sqlite3.connect(str(path)) as connection:
        connection.execute("CREATE TABLE records (value TEXT NOT NULL)")
        connection.execute("INSERT INTO records VALUES (?)", (value,))


def test_backup_restore_round_trip_and_checksum(tmp_path) -> None:
    source = tmp_path / "master.db"
    destination = tmp_path / "restored.db"
    backup_directory = tmp_path / "backups"
    create_database(source)

    backup = backup_database(source, backup_directory, now=NOW)
    restore_database(backup, destination)

    assert backup.name == "master-20260730T120000Z.db"
    assert backup.with_suffix(".db.sha256").is_file()
    with sqlite3.connect(str(destination)) as connection:
        assert connection.execute("SELECT value FROM records").fetchone() == ("original",)


def test_restore_rejects_tampered_backup_without_replacing_destination(tmp_path) -> None:
    source = tmp_path / "master.db"
    destination = tmp_path / "destination.db"
    create_database(source)
    create_database(destination, "preserved")
    backup = backup_database(source, tmp_path / "backups", now=NOW)
    with backup.open("ab") as stream:
        stream.write(b"tampered")

    with pytest.raises(ValueError, match="checksum does not match"):
        restore_database(backup, destination)

    with sqlite3.connect(str(destination)) as connection:
        assert connection.execute("SELECT value FROM records").fetchone() == ("preserved",)


def test_backup_purges_expired_database_and_manifest(tmp_path) -> None:
    source = tmp_path / "master.db"
    backup_directory = tmp_path / "backups"
    create_database(source)
    expired = backup_database(source, backup_directory, now=NOW - timedelta(days=31))
    expired_timestamp = (NOW - timedelta(days=31)).timestamp()
    os.utime(expired, (expired_timestamp, expired_timestamp))

    current = backup_database(source, backup_directory, retention_days=30, now=NOW)

    assert current.is_file()
    assert not expired.exists()
    assert not expired.with_suffix(".db.sha256").exists()