import argparse
import hashlib
import hmac
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional, Sequence


def backup_database(
    database: Path,
    destination_directory: Path,
    retention_days: int = 30,
    now: Optional[datetime] = None,
) -> Path:
    if retention_days < 1:
        raise ValueError("retention_days must be positive")
    if not database.is_file():
        raise FileNotFoundError(database)
    timestamp = now or datetime.now(timezone.utc)
    destination_directory.mkdir(parents=True, exist_ok=True)
    destination = destination_directory / "master-{}.db".format(
        timestamp.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    )
    temporary = destination.with_suffix(".db.tmp")
    try:
        with sqlite3.connect(str(database)) as source, sqlite3.connect(str(temporary)) as target:
            source.backup(target)
        _verify_integrity(temporary)
        os.replace(str(temporary), str(destination))
        digest = _sha256(destination)
        destination.with_suffix(".db.sha256").write_text(
            "{}  {}\n".format(digest, destination.name), encoding="ascii"
        )
    finally:
        temporary.unlink(missing_ok=True)
    _purge_expired(destination_directory, timestamp - timedelta(days=retention_days))
    return destination


def restore_database(backup: Path, destination: Path) -> None:
    if not backup.is_file():
        raise FileNotFoundError(backup)
    manifest = backup.with_suffix(backup.suffix + ".sha256")
    if not manifest.is_file():
        raise ValueError("backup checksum manifest is required")
    expected_parts = manifest.read_text(encoding="ascii").strip().split()
    if len(expected_parts) != 2 or expected_parts[1] != backup.name:
        raise ValueError("backup checksum manifest is invalid")
    if not hmac.compare_digest(_sha256(backup), expected_parts[0]):
        raise ValueError("backup checksum does not match")
    _verify_integrity(backup)
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix(destination.suffix + ".restore.tmp")
    try:
        with sqlite3.connect(str(backup)) as source, sqlite3.connect(str(temporary)) as target:
            source.backup(target)
        _verify_integrity(temporary)
        os.replace(str(temporary), str(destination))
    finally:
        temporary.unlink(missing_ok=True)


def _verify_integrity(database: Path) -> None:
    with sqlite3.connect("file:{}?mode=ro".format(database), uri=True) as connection:
        result = connection.execute("PRAGMA integrity_check").fetchone()
    if result is None or result[0] != "ok":
        raise ValueError("SQLite integrity check failed")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _purge_expired(directory: Path, cutoff: datetime) -> None:
    cutoff_timestamp = cutoff.timestamp()
    for backup in directory.glob("master-*.db"):
        if backup.stat().st_mtime >= cutoff_timestamp:
            continue
        backup.unlink()
        backup.with_suffix(".db.sha256").unlink(missing_ok=True)


def main(arguments: Optional[Sequence[str]] = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m artio_orchestra_master.recovery")
    commands = parser.add_subparsers(dest="command", required=True)
    backup = commands.add_parser("backup")
    backup.add_argument("--database", type=Path, required=True)
    backup.add_argument("--directory", type=Path, required=True)
    backup.add_argument("--retention-days", type=int, default=30)
    restore = commands.add_parser("restore")
    restore.add_argument("--backup", type=Path, required=True)
    restore.add_argument("--destination", type=Path, required=True)
    values = parser.parse_args(arguments)
    if values.command == "backup":
        print(backup_database(values.database, values.directory, values.retention_days))
    else:
        restore_database(values.backup, values.destination)
        print(values.destination)


if __name__ == "__main__":
    main()
