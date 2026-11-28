import argparse
import os
import tempfile
import time
from pathlib import Path
from typing import Optional, Sequence


def mark_ready(path: Path, now: Optional[float] = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    timestamp = time.time() if now is None else now
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=path.name + ".", suffix=".tmp", dir=str(path.parent)
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="ascii") as handle:
            handle.write("{:.6f}\n".format(timestamp))
        temporary.chmod(0o644)
        os.replace(str(temporary), str(path))
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def require_recent(path: Path, max_age_seconds: float, now: Optional[float] = None) -> None:
    if max_age_seconds <= 0:
        raise ValueError("max age must be positive")
    try:
        timestamp = float(path.read_text(encoding="ascii").strip())
    except (OSError, ValueError) as error:
        raise RuntimeError("worker readiness heartbeat is unavailable") from error
    current = time.time() if now is None else now
    if timestamp > current or current - timestamp > max_age_seconds:
        raise RuntimeError("worker readiness heartbeat is stale")


def main(arguments: Optional[Sequence[str]] = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m artio_orchestra_core.health")
    parser.add_argument("path", type=Path)
    parser.add_argument("max_age_seconds", type=float)
    parsed = parser.parse_args(arguments)
    try:
        require_recent(parsed.path, parsed.max_age_seconds)
    except (RuntimeError, ValueError) as error:
        parser.exit(1, "{}\n".format(error))


if __name__ == "__main__":
    main()