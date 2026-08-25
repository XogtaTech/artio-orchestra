#!/usr/bin/env python3
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Mapping, Optional, Sequence

from avro import schema
from avro.compatibility import ReaderWriterCompatibilityChecker


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
POLICY_FILE = "schemas/registry/compatibility-policy.json"


def _git_environment() -> Mapping[str, str]:
    environment = dict(os.environ)
    environment["GIT_CONFIG_GLOBAL"] = os.devnull
    environment["GIT_CONFIG_SYSTEM"] = os.devnull
    return environment


def _working_file(repository_root: Path, relative_path: str) -> str:
    return (repository_root / relative_path).read_text(encoding="utf-8")


def _git_file(repository_root: Path, revision: str, relative_path: str) -> str:
    result = subprocess.run(
        ["git", "show", "{}:{}".format(revision, relative_path)],
        cwd=repository_root,
        check=True,
        capture_output=True,
        text=True,
        env=_git_environment(),
    )
    return result.stdout


def _optional_git_file(
    repository_root: Path, revision: str, relative_path: str
) -> Optional[str]:
    try:
        return _git_file(repository_root, revision, relative_path)
    except subprocess.CalledProcessError:
        return None


def _load_schemas(
    paths: Sequence[str], read: Callable[[str], Optional[str]]
) -> Mapping[str, schema.Schema]:
    names = schema.Names()
    loaded: Dict[str, schema.Schema] = {}
    for relative_path in paths:
        raw = read(relative_path)
        if raw is None:
            continue
        value = schema.make_avsc_object(json.loads(raw), names=names)
        loaded[relative_path] = value
    return loaded


def compatibility_errors(
    current: schema.Schema,
    historical: schema.Schema,
    subject: str,
    revision: str,
) -> List[str]:
    checker = ReaderWriterCompatibilityChecker()
    comparisons = (
        ("backward", checker.get_compatibility(current, historical)),
        ("forward", checker.get_compatibility(historical, current)),
    )
    errors = []
    for direction, result in comparisons:
        if result.compatibility.value == "compatible":
            continue
        details = ", ".join(sorted(result.messages)) or "incompatible schema"
        errors.append(
            "{} is not {} compatible with {}: {}".format(
                subject, direction, revision, details
            )
        )
    return errors


def _historical_revisions(repository_root: Path, baseline: str) -> Iterable[str]:
    result = subprocess.run(
        ["git", "log", "--format=%H", "{}..HEAD".format(baseline), "--", "schemas"],
        cwd=repository_root,
        check=True,
        capture_output=True,
        text=True,
        env=_git_environment(),
    )
    yield baseline
    yield from (line for line in result.stdout.splitlines() if line)


def check_repository(repository_root: Path = REPOSITORY_ROOT) -> List[str]:
    repository_root = repository_root.resolve()
    baseline = (repository_root / "ci/schema-baseline.txt").read_text(encoding="utf-8").strip()
    if not baseline:
        return ["schema baseline is empty"]
    policy = json.loads(_working_file(repository_root, POLICY_FILE))
    if policy.get("compatibility") != "FULL_TRANSITIVE":
        return ["schema policy must remain FULL_TRANSITIVE"]

    schema_paths = tuple(dict.fromkeys(
        ["schemas/envelope/envelope.avsc"]
        + [registration["schema"] for registration in policy["subjects"].values()]
    ))
    current = _load_schemas(
        schema_paths,
        lambda path: _working_file(repository_root, path),
    )
    errors = []
    seen = set()
    for revision in _historical_revisions(repository_root, baseline):
        if revision in seen:
            continue
        seen.add(revision)
        historical = _load_schemas(
            schema_paths,
            lambda path, ref=revision: _optional_git_file(repository_root, ref, path),
        )
        for subject, registration in policy["subjects"].items():
            relative_path = registration["schema"]
            if relative_path not in historical:
                continue
            errors.extend(
                compatibility_errors(
                    current[relative_path],
                    historical[relative_path],
                    subject,
                    revision[:12],
                )
            )
    return errors


def main() -> int:
    errors = check_repository()
    if errors:
        print("Schema compatibility failed:", file=sys.stderr)
        for error in errors:
            print("- {}".format(error), file=sys.stderr)
        return 1
    print("Schema compatibility passed (FULL_TRANSITIVE).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())