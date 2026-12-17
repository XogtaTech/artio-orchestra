"""Whether this checkout carries the Git history the schema checks read.

The transitive schema check compares every contract with its versions since
the governance baseline, ci/schema-baseline.txt, so it needs that commit and
the history after it. A source-only download has no .git at all; a shallow
clone has a .git but not the baseline. Both skip, rather than fail on a
missing commit.
"""

import subprocess
from pathlib import Path

from artio_orchestra_cli.schema_compatibility import _git_environment

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]

SKIP_REASON = (
    "no Git schema history back to ci/schema-baseline.txt "
    "(a source-only download, or a shallow clone: git fetch --unshallow)"
)


def has_schema_history() -> bool:
    if not (REPOSITORY_ROOT / ".git").exists():
        return False
    baseline = (REPOSITORY_ROOT / "ci" / "schema-baseline.txt").read_text(encoding="utf-8").strip()
    result = subprocess.run(
        ["git", "-C", str(REPOSITORY_ROOT), "cat-file", "-e", f"{baseline}^{{commit}}"],
        capture_output=True,
        env=_git_environment(),
        check=False,
    )
    return result.returncode == 0
