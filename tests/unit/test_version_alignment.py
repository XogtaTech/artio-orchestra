"""ci/check_versions.py: every version string names the latest release."""

import shutil
from pathlib import Path

from ci import check_versions

ROOT = Path(__file__).resolve().parents[2]

FILES = [
    "CHANGELOG.md",
    "pyproject.toml",
    "ui/package.json",
    "ui/package-lock.json",
    "master/src/artio_orchestra_master/api.py",
    *[f"deploy/helm/{c}/Chart.yaml" for c in check_versions.CHARTS],
    *check_versions.OVERLAYS,
]


def copy_tree(tmp_path: Path) -> Path:
    for rel in FILES:
        dst = tmp_path / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / rel, dst)
    return tmp_path


def test_the_tree_is_aligned() -> None:
    assert check_versions.check(ROOT, tag="") == []


def test_a_drifted_chart_is_named(tmp_path: Path) -> None:
    root = copy_tree(tmp_path)
    chart = root / "deploy/helm/postgres/Chart.yaml"
    chart.write_text(chart.read_text().replace("version: ", "version: 0.0.9-", 1))
    problems = check_versions.check(root, tag="")
    assert len(problems) == 1 and "deploy/helm/postgres/Chart.yaml version" in problems[0]


def test_a_new_release_heading_without_the_bump_fails(tmp_path: Path) -> None:
    root = copy_tree(tmp_path)
    changelog = root / "CHANGELOG.md"
    changelog.write_text("# Changelog\n\n## Unreleased\n\n## v99.0.0\n\n" + changelog.read_text())
    problems = check_versions.check(root, tag="")
    assert any("pyproject.toml" in p and "99.0.0" in p for p in problems)
    assert any("Master API OpenAPI version" in p for p in problems)


def test_an_unreleased_heading_is_skipped() -> None:
    assert check_versions.released_version("# C\n\n## Unreleased\n\n## v1.2.3\n") == "1.2.3"


def test_a_tag_that_disagrees_fails() -> None:
    problems = check_versions.check(ROOT, tag="v0.0.1")
    assert problems and "HEAD is tagged v0.0.1" in problems[-1]
