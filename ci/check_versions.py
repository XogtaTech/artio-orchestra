"""Every version string in the tree names the latest released version.

The release is the first ``## vX.Y.Z`` heading in CHANGELOG.md (an
``## Unreleased`` heading above it is skipped). The package version in
pyproject.toml, the UI's package.json and package-lock.json, the four Helm
charts' ``version``, the Master and Agent charts' ``appVersion`` (their
image), the overlays' Master and Agent image tags and the Master API's
OpenAPI version must all equal it. The Kafka and PostgreSQL charts'
``appVersion`` is the upstream software's (Kafka, PostgreSQL) and is not
checked. When HEAD carries a ``v*`` tag, it must be that version too.

A release PR moves the CHANGELOG heading and these strings together; this
check is what keeps them from drifting apart again (they sat at 0.1.0
through v1.5.0).
"""

from __future__ import annotations

import json
import re
import subprocess  # nosec B404 -- runs git with fixed arguments only, no shell
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

CHARTS = ("master", "agent", "kafka", "postgres")
APP_CHARTS = ("master", "agent")
OVERLAYS = (
    "deploy/overlays/onprem/master-values.yaml",
    "deploy/overlays/aks/master-values.yaml",
    "deploy/overlays/aks/agent-values.yaml",
    "deploy/overlays/eks/master-values.yaml",
    "deploy/overlays/eks/agent-values.yaml",
    "deploy/overlays/gke/master-values.yaml",
    "deploy/overlays/gke/agent-values.yaml",
)


def released_version(changelog: str) -> str:
    for line in changelog.splitlines():
        m = re.match(r"^## v(\d+\.\d+\.\d+)\b", line)
        if m:
            return m.group(1)
    raise SystemExit("CHANGELOG.md has no '## vX.Y.Z' heading")


def chart_field(text: str, field: str) -> str:
    m = re.search(r"^" + field + r":\s*\"?([^\"\s]+)\"?\s*$", text, re.MULTILINE)
    return m.group(1) if m else ""


def image_tags(text: str) -> list[str]:
    return re.findall(r"^\s+tag:\s*\"?([^\"\s]*)\"?\s*$", text, re.MULTILINE)


def head_tag() -> str:
    try:
        out = subprocess.run(  # nosec B603 B607 -- fixed git arguments from PATH, no shell
            ["git", "tag", "--points-at", "HEAD", "--list", "v*"],
            cwd=ROOT, capture_output=True, text=True, check=False,
        )
    except OSError:
        return ""
    tags = [t for t in out.stdout.split() if re.fullmatch(r"v\d+\.\d+\.\d+", t)]
    return tags[0] if tags else ""


def check(root: Path = ROOT, tag: str | None = None) -> list[str]:
    want = released_version((root / "CHANGELOG.md").read_text(encoding="utf-8"))
    found: list[tuple[str, str]] = []

    pyproject = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    found.append(("pyproject.toml [project] version", pyproject["project"]["version"]))

    pkg = json.loads((root / "ui/package.json").read_text(encoding="utf-8"))
    found.append(("ui/package.json version", pkg["version"]))
    lock = json.loads((root / "ui/package-lock.json").read_text(encoding="utf-8"))
    found.append(("ui/package-lock.json version", lock["version"]))
    found.append(('ui/package-lock.json packages[""] version', lock["packages"][""]["version"]))

    for chart in CHARTS:
        text = (root / "deploy/helm" / chart / "Chart.yaml").read_text(encoding="utf-8")
        found.append((f"deploy/helm/{chart}/Chart.yaml version", chart_field(text, "version")))
        if chart in APP_CHARTS:
            found.append((f"deploy/helm/{chart}/Chart.yaml appVersion", chart_field(text, "appVersion")))

    for overlay in OVERLAYS:
        tags = image_tags((root / overlay).read_text(encoding="utf-8"))
        if not tags:
            found.append((f"{overlay} image tag", "(none)"))
        for t in tags:
            found.append((f"{overlay} image tag", t))

    api = (root / "master/src/artio_orchestra_master/api.py").read_text(encoding="utf-8")
    m = re.search(r'FastAPI\(title="Artio Orchestra Master API", version="([^"]*)"\)', api)
    found.append(("Master API OpenAPI version", m.group(1) if m else "(not found)"))

    problems = [f"{where} is {got!r}; CHANGELOG.md's latest release is {want!r}" for where, got in found if got != want]
    tag = head_tag() if tag is None else tag
    if tag and tag != "v" + want:
        problems.append(f"HEAD is tagged {tag} but CHANGELOG.md's latest release is v{want}")
    return problems


def main() -> int:
    problems = check()
    for p in problems:
        print("version drift:", p, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
