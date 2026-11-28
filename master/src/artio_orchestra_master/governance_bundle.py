"""The governance bundle, parsed without the external bindings.

``xogtatech-governance-bindings`` is the published parser for the bundle a
artio-run writes at the end of a run. It is not always installable — a
development machine without the private index, a container built from this
repository alone — and a Master that cannot import it cannot start, which
turns a packaging gap into an outage. This module is the fallback: the same
contract, checked here, so the Master runs everywhere and the bindings are an
extra rather than a requirement.

What it checks is what ``GovernanceBundleImporter`` relies on: the schema
version it knows, the identifying fields, that every evidence event belongs to
the run the outcome came from, and that the list-shaped sections are lists.
Everything else is passed through untouched for the importer to read.
"""

from __future__ import annotations

from typing import Any, Mapping

# Any 1.x bundle: the fields this importer reads have been stable across
# the 1.x line, and a minor bump adds facets rather than renaming these.
SCHEMA_MAJOR = "1"

_LISTS = ("artifacts", "dataset_versions", "evidence_events", "openlineage_events")
_TEXT = ("project_id", "dataset_id", "native_run_id")


class BundleError(ValueError):
    pass


class Bundle:
    def __init__(self, document: Mapping[str, Any]) -> None:
        self._document = dict(document)

    def to_dict(self) -> dict:
        return dict(self._document)


def parse_bundle(document: Mapping[str, Any], expected_correlation_id: str | None = None) -> Bundle:
    if not isinstance(document, Mapping):
        raise BundleError("governance bundle must be an object")
    version = document.get("schema_version")
    if version is not None and str(version).split(".")[0] != SCHEMA_MAJOR:
        raise BundleError(f"unsupported governance bundle schema_version {version!r}")
    for key in _TEXT:
        value = document.get(key)
        if not isinstance(value, str) or not value:
            raise BundleError(f"governance bundle field {key!r} is required")
    for key in _LISTS:
        value = document.get(key, [])
        if not isinstance(value, list):
            raise BundleError(f"governance bundle field {key!r} must be a list")
    if expected_correlation_id is not None:
        for item in document.get("evidence_events", []):
            if not isinstance(item, Mapping):
                raise BundleError("governance evidence event must be an object")
            if item.get("correlation_id") != expected_correlation_id:
                raise BundleError("governance evidence correlation does not match outcome")
    return Bundle(document)
