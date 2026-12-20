import pytest

from artio_orchestra_master.governance_bundle import BundleError, parse_bundle


def _bundle(**overrides):
    doc = {
        "schema_version": "1.0.0", "project_id": "p", "dataset_id": "d", "native_run_id": "r",
        "artifacts": [], "dataset_versions": [],
        "evidence_events": [{"correlation_id": "c1", "event_type": "ingested"}],
    }
    doc.update(overrides)
    return doc


def test_parses_and_round_trips():
    assert parse_bundle(_bundle(), expected_correlation_id="c1").to_dict()["dataset_id"] == "d"


def test_refuses_foreign_correlation():
    with pytest.raises(BundleError):
        parse_bundle(_bundle(), expected_correlation_id="other")


def test_refuses_missing_identity_and_bad_lists():
    with pytest.raises(BundleError):
        parse_bundle(_bundle(project_id=""))
    with pytest.raises(BundleError):
        parse_bundle(_bundle(artifacts="not a list"))


def test_accepts_any_one_x_and_refuses_the_next_major():
    assert parse_bundle(_bundle(schema_version="1.1.0")).to_dict()["schema_version"] == "1.1.0"

    with pytest.raises(BundleError):
        parse_bundle(_bundle(schema_version="2.0.0"))


def test_the_in_repo_parser_is_the_only_parser(monkeypatch) -> None:
    # No name on a package index can stand in for it: a module called
    # xogtatech_governance on the path (as a dependency-confusion package
    # would be) is never imported.
    import importlib.util
    import sys
    import types
    from pathlib import Path

    from artio_orchestra_master import governance, governance_bundle

    impostor = types.ModuleType("xogtatech_governance")
    impostor.parse_bundle = lambda *args, **kwargs: None
    monkeypatch.setitem(sys.modules, "xogtatech_governance", impostor)
    # A fresh copy of the module, loaded while the impostor is importable;
    # the module the rest of the suite uses is left alone.
    spec = importlib.util.spec_from_file_location(
        "artio_orchestra_master._governance_probe", governance.__file__)
    probe = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(probe)
    assert probe.parse_bundle is governance_bundle.parse_bundle

    pyproject = (Path(__file__).parents[1] / "pyproject.toml").read_text(encoding="utf-8")
    assert "governance-bindings" not in pyproject
