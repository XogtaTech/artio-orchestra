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
