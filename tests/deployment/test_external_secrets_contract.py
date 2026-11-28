import importlib.util
import json
from pathlib import Path

import yaml


REPOSITORY_ROOT = Path(__file__).parents[2]
MODULE_PATH = REPOSITORY_ROOT / "deploy/external_secrets/validate.py"
SPEC = importlib.util.spec_from_file_location("external_secrets_validate", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
VALIDATOR = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(VALIDATOR)


def contract():
    return json.loads(
        (REPOSITORY_ROOT / "deploy/external_secrets/contract.json").read_text(encoding="utf-8")
    )


def test_every_provider_materializes_the_shared_secret_contract() -> None:
    assert VALIDATOR.validate_repository(REPOSITORY_ROOT) == []


def test_missing_required_local_key_is_rejected() -> None:
    definition = contract()
    overlay = REPOSITORY_ROOT / definition["providers"]["eks"]
    documents = list(yaml.safe_load_all(overlay.read_text(encoding="utf-8")))
    notification = next(
        document
        for document in documents
        if document.get("kind") == "ExternalSecret"
        and document["metadata"]["name"] == "artio-orchestra-notification-webhooks"
    )
    notification["spec"]["data"] = []

    errors = VALIDATOR.validate_documents("eks", documents, definition["secrets"])

    assert errors == [
        "eks: artio-orchestra-notification-webhooks keys differ "
        "(expected=['webhooks.json'], actual=[])"
    ]