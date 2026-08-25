#!/usr/bin/env python3
import json
import sys
from pathlib import Path
from typing import Dict, List, Mapping, Sequence

import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
CONTRACT_PATH = REPOSITORY_ROOT / "deploy/external_secrets/contract.json"


def _resources(documents: Sequence[object], kind: str) -> Dict[str, Mapping[str, object]]:
    resources: Dict[str, Mapping[str, object]] = {}
    for document in documents:
        if not isinstance(document, dict) or document.get("kind") != kind:
            continue
        metadata = document.get("metadata", {})
        name = metadata.get("name") if isinstance(metadata, dict) else None
        if isinstance(name, str):
            resources[name] = document
    return resources


def validate_documents(
    provider: str,
    documents: Sequence[object],
    expected_secrets: Mapping[str, object],
) -> List[str]:
    errors = []
    stores = _resources(documents, "SecretStore")
    external_secrets = _resources(documents, "ExternalSecret")
    if len(stores) != 1:
        errors.append("{}: expected exactly one SecretStore".format(provider))
        return errors
    store_name = next(iter(stores))

    expected_names = set(expected_secrets)
    actual_names = set(external_secrets)
    if actual_names != expected_names:
        errors.append(
            "{}: ExternalSecret names differ (missing={}, extra={})".format(
                provider,
                sorted(expected_names - actual_names),
                sorted(actual_names - expected_names),
            )
        )

    for name, requirement in expected_secrets.items():
        resource = external_secrets.get(name)
        if resource is None or not isinstance(requirement, dict):
            continue
        if resource.get("apiVersion") != "external-secrets.io/v1beta1":
            errors.append("{}: {} uses an unsupported apiVersion".format(provider, name))
        spec = resource.get("spec", {})
        if not isinstance(spec, dict):
            errors.append("{}: {} has no spec".format(provider, name))
            continue
        target = spec.get("target", {})
        if not isinstance(target, dict) or target.get("name") != name:
            errors.append("{}: {} must target Secret {}".format(provider, name, name))
        store_ref = spec.get("secretStoreRef", {})
        if not isinstance(store_ref, dict) or store_ref.get("kind") != "SecretStore":
            errors.append("{}: {} must reference a SecretStore".format(provider, name))
        elif store_ref.get("name") != store_name:
            errors.append("{}: {} references the wrong SecretStore".format(provider, name))

        if requirement.get("mode") == "extract":
            data_from = spec.get("dataFrom", [])
            if not isinstance(data_from, list) or not any(
                isinstance(item, dict) and "extract" in item for item in data_from
            ):
                errors.append("{}: {} must extract a remote object".format(provider, name))
            continue

        data = spec.get("data", [])
        actual_keys = {
            item.get("secretKey")
            for item in data
            if isinstance(item, dict) and isinstance(item.get("secretKey"), str)
        } if isinstance(data, list) else set()
        required_keys = set(requirement.get("keys", []))
        if actual_keys != required_keys:
            errors.append(
                "{}: {} keys differ (expected={}, actual={})".format(
                    provider, name, sorted(required_keys), sorted(actual_keys)
                )
            )
    return errors


def validate_repository(root: Path = REPOSITORY_ROOT) -> List[str]:
    contract = json.loads((root / "deploy/external_secrets/contract.json").read_text(encoding="utf-8"))
    errors = []
    for provider, relative_path in contract["providers"].items():
        documents = list(yaml.safe_load_all((root / relative_path).read_text(encoding="utf-8")))
        errors.extend(validate_documents(provider, documents, contract["secrets"]))
    return errors


def main() -> int:
    errors = validate_repository()
    if errors:
        print("External Secrets contract validation failed:", file=sys.stderr)
        for error in errors:
            print("- {}".format(error), file=sys.stderr)
        return 1
    print("External Secrets contract validation passed for AKS, EKS, GKE, and on-prem.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())