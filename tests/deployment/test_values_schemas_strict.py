"""Every chart refuses a values key it does not know.

A misspelt key (evidenceArchiv, networkPolicy.enable) used to be accepted and
ignored, so the setting it was meant to change silently kept its default.
"""

import json
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).parents[2]
CHARTS = ("agent", "kafka", "master", "postgres")
# Conditional subschemas only add constraints to an object already declared.
CONDITIONALS = {"allOf", "anyOf", "oneOf", "if", "then", "else", "not"}


def _schema(chart):
    return json.loads((ROOT / "deploy/helm" / chart / "values.schema.json").read_text())


def _open_objects(node, path=""):
    if not isinstance(node, dict):
        return
    if "properties" in node and "additionalProperties" not in node:
        yield path or "/"
    for key, value in node.items():
        if key in CONDITIONALS:
            continue
        if key in ("properties", "definitions"):
            for name, sub in value.items():
                yield from _open_objects(sub, "{}.{}".format(path, name))
        elif key in ("items", "additionalProperties"):
            yield from _open_objects(value, path + "[]")


def _undeclared(schema, values, definitions, path=""):
    if "$ref" in schema:
        schema = definitions[schema["$ref"].rsplit("/", 1)[-1]]
    if not isinstance(values, dict) or "properties" not in schema:
        return
    for key, value in values.items():
        if key in schema["properties"]:
            yield from _undeclared(schema["properties"][key], value, definitions, path + "." + key)
        else:
            yield path + "." + key


@pytest.mark.parametrize("chart", CHARTS)
def test_every_declared_object_refuses_unknown_keys(chart) -> None:
    assert list(_open_objects(_schema(chart))) == []


@pytest.mark.parametrize("chart", CHARTS)
def test_every_default_value_is_declared(chart) -> None:
    schema = _schema(chart)
    values = yaml.safe_load((ROOT / "deploy/helm" / chart / "values.yaml").read_text())
    assert list(_undeclared(schema, values, schema.get("definitions", {}))) == []


@pytest.mark.skipif(shutil.which("helm") is None, reason="helm is not installed")
def test_helm_refuses_a_misspelt_key() -> None:
    chart = str(ROOT / "deploy/helm/postgres")
    subprocess.run(["helm", "template", "x", chart], check=True, capture_output=True)
    result = subprocess.run(
        ["helm", "template", "x", chart, "--set", "postgres.networkPolicy.enable=false"],
        capture_output=True, text=True,
    )
    assert result.returncode != 0
    assert "'enable' not allowed" in result.stderr
