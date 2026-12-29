"""The Master API serves the operator console and its runtime config."""

import json
from fastapi.testclient import TestClient

import artio_orchestra_master.api as api_module


def build(tmp_path, monkeypatch, **environment):
    monkeypatch.setenv("ARTIO_ORCHESTRA_CONSOLE_DIST", str(tmp_path))
    for key, value in environment.items():
        monkeypatch.setenv(key, value)
    return api_module.create_api()


def test_ui_config_reports_transport_and_auth_mode(tmp_path, monkeypatch) -> None:
    (tmp_path / "index.html").write_text("<html></html>")
    application = build(
        tmp_path, monkeypatch,
        ARTIO_ORCHESTRA_TRANSPORT="postgres",
        ARTIO_ORCHESTRA_AUTH_MODE="jwks",
        ARTIO_ORCHESTRA_OIDC_JWKS_URL="https://identity.example.com/.well-known/jwks.json",
        ARTIO_ORCHESTRA_OIDC_ISSUER="https://identity.example.com/",
        ARTIO_ORCHESTRA_OIDC_AUDIENCE="artio-orchestra-api",
    )
    client = TestClient(application)

    response = client.get("/ui-config.js")

    assert response.status_code == 200
    assert "window.__ARTIO_ORCHESTRA_CONFIG__" in response.text
    config = json.loads(response.text.split("=", 1)[1].rstrip(";"))
    assert config == {
        "apiBase": "/api",
        "busLabel": "PostgreSQL",
        "authMode": "jwks",
    }


def test_disabled_when_console_dist_is_unset(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv("ARTIO_ORCHESTRA_CONSOLE_DIST", raising=False)
    application = api_module.create_api()
    client = TestClient(application)

    assert client.get("/ui-config.js").status_code == 404


def test_misconfigured_dist_fails_closed(monkeypatch) -> None:
    import pytest
    from fastapi import FastAPI

    monkeypatch.setenv("ARTIO_ORCHESTRA_CONSOLE_DIST", "/nonexistent-dist")
    with pytest.raises(RuntimeError, match="expected a built ui/dist"):
        api_module._mount_console(FastAPI())


def test_ui_config_names_the_project_the_console_opens(tmp_path, monkeypatch) -> None:
    (tmp_path / "index.html").write_text("<html></html>")
    application = build(tmp_path, monkeypatch, ARTIO_ORCHESTRA_CONSOLE_PROJECT=" retail-banking ")

    text = TestClient(application).get("/ui-config.js").text

    assert json.loads(text.split("=", 1)[1].rstrip(";"))["project"] == "retail-banking"
