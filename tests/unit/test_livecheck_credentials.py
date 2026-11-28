"""Fail-closed contract of the live credential acceptance harness."""

import pytest

from ci import livecheck_credentials


def test_vault_check_fails_closed_without_configuration(monkeypatch) -> None:
    for variable in (
        "ARTIO_ORCHESTRA_LIVECHECK_VAULT_ADDR",
        "ARTIO_ORCHESTRA_LIVECHECK_VAULT_TOKEN",
        "ARTIO_ORCHESTRA_LIVECHECK_VAULT_PATH",
    ):
        monkeypatch.delenv(variable, raising=False)
    with pytest.raises(livecheck_credentials.LiveCheckFailure, match="ARTIO_ORCHESTRA_LIVECHECK_VAULT"):
        livecheck_credentials.check_vault()


def test_irsa_check_requires_platform_injected_environment(monkeypatch) -> None:
    monkeypatch.delenv("AWS_ROLE_ARN", raising=False)
    monkeypatch.delenv("AWS_WEB_IDENTITY_TOKEN_FILE", raising=False)
    with pytest.raises(livecheck_credentials.LiveCheckFailure, match="inside the agent workload"):
        livecheck_credentials.check_irsa()


def test_unconfigured_invocation_reports_nothing_to_do(capsys) -> None:
    assert livecheck_credentials.main([]) == 0
    assert "nothing to do" in capsys.readouterr().out
