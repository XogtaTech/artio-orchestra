import os

from artio_orchestra_core import legacyenv


def test_raaga_variable_is_copied(monkeypatch):
    monkeypatch.setenv("RAAGA_LEGACY_PROBE", "old")
    monkeypatch.delenv("ARTIO_ORCHESTRA_LEGACY_PROBE", raising=False)
    legacyenv.copy_legacy_env()
    assert os.environ["ARTIO_ORCHESTRA_LEGACY_PROBE"] == "old"
    monkeypatch.delenv("ARTIO_ORCHESTRA_LEGACY_PROBE")


def test_new_variable_wins(monkeypatch):
    monkeypatch.setenv("RAAGA_LEGACY_PROBE", "old")
    monkeypatch.setenv("ARTIO_ORCHESTRA_LEGACY_PROBE", "new")
    legacyenv.copy_legacy_env()
    assert os.environ["ARTIO_ORCHESTRA_LEGACY_PROBE"] == "new"
