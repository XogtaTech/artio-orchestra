from pathlib import Path

import pytest

from raaga_secrets import MountedSecretStore, SecretReference


def write_secret(root: Path, name: str, key: str, value: bytes) -> None:
    directory = root / name
    directory.mkdir(parents=True, exist_ok=True)
    (directory / key).write_bytes(value)


def test_store_reads_text_json_and_bytes_without_exposing_repr(tmp_path: Path) -> None:
    write_secret(tmp_path, "raaga-db", "connection", b"postgresql://db")
    write_secret(tmp_path, "raaga-webhooks", "webhooks.json", b'{"ops":"https://hook"}')
    store = MountedSecretStore(tmp_path)

    connection = store.get("secret://raaga-db/connection")
    webhooks = store.get(SecretReference("raaga-webhooks", "webhooks.json"))

    assert connection.reveal_bytes() == b"postgresql://db"
    assert connection.reveal_text() == "postgresql://db"
    assert webhooks.reveal_json() == {"ops": "https://hook"}
    assert str(connection) == "[REDACTED]"
    assert repr(connection) == "<SecretValue redacted>"


def test_store_observes_projected_volume_rotation(tmp_path: Path) -> None:
    write_secret(tmp_path, "raaga-db", "connection", b"first")
    store = MountedSecretStore(tmp_path)

    assert store.get("secret://raaga-db/connection").reveal_text() == "first"

    write_secret(tmp_path, "raaga-db", "connection", b"rotated")
    assert store.get("secret://raaga-db/connection").reveal_text() == "rotated"


@pytest.mark.parametrize(
    "uri",
    [
        "https://raaga-db/connection",
        "secret://raaga-db",
        "secret://Bad_Name/connection",
        "secret://raaga-db/../connection",
        "secret://raaga-db/not allowed",
        "secret://user:password@raaga-db/connection",
        "secret://raaga-db/connection?version=1",
    ],
)
def test_reference_rejects_malformed_or_credential_bearing_uris(uri: str) -> None:
    with pytest.raises(ValueError):
        SecretReference.parse(uri)


def test_store_rejects_symlink_escape(tmp_path: Path) -> None:
    outside = tmp_path.parent / "outside-secret"
    outside.write_bytes(b"must-not-read")
    directory = tmp_path / "raaga-db"
    directory.mkdir()
    (directory / "connection").symlink_to(outside)
    store = MountedSecretStore(tmp_path)

    with pytest.raises(ValueError, match="outside mount root"):
        store.get("secret://raaga-db/connection")


def test_reference_round_trips_uniform_name_and_key() -> None:
    reference = SecretReference.parse(
        "secret://raaga-notification-webhooks/webhooks.json"
    )

    assert reference.name == "raaga-notification-webhooks"
    assert reference.key == "webhooks.json"
    assert reference.uri == "secret://raaga-notification-webhooks/webhooks.json"