from pathlib import Path

import pytest

from artio_orchestra_master.storage import MasterStorageConfiguration


def test_postgres_configuration_selects_registry_and_process_stores() -> None:
    configuration = MasterStorageConfiguration.from_environment(
        {
            "ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND": "postgres",
            "ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN": "postgresql://database/artio-orchestra",
        },
        Path("master.db"),
    )

    assert configuration.backend == "postgres"
    assert configuration.uses_postgres_registry
    assert configuration.uses_postgres_stores


@pytest.mark.parametrize("backend", ["split", "postgres"])
def test_postgres_backends_require_a_dsn(backend: str) -> None:
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN"):
        MasterStorageConfiguration.from_environment(
            {"ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND": backend}, Path("master.db")
        )


def test_direct_configuration_enforces_backend_invariants() -> None:
    with pytest.raises(ValueError, match="backend"):
        MasterStorageConfiguration("unknown", Path("master.db"))
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN"):
        MasterStorageConfiguration("postgres", Path("master.db"))