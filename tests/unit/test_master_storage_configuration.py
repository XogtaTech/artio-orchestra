import pytest

from artio_orchestra_master.storage import MasterStorageConfiguration


def test_configuration_reads_the_postgres_dsn() -> None:
    configuration = MasterStorageConfiguration.from_environment(
        {"ARTIO_ORCHESTRA_POSTGRES_DSN": "postgresql://database/artio-orchestra"}
    )

    assert configuration.postgres_dsn == "postgresql://database/artio-orchestra"


def test_configuration_requires_a_dsn() -> None:
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_POSTGRES_DSN is required"):
        MasterStorageConfiguration.from_environment({})
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_POSTGRES_DSN is required"):
        MasterStorageConfiguration("  ")
