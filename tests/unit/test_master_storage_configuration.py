import pytest

from artio_orchestra_master.storage import MasterStorageConfiguration


def test_configuration_reads_the_postgres_dsn() -> None:
    configuration = MasterStorageConfiguration.from_environment(
        {"ARTIO_ORCHESTRA_POSTGRES_DSN": "postgresql://database/artio-orchestra"}
    )

    assert configuration.postgres_dsn == "postgresql://database/artio-orchestra"


def test_configuration_still_reads_the_registry_dsn_name() -> None:
    configuration = MasterStorageConfiguration.from_environment(
        {
            "ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND": "postgres",
            "ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN": "postgresql://database/artio-orchestra",
        }
    )

    assert configuration.postgres_dsn == "postgresql://database/artio-orchestra"


def test_configuration_requires_a_dsn() -> None:
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_POSTGRES_DSN is required"):
        MasterStorageConfiguration.from_environment({})
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_POSTGRES_DSN is required"):
        MasterStorageConfiguration("  ")


def test_configuration_refuses_two_different_dsns() -> None:
    with pytest.raises(ValueError, match="different databases"):
        MasterStorageConfiguration.from_environment(
            {
                "ARTIO_ORCHESTRA_POSTGRES_DSN": "postgresql://one/artio-orchestra",
                "ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN": "postgresql://two/artio-orchestra",
            }
        )


@pytest.mark.parametrize("backend", ["sqlite", "split"])
def test_sqlite_backends_are_refused(backend: str) -> None:
    with pytest.raises(ValueError, match="no longer supported"):
        MasterStorageConfiguration.from_environment(
            {
                "ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND": backend,
                "ARTIO_ORCHESTRA_POSTGRES_DSN": "postgresql://database/artio-orchestra",
            }
        )


@pytest.mark.parametrize(
    "variable",
    [
        "ARTIO_ORCHESTRA_STATE_DATABASE",
        "ARTIO_ORCHESTRA_REGISTRY_DATABASE",
        "ARTIO_ORCHESTRA_TREND_DATABASE",
    ],
)
def test_sqlite_file_settings_are_refused(variable: str) -> None:
    with pytest.raises(ValueError, match=variable):
        MasterStorageConfiguration.from_environment(
            {
                variable: "/var/lib/artio-orchestra/master.db",
                "ARTIO_ORCHESTRA_POSTGRES_DSN": "postgresql://database/artio-orchestra",
            }
        )
