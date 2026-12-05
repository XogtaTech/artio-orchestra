"""Construction of managed-service clients from deployment configuration.

The provider SDKs stay optional: an alias is only resolvable when its SDK is
installed, so a workspace can run a mixed fleet (local + whichever managed
runtimes it actually uses) without dragging nine cloud packages into every
image.
"""

from typing import Any, Dict, Iterable, Mapping, Optional

from artio_orchestra_core import RuntimeType

from artio_orchestra_agent.managed_aws_clients import GlueManagedClient, LambdaManagedClient
from artio_orchestra_agent.postgres_managed_results import PostgresManagedResultStore
from artio_orchestra_agent.managed_spark_clients import EmrManagedClient

ALIASES = (
    "databricks",
    "lambda",
    "emr",
    "dataproc",
    "glue",
    "azure_synapse",
)


def _import_boto3():
    try:
        import boto3
    except ImportError as error:
        raise RuntimeError(
            "AWS managed runtimes require the AWS SDK: pip install 'artio-orchestra[aws]'"
        ) from error
    return boto3


def build_managed_clients(
    aliases: Iterable[str],
    result_store: Optional[PostgresManagedResultStore] = None,
    aws_client_factory: Optional[Any] = None,
    prebuilt: Optional[Mapping[str, Any]] = None,
) -> Mapping[RuntimeType, Any]:
    """Build managed clients for the requested runtime aliases.

    ``aws_client_factory`` accepts anything exposing ``client(name)``; tests
    inject fakes there and production passes ``boto3``. Databricks, Dataproc,
    and Azure Synapse need provider-specific session/project configuration,
    so they must be supplied prebuilt through ``prebuilt[alias]``.
    """
    prebuilt = dict(prebuilt or {})
    clients: Dict[RuntimeType, Any] = {}
    unknown = []
    for alias in aliases:
        normalized = alias.strip().lower()
        if normalized == "lambda":
            factory = aws_client_factory or _import_boto3()
            clients[RuntimeType.LAMBDA] = LambdaManagedClient(
                factory.client("lambda"), result_store=result_store
            )
        elif normalized == "glue":
            factory = aws_client_factory or _import_boto3()
            clients[RuntimeType.GLUE] = GlueManagedClient(factory.client("glue"))
        elif normalized == "emr":
            factory = aws_client_factory or _import_boto3()
            clients[RuntimeType.EMR] = EmrManagedClient(factory.client("emr"))
        elif normalized == "databricks":
            if normalized not in prebuilt:
                raise ValueError(
                    "databricks managed runs require a prebuilt "
                    "DatabricksManagedClient passed through prebuilt['databricks']"
                )
            clients[RuntimeType.DATABRICKS] = prebuilt[normalized]
        elif normalized == "dataproc":
            if normalized not in prebuilt:
                raise ValueError(
                    "dataproc managed runs require a prebuilt "
                    "DataprocManagedClient passed through prebuilt['dataproc']"
                )
            clients[RuntimeType.DATAPROC] = prebuilt[normalized]
        elif normalized == "azure_synapse":
            if normalized not in prebuilt:
                raise ValueError(
                    "azure_synapse managed runs require a prebuilt "
                    "AzureSynapseManagedClient passed through prebuilt['azure_synapse']"
                )
            clients[RuntimeType.AZURE_SYNAPSE] = prebuilt[normalized]
        else:
            unknown.append(alias)
    if unknown:
        raise ValueError(
            "unknown managed runtime aliases: {}".format(", ".join(sorted(unknown)))
        )
    return clients
