import json
import os
import re
import sys
from typing import Dict, List, Mapping, Sequence
from urllib.parse import urlsplit


_KUBERNETES_NAME = re.compile(r"^[a-z0-9](?:[-a-z0-9.]*[a-z0-9])?$")
_SUPPORTED_SCHEMES = {"abfss", "gs", "http", "https", "local", "s3a"}
_PROTECTED_CONF = {
    "spark.app.name",
    "spark.kubernetes.authenticate.driver.serviceAccountName",
    "spark.kubernetes.container.image",
    "spark.kubernetes.namespace",
    "spark.master",
    "spark.submit.deployMode",
}
_PROTECTED_PREFIXES = (
    "spark.kubernetes.driverEnv.ARTIO_ORCHESTRA_",
    "spark.executorEnv.ARTIO_ORCHESTRA_",
)
_CREDENTIAL_KEY_PARTS = (
    "access.key",
    "account.key",
    "client.secret",
    "password",
    "secret.key",
    "session.token",
)


class ConfigurationError(ValueError):
    pass


def build_command(environment: Mapping[str, str], arguments: Sequence[str]) -> List[str]:
    application = environment.get("ARTIO_ORCHESTRA_SPARK_APPLICATION", "")
    image = environment.get("ARTIO_ORCHESTRA_SPARK_IMAGE", "")
    if not application:
        raise ConfigurationError("ARTIO_ORCHESTRA_SPARK_APPLICATION is required")
    if not image.strip() or any(character.isspace() for character in image):
        raise ConfigurationError("ARTIO_ORCHESTRA_SPARK_IMAGE is required and must not contain whitespace")
    application_type = _validate_application(application)

    master = environment.get(
        "ARTIO_ORCHESTRA_SPARK_MASTER", "k8s://https://kubernetes.default.svc"
    )
    if not master.startswith("k8s://"):
        raise ConfigurationError("ARTIO_ORCHESTRA_SPARK_MASTER must use k8s://")
    namespace = environment.get("ARTIO_ORCHESTRA_SPARK_NAMESPACE", "default")
    service_account = environment.get(
        "ARTIO_ORCHESTRA_SPARK_SERVICE_ACCOUNT", "artio-orchestra-runtime"
    )
    name = environment.get("ARTIO_ORCHESTRA_SPARK_NAME", "artio-orchestra-spark-job")
    for variable, value in (
        ("ARTIO_ORCHESTRA_SPARK_NAMESPACE", namespace),
        ("ARTIO_ORCHESTRA_SPARK_SERVICE_ACCOUNT", service_account),
        ("ARTIO_ORCHESTRA_SPARK_NAME", name),
    ):
        if len(value) > 253 or not _KUBERNETES_NAME.fullmatch(value):
            raise ConfigurationError("{} must be a Kubernetes name".format(variable))

    configuration = _configuration(environment.get("ARTIO_ORCHESTRA_SPARK_CONF_JSON", "{}"))
    configuration.update(
        {
            "spark.kubernetes.authenticate.driver.serviceAccountName": service_account,
            "spark.kubernetes.container.image": image,
            "spark.kubernetes.namespace": namespace,
        }
    )
    for variable in ("ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64", "ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF"):
        value = environment.get(variable)
        if value:
            configuration["spark.kubernetes.driverEnv.{}".format(variable)] = value
            configuration["spark.executorEnv.{}".format(variable)] = value

    command = [
        "--master",
        master,
        "--deploy-mode",
        "cluster",
        "--name",
        name,
    ]
    for key in sorted(configuration):
        command.extend(("--conf", "{}={}".format(key, configuration[key])))
    if application_type == "jar":
        main_class = environment.get("ARTIO_ORCHESTRA_SPARK_MAIN_CLASS", "")
        if not main_class.strip():
            raise ConfigurationError("ARTIO_ORCHESTRA_SPARK_MAIN_CLASS is required for JAR applications")
        command.extend(("--class", main_class))
    command.append(application)
    command.extend(arguments)
    return command


def _validate_application(application: str) -> str:
    parsed = urlsplit(application)
    scheme = parsed.scheme.lower()
    if scheme not in _SUPPORTED_SCHEMES:
        raise ConfigurationError("unsupported ARTIO_ORCHESTRA_SPARK_APPLICATION scheme")
    if parsed.fragment:
        raise ConfigurationError("ARTIO_ORCHESTRA_SPARK_APPLICATION must not contain a fragment")
    if scheme != "abfss" and (parsed.username or parsed.password):
        raise ConfigurationError("ARTIO_ORCHESTRA_SPARK_APPLICATION must not contain credentials or a fragment")
    if scheme == "local":
        if parsed.netloc or not parsed.path.startswith("/"):
            raise ConfigurationError("local Spark applications must use local:///absolute/path")
    elif not parsed.netloc:
        raise ConfigurationError("remote Spark application must include a host or bucket")
    path = parsed.path.lower()
    if path.endswith(".py"):
        return "python"
    if path.endswith(".jar"):
        return "jar"
    raise ConfigurationError("Spark application must be a .py or .jar resource")


def _configuration(raw: str) -> Dict[str, str]:
    try:
        loaded = json.loads(raw)
    except json.JSONDecodeError as error:
        raise ConfigurationError("ARTIO_ORCHESTRA_SPARK_CONF_JSON must be valid JSON") from error
    if not isinstance(loaded, dict):
        raise ConfigurationError("ARTIO_ORCHESTRA_SPARK_CONF_JSON must be a JSON object")
    configuration: Dict[str, str] = {}
    for key, value in loaded.items():
        if not isinstance(key, str) or not key.startswith("spark."):
            raise ConfigurationError("Spark configuration keys must start with spark.")
        if key in _PROTECTED_CONF or key.startswith(_PROTECTED_PREFIXES):
            raise ConfigurationError("Spark configuration attempts to override {}".format(key))
        normalized_key = key.lower().replace("_", ".").replace("-", ".")
        if any(part in normalized_key for part in _CREDENTIAL_KEY_PARTS):
            raise ConfigurationError(
                "Spark configuration must use workload identity, not {}".format(key)
            )
        if not isinstance(value, (str, int, float, bool)):
            raise ConfigurationError("Spark configuration values must be scalar")
        configuration[key] = str(value).lower() if isinstance(value, bool) else str(value)
    return configuration


def main(arguments: Sequence[str]) -> int:
    try:
        command = build_command(os.environ, arguments)
    except ConfigurationError as error:
        print(str(error), file=sys.stderr)
        return 64
    binary = os.environ.get("ARTIO_ORCHESTRA_SPARK_SUBMIT_BIN", "/opt/spark/bin/spark-submit")
    os.execv(binary, [binary, *command])
    return 70


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))