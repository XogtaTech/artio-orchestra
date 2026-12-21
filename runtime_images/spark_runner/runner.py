"""Artio Orchestra Spark runner: a cluster-mode launcher for Spark on Kubernetes.

The runner validates the job's settings and builds the spark-submit command.
spark-submit then runs in a pod of the job's own Spark image
(ARTIO_ORCHESTRA_SPARK_IMAGE, the image the driver and executors run), so the
Spark that submits is the Spark that runs the job, and this image carries no
JVM or Spark. The runner creates that pod through the Kubernetes API with its
own service account (TLS verified against the cluster CA), streams its log,
waits for the driver to finish, exits with its exit status, and deletes it.

The run's vault token and cloud credentials (the files the Agent names in the
runner's environment) reach the driver and executors through a Secret the
runner creates for the run, keeps in step with the files, and deletes when the
run ends.
"""

import base64
import json
import os
import re
import signal
import ssl
import sys
import threading
import time
import urllib.error
import uuid
import urllib.request
from typing import Any, Dict, List, Mapping, Optional, Sequence, TextIO
from urllib.parse import quote, urlsplit


_KUBERNETES_NAME = re.compile(r"^[a-z0-9](?:[-a-z0-9.]*[a-z0-9])?$")
_SUPPORTED_SCHEMES = {"abfss", "gs", "http", "https", "local", "s3a"}
_PROTECTED_CONF = {
    "spark.app.name",
    "spark.kubernetes.authenticate.driver.serviceAccountName",
    "spark.kubernetes.container.image",
    "spark.kubernetes.driver.label.artio-orchestra-submission",
    "spark.kubernetes.namespace",
    "spark.master",
    "spark.submit.deployMode",
}
_PROTECTED_PREFIXES = (
    "spark.kubernetes.driverEnv.ARTIO_ORCHESTRA_",
    "spark.executorEnv.ARTIO_ORCHESTRA_",
)

# The run's credentials, as the Agent hands them to a job: files (a path in
# the variable) and plain values. Each that is set reaches the driver and the
# executors under the same variable; a file's variable then names the copy
# mounted from the run's Secret.
_CREDENTIAL_FILE_VARIABLES = (
    "ARTIO_REVEAL_TOKEN_FILE",
    "ARTIO_ORCHESTRA_VAULT_CREDENTIALS_FILE",
    "ARTIO_ORCHESTRA_CLOUD_CREDENTIALS_FILE",
    "ARTIO_ORCHESTRA_GCP_ACCESS_TOKEN_FILE",
    "ARTIO_ORCHESTRA_AZURE_ACCESS_TOKEN_FILE",
    "CLOUDSDK_AUTH_ACCESS_TOKEN_FILE",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AWS_CONFIG_FILE",
)
_CREDENTIAL_VALUE_VARIABLES = (
    "ARTIO_ORCHESTRA_WORKLOAD_TOKEN_EXPIRES_AT",
    "ARTIO_ORCHESTRA_CLOUD_PROVIDER",
    "ARTIO_ORCHESTRA_CLOUD_CREDENTIALS_EXPIRES_AT",
    "AWS_PROFILE",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
)
CREDENTIAL_MOUNT = "/var/run/secrets/artio-orchestra/run"
_PROTECTED_CONF |= {
    "{}{}".format(prefix, variable)
    for prefix in ("spark.kubernetes.driverEnv.", "spark.executorEnv.")
    for variable in _CREDENTIAL_FILE_VARIABLES + _CREDENTIAL_VALUE_VARIABLES
}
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


_SUBMISSION_LABEL = "artio-orchestra-submission"


class RunCredentials:
    """The run's token and credential files, carried to the driver and the
    executors in a Secret mounted at CREDENTIAL_MOUNT, and its plain
    credential values, carried as environment."""

    def __init__(self, files: Mapping[str, str], values: Mapping[str, str], secret_name: str) -> None:
        self.files = dict(files)
        self.values = dict(values)
        self.secret_name = secret_name

    @classmethod
    def from_environment(cls, environment: Mapping[str, str], secret_name: str) -> Optional["RunCredentials"]:
        files = {name: environment[name] for name in _CREDENTIAL_FILE_VARIABLES if environment.get(name, "").strip()}
        values = {name: environment[name] for name in _CREDENTIAL_VALUE_VARIABLES if environment.get(name, "").strip()}
        if not files and not values:
            return None
        return cls(files, values, secret_name)

    @staticmethod
    def key(variable: str) -> str:
        return variable.lower().replace("_", "-")

    def configuration(self) -> Dict[str, str]:
        configuration: Dict[str, str] = {}
        if self.files:
            configuration["spark.kubernetes.driver.secrets.{}".format(self.secret_name)] = CREDENTIAL_MOUNT
            configuration["spark.kubernetes.executor.secrets.{}".format(self.secret_name)] = CREDENTIAL_MOUNT
        environment = {name: "{}/{}".format(CREDENTIAL_MOUNT, self.key(name)) for name in self.files}
        environment.update(self.values)
        for name, value in environment.items():
            configuration["spark.kubernetes.driverEnv.{}".format(name)] = value
            configuration["spark.executorEnv.{}".format(name)] = value
        return configuration

    def secret(self, submission_id: str) -> Dict[str, Any]:
        """The Secret holding the files as they are now."""
        data = {}
        for name, path in self.files.items():
            try:
                with open(path, "rb") as handle:
                    data[self.key(name)] = base64.b64encode(handle.read()).decode("ascii")
            except OSError as error:
                raise ConfigurationError("{} names a file that cannot be read: {}".format(name, error)) from error
        return {
            "apiVersion": "v1",
            "kind": "Secret",
            "type": "Opaque",
            "metadata": {
                "name": self.secret_name,
                "labels": {
                    "app.kubernetes.io/managed-by": "artio-orchestra",
                    "app.kubernetes.io/component": "spark-run-credentials",
                    _SUBMISSION_LABEL: submission_id,
                },
            },
            "data": data,
        }


def credentials_secret_name(environment: Mapping[str, str], submission_id: str) -> str:
    name = environment.get("ARTIO_ORCHESTRA_SPARK_NAME", "artio-orchestra-spark-job")
    return "{}-{}-credentials".format(name[:200].rstrip("-."), submission_id[:12])


def build_command(
    environment: Mapping[str, str],
    arguments: Sequence[str],
    submission_id: Optional[str] = None,
    credentials: Optional[RunCredentials] = None,
) -> List[str]:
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
    if submission_id is not None:
        # Labels the driver pod so the runner can read the driver's exit status:
        # spark-submit exits 0 when the application fails.
        configuration["spark.kubernetes.driver.label.{}".format(_SUBMISSION_LABEL)] = submission_id
    for variable in ("ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64", "ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF"):
        value = environment.get(variable)
        if value:
            configuration["spark.kubernetes.driverEnv.{}".format(variable)] = value
            configuration["spark.executorEnv.{}".format(variable)] = value
    if credentials is not None:
        configuration.update(credentials.configuration())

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


_SERVICE_ACCOUNT_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"
_DEFAULT_SUBMIT_BIN = "/opt/spark/bin/spark-submit"
_POLL_SECONDS = 2.0
# A submitter pod that cannot start never will without a change to the job.
_FATAL_WAITING_REASONS = {
    "CreateContainerConfigError",
    "CreateContainerError",
    "ErrImageNeverPull",
    "ErrImagePull",
    "ImagePullBackOff",
    "InvalidImageName",
}


class KubernetesError(RuntimeError):
    pass


def submitter_pod(environment: Mapping[str, str], command: Sequence[str]) -> Dict[str, Any]:
    """The pod that runs spark-submit in the job's own Spark image."""
    name = environment.get("ARTIO_ORCHESTRA_SPARK_NAME", "artio-orchestra-spark-job")
    binary = environment.get("ARTIO_ORCHESTRA_SPARK_SUBMIT_BIN", _DEFAULT_SUBMIT_BIN)
    if not binary.startswith("/"):
        raise ConfigurationError("ARTIO_ORCHESTRA_SPARK_SUBMIT_BIN must be an absolute path")
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            # Kubernetes appends five characters; the name stays within 63.
            "generateName": "{}-submit-".format(name[:44].rstrip("-.")),
            "labels": {
                "app.kubernetes.io/managed-by": "artio-orchestra",
                "app.kubernetes.io/component": "spark-submit",
            },
        },
        "spec": {
            "restartPolicy": "Never",
            "serviceAccountName": environment.get(
                "ARTIO_ORCHESTRA_SPARK_SERVICE_ACCOUNT", "artio-orchestra-runtime"
            ),
            "containers": [
                {
                    "name": "spark-submit",
                    "image": environment["ARTIO_ORCHESTRA_SPARK_IMAGE"],
                    "command": [binary],
                    "args": list(command),
                    "securityContext": {
                        "allowPrivilegeEscalation": False,
                        "capabilities": {"drop": ["ALL"]},
                    },
                }
            ],
        },
    }


class Kubernetes:
    """The few Kubernetes API calls the runner makes, over verified TLS.

    Always direct, whatever HTTPS_PROXY says: the in-cluster API server is
    reachable only from inside the cluster, and the requests carry the pod's
    service-account token, which must never reach a proxy.
    """

    def __init__(self, base_url: str, token: str, context: ssl.SSLContext) -> None:
        self._base_url = base_url.rstrip("/")
        self._token = token
        self._context = context
        self._opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            urllib.request.HTTPSHandler(context=context),
        )

    @classmethod
    def in_cluster(cls, environment: Mapping[str, str]) -> "Kubernetes":
        host = environment.get("KUBERNETES_SERVICE_HOST")
        port = environment.get("KUBERNETES_SERVICE_PORT", "443")
        if not host:
            raise KubernetesError("the Spark runner must run in a Kubernetes pod (KUBERNETES_SERVICE_HOST is unset)")
        if ":" in host:
            host = "[{}]".format(host)
        try:
            with open(os.path.join(_SERVICE_ACCOUNT_DIR, "token"), encoding="utf-8") as handle:
                token = handle.read().strip()
            context = ssl.create_default_context(cafile=os.path.join(_SERVICE_ACCOUNT_DIR, "ca.crt"))
        except OSError as error:
            raise KubernetesError("the pod's service account token or CA is unavailable: {}".format(error)) from error
        return cls("https://{}:{}".format(host, port), token, context)

    def _request(self, method: str, path: str, body: Optional[Dict[str, Any]] = None, timeout: Optional[float] = 30):
        request = urllib.request.Request(
            self._base_url + path,
            data=None if body is None else json.dumps(body).encode("utf-8"),
            method=method,
            headers={"Authorization": "Bearer " + self._token, "Content-Type": "application/json"},
        )
        try:
            # The URL is the in-cluster API server (https, from KUBERNETES_SERVICE_HOST)
            # plus fixed API paths; TLS is verified against the cluster CA; no proxy.
            return self._opener.open(request, timeout=timeout)  # nosec B310 # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected -- in-cluster API URL, CA-verified TLS, direct
        except urllib.error.HTTPError as error:
            detail = error.read(2048).decode("utf-8", "replace")
            raise KubernetesError("{} {} failed: HTTP {} {}".format(method, path.split("?")[0], error.code, detail)) from error
        except (urllib.error.URLError, OSError) as error:
            raise KubernetesError("{} {} failed: {}".format(method, path.split("?")[0], error)) from error

    @staticmethod
    def _pods(namespace: str) -> str:
        return "/api/v1/namespaces/{}/pods".format(quote(namespace, safe=""))

    def create_pod(self, namespace: str, pod: Dict[str, Any]) -> str:
        with self._request("POST", self._pods(namespace), pod) as response:
            return json.load(response)["metadata"]["name"]

    def get_pod(self, namespace: str, name: str) -> Dict[str, Any]:
        with self._request("GET", "{}/{}".format(self._pods(namespace), quote(name, safe=""))) as response:
            return json.load(response)

    def stream_log(self, namespace: str, name: str, output: TextIO) -> None:
        path = "{}/{}/log?follow=true".format(self._pods(namespace), quote(name, safe=""))
        with self._request("GET", path, timeout=None) as response:
            for line in response:
                output.write(line.decode("utf-8", "replace"))
                output.flush()

    def list_pods(self, namespace: str, label_selector: str) -> List[Dict[str, Any]]:
        path = "{}?labelSelector={}".format(self._pods(namespace), quote(label_selector, safe=""))
        with self._request("GET", path) as response:
            return json.load(response).get("items", [])

    def delete_pod(self, namespace: str, name: str) -> None:
        with self._request("DELETE", "{}/{}".format(self._pods(namespace), quote(name, safe=""))):
            pass

    @staticmethod
    def _secrets(namespace: str) -> str:
        return "/api/v1/namespaces/{}/secrets".format(quote(namespace, safe=""))

    def create_secret(self, namespace: str, secret: Dict[str, Any]) -> None:
        with self._request("POST", self._secrets(namespace), secret):
            pass

    def replace_secret(self, namespace: str, secret: Dict[str, Any]) -> None:
        name = quote(secret["metadata"]["name"], safe="")
        with self._request("PUT", "{}/{}".format(self._secrets(namespace), name), secret):
            pass

    def delete_secret(self, namespace: str, name: str) -> None:
        with self._request("DELETE", "{}/{}".format(self._secrets(namespace), quote(name, safe=""))):
            pass


def _container_state(pod: Mapping[str, Any]) -> Mapping[str, Any]:
    statuses = pod.get("status", {}).get("containerStatuses") or [{}]
    return statuses[0].get("state") or {}


def _wait_until_started(client: Kubernetes, namespace: str, name: str, sleep=time.sleep) -> None:
    while True:
        pod = client.get_pod(namespace, name)
        if pod.get("status", {}).get("phase") != "Pending":
            return
        waiting = _container_state(pod).get("waiting") or {}
        if waiting.get("reason") in _FATAL_WAITING_REASONS:
            raise KubernetesError(
                "spark-submit pod {} cannot start: {} {}".format(name, waiting["reason"], waiting.get("message", ""))
            )
        sleep(_POLL_SECONDS)


def _wait_for_exit(client: Kubernetes, namespace: str, name: str, sleep=time.sleep) -> int:
    while True:
        pod = client.get_pod(namespace, name)
        terminated = _container_state(pod).get("terminated")
        if terminated is not None:
            return int(terminated.get("exitCode", 70))
        if pod.get("status", {}).get("phase") == "Failed":
            return 70
        sleep(_POLL_SECONDS)


def _driver_exit_code(client: Kubernetes, namespace: str, submission_id: str) -> Optional[int]:
    """The driver's exit status, or None while it runs."""
    drivers = client.list_pods(namespace, "{}={},spark-role=driver".format(_SUBMISSION_LABEL, submission_id))
    if not drivers:
        raise KubernetesError("spark-submit finished but no driver pod is labelled {}={}".format(_SUBMISSION_LABEL, submission_id))
    driver = drivers[0]
    statuses = driver.get("status", {}).get("containerStatuses") or []
    for status in statuses:
        if status.get("name") == "spark-kubernetes-driver" or len(statuses) == 1:
            terminated = (status.get("state") or {}).get("terminated")
            if terminated is not None:
                return int(terminated.get("exitCode", 70))
    phase = driver.get("status", {}).get("phase")
    if phase == "Succeeded":
        return 0
    if phase == "Failed":
        return 70
    return None


def _wait_for_driver(client: Kubernetes, namespace: str, submission_id: str, sleep=time.sleep) -> int:
    """The driver's exit status, once it has one.

    spark-submit can return while the driver runs
    (spark.kubernetes.submission.waitAppCompletion=false); the run is not
    over, nor a success, until the driver has finished."""
    announced = False
    while True:
        status = _driver_exit_code(client, namespace, submission_id)
        if status is not None:
            return status
        if not announced:
            print("spark-submit returned while the Spark driver runs; waiting for the driver to finish",
                  file=sys.stderr, flush=True)
            announced = True
        sleep(_POLL_SECONDS)


class _CredentialRefresher:
    """Keeps the run's Secret in step with the credential files, which the
    Agent rewrites when it renews them."""

    def __init__(self, client: Kubernetes, namespace: str, credentials: RunCredentials,
                 submission_id: str, secret: Dict[str, Any], interval: float) -> None:
        self._client = client
        self._namespace = namespace
        self._credentials = credentials
        self._submission_id = submission_id
        self._last = secret
        self._interval = interval
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._run, name="credential-refresher", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stopped.set()
        self._thread.join(timeout=5)

    def refresh(self) -> bool:
        secret = self._credentials.secret(self._submission_id)
        if secret["data"] == self._last["data"]:
            return False
        self._client.replace_secret(self._namespace, secret)
        self._last = secret
        return True

    def _run(self) -> None:
        while not self._stopped.wait(self._interval):
            try:
                if self.refresh():
                    print("the run's credentials changed; Secret {} updated".format(
                        self._credentials.secret_name), file=sys.stderr, flush=True)
            except (ConfigurationError, KubernetesError) as error:
                print("could not update the run's credentials: {}".format(error), file=sys.stderr, flush=True)


def _delete_drivers(client: Kubernetes, namespace: str, submission_id: str) -> None:
    try:
        for driver in client.list_pods(namespace, "{}={}".format(_SUBMISSION_LABEL, submission_id)):
            client.delete_pod(namespace, driver["metadata"]["name"])
    except KubernetesError as error:
        print("could not delete the Spark driver: {}".format(error), file=sys.stderr)


CREDENTIAL_REFRESH_SECONDS = 30.0


def run_submitter(
    client: Kubernetes,
    namespace: str,
    pod: Dict[str, Any],
    submission_id: Optional[str] = None,
    output: TextIO = sys.stdout,
    sleep=time.sleep,
    credentials: Optional[RunCredentials] = None,
    refresh_seconds: float = CREDENTIAL_REFRESH_SECONDS,
) -> int:
    refresher = None
    if credentials is not None and credentials.files:
        secret = credentials.secret(submission_id or "")
        client.create_secret(namespace, secret)
        print("run credentials Secret {}/{} created".format(namespace, credentials.secret_name),
              file=sys.stderr, flush=True)
        refresher = _CredentialRefresher(client, namespace, credentials, submission_id or "", secret, refresh_seconds)
        refresher.start()
    try:
        return _submit(client, namespace, pod, submission_id, output, sleep)
    finally:
        if refresher is not None:
            refresher.stop()
            try:
                client.delete_secret(namespace, credentials.secret_name)
            except KubernetesError as error:
                print("could not delete the run's credentials Secret {}: {}".format(
                    credentials.secret_name, error), file=sys.stderr)


def _submit(
    client: Kubernetes,
    namespace: str,
    pod: Dict[str, Any],
    submission_id: Optional[str],
    output: TextIO,
    sleep,
) -> int:
    name = client.create_pod(namespace, pod)
    print("spark-submit pod {}/{} created".format(namespace, name), file=sys.stderr, flush=True)
    try:
        _wait_until_started(client, namespace, name, sleep)
        client.stream_log(namespace, name, output)
        status = _wait_for_exit(client, namespace, name, sleep)
        if status != 0 or submission_id is None:
            return status
        driver = _wait_for_driver(client, namespace, submission_id, sleep)
        if driver:
            print("the Spark driver exited with status {}".format(driver), file=sys.stderr)
            return driver
        return 0
    except SystemExit:
        # The run was cancelled: stop the application too. Executors are
        # owned by the driver pod and go with it.
        if submission_id is not None:
            _delete_drivers(client, namespace, submission_id)
        raise
    finally:
        try:
            client.delete_pod(namespace, name)
        except KubernetesError as error:
            print("could not delete spark-submit pod {}: {}".format(name, error), file=sys.stderr)


def _terminate(signum, frame):
    # Turn SIGTERM (a cancelled or timed-out run) into an exception so the
    # submitter pod is deleted on the way out.
    raise SystemExit(128 + signum)


def main(arguments: Sequence[str], environment: Mapping[str, str] = os.environ) -> int:
    submission_id = uuid.uuid4().hex
    credentials = RunCredentials.from_environment(environment, credentials_secret_name(environment, submission_id))
    try:
        command = build_command(environment, arguments, submission_id, credentials)
        pod = submitter_pod(environment, command)
        if credentials is not None:
            credentials.secret(submission_id)  # every file readable before anything is created
    except ConfigurationError as error:
        print(str(error), file=sys.stderr)
        return 64
    namespace = environment.get("ARTIO_ORCHESTRA_SPARK_NAMESPACE", "default")
    signal.signal(signal.SIGTERM, _terminate)
    try:
        return run_submitter(
            Kubernetes.in_cluster(environment), namespace, pod, submission_id, credentials=credentials
        )
    except (KubernetesError, ConfigurationError) as error:
        print(str(error), file=sys.stderr)
        return 70


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
