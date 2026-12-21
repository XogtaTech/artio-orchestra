import base64
import contextlib
import importlib.util
import io
import json
import re
import threading
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import ModuleType
from typing import Any, Dict, List, Optional

import pytest


REPOSITORY_ROOT = Path(__file__).parents[2]
RUNNER_ROOT = REPOSITORY_ROOT / "runtime_images/spark_runner"


def load_runner() -> ModuleType:
    spec = importlib.util.spec_from_file_location("artio_spark_runner", RUNNER_ROOT / "runner.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@dataclass
class Completed:
    returncode: int
    stdout: str
    stderr: str


def run_entrypoint(
    tmp_path: Path,
    application: str,
    *arguments: str,
    **extra_environment: str,
) -> Completed:
    """Run main() with the Kubernetes side replaced: print the pod's spark-submit arguments."""
    runner = load_runner()
    environment = {
        "ARTIO_ORCHESTRA_SPARK_APPLICATION": application,
        "ARTIO_ORCHESTRA_SPARK_IMAGE": "registry.example/spark-ledger:latest",
        "ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF": "irsa:finance-spark",
        "ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64": "eyJkYXRlIjoiMjAyNi0wNy0yOSJ9",
        "KUBERNETES_SERVICE_HOST": "10.0.0.1",
        **extra_environment,
    }

    def fake_run(client, namespace, pod, submission_id=None, output=None, sleep=None, credentials=None):
        for argument in pod["spec"]["containers"][0]["args"]:
            print(argument)
        return 0

    runner.Kubernetes.in_cluster = classmethod(lambda cls, environment: None)
    runner.run_submitter = fake_run
    stdout, stderr = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        code = runner.main(list(arguments), environment)
    return Completed(code, stdout.getvalue(), stderr.getvalue())


def test_python_application_builds_protected_cluster_command(tmp_path: Path) -> None:
    completed = run_entrypoint(
        tmp_path,
        "s3a://artifacts/jobs/ledger.py",
        "--date",
        "2026-07-29",
        ARTIO_ORCHESTRA_SPARK_NAMESPACE="finance",
        ARTIO_ORCHESTRA_SPARK_SERVICE_ACCOUNT="finance-spark",
        ARTIO_ORCHESTRA_SPARK_CONF_JSON=json.dumps(
            {"spark.executor.instances": 4, "spark.dynamicAllocation.enabled": False}
        ),
    )

    assert completed.returncode == 0
    arguments = completed.stdout.splitlines()
    assert arguments[:6] == [
        "--master",
        "k8s://https://kubernetes.default.svc",
        "--deploy-mode",
        "cluster",
        "--name",
        "artio-orchestra-spark-job",
    ]
    assert "spark.kubernetes.namespace=finance" in arguments
    assert "spark.kubernetes.authenticate.driver.serviceAccountName=finance-spark" in arguments
    assert "spark.executor.instances=4" in arguments
    assert "spark.dynamicAllocation.enabled=false" in arguments
    assert "spark.kubernetes.driverEnv.ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF=irsa:finance-spark" in arguments
    assert arguments[-3:] == ["s3a://artifacts/jobs/ledger.py", "--date", "2026-07-29"]


def test_jar_application_requires_and_passes_main_class(tmp_path: Path) -> None:
    missing = run_entrypoint(tmp_path, "local:///opt/jobs/ledger.jar")
    completed = run_entrypoint(
        tmp_path,
        "local:///opt/jobs/ledger.jar",
        ARTIO_ORCHESTRA_SPARK_MAIN_CLASS="com.xogta.Ledger",
    )

    assert missing.returncode == 64
    assert "ARTIO_ORCHESTRA_SPARK_MAIN_CLASS is required" in missing.stderr
    assert completed.returncode == 0
    assert completed.stdout.splitlines()[-3:] == [
        "--class",
        "com.xogta.Ledger",
        "local:///opt/jobs/ledger.jar",
    ]


def test_runner_accepts_canonical_abfss_application_uri(tmp_path: Path) -> None:
    completed = run_entrypoint(
        tmp_path,
        "abfss://artifacts@storage.dfs.core.windows.net/jobs/ledger.py",
    )

    assert completed.returncode == 0
    assert completed.stdout.splitlines()[-1] == (
        "abfss://artifacts@storage.dfs.core.windows.net/jobs/ledger.py"
    )


def test_runner_rejects_unsupported_resources_and_protected_overrides(tmp_path: Path) -> None:
    mounted = run_entrypoint(tmp_path, "file:///work/ledger.py")
    credentials = run_entrypoint(tmp_path, "https://user:password@example/ledger.py")
    override = run_entrypoint(
        tmp_path,
        "gs://artifacts/ledger.py",
        ARTIO_ORCHESTRA_SPARK_CONF_JSON='{"spark.master":"local[*]"}',
    )
    static_key = run_entrypoint(
        tmp_path,
        "s3a://artifacts/ledger.py",
        ARTIO_ORCHESTRA_SPARK_CONF_JSON='{"spark.hadoop.fs.s3a.secret.key":"private"}',
    )

    assert mounted.returncode == 64
    assert "unsupported" in mounted.stderr
    assert credentials.returncode == 64
    assert "credentials" in credentials.stderr
    assert override.returncode == 64
    assert "attempts to override spark.master" in override.stderr
    assert static_key.returncode == 64
    assert "must use workload identity" in static_key.stderr
    assert "private" not in static_key.stderr


def test_submitter_pod_runs_spark_submit_in_the_job_image() -> None:
    runner = load_runner()
    environment = {
        "ARTIO_ORCHESTRA_SPARK_APPLICATION": "local:///opt/jobs/ledger.jar",
        "ARTIO_ORCHESTRA_SPARK_MAIN_CLASS": "com.xogta.Ledger",
        "ARTIO_ORCHESTRA_SPARK_IMAGE": "registry.example/spark-ledger@sha256:" + "a" * 64,
        "ARTIO_ORCHESTRA_SPARK_SERVICE_ACCOUNT": "finance-spark",
        "ARTIO_ORCHESTRA_SPARK_NAME": "ledger",
    }
    command = runner.build_command(environment, ["2026-07-29"], "f00d")
    pod = runner.submitter_pod(environment, command)

    container = pod["spec"]["containers"][0]
    assert container["image"] == environment["ARTIO_ORCHESTRA_SPARK_IMAGE"]
    assert container["command"] == ["/opt/spark/bin/spark-submit"]
    assert container["args"] == command
    assert container["securityContext"] == {"allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}}
    assert pod["spec"]["restartPolicy"] == "Never"
    assert pod["spec"]["serviceAccountName"] == "finance-spark"
    assert pod["metadata"]["generateName"] == "ledger-submit-"
    assert pod["metadata"]["labels"]["app.kubernetes.io/component"] == "spark-submit"
    # The driver carries the submission label, so the runner can find it.
    assert "spark.kubernetes.driver.label.artio-orchestra-submission=f00d" in command
    # A Kubernetes-generated name stays within 63 characters.
    long_name = runner.submitter_pod({**environment, "ARTIO_ORCHESTRA_SPARK_NAME": "a" * 253}, command)
    assert len(long_name["metadata"]["generateName"]) + 5 <= 63


def test_submission_label_and_submit_binary_are_protected(tmp_path: Path) -> None:
    label = run_entrypoint(
        tmp_path,
        "gs://artifacts/ledger.py",
        ARTIO_ORCHESTRA_SPARK_CONF_JSON='{"spark.kubernetes.driver.label.artio-orchestra-submission":"x"}',
    )
    relative = run_entrypoint(tmp_path, "gs://artifacts/ledger.py", ARTIO_ORCHESTRA_SPARK_SUBMIT_BIN="spark-submit")

    assert label.returncode == 64
    assert "attempts to override" in label.stderr
    assert relative.returncode == 64
    assert "must be an absolute path" in relative.stderr


def test_runner_outside_kubernetes_fails_before_submitting() -> None:
    runner = load_runner()
    stderr = io.StringIO()
    with contextlib.redirect_stderr(stderr):
        code = runner.main(
            [],
            {
                "ARTIO_ORCHESTRA_SPARK_APPLICATION": "gs://artifacts/ledger.py",
                "ARTIO_ORCHESTRA_SPARK_IMAGE": "registry.example/spark:3.5",
            },
        )
    assert code == 70
    assert "must run in a Kubernetes pod" in stderr.getvalue()


class FakeKubernetes:
    """Records calls; pods move through the given phases."""

    def __init__(self, submitter: List[Dict[str, Any]], drivers: Optional[List[Dict[str, Any]]] = None) -> None:
        self.submitter = list(submitter)
        self.drivers = drivers if drivers is not None else [terminated_driver(0)]
        self.calls: List[str] = []

    def create_pod(self, namespace: str, pod: Dict[str, Any]) -> str:
        self.calls.append("create")
        return "job-submit-abcde"

    def get_pod(self, namespace: str, name: str) -> Dict[str, Any]:
        self.calls.append("get")
        return self.submitter.pop(0) if len(self.submitter) > 1 else self.submitter[0]

    def stream_log(self, namespace: str, name: str, output) -> None:
        self.calls.append("log")
        output.write("submitted\n")

    def list_pods(self, namespace: str, label_selector: str) -> List[Dict[str, Any]]:
        self.calls.append("list " + label_selector)
        return self.drivers

    def delete_pod(self, namespace: str, name: str) -> None:
        self.calls.append("delete " + name)

    def create_secret(self, namespace: str, secret: Dict[str, Any]) -> None:
        self.calls.append("create secret " + secret["metadata"]["name"])
        self.secret = secret

    def replace_secret(self, namespace: str, secret: Dict[str, Any]) -> None:
        self.calls.append("replace secret " + secret["metadata"]["name"])
        self.secret = secret

    def delete_secret(self, namespace: str, name: str) -> None:
        self.calls.append("delete secret " + name)


def pod_state(phase: str, state: Dict[str, Any]) -> Dict[str, Any]:
    return {"status": {"phase": phase, "containerStatuses": [{"name": "spark-submit", "state": state}]}}


def terminated_driver(code: int) -> Dict[str, Any]:
    return {
        "metadata": {"name": "job-driver"},
        "status": {"containerStatuses": [{"name": "spark-kubernetes-driver", "state": {"terminated": {"exitCode": code}}}]},
    }


def submit(runner: ModuleType, client: FakeKubernetes, submission_id: Optional[str] = "f00d") -> int:
    output = io.StringIO()
    with contextlib.redirect_stderr(io.StringIO()):
        return runner.run_submitter(client, "finance", {"kind": "Pod"}, submission_id, output, sleep=lambda _: None)


def test_successful_application_succeeds_and_submitter_pod_is_deleted() -> None:
    runner = load_runner()
    client = FakeKubernetes(
        [
            pod_state("Pending", {"waiting": {"reason": "ContainerCreating"}}),
            pod_state("Running", {"running": {}}),
            pod_state("Succeeded", {"terminated": {"exitCode": 0}}),
        ]
    )

    assert submit(runner, client) == 0
    assert client.calls[0] == "create"
    assert "log" in client.calls
    assert "list artio-orchestra-submission=f00d,spark-role=driver" in client.calls
    assert client.calls[-1] == "delete job-submit-abcde"


def test_failed_driver_fails_the_run_although_spark_submit_exits_zero() -> None:
    runner = load_runner()
    client = FakeKubernetes([pod_state("Succeeded", {"terminated": {"exitCode": 0}})], [terminated_driver(101)])

    assert submit(runner, client) == 101
    assert client.calls[-1] == "delete job-submit-abcde"


def test_spark_submit_failure_is_the_exit_status() -> None:
    runner = load_runner()
    client = FakeKubernetes([pod_state("Failed", {"terminated": {"exitCode": 1}})])

    assert submit(runner, client) == 1
    assert not [call for call in client.calls if call.startswith("list")]


def running_driver() -> Dict[str, Any]:
    return {"metadata": {"name": "d"}, "status": {"phase": "Running", "containerStatuses": [
        {"name": "spark-kubernetes-driver", "state": {"running": {}}}]}}


class DriverSequence(FakeKubernetes):
    """The driver pod moves through the given states, one per listing."""

    def __init__(self, submitter, drivers) -> None:
        super().__init__(submitter)
        self.sequence = list(drivers)

    def list_pods(self, namespace: str, label_selector: str) -> List[Dict[str, Any]]:
        self.calls.append("list " + label_selector)
        return [self.sequence.pop(0) if len(self.sequence) > 1 else self.sequence[0]]


@pytest.mark.parametrize("final, expected", [(terminated_driver(0), 0), (terminated_driver(1), 1)])
def test_a_running_driver_is_waited_for_never_reported_as_success(final, expected) -> None:
    # spark.kubernetes.submission.waitAppCompletion=false: spark-submit exits
    # 0 while the driver runs. The run ends with the driver, not before it.
    runner = load_runner()
    client = DriverSequence([pod_state("Succeeded", {"terminated": {"exitCode": 0}})],
                            [running_driver(), running_driver(), final])

    assert submit(runner, client) == expected
    assert len([call for call in client.calls if call.startswith("list")]) == 3
    assert client.calls[-1] == "delete job-submit-abcde"


def test_a_driver_pod_that_failed_without_a_container_status_fails_the_run() -> None:
    runner = load_runner()
    evicted = {"metadata": {"name": "d"}, "status": {"phase": "Failed", "reason": "Evicted"}}
    client = DriverSequence([pod_state("Succeeded", {"terminated": {"exitCode": 0}})], [running_driver(), evicted])

    assert submit(runner, client) == 70


def test_cancelling_while_waiting_for_the_driver_deletes_it() -> None:
    runner = load_runner()
    client = DriverSequence([pod_state("Succeeded", {"terminated": {"exitCode": 0}})], [running_driver()])

    def cancelled(_seconds):
        raise SystemExit(143)

    with contextlib.redirect_stderr(io.StringIO()), pytest.raises(SystemExit):
        runner.run_submitter(client, "finance", {"kind": "Pod"}, "f00d", io.StringIO(), sleep=cancelled)
    assert "delete d" in client.calls


def credential_environment(tmp_path: Path) -> Dict[str, str]:
    token = tmp_path / "token"
    token.write_text("run-token-1")
    vault = tmp_path / "vault.json"
    vault.write_text('{"lease": "l1"}')
    return {
        "ARTIO_ORCHESTRA_SPARK_APPLICATION": "gs://artifacts/ledger.py",
        "ARTIO_ORCHESTRA_SPARK_IMAGE": "registry.example/spark:3.5",
        "ARTIO_ORCHESTRA_SPARK_NAME": "ledger",
        "ARTIO_REVEAL_TOKEN_FILE": str(token),
        "ARTIO_ORCHESTRA_VAULT_CREDENTIALS_FILE": str(vault),
        "ARTIO_ORCHESTRA_WORKLOAD_TOKEN_EXPIRES_AT": "2026-12-20T10:00:00Z",
    }


def test_the_runs_credentials_reach_the_driver_and_executors(tmp_path: Path) -> None:
    runner = load_runner()
    environment = credential_environment(tmp_path)
    credentials = runner.RunCredentials.from_environment(
        environment, runner.credentials_secret_name(environment, "f00dcafe0123456789"))
    command = runner.build_command(environment, [], "f00d", credentials)
    conf = dict(command[index + 1].split("=", 1) for index, item in enumerate(command) if item == "--conf")
    mount = runner.CREDENTIAL_MOUNT

    assert credentials.secret_name == "ledger-f00dcafe0123-credentials"
    for role in ("driver", "executor"):
        assert conf["spark.kubernetes.{}.secrets.ledger-f00dcafe0123-credentials".format(role)] == mount
    for prefix in ("spark.kubernetes.driverEnv.", "spark.executorEnv."):
        assert conf[prefix + "ARTIO_REVEAL_TOKEN_FILE"] == mount + "/artio-reveal-token-file"
        assert conf[prefix + "ARTIO_ORCHESTRA_VAULT_CREDENTIALS_FILE"] == mount + "/artio-orchestra-vault-credentials-file"
        assert conf[prefix + "ARTIO_ORCHESTRA_WORKLOAD_TOKEN_EXPIRES_AT"] == "2026-12-20T10:00:00Z"
    # The token itself is never on the command line.
    assert "run-token-1" not in " ".join(command)

    secret = credentials.secret("f00d")
    assert base64.b64decode(secret["data"]["artio-reveal-token-file"]) == b"run-token-1"
    assert secret["metadata"]["labels"]["artio-orchestra-submission"] == "f00d"


def test_the_credentials_secret_lives_exactly_as_long_as_the_run(tmp_path: Path) -> None:
    runner = load_runner()
    environment = credential_environment(tmp_path)
    credentials = runner.RunCredentials.from_environment(environment, "ledger-f00d-credentials")
    client = DriverSequence([pod_state("Succeeded", {"terminated": {"exitCode": 0}})],
                            [running_driver(), terminated_driver(0)])

    with contextlib.redirect_stderr(io.StringIO()):
        code = runner.run_submitter(client, "finance", {"kind": "Pod"}, "f00d", io.StringIO(),
                                    sleep=lambda _: None, credentials=credentials, refresh_seconds=3600)

    assert code == 0
    assert client.calls[0] == "create secret ledger-f00d-credentials"
    assert client.calls[1] == "create"
    assert client.calls[-1] == "delete secret ledger-f00d-credentials"


def test_renewed_credentials_update_the_secret(tmp_path: Path) -> None:
    runner = load_runner()
    environment = credential_environment(tmp_path)
    credentials = runner.RunCredentials.from_environment(environment, "ledger-f00d-credentials")
    client = FakeKubernetes([pod_state("Succeeded", {"terminated": {"exitCode": 0}})])
    secret = credentials.secret("f00d")
    refresher = runner._CredentialRefresher(client, "finance", credentials, "f00d", secret, 3600)

    assert refresher.refresh() is False
    Path(environment["ARTIO_REVEAL_TOKEN_FILE"]).write_text("run-token-2")
    assert refresher.refresh() is True
    assert client.calls == ["replace secret ledger-f00d-credentials"]
    assert base64.b64decode(client.secret["data"]["artio-reveal-token-file"]) == b"run-token-2"


def test_an_unreadable_credential_file_fails_before_anything_is_created(tmp_path: Path) -> None:
    runner = load_runner()
    environment = credential_environment(tmp_path)
    environment["ARTIO_REVEAL_TOKEN_FILE"] = str(tmp_path / "missing")
    stderr = io.StringIO()
    with contextlib.redirect_stderr(stderr):
        assert runner.main([], environment) == 64
    assert "ARTIO_REVEAL_TOKEN_FILE names a file that cannot be read" in stderr.getvalue()


def test_credential_variables_cannot_be_overridden_by_spark_configuration(tmp_path: Path) -> None:
    runner = load_runner()
    environment = credential_environment(tmp_path)
    for key in ("spark.kubernetes.driverEnv.ARTIO_REVEAL_TOKEN_FILE", "spark.executorEnv.AWS_PROFILE"):
        environment["ARTIO_ORCHESTRA_SPARK_CONF_JSON"] = json.dumps({key: str(tmp_path / "elsewhere")})
        with pytest.raises(runner.ConfigurationError, match="override"):
            runner.build_command(environment, [])


def test_missing_driver_pod_is_an_error() -> None:
    runner = load_runner()
    client = FakeKubernetes([pod_state("Succeeded", {"terminated": {"exitCode": 0}})], [])

    with pytest.raises(runner.KubernetesError, match="no driver pod"):
        submit(runner, client)
    assert client.calls[-1] == "delete job-submit-abcde"


def test_image_that_cannot_be_pulled_fails_fast() -> None:
    runner = load_runner()
    client = FakeKubernetes([pod_state("Pending", {"waiting": {"reason": "ErrImagePull", "message": "not found"}})])

    with pytest.raises(runner.KubernetesError, match="cannot start: ErrImagePull"):
        submit(runner, client)
    assert "log" not in client.calls
    assert client.calls[-1] == "delete job-submit-abcde"


def test_cancelled_run_deletes_driver_and_submitter() -> None:
    runner = load_runner()
    client = FakeKubernetes([pod_state("Running", {"running": {}})])

    def cancelled(namespace, name, output):
        raise SystemExit(143)

    client.stream_log = cancelled
    with pytest.raises(SystemExit):
        submit(runner, client)
    assert "list artio-orchestra-submission=f00d" in client.calls
    assert "delete job-driver" in client.calls
    assert client.calls[-1] == "delete job-submit-abcde"


class FakeApi(BaseHTTPRequestHandler):
    requests: List[tuple] = []

    def log_message(self, *arguments) -> None:
        pass

    def _reply(self, status: int, body: Any) -> None:
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        FakeApi.requests.append(("POST", self.path, self.headers["Authorization"], body))
        if self.path == "/api/v1/namespaces/forbidden/pods":
            self._reply(403, {"message": "pods is forbidden"})
            return
        if "generateName" not in body["metadata"]:
            self._reply(201, body)
            return
        self._reply(201, {"metadata": {"name": body["metadata"]["generateName"] + "x1"}})

    def do_PUT(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        FakeApi.requests.append(("PUT", self.path, self.headers["Authorization"], body))
        self._reply(200, body)

    def do_GET(self) -> None:
        FakeApi.requests.append(("GET", self.path, self.headers["Authorization"], None))
        if self.path.endswith("/log?follow=true"):
            self._reply(200, b"line one\nline two\n")
        elif "?labelSelector=" in self.path:
            self._reply(200, {"items": [terminated_driver(0)]})
        else:
            self._reply(200, pod_state("Running", {"running": {}}))

    def do_DELETE(self) -> None:
        FakeApi.requests.append(("DELETE", self.path, self.headers["Authorization"], None))
        self._reply(200, {})


def test_kubernetes_client_speaks_the_pod_api() -> None:
    runner = load_runner()
    FakeApi.requests = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), FakeApi)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        client = runner.Kubernetes("http://127.0.0.1:{}".format(server.server_port), "token-1", None)
        name = client.create_pod("finance", {"metadata": {"generateName": "job-submit-"}})
        output = io.StringIO()
        client.stream_log("finance", name, output)
        drivers = client.list_pods("finance", "artio-orchestra-submission=f00d,spark-role=driver")
        client.delete_pod("finance", name)
        with pytest.raises(runner.KubernetesError, match="HTTP 403"):
            client.create_pod("forbidden", {"metadata": {"generateName": "job-submit-"}})
    finally:
        server.shutdown()

    assert name == "job-submit-x1"
    assert output.getvalue() == "line one\nline two\n"
    assert drivers[0]["metadata"]["name"] == "job-driver"
    assert [(method, path) for method, path, _, _ in FakeApi.requests] == [
        ("POST", "/api/v1/namespaces/finance/pods"),
        ("GET", "/api/v1/namespaces/finance/pods/job-submit-x1/log?follow=true"),
        ("GET", "/api/v1/namespaces/finance/pods?labelSelector=artio-orchestra-submission%3Df00d%2Cspark-role%3Ddriver"),
        ("DELETE", "/api/v1/namespaces/finance/pods/job-submit-x1"),
        ("POST", "/api/v1/namespaces/forbidden/pods"),
    ]
    assert {authorization for _, _, authorization, _ in FakeApi.requests} == {"Bearer token-1"}


def test_kubernetes_client_speaks_the_secret_api() -> None:
    runner = load_runner()
    FakeApi.requests = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), FakeApi)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    secret = {"metadata": {"name": "ledger-f00d-credentials"}, "data": {"k": "dg=="}}
    try:
        client = runner.Kubernetes("http://127.0.0.1:{}".format(server.server_port), "token-1", None)
        client.create_secret("finance", secret)
        client.replace_secret("finance", secret)
        client.delete_secret("finance", "ledger-f00d-credentials")
    finally:
        server.shutdown()

    assert [(method, path) for method, path, _, _ in FakeApi.requests] == [
        ("POST", "/api/v1/namespaces/finance/secrets"),
        ("PUT", "/api/v1/namespaces/finance/secrets/ledger-f00d-credentials"),
        ("DELETE", "/api/v1/namespaces/finance/secrets/ledger-f00d-credentials"),
    ]


def test_in_cluster_client_verifies_the_cluster_ca(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    runner = load_runner()
    (tmp_path / "token").write_text("token-1\n", encoding="utf-8")
    (tmp_path / "ca.crt").write_text("not a certificate", encoding="utf-8")
    monkeypatch.setattr(runner, "_SERVICE_ACCOUNT_DIR", str(tmp_path))

    # An unreadable CA is an error, never an unverified connection.
    with pytest.raises(runner.KubernetesError, match="token or CA is unavailable"):
        runner.Kubernetes.in_cluster({"KUBERNETES_SERVICE_HOST": "10.0.0.1"})
    monkeypatch.setattr(runner, "_SERVICE_ACCOUNT_DIR", str(tmp_path / "missing"))
    with pytest.raises(runner.KubernetesError, match="token or CA is unavailable"):
        runner.Kubernetes.in_cluster({"KUBERNETES_SERVICE_HOST": "10.0.0.1"})


def test_spark_image_is_distroless_without_jvm_spark_or_installer() -> None:
    dockerfile = (RUNNER_ROOT / "Dockerfile").read_text(encoding="utf-8")
    ignore = (RUNNER_ROOT / "Dockerfile.dockerignore").read_text(encoding="utf-8")

    # Every base is digest-pinned; the runtime is distroless Python 3.13, with
    # no shell, JVM, Spark or pip. spark-submit runs in the job's own image.
    bases = re.findall(r"^FROM (\S+)", dockerfile, re.MULTILINE)
    assert all(re.search(r"@sha256:[0-9a-f]{64}$", base) for base in bases if base != "runtime-base")
    assert bases[0].startswith("gcr.io/distroless/python3-debian13:nonroot@")
    assert bases[-1] == "runtime-base"
    runtime = dockerfile[dockerfile.rindex("FROM runtime-base"):]
    assert "RUN " not in runtime
    assert "spark" not in " ".join(bases).lower()
    assert "USER 10001:10001" in dockerfile
    assert 'ENTRYPOINT ["/usr/bin/python3", "/opt/artio-orchestra/spark_runner.py"]' in dockerfile
    # The repository's .dockerignore admits only the service images' inputs;
    # this image's own context admits the runner.
    assert "!runtime_images/spark_runner/runner.py" in ignore
    assert not (RUNNER_ROOT / "entrypoint.sh").exists()
    # The proxy rule's module goes in beside the runner, which imports it.
    rule = "libs/artio_orchestra_identity/src/artio_orchestra_identity/egressproxy.py"
    assert "!" + rule in ignore
    assert "COPY {} /opt/artio-orchestra/egressproxy.py".format(rule) in dockerfile


def test_the_runner_as_the_image_lays_it_out_reads_the_proxy_rule_beside_it(tmp_path: Path) -> None:
    # The image's layout and entrypoint (the script's directory on the path),
    # no site-packages: the rule comes from the file
    # beside the runner, not from the repository's library.
    import shutil
    import subprocess
    import sys

    shutil.copy(RUNNER_ROOT / "runner.py", tmp_path / "spark_runner.py")
    shutil.copy(REPOSITORY_ROOT / "libs/artio_orchestra_identity/src/artio_orchestra_identity/egressproxy.py",
                tmp_path / "egressproxy.py")
    completed = subprocess.run(
        [sys.executable, "-E", "-s", "-S", str(tmp_path / "spark_runner.py")],
        env={"ARTIO_ORCHESTRA_SPARK_APPLICATION": "s3a://artifacts/jobs/ledger.py",
             "ARTIO_ORCHESTRA_SPARK_IMAGE": "registry.example/spark-ledger:latest",
             "HTTPS_PROXY": "socks5://proxy-user:pr0xy-s3cret@proxy.example.test:1080"},
        capture_output=True, text=True, timeout=60,
    )
    assert completed.returncode == 64, completed.stderr
    assert "HTTPS_PROXY is not a usable proxy URL" in completed.stderr
    assert "pr0xy-s3cret" not in completed.stderr


def test_kubernetes_api_calls_never_go_through_a_proxy(tmp_path, monkeypatch) -> None:
    # The requests carry the pod's service-account token: HTTPS_PROXY must not
    # see them, even when it is set for everything else.
    import ssl

    from tests.egress_proxy_support import PROXY_VARIABLES, connect_proxy, https_destination, make_pki, port, proxy_url

    for variable in PROXY_VARIABLES:
        monkeypatch.delenv(variable, raising=False)
    pki = make_pki(tmp_path, ["localhost"])
    api = https_destination(pki, body=json.dumps({"metadata": {"name": "driver"}, "status": {}}).encode())
    proxy = connect_proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url(proxy))
        monkeypatch.setenv("https_proxy", proxy_url(proxy))
        runner = load_runner()
        client = runner.Kubernetes(
            "https://localhost:{}".format(port(api)), "sa-t0ken", ssl.create_default_context(cafile=pki["ca"]))
        assert client.get_pod("jobs", "driver")["metadata"]["name"] == "driver"
        assert proxy.tunnels == []
        assert api.requests[0][1]["Authorization"] == "Bearer sa-t0ken"
    finally:
        proxy.shutdown()
        api.shutdown()


# -- the site's egress proxy reaches the driver and the executors ---------------------

PROXY = "http://proxy.example.test:3128"


def _conf(arguments: List[str]) -> Dict[str, str]:
    return dict(arguments[index + 1].split("=", 1) for index, item in enumerate(arguments) if item == "--conf")


def _proxied(tmp_path: Path, **environment: str) -> Completed:
    return run_entrypoint(tmp_path, "s3a://artifacts/jobs/ledger.py", **environment)


def test_the_proxy_reaches_the_driver_and_executors_with_always_direct_hosts(tmp_path: Path) -> None:
    completed = _proxied(tmp_path, HTTPS_PROXY=PROXY, NO_PROXY="internal.example.test,10.0.0.0/8")
    assert completed.returncode == 0, completed.stderr
    conf = _conf(completed.stdout.splitlines())
    for prefix in ("spark.kubernetes.driverEnv.", "spark.executorEnv."):
        assert conf[prefix + "HTTPS_PROXY"] == conf[prefix + "https_proxy"] == PROXY
        no_proxy = conf[prefix + "NO_PROXY"].split(",")
        assert conf[prefix + "no_proxy"] == conf[prefix + "NO_PROXY"]
        for direct in ("internal.example.test", "10.0.0.0/8", "localhost", "169.254.0.0/16", "fe80::/10",
                       "fd00:ec2::254", "fd00:ec2::23", "metadata.google.internal", "kubernetes.default.svc",
                       "10.0.0.1"):
            assert direct in no_proxy
    for key in ("spark.driver.extraJavaOptions", "spark.executor.extraJavaOptions"):
        options = conf[key].split()
        assert options[:2] == ["-Dhttps.proxyHost=proxy.example.test", "-Dhttps.proxyPort=3128"]
        non_proxy = options[2].split("=", 1)[1].split("|")
        for direct in ("localhost", "127.*", "169.254.*", "[fe8*", "[fd00:ec2::23]", "metadata.google.internal",
                       "kubernetes.default.svc", "kubernetes.default.svc.*", "10.0.0.1", "internal.example.test",
                       "*.internal.example.test", "10.*"):
            assert direct in non_proxy
    assert conf["spark.hadoop.fs.s3a.proxy.host"] == "proxy.example.test"
    assert conf["spark.hadoop.fs.s3a.proxy.port"] == "3128"
    assert conf["spark.hadoop.fs.gs.proxy.address"] == "proxy.example.test:3128"
    assert completed.stderr.count("EGRESS PROXY IN USE") == 1
    assert "http://proxy.example.test:3128" in completed.stderr
    assert "cannot be checked by Orchestra" in completed.stderr


def test_the_jobs_own_proxy_settings_win_with_a_warning(tmp_path: Path) -> None:
    completed = _proxied(
        tmp_path, https_proxy=PROXY,
        ARTIO_ORCHESTRA_SPARK_CONF_JSON=json.dumps({
            "spark.driver.extraJavaOptions": "-Xss4m -Dhttps.proxyHost=other.example.test -Dhttps.proxyPort=8080",
            "spark.executor.extraJavaOptions": "-Xss4m",
            "spark.hadoop.fs.s3a.proxy.host": "other.example.test",
            "spark.kubernetes.driverEnv.HTTPS_PROXY": "http://other.example.test:8080",
        }),
    )
    assert completed.returncode == 0, completed.stderr
    conf = _conf(completed.stdout.splitlines())
    assert conf["spark.driver.extraJavaOptions"] == "-Xss4m -Dhttps.proxyHost=other.example.test -Dhttps.proxyPort=8080"
    assert conf["spark.executor.extraJavaOptions"].startswith("-Xss4m -Dhttps.proxyHost=proxy.example.test ")
    assert conf["spark.hadoop.fs.s3a.proxy.host"] == "other.example.test"
    assert "spark.hadoop.fs.s3a.proxy.port" not in conf
    assert conf["spark.kubernetes.driverEnv.HTTPS_PROXY"] == "http://other.example.test:8080"
    assert conf["spark.executorEnv.HTTPS_PROXY"] == PROXY
    assert "differ from https_proxy (http://proxy.example.test:3128)" in completed.stderr
    assert "own s3a proxy" in completed.stderr
    assert "sets HTTPS_PROXY for the driver itself" in completed.stderr


def test_a_connector_endpoint_in_no_proxy_gets_no_connector_proxy(tmp_path: Path) -> None:
    completed = _proxied(
        tmp_path, HTTPS_PROXY=PROXY, NO_PROXY=".internal.example.test",
        ARTIO_ORCHESTRA_SPARK_CONF_JSON=json.dumps(
            {"spark.hadoop.fs.s3a.endpoint": "https://minio.internal.example.test:9000"}),
    )
    conf = _conf(completed.stdout.splitlines())
    assert not any(key.startswith("spark.hadoop.fs.s3a.proxy.") for key in conf)
    assert conf["spark.hadoop.fs.gs.proxy.address"] == "proxy.example.test:3128"


def test_a_proxy_password_travels_only_in_the_runs_secret(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    runner = load_runner()
    client = DriverSequence([pod_state("Succeeded", {"terminated": {"exitCode": 0}})], [terminated_driver(0)])
    created: Dict[str, Any] = {}

    def create_pod(namespace, pod):
        created["pod"] = pod
        return "ledger-submit-abcde"

    client.create_pod = create_pod
    monkeypatch.setattr(runner.Kubernetes, "in_cluster", classmethod(lambda cls, environment: client))
    monkeypatch.setattr(runner.time, "sleep", lambda _: None)
    environment = {
        "ARTIO_ORCHESTRA_SPARK_APPLICATION": "s3a://artifacts/jobs/ledger.py",
        "ARTIO_ORCHESTRA_SPARK_IMAGE": "registry.example/spark-ledger:latest",
        "ARTIO_ORCHESTRA_SPARK_NAME": "ledger",
        "KUBERNETES_SERVICE_HOST": "10.0.0.1",
        "HTTPS_PROXY": "http://proxy-user:pr0xy-s3cret@proxy.example.test:3128",
    }
    stderr = io.StringIO()
    with contextlib.redirect_stderr(stderr), contextlib.redirect_stdout(io.StringIO()):
        code = runner.main([], environment)

    assert code == 0
    pod_text = json.dumps(created["pod"])
    assert "pr0xy-s3cret" not in pod_text and "proxy-user" not in pod_text
    assert "pr0xy-s3cret" not in stderr.getvalue() and "proxy-user" not in stderr.getvalue()
    conf = _conf(created["pod"]["spec"]["containers"][0]["args"])
    secret_name = client.secret["metadata"]["name"]
    for side in ("driver", "executor"):
        for variable in ("HTTPS_PROXY", "https_proxy"):
            assert conf["spark.kubernetes.{}.secretKeyRef.{}".format(side, variable)] == secret_name + ":https-proxy"
    assert conf["spark.driver.extraJavaOptions"].startswith("-Dhttps.proxyHost=proxy.example.test -Dhttps.proxyPort=3128")
    assert base64.b64decode(client.secret["data"]["https-proxy"]) == environment["HTTPS_PROXY"].encode()
    assert client.calls[0] == "create secret " + secret_name
    assert client.calls[-1] == "delete secret " + secret_name


@pytest.mark.parametrize("value", [
    "socks5://proxy-user:pr0xy-s3cret@proxy.example.test:1080",
    "https://proxy-user:pr0xy-s3cret@proxy.example.test:3128",
    "proxy-user:pr0xy-s3cret@proxy.example.test:notaport",
    "http://proxy-user:pr0xy-s3cret@proxy.example.test:3128/path",
    "http://proxy.example.test:99999",
])
def test_a_malformed_proxy_stops_the_runner_naming_the_variable(tmp_path: Path, value: str) -> None:
    completed = _proxied(tmp_path, HTTPS_PROXY=value)
    assert completed.returncode == 64
    assert "HTTPS_PROXY" in completed.stderr
    assert "pr0xy-s3cret" not in completed.stderr


def test_without_a_proxy_nothing_is_added(tmp_path: Path) -> None:
    completed = _proxied(tmp_path)
    assert completed.returncode == 0
    assert "proxy" not in completed.stdout.lower()
    assert "EGRESS PROXY" not in completed.stderr
