"""The identity exchange end to end against a local fake OIDC host and fake
cloud token services, over real HTTP.

The fake clouds (tests/identity_fakes.py) fetch the issuer's discovery
document and JWKS from the token's ``iss`` the way AWS, Google and Entra do,
and verify signature, expiry, audience and subject. The issuer documents are
the ones the Master API serves. Nothing here talks to a real cloud: this
project has no cloud accounts to test against, so the exchange is tested
against fakes modelled on the documented APIs.
"""

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from artio_orchestra_agent import (
    CloudCredentialSessionFactory,
    DriverResult,
    LocalCommandDriver,
    OutcomeReporter,
    WorkConsumer,
)
from artio_orchestra_core import (
    ContractCodec,
    Envelope,
    ExecutionMode,
    LaunchSpec,
    MessageType,
    OutcomeStatus,
    RuntimeType,
    TriggerContext,
    TriggerType,
    WorkDispatch,
)
from artio_orchestra_identity import (
    EndpointPolicy,
    ExchangeConfiguration,
    ExchangeError,
    ExchangeIdentityProvider,
    IdentityExchanger,
    IdentityRequest,
    OidcTokenIssuer,
    workload_identity_broker,
)
from artio_orchestra_kafka import InMemoryBus, TopicNames
from artio_orchestra_master import (
    Dispatcher,
    EnvironmentKind,
    PostgresEnvironmentRegistry,
    TargetEnvironment,
)
from artio_orchestra_master.api import _identity_issuer_documents
from tests.identity_fakes import (
    AwsRoleTrust,
    AzureFederatedCredential,
    FakeCloudServer,
    GcpProviderTrust,
)


REPOSITORY_ROOT = Path(__file__).parents[2]
KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
ROLE = "arn:aws:iam::123456789012:role/finance-ledger"
GCP_PROVIDER = "//iam.googleapis.com/projects/123456789/locations/global/workloadIdentityPools/artio/providers/orchestra"
GCP_SA = "ledger@finance-prod.iam.gserviceaccount.com"
TENANT = "0b3c8c1e-1111-4222-8333-944455556666"
CLIENT = "6f1c2c1e-7a55-4b52-9d3a-1f6d6c1c0a11"


@pytest.fixture
def cloud(tmp_path):
    public_keys = tmp_path / "public-keys.pem"
    public_keys.write_bytes(KEY.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo))
    with FakeCloudServer() as server:
        # Exactly what the Master API serves at /.well-known/...
        discovery, jwks = _identity_issuer_documents({
            "ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL": server.base_url,
            "ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE": str(public_keys),
        })
        server.publish(discovery, jwks)
        server.clouds.aws_roles[ROLE] = AwsRoleTrust("sts.amazonaws.com", ("finance/daily-ledger",), requires_tags=True)
        server.clouds.gcp_providers[GCP_PROVIDER] = GcpProviderTrust(
            ("https:" + GCP_PROVIDER,), {GCP_SA: ("finance/daily-ledger",)})
        server.clouds.azure_apps[(TENANT, CLIENT)] = [AzureFederatedCredential(server.base_url, "finance")]
        yield server


def configuration(base_url, **overrides):
    profiles = {
        "ledger-s3": {"provider": "aws", "environments": ["prod-eks"], "projects": ["finance"],
                      "role_arn": ROLE, "duration_seconds": 900, "sts_endpoint": base_url + "/aws",
                      "session_tags": True},
        "ledger-gcs": {"provider": "gcp", "environments": ["prod-eks"], "workload_identity_provider": GCP_PROVIDER,
                       "service_account": GCP_SA, "lifetime_seconds": 900,
                       "sts_endpoint": base_url + "/gcp/sts/v1/token", "iamcredentials_endpoint": base_url + "/gcp/iam"},
        "ledger-blob": {"provider": "azure", "environments": ["prod-eks"], "tenant_id": TENANT, "client_id": CLIENT,
                        "scope": "https://storage.azure.com/.default", "subject": "project",
                        "authority_host": base_url + "/azure"},
    }
    profiles.update(overrides)
    return ExchangeConfiguration.parse({"profiles": profiles})


def mint(server, profile, clock=time.time, **overrides):
    broker = workload_identity_broker(
        clock=lambda: datetime.fromtimestamp(clock(), tz=timezone.utc),
        exchange_provider=ExchangeIdentityProvider(
            configuration(server.base_url, **overrides), OidcTokenIssuer(server.base_url, KEY, clock=clock)),
    )
    return broker.mint(
        IdentityRequest(identity_ref="oidc-exchange:" + profile, target_environment_id="prod-eks",
                        project_id="finance", agent_id="finance-agent-a", job_id="daily-ledger",
                        run_id=str(uuid4()), attempt_id="a0"),
        lambda request: True,
    ).credential_handle


def agent_exchanger(server, **kwargs):
    return IdentityExchanger(endpoint_policy=EndpointPolicy([server.base_url]), **kwargs)


@pytest.mark.parametrize("profile, provider", [("ledger-s3", "aws"), ("ledger-gcs", "gcp"), ("ledger-blob", "azure")])
def test_each_cloud_exchange_succeeds_over_http(cloud, profile, provider):
    result = agent_exchanger(cloud).exchange(mint(cloud, profile))

    assert result.credentials.provider == provider
    assert result.credentials.expires_at > datetime.now(timezone.utc)


def test_wrong_audience_is_refused_over_http(cloud):
    handle = mint(cloud, "ledger-s3", **{"ledger-s3": {
        "provider": "aws", "environments": ["prod-eks"], "role_arn": ROLE, "duration_seconds": 900,
        "sts_endpoint": cloud.base_url + "/aws", "audience": "https://wrong.example.com"}})

    with pytest.raises(ExchangeError, match="Incorrect token audience"):
        agent_exchanger(cloud).exchange(handle)


def test_expired_token_is_refused_over_http(cloud):
    issued = time.time() - 3600
    handle = mint(cloud, "ledger-gcs", clock=lambda: issued)

    with pytest.raises(ExchangeError, match="Token is expired"):
        agent_exchanger(cloud, clock=lambda: issued + 30).exchange(handle)


def test_denied_role_is_refused_over_http(cloud):
    cloud.clouds.aws_roles[ROLE] = AwsRoleTrust("sts.amazonaws.com", ("finance/another-job",))

    with pytest.raises(ExchangeError, match="AccessDenied") as caught:
        agent_exchanger(cloud).exchange(mint(cloud, "ledger-s3"))
    assert caught.value.status == 403


def test_rotated_key_is_accepted_once_published(cloud, tmp_path):
    next_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    handle = mint(cloud, "ledger-s3")
    rotated = workload_identity_broker(exchange_provider=ExchangeIdentityProvider(
        configuration(cloud.base_url), OidcTokenIssuer(cloud.base_url, next_key))).mint(
        IdentityRequest(identity_ref="oidc-exchange:ledger-s3", target_environment_id="prod-eks",
                        project_id="finance", agent_id="a", job_id="daily-ledger", run_id="r-2"),
        lambda request: True,
    ).credential_handle

    with pytest.raises(ExchangeError, match="unknown signing key"):
        agent_exchanger(cloud).exchange(rotated)
    bundle = tmp_path / "both.pem"
    bundle.write_bytes(b"".join(key.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo) for key in (KEY, next_key)))
    cloud.publish(*_identity_issuer_documents({
        "ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL": cloud.base_url,
        "ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE": str(bundle),
    }))
    assert agent_exchanger(cloud).exchange(rotated).credentials.provider == "aws"
    assert agent_exchanger(cloud).exchange(handle).credentials.provider == "aws"


# ── Master dispatch → bus → Agent → job ──────────────────────────────────────

def work() -> WorkDispatch:
    now = datetime.now(timezone.utc)
    return WorkDispatch(
        envelope=Envelope(
            message_id=str(uuid4()), correlation_id=str(uuid4()), message_type=MessageType.WORK_DISPATCH,
            timestamp=now, source="master.scheduler", target="unresolved", project_id="finance", tenant_id="xogta",
        ),
        child_airflow_ref="finance-child", environment="production", job_id="daily-ledger", job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON, target_environment_ref="prod-eks",
            execution_mode=ExecutionMode.LOCAL_POD, image="registry.example/ledger:latest",
            command=["python", "-m", "ledger"], runtime_identity_ref="oidc-exchange:ledger-s3",
        ),
        trigger_context=TriggerContext(trigger_type=TriggerType.EVENT, triggered_at=now),
    )


def test_dispatched_run_receives_exchanged_aws_credentials(cloud, postgres_dsn, tmp_path):
    environments = PostgresEnvironmentRegistry(postgres_dsn)
    environments.register(TargetEnvironment(
        environment_id="prod-eks", name="Finance production", kind=EnvironmentKind.K8S_CLUSTER,
        project_id="finance", region="eu-west-1", runtime_identity_ref="irsa:finance-runner",
        serving_agents=("finance-agent-a",),
    ))
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    broker = workload_identity_broker(exchange_provider=ExchangeIdentityProvider(
        configuration(cloud.base_url), OidcTokenIssuer(cloud.base_url, KEY)))
    dispatcher = Dispatcher(environments, bus, codec, identity_broker=broker)

    # A managed runtime would be handed the token: refused outright.
    remote = work()
    remote = WorkDispatch(**{**remote.__dict__, "launch_spec": LaunchSpec(
        runtime_type=RuntimeType.PYTHON, target_environment_ref="prod-eks", execution_mode=ExecutionMode.REMOTE,
        target_ref={"cluster": "emr"}, runtime_identity_ref="oidc-exchange:ledger-s3")})
    with pytest.raises(ValueError, match="LOCAL_POD runs only"):
        dispatcher.dispatch(remote)
    # Without a delegation grant the profile is never reached.
    with pytest.raises(PermissionError, match="not delegated"):
        dispatcher.dispatch(work())
    environments.grant_identity("prod-eks", "finance", "oidc-exchange:ledger-s3")
    resolved = dispatcher.dispatch(work())
    assert resolved.launch_spec.runtime_identity_ref.startswith("oidc-exchange:jwt:")

    seen = {}

    def run_job(command, environment, timeout, extra_attributes):
        credentials = Path(environment["AWS_SHARED_CREDENTIALS_FILE"]).read_text()
        seen["credentials"] = credentials
        seen["directory"] = Path(environment["AWS_SHARED_CREDENTIALS_FILE"]).parent
        seen["summary"] = json.loads(Path(environment["ARTIO_ORCHESTRA_CLOUD_CREDENTIALS_FILE"]).read_text())
        return DriverResult(exit_code=0)

    consumer = WorkConsumer(
        agent_id="finance-agent-a", tenant_id="xogta", project_id="finance", bus=bus, codec=codec,
        driver=LocalCommandDriver(run_job),
        reporter=OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
        credential_sessions=CloudCredentialSessionFactory(agent_exchanger(cloud), root=tmp_path / "creds"),
    )
    outcome = consumer.process_once()

    assert outcome.status is OutcomeStatus.SUCCESS
    assert "aws_session_token = FAKE-SESSION-TOKEN-" + resolved.schedule_instance_id in seen["credentials"]
    assert seen["summary"]["principal"].endswith("/finance-ledger/" + resolved.schedule_instance_id)
    assert not seen["directory"].exists()
    _, sts_request = cloud.clouds.requests[-1]
    assert sts_request["RoleSessionName"] == resolved.schedule_instance_id
    # Nothing the cloud returned went back over the bus.
    outcome_record = bus.poll(TopicNames.outcomes("xogta"), "audit")
    assert outcome_record is not None
    assert b"FAKE-" not in outcome_record.value
    environments.close()
