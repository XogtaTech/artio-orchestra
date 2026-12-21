"""The Agent's half of the identity exchange against fake AWS STS, Google STS
/ IAM Credentials and Microsoft Entra token endpoints (tests/identity_fakes.py,
modelled on each provider's documented request and response shapes). There
are no live cloud tests: no cloud accounts are available to this project's
CI."""

import base64
import json
import logging
import stat
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

from artio_orchestra_agent import (
    CloudCredentialSessionFactory,
    CompositeCredentialSessionFactory,
    GenericDagInterpreter,
)
from artio_orchestra_core import (
    Envelope,
    ExecutionMode,
    LaunchSpec,
    MessageType,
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
)
from artio_orchestra_identity.cloud_exchange import HttpResponse
from artio_orchestra_identity.exchange import decode_handle, encode_spec_handle
from artio_orchestra_identity.oidc_issuer import discovery_document, jwks_document, validate_issuer_url
from tests.identity_fakes import (
    AwsRoleTrust,
    AzureFederatedCredential,
    FakeClouds,
    FakeTransport,
    GcpProviderTrust,
)


# nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
ISSUER = "https://orchestra.example.com"
FAKE = "http://127.0.0.1:9"
ROLE = "arn:aws:iam::123456789012:role/finance-ledger"
GCP_PROVIDER = "//iam.googleapis.com/projects/123456789/locations/global/workloadIdentityPools/artio/providers/orchestra"
GCP_SA = "ledger@finance-prod.iam.gserviceaccount.com"
TENANT = "0b3c8c1e-1111-4222-8333-944455556666"
CLIENT = "6f1c2c1e-7a55-4b52-9d3a-1f6d6c1c0a11"
RUN_ID = "2f9c3b1e-7d8a-5c11-9a62-0d0c7e1f4b21"


@pytest.fixture(autouse=True)
def _loopback_fakes(monkeypatch):
    # The fake token services here listen on plain http on loopback, which
    # Artio's links allow only with the development flag.
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")


def documents(url):
    return {
        ISSUER + "/.well-known/openid-configuration": discovery_document(ISSUER),
        ISSUER + "/.well-known/jwks.json": jwks_document([KEY.public_key()]),
    }[url]


def profiles(**overrides):
    document = {"profiles": {
        "s3": {"provider": "aws", "environments": ["prod"], "role_arn": ROLE, "duration_seconds": 900,
               "sts_endpoint": FAKE + "/aws", "region": "eu-west-1", "session_tags": True},
        "gcs": {"provider": "gcp", "environments": ["prod"], "workload_identity_provider": GCP_PROVIDER,
                "service_account": GCP_SA, "lifetime_seconds": 600,
                "sts_endpoint": FAKE + "/gcp/sts/v1/token", "iamcredentials_endpoint": FAKE + "/gcp/iam"},
        "blob": {"provider": "azure", "environments": ["prod"], "tenant_id": TENANT, "client_id": CLIENT,
                 "scope": "https://storage.azure.com/.default", "authority_host": FAKE + "/azure"},
    }}
    document["profiles"].update(overrides)
    return ExchangeConfiguration.parse(document)


def clouds(**changes):
    values = dict(
        issuer=ISSUER,
        jwks_fetch=documents,
        aws_roles={ROLE: AwsRoleTrust("sts.amazonaws.com", ("finance/daily-ledger",), requires_tags=True)},
        gcp_providers={GCP_PROVIDER: GcpProviderTrust(
            ("https:" + GCP_PROVIDER,), {GCP_SA: ("finance/daily-ledger",)})},
        azure_apps={(TENANT, CLIENT): [AzureFederatedCredential(ISSUER, "finance/daily-ledger")]},
    )
    values.update(changes)
    return FakeClouds(**values)


def handle(profile="s3", configuration=None, issued_at=None, project="finance"):
    clock = (lambda: issued_at) if issued_at is not None else time.time
    provider = ExchangeIdentityProvider(configuration or profiles(), OidcTokenIssuer(ISSUER, KEY, clock=clock))
    lease = provider.mint(
        IdentityRequest(
            identity_ref="oidc-exchange:" + profile, target_environment_id="prod", project_id=project,
            agent_id="agent-a", job_id="daily-ledger", run_id=RUN_ID, attempt_id="a0",
        ),
        datetime.fromtimestamp(clock(), tz=timezone.utc),
    )
    return lease.credential_handle


def exchanger(fakes=None, **kwargs):
    fakes = fakes or clouds()
    transport = FakeTransport(fakes)
    return IdentityExchanger(transport=transport, endpoint_policy=EndpointPolicy([FAKE]), **kwargs), transport


# ── success, per provider ────────────────────────────────────────────────────

def test_aws_exchange_returns_session_credentials():
    fakes = clouds()
    result = exchanger(fakes)[0].exchange(handle("s3"))
    credentials = result.credentials

    assert credentials.provider == "aws"
    assert credentials.principal == "arn:aws:sts::123456789012:assumed-role/finance-ledger/" + RUN_ID
    assert credentials.values["access_key_id"].startswith("ASIA")
    assert credentials.values["session_token"] == "FAKE-SESSION-TOKEN-" + RUN_ID
    assert credentials.region == "eu-west-1"
    remaining = (credentials.expires_at - datetime.now(timezone.utc)).total_seconds()
    assert 800 < remaining <= 900
    kind, request = fakes.requests[0]
    assert request["RoleSessionName"] == RUN_ID
    assert request["DurationSeconds"] == "900"
    assert "Policy" not in request
    assert repr(credentials).count("FAKE") == 0


def test_aws_session_policy_is_sent():
    policy = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "s3:GetObject", "Resource": "*"}]}
    configuration = profiles(s3={"provider": "aws", "environments": ["prod"], "role_arn": ROLE,
                                 "duration_seconds": 900, "sts_endpoint": FAKE + "/aws", "session_policy": policy,
                                 "session_tags": True})
    fakes = clouds()
    exchanger(fakes)[0].exchange(handle("s3", configuration))

    assert json.loads(fakes.requests[0][1]["Policy"]) == policy


def test_gcp_exchange_federates_then_impersonates():
    fakes = clouds()
    credentials = exchanger(fakes)[0].exchange(handle("gcs")).credentials

    assert credentials.provider == "gcp"
    assert credentials.principal == GCP_SA
    assert credentials.values["access_token"].startswith("ya29.")
    remaining = (credentials.expires_at - datetime.now(timezone.utc)).total_seconds()
    assert 500 < remaining <= 601
    (_, sts), (_, iam) = fakes.requests
    assert sts["audience"] == GCP_PROVIDER
    assert sts["requested_token_type"] == "urn:ietf:params:oauth:token-type:access_token"
    assert iam == {"account": GCP_SA, "scope": ["https://www.googleapis.com/auth/cloud-platform"], "lifetime": "600s"}


def test_azure_exchange_presents_the_token_as_client_assertion():
    fakes = clouds()
    credentials = exchanger(fakes)[0].exchange(handle("blob")).credentials

    assert credentials.provider == "azure"
    assert credentials.principal == CLIENT
    assert credentials.values["token_type"] == "Bearer"
    remaining = (credentials.expires_at - datetime.now(timezone.utc)).total_seconds()
    assert 3500 < remaining <= 3600
    assert fakes.requests[0][1]["client_id"] == CLIENT
    assert fakes.requests[0][1]["scope"] == "https://storage.azure.com/.default"


# ── refusals: audience, expiry, denial ───────────────────────────────────────

def test_wrong_audience_is_refused_by_aws():
    fakes = clouds(aws_roles={ROLE: AwsRoleTrust("https://other.example.com", ("finance/daily-ledger",))})

    with pytest.raises(ExchangeError, match="InvalidIdentityToken: Incorrect token audience") as caught:
        exchanger(fakes)[0].exchange(handle("s3"))
    assert caught.value.denied
    assert caught.value.code == "InvalidIdentityToken"


def test_wrong_audience_is_refused_by_google():
    fakes = clouds(gcp_providers={GCP_PROVIDER: GcpProviderTrust(("https://elsewhere",), {})})

    with pytest.raises(ExchangeError, match="invalid_grant: The audience in ID Token"):
        exchanger(fakes)[0].exchange(handle("gcs"))


def test_wrong_audience_is_refused_by_entra():
    fakes = clouds(azure_apps={(TENANT, CLIENT): [
        AzureFederatedCredential(ISSUER, "finance/daily-ledger", audience="api://other")]})

    with pytest.raises(ExchangeError, match="AADSTS700212") as caught:
        exchanger(fakes)[0].exchange(handle("blob"))
    assert caught.value.code == "AADSTS700212"


def test_a_token_that_expired_while_waiting_is_not_presented():
    fakes = clouds()
    stale = handle("s3", issued_at=time.time() - 3600)

    with pytest.raises(ExchangeError, match="expired before the run started") as caught:
        exchanger(fakes)[0].exchange(stale)
    assert caught.value.code == "ExpiredBeforeExchange"
    assert fakes.requests == []


@pytest.mark.parametrize("profile, message", [
    ("s3", "ExpiredTokenException"),
    ("gcs", "invalid_grant: Token is expired"),
    ("blob", "AADSTS700024"),
])
def test_expired_token_is_refused_by_the_cloud(profile, message):
    # The Agent's clock is behind, so it presents a token the cloud has
    # already seen expire: the cloud's refusal is what the run reports.
    issued_at = time.time() - 3600
    test_exchanger, _ = exchanger(clouds(), clock=lambda: issued_at + 10)

    with pytest.raises(ExchangeError, match=message):
        test_exchanger.exchange(handle(profile, issued_at=issued_at))


def test_subject_outside_the_trust_policy_is_denied_by_aws():
    with pytest.raises(ExchangeError, match="AccessDenied") as caught:
        exchanger()[0].exchange(handle("s3", project="marketing"))
    assert caught.value.denied
    assert caught.value.status == 403


def test_role_without_tag_session_permission_is_denied():
    configuration = profiles(s3={"provider": "aws", "environments": ["prod"], "role_arn": ROLE,
                                 "duration_seconds": 900, "sts_endpoint": FAKE + "/aws", "session_tags": False})

    with pytest.raises(ExchangeError, match="sts:TagSession"):
        exchanger()[0].exchange(handle("s3", configuration))


def test_service_account_impersonation_can_be_denied():
    fakes = clouds(gcp_providers={GCP_PROVIDER: GcpProviderTrust(("https:" + GCP_PROVIDER,), {GCP_SA: ()})})

    with pytest.raises(ExchangeError, match="PERMISSION_DENIED") as caught:
        exchanger(fakes)[0].exchange(handle("gcs"))
    assert caught.value.code == "PERMISSION_DENIED"


def test_entra_subject_mismatch_is_denied():
    fakes = clouds(azure_apps={(TENANT, CLIENT): [AzureFederatedCredential(ISSUER, "finance/other-job")]})

    with pytest.raises(ExchangeError, match="AADSTS700213"):
        exchanger(fakes)[0].exchange(handle("blob"))


def test_forged_token_fails_signature_verification():
    # nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
    other = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    forged = ExchangeIdentityProvider(profiles(), OidcTokenIssuer(ISSUER, other)).mint(
        IdentityRequest(identity_ref="oidc-exchange:s3", target_environment_id="prod", project_id="finance",
                        agent_id="a", job_id="daily-ledger", run_id=RUN_ID),
        datetime.now(timezone.utc),
    ).credential_handle

    with pytest.raises(ExchangeError, match="InvalidIdentityToken: unknown signing key"):
        exchanger()[0].exchange(forged)


# ── what the Agent itself refuses ────────────────────────────────────────────

def test_endpoints_outside_the_policy_are_never_contacted():
    test_exchanger = IdentityExchanger(transport=FakeTransport(clouds()), endpoint_policy=EndpointPolicy())

    with pytest.raises(ExchangeError, match="not allowed on this Agent"):
        test_exchanger.exchange(handle("s3"))


def test_default_policy_allows_the_public_cloud_endpoints():
    policy = EndpointPolicy()
    for url in (
        "https://sts.amazonaws.com/", "https://sts.eu-west-1.amazonaws.com/",
        "https://sts.googleapis.com/v1/token", "https://iamcredentials.googleapis.com/v1/x",
        "https://login.microsoftonline.com/t/oauth2/v2.0/token",
    ):
        policy.check(url)
    for url in ("http://sts.amazonaws.com/", "https://sts.amazonaws.com.evil.example/",
                "https://sts.amazonaws.com:8443/", "https://login.microsoftonline.com.evil/"):
        with pytest.raises(ExchangeError):
            policy.check(url)


def test_endpoint_policy_refuses_plain_http_off_loopback():
    with pytest.raises(ValueError, match="https"):
        EndpointPolicy(["http://sts.internal.example"])


def test_loopback_http_endpoints_need_the_development_flag(monkeypatch):
    monkeypatch.delenv("ARTIO_ALLOW_LOOPBACK_HTTP")
    for value in (None, "0", "true"):
        if value is not None:
            monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", value)
        with pytest.raises(ValueError, match="ARTIO_ALLOW_LOOPBACK_HTTP=1"):
            EndpointPolicy([FAKE])
        with pytest.raises(ValueError, match="ARTIO_ALLOW_LOOPBACK_HTTP=1"):
            validate_issuer_url("http://127.0.0.1:8080")
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    EndpointPolicy([FAKE])
    assert validate_issuer_url("http://127.0.0.1:8080") == "http://127.0.0.1:8080"


def test_upstream_token_file_must_be_allowed(tmp_path):
    token_file = tmp_path / "token"
    spec = dict(decode_handle(handle("s3"))[0])
    upstream_token = decode_handle(handle("s3"))[1]
    token_file.write_text(upstream_token)
    spec["token_file"] = str(token_file)
    upstream = encode_spec_handle(spec)

    with pytest.raises(ExchangeError, match="not allowed on this Agent"):
        exchanger()[0].exchange(upstream)
    result = exchanger(token_files=[str(token_file)])[0].exchange(upstream)
    assert result.credentials.provider == "aws"


def test_credentials_that_outlive_the_request_are_refused():
    class Generous(FakeTransport):
        def post(self, url, headers, body):
            response = super().post(url, headers, body)
            # A century later than asked for.
            return HttpResponse(response.status, response.body.replace(b"<Expiration>20", b"<Expiration>21"))

    test_exchanger = IdentityExchanger(transport=Generous(clouds()), endpoint_policy=EndpointPolicy([FAKE]))
    with pytest.raises(ExchangeError, match="outlive"):
        test_exchanger.exchange(handle("s3"))


def test_unreachable_endpoint_is_an_exchange_error():
    class Down:
        def post(self, url, headers, body):
            raise OSError("connection refused")

    with pytest.raises(ExchangeError, match="unreachable"):
        IdentityExchanger(transport=Down(), endpoint_policy=EndpointPolicy([FAKE])).exchange(handle("s3"))


def test_garbage_handle_is_refused():
    with pytest.raises(ExchangeError):
        exchanger()[0].exchange("oidc-exchange:jwt:not-a-token")


def test_echoed_tokens_are_redacted_from_errors_and_logs(caplog):
    test_handle = handle("s3")
    token = decode_handle(test_handle)[1]

    class Echo:
        def post(self, url, headers, body):
            return HttpResponse(400, (
                "<ErrorResponse><Error><Code>InvalidIdentityToken</Code><Message>bad token {}</Message>"
                "</Error></ErrorResponse>".format(token)).encode())

    with caplog.at_level(logging.INFO, logger="artio-orchestra.identity.exchange"):
        with pytest.raises(ExchangeError) as caught:
            IdentityExchanger(transport=Echo(), endpoint_policy=EndpointPolicy([FAKE])).exchange(test_handle)
    assert token not in str(caught.value)
    assert token[:40] not in json.dumps([r.__dict__ for r in caplog.records], default=str)


def test_every_exchange_is_audited_without_secrets(caplog):
    with caplog.at_level(logging.INFO, logger="artio-orchestra.identity.exchange"):
        result = exchanger()[0].exchange(handle("s3"))
        with pytest.raises(ExchangeError):
            exchanger(clouds(aws_roles={}))[0].exchange(handle("s3"))

    succeeded, failed = [r for r in caplog.records if r.getMessage() in (
        "identity exchange succeeded", "identity exchange failed")]
    assert succeeded.outcome == "success"
    assert succeeded.principal == ROLE
    assert succeeded.run_id == RUN_ID
    assert succeeded.project_id == "finance"
    assert succeeded.expires_at == result.credentials.expires_at.isoformat()
    assert failed.outcome == "failure"
    assert failed.code == "AccessDenied"
    logged = json.dumps([r.__dict__ for r in caplog.records], default=str)
    for secret in result.credentials.values.values():
        assert secret not in logged
    assert "eyJ" not in logged


# ── delivery to the run ──────────────────────────────────────────────────────

def plan(identity_ref, mode=ExecutionMode.LOCAL_POD, timeout=None):
    now = datetime(2026, 12, 13, 9, 0, tzinfo=timezone.utc)
    work = WorkDispatch(
        envelope=Envelope(
            message_id=str(uuid4()), correlation_id=str(uuid4()), message_type=MessageType.WORK_DISPATCH,
            timestamp=now, source="master", target="agent-a", project_id="finance", tenant_id="xogta",
        ),
        child_airflow_ref="finance-child", environment="production", job_id="daily-ledger", job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON, target_environment_ref="prod", execution_mode=mode,
            image="registry.example/ledger:1" if mode is ExecutionMode.LOCAL_POD else None,
            target_ref={} if mode is ExecutionMode.LOCAL_POD else {"cluster": "x"},
            command=["python", "-m", "ledger"], runtime_identity_ref=identity_ref,
        ),
        trigger_context=TriggerContext(trigger_type=TriggerType.EVENT, triggered_at=now),
        timeout_seconds=timeout,
    )
    return GenericDagInterpreter().interpret(work)


def factory(tmp_path, fakes=None):
    return CloudCredentialSessionFactory(exchanger(fakes)[0], root=tmp_path / "creds")


def test_aws_credentials_reach_the_run_as_private_files(tmp_path):
    session = factory(tmp_path).open(plan(handle("s3")))
    environment = session.plan.environment

    credentials_file = Path(environment["AWS_SHARED_CREDENTIALS_FILE"])
    assert stat.S_IMODE(credentials_file.stat().st_mode) == 0o600
    assert stat.S_IMODE(credentials_file.parent.stat().st_mode) == 0o700
    text = credentials_file.read_text()
    assert "[artio-orchestra]" in text and "aws_session_token = FAKE-SESSION-TOKEN-" in text
    assert "region = eu-west-1" in Path(environment["AWS_CONFIG_FILE"]).read_text()
    assert environment["AWS_PROFILE"] == "artio-orchestra"
    assert environment["AWS_REGION"] == "eu-west-1"
    for shadowed in ("AWS_ACCESS_KEY_ID", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN"):
        assert environment[shadowed] == ""
    summary = json.loads(Path(environment["ARTIO_ORCHESTRA_CLOUD_CREDENTIALS_FILE"]).read_text())
    assert summary["provider"] == "aws" and summary["expires_at"].endswith("Z")
    assert environment["ARTIO_ORCHESTRA_CLOUD_CREDENTIALS_EXPIRES_AT"] == summary["expires_at"]
    # No credential and no token in the environment.
    assert not any("FAKE" in value or "eyJ" in value for value in environment.values())

    session.close()
    assert not credentials_file.parent.exists()
    session.close()


def test_gcp_and_azure_tokens_reach_the_run_as_files(tmp_path):
    gcp = factory(tmp_path).open(plan(handle("gcs")))
    azure = factory(tmp_path).open(plan(handle("blob")))

    assert Path(gcp.plan.environment["CLOUDSDK_AUTH_ACCESS_TOKEN_FILE"]).read_text().startswith("ya29.")
    assert gcp.plan.environment["ARTIO_ORCHESTRA_GCP_ACCESS_TOKEN_FILE"] == gcp.plan.environment[
        "CLOUDSDK_AUTH_ACCESS_TOKEN_FILE"]
    assert Path(azure.plan.environment["ARTIO_ORCHESTRA_AZURE_ACCESS_TOKEN_FILE"]).read_text()
    assert azure.plan.environment["ARTIO_ORCHESTRA_CLOUD_PROVIDER"] == "azure"
    gcp.close()
    azure.close()


def test_a_preemption_fallback_exchanges_again_while_the_token_lives(tmp_path):
    fakes = clouds()
    test_factory = factory(tmp_path, fakes)
    first = test_factory.open(plan(handle("s3")))
    first.close()

    second = test_factory.open(first.plan)

    assert second.provider == "aws"
    assert Path(second.plan.environment["AWS_SHARED_CREDENTIALS_FILE"]).exists()
    assert len(fakes.requests) == 2
    second.close()


def test_failed_exchange_leaves_nothing_behind(tmp_path):
    with pytest.raises(ExchangeError):
        factory(tmp_path, clouds(aws_roles={})).open(plan(handle("s3")))

    assert list((tmp_path / "creds").iterdir()) == []


def test_remote_execution_cannot_receive_exchanged_credentials(tmp_path):
    with pytest.raises(ValueError, match="LOCAL_POD"):
        factory(tmp_path).open(plan(handle("s3"), mode=ExecutionMode.REMOTE))


def test_other_handles_are_left_to_other_factories(tmp_path):
    class Marker:
        def open(self, execution_plan):
            return "vault-session" if execution_plan.runtime_identity_ref.startswith("vault-wrap:") else None

    composite = CompositeCredentialSessionFactory(factory(tmp_path), Marker())

    assert composite.open(plan("irsa:finance")) is None
    assert composite.open(plan("vault-wrap:abc")) == "vault-session"
    assert composite.open(plan(handle("s3"))).provider == "aws"


def test_an_agent_without_the_exchange_fails_such_runs_closed():
    from artio_orchestra_agent.runtime_credentials import ExchangeDisabledSessionFactory

    refusing = CompositeCredentialSessionFactory(ExchangeDisabledSessionFactory(), None)
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ENABLED"):
        refusing.open(plan(handle("s3")))
    assert refusing.open(plan("irsa:finance")) is None


def test_a_run_longer_than_its_credentials_is_warned_about(tmp_path, caplog):
    with caplog.at_level(logging.WARNING, logger="artio_orchestra_agent.runtime_credentials"):
        factory(tmp_path).open(plan(handle("s3"), timeout=7200)).close()

    assert "may outlive its aws credentials" in caplog.text


def test_settings_enable_the_exchange_explicitly(tmp_path):
    from artio_orchestra_agent.app import AgentSettings

    base = {
        "ARTIO_ORCHESTRA_AGENT_ID": "a", "ARTIO_ORCHESTRA_TENANT_ID": "t", "ARTIO_ORCHESTRA_PROJECT_ID": "p",
        "ARTIO_ORCHESTRA_CHILD_AIRFLOW_REF": "c", "ARTIO_ORCHESTRA_REPOSITORY_ROOT": str(tmp_path),
        "ARTIO_ORCHESTRA_TRANSPORT": "postgres", "ARTIO_ORCHESTRA_BUS_DATABASE": "postgresql://x/y",
    }
    assert AgentSettings.from_environment(base).identity_exchange is False
    settings = AgentSettings.from_environment({
        **base,
        "ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ENABLED": "true",
        "ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ALLOWED_ENDPOINTS": "https://sts.vpce.example.com, http://127.0.0.1:8443",
        "ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_TOKEN_FILES": "/var/run/secrets/tokens/aws",
        "ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_DIRECTORY": str(tmp_path / "x"),
    })
    assert settings.identity_exchange is True
    assert settings.identity_exchange_allowed_endpoints == ("https://sts.vpce.example.com", "http://127.0.0.1:8443")
    assert settings.identity_exchange_token_files == ("/var/run/secrets/tokens/aws",)
    with pytest.raises(ValueError, match="true or false"):
        AgentSettings.from_environment({**base, "ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ENABLED": "yes"})


def test_spec_replacement_is_not_possible_for_issued_tokens():
    # The exchange description travels inside the signed token: a handle
    # whose token was edited to name another role is refused by the cloud.
    token = decode_handle(handle("s3"))[1]
    header, payload, signature = token.split(".")
    claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    claims["artio_exchange"]["role_arn"] = "arn:aws:iam::123456789012:role/admin"
    edited = base64.urlsafe_b64encode(json.dumps(claims).encode()).rstrip(b"=").decode()
    fakes = clouds(aws_roles={"arn:aws:iam::123456789012:role/admin": AwsRoleTrust(
        "sts.amazonaws.com", ("finance/daily-ledger",))})

    with pytest.raises(ExchangeError, match="invalid signature"):
        exchanger(fakes)[0].exchange("oidc-exchange:jwt:" + ".".join((header, edited, signature)))
