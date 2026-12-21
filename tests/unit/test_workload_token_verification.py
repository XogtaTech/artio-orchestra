"""Pentest 2026-12-21, finding E-2: the Agent verifies a run's workload token
before it uses any claim, binds it to the run it was dispatched with, and
refuses a token it has already delivered to another dispatch.

Before: the Agent read the token's claims without checking the signature, so
an unsigned handle (``alg: none``, attacker's claims) was written to the run's
token file and audit-logged as "delivered" with the attacker's subject, run
and purpose; a genuine token for one run was delivered to any other; and a
token could be delivered any number of times.
"""

import base64
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

from artio_orchestra_agent import GenericDagInterpreter, WorkloadTokenSessionFactory
from artio_orchestra_agent.runtime_credentials import (
    CloudCredentialSessionFactory,
    InMemoryTokenReplayCache,
    PostgresTokenReplayCache,
    WorkloadTokenVerifier,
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
    ExchangeConfiguration,
    ExchangeIdentityProvider,
    IdentityRequest,
    OidcTokenIssuer,
    workload_identity_broker,
)
from artio_orchestra_identity.exchange import HANDLE_TOKEN_PREFIX, decode_handle

# nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
# nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
STRANGER = rsa.generate_private_key(public_exponent=65537, key_size=2048)
ISSUER = "https://orchestra.example.com/oidc"
NOW = datetime(2026, 12, 13, 9, 0, tzinfo=timezone.utc)
RUN = "2f9c3b1e-7d8a-5c11-9a62-0d0c7e1f4b21"
ATTEMPT = RUN + "-a0"
AGENT = "cards-agent-a"


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def mint(key=KEY, **changes):
    configuration = ExchangeConfiguration.parse({"profiles": {
        "reveal-chargeback": {
            "provider": "artio-vault", "environments": ["prod-eks"], "projects": ["cards"],
            "purpose": "chargeback", "token_ttl_seconds": 900,
        },
        "s3": {"provider": "aws", "environments": ["prod-eks"],
               "role_arn": "arn:aws:iam::123456789012:role/x"},
    }})
    clock = lambda: NOW.timestamp()  # noqa: E731
    broker = workload_identity_broker(
        clock=lambda: datetime.fromtimestamp(clock(), tz=timezone.utc),
        exchange_provider=ExchangeIdentityProvider(configuration, OidcTokenIssuer(ISSUER, key, clock=clock)),
    )
    values = dict(
        identity_ref="oidc-exchange:reveal-chargeback", target_environment_id="prod-eks", project_id="cards",
        agent_id=AGENT, job_id="reveal-disputes", run_id=RUN, attempt_id=ATTEMPT,
    )
    values.update(changes)
    return broker.mint(IdentityRequest(**values), lambda request: True).credential_handle


def unsigned_handle(**claims):
    payload = {
        "iss": ISSUER, "sub": "attacker/evil", "aud": ["artio-custody"], "iat": NOW.timestamp(),
        "nbf": NOW.timestamp(), "exp": NOW.timestamp() + 900, "jti": "forged-jti", "project": "cards",
        "job": "reveal-disputes", "run_id": RUN, "attempt_id": ATTEMPT, "environment": "prod-eks",
        "agent": AGENT, "artio_purpose": "attacker-purpose",
        "artio_exchange": {"v": 1, "provider": "artio-vault"},
    }
    payload.update(claims)
    header = _b64(json.dumps({"alg": "none", "typ": "JWT"}).encode())
    return HANDLE_TOKEN_PREFIX + "{}.{}.{}".format(header, _b64(json.dumps(payload).encode()), _b64(b"sig"))


def plan(handle, message_id=None, run=RUN, attempt=ATTEMPT, job="reveal-disputes", project="cards"):
    work = WorkDispatch(
        envelope=Envelope(
            message_id=message_id or str(uuid4()), correlation_id=str(uuid4()),
            message_type=MessageType.WORK_DISPATCH, timestamp=NOW, source="master", target=AGENT,
            project_id=project, tenant_id="xogta",
        ),
        child_airflow_ref="cards-child", environment="production", job_id=job, job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON, target_environment_ref="prod-eks",
            execution_mode=ExecutionMode.LOCAL_POD, image="registry.example/reveal:1", target_ref={},
            command=["python", "-m", "reveal"], runtime_identity_ref=handle,
        ),
        trigger_context=TriggerContext(trigger_type=TriggerType.EVENT, triggered_at=NOW),
        schedule_instance_id=run, attempt_id=attempt,
    )
    return GenericDagInterpreter().interpret(work)


def verifier(replay=None, keys=None, agent=AGENT):
    return WorkloadTokenVerifier(
        ISSUER, keys or [KEY.public_key()], agent, replay or InMemoryTokenReplayCache(),
        clock=lambda: NOW.timestamp() + 10,
    )


def factory(tmp_path, token_verifier=None):
    return WorkloadTokenSessionFactory(
        root=tmp_path / "tokens", clock=lambda: NOW + timedelta(seconds=10),
        verifier=token_verifier if token_verifier is not None else verifier(),
    )


def _delivered(tmp_path):
    root = tmp_path / "tokens"
    return list(root.iterdir()) if root.exists() else []


def test_a_genuine_token_for_this_run_is_delivered(tmp_path):
    handle = mint()
    session = factory(tmp_path).open(plan(handle))

    assert Path(session.plan.environment["ARTIO_REVEAL_TOKEN_FILE"]).read_text() == decode_handle(handle)[1]
    assert session.purpose == "chargeback"
    session.close()


def test_an_unsigned_handle_is_refused_delivered_nowhere_and_its_claims_never_logged(tmp_path, caplog):
    with caplog.at_level(logging.DEBUG):
        with pytest.raises(ValueError, match="signature|algorithm"):
            factory(tmp_path).open(plan(unsigned_handle()))

    assert _delivered(tmp_path) == []
    assert "attacker" not in caplog.text
    logged = json.dumps([record.__dict__ for record in caplog.records], default=str)
    assert "attacker" not in logged and "forged-jti" not in logged
    (refused,) = [r for r in caplog.records if r.getMessage() == "vault workload token refused"]
    assert refused.outcome == "failure"
    assert getattr(refused, "jti", None) is None and getattr(refused, "subject", None) is None


def test_a_token_signed_by_another_key_is_refused(tmp_path):
    with pytest.raises(ValueError, match="signing key|signature"):
        factory(tmp_path).open(plan(mint(key=STRANGER)))
    assert _delivered(tmp_path) == []


def test_a_tampered_payload_is_refused(tmp_path):
    handle = mint()
    header, payload, signature = handle[len(HANDLE_TOKEN_PREFIX):].split(".")
    claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    claims["artio_purpose"] = "everything"
    forged = HANDLE_TOKEN_PREFIX + ".".join((header, _b64(json.dumps(claims).encode()), signature))

    with pytest.raises(ValueError, match="signature"):
        factory(tmp_path).open(plan(forged))


@pytest.mark.parametrize("field, value", [
    ("run", "another-run"), ("attempt", "another-attempt"), ("job", "another-job"),
])
def test_a_genuine_token_is_refused_for_a_run_it_was_not_minted_for(tmp_path, field, value):
    with pytest.raises(ValueError, match="minted for"):
        factory(tmp_path).open(plan(mint(), **{field: value}))
    assert _delivered(tmp_path) == []


def test_a_token_minted_for_another_agent_is_refused(tmp_path):
    with pytest.raises(ValueError, match="minted for"):
        factory(tmp_path, verifier(agent="cards-agent-b")).open(plan(mint()))


def test_a_token_is_delivered_to_one_dispatch_only(tmp_path):
    handle = mint()
    shared = verifier()
    message = str(uuid4())
    first = factory(tmp_path, shared).open(plan(handle, message_id=message))
    # The same dispatch again (a spot-preemption fallback) is the same run.
    again = factory(tmp_path, shared).open(plan(handle, message_id=message))
    first.close()
    again.close()

    with pytest.raises(ValueError, match="already delivered"):
        factory(tmp_path, shared).open(plan(handle, message_id=str(uuid4())))


def test_an_agent_without_the_issuer_keys_refuses_workload_tokens(tmp_path):
    unverifying = WorkloadTokenSessionFactory(root=tmp_path / "tokens", clock=lambda: NOW)

    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE"):
        unverifying.open(plan(mint()))


def test_a_forged_cloud_handle_is_refused_before_any_exchange(tmp_path):
    class Exchanger:
        called = False

        def exchange(self, handle):
            Exchanger.called = True
            raise AssertionError("must not be reached")

    forged = unsigned_handle(artio_exchange={"v": 1, "provider": "aws", "role_arn": "arn:aws:iam::1:role/y"})
    cloud = CloudCredentialSessionFactory(Exchanger(), root=tmp_path / "cloud", verifier=verifier())

    with pytest.raises(ValueError, match="signature|algorithm"):
        cloud.open(plan(forged))
    assert Exchanger.called is False


def test_the_replay_cache_is_shared_through_postgres_and_bounded_by_expiry(postgres_dsn):
    first_replica = PostgresTokenReplayCache(postgres_dsn)
    second_replica = PostgresTokenReplayCache(postgres_dsn)
    try:
        expires = NOW + timedelta(minutes=15)
        jti = str(uuid4())
        first_replica.claim(jti, "message-1", expires, now=NOW)
        second_replica.claim(jti, "message-1", expires, now=NOW)  # the same dispatch: allowed
        with pytest.raises(ValueError, match="already delivered"):
            second_replica.claim(jti, "message-2", expires, now=NOW)
        # Expired entries are purged: the table does not grow without bound.
        old = str(uuid4())
        first_replica.claim(old, "message-3", NOW - timedelta(hours=2), now=NOW - timedelta(hours=3))
        first_replica.claim(str(uuid4()), "message-4", expires, now=NOW)
        assert first_replica.contains(old) is False
        assert first_replica.contains(jti) is True
    finally:
        first_replica.close()
        second_replica.close()


def test_the_agent_reads_the_issuer_keys_from_its_settings(tmp_path):
    from artio_orchestra_agent.app import AgentSettings
    from cryptography.hazmat.primitives import serialization

    keys = tmp_path / "public-keys.pem"
    keys.write_bytes(KEY.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo))
    base = {
        "ARTIO_ORCHESTRA_AGENT_ID": AGENT, "ARTIO_ORCHESTRA_TENANT_ID": "t", "ARTIO_ORCHESTRA_PROJECT_ID": "p",
        "ARTIO_ORCHESTRA_CHILD_AIRFLOW_REF": "c", "ARTIO_ORCHESTRA_REPOSITORY_ROOT": str(tmp_path),
        "ARTIO_ORCHESTRA_TRANSPORT": "postgres", "ARTIO_ORCHESTRA_BUS_DATABASE": "postgresql://x/y",
        "ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ENABLED": "true",
    }
    settings = AgentSettings.from_environment({
        **base,
        "ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL": ISSUER,
        "ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE": str(keys),
    })
    assert settings.identity_issuer_url == ISSUER
    assert settings.identity_issuer_public_keys == keys
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL"):
        AgentSettings.from_environment({**base, "ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE": str(keys)})


def test_the_replica_table_is_in_the_agent_journal_and_its_grants():
    from artio_orchestra_kafka.postgres_schema import AGENT_JOURNAL

    assert "agent_workload_tokens" in dict(AGENT_JOURNAL)
    grants = (Path(__file__).parents[2] / "deploy/postgres/bus-agent-grants.sql").read_text()
    assert "agent_workload_tokens" in grants
