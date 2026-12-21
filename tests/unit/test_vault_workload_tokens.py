"""Vault workload tokens: the ``artio-vault`` exchange profile, minted on the
Master and delivered by the Agent to the run as a file the Artio engines read
(ARTIO_REVEAL_TOKEN_FILE). See docs/design/identity-exchange.md."""

import json
import logging
import stat
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from uuid import uuid4
from pathlib import Path

import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

from artio_orchestra_agent import (
    AirflowTaskAdapter,
    CloudCredentialSessionFactory,
    CompositeCredentialSessionFactory,
    GenericDagInterpreter,
    WorkloadTokenSessionFactory,
)
from artio_orchestra_agent.runtime_credentials import (
    ExchangeDisabledSessionFactory,
    InMemoryTokenReplayCache,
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
    ExchangeConfigurationError,
    ExchangeIdentityProvider,
    IdentityExchanger,
    IdentityRequest,
    OidcTokenIssuer,
    workload_identity_broker,
)
from artio_orchestra_identity.exchange import SPEC_CLAIM, decode_handle
from artio_orchestra_identity.oidc_issuer import discovery_document, jwks_document, unverified_claims
from artio_orchestra_master.auth import JwksJwtAuthenticator


# nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
ISSUER = "https://orchestra.example.com/oidc"
NOW = datetime(2026, 12, 13, 9, 0, tzinfo=timezone.utc)
RUN = "2f9c3b1e-7d8a-5c11-9a62-0d0c7e1f4b21"


def configuration(**overrides):
    profiles = {
        "reveal-chargeback": {
            "provider": "artio-vault",
            "environments": ["prod-eks"],
            "projects": ["cards"],
            "purpose": "chargeback",
            "token_ttl_seconds": 900,
        },
        "vault-any": {"provider": "artio-vault", "environments": ["prod-eks"]},
    }
    profiles.update(overrides)
    return ExchangeConfiguration.parse({"profiles": profiles})


def mint(identity_ref="oidc-exchange:reveal-chargeback", clock=None, config=None, **changes):
    clock = clock or (lambda: NOW.timestamp())
    broker = workload_identity_broker(
        clock=lambda: datetime.fromtimestamp(clock(), tz=timezone.utc),
        exchange_provider=ExchangeIdentityProvider(config or configuration(), OidcTokenIssuer(ISSUER, KEY, clock=clock)),
    )
    values = dict(
        identity_ref=identity_ref, target_environment_id="prod-eks", project_id="cards",
        agent_id="cards-agent-a", job_id="reveal-disputes", run_id=RUN, attempt_id=RUN + "-a0",
    )
    values.update(changes)
    return broker.mint(IdentityRequest(**values), lambda request: True)


# ── profiles ─────────────────────────────────────────────────────────────────

def test_vault_profile_defaults_to_both_vault_audiences():
    profile = configuration().profiles["vault-any"]

    assert profile.provider == "artio-vault"
    assert profile.audience == ("artio-custody", "artio-keyring")
    assert profile.purpose is None
    assert profile.subject_granularity == "job"
    assert profile.token_ttl_seconds == 300
    assert profile.principal == "artio-vault"
    assert configuration().profiles["reveal-chargeback"].principal == "artio-vault:chargeback"


def test_vault_profile_takes_one_audience_or_a_list():
    one = configuration(v={"provider": "artio-vault", "environments": ["e"], "audience": "artio-custody"})
    listed = configuration(v={"provider": "artio-vault", "environments": ["e"], "audience": ["artio-keyring"]})

    assert one.profiles["v"].audience == ("artio-custody",)
    assert listed.profiles["v"].audience == ("artio-keyring",)


@pytest.mark.parametrize("profile, message", [
    ({"provider": "artio-vault", "environments": ["e"], "purpose": "Chargeback"}, "purpose must match"),
    ({"provider": "artio-vault", "environments": ["e"], "purpose": "-x"}, "purpose must match"),
    ({"provider": "artio-vault", "environments": ["e"], "purpose": "x" * 65}, "purpose must match"),
    ({"provider": "artio-vault", "environments": ["e"], "purpose": 7}, "purpose must match"),
    ({"provider": "artio-vault", "environments": ["e"], "audience": []}, "audience"),
    ({"provider": "artio-vault", "environments": ["e"], "audience": ["a", "a"]}, "twice"),
    ({"provider": "artio-vault", "environments": ["e"], "audience": ["a", ""]}, "audience"),
    ({"provider": "artio-vault", "environments": ["e"], "token_ttl_seconds": 7200}, "token_ttl_seconds"),
    ({"provider": "artio-vault", "environments": ["e"], "token_source": "file:/t"}, "token_source"),
    ({"provider": "artio-vault", "environments": ["e"], "session_tags": True}, "session_tags"),
    ({"provider": "artio-vault", "environments": ["e"], "role_arn": "arn:aws:iam::123456789012:role/x"},
     "do not apply"),
    ({"provider": "artio-vault", "environments": ["e"], "purposes": "chargeback"}, "unknown keys"),
    ({"provider": "artio-vault", "purpose": "chargeback"}, "environments"),
    ({"provider": "aws", "environments": ["e"], "role_arn": "arn:aws:iam::123456789012:role/x",
      "purpose": "chargeback"}, "only to artio-vault"),
    ({"provider": "aws", "environments": ["e"], "role_arn": "arn:aws:iam::123456789012:role/x",
      "audience": ["a", "b"]}, "audience"),
])
def test_invalid_vault_profiles_are_refused(profile, message):
    with pytest.raises(ExchangeConfigurationError, match=message):
        ExchangeConfiguration.parse({"profiles": {"bad": profile}})


def test_vault_profiles_need_the_issuer():
    with pytest.raises(ExchangeConfigurationError, match="need the identity issuer"):
        ExchangeIdentityProvider(configuration())


# ── minting ──────────────────────────────────────────────────────────────────

def test_vault_token_carries_the_run_audiences_and_purpose():
    lease = mint()
    spec, token = decode_handle(lease.credential_handle)
    claims = unverified_claims(token)

    assert lease.credential_handle.startswith("oidc-exchange:jwt:")
    assert set(claims) == {
        "iss", "sub", "aud", "iat", "nbf", "exp", "jti", "project", "job", "run_id", "attempt_id",
        "environment", "agent", "artio_purpose", SPEC_CLAIM,
    }
    assert claims["iss"] == ISSUER
    assert claims["sub"] == "cards/reveal-disputes"
    assert claims["aud"] == ["artio-custody", "artio-keyring"]
    assert claims["exp"] - claims["iat"] == 900
    assert claims["nbf"] == claims["iat"] == int(NOW.timestamp())
    assert (claims["project"], claims["job"], claims["run_id"]) == ("cards", "reveal-disputes", RUN)
    assert claims["attempt_id"] == RUN + "-a0"
    assert (claims["environment"], claims["agent"]) == ("prod-eks", "cards-agent-a")
    assert claims["artio_purpose"] == "chargeback"
    # Only enough for the Agent to recognise the token; no cloud target.
    assert claims[SPEC_CLAIM] == {"v": 1, "provider": "artio-vault"}
    assert spec["provider"] == "artio-vault"
    assert "exchange-provider:artio-vault" in lease.scopes
    assert lease.expires_at == datetime.fromtimestamp(claims["exp"], tz=timezone.utc)


def test_vault_token_without_purpose_or_with_one_audience():
    claims = unverified_claims(decode_handle(mint("oidc-exchange:vault-any").credential_handle)[1])
    assert "artio_purpose" not in claims
    assert claims["exp"] - claims["iat"] == 300

    single = configuration(v={"provider": "artio-vault", "environments": ["prod-eks"], "audience": "artio-custody",
                              "subject": "project"})
    claims = unverified_claims(decode_handle(mint("oidc-exchange:v", config=single).credential_handle)[1])
    assert claims["aud"] == "artio-custody"
    assert claims["sub"] == "cards"


def test_vault_token_ttl_never_exceeds_the_lease_request():
    claims = unverified_claims(decode_handle(mint(ttl_seconds=120).credential_handle)[1])
    assert claims["exp"] - claims["iat"] == 120


def test_vault_profile_scope_is_enforced():
    with pytest.raises(PermissionError, match="project payments"):
        mint(project_id="payments")
    with pytest.raises(PermissionError, match="environment dev-eks"):
        mint(target_environment_id="dev-eks")


def test_vault_token_verifies_against_the_jwks_for_each_vault():
    token = decode_handle(mint().credential_handle)[1]
    for audience in ("artio-custody", "artio-keyring"):
        principal = JwksJwtAuthenticator(
            ISSUER + "/.well-known/jwks.json", ISSUER, audience,
            clock=lambda: NOW.timestamp() + 10, fetch=lambda url: jwks_document([KEY.public_key()]),
        ).authenticate("Bearer " + token)
        assert principal.subject == "cards/reveal-disputes"


def test_discovery_lists_the_purpose_claim():
    assert "artio_purpose" in discovery_document(ISSUER)["claims_supported"]


def test_issuer_accepts_one_or_several_audiences():
    issuer = OidcTokenIssuer(ISSUER, KEY, clock=lambda: NOW.timestamp())
    assert unverified_claims(issuer.issue("s", "a", 60).token)["aud"] == "a"
    assert unverified_claims(issuer.issue("s", ("a",), 60).token)["aud"] == "a"
    assert unverified_claims(issuer.issue("s", ["a", "b"], 60).token)["aud"] == ["a", "b"]
    for bad in ("", [], ["a", "a"], ["a", " "]):
        with pytest.raises(ValueError, match="audience"):
            issuer.issue("s", bad, 60)


def test_mint_is_audited_with_jti_subject_audience_and_purpose_never_the_token(caplog):
    with caplog.at_level(logging.INFO, logger="artio-orchestra.identity.exchange"):
        lease = mint()

    (record,) = [record for record in caplog.records if record.name == "artio-orchestra.identity.exchange"]
    token = decode_handle(lease.credential_handle)[1]
    assert record.outcome == "issued"
    assert record.provider == "artio-vault"
    assert record.subject == "cards/reveal-disputes"
    assert record.audience == ["artio-custody", "artio-keyring"]
    assert record.purpose == "chargeback"
    assert record.run_id == RUN
    assert record.jti == unverified_claims(token)["jti"]
    assert token not in json.dumps(record.__dict__, default=str)
    assert "eyJ" not in json.dumps(record.__dict__, default=str)


# ── delivery to the run ──────────────────────────────────────────────────────

def plan(identity_ref, mode=ExecutionMode.LOCAL_POD, timeout=None):
    work = WorkDispatch(
        envelope=Envelope(
            message_id=str(uuid4()), correlation_id=str(uuid4()), message_type=MessageType.WORK_DISPATCH,
            timestamp=NOW, source="master", target="cards-agent-a", project_id="cards", tenant_id="xogta",
        ),
        child_airflow_ref="cards-child", environment="production", job_id="reveal-disputes", job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON, target_environment_ref="prod-eks", execution_mode=mode,
            image="registry.example/reveal:1" if mode is ExecutionMode.LOCAL_POD else None,
            target_ref={} if mode is ExecutionMode.LOCAL_POD else {"cluster": "x"},
            command=["python", "-m", "reveal"], runtime_identity_ref=identity_ref,
        ),
        trigger_context=TriggerContext(trigger_type=TriggerType.EVENT, triggered_at=NOW),
        timeout_seconds=timeout,
        # The run the token was minted for: the Agent delivers it to no other.
        schedule_instance_id=RUN, attempt_id=RUN + "-a0",
    )
    return GenericDagInterpreter().interpret(work)


def factory(tmp_path, seconds_after_mint=10):
    return WorkloadTokenSessionFactory(
        root=tmp_path / "tokens", clock=lambda: NOW + timedelta(seconds=seconds_after_mint),
        verifier=WorkloadTokenVerifier(
            ISSUER, [KEY.public_key()], "cards-agent-a", InMemoryTokenReplayCache(),
            clock=lambda: NOW.timestamp() + seconds_after_mint,
        ),
    )


def test_token_reaches_the_run_as_a_private_file(tmp_path, caplog):
    handle = mint().credential_handle
    token = decode_handle(handle)[1]
    with caplog.at_level(logging.DEBUG):
        session = factory(tmp_path).open(plan(handle))
    environment = session.plan.environment

    token_file = Path(environment["ARTIO_REVEAL_TOKEN_FILE"])
    assert token_file.name == "token"
    assert token_file.read_text() == token
    assert stat.S_IMODE(token_file.stat().st_mode) == 0o600
    assert stat.S_IMODE(token_file.parent.stat().st_mode) == 0o700
    assert stat.S_IMODE((tmp_path / "tokens").stat().st_mode) == 0o700
    assert token_file.parent.parent == tmp_path / "tokens"
    assert environment["ARTIO_ORCHESTRA_WORKLOAD_TOKEN_EXPIRES_AT"] == "2026-12-13T09:15:00Z"
    assert session.purpose == "chargeback"
    # The token is in the file only: not in the environment, the arguments or a log.
    assert not any("eyJ" in value or token in value for value in environment.values())
    assert not any("eyJ" in value for value in session.plan.args)
    assert "eyJ" not in caplog.text and token not in caplog.text
    (delivered,) = [record for record in caplog.records if record.getMessage() == "vault workload token delivered"]
    assert delivered.name == "artio-orchestra.identity.exchange"
    assert (delivered.outcome, delivered.purpose, delivered.run_id) == ("success", "chargeback", RUN)
    assert delivered.jti == unverified_claims(token)["jti"]
    assert "eyJ" not in json.dumps(delivered.__dict__, default=str)

    session.close()
    assert not token_file.parent.exists()
    session.close()


def test_a_token_within_the_expiry_margin_is_refused(tmp_path):
    handle = mint().credential_handle

    with pytest.raises(ValueError, match="expired before the run started") as caught:
        factory(tmp_path, seconds_after_mint=900 - 3).open(plan(handle))
    assert "eyJ" not in str(caught.value)
    assert list((tmp_path / "tokens").iterdir()) == []


def test_remote_execution_cannot_receive_a_workload_token(tmp_path):
    with pytest.raises(ValueError, match="LOCAL_POD"):
        factory(tmp_path).open(plan(mint().credential_handle, mode=ExecutionMode.REMOTE))


def test_a_run_longer_than_its_token_is_warned_about(tmp_path, caplog):
    with caplog.at_level(logging.WARNING, logger="artio_orchestra_agent.runtime_credentials"):
        factory(tmp_path).open(plan(mint().credential_handle, timeout=7200)).close()

    assert "may outlive its vault workload token" in caplog.text


def test_cloud_handles_and_other_identities_pass_to_the_next_factory(tmp_path):
    cloud = configuration(s3={"provider": "aws", "environments": ["prod-eks"],
                              "role_arn": "arn:aws:iam::123456789012:role/x"})
    cloud_handle = mint("oidc-exchange:s3", config=cloud).credential_handle

    assert factory(tmp_path).open(plan(cloud_handle)) is None
    assert factory(tmp_path).open(plan("irsa:cards")) is None
    assert factory(tmp_path).open(plan("vault-wrap:abc")) is None


def test_the_agent_chain_delivers_vault_tokens_before_the_cloud_exchange(tmp_path):
    composite = CompositeCredentialSessionFactory(
        factory(tmp_path), CloudCredentialSessionFactory(IdentityExchanger(), root=tmp_path / "cloud"),
    )

    session = composite.open(plan(mint().credential_handle))

    assert "ARTIO_REVEAL_TOKEN_FILE" in session.plan.environment
    session.close()


def test_an_agent_without_the_exchange_fails_vault_runs_closed():
    refusing = CompositeCredentialSessionFactory(ExchangeDisabledSessionFactory(), None)

    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ENABLED"):
        refusing.open(plan(mint().credential_handle))


def test_the_handle_never_reaches_a_pod_through_the_identity_variable():
    handle = mint().credential_handle
    local = AirflowTaskAdapter().build(plan(handle))
    env_vars = local.operator_kwargs["env_vars"]

    assert env_vars["ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF"] == "oidc-exchange"
    assert not any("eyJ" in str(value) for value in env_vars.values())
    assert "eyJ" not in repr(dict(local.operator_kwargs))
    plain = AirflowTaskAdapter().build(replace(plan("irsa:cards")))
    assert plain.operator_kwargs["env_vars"]["ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF"] == "irsa:cards"


def test_the_example_vault_profile_parses():
    example = Path(__file__).parents[2] / "deploy/iam/identity-exchange.example.json"
    profile = ExchangeConfiguration.from_file(example).profiles["reveal-chargeback"]

    assert profile.provider == "artio-vault"
    assert profile.purpose == "chargeback"
    assert profile.audience == ("artio-custody", "artio-keyring")
