"""The Master's half of the identity exchange: the OIDC issuer, the profile
configuration and the ``oidc-exchange:`` provider."""

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa

from artio_orchestra_identity import (
    ExchangeConfiguration,
    ExchangeConfigurationError,
    ExchangeIdentityProvider,
    IdentityRequest,
    OidcTokenIssuer,
    exchange_provider_from_environment,
    workload_identity_broker,
)
from artio_orchestra_identity.exchange import (
    AWS_TAGS_CLAIM,
    SPEC_CLAIM,
    decode_handle,
    aws_session_name,
)
from artio_orchestra_identity.oidc_issuer import (
    discovery_document,
    jwk_thumbprint,
    jwks_document,
    load_public_keys,
    main as issuer_main,
    unverified_claims,
)
from artio_orchestra_master.auth import AuthenticationError, JwksJwtAuthenticator


# nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
# nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
OTHER_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
ISSUER = "https://orchestra.example.com/oidc"
NOW = datetime(2026, 12, 13, 9, 0, tzinfo=timezone.utc)
ROLE = "arn:aws:iam::123456789012:role/finance-ledger"
GCP_PROVIDER = "//iam.googleapis.com/projects/123456789/locations/global/workloadIdentityPools/artio/providers/orchestra"
GCP_SA = "ledger@finance-prod.iam.gserviceaccount.com"
AZURE_CLIENT = "6f1c2c1e-7a55-4b52-9d3a-1f6d6c1c0a11"
AZURE_TENANT = "0b3c8c1e-1111-4222-8333-944455556666"


def private_pem(key) -> bytes:
    return key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )


def public_pem(key) -> bytes:
    return key.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )


def profiles(**overrides):
    document = {
        "profiles": {
            "ledger-s3": {
                "provider": "aws",
                "environments": ["prod-eks"],
                "projects": ["finance"],
                "role_arn": ROLE,
                "duration_seconds": 1800,
                "region": "eu-west-1",
                "session_tags": True,
                "session_policy": {
                    "Version": "2012-10-17",
                    "Statement": [{"Effect": "Allow", "Action": "s3:GetObject",
                                   "Resource": "arn:aws:s3:::ledger/*"}],
                },
            },
            "ledger-gcs": {
                "provider": "gcp",
                "environments": ["prod-eks"],
                "workload_identity_provider": GCP_PROVIDER,
                "service_account": GCP_SA,
                "lifetime_seconds": 1200,
            },
            "ledger-blob": {
                "provider": "azure",
                "environments": ["prod-eks"],
                "tenant_id": AZURE_TENANT,
                "client_id": AZURE_CLIENT,
                "scope": "https://storage.azure.com/.default",
                "subject": "project",
            },
            "ledger-upstream": {
                "provider": "aws",
                "environments": ["prod-eks"],
                "token_source": "file:/var/run/secrets/tokens/aws",
                "role_arn": ROLE,
            },
        }
    }
    document["profiles"].update(overrides)
    return ExchangeConfiguration.parse(document)


def issuer(clock=lambda: NOW.timestamp()):
    return OidcTokenIssuer(ISSUER, KEY, clock=clock)


def request(identity_ref="oidc-exchange:ledger-s3", **changes):
    values = dict(
        identity_ref=identity_ref,
        target_environment_id="prod-eks",
        project_id="finance",
        agent_id="finance-agent-a",
        job_id="daily-ledger",
        run_id="2f9c3b1e-7d8a-5c11-9a62-0d0c7e1f4b21",
        attempt_id="2f9c3b1e-attempt-0",
    )
    values.update(changes)
    return IdentityRequest(**values)


def broker(configuration=None, token_issuer=None):
    return workload_identity_broker(
        clock=lambda: NOW,
        exchange_provider=ExchangeIdentityProvider(configuration or profiles(), token_issuer or issuer()),
    )


def allow(_request):
    return True


# ── the issuer ───────────────────────────────────────────────────────────────

def test_issued_token_verifies_against_the_published_jwks():
    token = issuer(clock=lambda: 1_000_000_000).issue("finance/daily-ledger", "sts.amazonaws.com", 300, {"project": "finance"})
    jwks = jwks_document([KEY.public_key()])
    authenticator = JwksJwtAuthenticator(
        ISSUER + "/.well-known/jwks.json", ISSUER, "sts.amazonaws.com",
        clock=lambda: 1_000_000_100, fetch=lambda url: jwks,
    )

    principal = authenticator.authenticate("Bearer " + token.token)

    assert principal.subject == "finance/daily-ledger"
    assert token.expires_at - token.issued_at == 300
    assert token.token not in repr(token)


def test_token_signed_by_another_key_is_refused():
    token = OidcTokenIssuer(ISSUER, OTHER_KEY, clock=lambda: 1_000_000_000).issue("s", "aud", 300)
    authenticator = JwksJwtAuthenticator(
        ISSUER + "/jwks", ISSUER, "aud", clock=lambda: 1_000_000_100,
        fetch=lambda url: jwks_document([KEY.public_key()]),
    )

    with pytest.raises(AuthenticationError, match="signing key is unknown"):
        authenticator.authenticate("Bearer " + token.token)


def test_token_claims_and_key_id():
    token = issuer().issue("finance/daily-ledger", "sts.amazonaws.com", 120, {"run_id": "r1"})
    claims = unverified_claims(token.token)

    assert claims["iss"] == ISSUER
    assert claims["aud"] == "sts.amazonaws.com"
    assert claims["exp"] - claims["iat"] == 120
    assert claims["nbf"] == claims["iat"]
    assert claims["jti"] == token.jti
    assert claims["run_id"] == "r1"
    kid = jwks_document([KEY.public_key()])["keys"][0]["kid"]
    assert kid == issuer().key_id == jwk_thumbprint(jwks_document([KEY.public_key()])["keys"][0])


@pytest.mark.parametrize("ttl", [59, 3601])
def test_token_ttl_is_bounded(ttl):
    with pytest.raises(ValueError, match="TTL"):
        issuer().issue("s", "a", ttl)


def test_claims_cannot_override_registered_claims():
    with pytest.raises(ValueError, match="registered"):
        issuer().issue("s", "a", 300, {"aud": "other"})


@pytest.mark.parametrize("url", ["http://orchestra.example.com", "https://orchestra.example.com/", "ftp://x", ""])
def test_issuer_url_must_be_https_without_trailing_slash(url):
    with pytest.raises(ValueError):
        OidcTokenIssuer(url, KEY)


def test_small_and_non_rsa_keys_are_refused():
    with pytest.raises(ValueError, match="2048"):
        # nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test: a deliberately weak key that the issuer must refuse
        OidcTokenIssuer(ISSUER, rsa.generate_private_key(public_exponent=65537, key_size=1024))  # nosec B505 -- test: a deliberately weak key that the issuer must refuse
    with pytest.raises(ValueError, match="RSA"):
        # nosemgrep: python.cryptography.security.insufficient-ec-key-size.insufficient-ec-key-size -- test: a non-RSA key that the issuer must refuse
        OidcTokenIssuer(ISSUER, ec.generate_private_key(ec.SECP256R1()))


def test_signing_key_is_read_from_a_file(tmp_path):
    key_file = tmp_path / "signing-key.pem"
    key_file.write_bytes(private_pem(KEY))

    assert OidcTokenIssuer.from_file(ISSUER, key_file).key_id == issuer().key_id


def test_public_key_bundle_publishes_every_key_and_refuses_a_private_key(tmp_path):
    bundle = tmp_path / "public-keys.pem"
    bundle.write_bytes(public_pem(KEY) + public_pem(OTHER_KEY))
    assert len(jwks_document(load_public_keys(bundle))["keys"]) == 2

    bundle.write_bytes(public_pem(KEY) + private_pem(OTHER_KEY))
    with pytest.raises(ValueError, match="private key"):
        load_public_keys(bundle)


def test_discovery_document_points_at_the_jwks():
    document = discovery_document(ISSUER)

    assert document["issuer"] == ISSUER
    assert document["jwks_uri"] == ISSUER + "/.well-known/jwks.json"
    assert document["id_token_signing_alg_values_supported"] == ["RS256"]


def test_publish_writes_static_documents_with_public_material_only(tmp_path, capsys):
    bundle = tmp_path / "public-keys.pem"
    bundle.write_bytes(public_pem(KEY))

    issuer_main(["publish", str(tmp_path / "site"), "--issuer", ISSUER, "--public-keys", str(bundle)])

    jwks = json.loads((tmp_path / "site/.well-known/jwks.json").read_text())
    assert set(jwks["keys"][0]) == {"kty", "n", "e", "kid", "use", "alg"}
    assert json.loads((tmp_path / "site/.well-known/openid-configuration").read_text())["issuer"] == ISSUER


# ── profiles ─────────────────────────────────────────────────────────────────

def test_profiles_fill_in_provider_defaults():
    configuration = profiles()
    aws = configuration.profiles["ledger-s3"]
    gcp = configuration.profiles["ledger-gcs"]
    azure = configuration.profiles["ledger-blob"]

    assert aws.audience == "sts.amazonaws.com"
    assert aws.session_tags is True
    assert aws.target["sts_endpoint"] == "https://sts.eu-west-1.amazonaws.com"
    assert gcp.audience == "https:" + GCP_PROVIDER
    assert gcp.target["scopes"] == ["https://www.googleapis.com/auth/cloud-platform"]
    assert azure.audience == "api://AzureADTokenExchange"
    assert azure.target["authority_host"] == "https://login.microsoftonline.com"
    assert configuration.profiles["ledger-upstream"].session_tags is False
    assert configuration.profiles["ledger-gcs"].session_tags is False


@pytest.mark.parametrize("profile, message", [
    ({"provider": "aws", "role_arn": ROLE}, "environments"),
    ({"provider": "aws", "environments": ["e"], "role_arn": "arn:aws:iam::1:role/x"}, "role_arn"),
    ({"provider": "aws", "environments": ["e"], "role_arn": ROLE, "duration_seconds": 600}, "duration_seconds"),
    ({"provider": "aws", "environments": ["e"], "role_arn": ROLE, "session_policy": "allow all"}, "session_policy"),
    ({"provider": "aws", "environments": ["e"], "role_arn": ROLE,
      "session_policy": {"Statement": [{"Resource": "x" * 3000}]}}, "2048"),
    ({"provider": "aws", "environments": ["e"], "role_arn": ROLE, "sts_endpoint": "http://sts.example.com"}, "https"),
    ({"provider": "aws", "environments": ["e"], "role_arn": ROLE, "service_account": GCP_SA}, "do not apply"),
    ({"provider": "aws", "environments": ["e"], "role_arn": ROLE, "rolearn": ROLE}, "unknown keys"),
    ({"provider": "aws", "environments": ["e"], "role_arn": ROLE, "token_source": "file:relative"}, "absolute"),
    ({"provider": "aws", "environments": ["e"], "role_arn": ROLE, "token_source": "file:/t",
      "session_tags": True}, "session_tags"),
    ({"provider": "gcp", "environments": ["e"], "workload_identity_provider": "projects/1/pools/x",
      "service_account": GCP_SA}, "workload_identity_provider"),
    ({"provider": "gcp", "environments": ["e"], "workload_identity_provider": GCP_PROVIDER,
      "service_account": "someone@gmail.com"}, "service_account"),
    ({"provider": "azure", "environments": ["e"], "tenant_id": AZURE_TENANT, "client_id": AZURE_CLIENT,
      "scope": "https://storage.azure.com/user_impersonation"}, ".default"),
    ({"provider": "azure", "environments": ["e"], "tenant_id": AZURE_TENANT, "client_id": "ledger",
      "scope": "https://storage.azure.com/.default"}, "client_id"),
    ({"provider": "oracle", "environments": ["e"]}, "provider"),
])
def test_invalid_profiles_are_refused(profile, message):
    with pytest.raises(ExchangeConfigurationError, match=message):
        ExchangeConfiguration.parse({"profiles": {"bad": profile}})


def test_environment_configuration_is_off_by_default_and_strict_when_on(tmp_path):
    assert exchange_provider_from_environment({}) is None
    with pytest.raises(ExchangeConfigurationError, match="used only with"):
        exchange_provider_from_environment({"ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL": ISSUER})

    exchange_file = tmp_path / "exchange.json"
    exchange_file.write_text(json.dumps({"profiles": {"p": {
        "provider": "aws", "environments": ["prod-eks"], "role_arn": ROLE}}}))
    with pytest.raises(ExchangeConfigurationError, match="need the identity issuer"):
        exchange_provider_from_environment({"ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_FILE": str(exchange_file)})

    key_file = tmp_path / "signing-key.pem"
    key_file.write_bytes(private_pem(KEY))
    provider = exchange_provider_from_environment({
        "ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_FILE": str(exchange_file),
        "ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL": ISSUER,
        "ARTIO_ORCHESTRA_IDENTITY_ISSUER_KEY_FILE": str(key_file),
    })
    assert provider.scheme == "oidc-exchange"


# ── minting ──────────────────────────────────────────────────────────────────

def test_aws_token_carries_run_subject_audience_tags_and_exchange():
    lease = broker().mint(request(), allow)
    spec, token = decode_handle(lease.credential_handle)
    claims = unverified_claims(token)

    assert lease.provider == "oidc-exchange"
    assert claims["sub"] == "finance/daily-ledger"
    assert claims["aud"] == "sts.amazonaws.com"
    assert claims["run_id"] == "2f9c3b1e-7d8a-5c11-9a62-0d0c7e1f4b21"
    assert claims["exp"] - claims["iat"] == 300
    assert claims[AWS_TAGS_CLAIM]["principal_tags"] == {
        "project": ["finance"], "job": ["daily-ledger"], "run": ["2f9c3b1e-7d8a-5c11-9a62-0d0c7e1f4b21"],
    }
    assert spec["role_arn"] == ROLE
    assert spec["session_name"] == "2f9c3b1e-7d8a-5c11-9a62-0d0c7e1f4b21"
    assert spec["duration_seconds"] == 1800
    assert json.loads(spec["session_policy"])["Statement"][0]["Action"] == "s3:GetObject"
    assert claims[SPEC_CLAIM]["profile"] == "ledger-s3"
    assert lease.expires_at == datetime.fromtimestamp(claims["exp"], tz=timezone.utc)
    assert "exchange-profile:ledger-s3" in lease.scopes


def test_gcp_and_azure_tokens_use_their_audiences_and_subjects():
    gcp_spec, gcp_token = decode_handle(broker().mint(request("oidc-exchange:ledger-gcs"), allow).credential_handle)
    azure_spec, azure_token = decode_handle(broker().mint(request("oidc-exchange:ledger-blob"), allow).credential_handle)

    assert unverified_claims(gcp_token)["aud"] == "https:" + GCP_PROVIDER
    assert gcp_spec["service_account"] == GCP_SA
    assert AWS_TAGS_CLAIM not in unverified_claims(gcp_token)
    assert unverified_claims(azure_token)["aud"] == "api://AzureADTokenExchange"
    assert unverified_claims(azure_token)["sub"] == "finance"
    assert azure_spec["tenant_id"] == AZURE_TENANT


def test_token_ttl_never_exceeds_the_lease_request():
    configuration = profiles(**{"long": {"provider": "aws", "environments": ["prod-eks"], "role_arn": ROLE,
                                         "token_ttl_seconds": 3600}})
    lease = broker(configuration).mint(request("oidc-exchange:long", ttl_seconds=600), allow)

    claims = unverified_claims(decode_handle(lease.credential_handle)[1])
    assert claims["exp"] - claims["iat"] == 600


def test_upstream_token_profile_dispatches_no_token():
    lease = broker().mint(request("oidc-exchange:ledger-upstream"), allow)
    spec, token = decode_handle(lease.credential_handle)

    assert token is None
    assert lease.credential_handle.startswith("oidc-exchange:spec:")
    assert spec["token_file"] == "/var/run/secrets/tokens/aws"
    assert spec["not_after"] == int(lease.expires_at.timestamp())


@pytest.mark.parametrize("changes, error, message", [
    ({"target_environment_id": "dev-eks"}, PermissionError, "environment dev-eks"),
    ({"project_id": "marketing"}, PermissionError, "project marketing"),
    ({"identity_ref": "oidc-exchange:nobody"}, ValueError, "no identity exchange profile"),
    ({"run_id": ""}, ValueError, "job and run"),
])
def test_profile_scope_is_enforced(changes, error, message):
    with pytest.raises(error, match=message):
        broker().mint(request(**changes), allow)


def test_delegation_grant_is_checked_before_any_token_is_signed(caplog):
    with caplog.at_level(logging.INFO, logger="artio-orchestra.identity.exchange"):
        with pytest.raises(PermissionError, match="not delegated"):
            broker().mint(request(), lambda _request: False)
    assert not caplog.records


def test_issue_and_refusal_are_audited_without_the_token(caplog):
    with caplog.at_level(logging.INFO, logger="artio-orchestra.identity.exchange"):
        lease = broker().mint(request(), allow)
        with pytest.raises(PermissionError):
            broker().mint(request(target_environment_id="dev-eks"), allow)

    issued, refused = caplog.records
    assert issued.outcome == "issued"
    assert issued.principal == ROLE
    assert issued.run_id == "2f9c3b1e-7d8a-5c11-9a62-0d0c7e1f4b21"
    assert issued.jti
    assert issued.expires_at == lease.expires_at.isoformat()
    assert refused.outcome == "refused"
    token = decode_handle(lease.credential_handle)[1]
    for record in caplog.records:
        assert token not in json.dumps(record.__dict__, default=str)


def test_exchange_leases_cannot_be_renewed_or_revoked():
    test_broker = broker()
    lease = test_broker.mint(request(), allow)

    with pytest.raises(ValueError, match="once per run"):
        test_broker.renew(lease, 300)
    with pytest.raises(ValueError, match="expire on their own"):
        test_broker.revoke(lease)


def test_session_names_are_made_safe_for_sts():
    assert aws_session_name("run/with spaces:and*stars") == "run-with-spaces-and-stars"
    assert len(aws_session_name("x" * 100)) == 64
    assert aws_session_name("r") == "r-"


def test_existing_schemes_are_unchanged_when_exchange_is_configured():
    lease = broker().mint(request("irsa:finance-runner"), allow)

    assert lease.credential_handle == "irsa:finance-runner"


def test_no_exchange_provider_means_the_scheme_is_unknown():
    with pytest.raises(ValueError, match="no identity provider for scheme: oidc-exchange"):
        workload_identity_broker(clock=lambda: NOW).mint(request(), allow)


def test_example_configuration_in_the_docs_parses():
    example = Path(__file__).parents[2] / "deploy/iam/identity-exchange.example.json"
    configuration = ExchangeConfiguration.from_file(example)

    assert {profile.provider for profile in configuration.profiles.values()} == {"aws", "gcp", "azure", "artio-vault"}
