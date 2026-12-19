"""Native cloud credential exchange: profiles, the Master-side provider and
the dispatch handle.

A job names ``oidc-exchange:<profile>`` as its runtime identity. The profile,
from the Master's exchange configuration file, says which cloud, which role,
service account or application, for which environments and projects, and for
how long. At dispatch the Master signs a short-lived OIDC token for that run
(or, for a profile with an upstream token source, names the token file) and
dispatches a handle carrying it. The Agent redeems the handle with the cloud's
token service immediately before the run starts (``cloud_exchange``) and
hands the run short-lived credentials. Cloud credentials never pass through
the Master, the bus or a database.

The ``artio-vault`` provider is the one exception to "exchanged": its token
is not redeemed with a cloud but delivered as-is to the run, which presents
it to the Artio vaults (audiences ``artio-custody`` and ``artio-keyring``),
optionally pinned to one vault purpose by the ``artio_purpose`` claim.

See docs/design/identity-exchange.md.
"""

import json
import logging
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import MappingProxyType
from typing import Any, Dict, Mapping, Optional, Tuple, Union
from uuid import uuid4

from artio_orchestra_identity.models import IdentityLease, IdentityRequest
from artio_orchestra_identity.oidc_issuer import (
    MAX_TOKEN_TTL_SECONDS,
    MIN_TOKEN_TTL_SECONDS,
    OidcTokenIssuer,
    b64url,
    b64url_decode,
    require_secure_url,
    unverified_claims,
)


SCHEME = "oidc-exchange"
HANDLE_TOKEN_PREFIX = SCHEME + ":jwt:"
HANDLE_SPEC_PREFIX = SCHEME + ":spec:"
SPEC_CLAIM = "artio_exchange"
AWS_TAGS_CLAIM = "https://aws.amazon.com/tags"
VAULT_PROVIDER = "artio-vault"
PROVIDERS = ("aws", "gcp", "azure", VAULT_PROVIDER)
SPEC_VERSION = 1
PURPOSE_CLAIM = "artio_purpose"
DEFAULT_VAULT_AUDIENCES = ("artio-custody", "artio-keyring")

AUDIT_LOGGER = logging.getLogger("artio-orchestra.identity.exchange")

_PROFILE_NAME = re.compile(r"^[a-z0-9][a-z0-9._-]{0,62}$")
_AWS_ROLE_ARN = re.compile(r"^arn:aws[a-z-]*:iam::\d{12}:role/[\w+=,.@/-]{1,512}$")
_AWS_REGION = re.compile(r"^[a-z]{2}(-[a-z]+)+-\d{1,2}$")
_GCP_PROVIDER = re.compile(
    r"^//iam\.googleapis\.com/projects/\d+/locations/global/"
    r"workloadIdentityPools/[a-z0-9-]{4,32}/providers/[a-z0-9-]{4,32}$"
)
_GCP_SERVICE_ACCOUNT = re.compile(r"^[a-z0-9][a-z0-9.-]{0,62}@[a-z0-9.-]+\.gserviceaccount\.com$")
_GUID = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
_AZURE_TENANT = re.compile(r"^([0-9a-fA-F-]{36}|[a-z0-9][a-z0-9.-]{1,252})$")
_SESSION_NAME_UNSAFE = re.compile(r"[^\w+=,.@-]")
_TAG_VALUE_UNSAFE = re.compile(r"[^\w .:/=+@-]")
# The syntax the Artio vaults accept for a request's purpose.
_PURPOSE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")

DEFAULT_AUDIENCES = {
    "aws": "sts.amazonaws.com",
    "azure": "api://AzureADTokenExchange",
    # gcp: "https:" + the workload identity provider's resource name, which
    # is the default allowed audience of a Google OIDC provider.
}
DEFAULT_GCP_SCOPES = ("https://www.googleapis.com/auth/cloud-platform",)
DEFAULT_AZURE_AUTHORITY = "https://login.microsoftonline.com"
DEFAULT_GCP_STS = "https://sts.googleapis.com/v1/token"
DEFAULT_GCP_IAMCREDENTIALS = "https://iamcredentials.googleapis.com"


class ExchangeConfigurationError(ValueError):
    pass


def aws_session_name(run_id: str) -> str:
    """RoleSessionName: 2-64 of [\\w+=,.@-]. The run id, made safe."""
    name = _SESSION_NAME_UNSAFE.sub("-", run_id)[:64]
    return name if len(name) >= 2 else (name + "--")[:2]


def _tag_value(value: str) -> str:
    return _TAG_VALUE_UNSAFE.sub("-", value)[:256] or "-"


def _text(raw: Mapping[str, Any], key: str, where: str, required: bool = True) -> Optional[str]:
    value = raw.get(key)
    if value is None and not required:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ExchangeConfigurationError("{}: {} is required and must be text".format(where, key))
    return value.strip()


def _integer(raw: Mapping[str, Any], key: str, where: str, default: int, low: int, high: int) -> int:
    value = raw.get(key, default)
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise ExchangeConfigurationError(
            "{}: {} must be an integer between {} and {}".format(where, key, low, high)
        )
    return value


def _names(raw: Mapping[str, Any], key: str, where: str, required: bool) -> Tuple[str, ...]:
    value = raw.get(key, [])
    if not isinstance(value, list) or not all(isinstance(item, str) and item.strip() for item in value):
        raise ExchangeConfigurationError("{}: {} must be a list of names".format(where, key))
    if required and not value:
        raise ExchangeConfigurationError(
            "{}: {} must name at least one; a profile is never usable everywhere".format(where, key)
        )
    return tuple(item.strip() for item in value)


def _endpoint(raw: Mapping[str, Any], key: str, where: str, default: str) -> str:
    value = raw.get(key, default)
    if not isinstance(value, str):
        raise ExchangeConfigurationError("{}: {} must be a URL".format(where, key))
    try:
        return require_secure_url(value.rstrip("/"), "{}: {}".format(where, key))
    except ValueError as error:
        raise ExchangeConfigurationError(str(error)) from error


@dataclass(frozen=True)
class ExchangeProfile:
    """One configured exchange: what a job naming ``oidc-exchange:<name>`` gets."""

    name: str
    provider: str
    environments: Tuple[str, ...]
    projects: Tuple[str, ...]
    token_source: str  # "orchestra" or "file"
    token_file: Optional[str]
    # One audience; for artio-vault, a tuple of them (the token's aud is then
    # a JSON array when there is more than one).
    audience: Union[str, Tuple[str, ...], None]
    token_ttl_seconds: int
    subject_granularity: str  # "job" or "project"
    session_tags: bool
    target: Mapping[str, Any] = field(default_factory=dict)
    # artio-vault only: the purpose the vault requires each request to name,
    # signed into the token as artio_purpose.
    purpose: Optional[str] = None

    @classmethod
    def parse(cls, name: str, raw: Mapping[str, Any]) -> "ExchangeProfile":
        where = "identity exchange profile {!r}".format(name)
        if not _PROFILE_NAME.match(name):
            raise ExchangeConfigurationError(
                "{}: names are lower-case letters, digits, '.', '_' and '-' (max 63)".format(where)
            )
        if not isinstance(raw, Mapping):
            raise ExchangeConfigurationError("{} must be an object".format(where))
        known = {
            "$comment", "provider", "environments", "projects", "token_source", "audience",
            "token_ttl_seconds", "subject", "session_tags", "purpose",
            "role_arn", "duration_seconds", "session_policy", "region", "sts_endpoint",
            "workload_identity_provider", "service_account", "scopes", "lifetime_seconds",
            "iamcredentials_endpoint",
            "tenant_id", "client_id", "scope", "authority_host",
        }
        unknown = sorted(set(raw) - known)
        if unknown:
            raise ExchangeConfigurationError("{}: unknown keys {}".format(where, unknown))
        provider = _text(raw, "provider", where)
        if provider not in PROVIDERS:
            raise ExchangeConfigurationError("{}: provider must be one of {}".format(where, PROVIDERS))
        environments = _names(raw, "environments", where, required=True)
        projects = _names(raw, "projects", where, required=False)
        source = raw.get("token_source", "orchestra")
        if source == "orchestra":
            token_source, token_file = "orchestra", None
        elif isinstance(source, str) and source.startswith("file:"):
            token_source, token_file = "file", source[len("file:"):]
            if not Path(token_file).is_absolute():
                raise ExchangeConfigurationError("{}: token_source file: needs an absolute path".format(where))
        else:
            raise ExchangeConfigurationError(
                "{}: token_source must be 'orchestra' or 'file:<absolute path on the Agent>'".format(where)
            )
        if provider == VAULT_PROVIDER:
            if token_source != "orchestra":
                raise ExchangeConfigurationError(
                    "{}: artio-vault tokens are signed by Orchestra; token_source must be "
                    "'orchestra'".format(where)
                )
            audience = _vault_audiences(raw, where)
        else:
            audience = _text(raw, "audience", where, required=False)
        purpose = raw.get("purpose")
        if purpose is not None:
            if provider != VAULT_PROVIDER:
                raise ExchangeConfigurationError("{}: purpose applies only to artio-vault".format(where))
            if not isinstance(purpose, str) or not _PURPOSE.match(purpose):
                raise ExchangeConfigurationError(
                    "{}: purpose must match {} (the syntax the vaults accept)".format(where, _PURPOSE.pattern)
                )
        if token_source == "file" and audience is not None:
            raise ExchangeConfigurationError(
                "{}: audience applies only to tokens Orchestra issues; an upstream token "
                "carries its own".format(where)
            )
        token_ttl = _integer(
            raw, "token_ttl_seconds", where, 300, MIN_TOKEN_TTL_SECONDS, MAX_TOKEN_TTL_SECONDS
        )
        subject = raw.get("subject", "job")
        if subject not in ("job", "project"):
            raise ExchangeConfigurationError("{}: subject must be 'job' or 'project'".format(where))
        session_tags = raw.get("session_tags", False)
        if not isinstance(session_tags, bool):
            raise ExchangeConfigurationError("{}: session_tags must be true or false".format(where))
        if session_tags and (provider != "aws" or token_source != "orchestra"):
            raise ExchangeConfigurationError(
                "{}: session_tags are AWS-only and travel in a token Orchestra issues".format(where)
            )
        target = _parse_target(provider, raw, where)
        if provider == "gcp" and token_source == "orchestra" and audience is None:
            audience = "https:" + target["workload_identity_provider"]
        if token_source == "orchestra" and audience is None:
            audience = DEFAULT_AUDIENCES[provider]
        return cls(
            name=name,
            provider=provider,
            environments=environments,
            projects=projects,
            token_source=token_source,
            token_file=token_file,
            audience=audience,
            token_ttl_seconds=token_ttl,
            subject_granularity=subject,
            session_tags=session_tags,
            target=MappingProxyType(target),
            purpose=purpose,
        )

    @property
    def principal(self) -> str:
        """The cloud identity the run assumes: role ARN, service account or client id.
        For artio-vault, the vault purpose the token is pinned to."""
        if self.provider == VAULT_PROVIDER:
            return VAULT_PROVIDER + (":" + self.purpose if self.purpose else "")
        key = {"aws": "role_arn", "gcp": "service_account", "azure": "client_id"}[self.provider]
        return str(self.target[key])


def _vault_audiences(raw: Mapping[str, Any], where: str) -> Tuple[str, ...]:
    value = raw.get("audience", list(DEFAULT_VAULT_AUDIENCES))
    if isinstance(value, str):
        value = [value]
    if (
        not isinstance(value, list) or not value
        or not all(isinstance(item, str) and item.strip() for item in value)
    ):
        raise ExchangeConfigurationError(
            "{}: audience must be text or a non-empty list of text".format(where)
        )
    audiences = tuple(item.strip() for item in value)
    if len(set(audiences)) != len(audiences):
        raise ExchangeConfigurationError("{}: audience lists an audience twice".format(where))
    return audiences


def _parse_target(provider: str, raw: Mapping[str, Any], where: str) -> Dict[str, Any]:
    own = {
        "aws": {"role_arn", "duration_seconds", "session_policy", "region", "sts_endpoint"},
        "gcp": {"workload_identity_provider", "service_account", "scopes", "lifetime_seconds",
                "sts_endpoint", "iamcredentials_endpoint"},
        "azure": {"tenant_id", "client_id", "scope", "authority_host"},
        VAULT_PROVIDER: set(),
    }
    foreign = sorted(
        key for other, keys in own.items() if other != provider for key in keys - own[provider] if key in raw
    )
    if foreign:
        raise ExchangeConfigurationError("{}: keys {} do not apply to {}".format(where, foreign, provider))
    if provider == VAULT_PROVIDER:
        return {}
    if provider == "aws":
        role_arn = _text(raw, "role_arn", where)
        if not _AWS_ROLE_ARN.match(role_arn):
            raise ExchangeConfigurationError("{}: role_arn is not an IAM role ARN".format(where))
        region = _text(raw, "region", where, required=False)
        if region is not None and not _AWS_REGION.match(region):
            raise ExchangeConfigurationError("{}: region is not an AWS region name".format(where))
        policy = raw.get("session_policy")
        policy_text = None
        if policy is not None:
            if not isinstance(policy, Mapping) or "Statement" not in policy:
                raise ExchangeConfigurationError(
                    "{}: session_policy must be an IAM policy document object".format(where)
                )
            policy_text = json.dumps(policy, separators=(",", ":"), sort_keys=True)
            if len(policy_text) > 2048:
                raise ExchangeConfigurationError(
                    "{}: session_policy exceeds STS's 2048-character limit".format(where)
                )
        default_sts = "https://sts.{}.amazonaws.com".format(region) if region else "https://sts.amazonaws.com"
        return {
            "role_arn": role_arn,
            "duration_seconds": _integer(raw, "duration_seconds", where, 3600, 900, 43200),
            "session_policy": policy_text,
            "region": region,
            "sts_endpoint": _endpoint(raw, "sts_endpoint", where, default_sts),
        }
    if provider == "gcp":
        workload_provider = _text(raw, "workload_identity_provider", where)
        if not _GCP_PROVIDER.match(workload_provider):
            raise ExchangeConfigurationError(
                "{}: workload_identity_provider must be //iam.googleapis.com/projects/<number>/"
                "locations/global/workloadIdentityPools/<pool>/providers/<provider>".format(where)
            )
        service_account = _text(raw, "service_account", where)
        if not _GCP_SERVICE_ACCOUNT.match(service_account):
            raise ExchangeConfigurationError("{}: service_account is not a service account email".format(where))
        scopes = raw.get("scopes", list(DEFAULT_GCP_SCOPES))
        if (
            not isinstance(scopes, list) or not scopes
            or not all(isinstance(scope, str) and scope.startswith("https://") for scope in scopes)
        ):
            raise ExchangeConfigurationError("{}: scopes must be a non-empty list of scope URLs".format(where))
        return {
            "workload_identity_provider": workload_provider,
            "service_account": service_account,
            "scopes": list(scopes),
            "lifetime_seconds": _integer(raw, "lifetime_seconds", where, 3600, 300, 43200),
            "sts_endpoint": _endpoint(raw, "sts_endpoint", where, DEFAULT_GCP_STS),
            "iamcredentials_endpoint": _endpoint(
                raw, "iamcredentials_endpoint", where, DEFAULT_GCP_IAMCREDENTIALS
            ),
        }
    tenant_id = _text(raw, "tenant_id", where)
    if not _AZURE_TENANT.match(tenant_id):
        raise ExchangeConfigurationError("{}: tenant_id is not a tenant id or domain".format(where))
    client_id = _text(raw, "client_id", where)
    if not _GUID.match(client_id):
        raise ExchangeConfigurationError("{}: client_id must be the application (client) id GUID".format(where))
    scope = _text(raw, "scope", where)
    if not scope.endswith("/.default"):
        raise ExchangeConfigurationError(
            "{}: scope must end in /.default (client-credentials grant)".format(where)
        )
    return {
        "tenant_id": tenant_id,
        "client_id": client_id,
        "scope": scope,
        "authority_host": _endpoint(raw, "authority_host", where, DEFAULT_AZURE_AUTHORITY),
    }


@dataclass(frozen=True)
class ExchangeConfiguration:
    profiles: Mapping[str, ExchangeProfile]

    @classmethod
    def parse(cls, document: Mapping[str, Any]) -> "ExchangeConfiguration":
        if not isinstance(document, Mapping) or set(document) - {"profiles", "$comment"}:
            raise ExchangeConfigurationError("identity exchange configuration must be {\"profiles\": {...}}")
        raw_profiles = document.get("profiles", {})
        if not isinstance(raw_profiles, Mapping):
            raise ExchangeConfigurationError("identity exchange profiles must be an object")
        return cls(MappingProxyType({
            name: ExchangeProfile.parse(name, raw) for name, raw in raw_profiles.items()
        }))

    @classmethod
    def from_file(cls, path: Path) -> "ExchangeConfiguration":
        try:
            document = json.loads(Path(path).read_text(encoding="utf-8"))
        except json.JSONDecodeError as error:
            raise ExchangeConfigurationError(
                "identity exchange configuration {} is not valid JSON: {}".format(path, error)
            ) from error
        return cls.parse(document)

    @property
    def needs_issuer(self) -> bool:
        return any(profile.token_source == "orchestra" for profile in self.profiles.values())


def encode_spec_handle(spec: Mapping[str, Any]) -> str:
    return HANDLE_SPEC_PREFIX + b64url(json.dumps(spec, separators=(",", ":"), sort_keys=True).encode("utf-8"))


def decode_handle(handle: str) -> Tuple[Dict[str, Any], Optional[str]]:
    """The exchange spec and, for an Orchestra-issued token, the token."""
    if handle.startswith(HANDLE_TOKEN_PREFIX):
        token = handle[len(HANDLE_TOKEN_PREFIX):].strip()
        claims = unverified_claims(token)
        spec = claims.get(SPEC_CLAIM)
        if not isinstance(spec, dict):
            raise ValueError("identity token carries no exchange description")
        spec = dict(spec)
        spec["not_after"] = claims.get("exp")
        return spec, token
    if handle.startswith(HANDLE_SPEC_PREFIX):
        try:
            spec = json.loads(b64url_decode(handle[len(HANDLE_SPEC_PREFIX):]).decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as error:
            raise ValueError("malformed identity exchange handle") from error
        if not isinstance(spec, dict):
            raise ValueError("malformed identity exchange handle")
        return spec, None
    raise ValueError("not an identity exchange handle")


class ExchangeIdentityProvider:
    """Master side of ``oidc-exchange:``: checks the profile applies, then
    signs the run's token (or describes the upstream-token exchange)."""

    scheme = SCHEME

    def __init__(
        self,
        configuration: ExchangeConfiguration,
        issuer: Optional[OidcTokenIssuer] = None,
    ) -> None:
        if configuration.needs_issuer and issuer is None:
            raise ExchangeConfigurationError(
                "identity exchange profiles with token_source 'orchestra' need the identity "
                "issuer (ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL and ARTIO_ORCHESTRA_IDENTITY_ISSUER_KEY_FILE)"
            )
        self._configuration = configuration
        self._issuer = issuer

    def mint(self, request: IdentityRequest, issued_at: datetime) -> IdentityLease:
        name = request.identity_ref.partition(":")[2].strip()
        profile = self._configuration.profiles.get(name)
        audit = {
            "event": "identity_token_issue",
            "profile": name,
            "project_id": request.project_id,
            "job_id": request.job_id,
            "run_id": request.run_id,
            "attempt_id": request.attempt_id,
            "target_environment_id": request.target_environment_id,
            "agent_id": request.agent_id,
        }
        try:
            if profile is None:
                raise ValueError("no identity exchange profile named {!r}".format(name))
            audit.update(provider=profile.provider, principal=profile.principal)
            if request.target_environment_id not in profile.environments:
                raise PermissionError(
                    "identity exchange profile {!r} is not configured for environment {}".format(
                        name, request.target_environment_id
                    )
                )
            if profile.projects and request.project_id not in profile.projects:
                raise PermissionError(
                    "identity exchange profile {!r} is not configured for project {}".format(
                        name, request.project_id
                    )
                )
            if not request.job_id or not request.run_id:
                raise ValueError("identity exchange needs the job and run the credentials are for")
            spec = self._spec(profile, request)
            if profile.token_source == "orchestra":
                ttl = min(profile.token_ttl_seconds, request.ttl_seconds)
                subject = (
                    "{}/{}".format(request.project_id, request.job_id)
                    if profile.subject_granularity == "job"
                    else request.project_id
                )
                claims = {
                    "project": request.project_id,
                    "job": request.job_id,
                    "run_id": request.run_id,
                    "attempt_id": request.attempt_id,
                    "environment": request.target_environment_id,
                    "agent": request.agent_id,
                    SPEC_CLAIM: spec,
                }
                if profile.purpose is not None:
                    claims[PURPOSE_CLAIM] = profile.purpose
                if profile.session_tags:
                    claims[AWS_TAGS_CLAIM] = {
                        "principal_tags": {
                            "project": [_tag_value(request.project_id)],
                            "job": [_tag_value(request.job_id)],
                            "run": [_tag_value(request.run_id)],
                        },
                    }
                issued = self._issuer.issue(subject, profile.audience, ttl, claims)
                handle = HANDLE_TOKEN_PREFIX + issued.token
                expires_at = datetime.fromtimestamp(issued.expires_at, tz=timezone.utc)
                audit.update(
                    subject=subject,
                    audience=(
                        list(profile.audience) if isinstance(profile.audience, tuple) else profile.audience
                    ),
                    jti=issued.jti,
                )
                if profile.purpose is not None:
                    audit["purpose"] = profile.purpose
            else:
                ttl = min(profile.token_ttl_seconds, request.ttl_seconds)
                expires_at = issued_at + timedelta(seconds=ttl)
                spec["not_after"] = int(expires_at.timestamp())
                spec["token_file"] = profile.token_file
                handle = encode_spec_handle(spec)
                audit.update(subject="upstream:" + str(profile.token_file))
            if expires_at <= issued_at:
                expires_at = issued_at + timedelta(seconds=ttl)
        except Exception as error:
            AUDIT_LOGGER.warning(
                "identity exchange token refused",
                extra={**audit, "outcome": "refused", "reason": str(error)},
            )
            raise
        AUDIT_LOGGER.info(
            "identity exchange token issued",
            extra={**audit, "outcome": "issued", "expires_at": expires_at.isoformat()},
        )
        return IdentityLease(
            lease_id=str(uuid4()),
            provider=self.scheme,
            credential_handle=handle,
            target_environment_id=request.target_environment_id,
            project_id=request.project_id,
            agent_id=request.agent_id,
            issued_at=issued_at,
            expires_at=expires_at,
            scopes=(
                "environment:{}".format(request.target_environment_id),
                "project:{}".format(request.project_id),
                "agent:{}".format(request.agent_id),
                "exchange-profile:{}".format(profile.name),
                "exchange-provider:{}".format(profile.provider),
            ),
        )

    @staticmethod
    def _spec(profile: ExchangeProfile, request: IdentityRequest) -> Dict[str, Any]:
        if profile.provider == VAULT_PROVIDER:
            # The token itself is what the run receives, and the vault reads
            # it; all the Agent needs is to recognise it as one to deliver
            # rather than exchange. The run's identity is in the claims proper.
            return {"v": SPEC_VERSION, "provider": VAULT_PROVIDER}
        spec: Dict[str, Any] = {
            "v": SPEC_VERSION,
            "provider": profile.provider,
            "profile": profile.name,
            "project": request.project_id,
            "job": request.job_id,
            "run_id": request.run_id,
            "attempt_id": request.attempt_id,
            "environment": request.target_environment_id,
            "agent": request.agent_id,
        }
        target = dict(profile.target)
        if profile.provider == "aws":
            target["session_name"] = aws_session_name(request.run_id)
            if target.get("session_policy") is None:
                target.pop("session_policy", None)
            if target.get("region") is None:
                target.pop("region", None)
        spec.update(target)
        return spec

    def renew(self, lease: IdentityLease, increment_seconds: int, renewed_at: datetime) -> IdentityLease:
        raise ValueError(
            "identity exchange tokens are minted once per run; a new dispatch mints a new one"
        )

    def revoke(self, lease: IdentityLease) -> None:
        raise ValueError(
            "identity exchange credentials expire on their own and cannot be revoked by "
            "Artio Orchestra; see docs/design/identity-exchange.md for the cloud-side controls"
        )


EXCHANGE_FILE_ENV = "ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_FILE"
ISSUER_URL_ENV = "ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL"
ISSUER_KEY_FILE_ENV = "ARTIO_ORCHESTRA_IDENTITY_ISSUER_KEY_FILE"


def exchange_provider_from_environment(environment: Mapping[str, str]) -> Optional[ExchangeIdentityProvider]:
    """The Master's exchange provider, or None when no profiles are configured.

    Off unless ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_FILE names a profile file;
    then ``oidc-exchange:`` references resolve only to the profiles in it.
    """
    exchange_file = environment.get(EXCHANGE_FILE_ENV, "").strip()
    issuer_url = environment.get(ISSUER_URL_ENV, "").strip()
    key_file = environment.get(ISSUER_KEY_FILE_ENV, "").strip()
    if not exchange_file:
        if issuer_url or key_file:
            raise ExchangeConfigurationError(
                "{} and {} configure the identity issuer, which is used only with {}".format(
                    ISSUER_URL_ENV, ISSUER_KEY_FILE_ENV, EXCHANGE_FILE_ENV
                )
            )
        return None
    configuration = ExchangeConfiguration.from_file(Path(exchange_file))
    issuer = None
    if issuer_url or key_file:
        if not (issuer_url and key_file):
            raise ExchangeConfigurationError(
                "the identity issuer needs both {} and {}".format(ISSUER_URL_ENV, ISSUER_KEY_FILE_ENV)
            )
        issuer = OidcTokenIssuer.from_file(issuer_url, Path(key_file))
    return ExchangeIdentityProvider(configuration, issuer)
