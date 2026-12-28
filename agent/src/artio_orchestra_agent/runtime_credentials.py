import hashlib
import json
import logging
import os
import shutil
import tempfile
import threading
import time
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from types import MappingProxyType
from typing import Any, Callable, Dict, Optional, Protocol, Sequence, Tuple

from artio_orchestra_core import ExecutionMode
from artio_orchestra_identity import (
    CloudCredentials,
    IdentityExchanger,
    VaultCredentialResolver,
    VaultCredentials,
)
from artio_orchestra_identity.cloud_exchange import EXPIRY_MARGIN_SECONDS
from artio_orchestra_identity.exchange import (
    HANDLE_TOKEN_PREFIX,
    PURPOSE_CLAIM,
    SPEC_CLAIM,
    SPEC_VERSION,
    VAULT_PROVIDER,
)
from artio_orchestra_identity.oidc_issuer import (
    TokenVerificationError,
    load_public_keys,
    unverified_claims,
    validate_issuer_url,
    verify_token,
)

from artio_orchestra_agent.generic_dag import ExecutionPlan

LOGGER = logging.getLogger("artio_orchestra_agent.runtime_credentials")
AUDIT_LOGGER = logging.getLogger("artio-orchestra.identity.exchange")


class RuntimeCredentialSession(Protocol):
    @property
    def plan(self) -> ExecutionPlan:
        ...

    def close(self) -> None:
        ...


class RuntimeCredentialSessionFactory(Protocol):
    def open(self, plan: ExecutionPlan) -> Optional[RuntimeCredentialSession]:
        ...


@dataclass
class VaultFileCredentialSession:
    _plan: ExecutionPlan
    _credentials: VaultCredentials
    _resolver: VaultCredentialResolver
    _directory: Path
    _closed: bool = False

    @property
    def plan(self) -> ExecutionPlan:
        return self._plan

    def close(self) -> None:
        if self._closed:
            return
        try:
            self._resolver.revoke(self._credentials)
            self._closed = True
        finally:
            shutil.rmtree(self._directory, ignore_errors=True)


class VaultFileCredentialSessionFactory:
    def __init__(
        self,
        resolver: VaultCredentialResolver,
        root: Optional[Path] = None,
    ) -> None:
        self._resolver = resolver
        self._root = root
        if root is not None:
            root.mkdir(parents=True, exist_ok=True)
            # nosemgrep: python.lang.security.audit.insecure-file-permissions.insecure-file-permissions -- sets mode 0700 (owner only); the rule flags every os.chmod
            os.chmod(root, 0o700)

    def open(self, plan: ExecutionPlan) -> Optional[VaultFileCredentialSession]:
        if not plan.runtime_identity_ref.startswith("vault-wrap:"):
            return None
        if plan.execution_mode is not ExecutionMode.LOCAL_POD:
            raise ValueError(
                "Vault file credentials only support LOCAL_POD execution"
            )
        credentials = self._resolver.unwrap(plan.runtime_identity_ref)
        directory = Path(
            tempfile.mkdtemp(prefix="artio-orchestra-vault-", dir=self._root)
        )
        # nosemgrep: python.lang.security.audit.insecure-file-permissions.insecure-file-permissions -- sets mode 0700 (owner only); the rule flags every os.chmod
        os.chmod(directory, 0o700)
        credential_file = directory / "credentials.json"
        try:
            descriptor = os.open(
                credential_file,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                0o600,
            )
            with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
                json.dump(dict(credentials.data), stream, separators=(",", ":"))
            environment = dict(plan.environment)
            environment["ARTIO_ORCHESTRA_VAULT_CREDENTIALS_FILE"] = str(credential_file)
            prepared = replace(
                plan,
                environment=MappingProxyType(environment),
                private_paths=(*plan.private_paths, str(directory)),
            )
            return VaultFileCredentialSession(
                _plan=prepared,
                _credentials=credentials,
                _resolver=self._resolver,
                _directory=directory,
            )
        except Exception:
            shutil.rmtree(directory, ignore_errors=True)
            self._resolver.revoke(credentials)
            raise


EXCHANGE_HANDLE_PREFIX = "oidc-exchange:"
AWS_PROFILE_NAME = "artio-orchestra"
# Set empty in the run's environment so an SDK's credential chain cannot
# prefer the Agent's own identity (static keys, IRSA's web-identity file) over
# the run's: botocore and the other AWS SDKs read these before the shared
# credentials file, and treat an empty value as unset.
AWS_SHADOWED_VARIABLES = (
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_ROLE_ARN",
    "AWS_ROLE_SESSION_NAME",
)


@dataclass
class CloudCredentialSession:
    """One run's exchanged cloud credentials, in files only that run sees."""

    _plan: ExecutionPlan
    _directory: Path
    provider: str
    principal: str
    expires_at: datetime
    _closed: bool = False

    @property
    def plan(self) -> ExecutionPlan:
        return self._plan

    def close(self) -> None:
        # Exchanged credentials cannot be revoked by their holder; they expire.
        # What the Agent can do is make sure no copy outlives the run.
        if self._closed:
            return
        shutil.rmtree(self._directory, ignore_errors=True)
        self._closed = True


def _write_private(path: Path, text: str) -> None:
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
        stream.write(text)


class CloudCredentialSessionFactory:
    """Redeems ``oidc-exchange:`` handles for a run's cloud credentials.

    The exchange happens here, on the Agent, immediately before the run
    starts: the Master signs the run's token, the Agent presents it to the
    cloud, and the credentials exist only in this process and the run's 0600
    files, which are removed when the run ends.
    """

    def __init__(
        self,
        exchanger: IdentityExchanger,
        root: Optional[Path] = None,
        clock=None,
        verifier=None,
    ) -> None:
        self._exchanger = exchanger
        self._root = root
        # The Agent always passes one (refusing every token when it has no
        # issuer keys); the cloud verifies the signature again on exchange.
        self._verifier = verifier
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        if root is not None:
            root.mkdir(parents=True, exist_ok=True)
            # nosemgrep: python.lang.security.audit.insecure-file-permissions.insecure-file-permissions -- sets mode 0700 (owner only); the rule flags every os.chmod
            os.chmod(root, 0o700)

    def open(self, plan: ExecutionPlan) -> Optional[CloudCredentialSession]:
        if not plan.runtime_identity_ref.startswith(EXCHANGE_HANDLE_PREFIX):
            return None
        if plan.execution_mode is not ExecutionMode.LOCAL_POD:
            raise ValueError(
                "exchanged cloud credentials are delivered as files and only support LOCAL_POD execution"
            )
        if self._verifier is not None and plan.runtime_identity_ref.startswith(HANDLE_TOKEN_PREFIX):
            token = plan.runtime_identity_ref[len(HANDLE_TOKEN_PREFIX):].strip()
            try:
                self._verifier.verify(token, plan)
            except ValueError as error:
                AUDIT_LOGGER.warning(
                    "identity exchange failed",
                    extra={
                        "event": "identity_exchange", "outcome": "failure", "reason": str(error),
                        "token_fingerprint": _fingerprint(token), "message_id": plan.message_id,
                        "run_id": plan.schedule_instance_id, "attempt_id": plan.attempt_id,
                        "project_id": plan.project_id, "job_id": plan.job_id,
                    },
                )
                raise
        result = self._exchanger.exchange(plan.runtime_identity_ref)
        credentials = result.credentials
        directory = Path(tempfile.mkdtemp(prefix="artio-orchestra-cloud-", dir=self._root))
        # nosemgrep: python.lang.security.audit.insecure-file-permissions.insecure-file-permissions -- sets mode 0700 (owner only); the rule flags every os.chmod
        os.chmod(directory, 0o700)
        try:
            environment = dict(plan.environment)
            environment.update(self._write(directory, credentials))
            expires_at = credentials.expires_at.isoformat().replace("+00:00", "Z")
            environment["ARTIO_ORCHESTRA_CLOUD_PROVIDER"] = credentials.provider
            environment["ARTIO_ORCHESTRA_CLOUD_CREDENTIALS_EXPIRES_AT"] = expires_at
            if plan.timeout_seconds is not None:
                remaining = (credentials.expires_at - self._clock()).total_seconds()
                if remaining < plan.timeout_seconds:
                    LOGGER.warning(
                        "run %s may outlive its %s credentials: they expire in %ds, the job's timeout is %ds",
                        plan.schedule_instance_id or plan.message_id, credentials.provider,
                        int(remaining), plan.timeout_seconds,
                    )
            # The handle stays on the plan: a spot-preemption fallback reopens
            # the session from it, which works while the token is unexpired.
            # A LOCAL_POD job never sees it; only its environment is passed on.
            prepared = replace(
                plan, environment=MappingProxyType(environment),
                private_paths=(*plan.private_paths, str(directory)),
            )
            return CloudCredentialSession(
                _plan=prepared,
                _directory=directory,
                provider=credentials.provider,
                principal=credentials.principal,
                expires_at=credentials.expires_at,
            )
        except Exception:
            shutil.rmtree(directory, ignore_errors=True)
            raise

    @staticmethod
    def _write(directory: Path, credentials: CloudCredentials) -> dict:
        values = credentials.values
        expires_at = credentials.expires_at.isoformat().replace("+00:00", "Z")
        summary = {
            "provider": credentials.provider,
            "principal": credentials.principal,
            "expires_at": expires_at,
            **dict(values),
        }
        if credentials.region:
            summary["region"] = credentials.region
        summary_file = directory / "credentials.json"
        _write_private(summary_file, json.dumps(summary, separators=(",", ":"), sort_keys=True))
        environment = {"ARTIO_ORCHESTRA_CLOUD_CREDENTIALS_FILE": str(summary_file)}
        if credentials.provider == "aws":
            credentials_file = directory / "aws-credentials"
            config_file = directory / "aws-config"
            _write_private(
                credentials_file,
                "[{}]\naws_access_key_id = {}\naws_secret_access_key = {}\naws_session_token = {}\n".format(
                    AWS_PROFILE_NAME,
                    values["access_key_id"],
                    values["secret_access_key"],
                    values["session_token"],
                ),
            )
            config = "[profile {}]\n".format(AWS_PROFILE_NAME)
            if credentials.region:
                config += "region = {}\n".format(credentials.region)
            _write_private(config_file, config)
            environment.update({name: "" for name in AWS_SHADOWED_VARIABLES})
            environment.update({
                "AWS_SHARED_CREDENTIALS_FILE": str(credentials_file),
                "AWS_CONFIG_FILE": str(config_file),
                "AWS_PROFILE": AWS_PROFILE_NAME,
            })
            if credentials.region:
                environment["AWS_REGION"] = credentials.region
                environment["AWS_DEFAULT_REGION"] = credentials.region
        else:
            token_file = directory / "access-token"
            _write_private(token_file, values["access_token"])
            if credentials.provider == "gcp":
                environment["CLOUDSDK_AUTH_ACCESS_TOKEN_FILE"] = str(token_file)
                environment["ARTIO_ORCHESTRA_GCP_ACCESS_TOKEN_FILE"] = str(token_file)
            else:
                environment["ARTIO_ORCHESTRA_AZURE_ACCESS_TOKEN_FILE"] = str(token_file)
        return environment


ISSUER_URL_VARIABLE = "ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL"
ISSUER_PUBLIC_KEYS_VARIABLE = "ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE"


class TokenReplayCache(Protocol):
    def claim(self, jti: str, message_id: str, expires_at: datetime, now: Optional[datetime] = None) -> None:
        """Record that ``jti`` is delivered to ``message_id``; ValueError when
        it was already delivered to another dispatch."""
        ...


def _replayed(jti_fingerprint: str) -> ValueError:
    return ValueError(
        "identity token {} was already delivered to another dispatch; a token is "
        "delivered to the one run it was minted for, once".format(jti_fingerprint)
    )


def _fingerprint(value: str) -> str:
    """A short, non-secret name for a token or jti in messages and logs."""
    return "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()[:16]


class InMemoryTokenReplayCache:
    """One process's replay cache: for tests and single-replica tooling. The
    Agent uses :class:`PostgresTokenReplayCache`, which its replicas share."""

    def __init__(self) -> None:
        self._seen: Dict[str, Tuple[str, datetime]] = {}
        self._lock = threading.Lock()

    def claim(self, jti: str, message_id: str, expires_at: datetime, now: Optional[datetime] = None) -> None:
        now = now or datetime.now(timezone.utc)
        with self._lock:
            for key in [key for key, (_, expiry) in self._seen.items() if expiry <= now]:
                del self._seen[key]
            existing = self._seen.get(jti)
            if existing is not None and existing[0] != message_id:
                raise _replayed(_fingerprint(jti))
            self._seen[jti] = (message_id, expires_at)

    def contains(self, jti: str) -> bool:
        return jti in self._seen


class PostgresTokenReplayCache:
    """The jti of every token the Agent delivered, in its journal database,
    until the token expires.

    Shared by every replica of the Agent, so a token delivered by one replica
    cannot be delivered again by another. A row lives only until its token's
    ``exp`` (rows past it are deleted on every claim), since an expired
    token is refused on its expiry alone."""

    def __init__(self, dsn: str, connect=None) -> None:
        from artio_orchestra_kafka.outage import connect as network_connect
        from artio_orchestra_kafka.postgres_schema import AGENT_WORKLOAD_TOKENS_SCHEMA, ensure_relations

        self._dsn, self._connect = dsn, connect or network_connect
        self._connection = self._connect(dsn, autocommit=True)
        with self._connection.cursor() as cursor:
            ensure_relations(cursor, ("agent_workload_tokens",), (AGENT_WORKLOAD_TOKENS_SCHEMA,))
        self._lock = threading.Lock()

    def claim(self, jti: str, message_id: str, expires_at: datetime, now: Optional[datetime] = None) -> None:
        now = now or datetime.now(timezone.utc)
        with self._lock, self._connected().cursor() as cursor:
            cursor.execute("DELETE FROM agent_workload_tokens WHERE expires_at <= %s", (now,))
            cursor.execute(
                "INSERT INTO agent_workload_tokens (jti, message_id, expires_at, delivered_at) "
                "VALUES (%s, %s, %s, %s) ON CONFLICT (jti) DO NOTHING",
                (jti, message_id, expires_at, now),
            )
            cursor.execute("SELECT message_id FROM agent_workload_tokens WHERE jti = %s", (jti,))
            row = cursor.fetchone()
        if row is None or row[0] != message_id:
            raise _replayed(_fingerprint(jti))

    def contains(self, jti: str) -> bool:
        with self._lock, self._connected().cursor() as cursor:
            cursor.execute("SELECT 1 FROM agent_workload_tokens WHERE jti = %s", (jti,))
            return cursor.fetchone() is not None

    def _connected(self):
        if getattr(self._connection, "closed", False):
            self._connection = self._connect(self._dsn, autocommit=True)
        return self._connection

    def close(self) -> None:
        self._connection.close()


# The claims that bind a token to the run it was minted for, and the plan
# field each must equal.
_BINDING = (
    ("project", "project_id"),
    ("job", "job_id"),
    ("run_id", "schedule_instance_id"),
    ("attempt_id", "attempt_id"),
)


class WorkloadTokenVerifier:
    """Verifies an ``oidc-exchange:jwt:`` handle on the Agent before anything
    in it is used.

    The Master signs each run's token with the identity issuer's key; the
    Agent holds the issuer's public keys (ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE,
    the bundle the Master publishes) and its URL. A token is accepted only
    when its signature verifies under one of them, it names this Agent and
    the plan's project, job, run and attempt, and its ``jti`` has not been
    delivered to another dispatch (``replay``). Only then are its claims
    read, delivered or logged.
    """

    def __init__(
        self,
        issuer_url: str,
        public_keys: Sequence[Any],
        agent_id: str,
        replay: TokenReplayCache,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._issuer = validate_issuer_url(issuer_url)
        self._keys = tuple(public_keys)
        if not self._keys:
            raise ValueError("{} names no public keys".format(ISSUER_PUBLIC_KEYS_VARIABLE))
        if not agent_id or not agent_id.strip():
            raise ValueError("the Agent id is required to verify workload tokens")
        self._agent_id = agent_id
        self._replay = replay
        self._clock = clock

    @classmethod
    def from_files(
        cls, issuer_url: str, public_keys_file: Path, agent_id: str, replay: TokenReplayCache,
    ) -> "WorkloadTokenVerifier":
        return cls(issuer_url, load_public_keys(Path(public_keys_file)), agent_id, replay)

    def verify(self, token: str, plan: ExecutionPlan) -> Dict[str, Any]:
        claims = verify_token(token, self._keys, self._issuer, clock=self._clock)
        expected = {claim: getattr(plan, field) for claim, field in _BINDING}
        expected["agent"] = self._agent_id
        for claim, value in expected.items():
            if claims.get(claim) != value:
                raise TokenVerificationError(
                    "identity token was minted for another {} than this run's ({} {!r}); a token is "
                    "delivered only to the run it was minted for".format(
                        claim.replace("_id", ""), claim, value)
                )
        self._replay.claim(
            claims["jti"], plan.message_id,
            datetime.fromtimestamp(claims["exp"], tz=timezone.utc),
            now=datetime.fromtimestamp(self._clock(), tz=timezone.utc),
        )
        return claims


class _UnconfiguredVerifier:
    """Stands in when the Agent has no issuer keys: every token is refused,
    naming the settings that would let the Agent verify it."""

    def verify(self, token: str, plan: ExecutionPlan) -> Dict[str, Any]:
        raise ValueError(
            "this Agent cannot verify identity tokens: set {} and {} (the public key bundle "
            "the Master's identity issuer publishes)".format(ISSUER_URL_VARIABLE, ISSUER_PUBLIC_KEYS_VARIABLE)
        )


UNCONFIGURED_VERIFIER = _UnconfiguredVerifier()


# The variable the Artio engines read the run's vault workload token from (a
# path; the engine re-reads the file for every vault request).
WORKLOAD_TOKEN_FILE_VARIABLE = "ARTIO_REVEAL_TOKEN_FILE"
WORKLOAD_TOKEN_EXPIRES_VARIABLE = "ARTIO_ORCHESTRA_WORKLOAD_TOKEN_EXPIRES_AT"


@dataclass
class WorkloadTokenSession:
    """One run's vault workload token, in a file only that run sees."""

    _plan: ExecutionPlan
    _directory: Path
    jti: str
    purpose: Optional[str]
    expires_at: datetime
    _closed: bool = False

    @property
    def plan(self) -> ExecutionPlan:
        return self._plan

    def close(self) -> None:
        if self._closed:
            return
        shutil.rmtree(self._directory, ignore_errors=True)
        self._closed = True


class WorkloadTokenSessionFactory:
    """Delivers ``artio-vault`` workload tokens to the run.

    Unlike the cloud profiles there is nothing to exchange: the Master signed
    the run's token for the vaults, and the Agent writes it to a 0600 file in
    a 0700 directory, names the file in ARTIO_REVEAL_TOKEN_FILE and removes
    the directory when the run ends. The token is in no log, argument or
    environment value; only the file's path is.
    """

    def __init__(self, root: Optional[Path] = None, clock=None, verifier=None) -> None:
        self._root = root
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        # Without one, every token is refused: claims are never read unverified.
        self._verifier = verifier or UNCONFIGURED_VERIFIER
        if root is not None:
            root.mkdir(parents=True, exist_ok=True)
            # nosemgrep: python.lang.security.audit.insecure-file-permissions.insecure-file-permissions -- sets mode 0700 (owner only); the rule flags every os.chmod
            os.chmod(root, 0o700)

    def open(self, plan: ExecutionPlan) -> Optional[WorkloadTokenSession]:
        handle = plan.runtime_identity_ref
        if not handle.startswith(HANDLE_TOKEN_PREFIX):
            return None
        token = handle[len(HANDLE_TOKEN_PREFIX):].strip()
        # Nothing the token says is read, delivered or logged until it has
        # verified: an unsigned handle once reached a run's token file and the
        # audit log with the attacker's claims in both.
        if not _routes_to_vault(token):
            return None
        try:
            claims = self._verifier.verify(token, plan)
        except ValueError as error:
            AUDIT_LOGGER.warning(
                "vault workload token refused",
                extra={
                    "event": "workload_token_delivery", "provider": VAULT_PROVIDER, "outcome": "failure",
                    "reason": str(error), "token_fingerprint": _fingerprint(token),
                    "message_id": plan.message_id, "run_id": plan.schedule_instance_id,
                    "attempt_id": plan.attempt_id, "project_id": plan.project_id, "job_id": plan.job_id,
                },
            )
            raise
        spec = claims.get(SPEC_CLAIM)
        if not isinstance(spec, dict) or spec.get("provider") != VAULT_PROVIDER:
            raise ValueError("identity token is not an artio-vault workload token")
        audit = {
            "event": "workload_token_delivery",
            "provider": VAULT_PROVIDER,
            "purpose": claims.get(PURPOSE_CLAIM),
            "jti": claims.get("jti"),
            "subject": claims.get("sub"),
            "project_id": claims.get("project"),
            "job_id": claims.get("job"),
            "run_id": claims.get("run_id"),
            "attempt_id": claims.get("attempt_id"),
            "target_environment_id": claims.get("environment"),
            "agent_id": claims.get("agent"),
            "message_id": plan.message_id,
        }
        try:
            session = self._deliver(plan, token, claims, spec)
        except Exception as error:
            AUDIT_LOGGER.warning(
                "vault workload token refused",
                extra={**audit, "outcome": "failure", "reason": str(error)},
            )
            raise
        AUDIT_LOGGER.info(
            "vault workload token delivered",
            extra={**audit, "outcome": "success",
                   "expires_at": session.plan.environment[WORKLOAD_TOKEN_EXPIRES_VARIABLE]},
        )
        return session

    def _deliver(self, plan: ExecutionPlan, token: str, claims: dict, spec: dict) -> WorkloadTokenSession:
        if spec.get("v") != SPEC_VERSION:
            raise ValueError("workload token version {!r} is not supported".format(spec.get("v")))
        if plan.execution_mode is not ExecutionMode.LOCAL_POD:
            raise ValueError("vault workload tokens are delivered as files and only support LOCAL_POD execution")
        not_after = claims.get("exp")
        if not isinstance(not_after, (int, float)) or isinstance(not_after, bool):
            raise ValueError("workload token has no expiry")
        expires_at = datetime.fromtimestamp(not_after, tz=timezone.utc)
        now = self._clock()
        if (expires_at - now).total_seconds() <= EXPIRY_MARGIN_SECONDS:
            raise ValueError(
                "vault workload token expired before the run started (expired {}); the dispatch "
                "waited longer than the profile's token_ttl_seconds".format(expires_at.isoformat())
            )
        purpose = claims.get(PURPOSE_CLAIM)
        jti = str(claims.get("jti", ""))
        directory = Path(tempfile.mkdtemp(prefix="artio-orchestra-workload-", dir=self._root))
        # nosemgrep: python.lang.security.audit.insecure-file-permissions.insecure-file-permissions -- sets mode 0700 (owner only); the rule flags every os.chmod
        os.chmod(directory, 0o700)
        try:
            token_file = directory / "token"
            _write_private(token_file, token)
            environment = dict(plan.environment)
            environment[WORKLOAD_TOKEN_FILE_VARIABLE] = str(token_file)
            environment[WORKLOAD_TOKEN_EXPIRES_VARIABLE] = expires_at.isoformat().replace("+00:00", "Z")
            if plan.timeout_seconds is not None:
                remaining = (expires_at - now).total_seconds()
                if remaining < plan.timeout_seconds:
                    LOGGER.warning(
                        "run %s may outlive its vault workload token: it expires in %ds, the job's timeout is %ds",
                        plan.schedule_instance_id or plan.message_id, int(remaining), plan.timeout_seconds,
                    )
            # As for the cloud exchange, the handle stays on the plan so a
            # spot-preemption fallback can deliver it again; a LOCAL_POD job
            # is given only the environment, never the handle.
            prepared = replace(
                plan, environment=MappingProxyType(environment),
                private_paths=(*plan.private_paths, str(directory)),
            )
            return WorkloadTokenSession(
                _plan=prepared,
                _directory=directory,
                jti=jti,
                purpose=purpose if isinstance(purpose, str) else None,
                expires_at=expires_at,
            )
        except Exception:
            shutil.rmtree(directory, ignore_errors=True)
            raise


def _routes_to_vault(token: str) -> bool:
    """Whether the handle's token says it is for the vaults rather than a
    cloud. Used only to pick the factory that verifies it: nothing it says is
    delivered or logged before that factory's verification. A token that
    cannot be decoded at all is a malformed handle."""
    try:
        spec = unverified_claims(token).get(SPEC_CLAIM)
    except ValueError:
        raise ValueError("malformed identity exchange handle") from None
    return isinstance(spec, dict) and spec.get("provider") == VAULT_PROVIDER


class ExchangeDisabledSessionFactory:
    """Fails a run whose dispatch carries an exchange handle on an Agent that
    has not enabled the exchange, instead of starting it without the cloud
    credentials it was dispatched with."""

    def open(self, plan: ExecutionPlan) -> None:
        if plan.runtime_identity_ref.startswith(EXCHANGE_HANDLE_PREFIX):
            raise ValueError(
                "this dispatch carries an oidc-exchange identity but the Agent has not enabled the "
                "identity exchange (ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ENABLED)"
            )
        return None


class CompositeCredentialSessionFactory:
    """The first factory that recognises the plan's identity handle opens it."""

    def __init__(self, *factories: RuntimeCredentialSessionFactory) -> None:
        self._factories = tuple(factory for factory in factories if factory is not None)

    def open(self, plan: ExecutionPlan) -> Optional[RuntimeCredentialSession]:
        for factory in self._factories:
            session = factory.open(plan)
            if session is not None:
                return session
        return None
