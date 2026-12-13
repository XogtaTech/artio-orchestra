import json
import logging
import os
import shutil
import tempfile
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from types import MappingProxyType
from typing import Optional, Protocol

from artio_orchestra_core import ExecutionMode
from artio_orchestra_identity import (
    CloudCredentials,
    IdentityExchanger,
    VaultCredentialResolver,
    VaultCredentials,
)

from artio_orchestra_agent.generic_dag import ExecutionPlan

LOGGER = logging.getLogger("artio_orchestra_agent.runtime_credentials")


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
    ) -> None:
        self._exchanger = exchanger
        self._root = root
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        if root is not None:
            root.mkdir(parents=True, exist_ok=True)
            os.chmod(root, 0o700)

    def open(self, plan: ExecutionPlan) -> Optional[CloudCredentialSession]:
        if not plan.runtime_identity_ref.startswith(EXCHANGE_HANDLE_PREFIX):
            return None
        if plan.execution_mode is not ExecutionMode.LOCAL_POD:
            raise ValueError(
                "exchanged cloud credentials are delivered as files and only support LOCAL_POD execution"
            )
        result = self._exchanger.exchange(plan.runtime_identity_ref)
        credentials = result.credentials
        directory = Path(tempfile.mkdtemp(prefix="artio-orchestra-cloud-", dir=self._root))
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
            prepared = replace(plan, environment=MappingProxyType(environment))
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
