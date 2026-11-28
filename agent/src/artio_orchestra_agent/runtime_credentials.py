import json
import os
import shutil
import tempfile
from dataclasses import dataclass, replace
from pathlib import Path
from types import MappingProxyType
from typing import Optional, Protocol

from artio_orchestra_core import ExecutionMode
from artio_orchestra_identity import VaultCredentialResolver, VaultCredentials

from artio_orchestra_agent.generic_dag import ExecutionPlan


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
