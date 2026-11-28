from pathlib import Path
from typing import Protocol, Union

from artio_orchestra_secrets.models import SecretReference, SecretValue


class SecretStore(Protocol):
    def get(self, reference: Union[str, SecretReference]) -> SecretValue:
        ...


class MountedSecretStore:
    def __init__(self, root: Union[str, Path]) -> None:
        self._root = Path(root).resolve(strict=True)
        if not self._root.is_dir():
            raise ValueError("secret mount root must be a directory")

    def get(self, reference: Union[str, SecretReference]) -> SecretValue:
        secret_ref = (
            SecretReference.parse(reference)
            if isinstance(reference, str)
            else reference
        )
        path = (self._root / secret_ref.name / secret_ref.key).resolve(strict=True)
        try:
            path.relative_to(self._root)
        except ValueError as error:
            raise ValueError("secret path resolves outside mount root") from error
        if not path.is_file():
            raise ValueError("secret path must resolve to a file")
        return SecretValue(path.read_bytes())