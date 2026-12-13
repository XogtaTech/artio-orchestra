"""Secret files for tests.

Orchestra reads its secrets from the file a NAME_FILE variable names and
refuses the plain variable unless -allow-env-secrets is set
(artio_orchestra_core.secretenv), so a test that hands settings a password
hands them a file, as a deployment does.
"""

import atexit
import hashlib
import os
import shutil
import tempfile

_directory = None


def secret_file(value: str) -> str:
    """The path of an owner-only file holding value; one file per value."""
    global _directory
    if _directory is None:
        _directory = tempfile.mkdtemp(prefix="artio-orchestra-secrets-")
        atexit.register(shutil.rmtree, _directory, True)
    path = os.path.join(_directory, hashlib.sha256(value.encode("utf-8")).hexdigest()[:16])
    if not os.path.exists(path):
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w") as handle:
            handle.write(value + "\n")
    return path
