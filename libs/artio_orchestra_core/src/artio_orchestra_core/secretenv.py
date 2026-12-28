"""Read a secret from the file named by NAME_FILE, never by default from NAME.

The file is the supported form. An environment variable is readable by
anything that can read the process environment -- /proc/<pid>/environ for the
same user or root, ``docker inspect``, a crash reporter, every job the Agent
starts, since a job inherits the Agent's environment -- and it outlives the
moment it was needed. A file can be owned by the service user, mode 0400, and
mounted from a secrets store: Kubernetes and Docker secrets and systemd's
LoadCredential= all produce exactly that.

So a secret supplied only as the plain variable NAME is refused at startup,
with an error naming NAME and NAME_FILE. An operator who cannot move a secret
into a file yet opts in, for the whole process, with ``-allow-env-secrets``
(the processes with a command line accept it) or ``ARTIO_ALLOW_ENV_SECRETS=1``;
the variable is then accepted with one warning per variable. Artio Keyring,
Artio Custody and Artio Ingest read their secrets by the same rules and the
same two names.

``-require-secret-files`` and ``ARTIO_REQUIRE_SECRET_FILES`` were the opt-in
to this behaviour before it was the default. They are still accepted and
change nothing on their own; set together with the opt-out, the stricter one
wins and environment secrets stay refused.

Whatever the mode, a variable that has been read (or refused) is removed from
``os.environ`` so that nothing this process starts inherits it. Removing it
cannot scrub the copy the kernel placed on the stack at exec, which is why
the file is the recommendation rather than an equivalent.

What this cannot reach: a variable a library reads by itself, without asking
this module. libpq reads PGPASSWORD, the AWS, Google and Azure SDKs read their
own credential variables, and a job reads whatever its own code reads. Those
are untouched here; keep them out of the environment by configuration
(a passfile, a role, workload identity) rather than by this switch.
"""

import logging
import os
import stat
import sys
from typing import Dict, Iterable, Mapping, Optional, Tuple
from urllib.parse import parse_qs, urlsplit

FILE_SUFFIX = "_FILE"
ALLOW_ENV = "ARTIO_ALLOW_ENV_SECRETS"
ALLOW_FLAG = "allow-env-secrets"
REQUIRE_ENV = "ARTIO_REQUIRE_SECRET_FILES"
REQUIRE_FLAG = "require-secret-files"
# A key or a token is tens of bytes and a DSN or a webhook map a few hundred;
# a file much larger than this is the wrong file.
MAX_FILE_BYTES = 64 * 1024

LOGGER = logging.getLogger("artio_orchestra.secrets")

_TRUE = {"1", "t", "true", "yes", "on"}
_FALSE = {"0", "f", "false", "no", "off"}


class SecretError(ValueError):
    """A secret could not be read as configured. Never carries the value."""


class EnvSecretRefused(SecretError):
    """A secret was supplied as a plain environment variable, which is refused."""


class SecretGivenTwice(SecretError):
    """A secret was supplied both as NAME and as NAME_FILE."""


class SecretFilePermissions(SecretError):
    """A secret file is readable or writable by someone other than its owner."""


# The command-line switches, for the processes that have a command line. The
# environment switches are read from whatever mapping the caller reads its
# settings from, so a test or an embedding can pass its own.
_flags = {"allow": False, "require": False}
# Variables read from os.environ, kept here once they have been removed from
# it, so that a second reader in the same process gets the same value.
_resolved: Dict[str, str] = {}
_warned = set()


def configure(allow: bool = False, require: bool = False) -> None:
    """Record the command-line switches: -allow-env-secrets and
    -require-secret-files. Call before any settings are read."""
    _flags["allow"] = bool(allow)
    _flags["require"] = bool(require)


def add_arguments(parser) -> None:
    """Add -allow-env-secrets and -require-secret-files to an argparse parser
    (each also spelled with two dashes)."""
    parser.add_argument(
        "--" + ALLOW_FLAG, "-" + ALLOW_FLAG,
        dest="allow_env_secrets", action="store_true",
        help="accept a secret given as a plain environment variable NAME, with a "
        "warning, instead of refusing it and asking for NAME_FILE (or {}=1)".format(ALLOW_ENV),
    )
    parser.add_argument(
        "--" + REQUIRE_FLAG, "-" + REQUIRE_FLAG,
        dest="require_secret_files", action="store_true",
        help="refuse secrets given as plain environment variables: the default, "
        "kept for compatibility; wins over --{}".format(ALLOW_FLAG),
    )


def configure_from_arguments(parsed) -> None:
    """configure() from a namespace that add_arguments() populated."""
    configure(
        allow=getattr(parsed, "allow_env_secrets", False),
        require=getattr(parsed, "require_secret_files", False),
    )


def parse_switch(name: str, raw: Optional[str]) -> Optional[bool]:
    """A boolean environment switch: None when unset or empty, an error when
    the value is not one of 1/0, true/false, t/f, yes/no, on/off. An operator
    who meant to turn something on should not find out from a breach that it
    was not."""
    value = (raw or "").strip()
    if not value:
        return None
    if value.lower() in _TRUE:
        return True
    if value.lower() in _FALSE:
        return False
    raise SecretError("{}={!r} is not a boolean; use 1 or 0".format(name, value))


def _modes(environment: Mapping[str, str]) -> Tuple[bool, bool]:
    allow = _flags["allow"] or bool(parse_switch(ALLOW_ENV, environment.get(ALLOW_ENV)))
    require = _flags["require"] or bool(parse_switch(REQUIRE_ENV, environment.get(REQUIRE_ENV)))
    return allow, require


def environment_secrets_allowed(environment: Optional[Mapping[str, str]] = None) -> bool:
    """Whether a plain environment variable is accepted as a secret: only when
    opted in, and never when -require-secret-files is also set."""
    allow, require = _modes(os.environ if environment is None else environment)
    return allow and not require


def dsn_has_password(dsn: str) -> bool:
    """Whether a PostgreSQL DSN, URL or keyword/value form, carries a password.
    A URL that does not parse is assumed to, so a malformed DSN is never let
    through on a guess."""
    text = dsn.strip()
    if text.startswith(("postgres://", "postgresql://")):
        try:
            parts = urlsplit(text)
            if parts.password is not None:
                return True
            return any(value for value in parse_qs(parts.query).get("password", []))
        except ValueError:
            return True
    # Keyword/value form, "host=db password=x" or "password = x": any token
    # whose key is password.
    for token in text.split():
        key, _, _ = token.partition("=")
        if key.lower() == "password":
            return True
    return False


def _groups() -> Iterable[int]:
    try:
        return {os.getegid(), *os.getgroups()}
    except (AttributeError, OSError):
        return set()


def read_file(path: str, name: str = "secret") -> str:
    """Read a secret file, trimmed of surrounding whitespace.

    Refused: anything but a regular file (symbolic links are followed, as
    Kubernetes mounts secrets through one); a file larger than MAX_FILE_BYTES;
    a file anyone else may write; a file other users may read. Group read is
    accepted only when the file's group is one this process is in -- the
    shape the kubelet gives a secret volume when the pod sets fsGroup, which
    is the only way a non-root container can read one.
    """
    try:
        with open(path, "rb") as handle:
            info = os.fstat(handle.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise SecretError("{}: {} is not a regular file".format(name, path))
            mode = stat.S_IMODE(info.st_mode)
            if sys.platform != "win32":
                group_read_only = (mode & 0o077) == 0o040 and info.st_gid in _groups()
                if mode & 0o077 and not group_read_only:
                    raise SecretFilePermissions(
                        "{}: {} is mode {:04o}; make it 0400 or 0600 and owned by the service "
                        "user (Kubernetes: defaultMode 0400 with the pod's fsGroup; Docker "
                        "Compose secrets: mode 0400; systemd LoadCredential= already does "
                        "this)".format(name, path, mode)
                    )
            if info.st_size > MAX_FILE_BYTES:
                raise SecretError("{}: {} is {} bytes, more than a secret should be".format(
                    name, path, info.st_size))
            data = handle.read(MAX_FILE_BYTES + 1)
    except OSError as error:
        raise SecretError("{}: cannot read {}: {}".format(name, path, error.strerror or error)) from None
    if len(data) > MAX_FILE_BYTES:
        raise SecretError("{}: {} grew past {} bytes".format(name, path, MAX_FILE_BYTES))
    try:
        return data.decode("utf-8").strip()
    except UnicodeDecodeError:
        raise SecretError("{}: {} is not UTF-8 text".format(name, path)) from None


def refusal(name: str, require: bool = False) -> str:
    """The startup error for NAME supplied in the environment. Names the
    variable, its file form and the opt-in; never the value."""
    message = (
        "{name} is set in the environment, and secrets are read from files by default: "
        "put it in a file owned by the service user (mode 0400) and set {name}{suffix} to "
        "its path, or opt in to environment secrets with -{flag} (or {env}=1)"
    ).format(name=name, suffix=FILE_SUFFIX, flag=ALLOW_FLAG, env=ALLOW_ENV)
    if require:
        message += (
            "; -{} or {} is also set, and the stricter setting wins".format(REQUIRE_FLAG, REQUIRE_ENV)
        )
    return message


def warning(name: str) -> str:
    """The warning for NAME accepted from the environment under the opt-in."""
    return (
        "{name} was read from the environment, where anything that can read this "
        "process's environment can read it too; set {name}{suffix} naming an owner-only "
        "file instead (the environment form is accepted only because -{flag} or {env}=1 "
        "is set)"
    ).format(name=name, suffix=FILE_SUFFIX, flag=ALLOW_FLAG, env=ALLOW_ENV)


class FileSecret(str):
    """A secret read from a file, which is read again when asked: whoever
    changes the secret writes a new file, and this process may live on."""

    path: str
    name: str

    def __new__(cls, value: str, path: str, name: str) -> "FileSecret":
        secret = super().__new__(cls, value)
        secret.path, secret.name = path, name
        return secret

    def reread(self) -> "FileSecret":
        """What the file holds now, or this when it can't be read any more:
        some are gone once they have been read."""
        try:
            return FileSecret(read_file(self.path, self.name) or self, self.path, self.name)
        except SecretError:
            return self


def load(name: str, environment: Optional[Mapping[str, str]] = None, *, dsn: bool = False) -> str:
    """The secret called name: the contents of the file named by name_FILE,
    or, only when opted in, the value of name. "" when neither is set; the
    caller decides whether that is fatal.

    With dsn=True a value without a password in it is configuration rather
    than a secret (the password in a passfile, or certificate
    authentication) and is accepted from the environment in every mode, as
    Artio Custody accepts such a DSN.

    Both forms set is refused in every mode: two sources disagreeing is a
    misconfiguration, and picking one silently is how the wrong credential
    gets used. Reading from os.environ removes name from it.
    """
    process = environment is None or environment is os.environ
    values = os.environ if environment is None else environment
    path = values.get(name + FILE_SUFFIX, "").strip()
    inline = values.get(name, "")
    if process and not inline and not path and name in _resolved:
        return _resolved[name]
    if path and inline.strip():
        _forget(process, name)
        raise SecretGivenTwice(
            "{name} and {name}{suffix} are both set; set only {name}{suffix}".format(
                name=name, suffix=FILE_SUFFIX)
        )
    if path:
        value = FileSecret(read_file(path, name + FILE_SUFFIX), path, name + FILE_SUFFIX)
    elif inline.strip():
        value = inline.strip()
        if not (dsn and not dsn_has_password(value)):
            allow, require = _modes(values)
            if not allow or require:
                _forget(process, name)
                raise EnvSecretRefused(refusal(name, require))
            if name not in _warned:
                _warned.add(name)
                LOGGER.warning(warning(name))
    else:
        return ""
    if process:
        _resolved[name] = value
        os.environ.pop(name, None)
    return value


def require(name: str, environment: Optional[Mapping[str, str]] = None, *, dsn: bool = False) -> str:
    """load(), refusing to start when neither name nor name_FILE is set."""
    value = load(name, environment, dsn=dsn)
    if not value:
        raise ValueError("{name} is required: set {name}{suffix} to a file holding it".format(
            name=name, suffix=FILE_SUFFIX))
    return value


def _forget(process: bool, name: str) -> None:
    if process:
        os.environ.pop(name, None)


def _reset() -> None:
    """For tests: forget flags, cached values and warnings."""
    configure()
    _resolved.clear()
    _warned.clear()
