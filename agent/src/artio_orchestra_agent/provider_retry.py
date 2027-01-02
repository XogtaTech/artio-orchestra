"""Bounded retry policy for managed-service provider API calls.

Provider SDKs throttle aggressively (AWS ThrottlingException, HTTP 429/503,
Databricks rate limits). Polling and cancelling can be repeated, and so can a
submission that the service recognises by its request id, or that is looked
for before each attempt: transient provider errors are retried here with capped
exponential backoff instead of failing the execution. A service that runs a job
once for each request is asked through ``submit_once``.
"""

import random
import re
import time
from typing import Any, Callable, Optional


TRANSIENT_MARKERS = (
    "throttling",
    "throttled",
    "ratelimit",
    "rate limit",
    "toomanyrequests",
    "requestlimitexceeded",
    "provisionedthroughputexceeded",
    "limitexceeded",
    "internalerror",
    "internalservererror",
    "serviceunavailable",
    "temporarilyunavailable",
    "bad gateway",
    "429",
    "500",
    "502",
    "503",
    "504",
    "readtimeout",
    "connecttimeout",
    "endpointconnection",
    "connectionclosed",
)

#: The service turned the request away before it did anything for it.
_TURNED_AWAY = ("throttl", "ratelimit", "rate limit", "toomanyrequests", "requestlimitexceeded", "429")

NON_TRANSIENT_MARKERS = (
    "accessdenied",
    "unauthorized",
    "forbidden",
    "notfound",
    "no such",
    "invalid",
    "validation",
    "conflict",
)


def _text(error: BaseException) -> str:
    parts = [type(error).__name__]
    code = getattr(error, "code", None) or getattr(error, "error_code", None)
    if code:
        parts.append(str(code))
    response = getattr(error, "response", None)
    status = None
    if isinstance(response, dict):
        meta = response.get("ResponseMetadata", {})
        status = meta.get("HTTPStatusCode")
        parts.append(str(response.get("Error", {}).get("Code", "")))
    status = status or getattr(error, "status_code", None) or getattr(error, "status", None)
    if status:
        parts.append(str(status))
    parts.append(str(error))
    return " ".join(parts).lower()


#: An answer about the thing asked for: it is not there, or not for us to see.
_DEFINITE = re.compile(
    r"\b(401|403|404|410)\b|not ?found|no such|does ?n[o']t exist|unknown \S.* handle"
    r"|access ?denied|unauthorized|forbidden|permission")


def is_definite(error: BaseException) -> bool:
    """Whether a service has answered, and asking again will not change it."""
    return _DEFINITE.search(_text(error)) is not None


class SubmissionUnknown(RuntimeError):
    """A job was submitted, and whether the service took it is not known. It
    must not be submitted again: the service would run it again."""


def submit_once(operation: Callable[[], Any]) -> Any:
    """Submit to a service that does not recognise a request it had before.
    An error 500, or no answer, can come after the job has run."""
    try:
        return operation()
    except Exception as error:
        if any(marker in _text(error) for marker in _TURNED_AWAY):
            raise
        raise SubmissionUnknown(kind_of(error)) from error


def kind_of(error: BaseException) -> str:
    """What kind of error it is, without its message: a library's can carry a
    URL or a credential."""
    response = getattr(error, "response", None)
    code = response.get("Error", {}).get("Code") if isinstance(response, dict) else None
    return "{} {}".format(type(error).__name__, code) if re.fullmatch(r"[\w.]{1,80}", str(code or "")) else (
        type(error).__name__)


def is_transient(error: BaseException) -> bool:
    if isinstance(error, SubmissionUnknown):
        return False
    text = _text(error)
    if any(marker in text for marker in NON_TRANSIENT_MARKERS):
        return False
    return any(marker in text for marker in TRANSIENT_MARKERS)


def call_with_retries(
    operation: Callable[[], Any],
    *,
    max_attempts: int = 4,
    base_seconds: float = 0.5,
    max_seconds: float = 10.0,
    sleeper: Callable[[float], None] = time.sleep,
    jitter: Optional[Callable[[], float]] = None,
) -> Any:
    """Run ``operation``, retrying transient provider failures.

    Client errors (bad names, denied identities, missing jobs) fail
    immediately; only throttling and service-side faults consume attempts.
    """
    if max_attempts < 1:
        raise ValueError("retry max_attempts must be positive")
    jitter = jitter or random.random
    for attempt in range(1, max_attempts + 1):
        try:
            return operation()
        except Exception as error:
            if attempt == max_attempts or not is_transient(error):
                raise
            delay = min(max_seconds, base_seconds * (2 ** (attempt - 1)))
            sleeper(delay * (0.5 + 0.5 * jitter()))
