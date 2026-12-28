"""Agent side of the identity exchange: redeem a dispatch's handle with the
cloud's token service for short-lived credentials.

Plain HTTPS through the standard library, no cloud SDK:

- AWS: STS ``AssumeRoleWithWebIdentity`` (an unsigned Query API call).
- GCP: Security Token Service ``/v1/token`` (RFC 8693 token exchange) for a
  federated token, then IAM Credentials ``generateAccessToken`` to
  impersonate the service account.
- Azure: the Microsoft identity platform v2 token endpoint, client-credentials
  grant with the OIDC token as the client assertion.

Credentials returned here are held in memory, written only to the run's own
0600 files by the Agent's credential session, and never logged. Every
exchange, successful or not, writes one audit log record without secrets.
"""

import json
import logging
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ElementTree
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import MappingProxyType
from typing import Any, Callable, Dict, Iterable, Mapping, Optional, Tuple
from urllib.parse import urlsplit

from artio_orchestra_identity import egressproxy
from artio_orchestra_identity.exchange import SPEC_VERSION, decode_handle
from artio_orchestra_identity.oidc_issuer import require_https_url


AUDIT_LOGGER = logging.getLogger("artio-orchestra.identity.exchange")
MAX_RESPONSE_BYTES = 1024 * 1024
HTTP_TIMEOUT_SECONDS = 10.0
# A token this close to its expiry is not presented: the cloud would reject
# it on arrival, and the error would read as a trust-policy problem.
EXPIRY_MARGIN_SECONDS = 5
# Clouds may round expiries; allow this much beyond what was asked for.
CLOCK_SKEW_SECONDS = 120

_DEFAULT_HOSTS = (
    re.compile(r"^sts(\.[a-z0-9-]+)?\.amazonaws\.com(\.cn)?$"),
    re.compile(r"^sts(-fips)?\.[a-z0-9-]+\.amazonaws\.com$"),
    re.compile(r"^sts\.googleapis\.com$"),
    re.compile(r"^iamcredentials\.googleapis\.com$"),
    re.compile(r"^login\.microsoftonline\.(com|us)$"),
    re.compile(r"^login\.chinacloudapi\.cn$"),
)

GCP_TOKEN_EXCHANGE_GRANT = "urn:ietf:params:oauth:grant-type:token-exchange"
GCP_ACCESS_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:access_token"
GCP_JWT_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:jwt"
AZURE_ASSERTION_TYPE = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"


class ExchangeError(RuntimeError):
    """An exchange that did not produce credentials.

    ``code`` is the provider's error code when it gave one
    (``InvalidIdentityToken``, ``invalid_grant``, ``PERMISSION_DENIED``,
    ``AADSTS700213``...); ``denied`` is true when the provider refused the
    identity rather than failing to answer. ``unavailable`` is true when it
    did not answer, or said that it cannot now: the same can be asked again.
    """

    def __init__(
        self, message: str, code: str = "", denied: bool = False, status: int = 0, unavailable: bool = False,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.denied = denied
        self.status = status
        self.unavailable = unavailable or status >= 500 or status == 429


@dataclass(frozen=True)
class CloudCredentials:
    provider: str
    principal: str
    expires_at: datetime
    values: Mapping[str, str] = field(repr=False)
    region: Optional[str] = None


@dataclass(frozen=True)
class ExchangeResult:
    credentials: CloudCredentials
    spec: Mapping[str, Any]


@dataclass(frozen=True)
class HttpResponse:
    status: int
    body: bytes = field(repr=False)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    # A redirect would replay the form, token included, somewhere the
    # endpoint policy never approved; none of these APIs redirect.
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class UrllibTransport:
    def __init__(self, timeout: float = HTTP_TIMEOUT_SECONDS) -> None:
        self._timeout = timeout
        # The proxy variables are read by the estate's proxy rule, not
        # urllib's: a token-service host under NO_PROXY or always direct is
        # reached directly, and a malformed variable is refused here.
        self._opener = urllib.request.build_opener(egressproxy.ProxyHandler(), _NoRedirect())

    def post(self, url: str, headers: Mapping[str, str], body: bytes) -> HttpResponse:
        request = urllib.request.Request(url, data=body, headers=dict(headers), method="POST")
        try:
            with self._opener.open(request, timeout=self._timeout) as response:
                return HttpResponse(response.status, response.read(MAX_RESPONSE_BYTES + 1))
        except urllib.error.HTTPError as error:
            try:
                return HttpResponse(error.code, error.read(MAX_RESPONSE_BYTES + 1))
            finally:
                error.close()


class EndpointPolicy:
    """Which token-service endpoints the Agent will present a token to.

    The default is the public AWS STS, Google STS / IAM Credentials and
    Microsoft identity platform hosts. Anything else (VPC endpoints, sovereign
    clouds, local fakes) is listed explicitly as an origin.
    """

    def __init__(self, extra_origins: Iterable[str] = ()) -> None:
        origins = set()
        for origin in extra_origins:
            origin = origin.strip().rstrip("/")
            if not origin:
                continue
            parts = urlsplit(origin)
            if parts.scheme not in ("https", "http") or not parts.hostname or parts.path not in ("", "/"):
                raise ValueError("allowed exchange endpoint must be an origin like https://host[:port]")
            if parts.scheme == "http":
                require_https_url(origin, "allowed exchange endpoint {}".format(origin))
            origins.add(self._origin(parts))
        self._origins = frozenset(origins)

    @staticmethod
    def _origin(parts) -> str:
        port = parts.port or (443 if parts.scheme == "https" else 80)
        return "{}://{}:{}".format(parts.scheme, parts.hostname.lower(), port)

    def check(self, url: str) -> None:
        parts = urlsplit(url)
        if not parts.hostname:
            raise ExchangeError("exchange endpoint has no host")
        if self._origin(parts) in self._origins:
            return
        if parts.scheme == "https" and parts.port in (None, 443) and any(
            pattern.match(parts.hostname.lower()) for pattern in _DEFAULT_HOSTS
        ):
            return
        raise ExchangeError(
            "exchange endpoint {}://{} is not allowed on this Agent; list it in "
            "ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ALLOWED_ENDPOINTS".format(parts.scheme, parts.netloc)
        )


def _parse_time(value: Any, what: str) -> datetime:
    if not isinstance(value, str) or not value:
        raise ExchangeError("{} response has no expiry".format(what))
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    # Google returns up to nine fractional digits; Python parses six.
    match = re.match(r"^(.*T\d\d:\d\d:\d\d)(\.\d+)?([+-]\d\d:\d\d)$", text)
    if match:
        fraction = (match.group(2) or "")[:7]
        text = match.group(1) + fraction + match.group(3)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as error:
        raise ExchangeError("{} response expiry is not a timestamp".format(what)) from error
    if parsed.tzinfo is None:
        raise ExchangeError("{} response expiry has no time zone".format(what))
    return parsed.astimezone(timezone.utc)


class IdentityExchanger:
    def __init__(
        self,
        transport: Optional[Any] = None,
        endpoint_policy: Optional[EndpointPolicy] = None,
        token_files: Iterable[str] = (),
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._transport = transport or UrllibTransport()
        self._endpoints = endpoint_policy or EndpointPolicy()
        self._token_files = frozenset(str(Path(path)) for path in token_files if str(path).strip())
        self._clock = clock

    def exchange(self, handle: str) -> ExchangeResult:
        try:
            spec, token = decode_handle(handle)
        except ValueError as error:
            self._audit({}, "failure", reason=str(error))
            raise ExchangeError(str(error)) from error
        started = self._clock()
        try:
            if spec.get("v") != SPEC_VERSION:
                raise ExchangeError("identity exchange handle version {!r} is not supported".format(spec.get("v")))
            not_after = spec.get("not_after")
            if not isinstance(not_after, (int, float)) or isinstance(not_after, bool):
                raise ExchangeError("identity exchange handle has no expiry")
            if started + EXPIRY_MARGIN_SECONDS >= not_after:
                raise ExchangeError(
                    "identity exchange token expired before the run started (expired {}); "
                    "the dispatch waited longer than the profile's token_ttl_seconds".format(
                        datetime.fromtimestamp(not_after, tz=timezone.utc).isoformat()
                    ),
                    code="ExpiredBeforeExchange",
                )
            if token is None:
                token = self._read_token_file(spec.get("token_file"))
            provider = spec.get("provider")
            if provider == "aws":
                credentials = self._aws(spec, token)
            elif provider == "gcp":
                credentials = self._gcp(spec, token)
            elif provider == "azure":
                credentials = self._azure(spec, token)
            else:
                raise ExchangeError("unknown identity exchange provider {!r}".format(provider))
            now = datetime.fromtimestamp(self._clock(), tz=timezone.utc)
            if credentials.expires_at <= now:
                raise ExchangeError("{} returned credentials that have already expired".format(provider))
        except ExchangeError as error:
            self._audit(spec, "failure", reason=_redact(str(error), token), code=error.code,
                        denied=error.denied, elapsed=self._clock() - started)
            raise ExchangeError(_redact(str(error), token), error.code, error.denied, error.status, error.unavailable) from None
        except Exception as error:
            message = _redact("{}: {}".format(type(error).__name__, error), token)
            self._audit(spec, "failure", reason=message, elapsed=self._clock() - started)
            raise ExchangeError(message) from None
        self._audit(spec, "success", expires_at=credentials.expires_at.isoformat(),
                    elapsed=self._clock() - started)
        return ExchangeResult(credentials=credentials, spec=MappingProxyType(dict(spec)))

    def _read_token_file(self, token_file: Any) -> str:
        if not isinstance(token_file, str) or not token_file:
            raise ExchangeError("identity exchange handle names no token")
        if str(Path(token_file)) not in self._token_files:
            raise ExchangeError(
                "upstream token file {} is not allowed on this Agent; list it in "
                "ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_TOKEN_FILES".format(token_file)
            )
        try:
            token = Path(token_file).read_text(encoding="utf-8").strip()
        except OSError as error:
            raise ExchangeError("upstream token file {} cannot be read".format(token_file)) from error
        if not token:
            raise ExchangeError("upstream token file {} is empty".format(token_file))
        return token

    def _post(self, url: str, headers: Mapping[str, str], body: bytes, what: str) -> Tuple[int, bytes]:
        self._endpoints.check(url)
        try:
            response = self._transport.post(url, headers, body)
        except (OSError, urllib.error.URLError) as error:
            raise ExchangeError("{} is unreachable: {}".format(what, getattr(error, "reason", error)), unavailable=True) from None
        if len(response.body) > MAX_RESPONSE_BYTES:
            raise ExchangeError("{} response is too large".format(what), status=response.status)
        return response.status, response.body

    # AWS -----------------------------------------------------------------

    def _aws(self, spec: Mapping[str, Any], token: str) -> CloudCredentials:
        form = {
            "Action": "AssumeRoleWithWebIdentity",
            "Version": "2011-06-15",
            "RoleArn": spec["role_arn"],
            "RoleSessionName": spec["session_name"],
            "WebIdentityToken": token,
            "DurationSeconds": str(int(spec["duration_seconds"])),
        }
        if spec.get("session_policy"):
            form["Policy"] = spec["session_policy"]
        status, body = self._post(
            spec["sts_endpoint"] + "/",
            {"Content-Type": "application/x-www-form-urlencoded; charset=utf-8", "Accept": "application/xml"},
            urllib.parse.urlencode(form).encode("utf-8"),
            "AWS STS",
        )
        try:
            root = ElementTree.fromstring(body)  # nosec B314 -- FP: the AWS STS response over TLS; stdlib ElementTree resolves no external entities and expat >= 2.4.1 bounds entity expansion
        except ElementTree.ParseError:
            raise ExchangeError("AWS STS returned HTTP {} without an XML body".format(status), status=status) from None
        if status != 200 or _local(root.tag) == "ErrorResponse":
            code = _xml_text(root, "Code") or "HTTP{}".format(status)
            message = _xml_text(root, "Message") or "no message"
            raise ExchangeError(
                "AWS STS refused AssumeRoleWithWebIdentity: {}: {}".format(code, message[:300]),
                code=code,
                denied=code in {"AccessDenied", "InvalidIdentityToken", "ExpiredTokenException",
                                "IDPRejectedClaim", "PackedPolicyTooLarge"} or status in (400, 403),
                status=status,
            )
        values = {
            "access_key_id": _xml_text(root, "AccessKeyId"),
            "secret_access_key": _xml_text(root, "SecretAccessKey"),
            "session_token": _xml_text(root, "SessionToken"),
        }
        if not all(values.values()):
            raise ExchangeError("AWS STS response has no credentials", status=status)
        expires_at = _parse_time(_xml_text(root, "Expiration"), "AWS STS")
        self._bounded(expires_at, int(spec["duration_seconds"]), "AWS STS")
        return CloudCredentials(
            provider="aws",
            principal=_xml_text(root, "Arn") or spec["role_arn"],
            expires_at=expires_at,
            values=MappingProxyType(values),
            region=spec.get("region"),
        )

    # GCP -----------------------------------------------------------------

    def _gcp(self, spec: Mapping[str, Any], token: str) -> CloudCredentials:
        form = {
            "grant_type": GCP_TOKEN_EXCHANGE_GRANT,
            "audience": spec["workload_identity_provider"],
            "scope": "https://www.googleapis.com/auth/cloud-platform",
            "requested_token_type": GCP_ACCESS_TOKEN_TYPE,
            "subject_token": token,
            "subject_token_type": GCP_JWT_TOKEN_TYPE,
        }
        status, body = self._post(
            spec["sts_endpoint"],
            {"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"},
            urllib.parse.urlencode(form).encode("utf-8"),
            "Google STS",
        )
        document = _json(body, "Google STS", status)
        if status != 200 or "error" in document:
            code = str(document.get("error") or "HTTP{}".format(status))
            raise ExchangeError(
                "Google STS refused the token exchange: {}: {}".format(
                    code, str(document.get("error_description", "no description"))[:300]
                ),
                code=code, denied=status in (400, 401, 403), status=status,
            )
        federated = document.get("access_token")
        if not isinstance(federated, str) or not federated:
            raise ExchangeError("Google STS response has no access_token", status=status)
        url = "{}/v1/projects/-/serviceAccounts/{}:generateAccessToken".format(
            spec["iamcredentials_endpoint"], urllib.parse.quote(spec["service_account"], safe="@.")
        )
        status, body = self._post(
            url,
            {
                "Content-Type": "application/json",
                "Accept": "application/json",
                "Authorization": "Bearer " + federated,
            },
            json.dumps({
                "scope": list(spec["scopes"]),
                "lifetime": "{}s".format(int(spec["lifetime_seconds"])),
            }).encode("utf-8"),
            "Google IAM Credentials",
        )
        document = _json(body, "Google IAM Credentials", status)
        if status != 200 or "error" in document:
            error = document.get("error") if isinstance(document.get("error"), Mapping) else {}
            code = str(error.get("status") or "HTTP{}".format(status))
            raise ExchangeError(
                "Google IAM Credentials refused to impersonate {}: {}: {}".format(
                    spec["service_account"], code, str(error.get("message", "no message"))[:300]
                ),
                code=code, denied=status in (401, 403), status=status,
            )
        access_token = document.get("accessToken")
        if not isinstance(access_token, str) or not access_token:
            raise ExchangeError("Google IAM Credentials response has no accessToken", status=status)
        expires_at = _parse_time(document.get("expireTime"), "Google IAM Credentials")
        self._bounded(expires_at, int(spec["lifetime_seconds"]), "Google IAM Credentials")
        return CloudCredentials(
            provider="gcp",
            principal=spec["service_account"],
            expires_at=expires_at,
            values=MappingProxyType({"access_token": access_token, "token_type": "Bearer"}),
        )

    # Azure ---------------------------------------------------------------

    def _azure(self, spec: Mapping[str, Any], token: str) -> CloudCredentials:
        form = {
            "client_id": spec["client_id"],
            "scope": spec["scope"],
            "grant_type": "client_credentials",
            "client_assertion_type": AZURE_ASSERTION_TYPE,
            "client_assertion": token,
        }
        url = "{}/{}/oauth2/v2.0/token".format(
            spec["authority_host"], urllib.parse.quote(spec["tenant_id"], safe="")
        )
        requested_at = self._clock()
        status, body = self._post(
            url,
            {"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"},
            urllib.parse.urlencode(form).encode("utf-8"),
            "Microsoft Entra",
        )
        document = _json(body, "Microsoft Entra", status)
        if status != 200 or "error" in document:
            codes = document.get("error_codes")
            code = (
                "AADSTS{}".format(codes[0]) if isinstance(codes, list) and codes
                else str(document.get("error") or "HTTP{}".format(status))
            )
            description = str(document.get("error_description", "no description")).splitlines()[0]
            raise ExchangeError(
                "Microsoft Entra refused the client assertion: {}: {}".format(code, description[:300]),
                code=code, denied=status in (400, 401, 403), status=status,
            )
        access_token = document.get("access_token")
        if not isinstance(access_token, str) or not access_token:
            raise ExchangeError("Microsoft Entra response has no access_token", status=status)
        try:
            expires_in = int(document.get("expires_in"))
        except (TypeError, ValueError):
            raise ExchangeError("Microsoft Entra response has no expires_in", status=status) from None
        if expires_in <= 0:
            raise ExchangeError("Microsoft Entra returned an expired token", status=status)
        return CloudCredentials(
            provider="azure",
            principal=spec["client_id"],
            expires_at=datetime.fromtimestamp(requested_at, tz=timezone.utc) + timedelta(seconds=expires_in),
            values=MappingProxyType({
                "access_token": access_token,
                "token_type": str(document.get("token_type", "Bearer")),
            }),
        )

    def _bounded(self, expires_at: datetime, requested_seconds: int, what: str) -> None:
        latest = datetime.fromtimestamp(self._clock(), tz=timezone.utc) + timedelta(
            seconds=requested_seconds + CLOCK_SKEW_SECONDS
        )
        if expires_at > latest:
            raise ExchangeError("{} returned credentials that outlive the requested duration".format(what))

    def _audit(self, spec: Mapping[str, Any], outcome: str, **fields: Any) -> None:
        record = {
            "event": "identity_exchange",
            "outcome": outcome,
            "provider": spec.get("provider"),
            "profile": spec.get("profile"),
            "project_id": spec.get("project"),
            "job_id": spec.get("job"),
            "run_id": spec.get("run_id"),
            "attempt_id": spec.get("attempt_id"),
            "target_environment_id": spec.get("environment"),
            "agent_id": spec.get("agent"),
            "principal": spec.get("role_arn") or spec.get("service_account") or spec.get("client_id"),
            **fields,
        }
        if outcome == "success":
            AUDIT_LOGGER.info("identity exchange succeeded", extra=record)
        else:
            AUDIT_LOGGER.warning("identity exchange failed", extra=record)


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _xml_text(root, name: str) -> str:
    for element in root.iter():
        if _local(element.tag) == name:
            return (element.text or "").strip()
    return ""


def _json(body: bytes, what: str, status: int) -> Dict[str, Any]:
    try:
        document = json.loads(body.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        raise ExchangeError("{} returned HTTP {} without a JSON body".format(what, status), status=status) from None
    if not isinstance(document, dict):
        raise ExchangeError("{} returned HTTP {} with an unexpected body".format(what, status), status=status)
    return document


def _redact(message: str, token: Optional[str]) -> str:
    if token:
        message = message.replace(token, "[redacted]")
    # Anything shaped like a JWT, or the start of one cut short by
    # truncation, goes too, whoever echoed it.
    return re.sub(r"eyJ[\w-]*(?:\.[\w-]*){0,2}", "[redacted]", message)
