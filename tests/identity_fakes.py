"""Fake cloud token services for the identity exchange tests.

Each fake is modelled on the provider's documented API — request parameters,
success body and error body — and verifies the presented OIDC token the way
the provider does: it fetches the issuer's discovery document and JWKS from
the token's ``iss``, checks the RS256 signature, ``exp``/``nbf``, the
audience and the subject against its trust configuration.

- AWS STS ``AssumeRoleWithWebIdentity`` (Query API, XML responses):
  https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRoleWithWebIdentity.html
- Google STS ``v1/token`` and IAM Credentials ``generateAccessToken``:
  https://cloud.google.com/iam/docs/reference/sts/rest/v1/TopLevel/token
  https://cloud.google.com/iam/docs/reference/credentials/rest/v1/projects.serviceAccounts/generateAccessToken
- Microsoft identity platform v2 token endpoint, client-credentials grant with
  a federated client assertion:
  https://learn.microsoft.com/entra/identity-platform/v2-oauth2-client-creds-grant-flow

``FakeClouds.handle`` is a pure request handler, so unit tests can call it
through an in-memory transport; ``serve()`` puts the same handler, plus the
issuer's discovery and JWKS documents, on a local HTTP server for the
integration test.
"""

import json
import threading
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from artio_orchestra_identity.cloud_exchange import HttpResponse
from artio_orchestra_identity.oidc_issuer import b64url_decode


STS_NS = "https://sts.amazonaws.com/doc/2011-06-15/"


class TokenRejected(Exception):
    def __init__(self, reason: str, expired: bool = False) -> None:
        super().__init__(reason)
        self.expired = expired


def _iso(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class AwsRoleTrust:
    """A role's trust policy for an OIDC provider: aud and sub conditions."""

    audience: str
    subjects: Tuple[str, ...]
    max_session_seconds: int = 3600
    requires_tags: bool = False


@dataclass
class GcpProviderTrust:
    allowed_audiences: Tuple[str, ...]
    # principal://.../subject/<sub> bindings with roles/iam.workloadIdentityUser
    subjects_allowed_to_impersonate: Dict[str, Tuple[str, ...]]


@dataclass
class AzureFederatedCredential:
    issuer: str
    subject: str
    audience: str = "api://AzureADTokenExchange"


@dataclass
class FakeClouds:
    issuer: str
    jwks_fetch: Callable[[str], Mapping[str, Any]]
    aws_roles: Dict[str, AwsRoleTrust] = field(default_factory=dict)
    gcp_providers: Dict[str, GcpProviderTrust] = field(default_factory=dict)
    azure_apps: Dict[Tuple[str, str], List[AzureFederatedCredential]] = field(default_factory=dict)
    clock: Callable[[], float] = time.time
    requests: List[Tuple[str, Dict[str, Any]]] = field(default_factory=list)
    _federated_tokens: Dict[str, str] = field(default_factory=dict)

    # -- token verification, as each cloud does it --------------------------

    def verify(self, token: str) -> Dict[str, Any]:
        parts = token.split(".")
        if len(parts) != 3:
            raise TokenRejected("malformed token")
        header = json.loads(b64url_decode(parts[0]))
        claims = json.loads(b64url_decode(parts[1]))
        if header.get("alg") != "RS256":
            raise TokenRejected("unsupported algorithm")
        if claims.get("iss") != self.issuer:
            raise TokenRejected("untrusted issuer")
        discovery = self.jwks_fetch(self.issuer + "/.well-known/openid-configuration")
        if discovery.get("issuer") != self.issuer:
            raise TokenRejected("discovery issuer mismatch")
        jwks = self.jwks_fetch(discovery["jwks_uri"])
        key = None
        for jwk in jwks.get("keys", []):
            if jwk.get("kid") == header.get("kid"):
                key = rsa.RSAPublicNumbers(
                    int.from_bytes(b64url_decode(jwk["e"]), "big"),
                    int.from_bytes(b64url_decode(jwk["n"]), "big"),
                ).public_key()
        if key is None:
            raise TokenRejected("unknown signing key")
        try:
            key.verify(b64url_decode(parts[2]), (parts[0] + "." + parts[1]).encode("ascii"),
                       padding.PKCS1v15(), hashes.SHA256())
        except InvalidSignature:
            raise TokenRejected("invalid signature") from None
        now = self.clock()
        if claims.get("exp", 0) <= now:
            raise TokenRejected("Token is expired", expired=True)
        if claims.get("nbf", 0) > now + 60:
            raise TokenRejected("Token is not yet valid")
        return claims

    # -- request routing ----------------------------------------------------

    def handle(self, method: str, url: str, headers: Mapping[str, str], body: bytes) -> HttpResponse:
        path = urllib.parse.urlsplit(url).path
        if method != "POST":
            return HttpResponse(405, b"")
        if path.rstrip("/") == "/aws":
            return self._aws(urllib.parse.parse_qs(body.decode("utf-8")))
        if path == "/gcp/sts/v1/token":
            return self._gcp_sts(urllib.parse.parse_qs(body.decode("utf-8")))
        if path.startswith("/gcp/iam/v1/projects/-/serviceAccounts/") and path.endswith(":generateAccessToken"):
            account = urllib.parse.unquote(path.split("/serviceAccounts/", 1)[1].rsplit(":", 1)[0])
            return self._gcp_impersonate(account, headers, json.loads(body.decode("utf-8")))
        if path.startswith("/azure/") and path.endswith("/oauth2/v2.0/token"):
            tenant = path.split("/")[2]
            return self._azure(tenant, urllib.parse.parse_qs(body.decode("utf-8")))
        return HttpResponse(404, b"")

    # -- AWS STS --------------------------------------------------------------

    @staticmethod
    def _aws_error(status: int, code: str, message: str) -> HttpResponse:
        body = (
            '<ErrorResponse xmlns="{}"><Error><Type>Sender</Type><Code>{}</Code>'
            "<Message>{}</Message></Error><RequestId>c6104cbe-af31-11e0-8154-cbc7ccf896c7</RequestId>"
            "</ErrorResponse>"
        ).format(STS_NS, code, message)
        return HttpResponse(status, body.encode("utf-8"))

    def _aws(self, form: Mapping[str, List[str]]) -> HttpResponse:
        values = {key: value[0] for key, value in form.items()}
        self.requests.append(("aws", values))
        if values.get("Action") != "AssumeRoleWithWebIdentity" or values.get("Version") != "2011-06-15":
            return self._aws_error(400, "InvalidAction", "Could not find operation")
        session_name = values.get("RoleSessionName", "")
        if not 2 <= len(session_name) <= 64:
            return self._aws_error(400, "ValidationError", "RoleSessionName length")
        try:
            claims = self.verify(values.get("WebIdentityToken", ""))
        except TokenRejected as error:
            code = "ExpiredTokenException" if error.expired else "InvalidIdentityToken"
            return self._aws_error(400, code, str(error))
        trust = self.aws_roles.get(values.get("RoleArn", ""))
        if trust is None:
            return self._aws_error(403, "AccessDenied", "Not authorized to perform sts:AssumeRoleWithWebIdentity")
        if claims.get("aud") != trust.audience:
            return self._aws_error(400, "InvalidIdentityToken", "Incorrect token audience")
        if claims.get("sub") not in trust.subjects:
            return self._aws_error(403, "AccessDenied", "Not authorized to perform sts:AssumeRoleWithWebIdentity")
        if trust.requires_tags and "https://aws.amazon.com/tags" not in claims:
            return self._aws_error(403, "AccessDenied", "Not authorized to perform sts:TagSession")
        duration = int(values.get("DurationSeconds", "3600"))
        if not 900 <= duration <= trust.max_session_seconds:
            return self._aws_error(
                400, "ValidationError",
                "The requested DurationSeconds exceeds the MaxSessionDuration set for this role.",
            )
        expires = datetime.fromtimestamp(self.clock(), tz=timezone.utc) + timedelta(seconds=duration)
        role_name = values["RoleArn"].split("/", 1)[1]
        account = values["RoleArn"].split(":")[4]
        body = (
            '<AssumeRoleWithWebIdentityResponse xmlns="{ns}"><AssumeRoleWithWebIdentityResult>'
            "<SubjectFromWebIdentityToken>{sub}</SubjectFromWebIdentityToken>"
            "<Audience>{aud}</Audience>"
            "<AssumedRoleUser><Arn>arn:aws:sts::{account}:assumed-role/{role}/{session}</Arn>"
            "<AssumedRoleId>AROACLKWSDQRAOEXAMPLE:{session}</AssumedRoleId></AssumedRoleUser>"
            "<Credentials><SessionToken>FAKE-SESSION-TOKEN-{session}</SessionToken>"
            "<SecretAccessKey>FAKE-SECRET-{session}</SecretAccessKey>"
            "<Expiration>{expires}</Expiration><AccessKeyId>ASIAFAKE{n}</AccessKeyId></Credentials>"
            "<Provider>{iss}</Provider></AssumeRoleWithWebIdentityResult>"
            "<ResponseMetadata><RequestId>ad4156e9-bce1-11e2-82e6-6b6efEXAMPLE</RequestId></ResponseMetadata>"
            "</AssumeRoleWithWebIdentityResponse>"
        ).format(
            ns=STS_NS, sub=claims["sub"], aud=claims["aud"], account=account, role=role_name,
            session=session_name, expires=_iso(expires), n=len(self.requests), iss=self.issuer,
        )
        return HttpResponse(200, body.encode("utf-8"))

    # -- Google ---------------------------------------------------------------

    @staticmethod
    def _json(status: int, document: Mapping[str, Any]) -> HttpResponse:
        return HttpResponse(status, json.dumps(document).encode("utf-8"))

    def _gcp_sts(self, form: Mapping[str, List[str]]) -> HttpResponse:
        values = {key: value[0] for key, value in form.items()}
        self.requests.append(("gcp-sts", values))
        if values.get("grant_type") != "urn:ietf:params:oauth:grant-type:token-exchange":
            return self._json(400, {"error": "unsupported_grant_type", "error_description": "grant_type"})
        if values.get("subject_token_type") != "urn:ietf:params:oauth:token-type:jwt":
            return self._json(400, {"error": "invalid_request", "error_description": "subject_token_type"})
        provider = values.get("audience", "")
        trust = self.gcp_providers.get(provider)
        if trust is None:
            return self._json(400, {"error": "invalid_target",
                                    "error_description": "The target service indicated by the \"audience\" parameters is invalid."})
        try:
            claims = self.verify(values.get("subject_token", ""))
        except TokenRejected as error:
            return self._json(400, {"error": "invalid_grant", "error_description": str(error)})
        if claims.get("aud") not in trust.allowed_audiences:
            return self._json(400, {
                "error": "invalid_grant",
                "error_description": "The audience in ID Token [{}] does not match the expected audience.".format(
                    claims.get("aud")),
            })
        federated = "fed-{}".format(len(self.requests))
        self._federated_tokens[federated] = "{}|{}".format(provider, claims["sub"])
        return self._json(200, {
            "access_token": federated,
            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
            "token_type": "Bearer",
            "expires_in": 3599,
        })

    def _gcp_impersonate(self, account: str, headers: Mapping[str, str], body: Mapping[str, Any]) -> HttpResponse:
        self.requests.append(("gcp-iam", {"account": account, **body}))
        authorization = {key.lower(): value for key, value in headers.items()}.get("authorization", "")
        principal = self._federated_tokens.get(authorization.partition(" ")[2])
        if principal is None:
            return self._json(401, {"error": {"code": 401, "message": "Request had invalid authentication credentials.",
                                              "status": "UNAUTHENTICATED"}})
        provider, subject = principal.split("|", 1)
        allowed = self.gcp_providers[provider].subjects_allowed_to_impersonate.get(account, ())
        if subject not in allowed:
            return self._json(403, {"error": {
                "code": 403,
                "message": "Permission 'iam.serviceAccounts.getAccessToken' denied on resource (or it may not exist).",
                "status": "PERMISSION_DENIED",
            }})
        lifetime = int(str(body.get("lifetime", "3600s")).rstrip("s"))
        expires = datetime.fromtimestamp(self.clock(), tz=timezone.utc) + timedelta(seconds=lifetime)
        return self._json(200, {
            # nosemgrep: generic.secrets.security.detected-google-oauth-access-token.detected-google-oauth-access-token -- test fake: a synthetic token returned by the in-process fake metadata server
            "accessToken": "ya29.FAKE-{}".format(len(self.requests)),
            # Google returns nanosecond precision.
            "expireTime": expires.strftime("%Y-%m-%dT%H:%M:%S.123456789Z"),
        })

    # -- Microsoft Entra ------------------------------------------------------

    def _azure(self, tenant: str, form: Mapping[str, List[str]]) -> HttpResponse:
        values = {key: value[0] for key, value in form.items()}
        self.requests.append(("azure", values))

        def error(status: int, code: str, number: int, description: str) -> HttpResponse:
            return self._json(status, {
                "error": code,
                "error_description": "AADSTS{}: {}\r\nTrace ID: 0000\r\nCorrelation ID: 0000".format(number, description),
                "error_codes": [number],
                "timestamp": "2026-12-13 10:00:00Z",
            })

        if values.get("grant_type") != "client_credentials" or values.get("client_assertion_type") != (
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
        ):
            return error(400, "invalid_request", 900144, "The request body must contain the following parameter.")
        if not values.get("scope", "").endswith("/.default"):
            return error(400, "invalid_scope", 1002012, "The provided value for scope is not valid.")
        credentials = self.azure_apps.get((tenant, values.get("client_id", "")))
        if credentials is None:
            return error(400, "unauthorized_client", 700016,
                         "Application with identifier was not found in the directory.")
        try:
            claims = self.verify(values.get("client_assertion", ""))
        except TokenRejected as rejected:
            if rejected.expired:
                return error(400, "invalid_client", 700024, "Client assertion is not within its valid time range.")
            return error(401, "invalid_client", 700027, "Client assertion failed signature validation.")
        if not any(item.issuer == claims.get("iss") and item.audience == claims.get("aud") for item in credentials):
            return error(400, "invalid_client", 700212,
                         "No matching federated identity record found for presented assertion audience.")
        if not any(item.subject == claims.get("sub") for item in credentials):
            return error(400, "invalid_client", 700213,
                         "No matching federated identity record found for presented assertion subject.")
        return self._json(200, {
            "token_type": "Bearer",
            "expires_in": 3599,
            "ext_expires_in": 3599,
            "access_token": "eyJ0eXAiOiJKV1QiLCJhbGciOiJSUzI1NiJ9.FAKE-AZURE.{}".format(len(self.requests)),
        })


class FakeTransport:
    """In-memory transport: what the exchanger posts goes straight to the fakes."""

    def __init__(self, clouds: FakeClouds) -> None:
        self.clouds = clouds
        self.posts: List[Tuple[str, Dict[str, str]]] = []

    def post(self, url: str, headers: Mapping[str, str], body: bytes) -> HttpResponse:
        self.posts.append((url, dict(headers)))
        return self.clouds.handle("POST", url, headers, body)


def fetch_json(url: str) -> Mapping[str, Any]:
    # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected -- test helper: fetches from the in-process fake identity server
    with urllib.request.urlopen(url, timeout=5) as response:  # nosec B310 -- test helper: the in-process fake identity server
        return json.loads(response.read().decode("utf-8"))


class FakeCloudServer:
    """The issuer's static documents plus every fake cloud on one local port."""

    def __init__(self, discovery: Optional[Mapping[str, Any]] = None, jwks: Optional[Mapping[str, Any]] = None) -> None:
        self.documents: Dict[str, Mapping[str, Any]] = {}
        server = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                document = server.documents.get(self.path)
                if document is None:
                    self.send_response(404)
                    self.end_headers()
                    return
                payload = json.dumps(document).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length)
                response = server.clouds.handle("POST", self.path, dict(self.headers.items()), body)
                self.send_response(response.status)
                self.send_header("Content-Type", "application/xml" if self.path.startswith("/aws") else "application/json")
                self.send_header("Content-Length", str(len(response.body)))
                self.end_headers()
                self.wfile.write(response.body)

        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = "http://127.0.0.1:{}".format(self._httpd.server_address[1])
        self.clouds = FakeClouds(issuer=self.base_url, jwks_fetch=fetch_json)
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)

    def publish(self, discovery: Mapping[str, Any], jwks: Mapping[str, Any]) -> None:
        self.documents["/.well-known/openid-configuration"] = discovery
        self.documents["/.well-known/jwks.json"] = jwks

    def __enter__(self) -> "FakeCloudServer":
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
