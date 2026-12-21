"""The JWKS is fetched at most once per interval, off the event loop.

An unauthenticated caller can choose any ``kid``. Before this was bounded,
every token naming an unknown one made the Master fetch the JWKS, blocking,
inside the async middleware.
"""

import asyncio
import http.server
import json
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi.testclient import TestClient

from artio_orchestra_master.api import create_api
from artio_orchestra_master.auth import AuthenticationError, JwksJwtAuthenticator

from tests.unit.test_auth import jwk, rsa_token

ISSUER = "https://issuer.example"
AUDIENCE = "artio-orchestra"


def _key():
    # nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


ACTIVE = _key()
ROTATED = _key()
STRANGER = _key()


class FakeClock:
    def __init__(self):
        self.offset = 0.0

    def __call__(self):
        return time.time() + self.offset


class CountingFetch:
    def __init__(self, *documents, delay=0.0):
        self.documents = list(documents)
        self.delay = delay
        self.count = 0
        self._lock = threading.Lock()

    def __call__(self, _url):
        with self._lock:
            index = min(self.count, len(self.documents) - 1)
            self.count += 1
        if self.delay:
            time.sleep(self.delay)
        document = self.documents[index]
        if isinstance(document, Exception):
            raise document
        return document


def _claims():
    return {
        "sub": "operator@example.com",
        "projects": ["finance"],
        "roles": ["operator"],
        "iss": ISSUER,
        "aud": AUDIENCE,
        "exp": time.time() + 3600,
    }


def _authenticator(fetch, clock=None, **options):
    return JwksJwtAuthenticator(
        ISSUER + "/jwks", issuer=ISSUER, audience=AUDIENCE, fetch=fetch,
        clock=clock or time.time, **options,
    )


def _random_kid_token():
    return "Bearer " + rsa_token(_claims(), STRANGER, uuid.uuid4().hex)


def _refused(authenticator, bearer):
    try:
        authenticator.authenticate(bearer)
    except AuthenticationError as error:
        return str(error)
    raise AssertionError("token was accepted")


def test_concurrent_unknown_kids_cause_at_most_one_fetch_per_interval() -> None:
    fetch = CountingFetch({"keys": [jwk(ACTIVE, "active")]}, delay=0.05)
    clock = FakeClock()
    authenticator = _authenticator(fetch, clock)

    with ThreadPoolExecutor(max_workers=32) as pool:
        results = list(pool.map(lambda _: _refused(authenticator, _random_kid_token()), range(200)))

    assert fetch.count == 1
    assert set(results) <= {"token signing key is unknown", "OIDC signing keys are unavailable"}

    # Still inside the interval: more unknown kids, no more fetches.
    clock.offset = JwksJwtAuthenticator.DEFAULT_MIN_REFRESH_SECONDS - 1
    for _ in range(100):
        assert _refused(authenticator, _random_kid_token()) == "token signing key is unknown"
    assert fetch.count == 1

    # The next interval allows exactly one more.
    clock.offset = JwksJwtAuthenticator.DEFAULT_MIN_REFRESH_SECONDS + 1
    with ThreadPoolExecutor(max_workers=32) as pool:
        list(pool.map(lambda _: _refused(authenticator, _random_kid_token()), range(200)))
    assert fetch.count == 2


def test_a_rotated_key_works_after_the_interval() -> None:
    fetch = CountingFetch(
        {"keys": [jwk(ACTIVE, "active")]},
        {"keys": [jwk(ACTIVE, "active"), jwk(ROTATED, "rotated")]},
    )
    clock = FakeClock()
    authenticator = _authenticator(fetch, clock, min_refresh_seconds=30)
    rotated = "Bearer " + rsa_token(_claims(), ROTATED, "rotated")

    assert authenticator.authenticate("Bearer " + rsa_token(_claims(), ACTIVE, "active")).subject
    # Within the interval the new kid is refused without a fetch.
    assert _refused(authenticator, rotated) == "token signing key is unknown"
    assert fetch.count == 1

    clock.offset = 31
    assert authenticator.authenticate(rotated).subject == "operator@example.com"
    assert fetch.count == 2
    # The old key is still served from the refreshed set.
    assert authenticator.authenticate("Bearer " + rsa_token(_claims(), ACTIVE, "active")).subject
    assert fetch.count == 2


def test_a_failed_refresh_keeps_the_last_good_keys_and_waits_the_interval() -> None:
    fetch = CountingFetch({"keys": [jwk(ACTIVE, "active")]}, OSError("identity provider is down"))
    clock = FakeClock()
    authenticator = _authenticator(fetch, clock, cache_seconds=10, min_refresh_seconds=60)
    active = "Bearer " + rsa_token(_claims(), ACTIVE, "active")

    assert authenticator.authenticate(active).subject
    clock.offset = 61  # cache expired and refresh allowed; the refresh fails
    assert authenticator.authenticate(active).subject
    assert fetch.count == 2
    clock.offset = 62  # expired, but the failed attempt started the interval
    assert authenticator.authenticate(active).subject
    assert _refused(authenticator, _random_kid_token()) == "token signing key is unknown"
    assert fetch.count == 2


def test_no_keys_yet_is_reported_as_unavailable() -> None:
    fetch = CountingFetch(OSError("identity provider is down"))
    authenticator = _authenticator(fetch)

    assert _refused(authenticator, _random_kid_token()) == "OIDC signing keys are unavailable"
    assert _refused(authenticator, _random_kid_token()) == "OIDC signing keys are unavailable"
    assert fetch.count == 1


def test_api_concurrent_unknown_kids_fetch_once() -> None:
    fetch = CountingFetch({"keys": [jwk(ACTIVE, "active")]}, delay=0.05)
    client = TestClient(create_api(auth_mode="jwks", authenticator=_authenticator(fetch)))

    def call(_):
        return client.get("/projects/finance/environments",
                          headers={"Authorization": _random_kid_token()}).status_code

    with ThreadPoolExecutor(max_workers=16) as pool:
        statuses = list(pool.map(call, range(64)))

    assert set(statuses) == {401}
    assert fetch.count == 1
    assert client.get(
        "/projects/finance/environments",
        headers={"Authorization": "Bearer " + rsa_token(_claims(), ACTIVE, "active")},
    ).status_code == 200


def test_a_slow_jwks_fetch_does_not_block_the_event_loop() -> None:
    release = threading.Event()
    fetching = threading.Event()
    health_served = threading.Event()
    seen = {}

    def slow_fetch(_url):
        fetching.set()
        release.wait(timeout=5)
        # Whether another request was answered while this fetch was blocked.
        seen["health_served_during_fetch"] = health_served.is_set()
        return {"keys": [jwk(ACTIVE, "active")]}

    application = create_api(auth_mode="jwks", authenticator=_authenticator(slow_fetch))

    async def scenario():
        transport = httpx.ASGITransport(app=application)
        async with httpx.AsyncClient(transport=transport, base_url="http://master") as client:
            pending = asyncio.ensure_future(client.get(
                "/projects/finance/environments", headers={"Authorization": _random_kid_token()}))
            while not fetching.is_set():
                await asyncio.sleep(0.01)
            health = await client.get("/health/live")
            health_served.set()
            release.set()
            refused = await pending
            return health.status_code, refused.status_code

    health_status, refused = asyncio.run(scenario())

    assert health_status == 200
    assert seen["health_served_during_fetch"] is True
    assert refused == 401


class _BigJwksHandler(http.server.BaseHTTPRequestHandler):
    body = b""

    def do_GET(self):  # noqa: N802 - http.server API
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(self.body)

    def log_message(self, *_args):
        pass


def _serve(body):
    handler = type("Handler", (_BigJwksHandler,), {"body": body})
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def test_the_jwks_document_size_is_bounded(monkeypatch) -> None:
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    document = json.dumps({"keys": [jwk(ACTIVE, "active")], "pad": "x" * 4096}).encode()
    server = _serve(document)
    try:
        url = "http://127.0.0.1:{}/jwks".format(server.server_address[1])
        small = JwksJwtAuthenticator(url, issuer=ISSUER, audience=AUDIENCE, max_document_bytes=1024)
        assert _refused(small, "Bearer " + rsa_token(_claims(), ACTIVE, "active")) == (
            "OIDC signing keys are unavailable")
        large = JwksJwtAuthenticator(url, issuer=ISSUER, audience=AUDIENCE)
        assert large.authenticate("Bearer " + rsa_token(_claims(), ACTIVE, "active")).subject
    finally:
        server.shutdown()


@pytest.mark.parametrize("url", [
    "file:///etc/passwd", "ftp://issuer.example/jwks", "issuer.example/jwks",
    "http://issuer.example/jwks", "http://10.0.0.5/jwks",
])
def test_the_jwks_url_must_be_https(url, monkeypatch) -> None:
    # Not even the development flag lets plain http leave the machine.
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    with pytest.raises(ValueError, match="https"):
        JwksJwtAuthenticator(url, issuer=ISSUER, audience=AUDIENCE)


@pytest.mark.parametrize("issuer", ["http://issuer.example", "issuer.example", "ftp://issuer.example"])
def test_the_issuer_must_be_https(issuer, monkeypatch) -> None:
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_OIDC_ISSUER"):
        JwksJwtAuthenticator(ISSUER + "/jwks", issuer=issuer, audience=AUDIENCE)


def test_loopback_http_needs_the_development_flag(monkeypatch) -> None:
    url = "http://127.0.0.1:8080/jwks"
    monkeypatch.delenv("ARTIO_ALLOW_LOOPBACK_HTTP", raising=False)
    with pytest.raises(ValueError, match="ARTIO_ALLOW_LOOPBACK_HTTP=1"):
        JwksJwtAuthenticator(url, issuer=ISSUER, audience=AUDIENCE)
    with pytest.raises(ValueError, match="ARTIO_ALLOW_LOOPBACK_HTTP=1"):
        JwksJwtAuthenticator(ISSUER + "/jwks", issuer="http://localhost:8080", audience=AUDIENCE)
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    JwksJwtAuthenticator(url, issuer="http://localhost:8080", audience=AUDIENCE)


class _Redirect(http.server.BaseHTTPRequestHandler):
    location = ""

    def do_GET(self):  # noqa: N802 - http.server API
        self.send_response(302)
        self.send_header("Location", self.location)
        self.end_headers()

    def log_message(self, *_args):
        pass


def test_a_redirect_that_leaves_https_is_not_followed() -> None:
    from urllib.request import Request

    from artio_orchestra_master.auth import _HttpsOnlyRedirect

    request = Request("https://issuer.example/jwks")
    for target in ("http://issuer.example/jwks", "http://127.0.0.1/jwks", "ftp://issuer.example/jwks"):
        with pytest.raises(ValueError, match="refused"):
            _HttpsOnlyRedirect().redirect_request(request, None, 302, "Found", {}, target)
    followed = _HttpsOnlyRedirect().redirect_request(
        request, None, 302, "Found", {}, "https://keys.issuer.example/jwks")
    assert followed.full_url == "https://keys.issuer.example/jwks"


def test_a_redirect_off_loopback_is_refused_and_the_old_keys_kept(monkeypatch) -> None:
    # Development setup (loopback http allowed): a redirect to a plain-http
    # host elsewhere is still refused, end to end through the real fetch.
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    good = _serve(json.dumps({"keys": [jwk(ACTIVE, "active")]}).encode())
    handler = type("Handler", (_Redirect,), {"location": "http://keys.example/jwks"})
    redirecting = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=redirecting.serve_forever, daemon=True).start()
    try:
        authenticator = JwksJwtAuthenticator(
            "http://127.0.0.1:{}/jwks".format(redirecting.server_address[1]),
            issuer=ISSUER, audience=AUDIENCE)
        assert _refused(authenticator, "Bearer " + rsa_token(_claims(), ACTIVE, "active")) == (
            "OIDC signing keys are unavailable")
        # A redirect to another loopback server is followed.
        handler.location = "http://127.0.0.1:{}/jwks".format(good.server_address[1])
        authenticator = JwksJwtAuthenticator(
            "http://127.0.0.1:{}/jwks".format(redirecting.server_address[1]),
            issuer=ISSUER, audience=AUDIENCE)
        assert authenticator.authenticate("Bearer " + rsa_token(_claims(), ACTIVE, "active")).subject
    finally:
        good.shutdown()
        redirecting.shutdown()


def test_stale_keys_are_used_only_up_to_the_maximum_stale_age() -> None:
    fetch = CountingFetch(
        {"keys": [jwk(ACTIVE, "active")]},
        OSError("identity provider is down"),
    )
    clock = FakeClock()
    authenticator = _authenticator(
        fetch, clock, cache_seconds=300, min_refresh_seconds=60, max_stale_seconds=900)
    token = "Bearer " + rsa_token(_claims(), ACTIVE, "active")
    assert authenticator.authenticate(token).subject

    # Expired cache, refresh fails: the last good keys carry on for now.
    clock.offset = 400
    assert authenticator.authenticate(token).subject
    assert fetch.count == 2

    # Past the maximum stale age every token is refused.
    clock.offset = 901
    assert _refused(authenticator, token) == "OIDC signing keys are unavailable"
    clock.offset = 1000
    assert _refused(authenticator, token) == "OIDC signing keys are unavailable"

    # Once a refresh succeeds, tokens are accepted again.
    fetch.documents.append({"keys": [jwk(ACTIVE, "active")]})
    fetch.count = len(fetch.documents) - 1
    clock.offset = 1100
    assert authenticator.authenticate(token).subject


def test_the_maximum_stale_age_defaults_to_a_day_and_covers_the_cache() -> None:
    assert JwksJwtAuthenticator.DEFAULT_MAX_STALE_SECONDS == 24 * 60 * 60
    with pytest.raises(ValueError, match="stale"):
        _authenticator(CountingFetch({"keys": []}), cache_seconds=300, max_stale_seconds=299)


def test_rsa_keys_under_2048_bits_are_refused() -> None:
    # nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- the weak key under test, which must be refused
    weak = rsa.generate_private_key(public_exponent=65537, key_size=1024)  # nosec B505 -- deliberately under the RSA 2048-bit floor; the test proves such a key is refused
    authenticator = _authenticator(CountingFetch({"keys": [jwk(weak, "weak"), jwk(ACTIVE, "active")]}))
    assert _refused(authenticator, "Bearer " + rsa_token(_claims(), weak, "weak")) == (
        "token signing key is unknown")
    assert authenticator.authenticate("Bearer " + rsa_token(_claims(), ACTIVE, "active")).subject

    only_weak = _authenticator(CountingFetch({"keys": [jwk(weak, "weak")]}))
    assert _refused(only_weak, "Bearer " + rsa_token(_claims(), weak, "weak")) == (
        "OIDC signing keys are unavailable")


def test_a_jwks_with_duplicate_kids_is_refused() -> None:
    duplicate = {"keys": [jwk(ACTIVE, "shared"), jwk(STRANGER, "shared")]}
    for signer in (ACTIVE, STRANGER):
        authenticator = _authenticator(CountingFetch(duplicate))
        assert _refused(authenticator, "Bearer " + rsa_token(_claims(), signer, "shared")) == (
            "OIDC signing keys are unavailable")

    # A good set already held is kept, not overwritten by the refused one.
    fetch = CountingFetch({"keys": [jwk(ACTIVE, "shared")]}, duplicate)
    clock = FakeClock()
    authenticator = _authenticator(fetch, clock, cache_seconds=60, min_refresh_seconds=30)
    assert authenticator.authenticate("Bearer " + rsa_token(_claims(), ACTIVE, "shared")).subject
    clock.offset = 61
    assert authenticator.authenticate("Bearer " + rsa_token(_claims(), ACTIVE, "shared")).subject
    assert fetch.count == 2
    assert _refused(authenticator, "Bearer " + rsa_token(_claims(), STRANGER, "shared")) == (
        "invalid bearer token signature")


@pytest.mark.parametrize("option", [{"min_refresh_seconds": 0}, {"max_document_bytes": 0}])
def test_refresh_limits_must_be_positive(option) -> None:
    with pytest.raises(ValueError):
        JwksJwtAuthenticator(ISSUER + "/jwks", issuer=ISSUER, audience=AUDIENCE, **option)
