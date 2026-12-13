"""Header mode believes identity headers only from a trusted proxy.

ARTIO_ORCHESTRA_AUTH_MODE=header reads the operator, the project and the roles
from headers the caller writes. Before this, anyone who could reach the port
was whoever those headers said. Now header mode does not start without
ARTIO_ORCHESTRA_TRUSTED_PROXIES, and a request whose peer address is outside
it is refused with 401 before any header is read.

tests/conftest.py makes the suite's TestClients connect from 127.0.0.1 and
declares 127.0.0.1/32 trusted; these tests change one or the other.
"""

import pytest
from fastapi.testclient import TestClient

from artio_orchestra_master import auth as A
from artio_orchestra_master.api import create_api


HEADERS = {"X-Artio-Orchestra-Project-ID": "finance", "X-Artio-Orchestra-Operator-ID": "rajesh"}


# ── startup ──────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("value", ["", "   ", ","])
def test_header_mode_refuses_to_start_without_trusted_proxies(monkeypatch, value):
    monkeypatch.setenv(A.TRUSTED_PROXIES_ENV, value)

    with pytest.raises(ValueError, match=A.TRUSTED_PROXIES_ENV):
        create_api(auth_mode="header")


def test_header_mode_refuses_to_start_when_the_setting_is_unset(monkeypatch):
    monkeypatch.delenv(A.TRUSTED_PROXIES_ENV, raising=False)

    with pytest.raises(ValueError, match=A.TRUSTED_PROXIES_ENV):
        create_api(auth_mode="header")


def test_header_mode_refuses_a_malformed_entry(monkeypatch):
    monkeypatch.setenv(A.TRUSTED_PROXIES_ENV, "10.0.0.0/8, ingress.internal")

    with pytest.raises(ValueError, match="ingress.internal"):
        create_api(auth_mode="header")


def test_token_modes_do_not_need_trusted_proxies(monkeypatch):
    monkeypatch.delenv(A.TRUSTED_PROXIES_ENV, raising=False)

    create_api(auth_mode="jwt", authenticator=A.HmacJwtAuthenticator("test-secret"))


# ── parsing and matching ─────────────────────────────────────────────────────

def test_networks_parse_addresses_and_cidrs():
    networks = A.trusted_proxy_networks("127.0.0.1, ::1/128 10.20.0.0/16")

    assert [str(network) for network in networks] == ["127.0.0.1/32", "::1/128", "10.20.0.0/16"]


@pytest.mark.parametrize(
    "peer, trusted",
    [
        ("10.20.3.4", True),
        ("10.21.0.1", False),
        ("127.0.0.1", True),
        ("::1", True),
        ("::ffff:127.0.0.1", True),
        ("::2", False),
        ("testclient", False),
        ("", False),
        (None, False),
    ],
)
def test_peer_matching(peer, trusted):
    networks = A.trusted_proxy_networks("127.0.0.1/32,::1/128,10.20.0.0/16")

    assert A.peer_is_trusted(peer, networks) is trusted


# ── requests ─────────────────────────────────────────────────────────────────

def test_a_request_from_a_trusted_proxy_is_identified_by_its_headers():
    client = TestClient(create_api(), client=("127.0.0.1", 40000))

    assert client.get("/projects/finance/environments", headers=HEADERS).status_code == 200


def test_a_request_from_elsewhere_is_refused_whatever_its_headers_say():
    client = TestClient(create_api(), client=("203.0.113.9", 40000))

    read = client.get("/projects/finance/environments", headers=HEADERS)
    write = client.post("/projects/finance/environments", headers=HEADERS, json={})

    assert read.status_code == 401
    assert A.TRUSTED_PROXIES_ENV in read.json()["detail"]
    assert write.status_code == 401
    assert A.TRUSTED_PROXIES_ENV in write.json()["detail"]


def test_health_and_metrics_stay_open_to_any_address():
    client = TestClient(create_api(), client=("203.0.113.9", 40000))

    assert client.get("/health/live").status_code == 200
    assert client.get("/metrics").status_code == 200


def test_a_cidr_admits_every_address_inside_it(monkeypatch):
    monkeypatch.setenv(A.TRUSTED_PROXIES_ENV, "10.20.0.0/16")
    app = create_api()

    assert TestClient(app, client=("10.20.7.8", 1)).get(
        "/projects/finance/environments", headers=HEADERS).status_code == 200
    assert TestClient(app, client=("127.0.0.1", 1)).get(
        "/projects/finance/environments", headers=HEADERS).status_code == 401
