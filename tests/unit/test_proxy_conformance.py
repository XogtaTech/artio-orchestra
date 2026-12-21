"""Own links against docs/proxy-conformance.json, the test vectors every
implementation of the estate's proxy rule passes (artio-ingest docs/PROXY.md;
ci/check.sh keeps the copy equal to artio-ingest's).

Each case sets exactly the variables it names and asks what a request to its
URL does: direct, through a proxy, or refused at startup naming a variable.
own_link reads the rule through egressproxy, the Python runtime's copy.
"""

import json
from pathlib import Path

import pytest

from artio_orchestra_identity import egressproxy, own_link

SPEC = json.loads((Path(__file__).parents[2] / "docs" / "proxy-conformance.json").read_text(encoding="utf-8"))
RUNTIME = "python"
CASES = SPEC["cases"]


def _want(case) -> str:
    return case.get("expect_by_runtime", {}).get(RUNTIME, case["expect"])


def test_the_runtime_reaches_proxies_over_the_schemes_the_spec_names() -> None:
    assert list(egressproxy.PROXY_SCHEMES) == SPEC["runtimes"][RUNTIME]["proxy_schemes"]
    assert len(CASES) > 100


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_egressproxy_conformance(case) -> None:
    want = _want(case)
    try:
        cfg = egressproxy.load(dict(case["env"]))
    except egressproxy.ProxyConfigError as error:
        message = str(error)
        if case.get("must_not_contain"):
            assert case["must_not_contain"] not in message
        assert want.startswith("refused "), "refused ({}); want {}".format(message, want)
        assert want.split(" ", 1)[1] in message
        return
    chosen = cfg.proxy_for(case["url"])
    assert ("direct" if chosen is None else "proxy " + egressproxy.canonical(chosen)) == want
    if "record" in case:
        assert cfg.redacted() == case["record"]


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_own_link_conformance(case) -> None:
    """The own-link API (what notification delivery, the Agent and the
    evidence CLI call) makes the same decisions and records the same value."""
    want = _want(case)
    environment = dict(case["env"])
    try:
        settings = own_link.egress_proxy(environment)
        chosen = own_link.proxy_for_url(case["url"], environment)
    except ValueError as error:
        message = str(error)
        if case.get("must_not_contain"):
            assert case["must_not_contain"] not in message
        assert want.startswith("refused "), "refused ({}); want {}".format(message, want)
        assert want.split(" ", 1)[1] in message
        return
    got = "direct" if chosen is None else "proxy {}://{}".format(
        chosen.scheme, own_link._host_port(chosen.host, chosen.port))
    assert got == want
    if "record" in case:
        assert (settings.redacted if settings is not None else None) == case["record"]


# -- the other urllib clients read the proxy variables by the same rule ------------------

def _opener_handlers(monkeypatch, build):
    import urllib.request

    captured = []
    real = urllib.request.build_opener

    def build_opener(*handlers):
        captured.extend(handlers)
        return real(*handlers)

    monkeypatch.setattr(urllib.request, "build_opener", build_opener)
    build()
    return captured


@pytest.mark.parametrize("client", ["cloud token exchange", "OIDC JWKS fetch"])
def test_other_clients_use_the_rule_not_urllibs(client, monkeypatch) -> None:
    from artio_orchestra_identity.cloud_exchange import UrllibTransport
    from artio_orchestra_master.auth import JwksJwtAuthenticator

    for variable in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "NO_PROXY", "no_proxy"):
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.example.test:3128")
    monkeypatch.setenv("NO_PROXY", "sts.internal.example.test:443")

    def build():
        if client == "cloud token exchange":
            UrllibTransport()
        else:
            authenticator = JwksJwtAuthenticator(
                "https://idp.example.test/jwks", "https://idp.example.test", "artio")
            with pytest.raises(OSError):
                authenticator._fetch_json("https://127.0.0.1:1/jwks")  # always direct: refused, never proxied

    handlers = _opener_handlers(monkeypatch, build)
    proxies = [h for h in handlers if isinstance(h, egressproxy.ProxyHandler)]
    assert len(proxies) == 1
    rule = proxies[0]._cfg
    assert rule.proxy_for("https://sts.amazonaws.com/") == "http://proxy.example.test:3128"
    assert rule.proxy_for("https://sts.internal.example.test/") is None
    assert rule.proxy_for("https://169.254.169.254/") is None

    # Both spellings differing is refused, naming the variable, as everywhere.
    monkeypatch.setenv("https_proxy", "http://other.example.test:3128")
    with pytest.raises(ValueError, match="HTTPS_PROXY"):
        if client == "cloud token exchange":
            UrllibTransport()
        else:
            egressproxy.ProxyHandler()
