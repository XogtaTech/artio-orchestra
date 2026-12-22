"""ci/oci-tag.sh: the release workflow's tagging of a chart Helm pushed but
could not tag.

Helm 4 pushes a chart's manifest by digest and then reads it back to tag it;
GHCR answered that read with "not found" for a manifest it had stored, so the
v1.6.0 charts job failed with the chart untagged. The fake registry here
does the same (a manifest is "not found" for its first reads), and the script
must wait for it, check the bytes, and tag it.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import subprocess  # nosec B404 -- runs the repository's own script with fixed arguments
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "ci" / "oci-tag.sh"
REPO = "xogtatech/charts/artio-orchestra-master"
MANIFEST = json.dumps({
    "schemaVersion": 2,
    "config": {"mediaType": "application/vnd.cncf.helm.config.v1+json",
               "digest": "sha256:" + "1" * 64, "size": 315},
    "layers": [{"mediaType": "application/vnd.cncf.helm.chart.content.v1.tar+gzip",
                "digest": "sha256:" + "2" * 64, "size": 311862}],
}).encode()
DIGEST = "sha256:" + hashlib.sha256(MANIFEST).hexdigest()
USER, SECRET, BEARER = "release-bot", "ghs-not-a-real-token", "bearer-for-the-test"


class Registry:
    def __init__(self, lag: int, served: bytes = MANIFEST, auth: bool = False):
        self.lag, self.served, self.auth = lag, served, auth
        self.reads, self.tags, self.bad_auth = 0, {}, []
        registry = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def _send(self, code: int, body: bytes = b"", ctype: str = "application/json"):
                self.send_response(code)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _authorised(self) -> bool:
                if not registry.auth:
                    return True
                if self.headers.get("Authorization") == "Bearer " + BEARER:
                    return True
                registry.bad_auth.append(self.path)
                self._send(401)
                return False

            def do_GET(self):
                if self.path.startswith("/token"):
                    want = "Basic " + base64.b64encode(f"{USER}:{SECRET}".encode()).decode()
                    if self.headers.get("Authorization") != want:
                        self._send(401)
                        return
                    self._send(200, json.dumps({"token": BEARER}).encode())
                    return
                if not self._authorised():
                    return
                if self.path == f"/v2/{REPO}/manifests/{DIGEST}":
                    registry.reads += 1
                    if registry.reads <= registry.lag:
                        self._send(404, b'{"errors":[{"code":"MANIFEST_UNKNOWN"}]}')
                        return
                    self._send(200, registry.served, "application/vnd.oci.image.manifest.v1+json")
                    return
                self._send(404)

            def do_PUT(self):
                if not self._authorised():
                    return
                prefix = f"/v2/{REPO}/manifests/"
                if not self.path.startswith(prefix):
                    self._send(404)
                    return
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                registry.tags[self.path[len(prefix):]] = (body, self.headers.get("Content-Type"))
                self._send(201)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.address = f"127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def registry_factory():
    made = []

    def make(**kwargs) -> Registry:
        made.append(Registry(**kwargs))
        return made[-1]

    yield make
    for r in made:
        r.close()


def run(registry: Registry, digest: str = DIGEST, tag: str = "1.6.1", loopback: bool = True, **env):
    environment = {k: v for k, v in os.environ.items() if k not in ("REGISTRY_USER", "REGISTRY_TOKEN")}
    environment.update({"OCI_TAG_BACKOFF": "0"}, **env)
    if loopback:
        environment["OCI_TAG_ALLOW_LOOPBACK_HTTP"] = "1"
    return subprocess.run(  # nosec B603 B607 -- the repository's script, fixed arguments, no shell
        ["sh", str(SCRIPT), registry.address, REPO, digest, tag],
        env=environment, capture_output=True, text=True, timeout=60, check=False)


def test_a_manifest_not_yet_served_is_tagged_once_it_is(registry_factory) -> None:
    registry = registry_factory(lag=3)
    done = run(registry)
    assert done.returncode == 0, done.stderr
    assert registry.reads == 4
    body, ctype = registry.tags["1.6.1"]
    assert body == MANIFEST
    assert ctype == "application/vnd.oci.image.manifest.v1+json"


def test_bytes_that_are_not_the_digest_are_not_tagged(registry_factory) -> None:
    registry = registry_factory(lag=0, served=MANIFEST + b" ")
    done = run(registry)
    assert done.returncode == 1
    assert "served sha256:" in done.stderr
    assert registry.tags == {}


def test_a_manifest_never_served_fails_after_ten_reads(registry_factory) -> None:
    registry = registry_factory(lag=1000)
    done = run(registry)
    assert done.returncode == 1
    assert registry.reads == 10
    assert "still not served" in done.stderr
    assert registry.tags == {}


def test_credentials_go_through_the_token_exchange_and_are_never_printed(registry_factory) -> None:
    registry = registry_factory(lag=1, auth=True)
    done = run(registry, REGISTRY_USER=USER, REGISTRY_TOKEN=SECRET)
    assert done.returncode == 0, done.stderr
    assert registry.bad_auth == []
    assert "1.6.1" in registry.tags
    assert SECRET not in done.stdout + done.stderr
    assert BEARER not in done.stdout + done.stderr


def test_https_unless_loopback_http_is_allowed(registry_factory) -> None:
    registry = registry_factory(lag=0)
    done = run(registry, loopback=False)
    assert done.returncode != 0
    assert registry.reads == 0
    assert registry.tags == {}


@pytest.mark.parametrize("digest, tag", [
    ("sha256:abc", "1.6.1"),
    ("md5:" + "0" * 32, "1.6.1"),
    (DIGEST, "-bad"),
    (DIGEST, "1.6.1/../x"),
])
def test_malformed_arguments_are_refused(registry_factory, digest: str, tag: str) -> None:
    registry = registry_factory(lag=0)
    done = run(registry, digest=digest, tag=tag)
    assert done.returncode == 2
    assert registry.reads == 0
