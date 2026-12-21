"""Sign and submit a run's evidence bundle after the run.

A governed run whose data committed and whose evidence could not be written
ends COMMITTED_PENDING (artio-run exit 3). Its bundle is rebuilt later with
``artio-run evidence retry <run> -contract <contract.yaml> -evidence-out
<bundle.json>``; this command signs it with the Agent's governance key, the
same key and canonical form the Agent signs evidence with when a run ends,
and submits it to the Master for that run::

    python -m artio_orchestra_agent.evidence submit bundle.json \\
        --master https://orchestra.example --project finance --run <run id> \\
        --token-file /run/secrets/orchestra-token

``sign`` prints the signed submission instead, for whoever posts it
(``POST /projects/{project_id}/runs/{run_id}/evidence``).

The key is read from ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY and named by
ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY_ID (default ARTIO_ORCHESTRA_AGENT_ID),
as the Agent reads them. The Master accepts the bundle only for a run that is
COMMITTED_PENDING, only when the bundle's evidence belongs to that run, and
only when the signature verifies against the key of the Agent that ran it.
"""

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Mapping, Optional, Sequence

from artio_orchestra_core import Ed25519BundleSigner
from artio_orchestra_identity.own_link import open_own_link, proxy_for_url, require_own_link_url

from artio_orchestra_agent.governance import validate_bundle

MAXIMUM_BUNDLE_BYTES = 16 * 1024 * 1024


def signed_submission(bundle_path: Path, signer: Ed25519BundleSigner) -> dict:
    """The body of an evidence submission: the bundle and its attestation."""
    data = bundle_path.read_bytes()
    if len(data) > MAXIMUM_BUNDLE_BYTES:
        raise ValueError("{} is larger than an evidence bundle".format(bundle_path))
    try:
        bundle = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("{} is not a JSON evidence bundle".format(bundle_path)) from error
    validate_bundle(bundle)
    return {"bundle": bundle, "attestation": signer.sign(bundle)}


def signer_from_environment(
    environment: Mapping[str, str],
    key_path: Optional[str] = None,
    key_id: Optional[str] = None,
) -> Ed25519BundleSigner:
    path = key_path or environment.get("ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY", "").strip()
    if not path:
        raise ValueError(
            "the Agent's governance signing key is required "
            "(ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY or --signing-key)"
        )
    name = (
        key_id
        or environment.get("ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY_ID", "").strip()
        or environment.get("ARTIO_ORCHESTRA_AGENT_ID", "").strip()
    )
    if not name:
        raise ValueError(
            "name the signing key (ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY_ID, "
            "ARTIO_ORCHESTRA_AGENT_ID or --key-id)"
        )
    return Ed25519BundleSigner.from_pem(name, Path(path).read_bytes())


def submit(
    master: str,
    project_id: str,
    run_id: str,
    submission: dict,
    token: Optional[str] = None,
    opener=open_own_link,
) -> dict:
    # The request carries the bearer token: the Master URL is an own link
    # (https verified; http only to a literal loopback address with
    # ARTIO_ALLOW_LOOPBACK_HTTP=1; no credentials in it; redirects refused).
    require_own_link_url(master, "--master")
    if urllib.parse.urlsplit(master).query or urllib.parse.urlsplit(master).fragment:
        raise ValueError("--master is the Master's API base URL: no query or fragment")
    url = "{}/projects/{}/runs/{}/evidence".format(
        master.rstrip("/"),
        urllib.parse.quote(project_id, safe=""),
        urllib.parse.quote(run_id, safe=""),
    )
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    request = urllib.request.Request(
        url,
        data=json.dumps(submission, separators=(",", ":")).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    try:
        with opener(request, timeout=60) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        raise RuntimeError("the Master refused the evidence ({}): {}".format(error.code, detail)) from error


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m artio_orchestra_agent.evidence",
        description="Sign a run's evidence bundle with this Agent's key, and submit it.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    for name, text in (
        ("sign", "print the signed submission"),
        ("submit", "sign the bundle and submit it to the Master for a run"),
    ):
        command = commands.add_parser(name, help=text)
        command.add_argument("bundle", type=Path, help="the evidence bundle artio-run wrote")
        command.add_argument("--signing-key", help="the Agent's Ed25519 signing key (PEM)")
        command.add_argument("--key-id", help="the key's id, as the Master knows it")
        if name == "sign":
            command.add_argument("--out", type=Path, help="write the submission here, not stdout")
        else:
            command.add_argument(
                "--master", required=True,
                help="the Master's API base URL (https; http only to 127.0.0.1/[::1] "
                     "with ARTIO_ALLOW_LOOPBACK_HTTP=1)")
            command.add_argument("--project", required=True, help="the run's project")
            command.add_argument("--run", required=True, help="the Orchestra run id")
            command.add_argument("--token-file", type=Path, help="a bearer token for the Master's API")
    return parser


def main(arguments: Optional[Sequence[str]] = None) -> int:
    options = _parser().parse_args(arguments)
    try:
        if options.command == "submit":
            # Checked before the bundle is signed or the token read.
            require_own_link_url(options.master, "--master")
            proxy = proxy_for_url(options.master)
            if proxy is not None:
                print(
                    "evidence submit: WARNING: connecting to --master through the egress proxy {} "
                    "(from {}). The address actually connected to is chosen by the proxy and "
                    "cannot be checked by Orchestra; TLS is verified end to end against "
                    "--master and redirects are refused.".format(proxy.redacted, proxy.variable),
                    file=sys.stderr,
                )
        signer = signer_from_environment(os.environ, options.signing_key, options.key_id)
        submission = signed_submission(options.bundle, signer)
        if options.command == "sign":
            text = json.dumps(submission, indent=1, sort_keys=True) + "\n"
            if options.out:
                options.out.write_text(text, encoding="utf-8")
            else:
                sys.stdout.write(text)
            return 0
        token = options.token_file.read_text(encoding="utf-8").strip() if options.token_file else None
        result = submit(options.master, options.project, options.run, submission, token)
    except (OSError, ValueError, RuntimeError) as error:
        print("evidence {}: {}".format(options.command, error), file=sys.stderr)
        return 1
    print(
        "evidence for run {} queued ({}); the run succeeds once the Master verifies "
        "the signature".format(result.get("run_id"), result.get("dispatch_id"))
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
