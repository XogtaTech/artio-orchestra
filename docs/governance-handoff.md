# Governance handoff

Governance is disabled unless dispatch `extra_attributes` is a JSON object with
a `artio_orchestra_governance` object. The required fields are `dataset_id`,
`identity_audit_handle`, `component_version`, and `definition_version`.
`retention_class`, `classification`, `causation_id`, and `trace_id` are
optional. Remote executions additionally require credential-free absolute
`context_uri` and `evidence_uri` values.

Local jobs receive `--artio-orchestra-context <path> --evidence-out <path>` by default;
the option names may be overridden with `context_argument` and
`evidence_argument`. Managed clients pass a versioned URI descriptor through
their native payload or argument surface. Runtime wrappers are responsible for
writing context and a signed `{bundle, attestation}` envelope at the declared
evidence URI. The canonical evidence `correlation_id` is the dispatch message
ID, which is also the final outcome envelope correlation ID.

Applications using URI transport must inject an adapter with
`publish_json(path, uri)` into `AgentApplication` and an adapter with
`read_json(uri)` into `OutcomeConsumerApplication`. These adapters own cloud
SDK selection and workload credentials; credentials must not be embedded in
the governance URIs or dispatch metadata.

Governed evidence fails closed unless signing is configured. The Agent reads an
Ed25519 private PEM from `ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY`; its
`ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY_ID` defaults to `ARTIO_ORCHESTRA_AGENT_ID`. The Master reads
`ARTIO_ORCHESTRA_GOVERNANCE_VERIFICATION_KEYS` as a JSON object mapping key IDs to mounted
public PEM paths. By default an outcome source must equal its attestation key
ID; rotations can use `ARTIO_ORCHESTRA_GOVERNANCE_SOURCE_KEYS`, a JSON object mapping
source IDs to trusted key IDs. Private key bytes never enter Kafka metadata.
The Master chart sets both from `master.governance`:

```sh
helm upgrade artio-orchestra-master deploy/helm/master --reuse-values \
  --set-file master.governance.verificationKeys.finance-agent=agent.pem
```

Inline and URI bundles are verified before any governance write. Invalid
schema, fields, tenant/project/run linkage, correlation, signature, or missing
URI configuration raises a governance rejection: the run ends saying so, and
the outcome is kept as a dead letter ("Evidence that is missing or refused").
Resolver and database operational failures retain the normal durable retry
path. Local context, evidence, and spool directory are deleted after collection
or failed reporting so governed executions do not accumulate temporary files.

## Checking a signature later

With each bundle it accepts, the Master keeps the exact bytes the Agent
signed, the signature, the key id, and the public key it verified with
(`governance_signed_bundles`; append-only, and archived like other governance
records). Replacing a key in `ARTIO_ORCHESTRA_GOVERNANCE_VERIFICATION_KEYS`
does not affect bundles already accepted.

Export one run's signed bundle to a file, by Orchestra's run id or the
producer's own:

```sh
artio-orchestra signed-bundle export --project-id finance --run-id <run id> \
  --output run.signed-bundle.json
```

A run accepted on more than one attempt has a bundle for each; the command
lists them, and `--bundle-sha256` chooses one. Evidence accepted before v1.6.6,
or registered through the governance API, has no signature on record: the
command says `signature not recorded` and fails, and the run's
`evidence.signature` in the API is `NOT_RECORDED`.

Whoever receives the file verifies it with the `artio-orchestra` CLI, offline:

```sh
artio-orchestra signed-bundle verify run.signed-bundle.json --public-key agent.pem
artio-orchestra signed-bundle verify run.signed-bundle.json --key-fingerprint sha256:<hex>
```

It exits 0 if the signature verifies with that key, 1 if it does not, and 2 if
no key is given. **The key or fingerprint must come from the signer by another
route, not from the file.** The file carries a copy of the key for
convenience, but anyone can sign a bundle with a key of their own and embed
that key. The fingerprint is the SHA-256 of the key's DER encoding, so the
Agent's operator can publish it from the public PEM:

```sh
openssl pkey -pubin -in agent.pem -outform DER | openssl dgst -sha256
```

The file is JSON:

| Field | Content |
|---|---|
| `format` | `artio-orchestra-signed-bundle-v1` |
| `signed_payload` | The bundle as signed: canonical JSON (sorted keys, no spaces, ASCII) as one string. Its bytes are the signed bytes. |
| `bundle_sha256` | SHA-256 of those bytes, in hexadecimal. |
| `attestation` | `algorithm` (`Ed25519`), `key_id`, and `signature` in base64. |
| `public_key` | `pem`, and its `fingerprint` as `sha256:<hex>`. |
| `recorded` | The Master's own notes: `project_id`, `tenant_id`, `run_id`, `attempt_id`, `correlation_id`, `native_run_id`, `agent_id`, `recorded_at`. |

The signature covers `signed_payload` only. `verify` also requires
`recorded`'s `project_id`, `native_run_id` and `correlation_id` to be the
signed bundle's; the other notes and `key_id` are the Master's word, and
`verify` prints them separately.

No Orchestra software is needed to check a file. With jq and OpenSSL 3:

```sh
jq -j .signed_payload run.signed-bundle.json > bundle.json
jq -r .attestation.signature run.signed-bundle.json | base64 -d > bundle.sig
openssl pkeyutl -verify -pubin -inkey agent.pem -rawin -in bundle.json -sigfile bundle.sig
```

A signature shows that the holder of the Agent's private key signed those
bytes. It does not show when: `recorded_at` is the Master's clock.

## Committed, evidence pending (artio-run exit 3)

artio-run separates a run into its data, its checkpoint and its evidence, and
exits **3** when the rows committed and the checkpoint, the evidence bundle or
the archive is still to be done. Exit 1 is a failure; exit 3 is not, and
running it again would send the rows a second time.

The Agent reports exit 3 as **`COMMITTED_PENDING`** when the job speaks
artio-run's contract: the dispatch is governed, or the job's stderr carries
artio-run's committed-run report (`run committed: <run id>` …
`state: <run dir>/run-state.json`). Any other job that exits 3 has `FAILED`.
The Agent keeps the last 64 KiB of a job's output when it truncates it, so the
report survives a long log. When the report names a readable
`run-state.json` that belongs to this execution, the outcome carries what it
says under `artio_orchestra_run_state`: data, checkpoint and evidence states,
`rows_must_not_be_resent`, what is pending and artio-run's guidance.

The state file is bound to the run before anything in it is reported. Its
`run_id` must be the run the job's report names; it must be
`<run_dir>/run-state.json` for the `run_dir` it records, reached without a
symbolic link; it must have been written after this execution started; and,
for a governed dispatch whose bundle arrived, the bundle (which carries the
dispatch's own context) must name the same run. A file that fails any of
these, such as one left by an earlier run, another run's, or one copied
elsewhere, is ignored: the outcome is still `COMMITTED_PENDING` with
`rows_must_not_be_resent`, and `state_unavailable` says why the file was not
used. artio-run's `run-state.json` records no Orchestra dispatch id, so the
binding to the dispatch is through the execution window and, when governed,
the bundle.

For a governed run, a missing bundle on exit 3 is evidence still to come, not
a broken handoff: nothing is signed, the outcome says evidence is pending, and
the spool is removed as usual. If the bundle was written, it is signed and imported as
always, and the run stays `COMMITTED_PENDING` for what else is pending (a
checkpoint is recorded by artio-run's next run of the contract); submit the
bundle again, as below, to close the run once nothing is left.

On the bus `COMMITTED_PENDING` is a symbol of the outcome contract's status
enum. Adding it was a breaking change to the contract, taken as an approved
compatibility reset of the schema baseline (see ci/README.md): there were no
prior deployments to stay readable by.

What `COMMITTED_PENDING` means in the Master:

| | |
|---|---|
| Retries | Never. No `RERUN` action and no recovery-policy restart fires, whatever the job's `restartExitCodes` or error matchers say. |
| Compensation | Never: no `FORCE_DOWNSTREAM` and no `SET_SIGNAL`. The run raises none of its `downstream_signals` until it succeeds. |
| Dependants | Wait. `COMMITTED_PENDING` satisfies none of the `SUCCESS`, `FAILURE` or `DONE` conditions (`STARTED` is met), and a dependency-only job gets no slot. They run when the run becomes `SUCCESS`, for the run's own completion time, or after the job's next run. |
| Alerts | `NOTIFY` actions configured on `FAILURE`, and a recovery policy's `escalationChannels`, fire once; the message says the rows must not be resent and how to deliver what is pending. |
| Control file | Marked used, as on success: it must not release the same window again. |

### Evidence that is missing or refused

A governed run is never a success without evidence the Master has accepted.
It does end, so its job is not blocked and the Agent goes on to its next one.

**The job left no bundle the Agent can sign** (none, not valid, or no key to
sign with). Nothing is signed. The run ends by what the Agent can tell:

| The job | The run | Retried |
|---|---|---|
| exited 0, or its `run-state.json` says the data committed | `COMMITTED_PENDING` | Never |
| failed, and `run-state.json` says nothing committed, or it never started an artio-run run | `FAILED` | As the job configures |
| was killed or timed out, or its run left no state to read | `FAILED`, `rows_must_not_be_resent` | Never: it may have committed. As for `COMMITTED_PENDING`, only `NOTIFY` actions and escalation channels fire. Look in the destination, then run it. |

`run_state.evidence_error` on the run says what was wrong with the evidence.

**Every governed run that failed says whether its rows may be sent again**, with a
bundle or without: `run_state.rows_must_not_be_resent`. It is `false`, and the run
is retried as configured, only where nothing can have committed: the job never
started, or it ended by itself and either every artio-run run it started says in
its `run-state.json` that nothing committed, or it started none. It is `true` for
everything else, among it:

- a run of which an earlier attempt was started and nobody knows how that one
  ended (another Agent process had it, or its machine was taken away), whatever
  the last attempt says of its own;
- a managed job that was submitted and failed: the Agent cannot see what it did;
- a job the Agent stopped because of an error of its own;
- a run whose bundle says so (`delivery.rows_must_not_be_resent`).

The Master takes a governed failure without the field as `true`. Agents before
v1.6.8 left it out where they could not tell.

**The Master refused the bundle that arrived** (its signature, its dataset, a
key that is not configured). A run reported as a success becomes
`COMMITTED_PENDING`; one that failed stays `FAILED`. Its `evidence` is
`REJECTED` and `run_state.evidence_error` says why. The same holds when every
attempt to fetch or store the bundle failed. The outcome is in the dead letters
as the Agent sent it: fix the cause, for example by registering the dataset or
adding the Agent's key, and replay it. The run then becomes what the Agent
reported.

```sh
artio-orchestra dead-letter inspect --tenant-id xogta
artio-orchestra dead-letter replay --tenant-id xogta --dead-letter-id <id>
```

### Delivering the evidence later

The Agent's evidence path is temporary, so a bundle rebuilt later comes back
through the Master's API:

1. On the host that ran the job, rebuild the bundle without moving data:
   `artio-run evidence retry <run dir|run id> -contract <contract.yaml>
   -artio-orchestra-context <context.json> -evidence-out bundle.json`. The
   context must be the run's own (its `correlation_id` is the dispatch id).
2. Sign it with the Agent's key and submit it for the run:

   ```sh
   python -m artio_orchestra_agent.evidence submit bundle.json \
     --master https://orchestra.example --project finance --run <run id> \
     --token-file /path/to/token
   ```

   `--master` carries the bearer token, so it must be `https://` (certificate
   and hostname verified, no `user:password@`); plain `http` only to
   `127.0.0.1` or `[::1]` with `ARTIO_ALLOW_LOOPBACK_HTTP=1`, for development.
   Redirects are refused, so the token goes nowhere but `--master`. Behind an
   egress proxy, `HTTPS_PROXY` (with `NO_PROXY`) is honoured: the request
   goes through a CONNECT tunnel with TLS verified against `--master`, and
   the CLI prints a warning naming the proxy (`http://host:port`, never its
   credentials), since the address the proxy connects to cannot be checked.

   `sign` instead of `submit` prints the `{bundle, attestation}` body for
   `POST /projects/{project_id}/runs/{run_id}/evidence`. The key and its id are
   read as the Agent reads them (`ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY`,
   `ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY_ID`).

A job that ran artio-run without the governance handoff (its own context
file) is closed the same way, with a context whose `correlation_id` is the
run's `correlation_id`: that is what binds evidence to an Orchestra run.
Until a bundle is accepted the run stays `COMMITTED_PENDING`; the job's next
run that finishes is what its dependants then follow. Bundles are taken
inline, up to 512 KiB.

The API refuses a run that is not `COMMITTED_PENDING` (409), and a bundle that
is not the run's (422): its evidence events must carry the run's dispatch id,
it must name artio-run's run id when the run reported one, and a bundle with
no evidence event names no run and is refused. An accepted submission is queued
(202) as the run's final outcome through the dispatch outbox. The outcome
consumer then verifies the signature against the key of the Agent that ran the
job — the same verification as evidence arriving with a run — imports the
bundle and moves the run to `SUCCESS`, keeping its original completion time and
exit code; success actions run then, and dependants are released. A bundle
whose signature does not verify is quarantined to dead letters, and the run
stays `COMMITTED_PENDING`, its `evidence` `REJECTED` with the reason. Submit the
right one.

### What the console and API show

`GET /projects/{project_id}/runs` and `/runs/{run_id}` carry `evidence` for a
run that has any: `evidence` (`DELIVERED`, `PENDING`, `REJECTED`, `MISSING` for a
failed run that left none, or `NOT_REQUESTED`),
`pending`, artio-run's `native_run_id` and `run_state` (with its guidance), and
the bundle's `delivery` (data, checkpoint, `rows_must_not_be_resent`) and `dq`
— every verdict with its reason, so `not_applicable` (nothing to compare) and
`indeterminate` (could not compare) are never read as a pass. The Runs page
shows the same under each run, and the overview counts committed-pending runs
under *Needs attention*.
