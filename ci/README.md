# ci — pipelines

`check.sh` is the shared local and CI verification entry point. It runs the
full Python suite (including deployment/overlay assertions), verifies Avro
contracts against every revision since `schema-baseline.txt`, tests and builds
the UI, and lints all Helm charts.

Schema compatibility is `FULL_TRANSITIVE`: every current governed subject must
be readable by and able to read every schema revision since the pinned baseline.
Move the baseline only as part of an explicitly approved compatibility reset.

Compatibility resets:

| Date | Baseline | Why | Approved |
|---|---|---|---|
| 2026-12-20 | `507a53223a57` | `COMMITTED_PENDING` added to the outcome contract's status enum (artio-run exit 3: rows committed, evidence pending). An enum symbol cannot be added FULL_TRANSITIVE. | The user's decision of 2026-12-20: there are no prior deployments, so the contract keeps no compatibility with earlier revisions. |

The CI workflow runs the same script. `proved.sh` tells it whether a commit on
`main` was already tested, by the pull request that it merged, and then nothing is
run again; `proved-test.sh` is its test. Both are the same files as in artio-ingest.

Version tags also run `release.yml`, which
publishes multi-architecture Master and Agent images plus all four OCI Helm
charts to GHCR. BuildKit emits SBOM and provenance attestations, and cosign
applies keyless signatures to immutable image and chart digests.
The workflow also provisions a single-node Kafka service and sets
`ARTIO_ORCHESTRA_TEST_KAFKA_BOOTSTRAP` so broker-backed quarantine and retry-exhaustion
tests exercise the real `KafkaBus` transport; local runs skip those tests when
the variable is absent.
