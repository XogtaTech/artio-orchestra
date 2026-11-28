# kind smoke environment

This profile is the local Kubernetes boundary for the G9 smoke milestone. It
creates one control-plane node and one worker node so storage, scheduling, and
network-policy manifests are exercised against a real Kubernetes API.

Strimzi is a Kubernetes operator, not a Homebrew package. The smoke runner
installs pinned Strimzi `0.45.0` from `https://strimzi.io/charts/` into the kind
cluster, then installs the Artio Orchestra Kafka chart and waits for its three-broker
Kafka 3.8 resource to become ready. The kind node image is pinned to Kubernetes
`1.32.2`, which is compatible with Strimzi `0.45.0`; update the two pins together.

The runner always executes the deterministic local orchestration test. With
`ARTIO_ORCHESTRA_RUN_KIND_SMOKE=1`, it also creates kind, builds and loads the Master and
Agent images, resolves Airflow dependencies, installs Strimzi/Kafka, and renders
all repository charts. Ephemeral Master and Agent application secrets remain
the prerequisite for the full installed service flow.

Local prerequisites:

```bash
brew install kind kubectl helm
export ARTIO_ORCHESTRA_RUN_KIND_SMOKE=1
sh ci/smoke-kind.sh
```

The runner reuses `artio-orchestra-smoke` when present and deletes it when it created the
cluster. Set `ARTIO_ORCHESTRA_KEEP_KIND=1` to retain the cluster for inspection.
