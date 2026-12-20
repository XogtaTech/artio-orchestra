#!/bin/sh
set -eu

repository_root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repository_root"

if command -v python >/dev/null 2>&1; then
    python_command=python
elif [ -x "$repository_root/.venv/bin/python" ]; then
    python_command="$repository_root/.venv/bin/python"
else
    printf '%s\n' "python or .venv/bin/python is required" >&2
    exit 2
fi

"$python_command" -m pytest -q tests/integration/test_local_orchestration.py

if [ "${ARTIO_ORCHESTRA_RUN_KIND_SMOKE:-0}" != "1" ]; then
    printf '%s\n' "kind smoke preflight skipped; set ARTIO_ORCHESTRA_RUN_KIND_SMOKE=1 to enable it"
    exit 0
fi

command -v kind >/dev/null 2>&1 || {
    printf '%s\n' "kind is required when ARTIO_ORCHESTRA_RUN_KIND_SMOKE=1" >&2
    exit 2
}
command -v kubectl >/dev/null 2>&1 || {
    printf '%s\n' "kubectl is required when ARTIO_ORCHESTRA_RUN_KIND_SMOKE=1" >&2
    exit 2
}
command -v helm >/dev/null 2>&1 || {
    printf '%s\n' "helm is required when ARTIO_ORCHESTRA_RUN_KIND_SMOKE=1" >&2
    exit 2
}
command -v docker >/dev/null 2>&1 || {
    printf '%s\n' "docker is required when ARTIO_ORCHESTRA_RUN_KIND_SMOKE=1" >&2
    exit 2
}

# ARTIO_ORCHESTRA_SMOKE_TRANSPORT=kafka (default) exercises the Strimzi broker path.
# ARTIO_ORCHESTRA_SMOKE_TRANSPORT=postgres skips Kafka entirely: both replicas run the
# database bus against a shared execution journal, and the assertion includes
# a pod-kill failover drill with an exactly-once execution check.
smoke_transport=${ARTIO_ORCHESTRA_SMOKE_TRANSPORT:-kafka}
case "$smoke_transport" in
    kafka|postgres) ;;
    *) printf '%s\n' "ARTIO_ORCHESTRA_SMOKE_TRANSPORT must be kafka or postgres" >&2; exit 2 ;;
esac

cluster_name=artio-orchestra-smoke
smoke_namespace=artio-orchestra-smoke
kind_node_image=kindest/node:v1.32.2
strimzi_version=0.45.0
created_cluster=0
if ! kind get clusters | grep -Fxq "$cluster_name"; then
    kind create cluster --config deploy/smoke/kind/cluster.yaml --image "$kind_node_image"
    created_cluster=1
fi

work_dir=$(mktemp -d)
port_forward_pid=""
cleanup() {
    if [ -n "$port_forward_pid" ]; then
        kill "$port_forward_pid" 2>/dev/null || true
    fi
    rm -rf "$work_dir"
    if [ "$created_cluster" -eq 1 ] && [ "${ARTIO_ORCHESTRA_KEEP_KIND:-0}" != "1" ]; then
        kind delete cluster --name "$cluster_name"
    fi
}
trap cleanup EXIT INT TERM

kubectl cluster-info --context "kind-$cluster_name" >/dev/null
kubectl wait --for=condition=Ready nodes --all --timeout=120s
kubectl create namespace "$smoke_namespace" --dry-run=client -o yaml | kubectl apply -f -

if [ "$smoke_transport" = "kafka" ]; then
    helm repo add strimzi https://strimzi.io/charts/ --force-update
    helm repo update strimzi
    helm upgrade --install strimzi-kafka-operator strimzi/strimzi-kafka-operator \
        --version "$strimzi_version" \
        --namespace "$smoke_namespace" \
        --wait \
        --timeout 5m
    kubectl wait --namespace "$smoke_namespace" \
        --for=condition=Available deployment/strimzi-cluster-operator \
        --timeout=180s
fi

docker build -f master/Dockerfile -t artio-orchestra-master:smoke .
docker build -f agent/Dockerfile -t artio-orchestra-agent:smoke .
kind load docker-image artio-orchestra-master:smoke artio-orchestra-agent:smoke --name "$cluster_name"
for node in $(kind get nodes --name "$cluster_name"); do
    docker exec "$node" crictl images | grep -q "artio-orchestra-master"
    docker exec "$node" crictl images | grep -q "artio-orchestra-agent"
done

# The charts depend on Apache Airflow's chart; name its repository first.
helm repo add apache-airflow https://airflow.apache.org --force-update >/dev/null
helm dependency build deploy/helm/master
helm dependency build deploy/helm/agent
helm lint deploy/helm/kafka
helm lint deploy/helm/master
helm lint deploy/helm/agent
helm lint deploy/helm/postgres
helm lint deploy/helm/kafka
helm lint deploy/helm/master
helm lint deploy/helm/agent
helm lint deploy/helm/postgres
if [ "$smoke_transport" = "kafka" ]; then
    helm template artio-orchestra-kafka deploy/helm/kafka -f deploy/helm/kafka/values.example.yaml >/dev/null
fi
helm template artio-orchestra-postgres deploy/helm/postgres >/dev/null

if [ "$smoke_transport" = "kafka" ]; then
    helm upgrade --install artio-orchestra-kafka deploy/helm/kafka \
        --namespace "$smoke_namespace" \
        -f deploy/smoke/kind/kafka-values.yaml \
        --wait \
        --timeout 10m
    kubectl wait --namespace "$smoke_namespace" \
        --for=condition=Ready kafka/artio-orchestra \
        --timeout=600s

    printf '%s\n' "kind: Strimzi and Kafka are ready; materializing ephemeral smoke credentials"
fi

# --- Ephemeral smoke credentials -------------------------------------------
# Every secret below lives only for the life of the disposable cluster. Nothing
# is read from repository configuration and nothing is written back to it.

wait_for_secret_key() {
    wait_secret=$1
    wait_key=$2
    wait_attempts=0
    while [ "$wait_attempts" -lt 60 ]; do
        if kubectl get secret "$wait_secret" --namespace "$smoke_namespace" \
            -o "jsonpath={.data['$wait_key']}" 2>/dev/null | grep -q .; then
            return 0
        fi
        wait_attempts=$((wait_attempts + 1))
        sleep 5
    done
    printf 'secret %s key %s was never published\n' "$wait_secret" "$wait_key" >&2
    exit 1
}

read_secret_key() {
    kubectl get secret "$1" --namespace "$smoke_namespace" -o "jsonpath={.data['$2']}" | base64 -d
}

# The Strimzi User Operator publishes one SCRAM secret per KafkaUser, and the
# cluster operator publishes the cluster CA the clients must trust.
if [ "$smoke_transport" = "kafka" ]; then
    wait_for_secret_key artio-orchestra-cluster-ca-cert 'ca\.crt'
    wait_for_secret_key artio-orchestra-master-xogta password
    wait_for_secret_key finance-agent-a password

    read_secret_key artio-orchestra-cluster-ca-cert 'ca\.crt' > "$work_dir/ca.crt"
    master_sasl_password=$(read_secret_key artio-orchestra-master-xogta password)
    agent_sasl_password=$(read_secret_key finance-agent-a password)

    # KafkaClientConfig requires a client certificate and key whenever the security
    # protocol ends in SSL, so the smoke mints a throwaway pair. The broker
    # authenticates with SCRAM and ignores it; TLS still encrypts the transport and
    # verifies the broker against the cluster CA above.
    openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
        -subj "/CN=artio-orchestra-smoke-client" \
        -keyout "$work_dir/tls.key" -out "$work_dir/tls.crt" 2>/dev/null

    apply_kafka_secret() {
        kubectl create secret generic "$1" \
            --namespace "$smoke_namespace" \
            --from-literal=ARTIO_ORCHESTRA_KAFKA_SASL_USERNAME="$2" \
            --from-literal=ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD="$3" \
            --from-file=ca.crt="$work_dir/ca.crt" \
            --from-file=tls.crt="$work_dir/tls.crt" \
            --from-file=tls.key="$work_dir/tls.key" \
            --dry-run=client -o yaml | kubectl apply -f -
    }

    apply_kafka_secret artio-orchestra-master-kafka artio-orchestra-master-xogta "$master_sasl_password"
    apply_kafka_secret artio-orchestra-agent-kafka finance-agent-a "$agent_sasl_password"
fi

# The delivery worker requires at least one channel. The smoke authors no NOTIFY
# action, so nothing is ever posted; port 9 is the discard port if it ever were.
# The sla channel exists so deadline-breach notifications have a route.
kubectl create secret generic artio-orchestra-notification-webhooks \
    --namespace "$smoke_namespace" \
    --from-literal=webhooks.json='{"smoke":"http://127.0.0.1:9/notifications","sla":"http://127.0.0.1:9/sla"}' \
    --dry-run=client -o yaml | kubectl apply -f -

# PostgreSQL only reads POSTGRES_PASSWORD when it initializes its data
# directory, so an existing password must be reused when the cluster is kept.
if kubectl get secret artio-orchestra-postgres-auth --namespace "$smoke_namespace" >/dev/null 2>&1; then
    postgres_password=$(read_secret_key artio-orchestra-postgres-auth password)
else
    postgres_password=$(openssl rand -hex 16)
    kubectl create secret generic artio-orchestra-postgres-auth \
        --namespace "$smoke_namespace" \
        --from-literal=password="$postgres_password" \
        --dry-run=client -o yaml | kubectl apply -f -
fi

kubectl create secret generic artio-orchestra-master-postgres \
    --namespace "$smoke_namespace" \
    --from-literal=dsn="postgresql://artio-orchestra:${postgres_password}@artio-orchestra-postgres-rw.${smoke_namespace}.svc:5432/artio-orchestra?sslmode=disable" \
    --dry-run=client -o yaml | kubectl apply -f -

if [ "$smoke_transport" = "kafka" ]; then
    # On Kafka the Agent's journal has no bus database to live in; it gets
    # its own tables in the same database.
    kubectl create secret generic artio-orchestra-agent-journal \
        --namespace "$smoke_namespace" \
        --from-literal=dsn="postgresql://artio-orchestra:${postgres_password}@artio-orchestra-postgres-rw.${smoke_namespace}.svc:5432/artio-orchestra?sslmode=disable" \
        --dry-run=client -o yaml | kubectl apply -f -
fi

if [ "$smoke_transport" = "postgres" ]; then
    # Same database, separate tables: the database bus and the shared agent
    # journal live alongside the Master-owned schema.
    kubectl create secret generic artio-orchestra-bus-database \
        --namespace "$smoke_namespace" \
        --from-literal=dsn="postgresql://artio-orchestra:${postgres_password}@artio-orchestra-postgres-rw.${smoke_namespace}.svc:5432/artio-orchestra?sslmode=disable" \
        --dry-run=client -o yaml | kubectl apply -f -
fi

# --- Service set ------------------------------------------------------------
helm upgrade --install artio-orchestra-postgres deploy/helm/postgres \
    --namespace "$smoke_namespace" \
    -f deploy/smoke/kind/postgres-values.yaml \
    --wait \
    --timeout 5m
kubectl rollout status statefulset/artio-orchestra-postgres \
    --namespace "$smoke_namespace" \
    --timeout=300s

# The image tag is constant, so Helm would see an unchanged pod template and
# keep running a stale image on a reused cluster. Stamping the built image ID
# into the pod labels makes a rebuild roll the pods.
master_image_id=$(docker image inspect artio-orchestra-master:smoke --format '{{.Id}}' | cut -d: -f2 | cut -c1-12)
agent_image_id=$(docker image inspect artio-orchestra-agent:smoke --format '{{.Id}}' | cut -d: -f2 | cut -c1-12)

transport_sets=""
agent_replicas=1
if [ "$smoke_transport" = "postgres" ]; then
    # A short lease keeps the failover drill inside the assertion timeout.
    transport_sets="--set transport=postgres --set bus.postgres.leaseSeconds=30"
    agent_replicas=2
fi

# shellcheck disable=SC2086 # transport_sets is split on purpose into separate --set arguments
helm upgrade --install artio-orchestra-master deploy/helm/master \
    --namespace "$smoke_namespace" \
    -f deploy/smoke/kind/master-values.yaml \
    $transport_sets \
    --set master.podLabels.artioOrchestraImageId="$master_image_id" \
    --wait \
    --timeout 10m
kubectl rollout status deployment/artio-orchestra-master-control \
    --namespace "$smoke_namespace" \
    --timeout=600s

# shellcheck disable=SC2086 # transport_sets is split on purpose into separate --set arguments
helm upgrade --install artio-orchestra-agent deploy/helm/agent \
    --namespace "$smoke_namespace" \
    -f deploy/smoke/kind/agent-values.yaml \
    $transport_sets \
    --set agent.replicas="$agent_replicas" \
    --set agent.podLabels.artioOrchestraImageId="$agent_image_id" \
    --wait \
    --timeout 10m
kubectl rollout status deployment/artio-orchestra-agent \
    --namespace "$smoke_namespace" \
    --timeout=600s

# --- Broker-backed assertion ------------------------------------------------
kubectl port-forward --namespace "$smoke_namespace" service/artio-orchestra-master-api 18080:8080 >/dev/null 2>&1 &
port_forward_pid=$!
sleep 5

if [ "$smoke_transport" = "postgres" ]; then
    # Failover drill: when the dispatch is observed, kill one of the two agent
    # replicas mid-flight. Whichever replica holds (or next claims) the work,
    # the run must still reach a terminal outcome, and the shared journal must
    # hold exactly one execution for the dispatched message ID. The short bus
    # lease makes a killed claimant's record redeliver quickly.
    # smoke_assert.py runs the hook with `sh -c` in a new process, which
    # cannot see a function defined here, so the hook is a script of its own.
    # It leaves a marker so the drill cannot pass without killing a pod.
    cat >"$work_dir/kill-one-agent.sh" <<KILL
victim=\$(kubectl get pods --namespace "$smoke_namespace" \\
    -l app.kubernetes.io/name=artio-orchestra-agent \\
    --field-selector=status.phase=Running \\
    -o jsonpath='{.items[0].metadata.name}')
if [ -n "\$victim" ]; then
    printf '%s\\n' "failover drill: killing agent replica \$victim" >&2
    kubectl delete pod "\$victim" --namespace "$smoke_namespace" \\
        --grace-period=0 --force --wait=false >/dev/null && : >"$work_dir/agent-killed"
fi
KILL

    export ARTIO_ORCHESTRA_SMOKE_KILL_HOOK="sh $work_dir/kill-one-agent.sh"
fi

if ! "$python_command" ci/smoke_assert.py --base-url http://127.0.0.1:18080 \
        --transport "$smoke_transport" \
        --message-id-file "$work_dir/dispatch-message-id"; then
    printf '%s\n' "--- master control logs ---" >&2
    kubectl logs deployment/artio-orchestra-master-control --namespace "$smoke_namespace" --all-containers --tail=80 >&2 || true
    printf '%s\n' "--- agent logs ---" >&2
    kubectl logs deployment/artio-orchestra-agent --namespace "$smoke_namespace" --tail=80 >&2 || true
    exit 1
fi

if [ "$smoke_transport" = "postgres" ]; then
    dispatch_message_id=$(cat "$work_dir/dispatch-message-id")
    execution_count=$(kubectl exec --namespace "$smoke_namespace" artio-orchestra-postgres-0 -- \
        psql -U artio-orchestra -d artio-orchestra -tAc \
        "SELECT count(*) FROM agent_executions WHERE message_id = '$dispatch_message_id'")
    if [ ! -e "$work_dir/agent-killed" ]; then
        printf '%s\n' "failover drill did not kill an agent replica" >&2
        exit 1
    fi
    if [ "$execution_count" != "1" ]; then
        printf '%s\n' "exactly-once violation: message $dispatch_message_id executed $execution_count times" >&2
        exit 1
    fi
    printf '%s\n' "failover drill passed: one agent replica was killed mid-run and the shared journal holds exactly one execution"
fi

printf '%s\n' "kind smoke passed ($smoke_transport transport): charts rendered, service set installed, and one broker-backed run reached a terminal outcome through the API projection"
