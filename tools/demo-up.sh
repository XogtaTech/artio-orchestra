#!/bin/sh
# Start the whole Artio Orchestra demo: a real control plane on kind plus the console.
#
# Everything the console shows is produced by the installed system - the Master
# schedules, Kafka carries the dispatch, a Child agent executes it, and the
# outcome is projected back. Nothing here is stubbed.
#
#   sh tools/demo-up.sh
#
# The first run installs Strimzi, Kafka, PostgreSQL, the Master, and an Agent,
# which takes several minutes. Later runs reuse the cluster and start in
# seconds. Ctrl-C stops the console and the port-forward; the cluster is left
# running so the next start is fast. Remove it with:
#
#   kind delete cluster --name artio-orchestra-smoke

set -eu

repository_root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repository_root"

smoke_namespace=artio-orchestra-smoke
project_id=finance
environment_ref=finance-k8s
tenant_id=xogta
child_airflow_ref=finance-child
api_port=8080

if command -v python >/dev/null 2>&1; then
    python_command=python
elif [ -x "$repository_root/.venv/bin/python" ]; then
    python_command="$repository_root/.venv/bin/python"
else
    printf '%s\n' "python or .venv/bin/python is required" >&2
    exit 2
fi

for tool in kubectl npm; do
    command -v "$tool" >/dev/null 2>&1 || {
        printf '%s is required on PATH\n' "$tool" >&2
        exit 2
    }
done

port_forward_pid=""
ui_pid=""
cleanup() {
    [ -n "$ui_pid" ] && kill "$ui_pid" 2>/dev/null || true
    [ -n "$port_forward_pid" ] && kill "$port_forward_pid" 2>/dev/null || true
    printf '\n%s\n' "Demo stopped. The kind cluster is still running; rerun this script to start again."
}
trap cleanup EXIT INT TERM

if lsof -nP -iTCP:"$api_port" -sTCP:LISTEN >/dev/null 2>&1; then
    printf 'port %s is already in use; stop that process first\n' "$api_port" >&2
    exit 2
fi

# 1. Ensure the control plane exists and runs current code. The smoke script is
#    the installer: it builds the images, installs every chart, and asserts one
#    real run. Set ARTIO_ORCHESTRA_DEMO_REBUILD=1 after changing Master or Agent code, or
#    the cluster keeps serving the image it was installed with.
if [ "${ARTIO_ORCHESTRA_DEMO_REBUILD:-0}" = "1" ]; then
    printf '%s\n' "Rebuilding images and reinstalling the control plane..."
    ARTIO_ORCHESTRA_RUN_KIND_SMOKE=1 ARTIO_ORCHESTRA_KEEP_KIND=1 sh ci/smoke-kind.sh
elif ! kubectl get deployment artio-orchestra-master-control --namespace "$smoke_namespace" >/dev/null 2>&1; then
    printf '%s\n' "No control plane found. Installing it (several minutes on first run)..."
    ARTIO_ORCHESTRA_RUN_KIND_SMOKE=1 ARTIO_ORCHESTRA_KEEP_KIND=1 sh ci/smoke-kind.sh
fi

kubectl rollout status deployment/artio-orchestra-master-control \
    --namespace "$smoke_namespace" --timeout=300s
kubectl rollout status deployment/artio-orchestra-agent \
    --namespace "$smoke_namespace" --timeout=300s

# 2. Expose the Master API where the console's proxy expects it.
kubectl port-forward --namespace "$smoke_namespace" \
    service/artio-orchestra-master-api "$api_port":8080 >/dev/null 2>&1 &
port_forward_pid=$!

attempts=0
until curl --silent --fail "http://127.0.0.1:$api_port/health/ready" >/dev/null 2>&1; do
    attempts=$((attempts + 1))
    if [ "$attempts" -ge 30 ]; then
        printf 'Master API did not become ready on port %s\n' "$api_port" >&2
        exit 1
    fi
    sleep 2
done
printf '%s\n' "Master API ready on http://127.0.0.1:$api_port"

# 3. Seed the runnable hello-world catalogue. Already-registered jobs are kept.
"$python_command" -m artio_orchestra_cli demo seed \
    --base-url "http://127.0.0.1:$api_port" \
    --project-id "$project_id" \
    --environment-ref "$environment_ref" \
    --tenant-id "$tenant_id" \
    --child-airflow-ref "$child_airflow_ref"

# 4. Start the console. Vite proxies /api to the port-forward above.
npm run dev --prefix ui >/dev/null 2>&1 &
ui_pid=$!

attempts=0
until curl --silent --fail --output /dev/null "http://127.0.0.1:5173/"; do
    attempts=$((attempts + 1))
    if [ "$attempts" -ge 30 ]; then
        printf '%s\n' "The console did not start on port 5173" >&2
        exit 1
    fi
    sleep 2
done

printf '\n%s\n' "Artio Orchestra demo is up."
printf '%s\n' "  Console:  http://127.0.0.1:5173   (project: $project_id)"
printf '%s\n' "  API:      http://127.0.0.1:$api_port"
printf '%s\n' "  Jobs page: hello-python, hello-shell, hello-container, hello-sql"
printf '%s\n' "  Press Run now on any of them; the scheduler polls every 5s."
printf '%s\n\n' "Ctrl-C to stop."

wait "$ui_pid"
