#!/bin/sh
set -eu

runner=${ARTIO_ORCHESTRA_SPARK_RUNNER_PATH:-/opt/artio-orchestra/spark_runner.py}
exec python3 "$runner" "$@"