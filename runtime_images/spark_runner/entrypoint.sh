#!/bin/sh
set -eu

runner=${RAAGA_SPARK_RUNNER_PATH:-/opt/raaga/spark_runner.py}
exec python3 "$runner" "$@"