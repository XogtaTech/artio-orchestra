#!/bin/sh
set -eu

runner=${ARTIO_ORCHESTRA_SQL_RUNNER_PATH:-/opt/artio-orchestra/sql_runner.py}
exec python3 "$runner" "$@"