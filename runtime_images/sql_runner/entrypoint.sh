#!/bin/sh
set -eu

runner=${RAAGA_SQL_RUNNER_PATH:-/opt/raaga/sql_runner.py}
exec python3 "$runner" "$@"