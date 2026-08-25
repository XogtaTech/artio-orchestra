#!/bin/sh
set -eu

repository_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repository_root"

python ci/check_schema_compatibility.py
python deploy/external_secrets/validate.py

# Lint: correctness rules only (configured in pyproject [tool.ruff.lint]).
# Style rules are deliberately not enforced.
python -m pip install --quiet 'ruff>=0.6,<1'
ruff check master/src agent/src libs tools migration tests ci deploy

pytest -q

npm ci --prefix ui
npm test --prefix ui
npm run build --prefix ui

helm dependency build deploy/helm/master
helm dependency build deploy/helm/agent
helm lint deploy/helm/kafka
helm lint deploy/helm/master
helm lint deploy/helm/agent
helm lint deploy/helm/postgres