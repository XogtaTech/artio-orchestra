#!/bin/sh
set -eu

repository_root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repository_root"

# The repository's own virtualenv, when it has one, so the gate does not depend
# on the shell it was started from. It did: every command below names `python`,
# which on a machine with only python3 on PATH is not a command at all, and the
# script died on its first line. A gate you have to remember to activate
# something for is one more habit.
if [ -x .venv/bin/python ]; then
	PATH="$repository_root/.venv/bin:$PATH"
	export PATH
fi

python ci/check_schema_compatibility.py
# Every version string (pyproject, UI, charts, overlays, the Master API)
# names CHANGELOG.md's latest release; a tagged HEAD must agree.
python ci/check_versions.py
python deploy/external_secrets/validate.py

# docs/proxy-conformance.json is a copy of artio-ingest's, the estate's one
# proxy rule as test vectors (artio-ingest docs/PROXY.md); egressproxy, own
# links and both runners' proxy mappings are tested against the copy. The copy
# must equal artio-ingest's, so the copies of the rule cannot drift apart. An
# unreachable or missing upstream file fails the check: it is never a pass.
vectors_ref=${ARTIO_INGEST_PROXY_VECTORS_REF:-main}
vectors_upstream=$(mktemp)
trap 'rm -f "$vectors_upstream"' EXIT
if ! curl -fsSL --retry 3 --retry-delay 5 -o "$vectors_upstream" \
	"https://raw.githubusercontent.com/XogtaTech/artio-ingest/$vectors_ref/docs/proxy-conformance.json"; then
	echo "could not read artio-ingest's docs/proxy-conformance.json at $vectors_ref; the shared proxy vectors were not checked" >&2
	exit 1
fi
diff -u "$vectors_upstream" docs/proxy-conformance.json || {
	echo "docs/proxy-conformance.json differs from artio-ingest's at $vectors_ref; copy it and make egressproxy, own_link and the runners pass it" >&2
	exit 1
}

# Lint: correctness rules only (configured in pyproject [tool.ruff.lint]).
# Style rules are deliberately not enforced.
python -m pip install --quiet -c constraints.txt ruff
ruff check master/src agent/src libs tools migration tests ci deploy

# Stale bytecode has produced a false failure here before: a .pyc left by a
# module that has since moved makes pytest fail with an error that names a
# test file rather than the cause. Cheap to remove, and a gate that fails for
# a reason not in the tree teaches people to rerun it until it passes.
find . -name __pycache__ -type d -not -path './.venv/*' -exec rm -rf {} + 2>/dev/null || true

# `python -m pytest`, not `pytest`. The module form puts the working directory
# on sys.path and the console script does not, and tests/unit/test_governance_
# handoff.py imports a helper from another test module by its `tests.` package
# path. Under bare pytest it fails at collection with "No module named
# 'tests'", which it has been doing for as long as that import has existed —
# unnoticed, because this script named a `python` that is not on this machine
# and so never reached pytest at all.
python -m pytest -q

npm ci --prefix ui
npm test --prefix ui
npm run build --prefix ui

# The charts depend on Apache Airflow's chart; a clean machine has never
# heard of its repository, so name it before building the dependencies.
helm repo add apache-airflow https://airflow.apache.org --force-update >/dev/null
helm dependency build deploy/helm/master
helm dependency build deploy/helm/agent
helm lint deploy/helm/kafka
helm lint deploy/helm/master
helm lint deploy/helm/agent
helm lint deploy/helm/postgres