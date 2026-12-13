# Third-party notices

Artio Orchestra's own code is under the license in `LICENSE`. The Master and
Agent images (`master/Dockerfile`, `agent/Dockerfile`) install the Python
packages below, at the exact versions pinned in `constraints.txt`, and the
Master image also carries the built operator console, which bundles the
JavaScript packages listed after them. Each package's license file is
installed with it (`*.dist-info/licenses/` for Python packages); the console
bundle keeps React's `@license` headers.

The Helm charts in `deploy/helm/agent` and `deploy/helm/master` depend on the
official Apache Airflow chart (Apache-2.0, https://airflow.apache.org), which
Helm downloads at install time; it is not copied into this repository.

## Python packages in the Master and Agent images

Installed by `pip install -c constraints.txt ".[kafka]"`, direct and
transitive.

| Package | License | Source |
|---|---|---|
| annotated-doc | MIT | https://github.com/fastapi/annotated-doc |
| annotated-types | MIT | https://github.com/annotated-types/annotated-types |
| anyio | MIT | https://github.com/agronholm/anyio |
| avro | Apache-2.0 | https://avro.apache.org |
| cffi | MIT-0 | https://github.com/python-cffi/cffi |
| click | BSD-3-Clause | https://github.com/pallets/click |
| confluent-kafka | Apache-2.0 (the wheel also carries librdkafka and its native dependencies, with their license files) | https://github.com/confluentinc/confluent-kafka-python |
| croniter | MIT | https://github.com/pallets-eco/croniter |
| cryptography | Apache-2.0 OR BSD-3-Clause | https://github.com/pyca/cryptography |
| fastapi | MIT | https://github.com/fastapi/fastapi |
| fastavro | MIT | https://github.com/fastavro/fastavro |
| h11 | MIT | https://github.com/python-hyper/h11 |
| idna | BSD-3-Clause | https://github.com/kjd/idna |
| opentelemetry-api | Apache-2.0 | https://github.com/open-telemetry/opentelemetry-python |
| psycopg | LGPL-3.0-only | https://github.com/psycopg/psycopg |
| psycopg-binary | LGPL-3.0-only (the wheel also carries libpq and its native dependencies, with their license files) | https://github.com/psycopg/psycopg |
| pycparser | BSD-3-Clause | https://github.com/eliben/pycparser |
| pydantic | MIT | https://github.com/pydantic/pydantic |
| pydantic-core | MIT | https://github.com/pydantic/pydantic-core |
| python-dateutil | Apache-2.0 and BSD-3-Clause (see its LICENSE for which applies) | https://github.com/dateutil/dateutil |
| six | MIT | https://github.com/benjaminp/six |
| starlette | BSD-3-Clause | https://github.com/Kludex/starlette |
| typing-extensions | PSF-2.0 | https://github.com/python/typing_extensions |
| typing-inspection | MIT | https://github.com/pydantic/typing-inspection |
| uvicorn | BSD-3-Clause | https://uvicorn.dev |

psycopg and psycopg-binary are installed unmodified from PyPI; their source
is at the URL above.

The optional `aws`, `gcp` and `azure` extras (boto3, the Google Cloud
clients, azure-mgmt-datafactory and their dependencies) are not installed in
the images; installing them pulls in further packages, among them certifi
(MPL-2.0).

## JavaScript packages in the operator console

Bundled into `ui/dist` by `npm run build`, at the versions locked in
`ui/package-lock.json`. Build and test tooling (Vite, Vitest, TypeScript,
Testing Library, jsdom) is not part of the bundle.

| Package | License | Copyright |
|---|---|---|
| react | MIT | Copyright (c) Facebook, Inc. and its affiliates |
| react-dom | MIT | Copyright (c) Facebook, Inc. and its affiliates |
| scheduler | MIT | Copyright (c) Facebook, Inc. and its affiliates |
