FROM python:3.12-slim-bookworm

RUN pip install --no-cache-dir "psycopg[binary]>=3.2,<4" \
    && useradd --create-home --uid 10001 --shell /usr/sbin/nologin artio-orchestra \
    && install --directory --owner artio-orchestra --group artio-orchestra /work /opt/artio-orchestra

COPY --chown=artio-orchestra:artio-orchestra libs/artio_orchestra_secrets/src/artio_orchestra_secrets /opt/artio-orchestra/artio_orchestra_secrets
COPY --chown=artio-orchestra:artio-orchestra runtime_images/sql_runner/runner.py /opt/artio-orchestra/sql_runner.py
COPY --chown=artio-orchestra:artio-orchestra runtime_images/sql_runner/entrypoint.sh /usr/local/bin/artio-orchestra-sql-runner

ENV PYTHONPATH=/opt/artio-orchestra
USER 10001:10001
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/artio-orchestra-sql-runner"]