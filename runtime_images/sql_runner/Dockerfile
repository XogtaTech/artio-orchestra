FROM python:3.12-slim-bookworm

RUN pip install --no-cache-dir "psycopg[binary]>=3.2,<4" \
    && useradd --create-home --uid 10001 --shell /usr/sbin/nologin raaga \
    && install --directory --owner raaga --group raaga /work /opt/raaga

COPY --chown=raaga:raaga libs/raaga_secrets/src/raaga_secrets /opt/raaga/raaga_secrets
COPY --chown=raaga:raaga runtime_images/sql_runner/runner.py /opt/raaga/sql_runner.py
COPY --chown=raaga:raaga runtime_images/sql_runner/entrypoint.sh /usr/local/bin/raaga-sql-runner

ENV PYTHONPATH=/opt/raaga
USER 10001:10001
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/raaga-sql-runner"]