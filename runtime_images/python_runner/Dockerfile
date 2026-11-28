FROM python:3.12-slim-bookworm

RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 10001 --shell /usr/sbin/nologin artio-orchestra \
    && install --directory --owner artio-orchestra --group artio-orchestra /work

COPY --chown=artio-orchestra:artio-orchestra entrypoint.sh /usr/local/bin/artio-orchestra-python-runner

USER 10001:10001
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/artio-orchestra-python-runner"]