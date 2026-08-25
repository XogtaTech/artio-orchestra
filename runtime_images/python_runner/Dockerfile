FROM python:3.12-slim-bookworm

RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 10001 --shell /usr/sbin/nologin raaga \
    && install --directory --owner raaga --group raaga /work

COPY --chown=raaga:raaga entrypoint.sh /usr/local/bin/raaga-python-runner

USER 10001:10001
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/raaga-python-runner"]