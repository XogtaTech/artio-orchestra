FROM python:3.12-slim-bookworm

# ca-certificates and curl follow the base image's distribution updates; a
# pinned apt version would stop the image building once the archive moves on.
# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 10001 --shell /usr/sbin/nologin artio-orchestra \
    && install --directory --owner artio-orchestra --group artio-orchestra /work

COPY --chown=artio-orchestra:artio-orchestra entrypoint.sh /usr/local/bin/artio-orchestra-python-runner

# A run-to-completion job image, not a service: the job's exit status is its
# health, so there is nothing for a periodic check to probe.
HEALTHCHECK NONE

USER 10001:10001
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/artio-orchestra-python-runner"]
