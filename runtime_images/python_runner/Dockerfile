# The Python runner keeps a shell: its entrypoint is a POSIX script that
# fetches (with Python's urllib; the image has no curl) or copies the job's
# artifact, and SHELL and CONTAINER jobs (["sh", "-c", ...]) run in this
# image. It is therefore not distroless.
#
# It runs Debian 13's own Python 3.13, the interpreter the distroless Master,
# Agent and SQL runner images ship, on the same digest-pinned base. Debian's
# python3 carries no pip, setuptools, wheel or ensurepip, so the image has no
# installer: a job that needs third-party packages brings its own image
# (runtime_type: container).

FROM debian:13-slim@sha256:353279db7fe205451ab3aaf24621c31ce51c344b72fc8a1e9e8003dc03833747

# The packages follow the base image's distribution updates; a pinned apt
# version would stop the image building once the archive moves on.
# python-is-python3 provides `python`, the command the entrypoint and jobs run.
# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates python3 python-is-python3 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 10001 --shell /usr/sbin/nologin artio-orchestra \
    && install --directory --owner artio-orchestra --group artio-orchestra /work

COPY entrypoint.sh /usr/local/bin/artio-orchestra-python-runner

# A run-to-completion job image, not a service: the job's exit status is its
# health, so there is nothing for a periodic check to probe.
HEALTHCHECK NONE

USER 10001:10001
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/artio-orchestra-python-runner"]
