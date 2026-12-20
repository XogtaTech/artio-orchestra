# The runtime is distroless Python 3.13 on Debian 13: no shell, no package
# manager and no pip. Every base is pinned by digest, and they are the same
# bases as the Master and Agent images. The build stage uses Debian 13's own
# Python 3.13, the interpreter the runtime base ships, so the virtual
# environment it creates (and psycopg's compiled wheel) runs there unchanged.
#
# The runner is one Python program and needs no shell: the entrypoint is the
# interpreter and the runner, as argv. Built from the repository root because
# the image includes libs/artio_orchestra_secrets.

FROM gcr.io/distroless/python3-debian13:nonroot@sha256:ea9e345788506e3b546f48ac256f461ab4c98bd08360878ae27fb1ec500304f0 AS runtime-base

FROM debian:13-slim@sha256:353279db7fe205451ab3aaf24621c31ce51c344b72fc8a1e9e8003dc03833747 AS build

# Build stage only; nothing from apt reaches the runtime image, which takes
# the interpreter from its own (digest-pinned) base.
# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install --yes --no-install-recommends python3 python3-venv \
    && rm -rf /var/lib/apt/lists/*

# constraints.txt pins psycopg and its dependencies to the versions CI tests.
# The installer (pip, setuptools, wheel) is removed once psycopg is installed:
# the runtime never installs anything.
COPY constraints.txt /src/constraints.txt
RUN python3 -m venv /opt/artio-orchestra/venv \
    && /opt/artio-orchestra/venv/bin/python -m pip install --no-cache-dir -c /src/constraints.txt pip \
    && /opt/artio-orchestra/venv/bin/python -m pip install --no-cache-dir -c /src/constraints.txt "psycopg[binary]" \
    && /opt/artio-orchestra/venv/bin/python -m pip uninstall --yes pip setuptools wheel

# The runtime has no useradd: its account files are the base's plus ours.
COPY --from=runtime-base /etc/passwd /etc/group /rootfs/etc/
RUN echo 'artio-orchestra:x:10001:10001:artio-orchestra:/home/artio-orchestra:/sbin/nologin' >> /rootfs/etc/passwd \
    && echo 'artio-orchestra:x:10001:' >> /rootfs/etc/group \
    && install -d -o 10001 -g 10001 /rootfs/home/artio-orchestra /rootfs/work

FROM runtime-base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/opt/artio-orchestra \
    HOME=/home/artio-orchestra \
    VIRTUAL_ENV=/opt/artio-orchestra/venv \
    PATH=/opt/artio-orchestra/venv/bin:/usr/local/bin:/usr/bin:/bin

COPY --from=build /rootfs/ /
COPY --from=build /opt/artio-orchestra/venv /opt/artio-orchestra/venv
COPY libs/artio_orchestra_secrets/src/artio_orchestra_secrets /opt/artio-orchestra/artio_orchestra_secrets
COPY runtime_images/sql_runner/runner.py /opt/artio-orchestra/sql_runner.py

# A run-to-completion job image, not a service: the job's exit status is its
# health, so there is nothing for a periodic check to probe.
HEALTHCHECK NONE

USER 10001:10001
WORKDIR /work
ENTRYPOINT ["/opt/artio-orchestra/venv/bin/python", "/opt/artio-orchestra/sql_runner.py"]
