# The runtime is distroless Python 3.13 on Debian 13: no shell, no package
# manager and no pip. Every base is pinned by digest. The build stage uses the
# same Debian 13 Python 3.13 as the runtime, so the virtual environment it
# creates runs there unchanged.


FROM node:22-slim@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e AS console

WORKDIR /build
COPY ui/package.json ui/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY ui/ ./
RUN npm run build

FROM gcr.io/distroless/python3-debian13:nonroot@sha256:ea9e345788506e3b546f48ac256f461ab4c98bd08360878ae27fb1ec500304f0 AS runtime-base

FROM debian:13-slim@sha256:353279db7fe205451ab3aaf24621c31ce51c344b72fc8a1e9e8003dc03833747 AS build

# Build stage only; nothing from apt reaches the runtime image, which takes
# the interpreter from its own (digest-pinned) base.
# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install --yes --no-install-recommends python3 python3-venv \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY pyproject.toml constraints.txt LICENSE NOTICE THIRD_PARTY_NOTICES.md ./
COPY schemas schemas
COPY master/src master/src
COPY agent/src agent/src
COPY libs libs
COPY migration migration
COPY tools tools

# aws: boto3, for the evidence archive's S3 Object Lock target. The installer
# (pip, setuptools, wheel) is removed once the services are installed: the
# runtime never installs anything.
RUN python3 -m venv /opt/artio-orchestra \
    && /opt/artio-orchestra/bin/python -m pip install --no-cache-dir -c constraints.txt pip \
    && /opt/artio-orchestra/bin/python -m pip install --no-cache-dir -c constraints.txt ".[kafka,aws]" \
    && /opt/artio-orchestra/bin/python -m pip uninstall --yes pip setuptools wheel

# The runtime has no useradd: its account files are the base's plus ours.
COPY --from=runtime-base /etc/passwd /etc/group /rootfs/etc/
RUN echo 'artio-orchestra:x:10001:10001:artio-orchestra:/home/artio-orchestra:/sbin/nologin' >> /rootfs/etc/passwd \
    && echo 'artio-orchestra:x:10001:' >> /rootfs/etc/group \
    && install -d -o 10001 -g 10001 /rootfs/home/artio-orchestra /rootfs/var/lib/artio-orchestra

FROM runtime-base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    ARTIO_ORCHESTRA_REPOSITORY_ROOT=/app \
    HOME=/home/artio-orchestra \
    VIRTUAL_ENV=/opt/artio-orchestra \
    PATH=/opt/artio-orchestra/bin:/usr/local/bin:/usr/bin:/bin

COPY --from=build /rootfs/ /
COPY --from=build /opt/artio-orchestra /opt/artio-orchestra

WORKDIR /app

# Only the runtime inputs: no tests, docs, charts or UI sources.
COPY --chown=10001:10001 pyproject.toml constraints.txt LICENSE NOTICE THIRD_PARTY_NOTICES.md /app/
COPY --chown=10001:10001 schemas /app/schemas
COPY --chown=10001:10001 master/src /app/master/src
COPY --chown=10001:10001 agent/src /app/agent/src
COPY --chown=10001:10001 libs /app/libs
COPY --chown=10001:10001 migration /app/migration
COPY --chown=10001:10001 tools /app/tools
COPY --chown=10001:10001 ci /app/ci

# The operator console ships inside the Master image; the API serves it from
# ARTIO_ORCHESTRA_CONSOLE_DIST when the chart enables it.
COPY --from=console /build/dist /app/console-dist

USER 10001:10001

EXPOSE 8080

# For the default command, the API. Under Kubernetes the chart's probes are
# used instead (Kubernetes ignores HEALTHCHECK), one per role.
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/health/live', timeout=4)"]

# The base's entrypoint is the interpreter; clear it so the chart's args (and
# this CMD) are the command, resolved on PATH, with no shell.
ENTRYPOINT []
CMD ["uvicorn", "artio_orchestra_master.api:app", "--host", "0.0.0.0", "--port", "8080", "--no-proxy-headers"]
