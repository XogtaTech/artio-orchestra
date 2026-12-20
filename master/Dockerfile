FROM node:22-slim AS console

WORKDIR /build
COPY ui/package.json ui/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY ui/ ./
RUN npm run build

FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    ARTIO_ORCHESTRA_REPOSITORY_ROOT=/app \
    PATH=/home/artio-orchestra/.local/bin:$PATH

WORKDIR /app

RUN groupadd --gid 10001 artio-orchestra \
    && useradd --uid 10001 --gid artio-orchestra --create-home artio-orchestra

# Only the runtime inputs: no tests, docs, charts or UI sources.
COPY --chown=artio-orchestra:artio-orchestra pyproject.toml constraints.txt LICENSE NOTICE THIRD_PARTY_NOTICES.md /app/
COPY --chown=artio-orchestra:artio-orchestra schemas /app/schemas
COPY --chown=artio-orchestra:artio-orchestra master/src /app/master/src
COPY --chown=artio-orchestra:artio-orchestra agent/src /app/agent/src
COPY --chown=artio-orchestra:artio-orchestra libs /app/libs
COPY --chown=artio-orchestra:artio-orchestra migration /app/migration
COPY --chown=artio-orchestra:artio-orchestra tools /app/tools
COPY --chown=artio-orchestra:artio-orchestra ci /app/ci

# The operator console ships inside the Master image; the API serves it from
# ARTIO_ORCHESTRA_CONSOLE_DIST when the chart enables it.
COPY --from=console /build/dist /app/console-dist

# aws: boto3, for the evidence archive's S3 Object Lock target.
RUN python -m pip install --no-cache-dir -c constraints.txt ".[kafka,aws]" \
    && mkdir -p /var/lib/artio-orchestra \
    && chown artio-orchestra:artio-orchestra /var/lib/artio-orchestra

USER 10001:10001

EXPOSE 8080

CMD ["uvicorn", "artio_orchestra_master.api:app", "--host", "0.0.0.0", "--port", "8080", "--no-proxy-headers"]
