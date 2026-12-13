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

RUN python -m pip install --no-cache-dir -c constraints.txt ".[kafka]" \
    && mkdir -p /var/lib/artio-orchestra \
    && chown artio-orchestra:artio-orchestra /var/lib/artio-orchestra

USER 10001:10001

CMD ["python", "-m", "artio_orchestra_agent"]
