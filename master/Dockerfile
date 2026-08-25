FROM node:22-slim AS console

WORKDIR /build
COPY ui/package.json ui/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY ui/ ./
RUN npm run build

FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    RAAGA_REPOSITORY_ROOT=/app \
    PATH=/home/raaga/.local/bin:$PATH

WORKDIR /app

RUN groupadd --gid 10001 raaga \
    && useradd --uid 10001 --gid raaga --create-home raaga

COPY --chown=raaga:raaga . /app

# The operator console ships inside the Master image; the API serves it from
# RAAGA_CONSOLE_DIST when the chart enables it.
COPY --from=console /build/dist /app/console-dist

RUN python -m pip install --no-cache-dir ".[kafka]" \
    && mkdir -p /var/lib/raaga \
    && chown raaga:raaga /var/lib/raaga

USER 10001:10001

EXPOSE 8080

CMD ["uvicorn", "raaga_master.api:app", "--host", "0.0.0.0", "--port", "8080"]
