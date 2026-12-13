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

COPY --chown=artio-orchestra:artio-orchestra . /app

# The operator console ships inside the Master image; the API serves it from
# ARTIO_ORCHESTRA_CONSOLE_DIST when the chart enables it.
COPY --from=console /build/dist /app/console-dist

RUN python -m pip install --no-cache-dir -c constraints.txt ".[kafka]" \
    && mkdir -p /var/lib/artio-orchestra \
    && chown artio-orchestra:artio-orchestra /var/lib/artio-orchestra

USER 10001:10001

EXPOSE 8080

CMD ["uvicorn", "artio_orchestra_master.api:app", "--host", "0.0.0.0", "--port", "8080", "--no-proxy-headers"]
