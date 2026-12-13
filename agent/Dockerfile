FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    ARTIO_ORCHESTRA_REPOSITORY_ROOT=/app \
    PATH=/home/artio-orchestra/.local/bin:$PATH

WORKDIR /app

RUN groupadd --gid 10001 artio-orchestra \
    && useradd --uid 10001 --gid artio-orchestra --create-home artio-orchestra

COPY --chown=artio-orchestra:artio-orchestra . /app

RUN python -m pip install --no-cache-dir -c constraints.txt ".[kafka]" \
    && mkdir -p /var/lib/artio-orchestra \
    && chown artio-orchestra:artio-orchestra /var/lib/artio-orchestra

USER 10001:10001

CMD ["python", "-m", "artio_orchestra_agent"]
