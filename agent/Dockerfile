FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    RAAGA_REPOSITORY_ROOT=/app \
    PATH=/home/raaga/.local/bin:$PATH

WORKDIR /app

RUN groupadd --gid 10001 raaga \
    && useradd --uid 10001 --gid raaga --create-home raaga

COPY --chown=raaga:raaga . /app

RUN python -m pip install --no-cache-dir ".[kafka]" \
    && mkdir -p /var/lib/raaga \
    && chown raaga:raaga /var/lib/raaga

USER 10001:10001

CMD ["python", "-m", "raaga_agent"]
