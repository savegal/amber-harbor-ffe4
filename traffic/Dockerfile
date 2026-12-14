FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY *.py ./
COPY scripts ./scripts

RUN addgroup --system bot && adduser --system --ingroup bot bot \
    && mkdir -p /app/.runtime \
    && chown -R bot:bot /app

USER bot

HEALTHCHECK --interval=30s --timeout=30s --start-period=30s --retries=3 \
    CMD ["python", "scripts/healthcheck.py"]

CMD ["python", "app.py"]
