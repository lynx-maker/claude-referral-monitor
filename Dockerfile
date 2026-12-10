# Multi-arch slim Python image (supports amd64 VPS and arm64 Raspberry Pi)
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Create non-root user and persistent runtime directories
RUN groupadd --system appuser && useradd --system --gid appuser --create-home appuser

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY config.py database.py x_monitor.py telegram_bot.py main.py ./

RUN mkdir -p /app/data /app/logs && chown -R appuser:appuser /app

USER appuser

EXPOSE 10000

HEALTHCHECK --interval=60s --timeout=10s --start-period=20s --retries=3 \
    CMD python -c "import os, sqlite3, sys; db=os.getenv('DATABASE_PATH','data/referrals.db'); sys.exit(0 if os.path.exists(db) and sqlite3.connect(db).execute('SELECT 1').fetchone() else 1)"

CMD ["python", "main.py"]
