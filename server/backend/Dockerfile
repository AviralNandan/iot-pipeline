# ── Build stage ───────────────────────────────────────────────
FROM python:3.12-slim AS builder

WORKDIR /build
COPY requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

# ── Runtime stage ─────────────────────────────────────────────
FROM python:3.12-slim

LABEL maintainer="iot-pipeline"
LABEL description="IoT MQTT Subscriber — receives sensor data and writes to TimescaleDB"

# Non-root user for security
RUN groupadd -r iotuser && useradd -r -g iotuser iotuser

WORKDIR /app
COPY --from=builder /install /usr/local
COPY src/ ./src/

RUN mkdir -p /app/logs && chown -R iotuser:iotuser /app

USER iotuser

ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import os; os.path.exists('/app/logs/subscriber.log') or exit(1)"

CMD ["python", "-u", "src/subscriber.py"]
