"""
subscriber.py
-------------
Server-side MQTT subscriber. Receives sensor payloads from edge devices,
validates them, and inserts records into TimescaleDB.

Architecture: Communication Layer → Processing Layer → Storage Layer
"""

import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Optional

import paho.mqtt.client as mqtt
import psycopg2
from psycopg2 import pool as pg_pool
from psycopg2.extras import execute_values

# ─── Logging ──────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("/app/logs/subscriber.log"),
    ],
)
log = logging.getLogger("subscriber")

# ─── Config ───────────────────────────────────────────────────────────────────

BROKER_HOST   = os.getenv("MQTT_BROKER_HOST", "mosquitto")
BROKER_PORT   = int(os.getenv("MQTT_BROKER_PORT", "1883"))
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "iot_edge")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "changeme_secure")
MQTT_SUB_QOS  = int(os.getenv("MQTT_QOS", "1"))
SUBSCRIBE_TOPICS = [
    ("sensors/+/environment", MQTT_SUB_QOS),
    ("sensors/+/status",      MQTT_SUB_QOS),
]

DB_HOST       = os.getenv("DB_HOST",     "timescaledb")
DB_PORT       = int(os.getenv("DB_PORT", "5432"))
DB_NAME       = os.getenv("DB_NAME",     "iotdb")
DB_USER       = os.getenv("DB_USER",     "iotuser")
DB_PASSWORD   = os.getenv("DB_PASSWORD", "changeme_secure")

# ─── Database connection pool ─────────────────────────────────────────────────

def create_db_pool(retries: int = 10, delay: int = 3) -> pg_pool.ThreadedConnectionPool:
    dsn = f"host={DB_HOST} port={DB_PORT} dbname={DB_NAME} user={DB_USER} password={DB_PASSWORD}"
    for attempt in range(1, retries + 1):
        try:
            p = pg_pool.ThreadedConnectionPool(minconn=2, maxconn=10, dsn=dsn)
            log.info("DB pool created (attempt %d)", attempt)
            return p
        except psycopg2.OperationalError as exc:
            log.warning("DB not ready (%s) — retry %d/%d in %ds", exc, attempt, retries, delay)
            time.sleep(delay)
    log.critical("Could not connect to TimescaleDB after %d attempts", retries)
    sys.exit(1)


# ─── Data validation ──────────────────────────────────────────────────────────

VALID_RANGES = {
    "temperature": (-40.0, 85.0),
    "humidity":    (0.0, 100.0),
    "pressure":    (800.0, 1100.0),
}

def validate_payload(payload: dict) -> Optional[dict]:
    """
    Validate incoming sensor payload.
    Returns cleaned dict or None if invalid.
    """
    required_top = {"device_id", "timestamp", "readings"}
    if not required_top.issubset(payload.keys()):
        log.warning("Missing required fields: %s", required_top - payload.keys())
        return None

    readings = payload.get("readings", {})
    required_readings = {"temperature", "humidity", "pressure"}
    if not required_readings.issubset(readings.keys()):
        log.warning("Missing sensor readings: %s", required_readings - readings.keys())
        return None

    # Range validation
    for field, (lo, hi) in VALID_RANGES.items():
        val = readings.get(field)
        if val is None or not (lo <= float(val) <= hi):
            log.warning("Out-of-range %s=%s (expected %s–%s)", field, val, lo, hi)
            return None

    # Parse timestamp
    try:
        ts = datetime.fromisoformat(payload["timestamp"])
    except (ValueError, KeyError):
        ts = datetime.now(timezone.utc)

    return {
        "device_id":   str(payload["device_id"])[:64],
        "timestamp":   ts,
        "temperature": float(readings["temperature"]),
        "humidity":    float(readings["humidity"]),
        "pressure":    float(readings["pressure"]),
        "raw_payload": json.dumps(payload),
    }


# ─── DB writer ────────────────────────────────────────────────────────────────

class DBWriter:
    def __init__(self, db_pool: pg_pool.ThreadedConnectionPool):
        self._pool = db_pool

    def insert_reading(self, data: dict) -> bool:
        conn = self._pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO sensor_readings
                        (time, device_id, temperature, humidity, pressure, raw_payload)
                    VALUES
                        (%(timestamp)s, %(device_id)s, %(temperature)s,
                         %(humidity)s, %(pressure)s, %(raw_payload)s)
                    """,
                    data,
                )
            conn.commit()
            log.debug("Inserted reading for %s @ %s", data["device_id"], data["timestamp"])
            return True
        except psycopg2.Error as exc:
            conn.rollback()
            log.error("DB insert error: %s", exc)
            return False
        finally:
            self._pool.putconn(conn)

    def upsert_device_status(self, device_id: str, state: str, ts: datetime) -> None:
        conn = self._pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO device_registry (device_id, last_seen, status)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (device_id) DO UPDATE
                        SET last_seen = EXCLUDED.last_seen,
                            status    = EXCLUDED.status
                    """,
                    (device_id, ts, state),
                )
            conn.commit()
        except psycopg2.Error as exc:
            conn.rollback()
            log.error("Device registry update error: %s", exc)
        finally:
            self._pool.putconn(conn)


# ─── MQTT subscriber ──────────────────────────────────────────────────────────

class SensorSubscriber:
    def __init__(self, db_writer: DBWriter):
        self._writer = db_writer
        self._client = mqtt.Client(
            client_id="server-subscriber-01",
            protocol=mqtt.MQTTv5,
        )
        self._client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
        self._client.on_connect    = self._on_connect
        self._client.on_disconnect = self._on_disconnect
        self._client.on_message    = self._on_message
        self._msg_count = 0
        self._err_count = 0

    # ── Callbacks ──────────────────────────────────────────────────────────────

    def _on_connect(self, client, userdata, flags, rc, props=None):
        if rc == 0:
            log.info("Subscriber connected to %s:%s", BROKER_HOST, BROKER_PORT)
            client.subscribe(SUBSCRIBE_TOPICS)
            log.info("Subscribed to %s topics", len(SUBSCRIBE_TOPICS))
        else:
            log.error("Subscriber connect failed rc=%s", rc)

    def _on_disconnect(self, client, userdata, rc, props=None):
        log.warning("Subscriber disconnected (rc=%s)", rc)

    def _on_message(self, client, userdata, msg):
        topic = msg.topic
        self._msg_count += 1
        log.debug("← %s [%d bytes]", topic, len(msg.payload))

        try:
            payload = json.loads(msg.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            log.warning("Invalid JSON on %s: %s", topic, exc)
            self._err_count += 1
            return

        # Route by topic suffix
        if topic.endswith("/environment"):
            self._handle_environment(payload)
        elif topic.endswith("/status"):
            self._handle_status(payload)
        else:
            log.debug("Unhandled topic %s", topic)

    # ── Handlers ───────────────────────────────────────────────────────────────

    def _handle_environment(self, payload: dict):
        data = validate_payload(payload)
        if data is None:
            self._err_count += 1
            return
        ok = self._writer.insert_reading(data)
        if not ok:
            self._err_count += 1

    def _handle_status(self, payload: dict):
        device_id = payload.get("device_id", "unknown")
        state     = payload.get("state", "unknown")
        try:
            ts = datetime.fromisoformat(payload.get("timestamp", ""))
        except (ValueError, TypeError):
            ts = datetime.now(timezone.utc)
        self._writer.upsert_device_status(device_id, state, ts)
        log.info("Device %s → %s", device_id, state)

    # ── Lifecycle ──────────────────────────────────────────────────────────────

    def connect(self):
        delay = 2
        while True:
            try:
                self._client.connect(BROKER_HOST, BROKER_PORT, keepalive=60)
                self._client.loop_start()
                return
            except Exception as exc:
                log.error("Broker unreachable (%s) — retry in %ds", exc, delay)
                time.sleep(delay)
                delay = min(delay * 2, 30)

    def disconnect(self):
        self._client.loop_stop()
        self._client.disconnect()

    def stats(self) -> dict:
        return {"messages": self._msg_count, "errors": self._err_count}


# ─── Entry point ──────────────────────────────────────────────────────────────

def main():
    log.info("Starting IoT Subscriber Service")

    db_pool = create_db_pool()
    writer  = DBWriter(db_pool)
    sub     = SensorSubscriber(writer)
    sub.connect()

    shutdown = {"flag": False}
    def _handler(sig, frame):
        log.info("Shutdown signal — stopping gracefully")
        shutdown["flag"] = True

    signal.signal(signal.SIGTERM, _handler)
    signal.signal(signal.SIGINT,  _handler)

    while not shutdown["flag"]:
        time.sleep(5)
        s = sub.stats()
        log.info("Health: messages=%d errors=%d", s["messages"], s["errors"])

    sub.disconnect()
    db_pool.closeall()
    log.info("Subscriber shut down cleanly")


if __name__ == "__main__":
    main()
