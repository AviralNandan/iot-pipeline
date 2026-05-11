-- ============================================================
-- IoT Pipeline — TimescaleDB Schema
-- ============================================================
-- Run order: this file is loaded by Docker entrypoint on init.
-- TimescaleDB extension must be available (timescale/timescaledb image).
-- ============================================================

-- Enable TimescaleDB
CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;

-- ──────────────────────────────────────────────────────────────
-- 1. Device registry
-- Tracks known edge devices and their current status.
-- Small table — not a hypertable. Simple upsert pattern.
-- ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS device_registry (
    device_id    TEXT         PRIMARY KEY,
    registered_at TIMESTAMPTZ DEFAULT NOW(),
    last_seen    TIMESTAMPTZ,
    status       TEXT         DEFAULT 'unknown',  -- online | offline | unknown
    location     TEXT,
    firmware_ver TEXT,
    notes        TEXT
);

-- ──────────────────────────────────────────────────────────────
-- 2. Sensor readings — the core hypertable
-- Every row is one sensor poll cycle from one device.
-- ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS sensor_readings (
    time        TIMESTAMPTZ  NOT NULL,
    device_id   TEXT         NOT NULL REFERENCES device_registry(device_id) ON DELETE CASCADE,
    temperature DOUBLE PRECISION,      -- °C, corrected for CPU heat
    humidity    DOUBLE PRECISION,      -- %RH
    pressure    DOUBLE PRECISION,      -- hPa
    raw_payload JSONB                  -- full original MQTT payload (audit trail)
);

-- Convert to hypertable, partition by time (7-day chunks).
-- WHY: TimescaleDB splits data into "chunks" — smaller physical
-- files that fit in memory. Queries with time filters skip
-- irrelevant chunks entirely (chunk exclusion ≈ partition pruning).
-- 7-day chunks are optimal for 5s polling on ~3 sensors:
--   rows/day ≈ 17,280  → chunk ≈ 120,960 rows → fits easily in RAM.
SELECT create_hypertable(
    'sensor_readings',
    'time',
    chunk_time_interval => INTERVAL '7 days',
    if_not_exists => TRUE
);

-- ──────────────────────────────────────────────────────────────
-- 3. Indexes
-- time + device_id: the most common query pattern.
-- The hypertable already clusters on time; this composite index
-- accelerates "WHERE device_id = X AND time > Y" lookups.
-- ──────────────────────────────────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_readings_device_time
    ON sensor_readings (device_id, time DESC);

CREATE INDEX IF NOT EXISTS idx_readings_time
    ON sensor_readings (time DESC);

-- GIN index on raw_payload for ad-hoc JSONB queries
CREATE INDEX IF NOT EXISTS idx_readings_payload
    ON sensor_readings USING GIN (raw_payload);

-- ──────────────────────────────────────────────────────────────
-- 4. Continuous aggregates (materialised rollups)
-- Pre-compute 1-minute averages to power Grafana dashboards.
-- Reading raw 5s data for a 7-day window = 120,960 rows.
-- Reading 1-min agg  for a 7-day window =  10,080 rows — 12× faster.
-- ──────────────────────────────────────────────────────────────
CREATE MATERIALIZED VIEW IF NOT EXISTS readings_1min
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 minute', time) AS bucket,
    device_id,
    AVG(temperature)  AS avg_temp,
    MIN(temperature)  AS min_temp,
    MAX(temperature)  AS max_temp,
    AVG(humidity)     AS avg_humidity,
    MIN(humidity)     AS min_humidity,
    MAX(humidity)     AS max_humidity,
    AVG(pressure)     AS avg_pressure,
    MIN(pressure)     AS min_pressure,
    MAX(pressure)     AS max_pressure,
    COUNT(*)          AS sample_count
FROM sensor_readings
GROUP BY bucket, device_id
WITH NO DATA;

-- Refresh policy: keep 1-min agg current within 2 minutes
SELECT add_continuous_aggregate_policy(
    'readings_1min',
    start_offset  => INTERVAL '10 minutes',
    end_offset    => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists => TRUE
);

-- Hourly rollup for long-range historical views
CREATE MATERIALIZED VIEW IF NOT EXISTS readings_1hr
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 hour', time) AS bucket,
    device_id,
    AVG(temperature)  AS avg_temp,
    MIN(temperature)  AS min_temp,
    MAX(temperature)  AS max_temp,
    AVG(humidity)     AS avg_humidity,
    AVG(pressure)     AS avg_pressure,
    COUNT(*)          AS sample_count
FROM sensor_readings
GROUP BY bucket, device_id
WITH NO DATA;

SELECT add_continuous_aggregate_policy(
    'readings_1hr',
    start_offset  => INTERVAL '2 hours',
    end_offset    => INTERVAL '30 minutes',
    schedule_interval => INTERVAL '30 minutes',
    if_not_exists => TRUE
);

-- ──────────────────────────────────────────────────────────────
-- 5. Retention policy
-- Drop raw readings older than 90 days — the hourly agg keeps
-- the long-term trend. Adjust to suit your storage.
-- ──────────────────────────────────────────────────────────────
SELECT add_retention_policy(
    'sensor_readings',
    INTERVAL '90 days',
    if_not_exists => TRUE
);

-- ──────────────────────────────────────────────────────────────
-- 6. Compression
-- Compress chunks older than 2 days. TimescaleDB columnar
-- compression achieves ~10–20× size reduction on numeric time-
-- series data (all readings have the same schema per chunk).
-- ──────────────────────────────────────────────────────────────
ALTER TABLE sensor_readings SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'device_id',
    timescaledb.compress_orderby   = 'time DESC'
);

SELECT add_compression_policy(
    'sensor_readings',
    INTERVAL '2 days',
    if_not_exists => TRUE
);

-- ──────────────────────────────────────────────────────────────
-- 7. Seed device registry (optional)
-- ──────────────────────────────────────────────────────────────
INSERT INTO device_registry (device_id, location, notes)
VALUES ('pi5-node-01', 'Lab - Desk', 'Primary Raspberry Pi 5 node')
ON CONFLICT (device_id) DO NOTHING;

-- ──────────────────────────────────────────────────────────────
-- 8. Useful query examples (for reference / Grafana panels)
-- ──────────────────────────────────────────────────────────────

-- Last 1 hour of raw readings for a device:
-- SELECT time, temperature, humidity, pressure
-- FROM sensor_readings
-- WHERE device_id = 'pi5-node-01'
--   AND time > NOW() - INTERVAL '1 hour'
-- ORDER BY time DESC;

-- 1-min averages for the last 24 hours (fast via continuous agg):
-- SELECT bucket, avg_temp, avg_humidity, avg_pressure
-- FROM readings_1min
-- WHERE device_id = 'pi5-node-01'
--   AND bucket > NOW() - INTERVAL '24 hours'
-- ORDER BY bucket;

-- Current status of all devices:
-- SELECT d.device_id, d.status, d.last_seen, d.location,
--        r.temperature, r.humidity, r.pressure
-- FROM device_registry d
-- LEFT JOIN LATERAL (
--   SELECT temperature, humidity, pressure
--   FROM sensor_readings
--   WHERE device_id = d.device_id
--   ORDER BY time DESC LIMIT 1
-- ) r ON TRUE;
