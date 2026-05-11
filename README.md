# IoT Edge-to-Server Pipeline

> A production-grade IoT data collection and visualization system using **Raspberry Pi 5 + Sense HAT** as the edge node and a **MacBook M2** as the local server — demonstrating MQTT, TimescaleDB, Grafana, and Docker in an industry-style hybrid architecture.

---

## Architecture

```
┌─────────────────────────────────────┐      ┌──────────────────────────────────────────────────┐
│          EDGE LAYER (Pi 5)          │      │              SERVER LAYER (MacBook)              │
│                                     │      │                                                  │
│  ┌─────────────┐                    │      │  ┌────────────┐  ┌──────────┐  ┌─────────────┐  │
│  │  Sense HAT  │ temp/hum/pressure  │      │  │ Mosquitto  │  │ Backend  │  │ TimescaleDB │  │
│  │  sensors    │──────────────────▶ │MQTT  │  │  Broker    │─▶│subscriber│─▶│ hypertables │  │
│  └─────────────┘                    │─────▶│  │  :1883     │  │ (Python) │  │  + agg views│  │
│                                     │      │  └────────────┘  └──────────┘  └──────┬──────┘  │
│  ┌──────────────────────────────┐   │      │                                        │         │
│  │ sensor_publisher.py          │   │      │  ┌─────────────────────────────────────▼──────┐  │
│  │ - polls Sense HAT every 5s   │   │      │  │           Grafana :3000                    │  │
│  │ - publishes JSON to MQTT     │   │      │  │  live charts · alerts · dashboards         │  │
│  │ - reconnects on failure      │   │      │  └────────────────────────────────────────────┘  │
│  └──────────────────────────────┘   │      │                                                  │
└─────────────────────────────────────┘      └──────────────────────────────────────────────────┘
```

### Data flow

```
Sense HAT → sensor_publisher.py → MQTT (QoS 1) → Mosquitto Broker
         → subscriber.py → validate → TimescaleDB hypertable
         → Grafana continuous query → real-time dashboard
```

### MQTT topic structure

| Topic | Payload | QoS | Retain |
|-------|---------|-----|--------|
| `sensors/{device_id}/environment` | JSON (temp, humidity, pressure) | 1 | No |
| `sensors/{device_id}/status` | JSON (online/offline) | 1 | Yes |

**Why structured JSON over per-field topics?**
- One message per poll cycle vs three (fewer broker round-trips)
- Atomic: all readings at the same timestamp
- Easier to add fields without changing subscriber logic
- Standard in industrial IoT (OPC-UA, IIOT patterns)

---

## Project structure

```
iot-pipeline/
├── edge/                       # Runs on Raspberry Pi 5
│   ├── src/
│   │   └── sensor_publisher.py
│   ├── config/
│   │   └── .env.example
│   ├── requirements.txt
│   └── logs/
│
├── server/                     # Runs on MacBook (Docker Compose)
│   ├── docker-compose.yml
│   ├── .env.example
│   │
│   ├── broker/                 # Mosquitto MQTT
│   │   └── config/
│   │       └── mosquitto.conf
│   │
│   ├── backend/                # Python subscriber service
│   │   ├── Dockerfile
│   │   ├── requirements.txt
│   │   └── src/
│   │       └── subscriber.py
│   │
│   ├── database/               # TimescaleDB schema
│   │   └── init/
│   │       └── 01_schema.sql
│   │
│   └── grafana/                # Dashboards & provisioning
│       ├── provisioning/
│       │   ├── datasources/
│       │   └── dashboards/
│       └── dashboards/
│
├── scripts/
│   └── setup.sh
│
└── README.md
```

---

## Quick start

### Prerequisites

- MacBook: Docker Desktop, Git
- Raspberry Pi 5: Raspberry Pi OS (64-bit), Python 3.11+, Sense HAT attached
- Both on the same Wi-Fi network

### 1. Server setup (MacBook)

```bash
git clone https://github.com/yourname/iot-pipeline.git
cd iot-pipeline

chmod +x scripts/setup.sh
./scripts/setup.sh
# Follow prompts — it will create .env, generate MQTT passwords,
# start all Docker services, and print your MacBook's IP.
```

Verify services:

```bash
cd server
docker compose ps
# All 4 services should show "healthy"

# Check Grafana
open http://localhost:3000   # admin / password from .env

# Watch broker logs
docker compose logs -f mosquitto
```

### 2. Edge setup (Raspberry Pi 5)

```bash
# On the Pi:
git clone https://github.com/yourname/iot-pipeline.git
cd iot-pipeline/edge

# Install dependencies
pip3 install -r requirements.txt

# Configure
cp config/.env.example config/.env
nano config/.env
# Set MQTT_BROKER_HOST to MacBook IP (printed by setup.sh)
# Set MQTT_USERNAME and MQTT_PASSWORD to match server/.env

# Run
source config/.env
python3 src/sensor_publisher.py
```

You should see log lines like:

```
2025-01-15T10:23:01 [INFO] Published → sensors/pi5-node-01/environment  {'temperature': 22.4, 'humidity': 58.1, 'pressure': 1013.2}
```

### 3. View dashboards

Open **http://localhost:3000** → IoT Sensor Overview dashboard.
Data refreshes every 5 seconds.

---

## Why TimescaleDB?

| Feature | PostgreSQL | TimescaleDB |
|---------|-----------|-------------|
| Time-series inserts | Full table | Chunk-local write |
| Range queries | Full scan | Chunk exclusion |
| Compression | None | 10–20× columnar |
| Rollup aggregates | Manual views | Continuous aggregates |
| Retention policies | Cronjob | Built-in scheduler |

**Hypertable chunking** splits `sensor_readings` into 7-day physical files. A query like `WHERE time > NOW() - INTERVAL '1 hour'` touches at most one chunk — the planner skips all others entirely.

---

## Security

| Layer | Implementation |
|-------|---------------|
| MQTT auth | Username/password via Mosquitto `passwd` file |
| Credentials | `.env` files, never committed to git |
| Docker | Non-root `iotuser` in backend container |
| DB | Dedicated `iotuser` with minimal grants |
| TLS (optional) | See `docs/tls_setup.md` |

---

## Scaling to multiple devices

To add a second Pi, just:

1. Set `DEVICE_ID=pi5-node-02` in its `.env`
2. Run the same `sensor_publisher.py`

The subscriber uses `sensors/+/environment` wildcard — it already handles any device ID. TimescaleDB stores `device_id` per row; Grafana's `$device_id` variable auto-populates from the registry.

For cloud migration, replace the MacBook IP with your cloud VM's public IP. The Pi only needs outbound TCP:1883 access — no inbound ports required.

---

## Troubleshooting

| Symptom | Check |
|---------|-------|
| Pi can't connect to broker | Ping MacBook IP from Pi; check firewall (`sudo ufw allow 1883`) |
| No data in Grafana | `docker compose logs backend` — look for DB insert errors |
| Auth failures (MQTT) | Verify MQTT_USERNAME/PASSWORD match in both `.env` files |
| SenseHAT import error | `pip3 install sense-hat` on Pi; simulator runs on Mac |
| TimescaleDB won't start | Check `docker compose logs timescaledb`; ensure port 5432 is free |
| Grafana "no data" | Set time range to "Last 5 minutes"; confirm backend is inserting |

---

## Resume description

> **IoT Edge-to-Cloud Data Pipeline** | Python · MQTT · TimescaleDB · Grafana · Docker
>
> Designed and built a production-style hybrid IoT architecture with a Raspberry Pi 5 as an edge node publishing real-time environmental sensor data via MQTT (QoS 1) to an Eclipse Mosquitto broker. Developed a Python subscriber service with connection pooling, payload validation, and structured logging that inserts records into TimescaleDB with hypertable partitioning, continuous aggregates, and automated compression policies achieving up to 15× storage reduction. Deployed the full server stack using Docker Compose with health-checked services and provisioned Grafana dashboards with live auto-refreshing charts, alerting thresholds, and multi-device template variables. Applied industry security practices including authentication, least-privilege containers, and environment-variable credential management.

---

## Future enhancements

- **TLS/SSL** — encrypt MQTT with Let's Encrypt or self-signed certs
- **MQTT v5 user properties** — carry firmware version, battery level in message headers
- **Edge preprocessing** — Kalman filter on Pi before publishing (noise reduction)
- **Multi-node fleet** — Pi fleet manager script; register devices via `/register` MQTT topic
- **Alert webhooks** — Grafana alert → Slack/Discord when temperature exceeds threshold
- **Cloud migration** — swap MacBook for AWS EC2 / DigitalOcean; same Docker Compose, different `MQTT_BROKER_HOST`
- **OTA updates** — publish firmware update commands over MQTT `commands/{device_id}/update`
- **ML anomaly detection** — scikit-learn isolation forest on 1-hour rolling window via TimescaleDB job
