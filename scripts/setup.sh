#!/usr/bin/env bash
# =============================================================
# setup.sh — One-shot server setup script
# Run this once on your MacBook before `docker compose up`
# =============================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVER_DIR="$SCRIPT_DIR/server"

echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "  IoT Pipeline — Server Setup"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

# 1. Check dependencies
command -v docker  >/dev/null || { echo "ERROR: docker not installed"; exit 1; }
command -v docker compose >/dev/null || { echo "ERROR: docker compose plugin missing"; exit 1; }

# 2. Copy .env if not present
if [[ ! -f "$SERVER_DIR/.env" ]]; then
    cp "$SERVER_DIR/.env.example" "$SERVER_DIR/.env"
    echo "✓ Created $SERVER_DIR/.env — EDIT THIS FILE before continuing"
    echo "  • Set MQTT_PASSWORD to something secure"
    echo "  • Set DB_PASSWORD to something secure"
    echo "  • Set GF_ADMIN_PASSWORD to something secure"
    read -rp "Press Enter after editing .env …"
fi

# 3. Generate Mosquitto password file
echo ""
echo "→ Generating Mosquitto password file …"
source "$SERVER_DIR/.env"

docker run --rm \
    -v "$SERVER_DIR/broker/config:/mosquitto/config" \
    eclipse-mosquitto:2.0 \
    mosquitto_passwd -c -b /mosquitto/config/passwd "$MQTT_USERNAME" "$MQTT_PASSWORD"

echo "✓ Password file written to server/broker/config/passwd"

# 4. Create log directories
mkdir -p "$SERVER_DIR/../edge/logs"

# 5. Get MacBook IP for edge device
echo ""
MACBOOK_IP=$(ipconfig getifaddr en0 2>/dev/null || ip route get 1 | awk '{print $7; exit}')
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "  MacBook IP on local network: $MACBOOK_IP"
echo "  → Set MQTT_BROKER_HOST=$MACBOOK_IP in edge/config/.env"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

# 6. Start services
echo ""
echo "→ Starting Docker services …"
cd "$SERVER_DIR"
docker compose up -d

echo ""
echo "✓ Services started. Waiting for health checks …"
sleep 5
docker compose ps

echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "  Services:"
echo "    Grafana:      http://localhost:3000  (admin / see .env)"
echo "    MQTT Broker:  $MACBOOK_IP:1883"
echo "    TimescaleDB:  localhost:5432"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
