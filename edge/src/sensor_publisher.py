import json, logging, os, signal, sys, time, uuid
from datetime import datetime, timezone
import paho.mqtt.client as mqtt

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout),
              logging.FileHandler("logs/publisher.log")]
)
log = logging.getLogger("sensor_publisher")

BROKER_HOST   = os.getenv("MQTT_BROKER_HOST", "localhost")
BROKER_PORT   = int(os.getenv("MQTT_BROKER_PORT", "1883"))
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "iot_edge")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "aviralnandan")
DEVICE_ID     = os.getenv("DEVICE_ID", "pi5-node-01")
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL_SECONDS", "5"))
TOPIC         = f"sensors/{DEVICE_ID}/environment"

def get_sense():
    try:
        from sense_hat import SenseHat
        s = SenseHat()
        s.clear()
        log.info("SenseHAT ready")
        return s, False
    except Exception as e:
        log.warning("SenseHAT unavailable (%s) — using simulator", e)
        return None, True

def read(sense, sim):
    try:
        if sim:
            import math, random
            t = time.time()
            return {"temperature": round(22+3*math.sin(t/60),2),
                    "humidity": round(55+5*math.sin(t/90),2),
                    "pressure": round(1013+2*math.sin(t/120),2)}
        cpu = int(open("/sys/class/thermal/thermal_zone0/temp").read())/1000
        raw = sense.get_temperature()
        return {"temperature": round(raw-((cpu-raw)/1.5),2),
                "humidity": round(sense.get_humidity(),2),
                "pressure": round(sense.get_pressure(),2)}
    except Exception as e:
        log.error("Read error: %s", e)
        return None

connected = False

def on_connect(client, userdata, flags, rc):
    global connected
    if rc == 0:
        connected = True
        log.info("Connected to broker!")
    else:
        log.error("Connect failed rc=%s", rc)

def on_disconnect(client, userdata, rc):
    global connected
    connected = False
    log.warning("Disconnected rc=%s", rc)

client = mqtt.Client(client_id=DEVICE_ID)
client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
client.on_connect = on_connect
client.on_disconnect = on_disconnect

def connect_with_retry():
    delay = 2
    while True:
        try:
            client.connect(BROKER_HOST, BROKER_PORT, keepalive=60)
            client.loop_start()
            time.sleep(2)
            if connected:
                return
            log.error("No CONNACK received — retrying in %ds", delay)
            client.loop_stop()
        except Exception as e:
            log.error("Broker unreachable (%s) — retry in %ds", e, delay)
        time.sleep(delay)
        delay = min(delay*2, 60)

def main():
    log.info("Starting publisher | device=%s broker=%s:%s", DEVICE_ID, BROKER_HOST, BROKER_PORT)
    sense, sim = get_sense()
    connect_with_retry()

    stop = {"flag": False}
    def handler(s, f): stop["flag"] = True
    signal.signal(signal.SIGTERM, handler)
    signal.signal(signal.SIGINT, handler)

    while not stop["flag"]:
        data = read(sense, sim)
        if data:
            payload = json.dumps({
                "device_id": DEVICE_ID,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "readings": data
            })
            client.publish(TOPIC, payload, qos=1)
            log.info("Published → %s  %s", TOPIC, data)
        time.sleep(POLL_INTERVAL)

    client.loop_stop()
    client.disconnect()
    log.info("Shutdown complete")

if __name__ == "__main__":
    main()
