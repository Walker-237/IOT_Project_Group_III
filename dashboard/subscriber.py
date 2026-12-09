import csv, json, os
from datetime import datetime, timezone
from pathlib import Path

import paho.mqtt.client as mqtt
from dotenv import load_dotenv

load_dotenv()
HOST = os.environ["MQTT_HOST"]
PORT = int(os.getenv("MQTT_PORT", "1883"))
USER = os.getenv("MQTT_USER") or None
PASS = os.getenv("MQTT_PASS") or None

DATA = Path("data")
DATA.mkdir(exist_ok=True)

FIELDS = {
    "telemetry": ["received_utc", "device_id", "device_uptime_ms",
                  "accel_mag_g", "accel_peak_g", "sample_rate_hz"],
    "event": ["received_utc", "device_id", "event_id", "device_uptime_ms", "state",
              "accel_peak_g", "gyro_peak_dps", "algorithm_version"],
    "status": ["received_utc", "device_id", "state", "firmware", "ip", "rssi_dbm"],
}
REQUIRED = {
    "telemetry": {"device_id", "device_uptime_ms", "accel_mag_g"},
    "event": {"device_id", "event_id", "state"},
    "status": {"device_id", "state"},
}


def csv_path(kind):
    return DATA / f"{kind}.csv"


def load_seen_events():
    path = csv_path("event")
    if not path.exists():
        return set()
    with path.open(newline="") as f:
        return {row["event_id"] for row in csv.DictReader(f)}


seen_events = load_seen_events()


def append_row(kind, row):
    path = csv_path(kind)
    new_file = not path.exists()
    with path.open("a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS[kind], extrasaction="ignore")
        if new_file:
            writer.writeheader()
        writer.writerow(row)


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code.is_failure:
        print(f"Connection failed: {reason_code}")
        return
    print(f"Connected to {HOST}:{PORT}")
    client.subscribe("iot/fall/#", qos=1)


def on_message(client, userdata, msg):
    kind = msg.topic.split("/")[-1]
    if kind not in FIELDS:
        return
    try:
        data = json.loads(msg.payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        print(f"INVALID JSON on {msg.topic}: {msg.payload[:80]!r}")
        return

    missing = REQUIRED[kind] - data.keys()
    if missing:
        print(f"REJECTED {kind}: missing {sorted(missing)}")
        return

    data["received_utc"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds")

    if kind == "event":
        if data["event_id"] in seen_events:
            print(f"DUPLICATE ignored: {data['event_id']}")
            return
        seen_events.add(data["event_id"])
        print(f"EVENT {data['event_id']} {data['state']} peak={data.get('accel_peak_g')} g")
    elif kind == "status":
        print(f"STATUS {data['device_id']} -> {data['state']}")

    append_row(kind, data)


client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="dashboard")
if USER:
    client.username_pw_set(USER, PASS)
client.on_connect = on_connect
client.on_message = on_message
client.connect(HOST, PORT, keepalive=60)
client.loop_forever()
