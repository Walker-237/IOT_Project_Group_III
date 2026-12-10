#!/usr/bin/env python3
"""
FALL MONITOR - DASHBOARD
========================
One Python program that:
  * keeps ONE MQTT connection to the relay broker (no duplicate subscribers),
  * stores every message in SQLite (fall_monitor.db) with a receive timestamp,
  * serves a live web page on http://localhost:8050 (works without internet),
  * sends commands to the nodes: sound the alarm / stop the alarm.

Requirements: Python 3.9+ and paho-mqtt 2.x
    py -m pip install paho-mqtt          (do this while you still have internet!)

Run (laptop connected to the FALL-MONITOR-BROKER Wi-Fi):
    py dashboard.py
Then the browser opens by itself. Stop with Ctrl+C (it disconnects cleanly).

Options (environment variables): MQTT_HOST (default 192.168.4.1), MQTT_PORT (1883),
WEB_PORT (8050), DB_PATH (fall_monitor.db).

Educational prototype - not a medical device.
"""

import csv
import io
import json
import os
import re
import sqlite3
import sys
import threading
import time
import webbrowser
from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

try:
    import paho.mqtt.client as mqtt
except ImportError:
    sys.exit("paho-mqtt is not installed. Run:  py -m pip install paho-mqtt")

if not hasattr(mqtt, "CallbackAPIVersion"):
    sys.exit("paho-mqtt 2.x is required. Run:  py -m pip install --upgrade paho-mqtt")

# ======================= SETTINGS =======================
BROKER_HOST = os.environ.get("MQTT_HOST", "192.168.4.1")
BROKER_PORT = int(os.environ.get("MQTT_PORT", "1883"))
CLIENT_ID = "dashboard-py"          # must differ from any mosquitto_sub -i name
KEEPALIVE_S = 5                     # short: if the laptop drops off, the relay frees us within ~8 s
WEB_PORT = int(os.environ.get("WEB_PORT", "8050"))
DB_PATH = os.environ.get("DB_PATH", "fall_monitor.db")
EXPECTED_NODES = ["node01", "node02"]   # shown even before their first message
OFFLINE_AFTER_S = 3.0               # no telemetry for this long -> node shown offline
HISTORY_S = 60                      # seconds of signal kept for the live chart
IMPACT_G = 2.5                      # drawn on the chart (same value as the node firmware)
# ========================================================

COMMANDS = {"alarm", "ack", "beep", "arm", "disarm", "test", "ping"}
NODE_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
ALARM_STATES = {"POSSIBLE_FALL", "TEST"}


def utc_iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def num(d, key):
    v = d.get(key)
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) else None


# ======================= STORAGE =======================
class Store:
    """SQLite storage. One connection shared by threads, protected by a lock."""

    def __init__(self, path):
        self.lock = threading.Lock()
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS telemetry(
                received_utc TEXT, received_ts REAL, device_id TEXT, device_uptime_ms INTEGER,
                accel_mag_g REAL, accel_max_g REAL, gyro_max_dps REAL, state TEXT, payload TEXT);
            CREATE TABLE IF NOT EXISTS events(
                event_id TEXT PRIMARY KEY, received_utc TEXT, received_ts REAL, device_id TEXT,
                device_uptime_ms INTEGER, state TEXT, accel_peak_g REAL, post_impact_motion_g REAL,
                gyro_peak_dps REAL, orientation_change_deg REAL, algorithm_version TEXT,
                acknowledged_utc TEXT, label TEXT DEFAULT '', duplicates INTEGER DEFAULT 0, payload TEXT);
            CREATE TABLE IF NOT EXISTS candidates(
                event_id TEXT PRIMARY KEY, received_utc TEXT, received_ts REAL, device_id TEXT,
                device_uptime_ms INTEGER, state TEXT, accel_peak_g REAL, post_impact_motion_g REAL,
                gyro_peak_dps REAL, orientation_change_deg REAL, algorithm_version TEXT,
                duplicates INTEGER DEFAULT 0, payload TEXT);
            CREATE TABLE IF NOT EXISTS commands(
                cmd_id INTEGER PRIMARY KEY, device_id TEXT, cmd TEXT, sent_utc TEXT, sent_ts REAL,
                ack_utc TEXT, rtt_ms REAL, ok INTEGER, info TEXT);
        """)
        self.db.commit()

    def add_telemetry(self, ts, d, raw):
        with self.lock:
            self.db.execute(
                "INSERT INTO telemetry VALUES (?,?,?,?,?,?,?,?,?)",
                (utc_iso(ts), ts, d.get("device_id"), num(d, "device_uptime_ms"), num(d, "accel_mag_g"),
                 num(d, "accel_max_g"), num(d, "gyro_max_dps"), d.get("state"), raw))
            self.db.commit()

    def add_detection(self, table, ts, d, raw):
        """Returns True if new, False if a duplicate (QoS 1 can deliver twice)."""
        fields = (d.get("event_id"), utc_iso(ts), ts, d.get("device_id"), num(d, "device_uptime_ms"),
                  d.get("state"), num(d, "accel_peak_g"), num(d, "post_impact_motion_g"),
                  num(d, "gyro_peak_dps"), num(d, "orientation_change_deg"), d.get("algorithm_version"))
        with self.lock:
            if table == "events":
                cur = self.db.execute(
                    "INSERT OR IGNORE INTO events (event_id, received_utc, received_ts, device_id, device_uptime_ms,"
                    " state, accel_peak_g, post_impact_motion_g, gyro_peak_dps, orientation_change_deg,"
                    " algorithm_version, payload) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", fields + (raw,))
            else:
                cur = self.db.execute(
                    "INSERT OR IGNORE INTO candidates (event_id, received_utc, received_ts, device_id,"
                    " device_uptime_ms, state, accel_peak_g, post_impact_motion_g, gyro_peak_dps,"
                    " orientation_change_deg, algorithm_version, payload) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    fields + (raw,))
            new = cur.rowcount == 1
            if not new:
                self.db.execute(f"UPDATE {table} SET duplicates = duplicates + 1 WHERE event_id = ?",
                                (d.get("event_id"),))
            self.db.commit()
            return new

    def acknowledge_events(self, device_id, ts):
        with self.lock:
            self.db.execute("UPDATE events SET acknowledged_utc = ? WHERE device_id = ? AND acknowledged_utc IS NULL",
                            (utc_iso(ts), device_id))
            self.db.commit()

    def set_label(self, event_id, label):
        with self.lock:
            cur = self.db.execute("UPDATE events SET label = ? WHERE event_id = ?", (label, event_id))
            self.db.commit()
            return cur.rowcount == 1

    def next_cmd_id(self):
        with self.lock:
            row = self.db.execute("SELECT MAX(cmd_id) FROM commands").fetchone()
            return (row[0] or 0) + 1

    def add_command(self, cmd_id, device_id, cmd, ts):
        with self.lock:
            self.db.execute("INSERT INTO commands (cmd_id, device_id, cmd, sent_utc, sent_ts) VALUES (?,?,?,?,?)",
                            (cmd_id, device_id, cmd, utc_iso(ts), ts))
            self.db.commit()

    def ack_command(self, cmd_id, ts, ok, info):
        """Returns (round-trip ms, cmd) or (None, None) if unknown."""
        with self.lock:
            row = self.db.execute("SELECT sent_ts, cmd FROM commands WHERE cmd_id = ?", (cmd_id,)).fetchone()
            if row is None:
                return None, None
            rtt = (ts - row["sent_ts"]) * 1000.0
            self.db.execute("UPDATE commands SET ack_utc = ?, rtt_ms = ?, ok = ?, info = ? WHERE cmd_id = ?",
                            (utc_iso(ts), rtt, 1 if ok else 0, info, cmd_id))
            self.db.commit()
            return rtt, row["cmd"]

    def recent(self, table, limit):
        with self.lock:
            rows = self.db.execute(f"SELECT * FROM {table} ORDER BY received_ts DESC LIMIT ?", (limit,)).fetchall()
            return [{k: r[k] for k in r.keys() if k != "payload"} for r in rows]

    def unacknowledged(self):
        with self.lock:
            rows = self.db.execute(
                "SELECT event_id, device_id, state, received_ts, accel_peak_g FROM events"
                " WHERE acknowledged_utc IS NULL AND state = 'POSSIBLE_FALL' ORDER BY received_ts").fetchall()
            return [dict(r) for r in rows]

    def counts(self):
        with self.lock:
            q = lambda sql: self.db.execute(sql).fetchone()[0]
            return {
                "telemetry": q("SELECT COUNT(*) FROM telemetry"),
                "falls": q("SELECT COUNT(*) FROM events WHERE state = 'POSSIBLE_FALL'"),
                "tests": q("SELECT COUNT(*) FROM events WHERE state = 'TEST'"),
                "rejected": q("SELECT COUNT(*) FROM candidates"),
                "duplicates": q("SELECT COALESCE(SUM(duplicates),0) FROM events")
                              + q("SELECT COALESCE(SUM(duplicates),0) FROM candidates"),
                "labelled_fall": q("SELECT COUNT(*) FROM events WHERE label = 'fall'"),
                "labelled_not_fall": q("SELECT COUNT(*) FROM events WHERE label = 'not_fall'"),
            }

    def export_csv(self, table):
        with self.lock:
            cur = self.db.execute(f"SELECT * FROM {table} ORDER BY rowid")
            out = io.StringIO()
            w = csv.writer(out)
            w.writerow([c[0] for c in cur.description])
            w.writerows(cur.fetchall())
            return out.getvalue()


# ======================= LIVE STATE + MQTT =======================
class Monitor:
    def __init__(self, store):
        self.store = store
        self.lock = threading.Lock()
        self.nodes = {}
        for n in EXPECTED_NODES:
            self._node(n)
        self.broker_connected = False
        self.broker_note = "connecting..."
        self.messages = 0
        self.invalid = 0
        self.alarm_counter = 0       # increases on every NEW fall/test event -> the page plays a sound
        self.log = deque(maxlen=30)

        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=CLIENT_ID, clean_session=True)
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_message = self.on_message
        self.client.reconnect_delay_set(min_delay=1, max_delay=5)

    def _node(self, nid):
        if nid not in self.nodes:
            self.nodes[nid] = {
                "id": nid, "last_seen": None, "telemetry": {}, "status": {},
                "history": deque(), "last_cmd": None,
            }
        return self.nodes[nid]

    def note(self, text):
        line = f"{datetime.now().strftime('%H:%M:%S')}  {text}"
        print(line)
        with self.lock:
            self.log.appendleft(line)

    # ---- MQTT callbacks ----
    def start(self):
        self.client.connect_async(BROKER_HOST, BROKER_PORT, keepalive=KEEPALIVE_S)
        self.client.loop_start()

    def stop(self):
        self.client.disconnect()      # clean DISCONNECT: the relay frees our slot immediately
        self.client.loop_stop()

    def on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            self.broker_note = f"refused: {reason_code}"
            self.note(f"Broker refused connection: {reason_code}")
            return
        self.broker_connected = True
        self.broker_note = "connected"
        self.note(f"Connected to broker {BROKER_HOST}:{BROKER_PORT} as {CLIENT_ID}")
        client.subscribe([
            ("iot/fall/+/telemetry", 0),
            ("iot/fall/+/event", 1),
            ("iot/fall/+/candidate", 0),
            ("iot/fall/+/status", 0),
            ("iot/fall/+/cmd_ack", 0),
        ])

    def on_disconnect(self, client, userdata, flags, reason_code, properties):
        if self.broker_connected:
            self.note(f"Disconnected from broker ({reason_code}); retrying...")
        self.broker_connected = False
        self.broker_note = "disconnected, retrying"

    def on_message(self, client, userdata, msg):
        ts = time.time()
        parts = msg.topic.split("/")
        if len(parts) != 4 or parts[0] != "iot" or parts[1] != "fall" or not NODE_RE.match(parts[2]):
            return
        nid, kind = parts[2], parts[3]
        raw = msg.payload.decode("utf-8", errors="replace")
        try:
            d = json.loads(raw)
            if not isinstance(d, dict):
                raise ValueError("not an object")
        except ValueError:
            self.invalid += 1
            self.note(f"Invalid JSON on {msg.topic}: {raw[:80]}")
            return
        self.messages += 1
        d.setdefault("device_id", nid)

        if kind == "telemetry":
            self.store.add_telemetry(ts, d, raw)
            with self.lock:
                n = self._node(nid)
                n["last_seen"] = ts
                n["telemetry"] = d
                h = n["history"]
                h.append((ts, num(d, "accel_mag_g"), num(d, "accel_max_g")))
                while h and h[0][0] < ts - HISTORY_S:
                    h.popleft()

        elif kind == "status":
            with self.lock:
                self._node(nid)["status"] = d

        elif kind in ("event", "candidate"):
            if not isinstance(d.get("event_id"), str):
                self.invalid += 1
                self.note(f"{kind} without event_id from {nid}")
                return
            new = self.store.add_detection("events" if kind == "event" else "candidates", ts, d, raw)
            if not new:
                self.note(f"Duplicate {kind} {d['event_id']} ignored (QoS 1 re-delivery)")
            elif kind == "event":
                self.note(f"EVENT {d.get('state')} from {nid}: {d['event_id']} peak {d.get('accel_peak_g')} g")
                if d.get("state") in ALARM_STATES:
                    self.alarm_counter += 1
            else:
                self.note(f"Rejected impact on {nid}: {d['event_id']} peak {d.get('accel_peak_g')} g")

        elif kind == "cmd_ack":
            cmd_id = d.get("cmd_id")
            ok = bool(d.get("ok"))
            info = str(d.get("info", ""))
            rtt, _ = self.store.ack_command(cmd_id, ts, ok, info) if isinstance(cmd_id, int) else (None, None)
            cmd = str(d.get("cmd", ""))
            if cmd == "local_cancel":
                self.store.acknowledge_events(nid, ts)
            with self.lock:
                self._node(nid)["last_cmd"] = {"cmd": cmd, "status": "done" if ok else "failed",
                                               "info": info, "rtt_ms": rtt, "ts": ts}
            self.note(f"{nid} replied to {cmd}: {info}" + (f" ({rtt:.0f} ms)" if rtt is not None else ""))

    # ---- actions from the web page ----
    def send_command(self, nid, cmd):
        if not self.broker_connected:
            return False, "dashboard is not connected to the broker"
        ts = time.time()
        cmd_id = self.store.next_cmd_id()
        payload = json.dumps({"cmd": cmd, "cmd_id": cmd_id, "sent_utc": utc_iso(ts)})
        info = self.client.publish(f"iot/fall/{nid}/cmd", payload, qos=1)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            return False, f"publish failed ({info.rc})"
        self.store.add_command(cmd_id, nid, cmd, ts)
        if cmd == "ack":
            self.store.acknowledge_events(nid, ts)   # operator acknowledged, even if the node is offline
        with self.lock:
            self._node(nid)["last_cmd"] = {"cmd": cmd, "status": "sent", "info": "waiting for node...",
                                           "rtt_ms": None, "ts": ts}
        self.note(f"Command {cmd} sent to {nid} (id {cmd_id})")
        return True, "sent"

    def snapshot(self):
        now = time.time()
        unacked = self.store.unacknowledged()
        with self.lock:
            nodes = []
            for nid in sorted(self.nodes):
                n = self.nodes[nid]
                t = n["telemetry"]
                age = None if n["last_seen"] is None else now - n["last_seen"]
                online = age is not None and age < OFFLINE_AFTER_S
                alarm_events = [e for e in unacked if e["device_id"] == nid]
                nodes.append({
                    "id": nid,
                    "online": online,
                    "seen_ago_s": age,
                    "state": t.get("state") if online else None,
                    "armed": t.get("armed", True),
                    "accel_mag_g": num(t, "accel_mag_g"),
                    "accel_max_g": num(t, "accel_max_g"),
                    "gyro_max_dps": num(t, "gyro_max_dps"),
                    "uptime_ms": num(t, "device_uptime_ms"),
                    "firmware": n["status"].get("firmware"),
                    "algorithm": n["status"].get("algorithm_version"),
                    "alarm": bool(alarm_events) or (online and t.get("state") == "ALERT"),
                    "sounding": bool(online and t.get("alarm")),
                    "sounding_reason": t.get("alarm_reason") if online else None,
                    "alarm_event": alarm_events[-1] if alarm_events else None,
                    "last_cmd": n["last_cmd"],
                    "history": [[round(ts - now, 2), m, mx] for ts, m, mx in n["history"]],
                })
            log = list(self.log)
        return {
            "now_utc": utc_iso(now),
            "broker": {"host": BROKER_HOST, "port": BROKER_PORT, "connected": self.broker_connected,
                       "note": self.broker_note},
            "nodes": nodes,
            "events": self.store.recent("events", 30),
            "candidates": self.store.recent("candidates", 10),
            "counts": self.store.counts(),
            "messages": self.messages,
            "invalid": self.invalid,
            "alarm_counter": self.alarm_counter,
            "impact_g": IMPACT_G,
            "log": log,
        }


# ======================= WEB SERVER =======================
MONITOR = None


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):   # keep the console quiet
        pass

    def send(self, code, body, ctype="application/json; charset=utf-8", extra=None):
        data = body.encode("utf-8") if isinstance(body, str) else body
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        path = self.path.split("?")[0]
        if path == "/":
            self.send(200, PAGE, "text/html; charset=utf-8")
        elif path == "/api/state":
            self.send(200, json.dumps(MONITOR.snapshot()))
        elif path.startswith("/export/") and path.endswith(".csv"):
            table = path[len("/export/"):-4]
            if table not in ("telemetry", "events", "candidates", "commands"):
                return self.send(404, '{"error":"unknown table"}')
            name = f"{table}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
            self.send(200, MONITOR.store.export_csv(table), "text/csv; charset=utf-8",
                      {"Content-Disposition": f'attachment; filename="{name}"'})
        else:
            self.send(404, '{"error":"not found"}')

    def do_POST(self):
        try:
            length = min(int(self.headers.get("Content-Length", 0)), 4096)
            body = json.loads(self.rfile.read(length) or b"{}")
        except (ValueError, TypeError):
            return self.send(400, '{"error":"bad JSON"}')
        if self.path == "/api/cmd":
            nid, cmd = str(body.get("node", "")), str(body.get("cmd", ""))
            if not NODE_RE.match(nid) or cmd not in COMMANDS:
                return self.send(400, '{"error":"bad node or command"}')
            ok, info = MONITOR.send_command(nid, cmd)
            self.send(200 if ok else 503, json.dumps({"ok": ok, "info": info}))
        elif self.path == "/api/label":
            eid, label = str(body.get("event_id", "")), str(body.get("label", ""))
            if label not in ("fall", "not_fall", ""):
                return self.send(400, '{"error":"bad label"}')
            ok = MONITOR.store.set_label(eid, label)
            self.send(200 if ok else 404, json.dumps({"ok": ok}))
        else:
            self.send(404, '{"error":"not found"}')


PAGE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Fall Monitor dashboard</title>
<style>
  :root { --bg:#f4f5f7; --card:#fff; --ink:#1d2330; --muted:#6b7280; --line:#e3e6eb;
          --ok:#15803d; --okbg:#dcfce7; --warn:#b45309; --warnbg:#fef3c7; --bad:#b91c1c; --badbg:#fee2e2;
          --off:#6b7280; --offbg:#eceef1; --accent:#1d4ed8; }
  * { box-sizing:border-box; }
  body { margin:0; font-family:system-ui,-apple-system,"Segoe UI",Roboto,sans-serif; background:var(--bg); color:var(--ink); }
  header { display:flex; align-items:center; gap:12px; flex-wrap:wrap; padding:14px 22px; background:var(--card); border-bottom:1px solid var(--line); }
  header h1 { font-size:18px; margin:0 12px 0 0; font-weight:600; }
  .pill { display:inline-flex; align-items:center; gap:6px; padding:4px 10px; border-radius:999px; font-size:13px; font-weight:500; }
  .dot { width:9px; height:9px; border-radius:50%; background:currentColor; }
  .spacer { flex:1; }
  button { font:inherit; font-size:13px; padding:7px 12px; border-radius:7px; border:1px solid var(--line); background:#fff; color:var(--ink); cursor:pointer; }
  button:hover { border-color:#b9c0cb; }
  button.primary { background:var(--accent); border-color:var(--accent); color:#fff; }
  button.danger { background:var(--bad); border-color:var(--bad); color:#fff; }
  button:disabled { opacity:.45; cursor:not-allowed; }
  a { color:var(--accent); }
  main { padding:18px 22px 40px; max-width:1300px; margin:0 auto; }
  #banner { display:none; margin-bottom:16px; padding:14px 18px; border-radius:10px; background:var(--bad); color:#fff; align-items:center; gap:14px; flex-wrap:wrap; }
  #banner.show { display:flex; }
  #banner strong { font-size:17px; }
  #banner button { background:#fff; color:var(--bad); border-color:#fff; font-weight:600; }
  .grid { display:grid; grid-template-columns:repeat(auto-fit, minmax(330px, 1fr)); gap:16px; }
  .card { background:var(--card); border:1px solid var(--line); border-radius:12px; padding:16px 18px; }
  .card h2 { font-size:15px; margin:0 0 12px; font-weight:600; }
  .node.alarm { border:2px solid var(--bad); box-shadow:0 0 0 4px var(--badbg); }
  .node-top { display:flex; justify-content:space-between; align-items:center; margin-bottom:10px; }
  .node-name { font-size:17px; font-weight:600; }
  .conn { font-size:13px; color:var(--muted); }
  .state { display:inline-block; padding:6px 14px; border-radius:8px; font-weight:700; font-size:15px; letter-spacing:.3px; }
  .s-NORMAL { background:var(--okbg); color:var(--ok); }
  .s-CANDIDATE, .s-VERIFY { background:var(--warnbg); color:var(--warn); }
  .s-ALERT { background:var(--badbg); color:var(--bad); }
  .s-DISARMED, .s-OFFLINE, .s-UNKNOWN { background:var(--offbg); color:var(--off); }
  .metrics { display:grid; grid-template-columns:repeat(3,1fr); gap:8px; margin:14px 0; }
  .metric { background:var(--bg); border-radius:8px; padding:8px 10px; }
  .metric .v { font-size:20px; font-weight:600; font-variant-numeric:tabular-nums; }
  .metric .k { font-size:12px; color:var(--muted); }
  .actions { display:flex; flex-wrap:wrap; gap:6px; }
  .lastcmd { margin-top:10px; font-size:12.5px; color:var(--muted); min-height:18px; }
  .meta { font-size:12px; color:var(--muted); margin-top:6px; }
  .wide { grid-column:1 / -1; }
  canvas { width:100%; height:260px; display:block; }
  .legend { display:flex; gap:16px; font-size:13px; color:var(--muted); margin-top:6px; flex-wrap:wrap; }
  .legend span::before { content:""; display:inline-block; width:14px; height:3px; margin-right:6px; vertical-align:middle; background:var(--c); }
  table { width:100%; border-collapse:collapse; font-size:13px; }
  th, td { text-align:left; padding:7px 8px; border-bottom:1px solid var(--line); white-space:nowrap; }
  th { color:var(--muted); font-weight:500; font-size:12px; }
  td.num { font-variant-numeric:tabular-nums; }
  .tag { padding:2px 8px; border-radius:6px; font-size:12px; font-weight:600; }
  .tbl { overflow-x:auto; }
  .lbl button { padding:3px 8px; font-size:12px; }
  .lbl button.on-fall { background:var(--badbg); border-color:var(--bad); color:var(--bad); }
  .lbl button.on-not { background:var(--okbg); border-color:var(--ok); color:var(--ok); }
  .muted { color:var(--muted); }
  .stats { display:flex; gap:22px; flex-wrap:wrap; font-size:13px; }
  .stats b { font-size:18px; display:block; font-variant-numeric:tabular-nums; }
  #log { font-family:ui-monospace,Consolas,monospace; font-size:12px; color:var(--muted); max-height:180px; overflow:auto; white-space:pre; }
  .toast { position:fixed; bottom:18px; right:18px; background:var(--ink); color:#fff; padding:10px 14px; border-radius:8px; font-size:13px; opacity:0; transition:opacity .2s; pointer-events:none; }
  .toast.show { opacity:.95; }
</style>
</head>
<body>
<header>
  <h1>Fall Monitor</h1>
  <span id="broker" class="pill s-UNKNOWN"><span class="dot"></span><span id="brokerText">Broker: connecting...</span></span>
  <span class="spacer"></span>
  <button id="soundBtn">Sound alarm: off</button>
  <span class="muted" style="font-size:13px">Export CSV:
    <a href="/export/events.csv">events</a> ·
    <a href="/export/candidates.csv">rejected</a> ·
    <a href="/export/telemetry.csv">telemetry</a> ·
    <a href="/export/commands.csv">commands</a></span>
</header>
<main>
  <div id="banner"><strong id="bannerText">POSSIBLE FALL</strong><span id="bannerSub"></span><span class="spacer"></span><button id="bannerAck">Stop alarm</button></div>

  <div class="grid" id="nodes"></div>

  <div class="grid" style="margin-top:16px">
    <div class="card wide">
      <h2>Acceleration magnitude, last 60 s</h2>
      <canvas id="chart"></canvas>
      <div class="legend" id="legend"></div>
    </div>

    <div class="card wide">
      <h2>Fall events <span class="muted" style="font-weight:400;font-size:13px">(label each trial for the confusion matrix)</span></h2>
      <div class="tbl"><table>
        <thead><tr><th>Received</th><th>Node</th><th>Event ID</th><th>Type</th><th>Peak g</th><th>Motion g</th><th>Rotation °</th><th>Gyro °/s</th><th>Acknowledged</th><th>Ground truth</th></tr></thead>
        <tbody id="events"><tr><td colspan="10" class="muted">No events yet.</td></tr></tbody>
      </table></div>
    </div>

    <div class="card">
      <h2>Rejected impacts</h2>
      <div class="tbl"><table>
        <thead><tr><th>Received</th><th>Node</th><th>Peak g</th><th>Motion g</th><th>Rotation °</th></tr></thead>
        <tbody id="cands"><tr><td colspan="5" class="muted">None yet.</td></tr></tbody>
      </table></div>
    </div>

    <div class="card">
      <h2>Session</h2>
      <div class="stats" id="stats"></div>
      <h2 style="margin-top:16px">Activity</h2>
      <div id="log"></div>
    </div>
  </div>
</main>
<div class="toast" id="toast"></div>

<script>
const COLORS = ["#1d4ed8", "#ea580c", "#7c3aed", "#0d9488"];
let state = null, lastAlarmCounter = null, soundOn = false, audioCtx = null, lastEventsKey = "", lastCandKey = "";
const cards = {};

const $ = id => document.getElementById(id);
const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const fmt = (v, d) => (typeof v === "number" ? v.toFixed(d) : "–");
const timeOf = ts => ts ? new Date(ts * 1000).toLocaleTimeString() : "–";

function toast(msg) { const t = $("toast"); t.textContent = msg; t.classList.add("show"); clearTimeout(t._h); t._h = setTimeout(() => t.classList.remove("show"), 2200); }

async function post(url, body) {
  try {
    const r = await fetch(url, {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify(body)});
    const j = await r.json().catch(() => ({}));
    if (!r.ok) toast("Failed: " + (j.info || j.error || r.status));
    return r.ok;
  } catch (e) { toast("Dashboard server not reachable"); return false; }
}
function command(node, cmd) { post("/api/cmd", {node, cmd}).then(ok => ok && toast(cmd + " sent to " + node)); }
function label(eventId, value) { post("/api/label", {event_id:eventId, label:value}).then(() => { lastEventsKey = ""; refresh(); }); }

// ---------- sound (browsers only allow it after a click) ----------
$("soundBtn").onclick = () => {
  soundOn = !soundOn;
  if (soundOn && !audioCtx) audioCtx = new (window.AudioContext || window.webkitAudioContext)();
  $("soundBtn").textContent = "Sound alarm: " + (soundOn ? "on" : "off");
  if (soundOn) beep(2, 880);
};
function beep(times, freq) {
  if (!soundOn || !audioCtx) return;
  for (let i = 0; i < times; i++) {
    const o = audioCtx.createOscillator(), g = audioCtx.createGain(), t0 = audioCtx.currentTime + i * 0.35;
    o.type = "square"; o.frequency.value = freq; g.gain.setValueAtTime(0.0001, t0);
    g.gain.exponentialRampToValueAtTime(0.25, t0 + 0.02); g.gain.exponentialRampToValueAtTime(0.0001, t0 + 0.25);
    o.connect(g).connect(audioCtx.destination); o.start(t0); o.stop(t0 + 0.27);
  }
}

// ---------- node cards (built once, then updated) ----------
function buildCard(id) {
  const el = document.createElement("div");
  el.className = "card node";
  el.innerHTML = `
    <div class="node-top"><span class="node-name"></span><span class="conn"></span></div>
    <span class="state"></span>
    <div class="metrics">
      <div class="metric"><div class="v" data-f="acc">–</div><div class="k">accel now (g)</div></div>
      <div class="metric"><div class="v" data-f="max">–</div><div class="k">peak last 0.5 s (g)</div></div>
      <div class="metric"><div class="v" data-f="gyro">–</div><div class="k">rotation (°/s)</div></div>
    </div>
    <div class="actions">
      <button data-c="alarm" class="primary">Sound alarm</button>
      <button data-c="ack" class="danger">Stop alarm</button>
    </div>
    <div class="lastcmd"></div>
    <div class="meta"></div>`;
  el.querySelector(".node-name").textContent = id;
  el.querySelectorAll("button[data-c]").forEach(b => b.onclick = () => command(id, b.dataset.c));
  $("nodes").appendChild(el);
  cards[id] = el;
  return el;
}

function renderNodes(nodes) {
  nodes.forEach((n, i) => {
    const el = cards[n.id] || buildCard(n.id);
    el.classList.toggle("alarm", n.alarm || n.sounding);
    const conn = el.querySelector(".conn");
    if (n.online) conn.innerHTML = `<span style="color:var(--ok)">● online</span> · seen ${n.seen_ago_s.toFixed(1)} s ago`;
    else if (n.seen_ago_s === null) conn.innerHTML = `<span style="color:var(--off)">● never seen</span>`;
    else conn.innerHTML = `<span style="color:var(--bad)">● offline</span> · last seen ${Math.round(n.seen_ago_s)} s ago`;
    const st = n.online ? (n.state || "UNKNOWN") : "OFFLINE";
    const chip = el.querySelector(".state");
    if (n.sounding) {
      chip.className = "state s-ALERT";
      chip.textContent = n.sounding_reason === "fall" ? "ALARM SOUNDING – POSSIBLE FALL" : "ALARM SOUNDING";
    } else {
      chip.className = "state s-" + st;
      chip.textContent = st === "ALERT" ? "ALERT – POSSIBLE FALL" : st;
    }
    el.querySelector('[data-f="acc"]').textContent = n.online ? fmt(n.accel_mag_g, 2) : "–";
    el.querySelector('[data-f="max"]').textContent = n.online ? fmt(n.accel_max_g, 2) : "–";
    el.querySelector('[data-f="gyro"]').textContent = n.online ? fmt(n.gyro_max_dps, 0) : "–";
    el.querySelector('[data-c="alarm"]').disabled = !n.online || n.sounding;
    el.querySelector('[data-c="ack"]').disabled = !(n.alarm || n.sounding);
    el.querySelectorAll("button[data-c]").forEach(b => { if (!state.broker.connected) b.disabled = true; });
    const lc = n.last_cmd;
    el.querySelector(".lastcmd").textContent = lc
      ? `Last command: ${lc.cmd} → ${lc.status}${lc.rtt_ms != null ? " in " + Math.round(lc.rtt_ms) + " ms" : ""} · ${lc.info}`
      : "";
    const up = n.uptime_ms != null ? Math.round(n.uptime_ms / 1000) + " s" : "–";
    el.querySelector(".meta").textContent = `uptime ${up} · firmware ${n.firmware || "–"} · algorithm ${n.algorithm || "–"}`;
    el.style.setProperty("--c", COLORS[i % COLORS.length]);
    el.querySelector(".node-name").style.color = COLORS[i % COLORS.length];
  });
}

function renderBanner(nodes) {
  const alarming = nodes.filter(n => n.alarm);
  $("banner").classList.toggle("show", alarming.length > 0);
  if (!alarming.length) return;
  const n = alarming[0], e = n.alarm_event;
  $("bannerText").textContent = "POSSIBLE FALL – " + alarming.map(a => a.id).join(", ");
  $("bannerSub").textContent = e ? `${e.event_id} at ${timeOf(e.received_ts)}, peak ${fmt(e.accel_peak_g, 2)} g` : "node reports ALERT";
  $("bannerAck").onclick = () => alarming.forEach(a => command(a.id, "ack"));
  $("bannerAck").textContent = "Stop alarm";
}

function renderEvents(events) {
  const key = JSON.stringify(events.map(e => [e.event_id, e.label, e.acknowledged_utc, e.duplicates]));
  if (key === lastEventsKey) return;
  lastEventsKey = key;
  if (!events.length) { $("events").innerHTML = '<tr><td colspan="10" class="muted">No events yet.</td></tr>'; return; }
  $("events").innerHTML = events.map(e => {
    const tag = e.state === "POSSIBLE_FALL" ? '<span class="tag s-ALERT">POSSIBLE FALL</span>' : `<span class="tag s-UNKNOWN">${esc(e.state)}</span>`;
    const ack = e.acknowledged_utc ? new Date(e.acknowledged_utc).toLocaleTimeString() : (e.state === "POSSIBLE_FALL" ? '<span style="color:var(--bad)">not yet</span>' : "–");
    const id = esc(e.event_id);
    return `<tr><td>${timeOf(e.received_ts)}</td><td>${esc(e.device_id)}</td><td>${id}${e.duplicates ? ` <span class="muted">(+${e.duplicates} dup)</span>` : ""}</td>
      <td>${tag}</td><td class="num">${fmt(e.accel_peak_g, 2)}</td><td class="num">${fmt(e.post_impact_motion_g, 3)}</td>
      <td class="num">${fmt(e.orientation_change_deg, 0)}</td><td class="num">${fmt(e.gyro_peak_dps, 0)}</td><td>${ack}</td>
      <td class="lbl"><button class="${e.label === "fall" ? "on-fall" : ""}" data-e="${id}" data-l="fall">Real fall</button>
          <button class="${e.label === "not_fall" ? "on-not" : ""}" data-e="${id}" data-l="not_fall">Not a fall</button></td></tr>`;
  }).join("");
  $("events").querySelectorAll("button[data-e]").forEach(b => b.onclick = () => {
    const ev = events.find(x => x.event_id === b.dataset.e);
    label(b.dataset.e, ev && ev.label === b.dataset.l ? "" : b.dataset.l);
  });
}

function renderCandidates(c) {
  const key = c.map(x => x.event_id).join();
  if (key === lastCandKey) return;
  lastCandKey = key;
  $("cands").innerHTML = c.length ? c.map(x => `<tr><td>${timeOf(x.received_ts)}</td><td>${esc(x.device_id)}</td>
    <td class="num">${fmt(x.accel_peak_g, 2)}</td><td class="num">${fmt(x.post_impact_motion_g, 3)}</td>
    <td class="num">${fmt(x.orientation_change_deg, 0)}</td></tr>`).join("")
    : '<tr><td colspan="5" class="muted">None yet.</td></tr>';
}

function renderStats(s) {
  const c = s.counts;
  $("stats").innerHTML = [
    ["messages", s.messages], ["possible falls", c.falls], ["rejected impacts", c.rejected], ["test events", c.tests],
    ["labelled fall / not", c.labelled_fall + " / " + c.labelled_not_fall], ["duplicates dropped", c.duplicates], ["invalid JSON", s.invalid],
  ].map(([k, v]) => `<div><b>${esc(v)}</b>${esc(k)}</div>`).join("");
  $("log").textContent = s.log.join("\n");
}

// ---------- chart (plain canvas: no internet needed) ----------
function drawChart(nodes, impactG) {
  const cv = $("chart"), dpr = window.devicePixelRatio || 1, W = cv.clientWidth, H = cv.clientHeight;
  if (cv.width !== W * dpr || cv.height !== H * dpr) { cv.width = W * dpr; cv.height = H * dpr; }
  const ctx = cv.getContext("2d");
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, W, H);
  const L = 40, R = 10, T = 10, B = 24, pw = W - L - R, ph = H - T - B;
  let ymax = 4;
  nodes.forEach(n => n.history.forEach(p => { if (p[2] != null) ymax = Math.max(ymax, Math.ceil(p[2])); }));
  const x = t => L + (t + 60) / 60 * pw, y = v => T + ph - v / ymax * ph;
  ctx.font = "11px system-ui, sans-serif"; ctx.fillStyle = "#6b7280"; ctx.strokeStyle = "#e3e6eb"; ctx.lineWidth = 1;
  for (let g = 0; g <= ymax; g++) { ctx.beginPath(); ctx.moveTo(L, y(g)); ctx.lineTo(W - R, y(g)); ctx.stroke(); ctx.fillText(g + " g", 6, y(g) + 4); }
  for (let s = -60; s <= 0; s += 10) ctx.fillText(s === 0 ? "now" : s + " s", x(s) - 10, H - 6);
  ctx.setLineDash([6, 4]); ctx.strokeStyle = "#b91c1c"; ctx.beginPath(); ctx.moveTo(L, y(impactG)); ctx.lineTo(W - R, y(impactG)); ctx.stroke(); ctx.setLineDash([]);
  ctx.fillStyle = "#b91c1c"; ctx.fillText("impact threshold " + impactG + " g", L + 6, y(impactG) - 5);
  nodes.forEach((n, i) => {
    ctx.strokeStyle = COLORS[i % COLORS.length]; ctx.lineWidth = 2; ctx.beginPath();
    let started = false;
    n.history.forEach(p => { const v = p[2] ?? p[1]; if (v == null) return; const px = x(p[0]), py = y(v); if (!started) { ctx.moveTo(px, py); started = true; } else ctx.lineTo(px, py); });
    ctx.stroke();
  });
  $("legend").innerHTML = nodes.map((n, i) => `<span style="--c:${COLORS[i % COLORS.length]}">${esc(n.id)} (peak per 0.5 s)</span>`).join("");
}

// ---------- main loop ----------
async function refresh() {
  let s;
  try { const r = await fetch("/api/state"); s = await r.json(); }
  catch (e) { $("brokerText").textContent = "Dashboard server stopped"; $("broker").className = "pill s-ALERT"; return; }
  state = s;
  $("broker").className = "pill " + (s.broker.connected ? "s-NORMAL" : "s-ALERT");
  $("brokerText").textContent = `Broker ${s.broker.host}:${s.broker.port} – ${s.broker.note}`;
  renderNodes(s.nodes);
  renderBanner(s.nodes);
  renderEvents(s.events);
  renderCandidates(s.candidates);
  renderStats(s);
  drawChart(s.nodes, s.impact_g);
  if (lastAlarmCounter !== null && s.alarm_counter > lastAlarmCounter) beep(4, 988);
  lastAlarmCounter = s.alarm_counter;
}
refresh();
setInterval(refresh, 500);
window.addEventListener("resize", () => state && drawChart(state.nodes, state.impact_g));
</script>
</body>
</html>
"""


def main():
    global MONITOR
    store = Store(DB_PATH)
    MONITOR = Monitor(store)
    MONITOR.start()
    server = ThreadingHTTPServer(("127.0.0.1", WEB_PORT), Handler)
    url = f"http://localhost:{WEB_PORT}"
    print(f"Fall Monitor dashboard on {url}  (broker {BROKER_HOST}:{BROKER_PORT}, data in {DB_PATH})")
    print("Stop with Ctrl+C.")
    if not os.environ.get("NO_BROWSER"):
        threading.Timer(1.0, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        print("\nStopping: disconnecting from the broker...")
        MONITOR.stop()
        server.server_close()


if __name__ == "__main__":
    main()