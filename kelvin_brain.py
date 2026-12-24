"""
PULSE brain - AI assistant + Gmail alert engine for the 6-channel thermocouple logger.

  pip install -r requirements.txt
  set GEMINI_API_KEY=your_key        (or OPENROUTER_API_KEY)
  python kelvin_brain.py             (or: python kelvin_brain.py COM9)
"""
from collections import deque
from email.message import EmailMessage
import html as html_lib
import json
import math
import os
import re
import smtplib
import sqlite3
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request

DB_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "kelvin.db")
MODEL = "nvidia/nemotron-3.5-lightning:free"
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-3.5-flash-lite")
GROQ_LLM_MODEL = os.environ.get("GROQ_LLM_MODEL", "llama-3.1-8b-instant")
TRANSCRIPTION_MODEL = "whisper-large-v3-turbo"
SPEECH_MODEL = "edge-tts"
FAST_CHANGE_C_PER_MIN = 10.0      # flag a channel changing faster than this
PUBLIC_URL = os.environ.get("PULSE_PUBLIC_URL", "https://kelvin-sakib.onrender.com").rstrip("/")

SYSTEM = """You are Pulse, the witty, helpful AI assistant of an ESP32 6-channel thermocouple logger (T1..T6, deg C) with OLED eyes, Red/Green LEDs, speaker siren, and Gmail mobile alerts.
Live readings (and any custom channel names) are shown below. For peaks, history, averages, comparisons, faults or abnormalities, call a tool first.
You have full hardware and notification control: LEDs, party light show, speaker emergency siren (on-off-on-off), speaker volume (0..100%), mute/unmute, alarm limit, OLED screen/banner/mood, thermocouple type, channel naming, Wi-Fi credentials, and Gmail mobile alert emails.
If the user spells out a Wi-Fi name or password letter-by-letter, assemble it cleanly without spaces before calling set_wifi.
When setting or emailing alerts, always mention the custom channel name if set (e.g., Oven Top (T1)).
Never guess a temperature. If data is old or missing, say the logger may be offline.
You may also answer general science, engineering, or presentation questions from your own knowledge.
Keep answers short and clear."""

CH_COLORS = ["#2563EB", "#EF4444", "#10B981", "#F59E0B", "#8B5CF6", "#0891B2"]

lock = threading.Lock()
TURSO_URL = os.environ.get("TURSO_DATABASE_URL")      # set in the cloud; empty = local file
BUCKET_S = 10                                        # one saved row per channel every 10 s
SCHEMA = [
    "CREATE TABLE IF NOT EXISTS samples(ts REAL, ch INTEGER, avg REAL, lo REAL, hi REAL)",
    "CREATE INDEX IF NOT EXISTS i_samples ON samples(ts)",
    "CREATE TABLE IF NOT EXISTS events(ts REAL, text TEXT)",
    "CREATE TABLE IF NOT EXISTS notes(id INTEGER PRIMARY KEY, ts REAL, text TEXT)",
    "CREATE TABLE IF NOT EXISTS chat(ts REAL, role TEXT, content TEXT)",
    "CREATE TABLE IF NOT EXISTS settings(name TEXT PRIMARY KEY, value TEXT)",
]


def connect():
    if TURSO_URL:
        import libsql
        con = libsql.connect(database=TURSO_URL, auth_token=os.environ["TURSO_AUTH_TOKEN"])
    else:
        con = sqlite3.connect(DB_FILE, check_same_thread=False)
    for statement in SCHEMA:
        con.execute(statement)
    con.commit()
    return con


db = connect()

latest = {"ts": 0.0, "temps": [None] * 6, "alarm": None, "faults": [None] * 6}
bucket = {"sec": None, "vals": [[] for _ in range(6)]}
_live_ring = deque(maxlen=1800)                       # ~15m high-res ring buffer for instant UI/mobile sync
_events_ring = deque(maxlen=8)                        # latest events in RAM for instant zero-DB alert emails
_hist = [deque(maxlen=120) for _ in range(6)]        # ~60s rolling samples for rapid spike detection
_active_seen = set()                                  # channels seen with valid probes since boot
_connected_announced = set()                          # channels whose connect voice/email has already fired
_none_since = {}                                      # idx -> first ts seen None while previously connected
_pending_connect = {}                                 # idx -> first ts seen connected (debounced batch)
_pending_disconnect = {}                              # idx -> first ts seen disconnected (debounced batch)
_last_conn_voice_at = {}                              # idx -> last ts connect/disconnect state changed
_hot_voice_at = {}                                    # idx -> last ts over-limit voice warning fired
_last_conn_email_at = 0.0                             # rate-limit connect/disconnect emails
_hot_voice = set()                                    # over-limit voice alert hysteresis
_hot_email = set()                                    # channels currently above alarm limit (awaiting recovery email)
_hot_email_count = {}                                 # idx -> HIGH_TEMP emails sent in current overheat episode
_email_sent_at = {}                                   # (kind, idx) -> last sent ts
_email_sent_sev = {}                                  # (kind, idx) -> last severity sent for instant escalation
_email_hour_log = deque(maxlen=100)                   # global hourly spam guard
_email_hourly_warned = False
_webhook_cooldown_until = {}                          # webhook_url -> skip until ts after daily quota error
_cached_models = {}
_clients = {}
email_notify_callback = None                          # optional callable(msg) set by kelvin_cloud.py


def _get_client(key_name, base_url):
    api_key = os.environ.get(key_name)
    if not api_key:
        return None
    cached = _clients.get(key_name)
    if cached and cached[0] == api_key:
        return cached[1]
    from openai import OpenAI
    c = OpenAI(api_key=api_key, base_url=base_url)
    _clients[key_name] = (api_key, c)
    return c


def run(sql, args=()):
    global db
    with lock:
        for attempt in (1, 2):
            try:
                cur = db.execute(sql, tuple(args))
                if sql.lstrip().upper().startswith("SELECT"):
                    return cur.fetchall()
                db.commit()
                return []
            except Exception:
                if attempt == 2 or not TURSO_URL:
                    raise
                db = connect()                      # cloud connection went stale


def _setting(name, default=None):
    rows = run("SELECT value FROM settings WHERE name=?", (name,))
    return rows[0][0] if rows else default


_notes_cache = [{"id": i, "text": x} for i, x in run("SELECT id, text FROM notes")]
_chat_cache = list(run("SELECT role, content FROM chat ORDER BY ts DESC, rowid DESC LIMIT 10")[::-1])
_ch_rows = run("SELECT value FROM settings WHERE name='ch_names'")
_channel_names = json.loads(_ch_rows[0][0]) if _ch_rows else {}

_email_cfg = {
    "to": (_setting("email_to") or os.environ.get("ALERT_EMAIL") or "").strip(),
    "on": _setting("email_on", "1") in ("1", "true", "True", "yes"),
    "cooldown": max(15, min(3600, int(float(_setting("email_cooldown", os.environ.get("ALERT_COOLDOWN_S", "120")) or 120)))),
}
_alarm_armed = _setting("alarm_armed", "0") in ("1", "true", "True", "yes")
_monitored_mask = int(_setting("monitored_mask", "63") or 63)   # bitmask T1..T6 (63 = all 6)


def _ch_label(idx):
    key = f"T{idx + 1}"
    name = (_channel_names.get(key) or "").strip()
    if not name or name.upper() == key:
        return key
    return f"{name} ({key})"


def _voice_label(idx):
    key = f"T{idx + 1}"
    name = (_channel_names.get(key) or "").strip()
    if not name or name.upper() == key:
        return key
    return name


def clock(ts):
    return time.strftime("%d %b %H:%M:%S", time.localtime(ts))


def _channel_rate(idx):
    pts = _hist[idx]
    if len(pts) < 4:
        return None
    dt = pts[-1][0] - pts[0][0]
    if dt < 4.5:
        return None
    # Compare recent 1.5s mean vs earliest 1.5s mean to catch thermal spikes within ~5s
    t_end = pts[-1][0]
    t_start = pts[0][0]
    early = [v for ts, v in pts if ts <= t_start + 1.5]
    late = [v for ts, v in pts if ts >= t_end - 1.5]
    if not early or not late:
        return None
    mid_dt = (t_end - 0.75) - (t_start + 0.75)
    if mid_dt < 2.5:
        return None
    delta = (sum(late) / len(late)) - (sum(early) / len(early))
    if abs(delta) < 2.5:
        return None
    return delta * 60.0 / mid_dt


def reset_session_alerts(keep_connected=False):
    if not keep_connected:
        _active_seen.clear()
        _connected_announced.clear()
        _last_conn_voice_at.clear()
        _hot_voice_at.clear()
    _none_since.clear()
    _pending_connect.clear()
    _pending_disconnect.clear()
    _hot_voice.clear()
    _hot_email.clear()
    _hot_email_count.clear()
    _email_sent_sev.clear()
    latest["faults"] = [None] * 6
    for h in _hist:
        h.clear()


def on_device_reconnect():
    """Keep connect state across brief Wi-Fi/WS reconnects so probes don't re-announce endlessly."""
    reset_session_alerts(keep_connected=True)


def set_alarm_armed(armed):
    global _alarm_armed
    _alarm_armed = armed in (True, "true", "True", "1", 1, "on")
    run("INSERT OR REPLACE INTO settings VALUES('alarm_armed',?)", ("1" if _alarm_armed else "0",))
    if not _alarm_armed:
        _hot_voice.clear()
        _hot_voice_at.clear()
        _hot_email.clear()
        _hot_email_count.clear()
        for i in range(6):
            _email_sent_at.pop(("high", i), None)
            _email_sent_sev.pop(("high", i), None)
        if send_command:
            try:
                send_command("set_buzzer 1")
            except Exception:
                pass
    else:
        if send_command:
            try:
                send_command("set_buzzer 0")
            except Exception:
                pass
    return f"alarm alerts {'ARMED' if _alarm_armed else 'DISARMED'}"


def set_monitored_channels(channels="all"):
    """Restrict connect/disconnect/alarm alerts to specific channels like 'T1' or 'T1,T6' or 'all'."""
    global _monitored_mask
    txt = str(channels).strip().lower()
    if txt in ("all", "*", "123456", "reset"):
        mask = 63
    else:
        nums = [int(d) for d in re.findall(r"[1-6]", txt)]
        if not nums:
            return "failed: specify channels like 'T1', 'T1, T6', or 'all'"
        mask = 0
        for n in nums:
            mask |= (1 << (n - 1))
    _monitored_mask = mask
    run("INSERT OR REPLACE INTO settings VALUES('monitored_mask',?)", (str(mask),))
    for i in range(6):
        if not (mask & (1 << i)):
            _connected_announced.discard(i)
            _pending_connect.pop(i, None)
            _pending_disconnect.pop(i, None)
            _none_since.pop(i, None)
            _hot_voice.discard(i)
            _hot_email.discard(i)
    active_list = [f"T{i + 1}" for i in range(6) if mask & (1 << i)]
    return f"monitoring {', '.join(active_list)}"


def _not_flapping(idxs, now, gap=60.0):
    """Drop channels that changed state less than `gap` seconds ago."""
    ok = [i for i in idxs if now - _last_conn_voice_at.get(i, 0.0) >= gap]
    for i in idxs:
        _last_conn_voice_at[i] = now
    return ok


def parse_and_detect(line, now=None):
    """Fast in-memory parse + abnormality detection (safe on event loop; no DB writes)."""
    now = now or time.time()
    s = line.strip()
    if s.startswith("#"):
        ev_text = s[1:].strip()
        _events_ring.appendleft(f"{clock(now)}  {ev_text}")
        m = re.match(r"T(\d)\s+(connected|no probe|FAULT|BOARD ERROR|OK)", ev_text, re.I)
        if m:
            idx = int(m[1]) - 1
            low = m[2].lower()
            if low in ("connected", "ok"):
                latest["faults"][idx] = None
                _none_since.pop(idx, None)
                _pending_disconnect.pop(idx, None)
                if idx not in _connected_announced:
                    _pending_connect.setdefault(idx, now)
            elif low == "no probe":
                latest["faults"][idx] = "no probe"
                _pending_connect.pop(idx, None)
                if idx in _connected_announced:
                    _pending_disconnect.setdefault(idx, now)
            else:
                latest["faults"][idx] = m[2].upper()
        # Let the debounced temp loop emit clean batched connect/disconnect voice & emails
        return ("event", ev_text), None, []

    m = re.search(r"alarm ([\d.]+) C", s)
    if m:
        new_alarm = float(m.group(1))
        if latest["alarm"] != new_alarm:
            latest["alarm"] = new_alarm
            _hot_voice.clear()
            _hot_voice_at.clear()
            _hot_email.clear()
            _hot_email_count.clear()
            for i in range(6):
                _email_sent_at.pop(("high", i), None)
                _email_sent_sev.pop(("high", i), None)
        return ("alarm", latest["alarm"]), None, []

    parts = s.split(",")
    if len(parts) != 6:
        return None, None, []
    try:
        temps = [float(p) for p in parts]
    except ValueError:
        return None, None, []
    temps = [None if math.isnan(t) else t for t in temps]
    latest.update(ts=now, temps=temps)
    _live_ring.append((round(now, 3), [None if x is None else round(x, 3) for x in temps]))

    limit = latest["alarm"]
    new_connected = []
    new_disconnected = []
    new_hot_voice = []
    incidents = []
    for i, t in enumerate(temps):
        monitored = bool(_monitored_mask & (1 << i))
        if not monitored:
            _hot_voice.discard(i)
            _hot_email.discard(i)
            _hot_email_count.pop(i, None)
            _pending_connect.pop(i, None)
            _pending_disconnect.pop(i, None)
            _connected_announced.discard(i)
            _none_since.pop(i, None)
            _hist[i].clear()
            continue
        if t is None:
            _hot_voice.discard(i)
            _hot_email.discard(i)
            _hot_email_count.pop(i, None)
            _hist[i].clear()
            _pending_connect.pop(i, None)
            if i in _connected_announced:
                since = _none_since.setdefault(i, now)
                if now - since >= 2.5:
                    _connected_announced.discard(i)
                    _none_since.pop(i, None)
                    _pending_disconnect.pop(i, None)
                    new_disconnected.append(i)
            continue
        _none_since.pop(i, None)
        _pending_disconnect.pop(i, None)
        _active_seen.add(i)
        latest["faults"][i] = None
        _hist[i].append((now, t))
        lbl = _ch_label(i)
        rate = _channel_rate(i)

        if i not in _connected_announced:
            first_seen = _pending_connect.setdefault(i, now)
            # Reject floating-input noise: require 4.0s (>= 6 samples) and smooth readings (no >4C step jumps)
            recent_vals = [v for _, v in list(_hist[i])[-6:]]
            smooth = len(recent_vals) >= 6 and all(abs(b - a) < 4.0 for a, b in zip(recent_vals, recent_vals[1:]))
            if now - first_seen >= 4.0 and smooth:
                _connected_announced.add(i)
                _pending_connect.pop(i, None)
                new_connected.append(i)

        if _alarm_armed and limit is not None:
            if t > limit:
                if i not in _hot_voice:
                    _hot_voice.add(i)
                    if now - _hot_voice_at.get(i, 0.0) >= 60.0:
                        _hot_voice_at[i] = now
                        new_hot_voice.append(f"{lbl} is at {t:.0f} degrees")
                if i not in _hot_email:
                    _hot_email.add(i)
                    _hot_email_count[i] = 0
                    _email_sent_sev.pop(("high", i), None)
                    if now - _email_sent_at.get(("high", i), 0.0) >= 5.0:
                        _email_sent_at.pop(("high", i), None)
                sev = "CRITICAL" if t >= limit + 15.0 else "WARNING"
                incidents.append({
                    "key": ("high", i),
                    "kind": "HIGH_TEMP",
                    "severity": sev,
                    "idx": i,
                    "label": lbl,
                    "value": t,
                    "rate": rate,
                    "title": f"{lbl} reached {t:.1f}°C (limit {limit:.1f}°C)",
                    "detail": f"Exceeded alarm threshold by +{t - limit:.1f}°C.",
                })
            elif t < limit - 1.0:
                if t < limit - 2.0:
                    _hot_voice.discard(i)
                if i in _hot_email:
                    _hot_email.discard(i)
                    _hot_email_count.pop(i, None)
                    _email_sent_sev.pop(("high", i), None)
                    incidents.append({
                        "key": ("recover", i),
                        "kind": "RECOVERY",
                        "severity": "RECOVERY",
                        "idx": i,
                        "label": lbl,
                        "value": t,
                        "rate": rate,
                        "title": f"{lbl} cooled back to safe range ({t:.1f}°C)",
                        "detail": f"Temperature dropped safely below the {limit:.1f}°C limit.",
                    })

        if _alarm_armed and rate is not None and (rate >= FAST_CHANGE_C_PER_MIN or rate <= -25.0):
            direction = "Thermal runaway spike" if rate > 0 else "Sudden thermal drop"
            sev = "CRITICAL" if rate >= 15.0 else "WARNING"
            incidents.append({
                "key": ("spike", i),
                "kind": "RAPID_SPIKE",
                "severity": sev,
                "idx": i,
                "label": lbl,
                "value": t,
                "rate": rate,
                "title": f"{direction} on {lbl}: {rate:+.1f}°C/min (now {t:.1f}°C)",
                "detail": f"Rapid temperature change detected ({rate:+.1f}°C/min).",
            })

    new_connected = _not_flapping(new_connected, now)
    new_disconnected = _not_flapping(new_disconnected, now)

    voice_parts = []
    if new_connected:
        v_names = [_voice_label(i) for i in new_connected]
        verb = "is" if len(v_names) == 1 else "are"
        voice_parts.append(f"{', '.join(v_names)} {verb} connected.")
        if len(new_connected) == 1:
            idx0 = new_connected[0]
            lbl0 = _ch_label(idx0)
            t0 = temps[idx0]
            incidents.append({
                "key": ("connect", idx0),
                "kind": "CONNECTED",
                "severity": "CONNECTED",
                "idx": idx0,
                "label": lbl0,
                "value": t0,
                "rate": None,
                "title": f"{lbl0} connected ({t0:.1f}°C)",
                "detail": "Thermocouple probe detected and streaming live telemetry.",
            })
        else:
            joined = ", ".join(f"{_ch_label(i)} ({temps[i]:.1f}°C)" for i in new_connected)
            incidents.append({
                "key": ("connect", -1),
                "kind": "CONNECTED",
                "severity": "CONNECTED",
                "idx": new_connected[0],
                "label": f"{len(new_connected)} probes",
                "value": temps[new_connected[0]],
                "rate": None,
                "title": f"{len(new_connected)} probes connected",
                "detail": f"Connected channels: {joined}",
            })

    if new_disconnected:
        v_names = [_voice_label(i) for i in new_disconnected]
        verb = "was" if len(v_names) == 1 else "were"
        voice_parts.append(f"{', '.join(v_names)} {verb} disconnected.")
        if len(new_disconnected) == 1:
            idx0 = new_disconnected[0]
            lbl0 = _ch_label(idx0)
            incidents.append({
                "key": ("unplug", idx0),
                "kind": "UNPLUGGED",
                "severity": "WARNING",
                "idx": idx0,
                "label": lbl0,
                "value": None,
                "rate": None,
                "title": f"{lbl0} disconnected",
                "detail": "Thermocouple probe disconnected or open circuit. Check plug or wire weld.",
            })
        else:
            joined = ", ".join(_ch_label(i) for i in new_disconnected)
            incidents.append({
                "key": ("unplug", -1),
                "kind": "UNPLUGGED",
                "severity": "WARNING",
                "idx": new_disconnected[0],
                "label": f"{len(new_disconnected)} probes",
                "value": None,
                "rate": None,
                "title": f"{len(new_disconnected)} probes disconnected",
                "detail": f"Disconnected channels: {joined}",
            })

    if new_hot_voice:
        voice_parts.append(f"Warning. {', '.join(new_hot_voice)}, above the limit of {limit:.0f}.")
    voice = " ".join(voice_parts) if voice_parts else None
    if voice:
        print(f"VOICE: {voice} | line: {s}", flush=True)
    return ("temps", temps), voice, incidents


def recent_history(minutes=15, limit=900):
    """Recent timeline [[ts, [t1..t6]], ...] so mobile/desktop browsers show full live history immediately."""
    now = time.time()
    cutoff = now - minutes * 60
    pts = [[ts, vals] for ts, vals in list(_live_ring) if ts >= cutoff]
    if not pts:
        by_ts = {}
        for ts, ch, avg in run(
            "SELECT ts, ch, avg FROM samples WHERE ts>=? ORDER BY ts ASC", (cutoff,)
        ):
            row = by_ts.setdefault(round(ts, 3), [None] * 6)
            if 1 <= ch <= 6 and avg is not None:
                row[ch - 1] = round(avg, 3)
        pts = [[ts, vals] for ts, vals in sorted(by_ts.items())]
    if len(pts) > limit:
        step = max(1, len(pts) // limit)
        pts = pts[::step][-limit:]
    return {"now": round(now, 3), "pts": pts}


def persist_parsed(parsed, now=None):
    """Persist parsed event or 10-second sample bucket to SQLite/Turso."""
    if not parsed:
        return
    now = now or time.time()
    kind, payload = parsed
    if kind == "event":
        run("INSERT INTO events VALUES(?,?)", (now, payload))
        return
    if kind != "temps":
        return
    sec = int(now) // BUCKET_S * BUCKET_S
    if bucket["sec"] is not None and sec != bucket["sec"]:
        for i, v in enumerate(bucket["vals"]):
            if v:
                run("INSERT INTO samples VALUES(?,?,?,?,?)",
                    (bucket["sec"], i + 1, sum(v) / len(v), min(v), max(v)))
        bucket["vals"] = [[] for _ in range(6)]
    bucket["sec"] = sec
    for i, t in enumerate(payload):
        if t is not None:
            bucket["vals"][i].append(t)


def handle_line(line, now=None):
    """One line from the logger: parse + detect + persist (also used by local USB CLI)."""
    now = now or time.time()
    parsed, _, incidents = parse_and_detect(line, now=now)
    persist_parsed(parsed, now=now)
    if incidents:
        dispatch_incidents_async(incidents)


# ---------------------------------------------------------------- Gmail / Email Engine
def _webhook_entries():
    """Collect configured Apps Script webhooks from GMAIL_WEBHOOK_URL (+ _2.._4 or comma-separated)."""
    entries = []
    seen = set()
    default_secret = os.environ.get("GMAIL_WEBHOOK_SECRET", "")
    vars_to_check = [
        ("GMAIL_WEBHOOK_URL", default_secret),
        ("GMAIL_WEBHOOK_URL_2", os.environ.get("GMAIL_WEBHOOK_SECRET_2", default_secret)),
        ("GMAIL_WEBHOOK_URL_3", os.environ.get("GMAIL_WEBHOOK_SECRET_3", default_secret)),
        ("GMAIL_WEBHOOK_URL_4", os.environ.get("GMAIL_WEBHOOK_SECRET_4", default_secret)),
    ]
    for env_name, secret in vars_to_check:
        raw = os.environ.get(env_name, "")
        for part in re.split(r"[\s,;]+", raw):
            u = part.strip()
            if u.startswith("http") and u not in seen:
                seen.add(u)
                entries.append((u, secret))
    return entries


def email_transport():
    hooks = _webhook_entries()
    has_resend = bool(os.environ.get("RESEND_API_KEY", "").strip())
    has_smtp = bool(os.environ.get("GMAIL_USER", "").strip() and os.environ.get("GMAIL_APP_PASSWORD", "").strip())
    parts = []
    if hooks:
        parts.append("webhook" if len(hooks) == 1 else f"webhook x{len(hooks)}")
    if has_resend:
        parts.append("resend")
    if has_smtp and not parts:
        parts.append("smtp")
    return " + ".join(parts)


def email_status():
    return {
        "email_to": _email_cfg["to"],
        "email_on": _email_cfg["on"],
        "email_cooldown": _email_cfg["cooldown"],
        "email_transport": email_transport(),
    }


def configure_email(enabled=None, email=None, cooldown=None):
    if email is not None:
        clean = str(email).strip()[:120]
        if clean and "@" not in clean:
            return "failed: invalid email address"
        _email_cfg["to"] = clean
        run("INSERT OR REPLACE INTO settings VALUES('email_to',?)", (clean,))
    if enabled is not None:
        on = enabled in (True, "true", "True", "1", 1, "on")
        _email_cfg["on"] = on
        run("INSERT OR REPLACE INTO settings VALUES('email_on',?)", ("1" if on else "0",))
    if cooldown is not None:
        cd = max(15, min(3600, int(float(cooldown))))
        _email_cfg["cooldown"] = cd
        run("INSERT OR REPLACE INTO settings VALUES('email_cooldown',?)", (str(cd),))
    return f"saved (to={_email_cfg['to'] or 'unset'}, auto={'ON' if _email_cfg['on'] else 'OFF'}, cooldown={_email_cfg['cooldown']}s)"


def _emit_log(msg):
    print(msg, flush=True)
    if email_notify_callback:
        try:
            email_notify_callback(msg)
        except Exception:
            pass


def _quick_ai_insight(headline, stats_map):
    """Best-effort 1-2 sentence AI root-cause note with fast timeout fallback."""
    snapshot_txt = "; ".join(
        f"{_ch_label(i)}={'--' if t is None else f'{t:.1f}C'}"
        for i, t in enumerate(latest["temps"])
    )
    prompt = (
        f"In at most 2 concise sentences for a mobile phone alert email, summarize what happened and what to check.\n"
        f"Alert: {headline}\nAlarm limit: {latest['alarm']} C\nAll channels: {snapshot_txt}\n10m stats: {json.dumps(stats_map)}"
    )
    for key_name, base_url, model_id in (
        ("GEMINI_API_KEY", "https://generativelanguage.googleapis.com/v1beta/openai/", GEMINI_MODEL),
        ("GROQ_API_KEY", "https://api.groq.com/openai/v1", GROQ_LLM_MODEL),
    ):
        c = _get_client(key_name, base_url)
        if not c:
            continue
        try:
            extra = {"reasoning_effort": "minimal"} if key_name == "GEMINI_API_KEY" else {}
            r = c.chat.completions.create(
                model=model_id,
                messages=[{"role": "user", "content": prompt}],
                timeout=4.0,
                **extra,
            )
            txt = (r.choices[0].message.content or "").strip()
            if txt:
                return txt
        except Exception:
            pass
    return "Automatic telemetry alert from your ESP32 PULSE logger. Inspect heater load, thermocouple contact, and Studio live graph."


def _recent_channel_stats(fast=False):
    out = {}
    if not fast:
        since = time.time() - 600
        try:
            for ch, lo, hi, avg in run(
                "SELECT ch, MIN(lo), MAX(hi), AVG(avg) FROM samples WHERE ts>=? GROUP BY ch", (since,)
            ):
                out[ch - 1] = {"min": round(lo, 1), "max": round(hi, 1), "avg": round(avg, 1)}
            if out:
                return out
        except Exception:
            pass
    # Ultra-fast RAM fallback from _live_ring (0 ms, no Turso network round-trip)
    for i in range(6):
        vals = [v[i] for _, v in list(_live_ring) if v[i] is not None]
        if vals:
            out[i] = {"min": round(min(vals), 1), "max": round(max(vals), 1), "avg": round(sum(vals) / len(vals), 1)}
    return out


def build_alert_email(subject, headline, severity="INFO", focus_idx=None, ai_note="", custom_note="", fast=False):
    now_str = clock(time.time())
    limit = latest["alarm"]
    temps = latest["temps"]
    faults = latest["faults"]
    stats_map = _recent_channel_stats(fast=fast)
    palette = {
        "CRITICAL": ("#DC2626", "#FEF2F2", "#991B1B", "CRITICAL ALERT"),
        "WARNING": ("#D97706", "#FFFBEB", "#92400E", "WARNING"),
        "RECOVERY": ("#16A34A", "#F0FDF4", "#166534", "RECOVERED"),
        "CONNECTED": ("#0284C7", "#F0F9FF", "#075985", "PROBE CONNECTED"),
        "INFO": ("#2563EB", "#EFF6FF", "#1E40AF", "LIVE REPORT"),
    }
    accent, tint_bg, tint_fg, badge = palette.get(severity, palette["INFO"])

    if not ai_note:
        if fast:
            if focus_idx is not None:
                lbl = _ch_label(focus_idx)
                t_val = temps[focus_idx]
                rate = _channel_rate(focus_idx)
                extra = []
                if t_val is not None and limit is not None:
                    extra.append(f"{t_val:.1f}°C vs {limit:.1f}°C limit")
                if rate is not None:
                    extra.append(f"rate {rate:+.1f}°C/min")
                ai_note = f"Instant alert on {lbl}" + (f" ({', '.join(extra)})." if extra else ".") + " Inspect probe, heater load, or open Studio live."
            else:
                ai_note = headline
        else:
            ai_note = _quick_ai_insight(headline, {k: v for k, v in stats_map.items()})

    # Build hero callout HTML for focused thermocouple
    hero_html = ""
    if focus_idx is not None:
        lbl = html_lib.escape(_ch_label(focus_idx))
        val = temps[focus_idx]
        rate = _channel_rate(focus_idx)
        dot_c = CH_COLORS[focus_idx]
        val_txt = f"{val:.2f} °C" if val is not None else (faults[focus_idx] or "No probe")
        sub_bits = []
        if limit is not None and val is not None:
            diff = val - limit
            sub_bits.append(f"Limit: <b>{limit:.1f}°C</b> ({diff:+.1f}°C)")
        if rate is not None:
            sub_bits.append(f"Rate: <b>{rate:+.1f}°C/min</b>")
        pct = 0
        if val is not None and limit and limit > 0:
            pct = max(4, min(100, int(round((val / (limit * 1.3)) * 100))))
        bar_html = (
            f'<div style="background:#E2E8F0;border-radius:99px;height:8px;overflow:hidden;margin-top:10px">'
            f'<div style="background:{accent};width:{pct}%;height:8px;border-radius:99px"></div></div>'
        ) if val is not None else ""
        hero_html = f"""
        <div style="background:{tint_bg};border:1px solid {accent}33;border-left:5px solid {accent};border-radius:12px;padding:14px 16px;margin:14px 0">
          <div style="font-size:12px;font-weight:700;color:{tint_fg};letter-spacing:.03em">
            <span style="display:inline-block;width:9px;height:9px;border-radius:50%;background:{dot_c};margin-right:6px"></span>{lbl}
          </div>
          <div style="font-size:28px;font-weight:800;color:#0F172A;margin:4px 0 2px;font-variant-numeric:tabular-nums">{html_lib.escape(val_txt)}</div>
          <div style="font-size:12.5px;color:#475569">{" &nbsp;·&nbsp; ".join(sub_bits) or html_lib.escape(headline)}</div>
          {bar_html}
        </div>"""

    # Build all 6-channel rows
    ch_rows_html = []
    plain_lines = [f"{headline} ({now_str})", f"Limit: {limit} C" if limit is not None else "Limit: unset", ""]
    if custom_note:
        plain_lines.append(f"Note: {custom_note}")
    plain_lines.append(f"AI Summary: {ai_note}")
    plain_lines.append("")
    plain_lines.append("Channels:")
    for i in range(6):
        lbl = _ch_label(i)
        t = temps[i]
        flt = faults[i]
        rate = _channel_rate(i)
        st = stats_map.get(i)
        mm_txt = f"{st['min']}° / {st['max']}°" if st else "--"
        if flt:
            status_txt, s_bg, s_fg = flt.upper(), "#FEE2E2", "#991B1B"
            t_txt = "--"
        elif t is None:
            status_txt, s_bg, s_fg = "OPEN", "#F1F5F9", "#64748B"
            t_txt = "--"
        elif limit is not None and t > limit:
            status_txt, s_bg, s_fg = "ALARM", "#FEE2E2", "#991B1B"
            t_txt = f"{t:.2f}°C"
        elif rate is not None and abs(rate) >= FAST_CHANGE_C_PER_MIN:
            status_txt, s_bg, s_fg = f"{rate:+.0f}°/m", "#FEF3C7", "#92400E"
            t_txt = f"{t:.2f}°C"
        else:
            status_txt, s_bg, s_fg = "OK", "#DCFCE7", "#166534"
            t_txt = f"{t:.2f}°C"

        row_bg = "#FFF7ED" if focus_idx == i else "#FFFFFF"
        plain_lines.append(f"- {lbl}: {t_txt} [{status_txt}] (10m: {mm_txt})")
        ch_rows_html.append(f"""
        <tr style="background:{row_bg};border-bottom:1px solid #E2E8F0">
          <td style="padding:9px 8px;font-weight:600;color:#0F172A;font-size:13px">
            <span style="display:inline-block;width:8px;height:8px;border-radius:50%;background:{CH_COLORS[i]};margin-right:6px"></span>{html_lib.escape(lbl)}
          </td>
          <td style="padding:9px 6px;font-weight:700;color:#0F172A;font-size:13.5px;text-align:right;font-variant-numeric:tabular-nums">{html_lib.escape(t_txt)}</td>
          <td style="padding:9px 6px;color:#64748B;font-size:11.5px;text-align:right;font-variant-numeric:tabular-nums">{html_lib.escape(mm_txt)}</td>
          <td style="padding:9px 6px;text-align:right">
            <span style="display:inline-block;padding:2px 7px;border-radius:99px;background:{s_bg};color:{s_fg};font-size:10.5px;font-weight:700">{html_lib.escape(status_txt)}</span>
          </td>
        </tr>""")

    evs = list(_events_ring)[:5] if (fast and _events_ring) else ([] if fast else recent_events(5))
    if not evs:
        evs = ["live telemetry stream active"]
    ev_html = "".join(
        f'<div style="padding:3px 0;color:#475569;font-size:11.5px;border-bottom:1px dashed #E2E8F0">{html_lib.escape(e)}</div>'
        for e in evs
    )
    custom_block = (
        f'<div style="background:#F8FAFC;border:1px solid #E2E8F0;border-radius:10px;padding:10px 12px;margin:10px 0;font-size:12.5px;color:#334155">'
        f'<b>Note:</b> {html_lib.escape(custom_note)}</div>'
    ) if custom_note else ""

    html_body = f"""<!doctype html>
<html><body style="margin:0;padding:14px;background:#F1F5F9;font-family:'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#0F172A">
  <div style="max-width:560px;margin:0 auto;background:#FFFFFF;border:1px solid #E2E8F0;border-radius:16px;overflow:hidden">
    <div style="background:{accent};color:#FFFFFF;padding:16px 18px">
      <div style="font-size:11px;font-weight:800;letter-spacing:.08em;opacity:.92">PULSE THERMOCOUPLE TELEMETRY · {html_lib.escape(badge)}</div>
      <div style="font-size:19px;font-weight:800;margin-top:4px;line-height:1.25">{html_lib.escape(headline)}</div>
      <div style="font-size:12px;opacity:.9;margin-top:4px">{html_lib.escape(now_str)} · Alarm Limit: {html_lib.escape(str(limit) + '°C' if limit is not None else 'Not set')}</div>
    </div>
    <div style="padding:16px 18px">
      {hero_html}
      {custom_block}
      <div style="background:#F8FAFC;border:1px solid #E2E8F0;border-radius:10px;padding:11px 13px;margin:12px 0">
        <div style="font-size:10.5px;font-weight:800;color:#2563EB;text-transform:uppercase;letter-spacing:.06em;margin-bottom:4px">Pulse AI Analysis</div>
        <div style="font-size:13px;line-height:1.45;color:#1E293B">{html_lib.escape(ai_note)}</div>
      </div>
      <div style="font-size:11px;font-weight:800;color:#64748B;text-transform:uppercase;letter-spacing:.06em;margin:14px 0 6px">All 6 Channels (Live &amp; 10-Min Range)</div>
      <table style="width:100%;border-collapse:collapse">
        <thead>
          <tr style="border-bottom:2px solid #CBD5E1;color:#64748B;font-size:11px;text-align:left">
            <th style="padding:6px 8px">Channel</th>
            <th style="padding:6px;text-align:right">Temp</th>
            <th style="padding:6px;text-align:right">Min / Peak</th>
            <th style="padding:6px;text-align:right">Status</th>
          </tr>
        </thead>
        <tbody>{''.join(ch_rows_html)}</tbody>
      </table>
      <div style="font-size:11px;font-weight:800;color:#64748B;text-transform:uppercase;letter-spacing:.06em;margin:16px 0 6px">Recent Logger Events</div>
      <div>{ev_html}</div>
      <div style="margin-top:18px;text-align:center">
        <a href="{html_lib.escape(PUBLIC_URL)}" style="display:inline-block;background:#0F172A;color:#FFFFFF;text-decoration:none;font-weight:700;font-size:13px;padding:11px 22px;border-radius:10px">Open PULSE Studio Live →</a>
      </div>
    </div>
  </div>
</body></html>"""

    plain_lines += ["", "Recent events:", *evs, "", f"Live Studio: {PUBLIC_URL}"]
    return "\n".join(plain_lines), html_body


def _send_via_webhook(url, secret, label, to_addr, subject, text_body, html_body):
    payload = {
        "secret": secret,
        "email": to_addr,
        "subject": subject,
        "text": text_body,
        "htmlBody": html_body,
    }
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json", "User-Agent": "PulseLogger/1.0"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        raw = resp.read().decode("utf-8", "ignore")
    low = raw.lower()
    if "servicelogin" in low or "accounts.google.com" in low or "<html" in low[:200]:
        raise RuntimeError("Apps Script denied access — deploy Web App with 'Who has access: Anyone'")
    try:
        res = json.loads(raw)
        if isinstance(res, dict) and res.get("status") == "error":
            raise RuntimeError(res.get("message") or "Apps Script error")
    except json.JSONDecodeError:
        pass
    return f"{label} -> {to_addr}"


def _send_via_resend(to_addr, subject, text_body, html_body):
    key = os.environ["RESEND_API_KEY"].strip()
    sender = os.environ.get("RESEND_FROM", "PULSE Logger <onboarding@resend.dev>").strip()
    recipients = [x.strip() for x in to_addr.split(",") if x.strip()]
    payload = {"from": sender, "to": recipients, "subject": subject, "text": text_body, "html": html_body}
    req = urllib.request.Request(
        "https://api.resend.com/emails",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {key}",
            "Content-Type": "application/json",
            "User-Agent": "PulseLogger/1.0",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            resp.read()
    except urllib.error.HTTPError as e:
        err_body = e.read().decode("utf-8", "ignore")
        raise RuntimeError(f"Resend HTTP {e.code}: {err_body[:180]}") from e
    return f"Resend -> {to_addr}"


def _send_via_smtp(to_addr, subject, text_body, html_body):
    user = os.environ["GMAIL_USER"].strip()
    pw = os.environ["GMAIL_APP_PASSWORD"].strip()
    msg = EmailMessage()
    msg["From"] = f"PULSE Logger <{user}>"
    msg["To"] = to_addr
    msg["Subject"] = subject
    msg.set_content(text_body)
    msg.add_alternative(html_body, subtype="html")
    ctx = ssl.create_default_context()
    with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=12, context=ctx) as s:
        s.login(user, pw)
        s.send_message(msg)
    return f"Gmail SMTP -> {to_addr}"


def _deliver_email_blocking(to_addr, subject, text_body, html_body):
    hooks = _webhook_entries()
    has_resend = bool(os.environ.get("RESEND_API_KEY", "").strip())
    has_smtp = bool(os.environ.get("GMAIL_USER", "").strip() and os.environ.get("GMAIL_APP_PASSWORD", "").strip())
    if not hooks and not has_resend and not has_smtp:
        raise RuntimeError(
            "No email sender configured on Render. Add GMAIL_WEBHOOK_URL (_2.._4 optional) or RESEND_API_KEY in Render Environment."
        )

    now = time.time()
    candidates = []
    deferred = []
    for idx, (url, secret) in enumerate(hooks, 1):
        label = "Gmail Webhook" if len(hooks) == 1 else f"Gmail Webhook #{idx}"
        fn = lambda u=url, sec=secret, lbl=label: _send_via_webhook(u, sec, lbl, to_addr, subject, text_body, html_body)
        if _webhook_cooldown_until.get(url, 0.0) > now:
            deferred.append((label, url, fn))
        else:
            candidates.append((label, url, fn))
    if has_resend:
        candidates.append(("Resend", None, lambda: _send_via_resend(to_addr, subject, text_body, html_body)))
    if has_smtp:
        candidates.append(("Gmail SMTP", None, lambda: _send_via_smtp(to_addr, subject, text_body, html_body)))
    candidates.extend(deferred)

    errors = []
    for label, url, sender_fn in candidates:
        try:
            via = sender_fn()
            if url:
                _webhook_cooldown_until.pop(url, None)
            return via
        except Exception as e:
            msg = str(e)
            if url and ("too many times" in msg.lower() or "quota" in msg.lower() or "429" in msg):
                _webhook_cooldown_until[url] = now + 900.0
            errors.append(f"{label}: {msg}")
    raise RuntimeError(" | ".join(errors))


def dispatch_incidents_async(incidents):
    """Send Gmail alerts immediately in background thread with cooldown + escalation."""
    global _email_hourly_warned
    if not incidents or not _email_cfg["on"]:
        return
    to_addr = _email_cfg["to"]
    if not to_addr or not email_transport():
        return
    now = time.time()
    cd = _email_cfg["cooldown"]
    # Trim hourly rate-limit deque
    while _email_hour_log and now - _email_hour_log[0] > 3600:
        _email_hour_log.popleft()
    if len(_email_hour_log) >= 60:
        if not _email_hourly_warned:
            _email_hourly_warned = True
            _emit_log("[Email] Paused: hourly limit reached (60/hr)")
        return
    _email_hourly_warned = False

    chosen = []
    for inc in incidents:
        key = inc["key"]
        idx = inc["idx"]
        eff_cd = 15 if inc["kind"] == "RECOVERY" else (10 if inc["kind"] in ("CONNECTED", "UNPLUGGED") else cd)
        last_t = _email_sent_at.get(key, 0.0)
        escalated = inc["severity"] == "CRITICAL" and _email_sent_sev.get(key) != "CRITICAL"
        if inc["kind"] == "HIGH_TEMP":
            cnt = _hot_email_count.get(idx, 0)
            if cnt >= 3 and not escalated:
                continue
            if cnt >= 2:
                eff_cd = cd * 2
        if escalated or now - last_t >= eff_cd:
            _email_sent_at[key] = now
            _email_sent_sev[key] = inc["severity"]
            if inc["kind"] == "HIGH_TEMP":
                _hot_email_count[idx] = _hot_email_count.get(idx, 0) + 1
            elif inc["kind"] == "RECOVERY":
                _email_sent_sev.pop(("high", idx), None)
            chosen.append(inc)
    if not chosen:
        return

    _email_hour_log.append(now)
    primary = chosen[0]
    sev = primary["severity"]
    icon = {"CRITICAL": "🚨", "WARNING": "⚠️", "RECOVERY": "✅", "CONNECTED": "🔌"}.get(sev, "📊")
    subject = f"{icon} [PULSE {sev}] {primary['title']}"
    if len(chosen) > 1:
        headline = f"{primary['title']} (+{len(chosen) - 1} more alert{'s' if len(chosen) > 2 else ''})"
        note = " | ".join(inc["title"] for inc in chosen)
    else:
        headline = primary["title"]
        note = primary["detail"]

    def worker():
        try:
            sub = subject
            head = headline
            if primary["kind"] == "CONNECTED" and primary["value"] is None:
                # Give ESP32 ~0.8s so the first temperature sample arrives right after '# T1 connected'
                time.sleep(0.8)
                t_now = latest["temps"][primary["idx"]]
                if t_now is not None and len(chosen) == 1:
                    updated_title = f"{primary['label']} connected ({t_now:.1f}°C)"
                    sub = f"{icon} [PULSE {sev}] {updated_title}"
                    head = updated_title
            text_b, html_b = build_alert_email(
                sub, head, severity=sev, focus_idx=primary["idx"], custom_note=note, fast=True
            )
            via = _deliver_email_blocking(to_addr, sub, text_b, html_b)
            _emit_log(f"[Email] Sent alert ({primary['label']}): {via}")
        except Exception as e:
            _emit_log(f"[Email error] {e}")

    threading.Thread(target=worker, daemon=True).start()


def send_email_now(subject="", note="", include_ai_analysis=True):
    """Immediately send a formatted live report (with any abnormalities highlighted) to Gmail."""
    to_addr = _email_cfg["to"]
    if not to_addr:
        return "failed: no alert Gmail address set (give me your Gmail address or set it in Gmail Alerts)"
    if not email_transport():
        return "failed: configure GMAIL_WEBHOOK_URL or RESEND_API_KEY on Render first"

    abn = abnormalities()
    now_issues = abn.get("now", [])
    has_bad = bool(now_issues and now_issues != ["nothing unusual"])
    sev = "WARNING" if has_bad else "INFO"

    # Find hottest or most abnormal channel to spotlight
    focus = None
    active = [(i, t) for i, t in enumerate(latest["temps"]) if t is not None]
    if active:
        focus = max(active, key=lambda x: x[1])[0]
    if not subject:
        if has_bad:
            subject = f"⚠️ [PULSE ALERT] {now_issues[0]}"
        elif focus is not None:
            subject = f"📊 [PULSE LIVE] {_ch_label(focus)} {latest['temps'][focus]:.1f}°C"
        else:
            subject = "📊 [PULSE LIVE] 6-Channel Logger Status Report"
    headline = now_issues[0] if has_bad else "Live 6-Channel Thermocouple Snapshot"
    ai_txt = "" if include_ai_analysis else "On-demand manual snapshot from PULSE Studio."
    text_b, html_b = build_alert_email(subject, headline, severity=sev, focus_idx=focus, ai_note=ai_txt, custom_note=note)
    via = _deliver_email_blocking(to_addr, subject, text_b, html_b)
    _emit_log(f"[Email] {via} — {subject}")
    return f"email sent via {via}"


# ---------------------------------------------------------------- tools
def current_readings():
    if not latest["ts"]:
        return {"status": "no data received since this program started"}
    return {"age_seconds": round(time.time() - latest["ts"], 1),
            "alarm_limit_c": latest["alarm"],
            "channels": {_ch_label(i): ("no probe or fault" if t is None else t)
                         for i, t in enumerate(latest["temps"])}}


def channel_comparison():
    active = [(_ch_label(i), t) for i, t in enumerate(latest["temps"]) if t is not None]
    if not active:
        return {"status": "no active probes right now"}
    hottest = max(active, key=lambda x: x[1])
    coldest = min(active, key=lambda x: x[1])
    return {
        "active_count": len(active),
        "hottest": {"channel": hottest[0], "temp_c": round(hottest[1], 2)},
        "coldest": {"channel": coldest[0], "temp_c": round(coldest[1], 2)},
        "spread_c": round(hottest[1] - coldest[1], 2),
        "readings": {ch: round(t, 2) for ch, t in active},
    }


def name_channel(channel, name):
    m = re.search(r"([1-6])", str(channel))
    if not m:
        return "failed: channel must be T1 through T6"
    key = f"T{m.group(1)}"
    clean = str(name).strip()[:32]
    if not clean or clean.lower() in ("clear", "reset", "none"):
        _channel_names.pop(key, None)
    else:
        _channel_names[key] = clean
    run("INSERT OR REPLACE INTO settings VALUES('ch_names',?)", (json.dumps(_channel_names),))
    return f"{key} is now named {clean}" if key in _channel_names else f"cleared name for {key}"


def statistics(minutes=0):
    """minutes = 0 means everything ever saved."""
    since = time.time() - minutes * 60 if minutes else 0
    out = {}
    for ch, lo, hi, avg, n in run(
            "SELECT ch, MIN(lo), MAX(hi), AVG(avg), COUNT(*) FROM samples "
            "WHERE ts>=? GROUP BY ch", (since,)):
        at = run("SELECT ts FROM samples WHERE ch=? AND ts>=? AND hi=? LIMIT 1", (ch, since, hi))
        out[_ch_label(ch - 1)] = {"min": round(lo, 2), "peak": round(hi, 2), "peak_at": clock(at[0][0]),
                                  "average": round(avg, 2), "seconds_of_data": n * BUCKET_S}
    return out or {"status": "no saved data in that period"}


def recent_events(limit=20):
    rows = run("SELECT ts, text FROM events ORDER BY ts DESC LIMIT ?", (int(limit),))
    return [f"{clock(t)}  {x}" for t, x in rows] or ["no events saved"]


def abnormalities():
    found = []
    now = time.time()
    if now - latest["ts"] > 5:
        found.append("No fresh data from the logger.")
    for i, t in enumerate(latest["temps"]):
        label = _ch_label(i)
        if latest["faults"][i] and (latest["faults"][i] != "no probe" or i in _active_seen):
            found.append(f"{label} status: {latest['faults'][i]}")
        if t is not None and latest["alarm"] is not None and t > latest["alarm"]:
            found.append(f"{label} is above the alarm limit: {t:.1f} C")
        rate = _channel_rate(i)
        if rate is not None and abs(rate) > FAST_CHANGE_C_PER_MIN:
            found.append(f"{label} is changing fast: {rate:+.1f} C per minute")
        else:
            rows = run("SELECT ts, avg FROM samples WHERE ch=? AND ts>=? ORDER BY ts", (i + 1, now - 60))
            if len(rows) > 1 and rows[-1][0] - rows[0][0] >= 20:
                s_rate = (rows[-1][1] - rows[0][1]) * 60 / (rows[-1][0] - rows[0][0])
                if abs(s_rate) > FAST_CHANGE_C_PER_MIN:
                    found.append(f"{label} is changing fast: {s_rate:+.1f} C per minute")
    return {"now": found or ["nothing unusual"], "recent_events": recent_events(8)}


def set_email_alerts(enabled=None, email="", cooldown_seconds=0):
    return configure_email(
        enabled=enabled,
        email=email if str(email).strip() else None,
        cooldown=cooldown_seconds if cooldown_seconds and int(cooldown_seconds) > 0 else None,
    )


def remember(text):
    global _notes_cache
    run("INSERT INTO notes(ts, text) VALUES(?,?)", (time.time(), text))
    _notes_cache = [{"id": i, "text": x} for i, x in run("SELECT id, text FROM notes")]
    return "saved"


def list_notes():
    return list(_notes_cache)


def forget(note_id):
    global _notes_cache
    run("DELETE FROM notes WHERE id=?", (int(note_id),))
    _notes_cache = [{"id": i, "text": x} for i, x in run("SELECT id, text FROM notes")]
    return "deleted"


send_command = None        # set by the cloud server while the logger is connected


def to_logger(command):
    if not send_command:
        return "failed: the logger is not connected"
    send_command(command)
    return "sent to the logger"


def set_alarm(celsius):
    value = float(celsius)
    if not 0 <= value <= 1800:
        return "failed: the limit must be between 0 and 1800"
    set_alarm_armed(True)
    res = to_logger(f"set_alarm {value}")
    if not res.startswith("failed") and latest["alarm"] != value:
        latest["alarm"] = value
        _hot_voice.clear()
        _hot_voice_at.clear()
        _hot_email.clear()
        _hot_email_count.clear()
        for i in range(6):
            _email_sent_at.pop(("high", i), None)
            _email_sent_sev.pop(("high", i), None)
    return res


def set_buzzer(muted):
    return to_logger(f"set_buzzer {1 if muted in (True, 'true', 1) else 0}")


def set_volume(percent):
    v = max(0, min(100, int(percent)))
    return to_logger(f"vol {v}")


def trigger_speaker_siren(on, seconds=10):
    if on in (True, "true", 1):
        secs = max(1, min(60, int(seconds)))
        return to_logger(f"siren 1 {secs}")
    return to_logger("siren 0 0")


def beep_buzzer(count=3):
    n = max(1, min(10, int(count)))
    return to_logger(f"beep {n}")


def set_leds(mode):
    m = str(mode).strip().lower()
    if m not in ("auto", "red", "green", "both", "off", "party", "show"):
        return "failed: mode must be auto, red, green, both, off, or party"
    return to_logger(f"led {m}")


def set_screen(screen):
    s = str(screen).strip().lower()
    if s not in ("face", "data"):
        return "failed: screen must be face or data"
    return to_logger(f"screen {s}")


def show_oled_message(message):
    clean = str(message).strip()[:22]
    if not clean:
        return "failed: empty message"
    return to_logger(f"banner {clean}")


def set_emotion(mood):
    m = str(mood).strip().lower()
    if m not in ("neutral", "happy", "excited", "sad", "sleepy", "surprised", "angry", "love"):
        return "failed: invalid mood"
    return to_logger(f"emo {m}")


def set_thermocouple_type(tc_type):
    t = str(tc_type).strip().upper()[:1]
    if t not in ("K", "J", "T", "N", "E", "S", "R", "B"):
        return "failed: type must be K, J, T, N, E, S, R, or B"
    return to_logger(f"set_type {t}")


def set_wifi(ssid, password):
    s = re.sub(r"[\t\r\n]+", "", str(ssid)).strip()
    p = re.sub(r"[\t\r\n]+", "", str(password)).strip()
    if not s:
        return "failed: SSID cannot be empty"
    return to_logger(f"wifi {s}\t{p}")


TOOLS = {
    "set_alarm": (set_alarm, "Assign the logger's alarm temperature in deg C and arm alarm alerts", {"celsius": "number"}),
    "set_alarm_armed": (set_alarm_armed, "Enable (arm) or disable (disarm) automatic temperature alarm speech, beeps, and emails", {"armed": "boolean"}),
    "set_monitored_channels": (set_monitored_channels, "Choose which channels can trigger connect/disconnect/alarm alerts (e.g. 'T1', 'T1,T6', or 'all')", {"channels": "string"}),
    "set_buzzer": (set_buzzer, "Mute or unmute the logger's alarm buzzer and speaker siren", {"muted": "boolean"}),
    "set_volume": (set_volume, "Change Pulse speaker volume from 0 to 100 percent", {"percent": "integer"}),
    "trigger_speaker_siren": (trigger_speaker_siren, "Turn ON or OFF the emergency on-off-on-off siren on the speaker",
                              {"on": "boolean", "seconds": "integer"}),
    "beep_buzzer": (beep_buzzer, "Actively beep the logger's buzzer 1 to 10 times", {"count": "integer"}),
    "set_leds": (set_leds, "Control the Red/Green LEDs: auto, red, green, both, off, or party (light show)", {"mode": "string"}),
    "set_screen": (set_screen, "Switch OLED screen between face (eyes) and data (all 6 temperatures)", {"screen": "string"}),
    "show_oled_message": (show_oled_message, "Display a short text banner (max 22 chars) on the OLED screen", {"message": "string"}),
    "set_emotion": (set_emotion, "Set OLED eye expression: neutral, happy, excited, sad, sleepy, surprised, angry, love", {"mood": "string"}),
    "set_thermocouple_type": (set_thermocouple_type, "Change thermocouple type (K, J, T, N, E, S, R, B)", {"tc_type": "string"}),
    "name_channel": (name_channel, "Assign a custom name to a thermocouple channel T1..T6 (or 'clear')",
                     {"channel": "string", "name": "string"}),
    "set_wifi": (set_wifi, "Update the ESP32 Wi-Fi network SSID and password and reconnect",
                 {"ssid": "string", "password": "string"}),
    "set_email_alerts": (set_email_alerts, "Configure automatic Gmail mobile alert emails (enable/disable, recipient email, cooldown seconds)",
                         {"enabled": "boolean", "email": "string", "cooldown_seconds": "integer"}),
    "send_email_now": (send_email_now, "Immediately send a rich HTML live status and anomaly report to the saved Gmail address",
                       {"subject": "string", "note": "string"}),
    "current_readings": (current_readings, "Live temperatures of all six channels", {}),
    "channel_comparison": (channel_comparison, "Compare active channels to find hottest, coldest, and temperature spread", {}),
    "statistics": (statistics, "Min, peak and average per channel over the last N minutes (0 = all)",
                   {"minutes": "number"}),
    "recent_events": (recent_events, "Probe connect/disconnect and fault history", {"limit": "integer"}),
    "abnormalities": (abnormalities, "Check for anything unusual", {}),
    "remember": (remember, "Permanently save a note the user asks to be remembered", {"text": "string"}),
    "list_notes": (list_notes, "List saved notes", {}),
    "forget": (forget, "Delete a saved note by id", {"note_id": "integer"}),
}


def _spec(name, desc, props):
    fn = {"name": name, "description": desc}
    if props:
        fn["parameters"] = {"type": "object", "properties": {k: {"type": v} for k, v in props.items()}}
    return {"type": "function", "function": fn}


SPECS = [_spec(n, d, p) for n, (_, d, p) in TOOLS.items()]


def _ask_provider(ai_client, ai_model, base_msgs, use_openrouter_search, extra=None):
    tools = SPECS + ([{"type": "openrouter:web_search"}] if use_openrouter_search else [])
    msgs = list(base_msgs)
    kwargs = dict(extra or {})
    for _ in range(5):
        try:
            m = ai_client.chat.completions.create(model=ai_model, messages=msgs, tools=tools, **kwargs).choices[0].message
        except Exception as e:
            if kwargs and ("reasoning_effort" in str(e) or getattr(e, "status_code", None) == 400):
                kwargs.clear()
                m = ai_client.chat.completions.create(model=ai_model, messages=msgs, tools=tools).choices[0].message
            else:
                raise
        if not m.tool_calls:
            return m.content or ""
        msgs.append({
            "role": "assistant",
            "content": m.content or "",
            "tool_calls": [
                {"id": c.id, "type": "function",
                 "function": {"name": c.function.name, "arguments": c.function.arguments}}
                for c in m.tool_calls
            ],
        })
        for c in m.tool_calls:
            try:
                args = json.loads(c.function.arguments or "{}") or {}
                result = TOOLS[c.function.name][0](**args)
            except Exception as e:
                result = {"error": str(e)}
            msgs.append({
                "role": "tool",
                "tool_call_id": c.id,
                "name": c.function.name,
                "content": json.dumps(result),
            })
    return "I could not finish that. Please ask again."


def _discover_chat_models(ai_client, name):
    """Query models.list() if hardcoded models return 404."""
    skip = ("tts", "whisper", "audio", "guard", "embed", "imagen", "veo", "live", "transcribe", "aqa", "vision")
    found = []
    try:
        for m in ai_client.models.list():
            mid = m.id.split("/", 1)[-1] if m.id.startswith("models/") else m.id
            low = mid.lower()
            if any(w in low for w in skip):
                continue
            if name == "Gemini" and "gemini" not in low:
                continue
            found.append(mid)
    except Exception as e:
        print(f"{name} model discovery failed:", e, flush=True)
        return []
    found.sort(key=lambda s: ("flash" not in s.lower(), "lite" not in s.lower(), s))
    return found


def _ask_with_models(name, ai_client, preferred, base_msgs, use_or, extra=None):
    candidates = [_cached_models[name]] if name in _cached_models else []
    for m in preferred:
        if m not in candidates:
            candidates.append(m)

    discovered = False
    idx = 0
    last_err = None
    while idx < len(candidates):
        model_id = candidates[idx]
        idx += 1
        try:
            ans = _ask_provider(ai_client, model_id, base_msgs, use_or, extra=extra)
            _cached_models[name] = model_id
            return ans
        except Exception as e:
            last_err = e
            is_404 = getattr(e, "status_code", None) == 404 or "404" in str(e)
            if is_404:
                _cached_models.pop(name, None)
                if not discovered:
                    discovered = True
                    for extra_m in _discover_chat_models(ai_client, name):
                        if extra_m not in candidates:
                            candidates.append(extra_m)
                continue
            raise
    raise last_err


def _save_chat(question, ans):
    try:
        now = time.time()
        run("INSERT INTO chat VALUES(?,?,?)", (now, "user", question))
        run("INSERT INTO chat VALUES(?,?,?)", (now + 0.001, "assistant", ans))
    except Exception as e:
        print("Chat save error:", e, flush=True)


def _live_summary():
    if not latest["ts"]:
        return "Live: no readings yet"
    age = round(time.time() - latest["ts"], 1)
    ch = ", ".join(f"{_ch_label(i)}={'--' if t is None else f'{t:.1f}C'}" for i, t in enumerate(latest["temps"]))
    mail = f"Gmail alerts: {'ON' if _email_cfg['on'] else 'OFF'} -> {_email_cfg['to'] or 'unset'} ({email_transport() or 'unconfigured'})"
    return f"Live ({age}s ago, alarm={latest['alarm']}C, armed={'ON' if _alarm_armed else 'OFF'}): {ch}\n{mail}"


def ask(client, model, question):
    notes = "; ".join(n["text"] for n in _notes_cache) or "none"
    history = _chat_cache[-10:]
    base_msgs = [{"role": "system", "content": f"{SYSTEM}\nNow: {clock(time.time())}\n{_live_summary()}\nSaved notes: {notes}"}]
    base_msgs += [{"role": r, "content": c} for r, c in history]
    base_msgs.append({"role": "user", "content": question})

    providers = []
    gclient = _get_client("GEMINI_API_KEY", "https://generativelanguage.googleapis.com/v1beta/openai/")
    if gclient:
        providers.append(("Gemini", gclient, [GEMINI_MODEL, "gemini-3.8-flash", "gemini-2.5-flash"], False, {"reasoning_effort": "minimal"}))
    qclient = _get_client("GROQ_API_KEY", "https://api.groq.com/openai/v1")
    if qclient:
        providers.append(("Groq", qclient, [GROQ_LLM_MODEL, "openai/gpt-oss-20b", "qwen/qwen3.8-27b", "llama-3.3-70b-versatile"], False, None))
    if client is not None:
        providers.append(("OpenRouter", client, [model], True, None))

    last_err = None
    for name, ai_client, models, use_or, extra in providers:
        try:
            ans = _ask_with_models(name, ai_client, models, base_msgs, use_or, extra=extra)
            _chat_cache.extend([("user", question), ("assistant", ans)])
            if len(_chat_cache) > 10:
                del _chat_cache[:-10]
            threading.Thread(target=_save_chat, args=(question, ans), daemon=True).start()
            return ans
        except Exception as e:
            print(f"{name} LLM error:", e, flush=True)
            last_err = e

    raise last_err or RuntimeError("No LLM API key configured (set GEMINI_API_KEY, GROQ_API_KEY, or OPENROUTER_API_KEY)")


# ---------------------------------------------------------------- USB link
def find_port():
    from serial.tools import list_ports
    for p in list_ports.comports():
        if any(k in p.description for k in ("CP210", "CH340", "CH910", "USB")):
            return p.device
    return None


def usb_loop(wanted):
    import serial
    while True:
        port = wanted or find_port()
        try:
            if port:
                with serial.Serial(port, 115200, timeout=0.2) as s:
                    print(f"\n[logger connected on {port}]")
                    reset_session_alerts()
                    time.sleep(8)                      # ESP32 restarts and runs its self test
                    s.write(b"I")
                    last_ping = 0
                    while True:
                        if time.time() - last_ping >= 1:
                            s.write(b"P")              # tells Pulse the cable is in use
                            last_ping = time.time()
                        line = s.readline().decode("ascii", "ignore")
                        if line:
                            handle_line(line)
        except serial.SerialException as e:
            print(f"\n[logger not available: {e}]")
        time.sleep(3)


def main():
    from openai import OpenAI
    or_key = os.environ.get("OPENROUTER_API_KEY")
    if not or_key and not os.environ.get("GEMINI_API_KEY") and not os.environ.get("GROQ_API_KEY"):
        sys.exit("Set GEMINI_API_KEY, GROQ_API_KEY, or OPENROUTER_API_KEY in this window.")
    client = OpenAI(api_key=or_key, base_url="https://openrouter.ai/api/v1") if or_key else None
    model = MODEL
    threading.Thread(target=usb_loop, args=(sys.argv[1] if len(sys.argv) > 1 else None,),
                     daemon=True).start()
    active = GEMINI_MODEL if os.environ.get("GEMINI_API_KEY") else model
    print(f"Pulse is ready ({active}). Ask a question, or type exit.")
    while True:
        q = input("\nYou: ").strip()
        if q.lower() in ("exit", "quit"):
            break
        if q:
            try:
                print("Pulse:", ask(client, model, q))
            except Exception as e:
                print("AI error:", e)


if __name__ == "__main__":
    main()