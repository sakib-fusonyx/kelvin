"""
PULSE brain - AI assistant for the 6-channel thermocouple logger.

  pip install -r requirements.txt
  set GEMINI_API_KEY=your_key        (or OPENROUTER_API_KEY)
  python kelvin_brain.py             (or: python kelvin_brain.py COM9)
"""
import json, math, os, re, sqlite3, sys, threading, time

DB_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "kelvin.db")
MODEL = "nvidia/nemotron-3.5-lightning:free"
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-3.5-flash-lite")
GROQ_LLM_MODEL = os.environ.get("GROQ_LLM_MODEL", "llama-3.1-8b-instant")
TRANSCRIPTION_MODEL = "whisper-large-v3-turbo"
SPEECH_MODEL = "edge-tts"
FAST_CHANGE_C_PER_MIN = 10.0      # flag a channel changing faster than this

SYSTEM = """You are Pulse, the witty, helpful AI assistant of an ESP32 6-channel thermocouple logger (T1..T6, deg C) with OLED eyes, Red/Green LEDs, and a speaker siren.
Live readings (and any custom channel names) are shown below. For peaks, history, averages, comparisons, faults or abnormalities, call a tool first.
You have full hardware control: LEDs, party light show, speaker emergency siren (on-off-on-off), mute/unmute, alarm limit, OLED screen/banner/mood, thermocouple type, channel naming, and Wi-Fi credentials.
If the user spells out a Wi-Fi name or password letter-by-letter, assemble it cleanly without spaces before calling set_wifi.
Never guess a temperature. If data is old or missing, say the logger may be offline.
You may also answer general science, engineering, or presentation questions from your own knowledge.
Keep answers short and clear."""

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

latest = {"ts": 0.0, "temps": [None] * 6, "alarm": None}
bucket = {"sec": None, "vals": [[] for _ in range(6)]}
_cached_models = {}
_clients = {}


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


_notes_cache = [{"id": i, "text": x} for i, x in run("SELECT id, text FROM notes")]
_chat_cache = list(run("SELECT role, content FROM chat ORDER BY ts DESC, rowid DESC LIMIT 10")[::-1])
_ch_rows = run("SELECT value FROM settings WHERE name='ch_names'")
_channel_names = json.loads(_ch_rows[0][0]) if _ch_rows else {}


def _ch_label(idx):
    key = f"T{idx + 1}"
    name = _channel_names.get(key)
    return f"{key} ({name})" if name else key


def clock(ts):
    return time.strftime("%d %b %H:%M:%S", time.localtime(ts))


def handle_line(line, now=None):
    """One line from the logger: readings, '# event' or status text."""
    now = now or time.time()
    line = line.strip()
    if line.startswith("#"):
        run("INSERT INTO events VALUES(?,?)", (now, line[1:].strip()))
        return
    m = re.search(r"alarm ([\d.]+) C", line)
    if m:
        latest["alarm"] = float(m.group(1))
        return
    parts = line.split(",")
    if len(parts) != 6:
        return
    try:
        temps = [float(p) for p in parts]
    except ValueError:
        return
    temps = [None if math.isnan(t) else t for t in temps]
    latest.update(ts=now, temps=temps)
    sec = int(now) // BUCKET_S * BUCKET_S
    if bucket["sec"] is not None and sec != bucket["sec"]:   # save one row per channel per bucket
        for i, v in enumerate(bucket["vals"]):
            if v:
                run("INSERT INTO samples VALUES(?,?,?,?,?)",
                    (bucket["sec"], i + 1, sum(v) / len(v), min(v), max(v)))
        bucket["vals"] = [[] for _ in range(6)]
    bucket["sec"] = sec
    for i, t in enumerate(temps):
        if t is not None:
            bucket["vals"][i].append(t)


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
        if t is not None and latest["alarm"] is not None and t > latest["alarm"]:
            found.append(f"{label} is above the alarm limit: {t} C")
        rows = run("SELECT ts, avg FROM samples WHERE ch=? AND ts>=? ORDER BY ts", (i + 1, now - 60))
        if len(rows) > 1 and rows[-1][0] - rows[0][0] >= 20:
            rate = (rows[-1][1] - rows[0][1]) * 60 / (rows[-1][0] - rows[0][0])
            if abs(rate) > FAST_CHANGE_C_PER_MIN:
                found.append(f"{label} is changing fast: {rate:+.1f} C per minute")
    return {"now": found or ["nothing unusual"], "recent_events": recent_events(8)}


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
    return to_logger(f"set_alarm {value}")


def set_buzzer(muted):
    return to_logger(f"set_buzzer {1 if muted in (True, 'true', 1) else 0}")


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
    "set_alarm": (set_alarm, "Change the logger's alarm temperature in deg C", {"celsius": "number"}),
    "set_buzzer": (set_buzzer, "Mute or unmute the logger's alarm buzzer and speaker siren", {"muted": "boolean"}),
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
    return f"Live ({age}s ago, alarm={latest['alarm']}C): {ch}"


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