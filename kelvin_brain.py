"""
KELVIN brain - AI assistant for the 6-channel thermocouple logger (runs on the laptop).

  pip install groq pyserial
  set GROQ_API_KEY=your_key          (Command Prompt)
  python kelvin_brain.py             (or: python kelvin_brain.py COM9)

Close the Arduino Serial Monitor first: only one program can use the COM port.
Data, notes and chat history are kept in kelvin.db next to this file.
"""
import json, math, os, re, sqlite3, sys, threading, time

DB_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "kelvin.db")
PREFERRED_MODELS = ["openai/gpt-oss-120b", "openai/gpt-oss-20b", "llama-3.3-70b-versatile"]
FAST_CHANGE_C_PER_MIN = 10.0      # flag a channel changing faster than this

SYSTEM = """You are Kelvin, the assistant of a 6-channel thermocouple logger (T1..T6, deg C).
For anything about readings, peaks, trends, faults or abnormalities, call a tool first.
Never guess a temperature. If data is old or missing, say the logger may be offline.
You may also answer general questions from your own knowledge.
For news, weather or anything current, call web_search. If weather has no city, ask which city.
Change the alarm limit or mute the buzzer only when the user clearly asks, then say the new value.
The logger's own firmware handles alarms; you only explain them. Keep answers short."""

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
            "channels": {f"T{i+1}": ("no probe or fault" if t is None else t)
                         for i, t in enumerate(latest["temps"])}}


def statistics(minutes=0):
    """minutes = 0 means everything ever saved."""
    since = time.time() - minutes * 60 if minutes else 0
    out = {}
    for ch, lo, hi, avg, n in run(
            "SELECT ch, MIN(lo), MAX(hi), AVG(avg), COUNT(*) FROM samples "
            "WHERE ts>=? GROUP BY ch", (since,)):
        at = run("SELECT ts FROM samples WHERE ch=? AND ts>=? AND hi=? LIMIT 1", (ch, since, hi))
        out[f"T{ch}"] = {"min": round(lo, 2), "peak": round(hi, 2), "peak_at": clock(at[0][0]),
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
        ch = i + 1
        if t is not None and latest["alarm"] is not None and t > latest["alarm"]:
            found.append(f"T{ch} is above the alarm limit: {t} C")
        rows = run("SELECT ts, avg FROM samples WHERE ch=? AND ts>=? ORDER BY ts", (ch, now - 60))
        if len(rows) > 1 and rows[-1][0] - rows[0][0] >= 20:
            rate = (rows[-1][1] - rows[0][1]) * 60 / (rows[-1][0] - rows[0][0])
            if abs(rate) > FAST_CHANGE_C_PER_MIN:
                found.append(f"T{ch} is changing fast: {rate:+.1f} C per minute")
    return {"now": found or ["nothing unusual"], "recent_events": recent_events(8)}


def remember(text):
    run("INSERT INTO notes(ts, text) VALUES(?,?)", (time.time(), text))
    return "saved"


def list_notes():
    return [{"id": i, "text": x} for i, x in run("SELECT id, text FROM notes")]


def forget(note_id):
    run("DELETE FROM notes WHERE id=?", (int(note_id),))
    return "deleted"


client_ref = None          # set by ask()
send_command = None        # set by the cloud server while the logger is connected


def web_search(query):
    r = client_ref.chat.completions.create(
        model="openai/gpt-oss-120b", tools=[{"type": "browser_search"}], reasoning_effort="low",
        messages=[{"role": "user", "content": f"Today is {clock(time.time())}. Answer briefly: {query}"}])
    return re.sub(r"【[^】]*】", "", r.choices[0].message.content or "no result")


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


TOOLS = {
    "web_search": (web_search, "Search the internet for current information", {"query": "string"}),
    "set_alarm": (set_alarm, "Change the logger's alarm temperature in deg C", {"celsius": "number"}),
    "set_buzzer": (set_buzzer, "Mute or unmute the logger's buzzer", {"muted": "boolean"}),
    "current_readings": (current_readings, "Live temperatures of all six channels", {}),
    "statistics": (statistics, "Min, peak and average per channel over the last N minutes (0 = all)",
                   {"minutes": "number"}),
    "recent_events": (recent_events, "Probe connect/disconnect and fault history", {"limit": "integer"}),
    "abnormalities": (abnormalities, "Check for anything unusual", {}),
    "remember": (remember, "Permanently save a note the user asks to be remembered", {"text": "string"}),
    "list_notes": (list_notes, "List saved notes", {}),
    "forget": (forget, "Delete a saved note by id", {"note_id": "integer"}),
}
SPECS = [{"type": "function", "function": {
    "name": n, "description": d,
    "parameters": {"type": "object", "properties": {k: {"type": v} for k, v in p.items()}}}}
    for n, (_, d, p) in TOOLS.items()]


def ask(client, model, question):
    global client_ref
    client_ref = client
    notes = "; ".join(n["text"] for n in list_notes()) or "none"
    history = run("SELECT role, content FROM chat ORDER BY ts DESC, rowid DESC LIMIT 10")[::-1]
    msgs = [{"role": "system", "content": f"{SYSTEM}\nNow: {clock(time.time())}\nSaved notes: {notes}"}]
    msgs += [{"role": r, "content": c} for r, c in history]
    msgs.append({"role": "user", "content": question})
    for _ in range(5):
        m = client.chat.completions.create(model=model, messages=msgs, tools=SPECS).choices[0].message
        if not m.tool_calls:
            run("INSERT INTO chat VALUES(?,?,?)", (time.time(), "user", question))
            run("INSERT INTO chat VALUES(?,?,?)", (time.time(), "assistant", m.content or ""))
            return m.content
        msgs.append({"role": "assistant", "content": m.content or "", "tool_calls": [
            {"id": c.id, "type": "function",
             "function": {"name": c.function.name, "arguments": c.function.arguments}}
            for c in m.tool_calls]})
        for c in m.tool_calls:
            try:
                args = json.loads(c.function.arguments or "{}") or {}
                result = TOOLS[c.function.name][0](**args)
            except Exception as e:
                result = {"error": str(e)}
            msgs.append({"role": "tool", "tool_call_id": c.id, "content": json.dumps(result)})
    return "I could not finish that. Please ask again."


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
                            s.write(b"P")              # tells Kelvin the cable is in use
                            last_ping = time.time()
                        line = s.readline().decode("ascii", "ignore")
                        if line:
                            handle_line(line)
        except serial.SerialException as e:
            print(f"\n[logger not available: {e}]")
        time.sleep(3)


def main():
    from groq import Groq
    if not os.environ.get("GROQ_API_KEY"):
        sys.exit("GROQ_API_KEY is not set in this window.")
    client = Groq()
    have = [m.id for m in client.models.list().data]
    model = next((m for m in PREFERRED_MODELS if m in have), None)
    if not model:
        sys.exit("None of the preferred models is available. Your models: " + ", ".join(have))
    threading.Thread(target=usb_loop, args=(sys.argv[1] if len(sys.argv) > 1 else None,),
                     daemon=True).start()
    print(f"Kelvin is ready ({model}). Ask a question, or type exit.")
    while True:
        q = input("\nYou: ").strip()
        if q.lower() in ("exit", "quit"):
            break
        if q:
            try:
                print("Kelvin:", ask(client, model, q))
            except Exception as e:
                print("AI error:", e)


if __name__ == "__main__":
    main()
