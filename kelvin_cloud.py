"""
PULSE in the cloud: device voice + data, Gmail alerts, and full PULSE Studio web UI.
Environment variables: KELVIN_KEY, TURSO_DATABASE_URL, TURSO_AUTH_TOKEN,
  plus GEMINI_API_KEY and/or OPENROUTER_API_KEY
Optional: GROQ_API_KEY (Whisper STT), TTS_VOICE (default voice),
  GMAIL_WEBHOOK_URL (+ optional GMAIL_WEBHOOK_SECRET) or RESEND_API_KEY,
  ALERT_EMAIL, PULSE_PUBLIC_URL
"""
import asyncio, json, os, re, sys
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import parse_qs, urlparse
import websockets
import kelvin_brain as k
import kelvin_voice as v

VOICES = [
    ("en-US-AriaNeural", "Aria (US Female)"),
    ("en-US-AvaNeural", "Ava (US Female)"),
    ("en-US-EmmaNeural", "Emma (US Female)"),
    ("en-US-JennyNeural", "Jenny (US Female)"),
    ("en-US-AnaNeural", "Ana (US Playful)"),
    ("en-US-AndrewNeural", "Andrew (US Male)"),
    ("en-US-BrianNeural", "Brian (US Male)"),
    ("en-US-GuyNeural", "Guy (US Male)"),
    ("en-IN-NeerjaNeural", "Neerja (India Female)"),
    ("en-IN-PrabhatNeural", "Prabhat (India Male)"),
    ("en-GB-SoniaNeural", "Sonia (UK Female)"),
    ("en-GB-RyanNeural", "Ryan (UK Male)"),
]

HTML_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "pulse_studio.html")
writer = ThreadPoolExecutor(max_workers=1)        # database writes, in order, off the main loop


def load_page():
    with open(HTML_PATH, "r", encoding="utf-8") as f:
        return f.read()


def set_volume(percent):
    return max(0, min(100, int(percent)))


def set_voice(voice_id):
    allowed = {vid for vid, _ in VOICES}
    chosen = voice_id if voice_id in allowed else "en-US-AriaNeural"
    v.TTS_VOICE = chosen
    return chosen


def backup():
    columns = {"samples": "ts,ch,avg,lo,hi", "events": "ts,text", "notes": "id,ts,text", "chat": "ts,role,content"}
    return {t: {"columns": c.split(","), "rows": [list(r) for r in k.run(f"SELECT {c} FROM {t}")]}
            for t, c in columns.items()}


def saved_volume():
    rows = k.run("SELECT value FROM settings WHERE name='volume'")
    return set_volume(rows[0][0] if rows else 65)


def saved_voice():
    rows = k.run("SELECT value FROM settings WHERE name='voice'")
    default_voice = os.environ.get("TTS_VOICE", "en-US-AriaNeural")
    return set_voice(rows[0][0] if rows else default_voice)


async def main():
    from openai import OpenAI
    if not os.environ.get("KELVIN_KEY"):
        sys.exit("Missing setting: KELVIN_KEY")
    or_key = os.environ.get("OPENROUTER_API_KEY")
    gemini_key = os.environ.get("GEMINI_API_KEY")
    groq_key = os.environ.get("GROQ_API_KEY")
    if not or_key and not gemini_key and not groq_key:
        sys.exit("Missing setting: set GEMINI_API_KEY, GROQ_API_KEY, or OPENROUTER_API_KEY")

    client = OpenAI(api_key=or_key, base_url="https://openrouter.ai/api/v1") if or_key else None
    model = k.MODEL
    active_brain = k.GEMINI_MODEL if gemini_key else model
    state = {"volume": saved_volume(), "voice": saved_voice(), "muted": False, "emo": "neutral"}
    ui_clients = set()
    main_loop = asyncio.get_running_loop()

    def snapshot():
        snap = {
            "volume": state["volume"],
            "voice": state["voice"],
            "muted": state["muted"],
            "emo": state["emo"],
            "alarm": k.latest["alarm"],
            "alarm_armed": k._alarm_armed,
            "ch_names": k._channel_names,
            "notes": k.list_notes(),
            "device": k.send_command is not None,
        }
        snap.update(k.email_status())
        return snap

    async def notify_ui(payload):
        if not ui_clients:
            return
        msg = json.dumps(payload)
        for u in list(ui_clients):
            try:
                await u.send(msg)
            except Exception:
                ui_clients.discard(u)

    k.email_notify_callback = lambda msg: asyncio.run_coroutine_threadsafe(notify_ui({"log": msg}), main_loop)

    async def device(ws):
        pcm, recording, tasks = bytearray(), False, set()
        lock, loop = asyncio.Lock(), asyncio.get_running_loop()
        k.on_device_reconnect()

        def send(text):
            if text.startswith("set_alarm "):
                try:
                    k.latest["alarm"] = float(text.split()[1])
                except Exception:
                    pass
            elif text.startswith("set_buzzer "):
                state["muted"] = text.strip().endswith("1")
            elif text.startswith("emo "):
                state["emo"] = text.split()[1].strip()
            elif text.startswith("vol "):
                try:
                    state["volume"] = set_volume(int(float(text.split()[1])))
                    k.run("INSERT OR REPLACE INTO settings VALUES('volume',?)", (str(state["volume"]),))
                except Exception:
                    pass
            asyncio.run_coroutine_threadsafe(ws.send(text), loop).result(5)

        k.send_command = send
        await ws.send(f"vol {state['volume']}")
        if not k._alarm_armed:
            state["muted"] = True
            await ws.send("set_buzzer 1")
        await notify_ui({"state": snapshot()})

        def start(job):
            task = asyncio.create_task(job)
            tasks.add(task)
            task.add_done_callback(tasks.discard)

        async def answer(audio):
            async with lock:
                await v.reply(ws, audio, client, model, notify=notify_ui)
                await notify_ui({"state": snapshot()})

        async def alert(text):
            async with lock:
                while recording:
                    await asyncio.sleep(0.5)
                print("Alert:", text, flush=True)
                await notify_ui({"log": f"Alert: {text}"})
                try:
                    await ws.send("say")
                    await ws.send("emo surprised")
                    state["emo"] = "surprised"
                    await notify_ui({"state": snapshot()})
                    await v.send_speech(ws, text)
                except Exception as e:
                    print("Alert error:", e, flush=True)
                    await notify_ui({"log": f"Alert error: {e}"})
                finally:
                    try:
                        await ws.send("end")
                    except websockets.ConnectionClosed:
                        pass

        try:
            async for msg in ws:
                if isinstance(msg, bytes):
                    if recording and len(pcm) < 300000:
                        pcm.extend(msg)
                elif msg == "start":
                    pcm, recording = bytearray(), True
                elif msg == "end":
                    recording = False
                    start(answer(bytes(pcm)))
                else:
                    prev_alarm = k.latest["alarm"]
                    parsed, voice_warn, incidents = k.parse_and_detect(msg)
                    if parsed:
                        writer.submit(k.persist_parsed, parsed).add_done_callback(
                            lambda f: f.exception() and print("Save error:", f.exception()))
                    if k.latest["alarm"] != prev_alarm:
                        await notify_ui({"state": snapshot()})
                    if voice_warn:
                        start(alert(voice_warn))
                    if incidents:
                        k.dispatch_incidents_async(incidents)
        finally:
            if k.send_command is send:
                k.send_command = None
            await notify_ui({"state": snapshot()})

    async def control(ws):
        async def status():
            while True:
                age = round(k.time.time() - k.latest["ts"], 1) if k.latest["ts"] else None
                relay_on = (k.send_command is None) and (age is not None and age < 15)
                await ws.send(json.dumps({
                    "temps": k.latest["temps"],
                    "ts": round(k.latest["ts"], 3) if k.latest["ts"] else 0,
                    "age": age,
                    "device": k.send_command is not None,
                    "relay": relay_on,
                }))
                await asyncio.sleep(0.25)

        ui_clients.add(ws)
        hist = await asyncio.to_thread(k.recent_history, 15)
        await ws.send(json.dumps({"volume": state["volume"], "voice": state["voice"], "state": snapshot(), "history": hist}))
        ticker = asyncio.create_task(status())
        try:
            async for msg in ws:
                data = json.loads(msg)
                if "usb_temps" in data and k.send_command is None:
                    vals = data["usb_temps"]
                    if isinstance(vals, list) and len(vals) == 6:
                        if k.latest["alarm"] is None and isinstance(data.get("usb_alarm"), (int, float)):
                            k.latest["alarm"] = float(data["usb_alarm"])
                        line = ",".join("nan" if x is None else f"{float(x):.3f}" for x in vals)
                        parsed, _, incidents = k.parse_and_detect(line)
                        if parsed:
                            writer.submit(k.persist_parsed, parsed).add_done_callback(
                                lambda f: f.exception() and print("Save error:", f.exception()))
                        if incidents:
                            k.dispatch_incidents_async(incidents)
                if data.get("backup"):
                    await ws.send(json.dumps({"backup": await asyncio.to_thread(backup)}))
                if "volume" in data:
                    state["volume"] = set_volume(data["volume"])
                    await asyncio.to_thread(
                        k.run, "INSERT OR REPLACE INTO settings VALUES('volume',?)", (str(state["volume"]),))
                    if k.send_command:
                        await asyncio.to_thread(k.send_command, f"vol {state['volume']}")
                    await notify_ui({"state": snapshot()})
                if "voice" in data:
                    state["voice"] = set_voice(data["voice"])
                    await asyncio.to_thread(
                        k.run, "INSERT OR REPLACE INTO settings VALUES('voice',?)", (state["voice"],))
                    await notify_ui({"voice": state["voice"], "state": snapshot(), "log": f"[Voice changed to {state['voice']}]"})
                if data.get("cmd"):
                    cmd_str = str(data["cmd"])
                    if cmd_str.startswith("set_alarm "):
                        await asyncio.to_thread(k.set_alarm_armed, True)
                    res = await asyncio.to_thread(k.to_logger, cmd_str)
                    await notify_ui({"state": snapshot(), "log": f"[Device] {cmd_str} -> {res}"})
                if "alarm_armed" in data:
                    res = await asyncio.to_thread(k.set_alarm_armed, data["alarm_armed"])
                    await notify_ui({"state": snapshot(), "log": f"[Alarm] {res}"})
                if data.get("add_note"):
                    await asyncio.to_thread(k.remember, str(data["add_note"]))
                    await notify_ui({"state": snapshot()})
                if "del_note" in data:
                    await asyncio.to_thread(k.forget, int(data["del_note"]))
                    await notify_ui({"state": snapshot()})
                if "ch_name" in data:
                    cn = data["ch_name"]
                    await asyncio.to_thread(k.name_channel, cn.get("ch"), cn.get("name", ""))
                    await notify_ui({"state": snapshot()})
                if "email_cfg" in data:
                    ec = data["email_cfg"]
                    res = await asyncio.to_thread(
                        k.configure_email,
                        enabled=ec.get("on"),
                        email=ec.get("to"),
                        cooldown=ec.get("cooldown"),
                    )
                    await notify_ui({"state": snapshot(), "log": f"[Email] {res}"})
                if data.get("email_send"):
                    es = data["email_send"]
                    try:
                        res = await asyncio.to_thread(
                            k.send_email_now,
                            subject=str(es.get("subject", "")),
                            note=str(es.get("note", "")),
                        )
                        await notify_ui({"log": f"[Email] {res}"})
                    except Exception as e:
                        await notify_ui({"log": f"[Email error] {e}"})
                if data.get("ask"):
                    try:
                        answer = await asyncio.to_thread(k.ask, client, model, data["ask"])
                    except Exception as e:
                        answer = f"AI error: {e}"
                    await ws.send(json.dumps({"answer": re.sub(r"\[\w+\]", "", answer or "").strip()}))
                    await notify_ui({"state": snapshot()})
        finally:
            ui_clients.discard(ws)
            ticker.cancel()

    async def handler(ws):
        url = urlparse(ws.request.path)
        if parse_qs(url.query).get("key", [""])[0] != os.environ["KELVIN_KEY"]:
            await ws.close(1008, "wrong key")
            return
        try:
            await (control if url.path == "/ui" else device)(ws)
        except websockets.ConnectionClosed:
            pass

    def web(connection, request):
        if request.headers.get("Upgrade", "").lower() == "websocket":
            return None
        response = connection.respond(200, load_page())
        del response.headers["Content-Type"]
        response.headers["Content-Type"] = "text/html; charset=utf-8"
        return response

    port = int(os.environ.get("PORT", 8765))
    async with websockets.serve(handler, "0.0.0.0", port, process_request=web,
                                ping_interval=None, max_size=2**20):
        print(f"Pulse cloud running on port {port} ({active_brain})", flush=True)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())