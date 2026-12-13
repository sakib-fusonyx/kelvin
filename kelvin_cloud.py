"""
PULSE in the cloud: device voice + data, and full two-way UI control/sync.
Environment variables: KELVIN_KEY, TURSO_DATABASE_URL, TURSO_AUTH_TOKEN,
  plus GEMINI_API_KEY and/or OPENROUTER_API_KEY
Optional: GROQ_API_KEY (Whisper STT), TTS_VOICE (default voice)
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

PAGE = """<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Pulse</title>
<style>:root{color-scheme:light dark}body{font:16px system-ui;max-width:520px;margin:auto;padding:16px}
input,button,select{font:inherit;padding:8px}input[type=range],#q,#voice{width:100%;box-sizing:border-box}pre{white-space:pre-wrap}</style>
<h2>Pulse</h2>
<p><input id="key" type="password" placeholder="Access key"> <button id="go">Connect</button> <span id="st"></span></p>
<p><button id="bk">Download backup</button></p>
<p>AI voice:<br><select id="voice">""" + "".join(
    f'<option value="{vid}">{label}</option>' for vid, label in VOICES
) + """</select></p>
<p>AI voice volume: <b id="vn">-</b>%<br><input id="vol" type="range" min="0" max="100"></p>
<pre id="temps"></pre><pre id="log"></pre>
<input id="q" placeholder="Ask Pulse and press Enter">
<script>
const $=id=>document.getElementById(id);let ws;
$("key").value=localStorage.getItem("kkey")||"";
function connect(){ws&&ws.close();localStorage.setItem("kkey",$("key").value);
 ws=new WebSocket((location.protocol=="https:"?"wss://":"ws://")+location.host+"/ui?key="+encodeURIComponent($("key").value));
 ws.onopen=()=>$("st").textContent="connected";ws.onclose=()=>$("st").textContent="not connected";
 ws.onmessage=e=>{const m=JSON.parse(e.data);
  if(m.backup){const a=document.createElement("a");a.href=URL.createObjectURL(new Blob([JSON.stringify(m.backup)],{type:"application/json"}));a.download="pulse-backup-"+new Date().toISOString().slice(0,10)+".json";a.click()}
  if("volume" in m){$("vol").value=m.volume;$("vn").textContent=m.volume}
  if(m.voice)$("voice").value=m.voice;
  if(m.temps)$("temps").textContent=m.temps.map((t,i)=>"T"+(i+1)+": "+(t==null?"--":t.toFixed(1)+" C")).join("\\n")+"\\nData age: "+(m.age==null?"none yet":m.age+" s");
  if(m.answer)$("log").textContent+="Pulse: "+m.answer+"\\n";
  if(m.log)$("log").textContent+=m.log+"\\n"}}
$("go").onclick=connect;
$("bk").onclick=()=>ws&&ws.send(JSON.stringify({backup:true}));
$("voice").onchange=()=>ws&&ws.send(JSON.stringify({voice:$("voice").value}));
$("vol").oninput=()=>$("vn").textContent=$("vol").value;
$("vol").onchange=()=>ws&&ws.send(JSON.stringify({volume:+$("vol").value}));
$("q").onkeydown=e=>{if(e.key=="Enter"&&ws&&$("q").value){ws.send(JSON.stringify({ask:$("q").value}));$("log").textContent+="You: "+$("q").value+"\\n";$("q").value=""}};
if($("key").value)connect();
</script>"""

writer = ThreadPoolExecutor(max_workers=1)        # database writes, in order, off the main loop


def set_volume(percent):
    percent = max(0, min(100, int(percent)))
    v.VOICE_LEVEL = percent * 180                  # 65 % is about the old loudness
    return percent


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


def find_alerts(msg, hot):
    """Spoken warnings for one line from the logger."""
    event = re.match(r"# T(\d) (no probe|FAULT|BOARD ERROR)", msg)
    if event:
        what = {"no probe": "is unplugged", "FAULT": "has a fault", "BOARD ERROR": "has a board error"}
        return f"Warning. Channel T{event[1]} {what[event[2]]}."
    if msg.startswith("#"):
        return None
    parts, limit, new = msg.split(","), k.latest["alarm"], []
    if len(parts) != 6 or limit is None:
        return None
    for i, p in enumerate(parts):
        t = float(p)                                 # "nan" compares False both ways
        if t > limit and i not in hot:
            hot.add(i)
            new.append(f"T{i + 1} is at {t:.0f} degrees")
        elif t < limit - 2 or p == "nan":
            hot.discard(i)
    return f"Warning. {', '.join(new)}, above the limit of {limit:.0f}." if new else None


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

    def snapshot():
        return {
            "volume": state["volume"],
            "voice": state["voice"],
            "muted": state["muted"],
            "emo": state["emo"],
            "alarm": k.latest["alarm"],
            "ch_names": k._channel_names,
            "notes": k.list_notes(),
            "device": k.send_command is not None,
        }

    async def notify_ui(payload):
        if not ui_clients:
            return
        msg = json.dumps(payload)
        for u in list(ui_clients):
            try:
                await u.send(msg)
            except Exception:
                ui_clients.discard(u)

    async def device(ws):
        pcm, recording, tasks, hot = bytearray(), False, set(), set()
        lock, loop = asyncio.Lock(), asyncio.get_running_loop()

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
            asyncio.run_coroutine_threadsafe(ws.send(text), loop).result(5)

        k.send_command = send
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
                    writer.submit(k.handle_line, msg).add_done_callback(
                        lambda f: f.exception() and print("Save error:", f.exception()))
                    if k.latest["alarm"] != prev_alarm:
                        await notify_ui({"state": snapshot()})
                    text = find_alerts(msg, hot)
                    if text:
                        start(alert(text))
        finally:
            if k.send_command is send:
                k.send_command = None
            await notify_ui({"state": snapshot()})

    async def control(ws):
        async def status():
            while True:
                age = round(k.time.time() - k.latest["ts"], 1) if k.latest["ts"] else None
                await ws.send(json.dumps({"temps": k.latest["temps"], "age": age, "device": k.send_command is not None}))
                await asyncio.sleep(0.5)

        ui_clients.add(ws)
        await ws.send(json.dumps({"volume": state["volume"], "voice": state["voice"], "state": snapshot()}))
        ticker = asyncio.create_task(status())
        try:
            async for msg in ws:
                data = json.loads(msg)
                if data.get("backup"):
                    await ws.send(json.dumps({"backup": await asyncio.to_thread(backup)}))
                if "volume" in data:
                    state["volume"] = set_volume(data["volume"])
                    await asyncio.to_thread(
                        k.run, "INSERT OR REPLACE INTO settings VALUES('volume',?)", (str(state["volume"]),))
                    await notify_ui({"state": snapshot()})
                if "voice" in data:
                    state["voice"] = set_voice(data["voice"])
                    await asyncio.to_thread(
                        k.run, "INSERT OR REPLACE INTO settings VALUES('voice',?)", (state["voice"],))
                    await notify_ui({"voice": state["voice"], "state": snapshot(), "log": f"[Voice changed to {state['voice']}]"})
                if data.get("cmd"):
                    res = await asyncio.to_thread(k.to_logger, str(data["cmd"]))
                    await notify_ui({"state": snapshot(), "log": f"[Device] {data['cmd']} -> {res}"})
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
        response = connection.respond(200, PAGE)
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