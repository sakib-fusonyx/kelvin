"""
KELVIN in the cloud: device voice + data, and a control page with a volume slider.
Environment variables: GROQ_API_KEY, KELVIN_KEY, TURSO_DATABASE_URL, TURSO_AUTH_TOKEN
"""
import asyncio, json, os, re, sys
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import parse_qs, urlparse
import websockets
import kelvin_brain as k
import kelvin_voice as v

PAGE = """<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Kelvin</title>
<style>:root{color-scheme:light dark}body{font:16px system-ui;max-width:520px;margin:auto;padding:16px}
input,button{font:inherit;padding:8px}input[type=range],#q{width:100%;box-sizing:border-box}pre{white-space:pre-wrap}</style>
<h2>Kelvin</h2>
<p><input id="key" type="password" placeholder="Access key"> <button id="go">Connect</button> <span id="st"></span></p>
<p><button id="bk">Download backup</button></p>
<p>AI voice volume: <b id="vn">-</b>%<br><input id="vol" type="range" min="0" max="100"></p>
<pre id="temps"></pre><pre id="log"></pre>
<input id="q" placeholder="Ask Kelvin and press Enter">
<script>
const $=id=>document.getElementById(id);let ws;
$("key").value=localStorage.getItem("kkey")||"";
function connect(){ws&&ws.close();localStorage.setItem("kkey",$("key").value);
 ws=new WebSocket((location.protocol=="https:"?"wss://":"ws://")+location.host+"/ui?key="+encodeURIComponent($("key").value));
 ws.onopen=()=>$("st").textContent="connected";ws.onclose=()=>$("st").textContent="not connected";
 ws.onmessage=e=>{const m=JSON.parse(e.data);
  if(m.backup){const a=document.createElement("a");a.href=URL.createObjectURL(new Blob([JSON.stringify(m.backup)],{type:"application/json"}));a.download="kelvin-backup-"+new Date().toISOString().slice(0,10)+".json";a.click()}
  if("volume" in m){$("vol").value=m.volume;$("vn").textContent=m.volume}
  if(m.temps)$("temps").textContent=m.temps.map((t,i)=>"T"+(i+1)+": "+(t==null?"--":t.toFixed(1)+" C")).join("\\n")+"\\nData age: "+(m.age==null?"none yet":m.age+" s");
  if(m.answer)$("log").textContent+="Kelvin: "+m.answer+"\\n"}}
$("go").onclick=connect;
$("bk").onclick=()=>ws&&ws.send(JSON.stringify({backup:true}));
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


def backup():
    columns = {"samples": "ts,ch,avg,lo,hi", "events": "ts,text", "notes": "id,ts,text", "chat": "ts,role,content"}
    return {t: {"columns": c.split(","), "rows": [list(r) for r in k.run(f"SELECT {c} FROM {t}")]}
            for t, c in columns.items()}


def saved_volume():
    rows = k.run("SELECT value FROM settings WHERE name='volume'")
    return set_volume(rows[0][0] if rows else 65)


def find_alerts(msg, hot):
    """Spoken warnings for one line from the logger."""
    event = re.match(r"# T(\d) (no probe|FAULT|BOARD ERROR)", msg)
    if event:
        what = {"no probe": "is unplugged", "FAULT": "has a fault", "BOARD ERROR": "has a board error"}
        return f"Warning. Channel T{event[1]} {what[event[2]]}."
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
    from groq import Groq
    missing = [n for n in ("GROQ_API_KEY", "KELVIN_KEY") if not os.environ.get(n)]
    if missing:
        sys.exit("Missing settings: " + ", ".join(missing))
    client = Groq()
    have = [m.id for m in client.models.list().data]
    model = next((m for m in k.PREFERRED_MODELS if m in have), None)
    if not model:
        sys.exit("No preferred model available. Yours: " + ", ".join(have))
    state = {"volume": saved_volume()}

    async def device(ws):
        pcm, recording, tasks, hot = bytearray(), False, set(), set()
        lock, loop = asyncio.Lock(), asyncio.get_running_loop()
        send = lambda text: asyncio.run_coroutine_threadsafe(ws.send(text), loop).result(5)
        k.send_command = send

        def start(job):
            task = asyncio.create_task(job)
            tasks.add(task)
            task.add_done_callback(tasks.discard)

        async def answer(audio):
            async with lock:
                await v.reply(ws, audio, client, model)

        async def alert(text):
            async with lock:
                while recording:
                    await asyncio.sleep(0.5)
                print("Alert:", text, flush=True)
                try:
                    await ws.send("say")
                    await ws.send("emo surprised")
                    for part in v.split_text(text):
                        res = await asyncio.to_thread(
                            client.audio.speech.create, model="canopylabs/orpheus-v1-english",
                            voice=v.VOICE, input=part, response_format="wav")
                        sound = v.to_robot_audio(await asyncio.to_thread(res.read))
                        for i in range(0, len(sound), 1024):
                            await ws.send(sound[i:i + 1024])
                except Exception as e:
                    print("Alert error:", e, flush=True)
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
                    writer.submit(k.handle_line, msg).add_done_callback(
                        lambda f: f.exception() and print("Save error:", f.exception()))
                    text = find_alerts(msg, hot)
                    if text:
                        start(alert(text))
        finally:
            if k.send_command is send:
                k.send_command = None

    async def control(ws):
        async def status():
            while True:
                age = round(k.time.time() - k.latest["ts"]) if k.latest["ts"] else None
                await ws.send(json.dumps({"temps": k.latest["temps"], "age": age}))
                await asyncio.sleep(2)

        await ws.send(json.dumps({"volume": state["volume"]}))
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
                if data.get("ask"):
                    try:
                        answer = await asyncio.to_thread(k.ask, client, model, data["ask"])
                    except Exception as e:
                        answer = f"AI error: {e}"
                    await ws.send(json.dumps({"answer": re.sub(r"\[\w+\]", "", answer or "").strip()}))
        finally:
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
        print(f"Kelvin cloud running on port {port} ({model})", flush=True)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
