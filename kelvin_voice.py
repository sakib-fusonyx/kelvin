"""
KELVIN voice server. Keep it in the same folder as kelvin_brain.py.
  pip install groq pyserial websockets numpy scipy
  python kelvin_voice.py            (or: python kelvin_voice.py COM9)
"""
import asyncio, io, os, re, sys, threading, wave
import numpy as np
import websockets
from scipy.signal import butter, resample_poly, sosfilt
import kelvin_brain as k

VOICE = "austin"          # autumn, diana, hannah, austin, daniel, troy
VOICE_LEVEL = 12000       # louder: 14000, crackly: 9000
k.SYSTEM += """
Your reply is spoken aloud: under 180 characters, plain sentences, no lists or symbols.
Start with one mood tag: [neutral] [happy] [excited] [sad] [surprised] [love]."""


def split_text(text, limit=195):
    parts, cur = [], ""
    for word in text.split():
        if len(cur) + len(word) + 1 > limit:
            parts.append(cur)
            cur = ""
        cur = (cur + " " + word).strip()
    return (parts + [cur] if cur else parts)[:3]


def to_robot_audio(wav):
    """Groq WAV -> 16 kHz mono PCM, bass cut and loudness set."""
    channels = int.from_bytes(wav[22:24], "little")
    rate = int.from_bytes(wav[24:28], "little")
    data = wav[wav.find(b"data") + 8:]
    x = np.frombuffer(data[:len(data) // (2 * channels) * (2 * channels)], "<i2").astype(float)
    x = x.reshape(-1, channels).mean(axis=1)
    x = resample_poly(x, 16000, rate)
    x = sosfilt(butter(2, 250, "highpass", fs=16000, output="sos"), x)
    x *= VOICE_LEVEL / max(np.sqrt(np.mean(x ** 2)), 1)
    return (np.tanh(x / 30000) * 30000).astype("<i2").tobytes()


def transcribe(client, pcm):
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(16000)
        w.writeframes(pcm)
    return client.audio.transcriptions.create(
        file=("q.wav", buf.getvalue()), model="whisper-large-v3-turbo", language="en").text.strip()


async def reply(ws, pcm, client, model):
    try:
        if len(pcm) < 16000:                       # under half a second
            return
        heard = await asyncio.to_thread(transcribe, client, pcm)
        print("\nYou said:", heard)
        if not heard:
            return
        answer = await asyncio.to_thread(k.ask, client, model, heard) or ""
        tag = re.search(r"\[(\w+)\]", answer)
        text = re.sub(r"\[\w+\]", "", answer).strip()
        print("Kelvin:", text)
        await ws.send("emo " + (tag.group(1).lower() if tag else "neutral"))
        for part in split_text(text):
            res = await asyncio.to_thread(
                client.audio.speech.create, model="canopylabs/orpheus-v1-english",
                voice=VOICE, input=part, response_format="wav")
            audio = to_robot_audio(await asyncio.to_thread(res.read))
            for i in range(0, len(audio), 1024):
                await ws.send(audio[i:i + 1024])
    except Exception as e:
        print("Voice error:", e)
    finally:
        try:
            await ws.send("end")
        except websockets.ConnectionClosed:
            pass


async def serve(client, model):
    async def handler(ws):
        print("\n[Kelvin connected over Wi-Fi]")
        pcm, recording, tasks = bytearray(), False, set()
        try:
            async for msg in ws:
                if isinstance(msg, bytes):
                    if recording:
                        pcm.extend(msg)
                elif msg == "start":
                    pcm, recording = bytearray(), True
                elif msg == "end":
                    recording = False
                    t = asyncio.create_task(reply(ws, bytes(pcm), client, model))
                    tasks.add(t)
                    t.add_done_callback(tasks.discard)
                else:
                    k.handle_line(msg)
        except websockets.ConnectionClosed:
            pass
        print("\n[Kelvin Wi-Fi disconnected]")

    async with websockets.serve(handler, "0.0.0.0", 8765, ping_interval=None, max_size=None):
        await asyncio.Future()


def main():
    from groq import Groq
    if not os.environ.get("GROQ_API_KEY"):
        sys.exit("GROQ_API_KEY is not set in this window.")
    client = Groq()
    have = [m.id for m in client.models.list().data]
    model = next((m for m in k.PREFERRED_MODELS if m in have), None)
    if not model:
        sys.exit("No preferred model available. Yours: " + ", ".join(have))
    port = sys.argv[1] if len(sys.argv) > 1 else None
    threading.Thread(target=k.usb_loop, args=(port,), daemon=True).start()
    threading.Thread(target=lambda: asyncio.run(serve(client, model)), daemon=True).start()
    print(f"Kelvin voice ready ({model}). Speak into the device, or type here.")
    while True:
        q = input("\nYou: ").strip()
        if q.lower() in ("exit", "quit"):
            break
        if q:
            try:
                print("Kelvin:", re.sub(r"\[\w+\]", "", k.ask(client, model, q) or "").strip())
            except Exception as e:
                print("AI error:", e)


if __name__ == "__main__":
    main()
