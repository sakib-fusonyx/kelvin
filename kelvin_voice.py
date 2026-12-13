"""
PULSE voice server. Keep it in the same folder as kelvin_brain.py.
  pip install -r requirements.txt
  python kelvin_voice.py            (or: python kelvin_voice.py COM9)
"""
import asyncio, io, os, re, sys, threading, time, wave
import av
import edge_tts
import numpy as np
import speech_recognition as sr
import websockets
from scipy.signal import butter, sosfilt
import kelvin_brain as k

VOICE_LEVEL = 13500       # full clean signal; ESP32 applies perceptual 0..100% volume
TTS_VOICE = os.environ.get("TTS_VOICE", "en-US-AriaNeural")
GROQ_STT_MODEL = "whisper-large-v3-turbo"
_groq_stt_cache = None

k.SYSTEM += """
Your reply is spoken aloud: under 180 characters, plain sentences, no lists or symbols.
Start with one mood tag: [neutral] [happy] [excited] [sad] [surprised] [love]."""


def split_text(text, limit=600):
    parts, cur = [], ""
    for word in text.split():
        if len(cur) + len(word) + 1 > limit:
            parts.append(cur)
            cur = ""
        cur = (cur + " " + word).strip()
    return (parts + [cur] if cur else parts)[:3]


def clean_for_speech(text):
    text = re.sub(r"[*_`#]+", "", text)
    return re.sub(r"\s+", " ", text).strip()


def to_robot_audio_16k(pcm_16k):
    """High-pass, normalize RMS, and soft-clip 16 kHz mono s16 PCM for the ESP32."""
    if len(pcm_16k) < 4:
        return b""
    x = np.frombuffer(pcm_16k, "<i2").astype(float)
    x = sosfilt(butter(2, 250, "highpass", fs=16000, output="sos"), x)
    x *= VOICE_LEVEL / max(np.sqrt(np.mean(x ** 2)), 1.0)
    return (np.tanh(x / 30000.0) * 30000.0).astype("<i2").tobytes()


def mp3_to_robot_audio(mp3_bytes):
    """Decode Edge TTS MP3 bytes -> 16 kHz mono s16 PCM without system ffmpeg."""
    if not mp3_bytes:
        return b""
    resampler = av.AudioResampler(format="s16", layout="mono", rate=16000)
    chunks = []
    with av.open(io.BytesIO(mp3_bytes), format="mp3") as container:
        for frame in container.decode(audio=0):
            for out in resampler.resample(frame):
                chunks.append(out.to_ndarray().reshape(-1).astype("<i2").tobytes())
        for out in resampler.resample(None):
            chunks.append(out.to_ndarray().reshape(-1).astype("<i2").tobytes())
    return to_robot_audio_16k(b"".join(chunks))


async def speak_pcm(text, voice=None):
    """Synthesize text with Edge TTS and return 16 kHz mono PCM for the ESP32."""
    chosen = voice or TTS_VOICE
    mp3 = bytearray()
    async for chunk in edge_tts.Communicate(text, chosen).stream():
        if chunk["type"] == "audio":
            mp3.extend(chunk["data"])
    return await asyncio.to_thread(mp3_to_robot_audio, bytes(mp3))


async def send_speech(ws, text):
    """Synthesize and stream speech at full speed into the ESP32 prebuffer."""
    cleaned = clean_for_speech(text)
    if not cleaned:
        return
    for part in split_text(cleaned, limit=600):
        audio = await speak_pcm(part)
        for i in range(0, len(audio), 2048):
            await ws.send(audio[i:i + 2048])
            await asyncio.sleep(0.002)


def _get_groq_stt(groq_key):
    global _groq_stt_cache
    if _groq_stt_cache and _groq_stt_cache[0] == groq_key:
        return _groq_stt_cache[1]
    from openai import OpenAI
    c = OpenAI(api_key=groq_key, base_url="https://api.groq.com/openai/v1")
    _groq_stt_cache = (groq_key, c)
    return c


def transcribe(pcm):
    """Transcribe 16 kHz mono s16 PCM using Groq Whisper (if key set) or Google Speech."""
    groq_key = os.environ.get("GROQ_API_KEY")
    if groq_key:
        try:
            buf = io.BytesIO()
            with wave.open(buf, "wb") as w:
                w.setnchannels(1)
                w.setsampwidth(2)
                w.setframerate(16000)
                w.writeframes(pcm)
            gclient = _get_groq_stt(groq_key)
            return gclient.audio.transcriptions.create(
                file=("q.wav", buf.getvalue()),
                model=GROQ_STT_MODEL,
                language="en",
            ).text.strip()
        except Exception as e:
            print("Groq STT error, falling back to Google STT:", e, flush=True)

    recognizer = sr.Recognizer()
    try:
        return recognizer.recognize_google(sr.AudioData(pcm, 16000, 2), language="en-US").strip()
    except sr.UnknownValueError:
        return ""


async def reply(ws, pcm, client, model, notify=None):
    async def log_ui(msg):
        if notify:
            await notify({"log": msg})

    try:
        t0 = time.monotonic()
        if len(pcm) < 16000:                       # under half a second
            await log_ui("[Voice: clip too short — hold longer]")
            return
        heard = await asyncio.to_thread(transcribe, pcm)
        t1 = time.monotonic()
        print("\nYou said:", heard, flush=True)
        if not heard:
            await log_ui("[Voice: could not hear any speech]")
            return
        await log_ui(f"You (voice): {heard}")
        answer = await asyncio.to_thread(k.ask, client, model, heard) or ""
        t2 = time.monotonic()
        tag = re.search(r"\[(\w+)\]", answer)
        text = re.sub(r"\[\w+\]", "", answer).strip()
        print("Pulse:", text, flush=True)
        await log_ui(f"Pulse (voice): {text}")
        await ws.send("emo " + (tag.group(1).lower() if tag else "neutral"))
        await send_speech(ws, text)
        t3 = time.monotonic()
        timing = f"[Timing] stt={t1-t0:.2f}s llm={t2-t1:.2f}s tts={t3-t2:.2f}s total={t3-t0:.2f}s"
        print(timing, flush=True)
        await log_ui(timing)
    except Exception as e:
        print("Voice error:", e, flush=True)
        await log_ui(f"Voice error: {e}")
    finally:
        try:
            await ws.send("end")
        except websockets.ConnectionClosed:
            pass


async def serve(client, model):
    async def handler(ws):
        print("\n[Pulse connected over Wi-Fi]")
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
        print("\n[Pulse Wi-Fi disconnected]")

    async with websockets.serve(handler, "0.0.0.0", 8765, ping_interval=None, max_size=None):
        await asyncio.Future()


def main():
    from openai import OpenAI
    or_key = os.environ.get("OPENROUTER_API_KEY")
    if not or_key and not os.environ.get("GEMINI_API_KEY") and not os.environ.get("GROQ_API_KEY"):
        sys.exit("Set GEMINI_API_KEY, GROQ_API_KEY, or OPENROUTER_API_KEY in this window.")
    client = OpenAI(api_key=or_key, base_url="https://openrouter.ai/api/v1") if or_key else None
    model = k.MODEL
    port = sys.argv[1] if len(sys.argv) > 1 else None
    threading.Thread(target=k.usb_loop, args=(port,), daemon=True).start()
    threading.Thread(target=lambda: asyncio.run(serve(client, model)), daemon=True).start()
    active = k.GEMINI_MODEL if os.environ.get("GEMINI_API_KEY") else model
    print(f"Pulse voice ready ({active}). Speak into the device, or type here.")
    while True:
        q = input("\nYou: ").strip()
        if q.lower() in ("exit", "quit"):
            break
        if q:
            try:
                print("Pulse:", re.sub(r"\[\w+\]", "", k.ask(client, model, q) or "").strip())
            except Exception as e:
                print("AI error:", e)


if __name__ == "__main__":
    main()