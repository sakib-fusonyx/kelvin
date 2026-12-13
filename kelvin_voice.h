// PULSE voice add-on: hold the touch sensor, ask, release. Tap = switch screen.
// Library: "WebSockets" by Markus Sattler.  Keep this file beside the main .ino.
#pragma once
#include <WiFi.h>
#include <WebSocketsClient.h>
#include <ESP_I2S.h>
#include "freertos/stream_buffer.h"

// ---------------- EDIT THESE ----------------
const char *WIFI_SSID   = "Mannath";
const char *WIFI_PASS   = "nebisa@123";
const char *SERVER_HOST = "kelvin-sakib.onrender.com";   // no https://
const char *ACCESS_KEY  = "Sakib@1234567890";             // same as KELVIN_KEY on Render
const int   MIC_GAIN    = 4;
// --------------------------------------------
#define I2S_BCLK 27
#define I2S_WS    4
#define I2S_DOUT 22
#define I2S_DIN  34
#define HOLD_MS 350
#define MAX_TALK_MS 8000

I2SClass i2s;
WebSocketsClient ws;
StreamBufferHandle_t audioBuf = NULL;
volatile bool linkUp = false, talkWanted = false, replyDone = false;
volatile bool i2sReady = false;
uint32_t thinkSince = 0;

void goIdle() {
  mode = M_IDLE;
  view = V_FACE;
  lastViewChange = millis();
  emoOverrideUntil = millis() + 4000;       // keep the reply's mood a little longer
}

void onWs(WStype_t type, uint8_t *data, size_t len) {
  if (type == WStype_CONNECTED) {
    linkUp = true;
    char s[24];
    snprintf(s, sizeof(s), "alarm %.1f C", (float)alarmC);
    ws.sendTXT(s);
    Serial.println(F("# WS connected"));
  } else if (type == WStype_DISCONNECTED) {
    linkUp = false;
    talkWanted = false;
    replyDone = true;
    if (audioBuf) xStreamBufferReset(audioBuf);
    if (mode != M_IDLE) goIdle();
    Serial.println(F("# WS disconnected"));
  } else if (type == WStype_TEXT) {
    String m;
    m.reserve(len);
    for (size_t i = 0; i < len; i++) m += (char)data[i];
    m.trim();

    if (m == "end") {
      replyDone = true;
    } else if (m == "say") {
      if (mode == M_IDLE) {
        if (audioBuf) xStreamBufferReset(audioBuf);
        replyDone = false;
        mode = M_THINK;
        thinkSince = millis();
      }
    } else if (m.startsWith("set_alarm ")) {
      String arg = m.substring(10);
      arg.trim();
      if (arg.length() > 0 && (isDigit(arg[0]) || arg[0] == '.')) {
        float v = arg.toFloat();
        if (v >= 0.0f && v <= 1800.0f) {
          alarmC = v;
          saveSettings();
          char s[24];
          snprintf(s, sizeof(s), "alarm %.1f C", (float)alarmC);
          ws.sendTXT(s);
          Serial.printf("# Cloud set alarm -> %.1f C\n", (float)alarmC);
        }
      }
    } else if (m.startsWith("set_buzzer ")) {
      String arg = m.substring(11);
      arg.trim();
      buzzMuted = (arg.toInt() == 1);
      saveSettings();
      Serial.printf("# Cloud set buzzer -> %s\n", buzzMuted ? "MUTED" : "ON");
    } else if (m.startsWith("emo ")) {
      String e = m.substring(4);
      e.trim();
      emoOverride = e == "happy" ? E_HAPPY :
                    e == "excited" ? E_EXCITED :
                    e == "sad" ? E_SAD :
                    e == "surprised" ? E_SURPRISED :
                    e == "love" ? E_LOVE : E_NEUTRAL;
      emoOverrideUntil = millis() + 60000;
    }
  } else if (type == WStype_BIN && (mode == M_THINK || mode == M_SPEAK)) {
    if (audioBuf) xStreamBufferSend(audioBuf, data, len, pdMS_TO_TICKS(5000));   // waits while the speaker catches up
  }
}

// reads the mic, keeps whichever stereo slot carries sound, sends 16-bit mono
void sendMic() {
  if (!i2sReady) {
    vTaskDelay(20);
    return;
  }
  static int32_t rx[1024];
  static int16_t out[512];
  static float dc = 0;
  int frames = i2s.readBytes((char *)rx, sizeof(rx)) / 8;
  if (frames <= 0) return;
  int32_t lo[2] = {INT32_MAX, INT32_MAX}, hi[2] = {INT32_MIN, INT32_MIN};
  for (int i = 0; i < frames; i++)
    for (int c = 0; c < 2; c++) {
      int32_t v = rx[i * 2 + c] >> 16;
      lo[c] = min(lo[c], v); hi[c] = max(hi[c], v);
    }
  int ch = (hi[1] - lo[1] > hi[0] - lo[0]) ? 1 : 0;
  int peak = 0;
  for (int i = 0; i < frames; i++) {
    float x = rx[i * 2 + ch] >> 16;
    dc += (x - dc) * 0.002f;
    out[i] = constrain((int)((x - dc) * MIC_GAIN), -32767, 32767);
    peak = max(peak, abs((int)out[i]));
  }
  micLevel = min(1.0f, peak / 12000.0f);
  ws.sendBIN((uint8_t *)out, frames * 2);
}

void sendData() {                             // always send to the cloud
  static uint32_t last = 0;
  static uint8_t seen[6] = {ST_OPEN, ST_OPEN, ST_OPEN, ST_OPEN, ST_OPEN, ST_OPEN};
  uint32_t now = millis();
  if (now - last < 500) return;          // the cloud needs data even with USB plugged in
  last = now;
  String line;
  for (int i = 0; i < 6; i++) {
    line += isnan(lastT[i]) ? String("nan") : String(lastT[i], 2);
    if (i < 5) line += ',';
    if (seen[i] != stableSt[i]) {
      seen[i] = stableSt[i];
      String ev = "# T" + String(i + 1) + " " + String(stName(seen[i]));
      ws.sendTXT(ev);
    }
  }
  ws.sendTXT(line);
}

void netTask(void *) {
  bool talking = false;
  uint32_t started = 0;
  for (;;) {
    ws.loop();
    if (talkWanted && !talking && linkUp && mode == M_IDLE) {
      talking = true;
      started = millis();
      if (audioBuf) xStreamBufferReset(audioBuf);
      replyDone = false;
      mode = M_LISTEN;
      ws.sendTXT("start");
      Serial.println(F("# Voice recording START"));
    }
    if (talking) {
      sendMic();
      if (!talkWanted || millis() - started > MAX_TALK_MS) {
        talking = false;
        talkWanted = false;
        ws.sendTXT("end");
        mode = M_THINK;
        thinkSince = millis();
        Serial.println(F("# Voice recording END -> thinking"));
      }
    } else {
      if (linkUp) sendData();
      if (mode == M_THINK && millis() - thinkSince > 30000) {
        Serial.println(F("# Think timeout -> idle"));
        goIdle();
      }
      vTaskDelay(5);
    }
  }
}

void playTask(void *) {
  static uint8_t in[514];
  static int32_t tx[514];
  bool playing = false;
  for (;;) {
    size_t have = audioBuf ? xStreamBufferBytesAvailable(audioBuf) : 0;
    if (!playing) {
      if (mode == M_THINK && (have > 8000 || replyDone)) {
        playing = true;
        mode = M_SPEAK;
      } else {
        vTaskDelay(10);
        continue;
      }
    }
    size_t n = audioBuf ? xStreamBufferReceive(audioBuf, in, 512, pdMS_TO_TICKS(20)) : 0;
    if ((n & 1) && audioBuf) n += xStreamBufferReceive(audioBuf, in + n, 1, pdMS_TO_TICKS(100));
    if (n < 2) {
      if (replyDone) {
        if (i2sReady) {
          memset(tx, 0, sizeof(tx));
          for (int i = 0; i < 4; i++) i2s.write((uint8_t *)tx, sizeof(tx));
        }
        playing = false;
        mouthOpen = 0;
        goIdle();
      }
      continue;
    }
    if (!i2sReady) continue;
    int samples = n / 2, peak = 0;
    for (int i = 0; i < samples; i++) {
      int16_t v = (int16_t)(in[i * 2] | (in[i * 2 + 1] << 8));
      peak = max(peak, abs((int)v));
      tx[i * 2] = tx[i * 2 + 1] = ((int32_t)v) << 16;
    }
    mouthOpen = min(1.0f, peak / 16000.0f);
    i2s.write((uint8_t *)tx, samples * 8);
  }
}

void voiceTouch(uint32_t now) {               // replaces handleTouch()
  static bool wasDown = false, held = false, prevSim = false;
  static uint32_t downAt = 0;

  if (simTalkActive != prevSim) {
    prevSim = simTalkActive;
    if (simTalkActive) {
      if (linkUp) {
        talkWanted = true;
      } else {
        simTalkActive = false;
        prevSim = false;
        Serial.println(F("# Voice test skipped: no AI connection (linkUp=0)"));
        eventKind = EV_UNPLUG;
        snprintf(eventText, sizeof(eventText), "No AI connection");
        eventUntil = now + 3000;
        view = V_FACE;
        lastViewChange = now;
      }
    } else {
      talkWanted = false;
    }
  }
  if (prevSim && !talkWanted && mode != M_LISTEN && mode != M_IDLE) {
    simTalkActive = false;
    prevSim = false;
  }

  bool down = touchPressed();
  if (down && !wasDown) { downAt = now; held = false; }
  if (down && !held && now - downAt > HOLD_MS) {
    held = true;
    if (linkUp) talkWanted = true;
    else {
      eventKind = EV_UNPLUG; snprintf(eventText, sizeof(eventText), "No AI connection");
      eventUntil = now + 3000; view = V_FACE; lastViewChange = now;
    }
  }
  if (!down && wasDown) {
    talkWanted = false;
    if (!held) { view = (view == V_FACE) ? V_DATA : V_FACE; lastViewChange = now; manualUntil = now + 30000; }
  }
  wasDown = down;
}

void voiceBegin() {
  i2s.setPins(I2S_BCLK, I2S_WS, I2S_DOUT, I2S_DIN);
  i2sReady = i2s.begin(I2S_MODE_STD, 16000, I2S_DATA_BIT_WIDTH_32BIT, I2S_SLOT_MODE_STEREO);
  if (!i2sReady) {
    Serial.println(F("# I2S failed (continuing without voice audio)"));
  }
  audioBuf = xStreamBufferCreate(32768, 1);
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS);           // does not block: logging works without Wi-Fi
  static String path = String("/ws?key=") + ACCESS_KEY;
  ws.beginSSL(SERVER_HOST, 443, path.c_str());
  ws.onEvent(onWs);
  ws.setReconnectInterval(3000);
  xTaskCreatePinnedToCore(netTask, "net", 12288, NULL, 2, NULL, 0);
  xTaskCreatePinnedToCore(playTask, "play", 4096, NULL, 3, NULL, 1);
}