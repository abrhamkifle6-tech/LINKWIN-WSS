/*
  LINKWIN WSS PTT firmware â€” classic ESP32 DevKit V1
  Hardware: MAX9814 analog microphone + PAM8403 analog amplifier.
  ESP32 core: 3.3.x (tested API target; compile on your installed 3.3.12).
  Library: WebSockets by Markus Sattler (Links2004), v2.7.2 recommended.

  Wiring:
    MAX9814 OUT -> GPIO34, VDD -> 3V3, GND -> GND
    GPIO25 DAC -> PAM8403 audio input (through AC coupling / suitable input circuit)
    PAM8403 speaker output -> speaker (never connect speaker directly to GPIO25)
    PTT button -> GPIO13 and GND (active LOW)
    RED LED -> GPIO15 via resistor; GREEN LED -> GPIO27 via resistor

  IMPORTANT TLS:
  Paste the correct root CA PEM for your deployed Render hostname into root_ca.h.
  Do not replace certificate validation with setInsecure() for real use.
*/
#include <Arduino.h>
#include <WiFi.h>
#include <WebSocketsClient.h>
#include <time.h>
#include "root_ca.h"

static const char* WIFI_SSID = "LINKWIN-LAB";
static const char* WIFI_PASSWORD = "12345678";
static const char* WS_HOST = "linkwin-wss-1.onrender.com";
static const uint16_t WS_PORT = 443;
static const char* WS_PATH = "/ws";
// Set this only in a local, uncommitted copy before flashing. Never commit a real token.
static const char* DEVICE_TOKEN = "SET_LOCAL_DEVICE_TOKEN";
static const char* DEVICE_ID = "radio-a";
static const char* ROOM_ID = "default";

constexpr uint8_t PIN_MIC = 34;
constexpr uint8_t PIN_DAC = 25;
constexpr uint8_t PIN_PTT = 13;
constexpr uint8_t PIN_RED = 15;
constexpr uint8_t PIN_GREEN = 27;
constexpr uint32_t SAMPLE_RATE = 8000;
constexpr uint16_t FRAME_SAMPLES = 160;
constexpr uint32_t SAMPLE_US = 1'000'000UL / SAMPLE_RATE;
constexpr size_t HEADER_BYTES = 12;
constexpr size_t FRAME_BYTES = HEADER_BYTES + FRAME_SAMPLES * 2;
constexpr size_t PLAYBACK_CAPACITY = 4096;

WebSocketsClient ws;
SemaphoreHandle_t wsMutex;
TaskHandle_t networkTaskHandle, captureTaskHandle, playbackTaskHandle;
portMUX_TYPE playbackMux = portMUX_INITIALIZER_UNLOCKED;
uint8_t txFrame[FRAME_BYTES];
int16_t playback[PLAYBACK_CAPACITY];
volatile uint32_t playWrite = 0;
volatile uint32_t playRead = 0;

bool wsConnected = false;
bool registered = false;
bool floorGranted = false;
bool pttWasPressed = false;
uint32_t sequenceNo = 0;
uint32_t lastHeartbeat = 0;
uint32_t lastStatus = 0;
uint32_t nextPlaybackAt = 0;
int32_t micBaselineQ8 = 2048L * 256;
uint32_t txFrames = 0, rxFrames = 0, rxDrops = 0, rxLastSequence = 0;
uint32_t rxGapFrames = 0;
bool websocketStarted = false;

static bool rootCaConfigured() {
  return ROOT_CA_PEM[0] != '\0' && strstr(ROOT_CA_PEM, "PASTE_") == nullptr;
}

void sendControl(const char* type, const char* value = nullptr) {
  if (!wsConnected || !wsMutex || xSemaphoreTake(wsMutex, pdMS_TO_TICKS(100)) != pdTRUE) return;
  char msg[192];
  if (strcmp(type, "register") == 0) {
    snprintf(msg, sizeof(msg),
      "{\"type\":\"register\",\"deviceId\":\"%s\",\"room\":\"%s\"}", DEVICE_ID, ROOM_ID);
  } else if (strcmp(type, "ptt") == 0) {
    snprintf(msg, sizeof(msg), "{\"type\":\"ptt\",\"state\":\"%s\"}", value ? value : "stop");
  } else {
    snprintf(msg, sizeof(msg), "{\"type\":\"heartbeat\"}");
  }
  ws.sendTXT(msg);
  xSemaphoreGive(wsMutex);
}

void onWebSocketEvent(WStype_t type, uint8_t* payload, size_t length) {
  switch (type) {
    case WStype_CONNECTED:
      wsConnected = true;
      websocketStarted = true;
      registered = false;
      floorGranted = false;
      Serial.println("[WSS] Connected; registering device");
      sendControl("register");
      break;
    case WStype_DISCONNECTED:
      wsConnected = false;
      registered = false;
      floorGranted = false;
      Serial.println("[WSS] Disconnected; auto-reconnect enabled");
      break;
    case WStype_TEXT: {
      char textBuffer[256];
      size_t copyLength = length < sizeof(textBuffer) - 1 ? length : sizeof(textBuffer) - 1;
      memcpy(textBuffer, payload, copyLength);
      textBuffer[copyLength] = '\0';
      String text(textBuffer);
      if (text.indexOf("\"registered\"") >= 0) {
        registered = true;
        Serial.println("[AUTH] Device registered");
      } else if (text.indexOf("\"granted\"") >= 0) {
        floorGranted = true;
        Serial.println("[PTT] Floor granted");
      } else if (text.indexOf("\"busy\"") >= 0) {
        floorGranted = false;
        Serial.println("[PTT] Channel busy");
      } else if (text.indexOf("\"released\"") >= 0 || text.indexOf("\"free\"") >= 0) {
        floorGranted = false;
      } else if (text.indexOf("\"error\"") >= 0) {
        Serial.printf("[SERVER] %s\n", text.c_str());
      }
      break;
    }
    case WStype_BIN:
      if (length != FRAME_BYTES || memcmp(payload, "LWA1", 4) != 0) break;
      uint32_t incomingSequence = (uint32_t)payload[4] | ((uint32_t)payload[5] << 8) | ((uint32_t)payload[6] << 16) | ((uint32_t)payload[7] << 24);
      uint16_t incomingSamples = (uint16_t)payload[8] | ((uint16_t)payload[9] << 8);
      uint16_t incomingRate = (uint16_t)payload[10] | ((uint16_t)payload[11] << 8);
      if (incomingSamples != FRAME_SAMPLES || incomingRate != SAMPLE_RATE) break;
      if (rxFrames > 0 && incomingSequence > rxLastSequence + 1) rxGapFrames += incomingSequence - rxLastSequence - 1;
      rxLastSequence = incomingSequence;
      for (uint16_t i = 0; i < FRAME_SAMPLES; ++i) {
        const size_t p = HEADER_BYTES + i * 2;
        int16_t sample = (int16_t)((uint16_t)payload[p] | ((uint16_t)payload[p + 1] << 8));
        portENTER_CRITICAL(&playbackMux);
        uint32_t next = (playWrite + 1) % PLAYBACK_CAPACITY;
        if (next == playRead) { portEXIT_CRITICAL(&playbackMux); ++rxDrops; break; }
        playback[playWrite] = sample;
        playWrite = next;
        portEXIT_CRITICAL(&playbackMux);
      }
      ++rxFrames;
      break;
    default:
      break;
  }
}

void connectNetwork() {
  WiFi.mode(WIFI_STA);
  WiFi.setSleep(false);
  WiFi.setAutoReconnect(true);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  Serial.printf("[WIFI] Connecting to %s\n", WIFI_SSID);
}

bool clockIsValid() { return time(nullptr) > 1700000000; }

void syncClock() {
  configTime(0, 0, "pool.ntp.org", "time.nist.gov");
  const uint32_t started = millis();
  while (!clockIsValid() && millis() - started < 15000) { delay(250); Serial.print("."); }
  Serial.println(clockIsValid() ? "\n[TLS] NTP clock synchronized" : "\n[TLS] NTP synchronization timed out");
}

void startWebSocket() {
  if (strcmp(DEVICE_TOKEN, "SET_LOCAL_DEVICE_TOKEN") == 0) { Serial.println("[AUTH] Set DEVICE_TOKEN in a local uncommitted sketch copy."); return; }
  if (!rootCaConfigured()) {
    Serial.println("[TLS] root_ca.h is not configured. Add the Render hostname's trusted root CA PEM.");
    return;
  }
  ws.setExtraHeaders((String("Authorization: Bearer ") + DEVICE_TOKEN + "\r\n").c_str());
  ws.setReconnectInterval(5000);
  ws.enableHeartbeat(15000, 5000, 2);
  syncClock();
  if (!clockIsValid()) { Serial.println("[TLS] Refusing WSS until the ESP32 clock is valid."); return; }
  websocketStarted = true;
  ws.beginSslWithCA(WS_HOST, WS_PORT, WS_PATH, ROOT_CA_PEM);
  Serial.printf("[WSS] Connecting to wss://%s%s\n", WS_HOST, WS_PATH);
}

void captureAndSendFrame() {
  memcpy(txFrame, "LWA1", 4);
  txFrame[4] = sequenceNo & 0xff;
  txFrame[5] = (sequenceNo >> 8) & 0xff;
  txFrame[6] = (sequenceNo >> 16) & 0xff;
  txFrame[7] = (sequenceNo >> 24) & 0xff;
  txFrame[8] = FRAME_SAMPLES & 0xff;
  txFrame[9] = FRAME_SAMPLES >> 8;
  txFrame[10] = SAMPLE_RATE & 0xff;
  txFrame[11] = SAMPLE_RATE >> 8;

  uint32_t target = micros();
  for (uint16_t i = 0; i < FRAME_SAMPLES; ++i) {
    while ((int32_t)(micros() - target) < 0) { yield(); }
    target += SAMPLE_US;
    int raw = analogRead(PIN_MIC);
    micBaselineQ8 += ((raw * 256L) - micBaselineQ8) / 128;
    int32_t sample = ((raw * 256L - micBaselineQ8) * 12) / 256;
    sample = constrain(sample, -32768L, 32767L);
    uint16_t u = (uint16_t)(int16_t)sample;
    txFrame[HEADER_BYTES + i * 2] = u & 0xff;
    txFrame[HEADER_BYTES + i * 2 + 1] = u >> 8;
  }
  bool sent = false;
  if (wsMutex && xSemaphoreTake(wsMutex, pdMS_TO_TICKS(100)) == pdTRUE) { sent = ws.sendBIN(txFrame, FRAME_BYTES); xSemaphoreGive(wsMutex); }
  if (sent) {
    ++sequenceNo;
    ++txFrames;
  }
}

void clearPlayback() {
  portENTER_CRITICAL(&playbackMux);
  playRead = playWrite;
  portEXIT_CRITICAL(&playbackMux);
}

void playbackOneSample() {
  if (pttWasPressed) { dacWrite(PIN_DAC, 128); return; }
  uint32_t now = micros();
  if ((int32_t)(now - nextPlaybackAt) < 0) return;
  nextPlaybackAt = now + SAMPLE_US;
  portENTER_CRITICAL(&playbackMux);
  bool empty = playRead == playWrite;
  int16_t s = empty ? 0 : playback[playRead];
  if (!empty) playRead = (playRead + 1) % PLAYBACK_CAPACITY;
  portEXIT_CRITICAL(&playbackMux);
  if (empty) { dacWrite(PIN_DAC, 128); return; }
  // ESP32 built-in DAC is 8-bit unsigned, centered at 128.
  int32_t dac = 128 + (s >> 8);
  dacWrite(PIN_DAC, (uint8_t)constrain(dac, 0, 255));
}

void captureTask(void*) {
  for (;;) {
    if (WiFi.status() == WL_CONNECTED && wsConnected && registered && floorGranted && pttWasPressed) captureAndSendFrame();
    else vTaskDelay(pdMS_TO_TICKS(2));
  }
}

void playbackTask(void*) {
  for (;;) {
    playbackOneSample();
    delayMicroseconds(SAMPLE_US);
    taskYIELD();
  }
}

void networkTask(void*) {
  uint32_t lastWifiAttempt = 0;
  for (;;) {
    if (WiFi.status() != WL_CONNECTED) {
      websocketStarted = false; wsConnected = false; registered = false; floorGranted = false;
      if (millis() - lastWifiAttempt >= 5000) { lastWifiAttempt = millis(); WiFi.disconnect(); WiFi.begin(WIFI_SSID, WIFI_PASSWORD); Serial.println("[WIFI] retrying connection"); }
    } else {
      if (!wsConnected && rootCaConfigured() && !websocketStarted) startWebSocket();
      ws.loop();
    }
    vTaskDelay(pdMS_TO_TICKS(1));
  }
}

void setup() {
  Serial.begin(115200);
  pinMode(PIN_PTT, INPUT_PULLUP); // button to GND = pressed
  pinMode(PIN_RED, OUTPUT);
  pinMode(PIN_GREEN, OUTPUT);
  analogReadResolution(12);
  analogSetPinAttenuation(PIN_MIC, ADC_11db);
  dacWrite(PIN_DAC, 128);
  Serial.println("\n=== LINKWIN WSS PTT ===");
  Serial.println("[PTT] GPIO13 to GND when pressed");
  connectNetwork();
  wsMutex = xSemaphoreCreateMutex();
  xTaskCreatePinnedToCore(networkTask, "network", 8192, nullptr, 3, &networkTaskHandle, 0);
  xTaskCreatePinnedToCore(captureTask, "capture", 8192, nullptr, 4, &captureTaskHandle, 1);
  xTaskCreatePinnedToCore(playbackTask, "playback", 4096, nullptr, 5, &playbackTaskHandle, 1);
}

void loop() {
  digitalWrite(PIN_GREEN, WiFi.status() == WL_CONNECTED ? HIGH : LOW);

  bool pressed = digitalRead(PIN_PTT) == LOW;
  digitalWrite(PIN_RED, pressed ? HIGH : LOW);

  if (pressed && !pttWasPressed) {
    pttWasPressed = true;
    clearPlayback();
    if (registered) sendControl("ptt", "start");
  } else if (!pressed && pttWasPressed) {
    pttWasPressed = false;
    if (registered) sendControl("ptt", "stop");
    floorGranted = false;
    clearPlayback();
  }

  if (wsConnected && registered && pressed && floorGranted) {
    captureAndSendFrame();
  }

  // Heartbeat also keeps the Render free service active while connected.
  if (wsConnected && millis() - lastHeartbeat >= 10000) {
    lastHeartbeat = millis();
    sendControl("heartbeat");
  }

  // Audio playback runs on the dedicated playback task.

  if (millis() - lastStatus >= 3000) {
    lastStatus = millis();
    Serial.printf("[STATUS] wifi=%d wss=%d registered=%d floor=%d ptt=%d tx=%lu rx=%lu drops=%lu gaps=%lu RSSI=%ld\n",
      WiFi.status() == WL_CONNECTED, wsConnected, registered, floorGranted, pressed,
      (unsigned long)txFrames, (unsigned long)rxFrames, (unsigned long)rxDrops, (unsigned long)rxGapFrames,
      WiFi.status() == WL_CONNECTED ? (long)WiFi.RSSI() : 0L);
  }
}
